//! Hydration and VFS barriers: waiting for missed pages, installing fetched
//! pages, scheduling ranged/whole runs, and reporting failures or aborts.

use std::os::unix::fs::FileExt;
use std::sync::atomic::Ordering;
use std::time::Instant;

use crate::ltx::page_crc;

use super::{slot, Inner, Lazy, MissRequest, Run, F_CRC, F_INFLIGHT, MAX_GAP};

impl Lazy {
    // Reads and writes through the VFS

    fn miss_error(g: &Inner, p: u32) -> Option<String> {
        g.aborted.clone().or_else(|| g.failed.get(&p).cloned())
    }

    /// Blocks until pages `first..=last` are local, or fails after the wait
    /// time, when the fetch failed, or when the plan was aborted.
    pub fn ensure(&self, first: u32, last: u32) -> std::result::Result<(), String> {
        if self.is_complete() {
            return Ok(());
        }
        let deadline = Instant::now() + self.wait;
        let mut g = self.inner();
        for p in first..=last {
            loop {
                if g.is_local(p) {
                    break;
                }
                if let Some(msg) = Self::miss_error(&g, p) {
                    g.failed.remove(&p);
                    return Err(msg);
                }
                if g.requested.insert(p) {
                    let e = g.entry(p);
                    let notify = self
                        .notify
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone();
                    match notify {
                        Some(f) => f(MissRequest {
                            pgno: p,
                            file: e.file,
                            offset: e.offset,
                            size: e.size,
                        }),
                        None => {
                            g.requested.remove(&p);
                            return Err("no hydrator attached".into());
                        }
                    }
                }
                let now = Instant::now();
                if now >= deadline {
                    g.requested.remove(&p);
                    return Err(format!("page {p} was not fetched in time"));
                }
                g = self
                    .cond
                    .wait_timeout(g, deadline - now)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
        }
        Ok(())
    }

    fn page_range(&self, offset: u64, amt: u64) -> (u32, u32) {
        let ps = u64::from(self.page_size);
        let page_of = |at: u64| u32::try_from(at / ps).unwrap_or(u32::MAX).saturating_add(1);
        (
            page_of(offset),
            page_of(offset.saturating_add(amt.max(1)).saturating_sub(1)),
        )
    }

    /// Waits for the pages a read of `amt` bytes at `offset` touches.
    pub fn before_read(&self, offset: u64, amt: u64) -> std::result::Result<(), String> {
        let (first, last) = self.page_range(offset, amt);
        self.ensure(first, last)
    }

    /// Marks the pages a write covers entirely as local, before the bytes are
    /// written, so that a late fetch cannot replace them; pages it covers only
    /// in part must be fetched first.
    pub fn before_write(&self, offset: u64, amt: u64) -> std::result::Result<(), String> {
        if self.is_complete() {
            return Ok(());
        }
        let ps = self.page_size as u64;
        let (first, last) = self.page_range(offset, amt);
        for p in first..=last {
            let whole = offset <= (p as u64 - 1) * ps && offset + amt >= p as u64 * ps;
            if whole {
                self.inner().set_local(p);
            } else {
                self.ensure(p, p)?;
            }
        }
        Ok(())
    }

    /// The file shrinks to `size` bytes: pages past it no longer matter.
    pub fn on_truncate(&self, size: u64) {
        if self.is_complete() {
            return;
        }
        let new_pages = u32::try_from(size.div_ceil(u64::from(self.page_size))).unwrap_or(u32::MAX);
        let mut g = self.inner();
        for p in new_pages.saturating_add(1)..=g.orig {
            g.set_local(p);
        }
        g.pages = new_pages;
        self.cond.notify_all();
    }

    // Fetching

    /// Stores a page that came from the store. A page the database already
    /// wrote is not replaced. True when this was the last missing page.
    pub fn install(&self, pgno: u32, page: &[u8]) -> crate::error::Result<bool> {
        let crc = page_crc(pgno, page);
        let keyed = self.keyed(pgno, page);
        let mut g = self.inner();
        if pgno == 0 || pgno > g.orig || page.len() != self.page_size as usize {
            return crate::error::invalid(format!("page {pgno} is not part of the plan"));
        }
        if g.set_local(pgno) {
            if let Err(e) = self
                .file()
                .and_then(|f| f.write_all_at(page, (pgno as u64 - 1) * self.page_size as u64))
            {
                // Not installed: leave the page missing.
                g.unset_local(pgno);
                return Err(e.into());
            }
        }
        let had_crc = g.flag(pgno) & F_CRC != 0;
        g.clear_flags(pgno, F_INFLIGHT);
        if !had_crc {
            g.set_flags(pgno, F_CRC);
            let at = slot(pgno);
            if let Some(c) = g.crc.get_mut(at) {
                *c = crc;
            }
            if let Some(k) = g.keyed.get_mut(at) {
                *k = keyed;
            }
            g.unknown = g.unknown.saturating_sub(1);
        }
        g.requested.remove(&pgno);
        g.failed.remove(&pgno);
        let done = g.unknown == 0;
        if done {
            self.finish(&mut g);
        }
        self.cond.notify_all();
        Ok(done)
    }

    fn build_run(
        &self,
        g: &Inner,
        from: usize,
        max_pages: usize,
        max_bytes: u64,
        bg: bool,
    ) -> Option<Run> {
        let first = *g.order.get(from)?;
        let e0 = g.entry(first);
        let mut run = Run {
            file: e0.file,
            offset: e0.offset,
            len: 0,
            pages: Vec::new(),
        };
        let mut next = e0.offset;
        for &p in g.order.get(from..)? {
            let e = g.entry(p);
            let f = g.flag(p);
            let fresh = f & F_CRC == 0 && !(bg && f & F_INFLIGHT != 0);
            // The frames in between belong to older versions of pages that
            // another file replaced; reading them costs less than a request.
            if e.file != run.file || e.offset < next || e.offset - next > MAX_GAP || !fresh {
                break;
            }
            let end = e.offset.saturating_add(u64::from(e.size));
            if !run.pages.is_empty()
                && (run.pages.len() >= max_pages || end - run.offset > max_bytes)
            {
                break;
            }
            let Ok(rel) = u32::try_from(e.offset - run.offset) else {
                break;
            };
            run.pages.push((p, rel, e.size));
            run.len = end - run.offset;
            next = end;
        }
        match g.sizes.get(&run.file) {
            Some(&size) if size <= self.whole_max.load(Ordering::Relaxed) => {
                self.whole_run(g, from, size, bg).or(Some(run))
            }
            _ => Some(run),
        }
    }

    /// The whole object of the page at `from`, with every page of it that is
    /// still to fetch: its checksum can be checked before any page is served.
    /// `None` when a frame starts past what a run can say.
    fn whole_run(&self, g: &Inner, from: usize, size: u64, bg: bool) -> Option<Run> {
        let file = g.entry(*g.order.get(from)?).file;
        let in_file = |i: usize| g.order.get(i).map(|&p| g.entry(p).file) == Some(file);
        let (mut lo, mut hi) = (from, from + 1);
        while lo > 0 && in_file(lo - 1) {
            lo -= 1;
        }
        while hi < g.order.len() && in_file(hi) {
            hi += 1;
        }
        let pages = g
            .order
            .get(lo..hi)?
            .iter()
            .filter(|&&p| {
                let f = g.flag(p);
                f & F_CRC == 0 && !(bg && f & F_INFLIGHT != 0)
            })
            .map(|&p| {
                let e = g.entry(p);
                Some((p, u32::try_from(e.offset).ok()?, e.size))
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Run {
            file,
            offset: 0,
            len: size,
            pages,
        })
    }

    /// The run a missed page belongs to: the page and the pages after it in
    /// the same object, up to `max_pages`. `None` when it is already there.
    pub fn miss_run(&self, pgno: u32, max_pages: usize) -> Option<Run> {
        let g = self.inner();
        if self.is_complete() || pgno == 0 || pgno > g.orig || g.flag(pgno) & F_CRC != 0 {
            return None;
        }
        self.build_run(&g, g.rank_of(pgno), max_pages, u64::MAX, false)
    }

    /// The next run for the background fetch, at most `max_bytes` long, and
    /// marked in flight. `None` when the plan is exhausted.
    pub fn next_batch(&self, max_bytes: u64) -> Option<Run> {
        let mut g = self.inner();
        if self.is_complete() {
            return None;
        }
        let from = loop {
            match g.retry.pop_front() {
                Some(p) if g.flag(p) & F_CRC == 0 => break Some(g.rank_of(p)),
                Some(_) => continue,
                None => break None,
            }
        };
        let from = match from {
            Some(f) => f,
            None => {
                while let Some(&p) = g.order.get(g.cursor) {
                    if g.flag(p) & (F_CRC | F_INFLIGHT) == 0 {
                        break;
                    }
                    g.cursor += 1;
                }
                if g.cursor >= g.order.len() {
                    return None;
                }
                g.cursor
            }
        };
        let run = self.build_run(&g, from, usize::MAX, max_bytes, true)?;
        for (p, _, _) in &run.pages {
            g.set_flags(*p, F_INFLIGHT);
        }
        Some(run)
    }

    /// Gives pages of a failed background fetch back to the plan.
    pub fn requeue(&self, pages: &[u32]) {
        let mut g = self.inner();
        if self.is_complete() {
            return;
        }
        for &p in pages {
            if p >= 1 && p <= g.orig {
                g.clear_flags(p, F_INFLIGHT);
                g.retry.push_back(p);
            }
        }
    }

    /// The fetch of a missed page failed: the statement that waits fails.
    pub fn fail(&self, pgno: u32, message: String) {
        let mut g = self.inner();
        g.requested.remove(&pgno);
        g.failed.insert(pgno, message);
        self.cond.notify_all();
    }

    /// Fails every read that waits and every later one.
    pub fn abort(&self, message: String) {
        let mut g = self.inner();
        g.aborted = Some(message);
        self.cond.notify_all();
    }
}
