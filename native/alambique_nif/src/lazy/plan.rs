//! Planning phase of a lazy restore: staging files, applying them to the
//! page map, finalizing the sparse file and fetch order, and reporting
//! progress.

use crate::error::{fit, invalid, Result};
use crate::ltx::{lock_pgno, pages_added};

use super::{slot, Entry, Lazy, Staged, EMPTY, F_CRC, F_SUM, NO_FILE};

impl Lazy {
    pub fn stage(&self, idx: u32, staged: Staged) {
        let mut g = self.inner();
        g.hashes.remove(&idx);
        g.covered.remove(&idx);
        g.staged.insert(idx, staged);
    }

    /// Applies the staged file `idx` to the map, as `dbsum::apply` would apply
    /// it to a database file.
    pub fn apply(&self, idx: u32) -> Result<()> {
        let mut g = self.inner();
        let Some(s) = g.staged.remove(&idx) else {
            return invalid("file was not staged");
        };
        if s.header.page_size != self.page_size {
            return invalid("page size differs between files");
        }
        let commit = s.header.commit as usize;
        let old_len = if s.header.is_snapshot() {
            0
        } else {
            g.map.len()
        };
        // The file must carry every page the map grows by, as `dbsum::apply`
        // requires: that keeps the map within what the file holds.
        let added = s.entries.iter().filter(|e| e.0 as usize > old_len).count() as u64;
        let lock = lock_pgno(self.page_size);
        let old_pages: u32 = fit(old_len, "page count")?;
        if added != pages_added(old_pages, s.header.commit, lock) {
            return invalid("file lacks pages the database grows by");
        }
        if s.header.is_snapshot() {
            g.map.clear();
        }
        g.sizes.insert(idx, s.total);
        g.map.truncate(commit);
        g.map.resize(commit, EMPTY);
        for (pgno, offset, size) in s.entries {
            let at = g
                .map
                .get_mut(slot(pgno))
                .ok_or_else(|| crate::error::Error::Invalid("page outside the map".into()))?;
            *at = Entry {
                offset,
                size,
                file: idx,
            };
        }
        Ok(())
    }

    /// Ends the plan: every page except the lock page must have a source.
    /// Sizes the file and builds the bitmap and the fetch order.
    pub fn ready(&self) -> Result<()> {
        let mut g = self.inner();
        let n: u32 = fit(g.map.len(), "page count")?;
        let lock = lock_pgno(self.page_size);
        if let Some(p) = (1..=n).find(|&p| p != lock && g.entry(p).file == NO_FILE) {
            return invalid(format!("no file holds page {p}"));
        }
        self.file()?
            .set_len(u64::from(n) * u64::from(self.page_size))?;
        g.orig = n;
        g.pages = n;
        g.local = vec![0; (n as usize).div_ceil(64)];
        g.flags = vec![0; n as usize];
        g.crc = vec![0; n as usize];
        g.keyed = vec![0; n as usize];
        g.unknown = n;
        if (1..=n).contains(&lock) {
            g.set_flags(lock, F_CRC | F_SUM);
            g.set_local(lock);
            g.unknown -= 1;
        }
        let mut order: Vec<u32> = (1..=n).filter(|&p| p != lock).collect();
        // The newest files first: they hold the pages written last, which
        // the cell reads first.
        order.sort_unstable_by_key(|&p| {
            let e = g.entry(p);
            (std::cmp::Reverse(e.file), e.offset)
        });
        let mut rank = vec![0u32; n as usize];
        for (i, &p) in order.iter().enumerate() {
            let at = rank
                .get_mut(slot(p))
                .ok_or_else(|| crate::error::Error::Invalid("page outside the plan".into()))?;
            *at = fit(i, "page rank")?;
        }
        g.order = order;
        g.rank = rank;
        if g.unknown == 0 {
            self.finish(&mut g);
        }
        Ok(())
    }

    /// Pages in the plan and pages still to fetch.
    pub fn progress(&self) -> (u32, u32) {
        let g = self.inner();
        (g.orig, g.unknown)
    }
}
