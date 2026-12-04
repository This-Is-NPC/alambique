//! Sidecar hash verification, whole-object checks, and per-page CRC handover.

use std::sync::Arc;

use crate::dbsum::fold;
use crate::error::{invalid, Result};
use crate::ltx::{page_crc, verify};
use crate::pages::{self, Hashes};
use crate::sums::Sums;

use super::{decode_frame, frame_of, slice_of, slot, Lazy, F_CRC, F_SUM};

impl Lazy {
    /// Checks the file checksum of `data` when it is a whole file of the plan
    /// (a run of the whole object). Other runs have nothing to check.
    pub fn verify_whole(&self, file: u32, data: &[u8]) -> Result<()> {
        let whole = self.inner().sizes.get(&file) == Some(&(data.len() as u64));
        if whole {
            verify(data)?;
        }
        Ok(())
    }

    /// Binds the sidecar `side` to the staged file `idx`, which lives at
    /// `level` with TXIDs `min` to `max`: from now on the pages of that file
    /// are checked against it before they are installed. The sidecar must
    /// describe exactly the file staged: its level and TXIDs, page size, size,
    /// file checksum, header, page index and trailer. Nothing is kept
    /// otherwise.
    pub fn stage_hashes(&self, idx: u32, side: &[u8], level: u8, min: u64, max: u64) -> Result<()> {
        let p = pages::parse(side)?;
        let mut g = self.inner();
        let Some(s) = g.staged.get(&idx) else {
            return invalid("file was not staged");
        };
        let same = p.level == level
            && (p.min_txid, p.max_txid) == (min, max)
            && (s.header.min_txid, s.header.max_txid) == (min, max)
            && p.page_size == self.page_size
            && p.object_size == s.total
            && p.hashes.file_checksum == s.file_checksum
            && p.meta == s.meta
            && p.hashes
                .pgnos()
                .iter()
                .copied()
                .eq(s.entries.iter().map(|e| e.0));
        if !same {
            return invalid("page sidecar does not describe the file");
        }
        g.hashes.insert(idx, Arc::new(p.hashes));
        g.covered.insert(idx);
        Ok(())
    }

    /// The hashes the pages of `file` are checked against, if it is covered.
    pub fn hashes_of(&self, file: u32) -> Option<Arc<Hashes>> {
        self.inner().hashes.get(&file).cloned()
    }

    /// Checks the pages of a run of `file` against its sidecar, before any is
    /// installed, one page in memory at a time. The first page that does not
    /// match is `Some(pgno)`; a file without a sidecar has nothing to check.
    pub fn check_hashes(
        &self,
        file: u32,
        data: &[u8],
        pages: &[(u32, u32, u32)],
    ) -> Result<Option<u32>> {
        let Some(hashes) = self.hashes_of(file) else {
            return Ok(None);
        };
        for &(pgno, rel, len) in pages {
            let page = decode_frame(frame_of(data, rel, len)?, pgno, self.page_size)?;
            if !hashes.matches(pgno, &page) {
                return Ok(Some(pgno));
            }
        }
        Ok(None)
    }

    /// The files whose pages were checked against a sidecar as they arrived.
    pub fn covered(&self) -> Vec<u32> {
        let mut v: Vec<u32> = self.inner().covered.iter().copied().collect();
        v.sort_unstable();
        v
    }

    /// A page of `file` did not match its hash. Decides who is wrong from the
    /// whole object `data`: `Err` when the object itself fails its file
    /// checksum; `Ok(true)` when every page of the object matches the sidecar
    /// (the ranged read was wrong); `Ok(false)` when the sidecar is wrong, in
    /// which case the file stops being covered.
    pub fn settle_hashes(&self, file: u32, data: &[u8]) -> Result<bool> {
        let (_, _, frames) = verify(data)?;
        let Some(hashes) = self.hashes_of(file) else {
            return Ok(false);
        };
        let right = frames.iter().all(|&(pgno, start, len)| {
            slice_of(data, start, len)
                .and_then(|frame| decode_frame(frame, pgno, self.page_size).ok())
                .is_some_and(|page| hashes.matches(pgno, &page))
        });
        if !right {
            let mut g = self.inner();
            g.hashes.remove(&file);
            g.covered.remove(&file);
        }
        Ok(right)
    }

    // Checksums

    /// Compares a whole object of the plan with the pages the database was
    /// given. The object must pass its file checksum, and each page it
    /// provides to the file (the newest version) must have the CRC that
    /// `install` recorded from the ranged read (CRC and keyed hash), and none
    /// may be missing. The database checksum cannot do this: a CRC is linear,
    /// so errors can cancel in the fold, or be a multiple of its polynomial. Only once every page is local. Returns the pages
    /// compared.
    pub fn check_object(&self, file: u32, data: &[u8]) -> Result<usize> {
        if !self.is_complete() {
            return invalid("pages are still missing");
        }
        let (_, _, frames) = verify(data)?;
        let g = self.inner();
        // Without one owner per page there is nothing to compare against.
        if g.owner.len() != g.orig as usize {
            return invalid("the pages have no recorded source");
        }
        let mut compared = 0usize;
        for (pgno, start, len) in frames {
            let i = slot(pgno);
            if g.owner.get(i) != Some(&file) {
                continue;
            }
            let frame = slice_of(data, start, len)
                .ok_or_else(|| crate::error::Error::Invalid("frame outside the object".into()))?;
            let page = decode_frame(frame, pgno, self.page_size)?;
            if Some(page_crc(pgno, &page)) != g.crc.get(i).copied()
                || Some(self.keyed(pgno, &page)) != g.keyed.get(i).copied()
            {
                return invalid(format!(
                    "page {pgno} of file {file} differs from the one read"
                ));
            }
            compared += 1;
        }
        let owned = g.owner.iter().filter(|&&f| f == file).count();
        if compared != owned {
            return invalid(format!(
                "file {file} lacks {} of its pages",
                owned - compared
            ));
        }
        Ok(compared)
    }

    /// Fills `sums` (per-page CRCs, as the replicator keeps them) for `pages`
    /// from the CRCs of fetched pages. Returns the pages that were not fetched
    /// yet. A page whose sum the replicator already replaced (`mark_sums`) is
    /// left alone; filling the others is repeatable, so that a batch that
    /// failed to upload and is captured again finds its sums.
    pub fn prepare_sums(&self, sums: &mut Sums, pages: &[u32]) -> Vec<u32> {
        let g = self.inner();
        let mut missing = Vec::new();
        for &p in pages {
            if p == 0 || p > g.orig || p as usize > sums.len() {
                continue;
            }
            let f = g.flag(p);
            if f & F_SUM != 0 {
                continue;
            }
            let crc = (f & F_CRC != 0)
                .then(|| g.crc.get(slot(p)).copied())
                .flatten();
            match crc {
                Some(crc) if sums.set(slot(p), crc) => {}
                _ => missing.push(p),
            }
        }
        missing
    }

    /// The replicator replaced the sums of `pages` (a batch was captured):
    /// the fetched CRCs are no longer theirs.
    pub fn mark_sums(&self, pages: &[u32]) {
        let mut g = self.inner();
        for &p in pages {
            if p >= 1 && p <= g.orig {
                g.set_flags(p, F_SUM);
            }
        }
    }

    /// Fills every CRC that `sums` still lacks, once all pages are fetched.
    pub fn finish_sums(&self, sums: &mut Sums) {
        let mut g = self.inner();
        for p in 1..=g.orig {
            let f = g.flag(p);
            let crc = g.crc.get(slot(p)).copied().unwrap_or(0);
            if f & F_SUM == 0 && f & F_CRC != 0 && sums.set(slot(p), crc) {
                g.set_flags(p, F_SUM);
            }
        }
    }

    /// The database checksum of the restored state, from the CRCs of the pages
    /// as the store holds them. `Err(got)` when it is not `expected`; `Ok(None)`
    /// when pages are still missing.
    pub fn verify(&self, expected: u64) -> std::result::Result<bool, u64> {
        let g = self.inner();
        if g.unknown > 0 {
            return Ok(false);
        }
        let got = fold(&g.crc);
        if got == expected {
            Ok(true)
        } else {
            Err(got)
        }
    }
}
