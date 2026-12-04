//! Page map and page bitmap of a database file that is restored lazily
//! (design §16).
//!
//! The file starts as a sparse file of the final size. `map` says where each
//! page lives in the store (which LTX file, byte range of its frame). `local`
//! says which pages are on disk. The VFS (`vfs`) blocks a read of a page that
//! is not local until `install` writes it. Every page that arrives from the
//! store also leaves its CRC in `crc`, so that the database checksum of a
//! full restore can be recomputed (`verify`) and the replicator can get the
//! CRCs of pages it replaces without reading them (`prepare_sums`).
//! It also leaves a keyed hash in `keyed` (8 more bytes per page), which only
//! `check_object` reads.

mod frame;
mod hydrate;
mod plan;
mod registry;
mod verify;

#[cfg(test)]
mod tests;

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use crate::error::{invalid, Result};
use crate::ltx::valid_page_size;
use crate::pages::Hashes;

pub use frame::{decode_frame, frame_of, stage_file, Staged};
pub use registry::{closed, key, lookup, opened, register, unregister};

const NO_FILE: u32 = u32::MAX;
/// The most bytes of other frames a run reads to join two pages of one file.
const MAX_GAP: u64 = 64 * 1024;
/// The base CRC of the page (what the store holds) is known.
const F_CRC: u8 = 1;
/// The replicator's CRC list holds the current CRC of the page.
const F_SUM: u8 = 2;
/// A background fetch of the page is under way.
const F_INFLIGHT: u8 = 4;

#[derive(Clone, Copy)]
struct Entry {
    offset: u64,
    size: u32,
    file: u32,
}

const EMPTY: Entry = Entry {
    offset: 0,
    size: 0,
    file: NO_FILE,
};

/// A page the VFS needs and does not have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissRequest {
    pub pgno: u32,
    pub file: u32,
    pub offset: u64,
    pub size: u32,
}

/// Consecutive frames of one store object, fetched with one ranged read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub file: u32,
    pub offset: u64,
    pub len: u64,
    /// Page number, offset inside the run, frame length.
    pub pages: Vec<(u32, u32, u32)>,
}

pub type Notify = Arc<dyn Fn(MissRequest) + Send + Sync>;

struct Inner {
    map: Vec<Entry>,
    /// Size of each file that contributes to the map.
    sizes: HashMap<u32, u64>,
    staged: HashMap<u32, Staged>,
    /// Pages the plan started with (the size of the restored database).
    orig: u32,
    /// Current size of the file in pages.
    pages: u32,
    local: Vec<u64>,
    flags: Vec<u8>,
    crc: Vec<u64>,
    /// Keyed hash of each page (see `Lazy::keyed`), recorded with `crc`.
    keyed: Vec<u64>,
    /// Page hashes of the files that have a sidecar (`stage_hashes`), until
    /// the plan is complete or a file's sidecar is dropped.
    hashes: HashMap<u32, Arc<Hashes>>,
    /// The files whose pages are checked against `hashes` as they arrive.
    covered: HashSet<u32>,
    /// Pages without a base CRC: still to fetch.
    unknown: u32,
    /// The file each page came from once the plan is complete.
    owner: Vec<u32>,
    /// Page numbers by (file, offset), and each page's position in it.
    order: Vec<u32>,
    rank: Vec<u32>,
    cursor: usize,
    retry: VecDeque<u32>,
    requested: HashSet<u32>,
    failed: HashMap<u32, String>,
    aborted: Option<String>,
}

/// Index of page `pgno` (1-based) in the per-page vectors.
fn slot(pgno: u32) -> usize {
    pgno.saturating_sub(1) as usize
}

/// `len` bytes at `start` of `data`, `None` when they are not all there.
fn slice_of(data: &[u8], start: usize, len: usize) -> Option<&[u8]> {
    data.get(start..start.checked_add(len)?)
}

impl Inner {
    fn is_local(&self, pgno: u32) -> bool {
        let at = slot(pgno);
        pgno == 0
            || pgno > self.orig
            || self
                .local
                .get(at / 64)
                .is_some_and(|word| word >> (at % 64) & 1 == 1)
    }

    /// Marks the page local; true when it was not.
    fn set_local(&mut self, pgno: u32) -> bool {
        if pgno == 0 || pgno > self.orig || self.is_local(pgno) {
            return false;
        }
        let at = slot(pgno);
        match self.local.get_mut(at / 64) {
            Some(word) => {
                *word |= 1 << (at % 64);
                true
            }
            None => false,
        }
    }

    /// Makes the page missing again.
    fn unset_local(&mut self, pgno: u32) {
        let at = slot(pgno);
        if let Some(word) = self.local.get_mut(at / 64) {
            *word &= !(1 << (at % 64));
        }
    }

    fn entry(&self, pgno: u32) -> Entry {
        self.map.get(slot(pgno)).copied().unwrap_or(EMPTY)
    }

    fn flag(&self, pgno: u32) -> u8 {
        self.flags.get(slot(pgno)).copied().unwrap_or(0)
    }

    fn set_flags(&mut self, pgno: u32, bits: u8) {
        if let Some(f) = self.flags.get_mut(slot(pgno)) {
            *f |= bits;
        }
    }

    fn clear_flags(&mut self, pgno: u32, bits: u8) {
        if let Some(f) = self.flags.get_mut(slot(pgno)) {
            *f &= !bits;
        }
    }

    /// The position of the page in the fetch order.
    fn rank_of(&self, pgno: u32) -> usize {
        self.rank.get(slot(pgno)).map_or(0, |r| *r as usize)
    }
}

pub struct Lazy {
    pub path: PathBuf,
    pub page_size: u32,
    wait: Duration,
    /// Files of at most this many bytes are fetched whole and checked against
    /// their file checksum before any of their pages is served (0: never).
    whole_max: AtomicU64,
    complete: AtomicBool,
    /// Random keys of this restore, unknown to the store: `keyed` is not linear.
    key: RandomState,
    inner: Mutex<Inner>,
    cond: Condvar,
    notify: Mutex<Option<Notify>>,
    /// Taken by `Drop`, which hands it to `retire`.
    file: Option<File>,
}

impl Lazy {
    /// Creates (and empties) the sparse file at `path`.
    pub fn create(path: &Path, page_size: u32, wait: Duration) -> Result<Lazy> {
        if !valid_page_size(page_size) {
            return invalid("invalid page size");
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        crate::stats::LAZY_PLANS.fetch_add(1, Ordering::Relaxed);
        Ok(Lazy {
            path: path.to_path_buf(),
            page_size,
            wait,
            whole_max: AtomicU64::new(0),
            complete: AtomicBool::new(false),
            key: RandomState::new(),
            inner: Mutex::new(Inner {
                map: Vec::new(),
                sizes: HashMap::new(),
                staged: HashMap::new(),
                orig: 0,
                pages: 0,
                local: Vec::new(),
                flags: Vec::new(),
                crc: Vec::new(),
                keyed: Vec::new(),
                hashes: HashMap::new(),
                covered: HashSet::new(),
                unknown: 0,
                owner: Vec::new(),
                order: Vec::new(),
                rank: Vec::new(),
                cursor: 0,
                retry: VecDeque::new(),
                requested: HashSet::new(),
                failed: HashMap::new(),
                aborted: None,
            }),
            cond: Condvar::new(),
            notify: Mutex::new(None),
            file: Some(file),
        })
    }

    fn file(&self) -> std::io::Result<&File> {
        // Only `drop` takes the file.
        self.file
            .as_ref()
            .ok_or_else(|| std::io::Error::other("the plan is closed"))
    }

    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn is_complete(&self) -> bool {
        self.complete.load(Ordering::Acquire)
    }

    /// Who is told about pages the VFS misses.
    pub fn attach(&self, notify: Notify) {
        *self.notify.lock().unwrap_or_else(|e| e.into_inner()) = Some(notify);
    }

    /// Files of at most `bytes` are fetched whole and verified (design §16).
    pub fn set_whole_max(&self, bytes: u64) {
        self.whole_max.store(bytes, Ordering::Relaxed);
    }

    /// SipHash of the page number and bytes under this restore's random keys.
    fn keyed(&self, pgno: u32, page: &[u8]) -> u64 {
        let mut h = self.key.build_hasher();
        h.write_u32(pgno);
        h.write(page);
        h.finish()
    }

    fn finish(&self, g: &mut Inner) {
        // A page installed after the plan was complete must not empty `owner`.
        if self.complete.load(Ordering::Acquire) {
            return;
        }
        g.owner = g.map.iter().map(|e| e.file).collect();
        g.hashes = HashMap::new();
        g.map = Vec::new();
        g.sizes = HashMap::new();
        g.order = Vec::new();
        g.rank = Vec::new();
        g.retry = VecDeque::new();
        self.complete.store(true, Ordering::Release);
    }
}
