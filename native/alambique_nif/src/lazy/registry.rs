//! Registry of the files the VFS serves lazily, by path, and deferred
//! descriptor retirement while SQLite holds POSIX locks on a path.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use super::Lazy;

impl Drop for Lazy {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            retire(&self.path, file);
        }
        // After `retire`, so that a reader of the counters that sees the plan
        // gone also sees its descriptor parked.
        crate::stats::LAZY_PLANS.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Main database files that SQLite has open, by path, and the descriptors
/// whose close waits for them. The locks SQLite holds are POSIX locks, which
/// belong to the process and not to a descriptor: closing any descriptor of
/// the file drops all of them. So the descriptor of a plan is closed only
/// when no SQLite file is open on the path, as SQLite itself defers closes.
static OPEN: Mutex<Option<OpenFiles>> = Mutex::new(None);

/// The open count of each path and the descriptors parked for it.
type OpenFiles = HashMap<PathBuf, (usize, Vec<File>)>;

/// A main database file at `key` was opened by SQLite.
pub fn opened(key: &Path) {
    let mut g = OPEN.lock().unwrap_or_else(|e| e.into_inner());
    g.get_or_insert_with(HashMap::new)
        .entry(key.to_path_buf())
        .or_default()
        .0 += 1;
}

/// A main database file at `key` was closed by SQLite (after its locks were
/// released): the descriptors that waited for the last one are closed.
pub fn closed(key: &Path) {
    let waiting = {
        let mut g = OPEN.lock().unwrap_or_else(|e| e.into_inner());
        let Some(m) = g.as_mut() else { return };
        let Some(entry) = m.get_mut(key) else { return };
        entry.0 = entry.0.saturating_sub(1);
        if entry.0 > 0 {
            return;
        }
        m.remove(key).map(|e| e.1)
    };
    // Closed outside the lock.
    if let Some(files) = waiting {
        crate::stats::LAZY_FDS_PARKED.fetch_sub(files.len() as i64, Ordering::Relaxed);
    }
}

/// Closes `file` of the plan for `path` now, or when SQLite's last open file
/// on it closes.
fn retire(path: &Path, file: File) {
    let mut g = OPEN.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = g.as_mut().and_then(|m| m.get_mut(&key(path))) {
        entry.1.push(file);
        crate::stats::LAZY_FDS_PARKED.fetch_add(1, Ordering::Relaxed);
    }
}

static REGISTRY: Mutex<Option<HashMap<PathBuf, Arc<Lazy>>>> = Mutex::new(None);

pub fn key(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Makes the VFS serve the database file at `lazy.path` through `lazy`.
pub fn register(lazy: &Arc<Lazy>) {
    REGISTRY
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_or_insert_with(HashMap::new)
        .insert(key(&lazy.path), lazy.clone());
}

/// Stops serving the file through `lazy`, unless a newer plan replaced it.
pub fn unregister(lazy: &Arc<Lazy>) {
    if let Some(m) = REGISTRY.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
        let k = key(&lazy.path);
        if m.get(&k).is_some_and(|l| Arc::ptr_eq(l, lazy)) {
            m.remove(&k);
        }
    }
}

/// The lazy state of the database file at `path`, if it is hydrating.
pub fn lookup(path: &Path) -> Option<Arc<Lazy>> {
    let guard = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
    let lazy = guard.as_ref()?.get(&key(path))?.clone();
    (!lazy.is_complete()).then_some(lazy)
}
