//! Connection control state, SQLite callbacks (progress and WAL hooks),
//! per-call limits, and concurrency slots.

use std::ffi::{c_char, c_int};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed};
use std::sync::atomic::{AtomicBool, AtomicU64};
#[cfg(feature = "test-panic")]
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Instant;

use libsqlite3_sys as ffi;

use crate::guard::guard;
use crate::held::{self, Verdict};

use super::Failure;

/// VM instructions between two looks at the statement deadline.
pub(super) const PROGRESS_OPS: c_int = 1000;

/// Microseconds on a clock that starts at the first call, never 0.
pub(super) fn now_us() -> u64 {
    static BASE: OnceLock<Instant> = OnceLock::new();
    u64::try_from(BASE.get_or_init(Instant::now).elapsed().as_micros())
        .unwrap_or(u64::MAX)
        .saturating_add(1)
}

/// What the authorizer and the progress handler of a connection consult. Its
/// address is the callbacks' context, so it lives in a `Box` that outlives
/// the connection (`Conn` closes the database before its fields drop).
pub(crate) struct Control {
    /// Set for the duration of a read-only call (`Call`).
    pub(super) read_only: AtomicBool,
    /// Set for the duration of a call that runs a user's text: BEGIN, COMMIT,
    /// END and ROLLBACK are refused, so the text cannot end the transaction
    /// of the cell's write (`Call`).
    pub(super) no_txn_control: AtomicBool,
    /// The token of the transaction of the library that is open on the
    /// connection (`sqlite_begin_transaction`), 0 for none: a statement that
    /// finds it gone does not run (`check_transaction`), and no statement of
    /// any call may begin, commit or roll it back (`authorize`). Only
    /// `sqlite_finish_transaction` with the token may end it, and nothing
    /// else turns this off.
    pub(super) expect_txn: AtomicU64,
    /// Set while `sqlite_finish_transaction` runs its `COMMIT` or `ROLLBACK`.
    pub(super) finishing: AtomicBool,
    /// Test builds: the next `PRAGMA query_only = ON` after a commit fails.
    #[cfg(feature = "test-panic")]
    pub(super) fail_query_only: AtomicBool,
    /// Frames in the WAL after the latest commit on the connection (the WAL
    /// hook), and the value when the transaction of the library began.
    pub(super) wal_frames: AtomicU64,
    pub(super) txn_frames: AtomicU64,
    /// Commits made on the connection that reached the WAL (the WAL hook).
    pub(super) wal_commits: AtomicU64,
    /// Whether the connection is a cell's own read-write connection, whose
    /// wal-index header `watch` follows (`held`).
    pub(super) watched: bool,
    pub(super) watch: held::Watch,
    /// An exclusive connection (`PRAGMA locking_mode = EXCLUSIVE`): its
    /// wal-index lives in memory, so there is no shared memory to watch, and
    /// the end of the log is what the WAL hook counted.
    pub(super) exclusive: bool,
    /// Test builds: the header reads as unreadable.
    #[cfg(feature = "test-panic")]
    pub(super) header_unreadable: AtomicBool,
    /// Test builds: a statement run on a separate connection of the same file
    /// just before `BEGIN IMMEDIATE` (a foreign commit at the worst moment).
    #[cfg(feature = "test-panic")]
    pub(super) after_check: Mutex<Option<(String, String)>>,
    /// `now_us()` after which the running statement is stopped; 0 for none.
    pub(super) deadline: AtomicU64,
    /// The progress handler stopped a statement at the deadline.
    pub(super) timed_out: AtomicBool,
    /// `ATTACH`, `DETACH` and `VACUUM` are allowed (`attach: true`).
    pub(super) allow_attach: bool,
    /// Deadline in ms of a call that sets none; 0 for none.
    pub(super) default_timeout_ms: u64,
    /// The connection allows only reading outside the transaction of the
    /// library, unless the call is flagged (`flagged`).
    pub(super) gated: bool,
    /// The secret of a gated connection; 0 for none. Calls that close, begin
    /// or checkpoint, and calls that write outside the transaction, give it.
    pub(super) key: u64,
    /// Set for the duration of a call that gave the secret while no
    /// transaction of the library is open (`Call`): it may write.
    pub(super) flagged: AtomicBool,
}

impl Control {
    pub(crate) fn new(allow_attach: bool, default_timeout_ms: u64) -> Self {
        Control {
            read_only: AtomicBool::new(false),
            no_txn_control: AtomicBool::new(false),
            expect_txn: AtomicU64::new(0),
            finishing: AtomicBool::new(false),
            #[cfg(feature = "test-panic")]
            fail_query_only: AtomicBool::new(false),
            wal_frames: AtomicU64::new(0),
            txn_frames: AtomicU64::new(0),
            wal_commits: AtomicU64::new(0),
            watched: false,
            watch: held::Watch::default(),
            exclusive: false,
            #[cfg(feature = "test-panic")]
            header_unreadable: AtomicBool::new(false),
            #[cfg(feature = "test-panic")]
            after_check: Mutex::new(None),
            deadline: AtomicU64::new(0),
            timed_out: AtomicBool::new(false),
            allow_attach,
            default_timeout_ms,
            gated: false,
            key: 0,
            flagged: AtomicBool::new(false),
        }
    }

    /// Makes the connection read-only outside a transaction of the library,
    /// except for the calls that give `key`.
    pub(super) fn gate(mut self, key: u64) -> Self {
        self.gated = true;
        self.key = key;
        self
    }

    /// Marks the connection exclusive (see `exclusive`).
    pub(super) fn exclusive(mut self) -> Self {
        self.exclusive = true;
        self
    }

    /// Follows the wal-index header of the connection (`watch`).
    pub(super) fn watch_wal(mut self) -> Self {
        self.watched = true;
        self
    }

    /// The wal-index header of `db`.
    pub(super) fn header(&self, db: *mut ffi::sqlite3) -> Option<[u32; 12]> {
        #[cfg(feature = "test-panic")]
        if self.header_unreadable.load(Relaxed) {
            return None;
        }
        // SAFETY: callers hold the lock that keeps `db` open.
        unsafe { held::read_header(db) }
    }

    /// Compares the header with what the connection's own operations left.
    pub(super) fn check_wal(&self, db: *mut ffi::sqlite3) -> Verdict {
        self.watch
            .check(self.header(db), self.wal_commits.load(Relaxed))
    }

    /// After an own commit or checkpoint: whether the header is accounted for.
    pub(super) fn settle_wal(&self, db: *mut ffi::sqlite3) -> bool {
        self.watch.settle(
            self.header(db),
            self.wal_commits.load(Relaxed),
            self.wal_frames.load(Relaxed),
        )
    }

    /// Whether `key` is the secret the connection needs for a call that is
    /// not a plain statement (none for an ungated connection).
    pub(super) fn key_ok(&self, key: u64) -> bool {
        !self.gated || (key != 0 && key == self.key)
    }

    /// Whether a call that gave `key` may write outside a transaction.
    pub(super) fn flag(&self, key: u64) -> bool {
        self.gated && key != 0 && key == self.key && self.expect_txn.load(Relaxed) == 0
    }
}

/// Notes the size of the WAL after every commit. It never checkpoints:
/// automatic checkpoints are off (design §6).
pub(super) unsafe extern "C" fn wal_committed(
    ctx: *mut std::ffi::c_void,
    _: *mut ffi::sqlite3,
    _: *const c_char,
    frames: c_int,
) -> c_int {
    guard("wal_hook", ffi::SQLITE_OK, || {
        // SAFETY: the context is the `Control` of this connection (see there).
        let ctl = unsafe { &*(ctx as *const Control) };
        ctl.wal_frames
            .store(u64::try_from(frames).unwrap_or(0), Relaxed);
        ctl.wal_commits.fetch_add(1, Relaxed);
        ffi::SQLITE_OK
    })
}

/// Stops the running statement once its deadline has passed.
pub(super) unsafe extern "C" fn progress(ctx: *mut std::ffi::c_void) -> c_int {
    guard("progress", 1, || {
        // SAFETY: the context is the `Control` of this connection (see there).
        let ctl = unsafe { &*(ctx as *const Control) };
        let deadline = ctl.deadline.load(Relaxed);
        if deadline != 0 && now_us() >= deadline {
            ctl.timed_out.store(true, Relaxed);
            1
        } else {
            0
        }
    })
}

/// User statements running now, node-wide (design §7). The slot is taken and
/// given back inside the NIF, so it is exact even when the caller is killed
/// while the dirty scheduler runs the call.
static USER_STATEMENTS: AtomicU64 = AtomicU64::new(0);

pub(super) struct Slot;

impl Slot {
    /// Takes a slot when fewer than `max` are taken; 0 takes none and
    /// counts nothing (the library's own statements).
    pub(super) fn take(max: u64) -> Result<Option<Slot>, Failure> {
        if max == 0 {
            return Ok(None);
        }
        // A refused call never raises the count, so it never exceeds `max`.
        USER_STATEMENTS
            .try_update(AcqRel, Acquire, |n| (n < max).then_some(n + 1))
            .map(|_| Some(Slot))
            .map_err(|_| Failure::Busy)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        USER_STATEMENTS.fetch_sub(1, AcqRel);
    }
}

/// The limits of one `sqlite_run` call; 0 is no limit.
#[derive(Clone, Copy, Default)]
pub(super) struct Limits {
    pub(super) read_only: bool,
    pub(super) no_txn_control: bool,
    pub(super) timeout_ms: u64,
    pub(super) max_rows: u64,
    pub(super) max_bytes: u64,
    /// The call may write outside a transaction of the library (`Control::flag`).
    pub(super) flagged: bool,
}

/// Arms the connection for one call and disarms it when dropped. In a
/// read-only call values over `max_bytes` cannot even be built (`zeroblob`).
pub(super) struct Call<'a> {
    ctl: &'a Control,
    db: *mut ffi::sqlite3,
    length: Option<c_int>,
    /// Commits on the connection when the call began.
    commits: u64,
}

impl<'a> Call<'a> {
    pub(super) fn new(ctl: &'a Control, db: *mut ffi::sqlite3, limits: &Limits) -> Self {
        ctl.timed_out.store(false, Relaxed);
        ctl.read_only.store(limits.read_only, Relaxed);
        ctl.no_txn_control.store(limits.no_txn_control, Relaxed);
        ctl.flagged.store(limits.flagged, Relaxed);
        let timeout_ms = if limits.timeout_ms > 0 {
            limits.timeout_ms
        } else {
            ctl.default_timeout_ms
        };
        if timeout_ms > 0 {
            let deadline = now_us().saturating_add(timeout_ms.saturating_mul(1000));
            ctl.deadline.store(deadline, Relaxed);
        }
        let length = (limits.read_only && limits.max_bytes > 0).then(|| {
            let cap = c_int::try_from(limits.max_bytes).unwrap_or(c_int::MAX);
            // SAFETY: `db` is a live connection (callers hold the lock).
            unsafe { ffi::sqlite3_limit(db, ffi::SQLITE_LIMIT_LENGTH, cap) }
        });
        Call {
            ctl,
            db,
            length,
            commits: ctl.wal_commits.load(Relaxed),
        }
    }
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        // A call that committed (a flagged write, or the `COMMIT` of the
        // library) leaves a header that its own commits account for.
        if self.ctl.watched && self.ctl.wal_commits.load(Relaxed) != self.commits {
            self.ctl.settle_wal(self.db);
        }
        self.ctl.read_only.store(false, Relaxed);
        self.ctl.no_txn_control.store(false, Relaxed);
        self.ctl.flagged.store(false, Relaxed);
        self.ctl.deadline.store(0, Relaxed);
        if let Some(old) = self.length {
            // SAFETY: as in `new`; the lock is still held.
            unsafe { ffi::sqlite3_limit(self.db, ffi::SQLITE_LIMIT_LENGTH, old) };
        }
    }
}

/// While a transaction of the library is expected, a statement does not run
/// once SQLite has ended it (a conflict or a trigger that rolls back, an
/// interrupt, an I/O error): what it would write would commit by itself, out
/// of the write that the transaction belongs to. Called with the lock held,
/// before the statement.
pub(super) fn check_transaction(ctl: &Control, db: *mut ffi::sqlite3) -> Result<(), Failure> {
    // SAFETY: `db` is a live connection (callers hold the lock).
    if ctl.expect_txn.load(Relaxed) != 0 && unsafe { ffi::sqlite3_get_autocommit(db) } != 0 {
        return Err(Failure::TransactionEnded);
    }
    Ok(())
}

/// User statements running now (`sqlite_run` calls with a `max_concurrent`).
#[rustler::nif]
fn sqlite_user_statements() -> u64 {
    USER_STATEMENTS.load(Acquire)
}
