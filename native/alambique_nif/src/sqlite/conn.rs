//! SQLite connection and kept-file resources: opening, configuration,
//! closing, ownership, interruption, and status NIFs.

use std::ffi::{c_int, CStr, CString};
use std::ptr;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Mutex, RwLock};

use libsqlite3_sys as ffi;
use rustler::{Atom, Encoder, Env, LocalPid, Monitor, Resource, ResourceArc, Term};

use crate::guard::guard;
use crate::held;
use crate::stats::{CACHE_HITS, CACHE_MISSES, CONNECTIONS_OPEN};

use super::control::{progress, wal_committed, PROGRESS_OPS};
use super::{atoms, authorize, failure, reply, Control, Failure, Outcome};

extern "C" {
    // Not in the generated bindings. Closes now when no statement is open and
    // when the last one is finalized otherwise.
    #[link_name = "sqlite3_close_v2"]
    pub(super) fn close_v2(db: *mut ffi::sqlite3) -> c_int;
}

struct DbPtr(*mut ffi::sqlite3);

// SAFETY: SQLite is built with SQLITE_THREADSAFE=1 (serialized), so a
// connection may be used from any thread.
unsafe impl Send for DbPtr {}
// SAFETY: as above.
unsafe impl Sync for DbPtr {}

/// An open connection. `None` once closed.
pub struct Conn {
    db: RwLock<Option<DbPtr>>,
    pub(super) control: Box<Control>,
    /// The process that opened the connection: it closes it, interrupts it,
    /// reads its memory and names the user.
    opener: LocalPid,
    /// The process that runs statements on it (the opener at first).
    user: Mutex<LocalPid>,
    /// The file this connection holds in the table of `held`, until closed.
    held: Option<held::FileId>,
    released: AtomicBool,
    /// Where the connection's page-cache blocks live (`alloc`).
    region: crate::alloc::Region,
}

impl Conn {
    /// The slot of the connection's region, which its calls allocate in.
    pub(crate) fn region_slot(&self) -> u32 {
        self.region.slot()
    }

    /// Stops the running statement and closes the connection; once only.
    fn shut(&self) {
        // Closing ends everything: stop the running statement first, because
        // a waiting writer keeps `interrupt` from taking the read lock.
        interrupt(self);
        if let Some(DbPtr(db)) = self.db.write().unwrap_or_else(|e| e.into_inner()).take() {
            // SAFETY: the write lock waited for every user; the pointer is
            // out of the slot, so nothing can use it again.
            unsafe { close(db) };
        }
        self.release_held();
        crate::alloc::region_closed(&self.region);
    }

    /// Closes the connection like `shut`, but leaves the file in the table of
    /// `held` for the caller to keep. The file's name and identity, or `None`
    /// when the connection is closed already or holds no file.
    fn shut_keep(&self) -> Option<(held::FileId, String)> {
        let id = self.held?;
        interrupt(self);
        let mut slot = self.db.write().unwrap_or_else(|e| e.into_inner());
        let DbPtr(db) = slot.take()?;
        let name = main_filename(db);
        // SAFETY: the write lock waited for every user; the pointer is out of
        // the slot, so nothing can use it again.
        unsafe { close(db) };
        crate::alloc::region_closed(&self.region);
        // The table entry is the caller's now: `Conn` must not release it.
        self.released.store(true, Relaxed);
        name.map(|name| (id, name))
    }

    /// Gives the file back once the database is closed.
    fn release_held(&self) {
        if let Some(id) = self.held {
            if !self.released.swap(true, Relaxed) {
                held::release(id);
            }
        }
    }

    /// Whether the calling process runs the statements.
    fn is_user(&self, env: Env) -> bool {
        *self.user.lock().unwrap_or_else(|e| e.into_inner()) == env.pid()
    }

    /// Makes the pragma after the next commit fail (`test-panic` builds).
    #[cfg(feature = "test-panic")]
    pub(crate) fn fail_next_query_only(&self) {
        self.control.fail_query_only.store(true, Relaxed);
    }

    /// The next `begin` runs `sql` on a separate connection of `path` right
    /// after it compared the wal-index header.
    #[cfg(feature = "test-panic")]
    pub(crate) fn set_foreign_commit(&self, path: String, sql: String) {
        *self
            .control
            .after_check
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((path, sql));
    }

    /// Makes the wal-index header read as unreadable.
    #[cfg(feature = "test-panic")]
    pub(crate) fn set_header_unreadable(&self, on: bool) {
        self.control.header_unreadable.store(on, Relaxed);
    }
}

#[rustler::resource_impl]
impl Resource for Conn {
    const IMPLEMENTS_DOWN: bool = true;

    /// The opener is gone: nobody may close the connection but whoever holds
    /// a handle, and a handle someone kept would keep it open (and its
    /// transaction) for good, so it closes here.
    fn down<'a>(&'a self, _env: Env<'a>, _pid: LocalPid, _mon: Monitor) {
        guard("conn_down", (), || self.shut());
    }
}

// ERTS runs `drop` from a C callback that rustler does not protect, so it
// must not panic (design §2.1).
impl Drop for Conn {
    fn drop(&mut self) {
        guard("conn_drop", (), || {
            if let Some(DbPtr(db)) = self.db.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
                // SAFETY: `Conn` owned the connection; it is closed once.
                unsafe { close(db) };
            }
            self.release_held();
            // No `Timer` runs here. The region closes before the trim is
            // woken: a trim that has released the memory of this connection
            // finds its region gone too, as `shut` leaves it.
            crate::alloc::region_closed(&self.region);
        });
    }
}

/// Adds the page cache hits and misses of `db` since the last call to the
/// global counters.
fn count_cache(db: *mut ffi::sqlite3) {
    for (op, counter) in [
        (ffi::SQLITE_DBSTATUS_CACHE_HIT, &CACHE_HITS),
        (ffi::SQLITE_DBSTATUS_CACHE_MISS, &CACHE_MISSES),
    ] {
        let (mut cur, mut high) = (0, 0);
        // SAFETY: `db` is a live connection (callers hold the lock).
        unsafe { ffi::sqlite3_db_status(db, op, &mut cur, &mut high, 1) };
        counter.fetch_add(u64::try_from(cur).unwrap_or(0), Relaxed);
    }
}

/// Closes a connection that `Conn` owned.
///
/// # Safety
/// `db` is a live connection that nothing uses afterwards.
unsafe fn close(db: *mut ffi::sqlite3) {
    count_cache(db);
    // SAFETY: by the contract above.
    unsafe { close_v2(db) };
    CONNECTIONS_OPEN.fetch_sub(1, Relaxed);
}

/// Runs `f` with the raw connection while holding the shared lock, which
/// keeps `close` from freeing it underneath.
pub(super) fn with_db<T>(
    conn: &ResourceArc<Conn>,
    f: impl FnOnce(*mut ffi::sqlite3) -> Result<T, Failure>,
) -> Result<T, Failure> {
    let guard = conn.db.read().unwrap_or_else(|e| e.into_inner());
    match guard.as_ref() {
        Some(DbPtr(db)) => {
            let result = f(*db);
            count_cache(*db);
            result
        }
        None => Err(Failure::Closed),
    }
}

/// The calling process as `held` names a keeper.
fn owner(env: Env) -> held::Owner {
    env.pid().encode(env).as_c_arg() as held::Owner
}

/// The file name of the main database of `db`.
pub(super) fn main_filename(db: *mut ffi::sqlite3) -> Option<String> {
    // SAFETY: `db` is a live connection.
    let n = unsafe { ffi::sqlite3_db_filename(db, c"main".as_ptr()) };
    // SAFETY: the name is NUL-terminated and read at once.
    (!n.is_null()).then(|| unsafe { CStr::from_ptr(n) }.to_string_lossy().into_owned())
}

/// Opens `path` (a file name or a `file:` URI). `readonly` opens an existing
/// file for reading; otherwise the file is created when missing. `vfs` names
/// a registered VFS, `None` is SQLite's default. `attach` allows `ATTACH`,
/// `DETACH` and `VACUUM`, which the connection refuses otherwise.
/// `timeout_ms` is the deadline of every `sqlite_run` and `sqlite_execute`
/// call that sets none, 0 for none. `gated` makes the connection read-only
/// outside the transaction of the library, except for the calls that give the
/// secret returned with the connection (see `authorize`).
///
/// The calling process is the opener and the user (see `Conn`); the
/// connection closes when the opener ends.
/// `lookaside` is `{slot_bytes, slots}` for the connection's lookaside memory
/// (`nil` keeps SQLite's default); `{0, 0}` has none.
/// Returns `{:ok, conn, secret}`, the secret 0 for a connection that is not gated.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_open<'a>(env: Env<'a>, path: String, opts: super::OpenOpts) -> Term<'a> {
    super::open(env, path, opts)
}

/// The options of `sqlite_open`, a map from Elixir.
#[derive(rustler::NifMap)]
pub(crate) struct OpenOpts {
    pub readonly: bool,
    pub vfs: Option<String>,
    pub attach: bool,
    pub timeout_ms: u64,
    pub gated: bool,
    pub exclusive: bool,
    pub lookaside: Option<(u32, u32)>,
}

/// The body of `sqlite_open`, for the test NIF that opens as a foreign writer.
pub(crate) fn open<'a>(env: Env<'a>, path: String, opts: OpenOpts) -> Term<'a> {
    let OpenOpts {
        readonly,
        vfs,
        attach,
        timeout_ms,
        gated,
        exclusive,
        lookaside,
    } = opts;
    let _t = crate::stats::SQLITE_CALLS.time();
    // The region exists before the first page does: the schema and the first
    // pages are allocated inside `sqlite3_open_v2` and the statements after.
    let region = crate::alloc::Region::open();
    let _in_region = crate::alloc::RegionGuard::enter(region.slot());
    let run = || -> Outcome<'a> {
        let db = open_raw(env, path, vfs, readonly, gated)?;
        // Before the first access of the file, so that the lock is taken at
        // the first read and the WAL keeps its index in memory.
        if exclusive && !readonly {
            lock_exclusive(db)?;
        }
        let held = claim_file(env, db, readonly, gated)?;
        if let Some((size, slots)) = lookaside {
            set_lookaside(db, size, slots);
        }
        configure(db);
        CONNECTIONS_OPEN.fetch_add(1, Relaxed);
        let key = if gated { new_token() } else { 0 };
        let mut control = Control::new(attach, timeout_ms);
        if gated {
            control = control.gate(key);
            if !readonly && exclusive {
                control = control.exclusive();
            } else if !readonly {
                control = control.watch_wal();
            }
        }
        let opener = env.pid();
        let conn = ResourceArc::new(Conn {
            db: RwLock::new(Some(DbPtr(db))),
            control: Box::new(control),
            opener,
            user: Mutex::new(opener),
            held,
            released: AtomicBool::new(false),
            region,
        });
        let ctx = std::ptr::from_ref::<Control>(&conn.control)
            .cast_mut()
            .cast::<std::ffi::c_void>();
        install_hooks(db, ctx);
        conn.monitor(Some(env), &opener);
        Ok((atoms::ok(), conn, key).encode(env))
    };
    reply(env, run())
}

/// Closes a handle that `sqlite3_open_v2` returned and that is not kept.
pub(super) fn close_unused(db: *mut ffi::sqlite3) {
    // SAFETY: `db` is the handle `sqlite3_open_v2` returned.
    unsafe { close_v2(db) };
}

/// `sqlite3_open_v2` of `path`; a handle that is not returned is closed.
fn open_raw(
    env: Env,
    path: String,
    vfs: Option<String>,
    readonly: bool,
    gated: bool,
) -> Result<*mut ffi::sqlite3, Failure> {
    let path = CString::new(path).map_err(|_| Failure::Message("invalid file name".into()))?;
    let vfs = vfs
        .map(|v| CString::new(v).map_err(|_| Failure::Message("invalid vfs name".into())))
        .transpose()?;
    let mut flags = ffi::SQLITE_OPEN_URI;
    flags |= if readonly {
        ffi::SQLITE_OPEN_READONLY
    } else {
        ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE
    };
    let mut db: *mut ffi::sqlite3 = ptr::null_mut();
    held::clear_refused();
    // A cell that closed its connection and kept the file opens it again.
    let permit = (!readonly && gated)
        .then(|| path.to_str().ok())
        .flatten()
        .and_then(|p| held::permit(std::path::Path::new(p), owner(env)));
    // SAFETY: `path` and `vfs` are NUL-terminated and outlive the call.
    let rc = unsafe {
        ffi::sqlite3_open_v2(
            path.as_ptr(),
            &mut db,
            flags,
            vfs.as_ref().map_or(ptr::null(), |v| v.as_ptr()),
        )
    };
    drop(permit);
    if rc != ffi::SQLITE_OK {
        let failure = if held::take_refused() {
            Failure::HeldByCell
        } else if db.is_null() {
            Failure::Message("out of memory".into())
        } else {
            failure(db)
        };
        close_unused(db);
        return Err(failure);
    }
    Ok(db)
}

/// `PRAGMA locking_mode = EXCLUSIVE`; the handle is closed on failure.
fn lock_exclusive(db: *mut ffi::sqlite3) -> Result<(), Failure> {
    // SAFETY: `db` is the live connection `sqlite3_open_v2` returned.
    let rc = unsafe {
        ffi::sqlite3_exec(
            db,
            c"PRAGMA locking_mode = EXCLUSIVE".as_ptr(),
            None,
            ptr::null_mut(),
            ptr::null_mut(),
        )
    };
    if rc != ffi::SQLITE_OK {
        let failure = failure(db);
        close_unused(db);
        return Err(failure);
    }
    Ok(())
}

/// A cell's own connection takes the file; any other read-write open of a held
/// file is refused, whichever VFS opened it (the Alambique VFS refuses its own
/// opens, and ATTACH, in `x_open`). The handle is closed on a refusal.
fn claim_file(
    env: Env,
    db: *mut ffi::sqlite3,
    readonly: bool,
    gated: bool,
) -> Result<Option<held::FileId>, Failure> {
    if readonly {
        return Ok(None);
    }
    let name = main_filename(db);
    let id = name.and_then(|n| held::file_id(std::path::Path::new(&n)));
    let free = match id {
        _ if held::bypassed() => true,
        Some(id) if gated => held::hold(id) || held::reclaim(id, owner(env)),
        Some(id) => !held::is_held(id),
        None => true,
    };
    if !free {
        close_unused(db);
        return Err(Failure::HeldByCell);
    }
    Ok(id.filter(|_| gated))
}

/// One `sqlite3_db_config` call of an on/off option of a fresh connection.
fn db_flag(db: *mut ffi::sqlite3, op: c_int, on: c_int) {
    let mut out: c_int = 0;
    // SAFETY: `db` is a live connection that nothing else uses yet; `out` is
    // the out-pointer of the on/off options.
    unsafe { ffi::sqlite3_db_config(db, op, on, &mut out as *mut c_int) };
}

/// The options every connection has. They match the cells' own: no
/// double-quoted string literals; only an explicit checkpoint moves WAL frames
/// into the file (design §6), not closing, which also happens when the
/// connection is garbage collected or its owner crashes, and not the automatic
/// checkpoint after a commit; and, against a hostile file or statement, no
/// writes to the schema or shadow tables, no unsafe functions in views and
/// triggers, and no extension loading.
fn configure(db: *mut ffi::sqlite3) {
    db_flag(db, ffi::SQLITE_DBCONFIG_DQS_DML, 0);
    db_flag(db, ffi::SQLITE_DBCONFIG_DQS_DDL, 0);
    db_flag(db, ffi::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, 1);
    // SAFETY: `db` is a live connection that nothing else uses yet.
    unsafe { ffi::sqlite3_wal_autocheckpoint(db, 0) };
    db_flag(db, ffi::SQLITE_DBCONFIG_DEFENSIVE, 1);
    db_flag(db, ffi::SQLITE_DBCONFIG_TRUSTED_SCHEMA, 0);
    db_flag(db, ffi::SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION, 0);
}

/// The authorizer, the progress handler and the WAL hook of a new connection.
/// `ctx` outlives it (see `Control`).
fn install_hooks(db: *mut ffi::sqlite3, ctx: *mut std::ffi::c_void) {
    // SAFETY: `db` is live and not shared yet; `ctx` is its `Control`.
    unsafe { ffi::sqlite3_set_authorizer(db, Some(authorize), ctx) };
    // SAFETY: as above.
    unsafe { ffi::sqlite3_progress_handler(db, PROGRESS_OPS, Some(progress), ctx) };
    // SAFETY: as above.
    unsafe { ffi::sqlite3_wal_hook(db, Some(wal_committed), ctx) };
}

/// Gives a connection that has run nothing its own lookaside memory: slots of
/// `size` bytes, `slots` of them (SQLite splits the memory into large and
/// small slots). Failing leaves SQLite's default, which costs only memory or
/// speed, so the open goes on.
pub(super) fn set_lookaside(db: *mut ffi::sqlite3, size: u32, slots: u32) -> c_int {
    // SAFETY: `db` is a live connection that nothing else uses yet; no buffer
    // means SQLite allocates the memory itself.
    let rc = unsafe {
        ffi::sqlite3_db_config(
            db,
            ffi::SQLITE_DBCONFIG_LOOKASIDE,
            ptr::null_mut::<std::ffi::c_void>(),
            c_int::try_from(size).unwrap_or(c_int::MAX),
            c_int::try_from(slots).unwrap_or(c_int::MAX),
        )
    };
    if rc != ffi::SQLITE_OK {
        eprintln!("alambique_nif: lookaside {size}x{slots} refused, code {rc}");
    }
    rc
}

/// Closes the connection. Statements that are still alive report
/// `:connection_closed`. Only the opener may, with the secret, and not while
/// the transaction of the library is open: `{:error, :not_owner}` and
/// `{:error, :not_authorized}`.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_close<'a>(env: Env<'a>, conn: ResourceArc<Conn>, key: u64) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(&conn);
    let run = || -> Outcome<'a> {
        check_opener(env, &conn)?;
        let ctl = &conn.control;
        if !ctl.key_ok(key) || ctl.expect_txn.load(Relaxed) != 0 {
            return Err(Failure::Denied);
        }
        conn.shut();
        Ok(atoms::ok().encode(env))
    };
    reply(env, run())
}

/// A file that its cell closed and keeps held (`sqlite_close_keep`): the
/// entry of the table of `held` stays until the cell opens the file again or
/// this resource is released or dropped, so a cell that dies frees it.
pub struct Kept {
    stamp: held::Stamp,
    token: u64,
}

#[rustler::resource_impl]
impl Resource for Kept {}

// ERTS runs `drop` from a C callback that rustler does not protect, so it
// must not panic (design §2.1).
impl Drop for Kept {
    fn drop(&mut self) {
        guard("kept_drop", (), || {
            held::drop_kept(self.stamp.id(), self.token)
        });
    }
}

/// Closes the connection like `sqlite_close`, but the file stays held for its
/// cell: `{:ok, kept}`, or `{:error, :changed}` when the file is no longer
/// the one held (the connection is closed and the file released then). The opener only, with the secret, not while the
/// transaction of the library is open, and only a connection that holds a
/// file. The cell opens the file again with `sqlite_open`; `kept` records
/// what the file looked like at the close (`sqlite_kept_state`).
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_close_keep<'a>(env: Env<'a>, conn: ResourceArc<Conn>, key: u64) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(&conn);
    let run = || -> Outcome<'a> {
        check_opener(env, &conn)?;
        let ctl = &conn.control;
        if !ctl.key_ok(key) || ctl.expect_txn.load(Relaxed) != 0 {
            return Err(Failure::Denied);
        }
        let (id, name) = conn.shut_keep().ok_or(Failure::Closed)?;
        let token = new_token();
        held::keep(id, owner(env), token);
        // The file is not what the connection held (another process replaced
        // it): closed and released, nothing to keep.
        let Some(stamp) = held::Stamp::of(std::path::Path::new(&name)).filter(|s| s.id() == id)
        else {
            held::drop_kept(id, token);
            return Ok((atoms::error(), atoms::changed()).encode(env));
        };
        Ok((atoms::ok(), ResourceArc::new(Kept { stamp, token })).encode(env))
    };
    reply(env, run())
}

/// Whether the file at `path` is the one `kept` recorded, untouched: `:same`,
/// `:changed` (another file, size, or times) or `:missing`.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_kept_state<'a>(env: Env<'a>, kept: ResourceArc<super::Kept>, path: String) -> Term<'a> {
    let state = match held::Stamp::of(std::path::Path::new(&path)) {
        None => atoms::missing(),
        Some(s) if s == kept.stamp => atoms::same(),
        Some(_) => atoms::changed(),
    };
    state.encode(env)
}

/// Gives the file back to every open: idempotent. Dropping the resource does
/// the same.
#[rustler::nif]
fn sqlite_kept_release(kept: ResourceArc<Kept>) -> Atom {
    held::drop_kept(kept.stamp.id(), kept.token);
    atoms::ok()
}

/// The caller must be the opener of `conn`.
fn check_opener(env: Env, conn: &Conn) -> Result<(), Failure> {
    if conn.opener == env.pid() {
        Ok(())
    } else {
        Err(Failure::NotOwner)
    }
}

/// The caller must be the user of `conn`.
pub(super) fn check_user(env: Env, conn: &Conn) -> Result<(), Failure> {
    if conn.is_user(env) {
        Ok(())
    } else {
        Err(Failure::NotOwner)
    }
}

/// Names the process that runs statements on `conn`. Only the opener may, with
/// the secret.
#[rustler::nif]
fn sqlite_assign<'a>(env: Env<'a>, conn: ResourceArc<Conn>, key: u64, user: LocalPid) -> Term<'a> {
    let run = || -> Outcome<'a> {
        check_opener(env, &conn)?;
        if !conn.control.key_ok(key) {
            return Err(Failure::Denied);
        }
        *conn.user.lock().unwrap_or_else(|e| e.into_inner()) = user;
        Ok(atoms::ok().encode(env))
    };
    reply(env, run())
}

/// A random token, never 0: the hasher of a fresh `RandomState` has random keys.
pub(super) fn new_token() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
        | 1
}

/// Makes the statement that is running on this connection stop with
/// "interrupted". Only the opener may; it is safe while another process steps.
#[rustler::nif]
fn sqlite_interrupt<'a>(env: Env<'a>, conn: ResourceArc<Conn>) -> Term<'a> {
    let run = || -> Outcome<'a> {
        check_opener(env, &conn)?;
        interrupt(&conn);
        Ok(atoms::ok().encode(env))
    };
    reply(env, run())
}

fn interrupt(conn: &Conn) {
    // `try_read`: a close that is waiting for the step must not block us.
    if let Ok(guard) = conn.db.try_read() {
        if let Some(DbPtr(db)) = guard.as_ref() {
            // SAFETY: the read lock keeps `close` from freeing `db`;
            // `sqlite3_interrupt` is safe while another thread steps.
            unsafe { ffi::sqlite3_interrupt(*db) };
        }
    }
}

/// Rows changed by the latest statement that changed rows.
#[rustler::nif]
fn sqlite_changes<'a>(env: Env<'a>, conn: ResourceArc<Conn>) -> Term<'a> {
    if let Err(f) = check_user(env, &conn) {
        return f.term(env);
    }
    reply(
        env,
        with_db(&conn, |db| {
            // SAFETY: `db` is live (`with_db`).
            Ok((atoms::ok(), unsafe { ffi::sqlite3_changes64(db) }).encode(env))
        }),
    )
}

/// `:transaction` inside an open transaction, `:idle` otherwise.
#[rustler::nif]
fn sqlite_transaction_status<'a>(env: Env<'a>, conn: ResourceArc<Conn>) -> Term<'a> {
    if let Err(f) = check_user(env, &conn) {
        return f.term(env);
    }
    reply(
        env,
        with_db(&conn, |db| {
            // SAFETY: `db` is live (`with_db`).
            let status = if unsafe { ffi::sqlite3_get_autocommit(db) } == 0 {
                atoms::transaction()
            } else {
                atoms::idle()
            };
            Ok((atoms::ok(), status).encode(env))
        }),
    )
}

/// Bytes the connection holds, by purpose (`sqlite3_db_status`): the page
/// cache, the schema, the prepared statements and the lookaside slots in use.
/// It runs on a regular scheduler, so it is counted apart from the dirty calls.
///
/// It never waits for the connection: `sqlite3_db_status` takes the database
/// mutex, which a statement running on a dirty scheduler holds, and a regular
/// scheduler must not block behind it. A held mutex gives `{:error, :busy}`.
#[rustler::nif]
fn sqlite_memory<'a>(env: Env<'a>, conn: ResourceArc<Conn>) -> Term<'a> {
    crate::stats::add(&crate::stats::SQLITE_MEMORY_CALLS, 1);
    if let Err(f) = check_opener(env, &conn) {
        return f.term(env);
    }
    let guard = conn.db.read().unwrap_or_else(|e| e.into_inner());
    let Some(DbPtr(db)) = guard.as_ref() else {
        return Failure::Closed.term(env);
    };
    let db = *db;
    // SAFETY: `db` is live while the guard is held. The mutex is recursive,
    // so the calls below enter it again; it is left before the guard.
    let mutex = unsafe { ffi::sqlite3_db_mutex(db) };
    // SAFETY: `mutex` is the non-null mutex of the live `db`.
    if !mutex.is_null() && unsafe { ffi::sqlite3_mutex_try(mutex) } != ffi::SQLITE_OK {
        return Failure::Busy.term(env);
    }
    let used = |op| {
        let (mut cur, mut high) = (0, 0);
        // SAFETY: `db` is live and its mutex is held.
        unsafe { ffi::sqlite3_db_status(db, op, &mut cur, &mut high, 0) };
        cur as i64
    };
    let map = [
        (atoms::cache_used(), ffi::SQLITE_DBSTATUS_CACHE_USED),
        (atoms::schema_used(), ffi::SQLITE_DBSTATUS_SCHEMA_USED),
        (atoms::stmt_used(), ffi::SQLITE_DBSTATUS_STMT_USED),
        (atoms::lookaside_used(), ffi::SQLITE_DBSTATUS_LOOKASIDE_USED),
    ]
    .into_iter()
    .try_fold(Term::map_new(env), |map, (key, op)| {
        map.map_put(key.encode(env), used(op).encode(env))
    });
    count_cache(db);
    if !mutex.is_null() {
        // SAFETY: entered by the `try` above.
        unsafe { ffi::sqlite3_mutex_leave(mutex) };
    }
    match map {
        Ok(map) => (atoms::ok(), map).encode(env),
        Err(_) => Failure::Message("memory map".into()).term(env),
    }
}
