//! Transactions, WAL checkpoints, foreign-write detection, and live capture
//! on an open SQLite connection.

use std::ffi::c_int;
use std::ptr;
use std::sync::atomic::Ordering::Relaxed;

use libsqlite3_sys as ffi;
use rustler::{Encoder, Env, ResourceArc, Term};

use crate::held::Verdict;
use crate::wal::{WalPos, WAL_HEADER_SIZE};

use super::conn::{check_user, main_filename, new_token, with_db};
use super::control::{Call, Limits};
use super::stmt::exec;
use super::{atoms, failure, reply, Conn, Control, Failure, Outcome};

/// Opens the transaction of the library: `PRAGMA query_only = OFF; BEGIN
/// IMMEDIATE`, and arms the connection with a token that only
/// `sqlite_finish_transaction` takes. While it is armed `sqlite_run` and
/// `sqlite_execute` answer `{:error, :transaction_ended}` without running when
/// SQLite has ended the transaction, and no statement may begin, commit or
/// roll one back. `{:ok, token}`; `{:error, :not_authorized}` when a
/// transaction of the library is already open.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_begin_transaction<'a>(env: Env<'a>, conn: ResourceArc<Conn>, key: u64) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(&conn);
    let run = || -> Outcome<'a> {
        check_user(env, &conn)?;
        with_db(&conn, |db| {
            let ctl = &conn.control;
            if ctl.expect_txn.load(Relaxed) != 0 || !ctl.key_ok(key) {
                return Err(Failure::Denied);
            }
            let limits = Limits {
                flagged: true,
                ..Limits::default()
            };
            let _call = Call::new(ctl, db, &limits);
            // Before the statement: a BEGIN that fails must be judged with the
            // WAL as it is now, not with the one of the previous transaction.
            ctl.txn_frames.store(ctl.wal_frames.load(Relaxed), Relaxed);
            exec(db, ctl, c"PRAGMA query_only = OFF")?;
            exec(db, ctl, c"BEGIN IMMEDIATE")?;
            // The write lock is ours: no commit or restart can follow the
            // check before the write is done (design §15).
            if ctl.watched {
                let verdict = ctl.check_wal(db);
                #[cfg(feature = "test-panic")]
                foreign_after_check(ctl);
                if verdict != Verdict::Same {
                    exec(db, ctl, c"ROLLBACK")?;
                    return Err(Failure::ForeignWrite);
                }
            }
            let token = new_token();
            ctl.expect_txn.store(token, Relaxed);
            Ok((atoms::ok(), token).encode(env))
        })
    };
    reply(env, run())
}

/// Ends the transaction of the library with its own `COMMIT` or `ROLLBACK`,
/// the only statement that may: `token` is the one `sqlite_begin_transaction`
/// returned (`{:error, :not_authorized}` otherwise). The connection stays
/// armed until the statement succeeded, so a failed one can be followed by a
/// rollback. A `COMMIT` that finds the transaction gone gives
/// `{:error, :transaction_ended}`; a `ROLLBACK` of one that is gone disarms
/// and gives `:ok`. A `COMMIT` is followed, in the same call, by `PRAGMA
/// query_only = ON`; when that fails the write is committed, the connection
/// is disarmed and the reply is `{:error, {:query_only, reason}}`.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_finish_transaction<'a>(
    env: Env<'a>,
    conn: ResourceArc<Conn>,
    token: u64,
    commit: bool,
) -> Term<'a> {
    match check_user(env, &conn) {
        Ok(()) => finish_transaction(env, &conn, token, commit),
        Err(f) => f.term(env),
    }
}

/// The commit of `sqlite_finish_transaction` with the token the connection is
/// armed with, for the tests that end a transaction behind the library's back
/// (`test-panic` builds).
#[cfg(feature = "test-panic")]
pub(crate) fn finish_armed<'a>(env: Env<'a>, conn: &ResourceArc<Conn>) -> Term<'a> {
    let token = conn.control.expect_txn.load(Relaxed);
    finish_transaction(env, conn, token, true)
}

fn finish_transaction<'a>(
    env: Env<'a>,
    conn: &ResourceArc<Conn>,
    token: u64,
    commit: bool,
) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(conn);
    let run = || -> Outcome<'a> {
        with_db(conn, |db| {
            let ctl = &conn.control;
            let armed = ctl.expect_txn.load(Relaxed);
            if armed != 0 && armed != token {
                return Err(Failure::Denied);
            }
            // SAFETY: `db` is live (`with_db`).
            let open = unsafe { ffi::sqlite3_get_autocommit(db) } == 0;
            if commit && (armed == 0 || !open) {
                return Err(Failure::TransactionEnded);
            }
            if open {
                let _call = Call::new(ctl, db, &Limits::default());
                ctl.finishing.store(true, Relaxed);
                let result = exec(db, ctl, if commit { c"COMMIT" } else { c"ROLLBACK" });
                ctl.finishing.store(false, Relaxed);
                result?;
            }
            ctl.expect_txn.store(0, Relaxed);
            if commit {
                let limits = Limits {
                    flagged: true,
                    ..Limits::default()
                };
                let _call = Call::new(ctl, db, &limits);
                query_only(db, ctl).map_err(|f| Failure::QueryOnly(Box::new(f)))?;
            }
            Ok(atoms::ok().encode(env))
        })
    };
    reply(env, run())
}

fn query_only(db: *mut ffi::sqlite3, ctl: &Control) -> Result<(), Failure> {
    #[cfg(feature = "test-panic")]
    if ctl.fail_query_only.swap(false, Relaxed) {
        return Err(Failure::Message("injected".into()));
    }
    exec(db, ctl, c"PRAGMA query_only = ON")
}

/// Test builds: runs the statement of `set_foreign_commit` on a separate
/// connection of the same file, as another process would, right after the
/// begin compared the wal-index header.
#[cfg(feature = "test-panic")]
fn foreign_after_check(ctl: &Control) {
    let hook = ctl
        .after_check
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take();
    if let Some((path, sql)) = hook {
        crate::test_panic::foreign_exec_raw(&path, &sql);
    }
}

/// Whether a commit reached the WAL since the transaction of the library
/// began (`sqlite_begin_transaction`): frames that no write of
/// the cell accounts for when that transaction failed.
#[rustler::nif]
fn sqlite_wal_advanced<'a>(env: Env<'a>, conn: ResourceArc<Conn>) -> Term<'a> {
    let run = || -> Outcome<'a> {
        check_user(env, &conn)?;
        let ctl = &conn.control;
        Ok((ctl.wal_frames.load(Relaxed) != ctl.txn_frames.load(Relaxed)).encode(env))
    };
    reply(env, run())
}

/// Copies every WAL frame into the database file and truncates the WAL
/// (`SQLITE_CHECKPOINT_TRUNCATE`): `:ok`, or `{:error, :busy}` when a reader
/// kept it from finishing. `{:error, :not_authorized}` while the transaction
/// of the library is open: its frames must reach a batch from the WAL.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_checkpoint<'a>(env: Env<'a>, conn: ResourceArc<Conn>, key: u64) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(&conn);
    if let Err(f) = check_user(env, &conn) {
        return f.term(env);
    }
    reply(
        env,
        with_db(&conn, |db| {
            if conn.control.expect_txn.load(Relaxed) != 0 || !conn.control.key_ok(key) {
                return Err(Failure::Denied);
            }
            // Whatever else wrote must reach a batch from the WAL first.
            if conn.control.watched && conn.control.check_wal(db) != Verdict::Same {
                return Err(Failure::ForeignWrite);
            }
            let (mut log, mut done) = (0, 0);
            // SAFETY: `db` is live (`with_db`); the out pointers are locals.
            let rc = unsafe {
                ffi::sqlite3_wal_checkpoint_v2(
                    db,
                    ptr::null(),
                    ffi::SQLITE_CHECKPOINT_TRUNCATE,
                    &mut log,
                    &mut done,
                )
            };
            match rc {
                ffi::SQLITE_OK => {
                    // The WAL starts over: the count must not equal a later one by chance.
                    conn.control.wal_frames.store(0, Relaxed);
                    // A write that slipped in before the checkpoint took the
                    // lock is in the file now and gone from the WAL.
                    if conn.control.watched && !conn.control.settle_wal(db) {
                        return Err(Failure::ForeignWrite);
                    }
                    Ok(atoms::ok().encode(env))
                }
                ffi::SQLITE_BUSY => Ok((atoms::error(), atoms::busy()).encode(env)),
                _ => Err(failure(db)),
            }
        }),
    )
}

/// Compares the wal-index header with what the connection's own commits and
/// checkpoints left (`held`). `mode` 0 checks and answers `:none`,
/// `:advanced` (something else committed; its frames are in the WAL) or
/// `:restarted` (the WAL restarted or the header cannot be read: frames may
/// be gone); 1 takes what the latest check saw as accounted for, once its
/// frames are replicated; 2 takes the header as it is as the baseline.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_foreign_write<'a>(env: Env<'a>, conn: ResourceArc<Conn>, key: u64, mode: u8) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(&conn);
    if let Err(f) = check_user(env, &conn) {
        return f.term(env);
    }
    reply(
        env,
        with_db(&conn, |db| {
            let ctl = &conn.control;
            if !ctl.key_ok(key) || ctl.expect_txn.load(Relaxed) != 0 {
                return Err(Failure::Denied);
            }
            if ctl.exclusive {
                if mode == 2 {
                    // The frames SQLite recovered when it opened the WAL: the
                    // count its hook goes on from.
                    let name = main_filename(db);
                    let wal = format!("{}-wal", name.unwrap_or_default());
                    let frames = crate::wal::committed_frames(std::path::Path::new(&wal))
                        .map_err(|e| Failure::Message(format!("{e:?}")))?;
                    ctl.wal_frames.store(frames, Relaxed);
                }
                return Ok(match mode {
                    0 => atoms::none(),
                    _ => atoms::ok(),
                }
                .encode(env));
            }
            if !ctl.watched {
                return Ok(atoms::none().encode(env));
            }
            let commits = ctl.wal_commits.load(Relaxed);
            Ok(match mode {
                0 => match ctl.check_wal(db) {
                    Verdict::Same => atoms::none(),
                    Verdict::Advanced => atoms::advanced(),
                    Verdict::Restarted => atoms::restarted(),
                }
                .encode(env),
                1 => {
                    ctl.watch.accept(commits);
                    atoms::ok().encode(env)
                }
                _ => {
                    ctl.watch.baseline(ctl.header(db), commits);
                    atoms::ok().encode(env)
                }
            })
        }),
    )
}

/// The main database file of an open connection, read through the file SQLite
/// holds (`SQLITE_FCNTL_FILE_POINTER`): no descriptor is opened or closed, so
/// no lock of the process on the file is dropped. Valid only while the
/// database mutex is held and the connection open.
struct LiveFile(*mut ffi::sqlite3_file);

impl LiveFile {
    /// The methods of the open file.
    fn methods(&self) -> std::io::Result<&ffi::sqlite3_io_methods> {
        // SAFETY: by the contract of `LiveFile` the file is open.
        let file = unsafe { self.0.as_ref() }.ok_or_else(|| std::io::Error::other("no file"))?;
        // SAFETY: an open file points at the methods of its VFS.
        unsafe { file.pMethods.as_ref() }.ok_or_else(|| std::io::Error::other("no methods"))
    }
}

impl crate::capture::DbFile for LiveFile {
    fn len(&self) -> std::io::Result<u64> {
        let mut size: i64 = 0;
        let x_file_size = self
            .methods()?
            .xFileSize
            .ok_or_else(|| std::io::Error::other("no xFileSize"))?;
        // SAFETY: by the contract of `LiveFile` the file is open and `x_file_size`
        // is its method.
        let rc = unsafe { x_file_size(self.0, &mut size) };
        if rc != ffi::SQLITE_OK {
            return Err(std::io::Error::other(format!("xFileSize failed: {rc}")));
        }
        u64::try_from(size).map_err(|_| std::io::Error::other("negative file size"))
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
        let x_read = self
            .methods()?
            .xRead
            .ok_or_else(|| std::io::Error::other("no xRead"))?;
        let too_large = |_| std::io::Error::other("read out of range");
        let len = c_int::try_from(buf.len()).map_err(too_large)?;
        let offset = i64::try_from(offset).map_err(too_large)?;
        // SAFETY: as above; `buf` is writable for its length.
        let rc = unsafe { x_read(self.0, buf.as_mut_ptr().cast(), len, offset) };
        match rc {
            ffi::SQLITE_OK => Ok(()),
            ffi::SQLITE_IOERR_SHORT_READ => Err(std::io::ErrorKind::UnexpectedEof.into()),
            _ => Err(std::io::Error::other(format!("xRead failed: {rc}"))),
        }
    }
}

/// What `sqlite_capture_full` takes besides the connection and the WAL: a map
/// from Elixir.
#[derive(rustler::NifMap)]
struct FullOpts {
    page_size: u32,
    txid: u64,
    timestamp: i64,
    limit: Option<crate::PosTuple>,
}

/// `capture_full` of the database of `conn`, read through the connection's
/// own file (`LiveFile`), the way a cell takes its first snapshot.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_capture_full<'a>(
    env: Env<'a>,
    conn: ResourceArc<Conn>,
    key: u64,
    wal: String,
    opts: FullOpts,
) -> Term<'a> {
    let _t = crate::stats::REPLICATION_CALLS.time_for(&conn);
    if let Err(f) = check_user(env, &conn) {
        return f.term(env);
    }
    reply(
        env,
        with_db(&conn, |db| {
            if !conn.control.key_ok(key) || conn.control.expect_txn.load(Relaxed) != 0 {
                return Err(Failure::Denied);
            }
            let mut file: *mut ffi::sqlite3_file = ptr::null_mut();
            // SAFETY: `db` is live (`with_db`); the mutex keeps another thread
            // from using the connection's file while it is read.
            let mutex = unsafe { ffi::sqlite3_db_mutex(db) };
            // SAFETY: `mutex` is the live connection's own mutex, left below.
            unsafe { ffi::sqlite3_mutex_enter(mutex) };
            // SAFETY: `db` is live and its mutex is held; `file` is a valid
            // out-pointer for SQLITE_FCNTL_FILE_POINTER.
            let rc = unsafe {
                ffi::sqlite3_file_control(
                    db,
                    c"main".as_ptr(),
                    ffi::SQLITE_FCNTL_FILE_POINTER,
                    &mut file as *mut _ as *mut std::ffi::c_void,
                )
            };
            let FullOpts {
                page_size,
                txid,
                timestamp,
                limit,
            } = opts;
            let out = if rc == ffi::SQLITE_OK && !file.is_null() {
                let empty = crate::sums::Sums::default();
                let args = crate::capture::Args {
                    db_path: std::path::Path::new(""),
                    wal_path: std::path::Path::new(&wal),
                    page_size,
                    pos: crate::wal::WalPos::default(),
                    sums: &empty,
                    pre: 0,
                    txid,
                    timestamp,
                    end: None,
                };
                crate::capture::full_live(&args, limit.map(crate::pos_from), &LiveFile(file))
            } else {
                Err(crate::error::Error::Io("the main file is not open".into()))
            };
            // SAFETY: entered above.
            unsafe { ffi::sqlite3_mutex_leave(mutex) };
            Ok(match out {
                Ok(o) => crate::output_term(env, o),
                Err(e) => crate::error_term(env, e),
            })
        }),
    )
}

/// The end of the log of an exclusive connection, which has no wal-index in
/// shared memory: the frames its WAL hook counted, in the WAL generation the
/// file header names. `None` without a WAL file. Nothing else writes the file
/// while the lock is held.
fn exclusive_wal_end(db: *mut ffi::sqlite3, frames: u64) -> Option<WalPos> {
    let name = main_filename(db)?;
    let hdr = crate::wal::read_salts(std::path::Path::new(&format!("{name}-wal"))).ok()??;
    Some(WalPos {
        offset: WAL_HEADER_SIZE + frames * (24 + u64::from(hdr.0)),
        salt1: hdr.1,
        salt2: hdr.2,
        cksum1: 0,
        cksum2: 0,
    })
}

/// The end of the committed log by the wal-index of a cell's own connection:
/// the position past the frame `mxFrame` names, so that a scan of the WAL by
/// path stops there. SQLite writes the header after the frames of a commit,
/// and a commit that fails after its frame reached the file leaves a valid
/// commit frame past it that is no transaction. `None` for a connection that
/// has no header to read.
fn wal_end_pos(ctl: &Control, db: *mut ffi::sqlite3) -> Result<Option<WalPos>, Failure> {
    if ctl.exclusive {
        return Ok(exclusive_wal_end(db, ctl.wal_frames.load(Relaxed)));
    }
    if !ctl.watched {
        return Ok(None);
    }
    let Some(h) = ctl.header(db) else {
        return Err(Failure::Message(
            "the wal-index header is unreadable".into(),
        ));
    };
    let [_, _, size_lo, size_hi] = h[3].to_ne_bytes();
    let size = match u16::from_ne_bytes([size_lo, size_hi]) {
        1 => 65536,
        n => u64::from(n),
    };
    // SQLite keeps the salts as the raw bytes of the WAL header (it copies
    // them with `memcpy`), so the native words are the file's big-endian
    // values read in native order.
    let salt = |w: u32| u32::from_be_bytes(w.to_ne_bytes());
    Ok(Some(WalPos {
        offset: WAL_HEADER_SIZE + u64::from(h[4]) * (24 + size),
        salt1: salt(h[8]),
        salt2: salt(h[9]),
        cksum1: 0,
        cksum2: 0,
    }))
}

/// Runs `f` with the end of the log of `conn` (`wal_end_pos`), for the calls
/// that read the WAL by path and must not read past it: one dirty call, the
/// header is read inside it.
fn with_wal_end<'a>(
    env: Env<'a>,
    conn: &ResourceArc<Conn>,
    key: u64,
    f: impl FnOnce(Option<WalPos>) -> Term<'a>,
) -> Term<'a> {
    if let Err(fail) = check_user(env, conn) {
        return fail.term(env);
    }
    reply(
        env,
        with_db(conn, |db| {
            let ctl = &conn.control;
            if !ctl.key_ok(key) || ctl.expect_txn.load(Relaxed) != 0 {
                return Err(Failure::Denied);
            }
            Ok(f(wal_end_pos(ctl, db)?))
        }),
    )
}

/// `capture_incremental` of the files of `conn`, reading the WAL up to the
/// end its wal-index records.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_capture_incremental<'a>(
    env: Env<'a>,
    conn: ResourceArc<Conn>,
    key: u64,
    db: String,
    wal: String,
    sums: ResourceArc<crate::SumsRes>,
    opts: crate::CaptureOpts,
) -> Term<'a> {
    let _t = crate::stats::REPLICATION_CALLS.time_for(&conn);
    with_wal_end(env, &conn, key, |end| {
        let args = crate::mk_args(&db, &wal, &sums.0, &opts, end);
        match crate::capture::incremental(&args) {
            Ok(Some(o)) => crate::output_term(env, o),
            Ok(None) => atoms::none().encode(env),
            Err(e) => crate::error_term(env, e),
        }
    })
}

/// `wal_pending` of the WAL of `conn`, up to the end its wal-index records.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_wal_pending<'a>(
    env: Env<'a>,
    conn: ResourceArc<Conn>,
    key: u64,
    wal: String,
    page_size: u32,
    pos: crate::PosTuple,
) -> Term<'a> {
    let _t = crate::stats::REPLICATION_CALLS.time_for(&conn);
    with_wal_end(env, &conn, key, |end| {
        match crate::capture::pending(
            std::path::Path::new(&wal),
            page_size,
            crate::pos_from(pos),
            end,
        ) {
            Ok(b) => (atoms::ok(), b).encode(env),
            Err(e) => crate::error_term(env, e),
        }
    })
}
