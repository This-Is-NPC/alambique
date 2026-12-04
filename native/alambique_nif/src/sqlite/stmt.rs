//! Statement preparation, stepping, DDL detection, and execution NIFs.

use std::ffi::{c_char, CStr, CString};
use std::ptr;
use std::sync::atomic::Ordering::Relaxed;

use libsqlite3_sys as ffi;
use rustler::{Binary, Encoder, Env, ResourceArc, Term};

use super::conn::{check_user, with_db};
use super::control::{check_transaction, Call, Limits, Slot};
use super::value::{bind_all, c_len, column_names, row, row_bytes};
use super::{atoms, failure, reply, Conn, Control, Failure, Outcome};

pub(super) struct StmtPtr(pub(super) *mut ffi::sqlite3_stmt);

// SAFETY: a statement is only used by the call that prepared it, and SQLite
// is serialized.
unsafe impl Send for StmtPtr {}

/// Finalizes a statement that its owner took out of its slot.
pub(super) fn finalize(s: *mut ffi::sqlite3_stmt) {
    // SAFETY: the owner held the only pointer to a live statement.
    unsafe { ffi::sqlite3_finalize(s) };
}

/// Finalizes the statement when dropped.
pub(super) struct Finalize(pub(super) *mut ffi::sqlite3_stmt);

impl Drop for Finalize {
    fn drop(&mut self) {
        finalize(self.0);
    }
}

/// Steps to the end and returns every row, up to the limits.
fn all_rows<'a>(
    env: Env<'a>,
    db: *mut ffi::sqlite3,
    s: *mut ffi::sqlite3_stmt,
    ctl: &Control,
    limits: &Limits,
) -> Result<Term<'a>, Failure> {
    let mut rows: Vec<Term> = Vec::new();
    let mut bytes = 0u64;
    loop {
        // SAFETY: `s` is a live statement of `db`.
        match unsafe { ffi::sqlite3_step(s) } {
            ffi::SQLITE_ROW => {
                bytes += row_bytes(s);
                if (limits.max_rows > 0 && rows.len() as u64 >= limits.max_rows)
                    || (limits.max_bytes > 0 && bytes > limits.max_bytes)
                {
                    return Err(Failure::TooLarge);
                }
                rows.push(row(env, s));
            }
            ffi::SQLITE_DONE => return Ok(rows.encode(env)),
            ffi::SQLITE_INTERRUPT if ctl.timed_out.load(Relaxed) => return Err(Failure::Timeout),
            ffi::SQLITE_TOOBIG if limits.max_bytes > 0 => return Err(Failure::TooLarge),
            _ => return Err(failure(db)),
        }
    }
}

/// Prepares the first statement of `sql`: the statement (`None` for blank
/// text, comments or a lone `;`) and the bytes it consumed.
fn prepare_at(db: *mut ffi::sqlite3, sql: &[u8]) -> Result<(Option<StmtPtr>, usize), Failure> {
    let len = c_len(sql.len())?;
    let mut s: *mut ffi::sqlite3_stmt = ptr::null_mut();
    let mut tail: *const c_char = ptr::null();
    // SAFETY: `db` is a live connection; `sql` is valid for its length.
    let rc = unsafe {
        ffi::sqlite3_prepare_v2(db, sql.as_ptr() as *const c_char, len, &mut s, &mut tail)
    };
    if rc != ffi::SQLITE_OK {
        return Err(failure(db));
    }
    let used = if tail.is_null() {
        sql.len()
    } else {
        // `tail` points into `sql`.
        (tail as usize - sql.as_ptr() as usize).min(sql.len())
    };
    Ok((if s.is_null() { None } else { Some(StmtPtr(s)) }, used))
}

/// The first statement of `sql` that is not empty, and the bytes up to its
/// end (`;` included). `None` when only blanks, comments and `;` are there.
pub(super) fn next_statement(
    db: *mut ffi::sqlite3,
    sql: &[u8],
) -> Result<(Option<StmtPtr>, usize), Failure> {
    let mut at = 0;
    while let Some(rest) = sql
        .get(at..)
        .filter(|rest| !rest.iter().all(u8::is_ascii_whitespace))
    {
        let (stmt, used) = prepare_at(db, rest)?;
        at += used;
        if stmt.is_some() || used == 0 {
            return Ok((stmt, at));
        }
    }
    Ok((None, sql.len()))
}

/// Refuses the text after the statement, unless it holds no statement: the
/// rest of a call is never silently ignored.
pub(super) fn refuse_tail(db: *mut ffi::sqlite3, tail: &[u8]) -> Result<(), Failure> {
    match next_statement(db, tail) {
        Ok((None, _)) => Ok(()),
        Ok((Some(StmtPtr(s)), _)) => {
            finalize(s);
            Err(Failure::tail(tail))
        }
        Err(_) => Err(Failure::tail(tail)),
    }
}

/// Whether the statement that SQLite delimited starts with `CREATE`, `DROP` or
/// `ALTER`, after the blanks and comments SQLite skips (the UTF-8 BOM is one).
/// The text is one statement already, so nothing can follow the keyword that
/// the caller does not see.
pub(super) fn starts_ddl(text: &[u8]) -> bool {
    let mut rest = text;
    loop {
        rest = match rest {
            [b' ' | b'\t' | b'\n' | 0x0c | b'\r', tail @ ..] => tail,
            [0xEF, 0xBB, 0xBF, tail @ ..] => tail,
            [b'-', b'-', tail @ ..] => match tail.iter().position(|&c| c == b'\n') {
                Some(n) => tail.get(n + 1..).unwrap_or_default(),
                None => &[],
            },
            [b'/', b'*', tail @ ..] => match tail.windows(2).position(|w| w == b"*/") {
                Some(n) => tail.get(n + 2..).unwrap_or_default(),
                None => &[],
            },
            _ => break,
        }
    }
    let word: Vec<u8> = rest
        .iter()
        .take_while(|c| c.is_ascii_alphanumeric() || **c == b'_')
        .map(u8::to_ascii_lowercase)
        .collect();
    matches!(word.as_slice(), b"create" | b"drop" | b"alter")
}

/// `starts_ddl` for Elixir, so a statement is decided to be schema by the same
/// code that `sqlite_script` refuses a statement with. It never touches
/// SQLite, so it is not counted in `SQLITE_CALLS`.
#[rustler::nif]
fn sqlite_starts_ddl(sql: Binary) -> bool {
    starts_ddl(sql.as_slice())
}

#[cfg(test)]
pub(super) fn prepare(db: *mut ffi::sqlite3, sql: &[u8]) -> Result<Option<StmtPtr>, Failure> {
    prepare_at(db, sql).map(|(stmt, _)| stmt)
}

/// Runs one or more statements without reading rows. `no_txn_control` says
/// the text is a user's: transaction control is refused (see `authorize`).
/// `key` is the secret of a gated connection when the statements may write
/// outside a transaction of the library.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_execute<'a>(
    env: Env<'a>,
    conn: ResourceArc<Conn>,
    sql: Binary,
    no_txn_control: bool,
    key: u64,
) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(&conn);
    let run = || -> Outcome<'a> {
        check_user(env, &conn)?;
        let sql = CString::new(sql.as_slice()).map_err(|_| Failure::NulInStatement)?;
        with_db(&conn, |db| {
            check_transaction(&conn.control, db)?;
            let limits = Limits {
                no_txn_control,
                flagged: conn.control.flag(key),
                ..Limits::default()
            };
            let _call = Call::new(&conn.control, db, &limits);
            exec(db, &conn.control, &sql)?;
            Ok(atoms::ok().encode(env))
        })
    };
    reply(env, run())
}

/// Runs the statements of `sql` without reading rows. Called with the lock
/// held, inside a `Call`.
pub(super) fn exec(db: *mut ffi::sqlite3, ctl: &Control, sql: &CStr) -> Result<(), Failure> {
    // SAFETY: `db` is live and `sql` is NUL-terminated.
    let rc = unsafe { ffi::sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()) };
    if rc == ffi::SQLITE_OK {
        Ok(())
    } else if rc == ffi::SQLITE_INTERRUPT && ctl.timed_out.load(Relaxed) {
        Err(Failure::Timeout)
    } else {
        Err(failure(db))
    }
}

/// Prepares, binds, runs and finalizes one statement: `{:ok, columns, rows}`.
/// Text after the statement that holds another statement is refused with
/// `{:error, {:multiple_statements, tail}}` before anything runs.
/// `limits` is `{read_only, timeout_ms, max_rows, max_bytes, max_concurrent,
/// no_txn_control, key}`, 0 for no limit (`no_txn_control` as in `sqlite_execute`); over `max_concurrent` user statements running the call
/// gives `{:error, :busy}` without touching the connection.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_run<'a>(
    env: Env<'a>,
    conn: ResourceArc<Conn>,
    sql: Binary,
    params: Term<'a>,
    limits: (bool, u64, u64, u64, u64, bool, u64),
) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(&conn);
    let max_concurrent = limits.4;
    let limits = Limits {
        read_only: limits.0,
        no_txn_control: limits.5,
        flagged: conn.control.flag(limits.6),
        timeout_ms: limits.1,
        max_rows: limits.2,
        max_bytes: limits.3,
    };
    let run = || -> Outcome<'a> {
        check_user(env, &conn)?;
        if sql.as_slice().contains(&0) {
            return Err(Failure::NulInStatement);
        }
        let _slot = Slot::take(max_concurrent)?;
        with_db(&conn, |db| {
            check_transaction(&conn.control, db)?;
            let _call = Call::new(&conn.control, db, &limits);
            let sql = sql.as_slice();
            let (stmt, end) = next_statement(db, sql)?;
            let Some(StmtPtr(s)) = stmt else {
                return Ok((atoms::ok(), Vec::<Term>::new(), Vec::<Term>::new()).encode(env));
            };
            let _guard = Finalize(s);
            refuse_tail(
                db,
                sql.get(end..)
                    .ok_or_else(|| Failure::Message("statement end".into()))?,
            )?;
            bind_all(db, s, params)?;
            let columns = column_names(env, s);
            let rows = all_rows(env, db, s, &conn.control, &limits)?;
            Ok((atoms::ok(), columns, rows).encode(env))
        })
    };
    reply(env, run())
}

/// Runs a user's script of schema statements, one at a time as SQLite
/// delimits them (the tail of each prepare), without reading rows. A statement
/// that is not `CREATE`, `DROP` or `ALTER` is refused before it runs with
/// `{:error, {:not_ddl, statement}}` and nothing after it runs. Transaction
/// control is refused as in a call with `no_txn_control`.
#[rustler::nif(schedule = "DirtyIo")]
fn sqlite_script<'a>(env: Env<'a>, conn: ResourceArc<Conn>, sql: Binary) -> Term<'a> {
    let _t = crate::stats::SQLITE_CALLS.time_for(&conn);
    let run = || -> Outcome<'a> {
        check_user(env, &conn)?;
        let sql = sql.as_slice();
        if sql.contains(&0) {
            return Err(Failure::NulInStatement);
        }
        with_db(&conn, |db| {
            let limits = Limits {
                no_txn_control: true,
                ..Limits::default()
            };
            let _call = Call::new(&conn.control, db, &limits);
            let mut at = 0;
            while let Some(rest) = sql.get(at..).filter(|rest| !rest.is_empty()) {
                check_transaction(&conn.control, db)?;
                let (stmt, used) = prepare_at(db, rest)?;
                let text = rest
                    .get(..used)
                    .ok_or_else(|| Failure::Message("statement end".into()))?;
                at += used;
                let Some(StmtPtr(s)) = stmt else {
                    if used == 0 {
                        break;
                    }
                    continue;
                };
                let _guard = Finalize(s);
                if !starts_ddl(text) {
                    return Err(Failure::NotDdl(Failure::shown(text)));
                }
                step_to_end(db, s, &conn.control)?;
            }
            Ok(atoms::ok().encode(env))
        })
    };
    reply(env, run())
}

/// Steps `s` to its end, dropping the rows.
fn step_to_end(
    db: *mut ffi::sqlite3,
    s: *mut ffi::sqlite3_stmt,
    ctl: &Control,
) -> Result<(), Failure> {
    loop {
        // SAFETY: `s` is a live statement of `db`.
        match unsafe { ffi::sqlite3_step(s) } {
            ffi::SQLITE_ROW => {}
            ffi::SQLITE_DONE => return Ok(()),
            ffi::SQLITE_INTERRUPT if ctl.timed_out.load(Relaxed) => return Err(Failure::Timeout),
            _ => return Err(failure(db)),
        }
    }
}
