//! SQLite connections and statements as NIF resources.
//!
//! One bundled SQLite serves every cell, so the Alambique VFS (`vfs`) lives in
//! the same library as the queries. All calls that can block run on dirty
//! schedulers. SQLite runs in serialized mode: a connection may be used from
//! any thread, and `interrupt` may be called while another thread steps.

mod authorizer;
mod conn;
mod control;
// The call that reads the feed's rows and sends their JSON to a process.
#[path = "../feed_rows.rs"]
mod feed_rows;
mod stmt;
mod txn;
mod value;

#[cfg(test)]
mod tests;

use std::ffi::CStr;

use libsqlite3_sys as ffi;
use rustler::{Encoder, Env, Term};

pub(crate) use authorizer::authorize;
pub(crate) use conn::{open, OpenOpts};
pub use conn::{Conn, Kept};
pub(crate) use control::Control;
#[cfg(feature = "test-panic")]
pub(crate) use txn::finish_armed;
pub(crate) use value::column_data;

// Items `feed_rows` imports from `super`.
use conn::{check_user, with_db};
use control::{check_transaction, Call, Limits};
use stmt::{next_statement, refuse_tail, Finalize, StmtPtr};
use value::{binary, bind_all};

mod atoms {
    rustler::atoms! {
        ok, error, blob, nil, undefined, idle, transaction,
        connection_closed, argument_error, busy, disk_full,
        statement_timeout, result_too_large, not_authorized, multiple_statements, transaction_ended, cache_used,
        schema_used, stmt_used, lookaside_used, nul_in_statement, not_ddl, query_only, not_owner,
        held_by_cell, foreign_write, none, advanced, restarted, bad_table, sender_gone, missing,
        same, changed,
    }
}

/// What of a refused tail the error carries.
const TAIL_SHOWN: usize = 100;

/// Why a call failed: a term to return as `{:error, term}`.
enum Failure {
    Closed,
    Message(String),
    Argument(String),
    Timeout,
    TooLarge,
    Denied,
    NotOwner,
    Multiple(String),
    NotDdl(String),
    NulInStatement,
    TransactionEnded,
    Busy,
    DiskFull,
    /// A cell holds the file read-write (`held`).
    HeldByCell,
    /// The wal-index header is not what the connection's own writes left.
    ForeignWrite,
    /// The `COMMIT` ran and the `PRAGMA query_only = ON` after it failed.
    QueryOnly(Box<Failure>),
    /// A captured table name that is not UTF-8 (`feed_rows`).
    BadTable,
    /// The process that was to receive the rows had ended (`feed_rows`).
    SenderGone,
}

impl Failure {
    fn term<'a>(self, env: Env<'a>) -> Term<'a> {
        (atoms::error(), self.reason(env)).encode(env)
    }

    fn reason<'a>(self, env: Env<'a>) -> Term<'a> {
        match self {
            Failure::Closed => atoms::connection_closed().encode(env),
            Failure::Message(m) => m.encode(env),
            Failure::Argument(m) => (atoms::argument_error(), m).encode(env),
            Failure::Timeout => atoms::statement_timeout().encode(env),
            Failure::TooLarge => atoms::result_too_large().encode(env),
            Failure::Denied => atoms::not_authorized().encode(env),
            Failure::NotOwner => atoms::not_owner().encode(env),
            Failure::TransactionEnded => atoms::transaction_ended().encode(env),
            Failure::Multiple(tail) => (atoms::multiple_statements(), tail).encode(env),
            Failure::NotDdl(text) => (atoms::not_ddl(), text).encode(env),
            Failure::NulInStatement => atoms::nul_in_statement().encode(env),
            Failure::Busy => atoms::busy().encode(env),
            Failure::DiskFull => atoms::disk_full().encode(env),
            Failure::HeldByCell => atoms::held_by_cell().encode(env),
            Failure::ForeignWrite => atoms::foreign_write().encode(env),
            Failure::QueryOnly(inner) => (atoms::query_only(), inner.reason(env)).encode(env),
            Failure::BadTable => atoms::bad_table().encode(env),
            Failure::SenderGone => atoms::sender_gone().encode(env),
        }
    }

    /// The start of `text`, trimmed, for an error message.
    fn shown(text: &[u8]) -> String {
        let text = String::from_utf8_lossy(text);
        let text = text.trim();
        let shown: String = text.chars().take(TAIL_SHOWN).collect();
        if shown.len() < text.len() {
            shown + "..."
        } else {
            shown
        }
    }

    /// `Multiple` with the start of `tail`, trimmed.
    fn tail(tail: &[u8]) -> Failure {
        Failure::Multiple(Self::shown(tail))
    }
}

type Outcome<'a> = Result<Term<'a>, Failure>;

fn reply<'a>(env: Env<'a>, outcome: Outcome<'a>) -> Term<'a> {
    outcome.unwrap_or_else(|f| f.term(env))
}

fn message(db: *mut ffi::sqlite3) -> String {
    // SAFETY: `db` is a live connection.
    let msg = unsafe { ffi::sqlite3_errmsg(db) };
    // SAFETY: `sqlite3_errmsg` returns a NUL-terminated string that is valid
    // until the next call on `db`.
    unsafe { CStr::from_ptr(msg) }
        .to_string_lossy()
        .into_owned()
}

/// The failure of the latest call on `db`, told by its result code: the
/// authorizer's refusal, a full disk (`SQLITE_FULL`, which an `ENOSPC` of the
/// database, the WAL or a temporary file becomes), or SQLite's message.
fn failure(db: *mut ffi::sqlite3) -> Failure {
    // SAFETY: `db` is a live connection.
    match unsafe { ffi::sqlite3_errcode(db) } & 0xff {
        ffi::SQLITE_AUTH => Failure::Denied,
        ffi::SQLITE_FULL => Failure::DiskFull,
        _ => Failure::Message(message(db)),
    }
}
