//! SQLite authorizer callback and pragma policy.

use std::ffi::{c_char, c_int, CStr};
use std::sync::atomic::Ordering::Relaxed;

use libsqlite3_sys as ffi;

use crate::guard::guard;
use crate::held;

use super::Control;

/// Pragmas that only describe the schema. A read-only call may give them an
/// argument (`PRAGMA table_info(t)`); every other pragma with an argument
/// sets something.
const INTROSPECTION: [&[u8]; 16] = [
    b"table_info",
    b"table_xinfo",
    b"table_list",
    b"index_list",
    b"index_info",
    b"index_xinfo",
    b"foreign_key_list",
    b"foreign_key_check",
    b"function_list",
    b"collation_list",
    b"module_list",
    b"pragma_list",
    b"database_list",
    b"integrity_check",
    b"quick_check",
    b"compile_options",
];

/// Whether the file name an `ATTACH` gives is a file that a cell holds.
fn attaches_held(name: *const c_char) -> bool {
    if name.is_null() {
        return false;
    }
    // SAFETY: for ATTACH SQLite passes a NUL-terminated name.
    let name = unsafe { CStr::from_ptr(name) };
    held::attach_refused(name.to_bytes())
}

/// Decides every statement of the connection when it is prepared, whatever
/// its syntax (virtual tables prepare theirs when they run, so the read-only
/// flag stays up for the whole call). A panic denies the statement. Every
/// action code is decided; an unknown one is denied.
///
/// - A gated connection (`Control::gate`) reads outside the transaction of
///   the library: reads, selects, functions and the pragmas that only read
///   (`pragma_reads`) are allowed; every other action, among them every
///   pragma with an argument that is not introspection, `ATTACH`, `DETACH`,
///   `VACUUM`, `ANALYZE`, `REINDEX`, `PRAGMA optimize` and `incremental_vacuum`, needs the
///   transaction or a flagged call (`Control::flag`).
/// - Always: the pragmas that would checkpoint, turn automatic checkpoints
///   back on or leave WAL mode: WAL frames reach the database file only
///   through `sqlite_checkpoint` (design §6).
/// - Unless the connection was opened with `attach: true`, or in a read-only
///   call: `ATTACH` and `DETACH`, which `VACUUM` also raises. An attached
///   file is another cell's data or a file the SQL creates.
/// - `ATTACH` of a file that a cell holds open read-write is denied (`held`).
/// - In a read-only call: transaction and savepoint statements, and every
///   pragma with an argument except the introspection ones.
/// - In a call that runs a user's text (`no_txn_control`), and in every call
///   while a transaction of the library is open (`expect_txn`), except the
///   final statement of `sqlite_finish_transaction` (`finishing`): `BEGIN`,
///   `COMMIT`, `END` and `ROLLBACK` (`SQLITE_TRANSACTION`). Savepoints stay:
///   `ROLLBACK TO` and `RELEASE` are `SQLITE_SAVEPOINT` and never end the
///   transaction.
pub(crate) unsafe extern "C" fn authorize(
    ctx: *mut std::ffi::c_void,
    action: c_int,
    name: *const c_char,
    arg: *const c_char,
    _: *const c_char,
    _: *const c_char,
) -> c_int {
    guard("authorize", ffi::SQLITE_DENY, || {
        // SAFETY: the context is the `Control` of this connection (see there).
        let ctl = unsafe { &*(ctx as *const Control) };
        let read_only = ctl.read_only.load(Relaxed);
        // A gated connection writes only inside the transaction of the
        // library or in a flagged call.
        let writes = !ctl.gated || ctl.expect_txn.load(Relaxed) != 0 || ctl.flagged.load(Relaxed);
        let allowed = match action {
            ffi::SQLITE_READ
            | ffi::SQLITE_SELECT
            | ffi::SQLITE_FUNCTION
            | ffi::SQLITE_RECURSIVE => true,
            // A held file is not attached read-write, as it is not opened.
            ffi::SQLITE_ATTACH => ctl.allow_attach && !read_only && writes && !attaches_held(name),
            ffi::SQLITE_DETACH => ctl.allow_attach && !read_only && writes,
            ffi::SQLITE_TRANSACTION => {
                ctl.finishing.load(Relaxed)
                    || (!read_only
                        && writes
                        && !ctl.no_txn_control.load(Relaxed)
                        && ctl.expect_txn.load(Relaxed) == 0)
            }
            ffi::SQLITE_SAVEPOINT => !read_only && writes,
            ffi::SQLITE_PRAGMA if !name.is_null() => {
                // SAFETY: for a pragma SQLite passes NUL-terminated names,
                // `arg` possibly null.
                let name = unsafe { CStr::from_ptr(name) }.to_bytes();
                // SAFETY: as above.
                let arg = (!arg.is_null()).then(|| unsafe { CStr::from_ptr(arg) }.to_bytes());
                pragma_allowed(name, arg, read_only) && (writes || pragma_reads(name, arg))
            }
            ffi::SQLITE_CREATE_INDEX
            | ffi::SQLITE_CREATE_TABLE
            | ffi::SQLITE_CREATE_TEMP_INDEX
            | ffi::SQLITE_CREATE_TEMP_TABLE
            | ffi::SQLITE_CREATE_TEMP_TRIGGER
            | ffi::SQLITE_CREATE_TEMP_VIEW
            | ffi::SQLITE_CREATE_TRIGGER
            | ffi::SQLITE_CREATE_VIEW
            | ffi::SQLITE_CREATE_VTABLE
            | ffi::SQLITE_DELETE
            | ffi::SQLITE_DROP_INDEX
            | ffi::SQLITE_DROP_TABLE
            | ffi::SQLITE_DROP_TEMP_INDEX
            | ffi::SQLITE_DROP_TEMP_TABLE
            | ffi::SQLITE_DROP_TEMP_TRIGGER
            | ffi::SQLITE_DROP_TEMP_VIEW
            | ffi::SQLITE_DROP_TRIGGER
            | ffi::SQLITE_DROP_VIEW
            | ffi::SQLITE_DROP_VTABLE
            | ffi::SQLITE_INSERT
            | ffi::SQLITE_UPDATE
            | ffi::SQLITE_ALTER_TABLE
            | ffi::SQLITE_REINDEX
            | ffi::SQLITE_ANALYZE => writes,
            // `SQLITE_COPY`, a pragma without a name and any code a newer
            // SQLite adds.
            _ => false,
        };
        if allowed {
            ffi::SQLITE_OK
        } else {
            ffi::SQLITE_DENY
        }
    })
}

/// Pragmas that only read when they have no argument: the ones a gated
/// connection answers outside a transaction. Introspection pragmas read with
/// an argument too.
const READING: [&[u8]; 36] = [
    b"analysis_limit",
    b"application_id",
    b"auto_vacuum",
    b"automatic_index",
    b"busy_timeout",
    b"cache_size",
    b"cell_size_check",
    b"data_version",
    b"defer_foreign_keys",
    b"encoding",
    b"foreign_keys",
    b"freelist_count",
    b"fullfsync",
    b"hard_heap_limit",
    b"journal_mode",
    b"journal_size_limit",
    b"legacy_alter_table",
    b"locking_mode",
    b"max_page_count",
    b"mmap_size",
    b"page_count",
    b"page_size",
    b"query_only",
    b"read_uncommitted",
    b"recursive_triggers",
    b"schema_version",
    b"secure_delete",
    b"soft_heap_limit",
    b"synchronous",
    b"temp_store",
    b"threads",
    b"trusted_schema",
    b"user_version",
    b"wal_autocheckpoint",
    b"writable_schema",
    b"checkpoint_fullfsync",
];

/// Whether the pragma only reads: introspection with any argument, or a
/// reading pragma without one.
fn pragma_reads(name: &[u8], arg: Option<&[u8]>) -> bool {
    INTROSPECTION.iter().any(|p| name.eq_ignore_ascii_case(p))
        || (arg.is_none() && READING.iter().any(|p| name.eq_ignore_ascii_case(p)))
}

pub(super) fn pragma_allowed(name: &[u8], arg: Option<&[u8]>, read_only: bool) -> bool {
    if name.eq_ignore_ascii_case(b"wal_checkpoint") {
        false
    } else if name.eq_ignore_ascii_case(b"locking_mode") {
        // The library sets it when it opens a cell's connection.
        arg.is_none()
    } else if name.eq_ignore_ascii_case(b"wal_autocheckpoint") {
        arg.is_none()
    } else if name.eq_ignore_ascii_case(b"journal_mode") {
        arg.is_none_or(|a| a.eq_ignore_ascii_case(b"wal")) && !(read_only && arg.is_some())
    } else {
        !read_only || arg.is_none() || INTROSPECTION.iter().any(|p| name.eq_ignore_ascii_case(p))
    }
}
