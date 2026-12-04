use std::ffi::{c_char, c_int, CStr, CString};
use std::ptr;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

use libsqlite3_sys as ffi;

use super::authorizer::{authorize, pragma_allowed};
use super::conn::{close_unused, close_v2, set_lookaside};
use super::control::{check_transaction, now_us, progress, Call, Control, Limits, PROGRESS_OPS};
use super::stmt::{finalize, next_statement, prepare, refuse_tail, starts_ddl, StmtPtr};
use super::value::c_len;
use super::{Failure, TAIL_SHOWN};

/// Opens an in-memory database and runs `sql` for its side effects.
fn mem() -> *mut ffi::sqlite3 {
    let mut db = ptr::null_mut();
    let name = CString::new(":memory:").unwrap();
    // SAFETY: `name` is NUL-terminated and outlives the call.
    let rc = unsafe {
        ffi::sqlite3_open_v2(
            name.as_ptr(),
            &mut db,
            ffi::SQLITE_OPEN_READWRITE,
            ptr::null(),
        )
    };
    assert_eq!(rc, ffi::SQLITE_OK);
    db
}

#[test]
#[cfg_attr(miri, ignore = "calls SQLite")]
fn bundled_build_options() {
    let db = mem();
    // No default foreign keys, math functions present, double quotes are
    // identifiers only.
    for (sql, expected) in [
        ("PRAGMA foreign_keys", 0i64),
        ("SELECT floor(2.5)", 2),
        ("SELECT sqlite_compileoption_used('DQS=0')", 1),
    ] {
        let s = prepare(db, sql.as_bytes()).ok().flatten().expect(sql).0;
        // SAFETY: `s` is a live statement of `db`.
        let rc = unsafe { ffi::sqlite3_step(s) };
        // SAFETY: as above.
        let value = unsafe { ffi::sqlite3_column_int64(s, 0) };
        assert_eq!(rc, ffi::SQLITE_ROW, "{sql}");
        assert_eq!(value, expected, "{sql}");
        finalize(s);
    }
    // SAFETY: `db` is live and not used afterwards.
    unsafe { close_v2(db) };
}

/// Lookaside requests SQLite served from the slots, after a few statements.
fn lookaside_hits(setting: Option<(u32, u32)>) -> i32 {
    let db = mem();
    if let Some((size, slots)) = setting {
        assert_eq!(set_lookaside(db, size, slots), ffi::SQLITE_OK);
    }
    for sql in [
        "CREATE TABLE t (a, b)",
        "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
        "SELECT a, b FROM t WHERE a > 0 ORDER BY b",
    ] {
        assert!(run(db, sql).is_ok(), "{sql}");
    }
    let (mut cur, mut hits) = (0, 0);
    // SAFETY: `db` is live; the status call only reads counters.
    unsafe {
        ffi::sqlite3_db_status(
            db,
            ffi::SQLITE_DBSTATUS_LOOKASIDE_HIT,
            &mut cur,
            &mut hits,
            0,
        )
    };
    close_unused(db);
    hits
}

#[test]
#[cfg_attr(miri, ignore = "calls SQLite")]
fn lookaside_follows_the_setting() {
    assert!(lookaside_hits(None) > 0, "the default has slots");
    assert!(lookaside_hits(Some((1200, 40))) > 0);
    assert!(lookaside_hits(Some((512, 16))) > 0);
    assert_eq!(lookaside_hits(Some((0, 0))), 0, "{{0, 0}} has none");
    assert_eq!(lookaside_hits(Some((1200, 0))), 0);
}

#[test]
fn pragmas_follow_the_mode() {
    for (name, arg, read_only, allowed) in [
        ("wal_checkpoint", None, false, false),
        ("wal_autocheckpoint", Some("1"), false, false),
        ("wal_autocheckpoint", None, true, true),
        ("journal_mode", Some("DELETE"), false, false),
        ("Journal_Mode", Some("wal"), false, true),
        ("journal_mode", Some("wal"), true, false),
        ("foreign_keys", Some("0"), false, true),
        ("foreign_keys", Some("0"), true, false),
        ("foreign_keys", None, true, true),
        ("TABLE_INFO", Some("t"), true, true),
        ("user_version", Some("9"), true, false),
    ] {
        let allowed_now = pragma_allowed(name.as_bytes(), arg.map(str::as_bytes), read_only);
        assert_eq!(allowed_now, allowed, "{name} {arg:?} read_only={read_only}");
    }
}

/// Runs `sql` on a database whose authorizer and progress handler follow
/// `ctl`; `Ok` when it was prepared and ran.
fn run(db: *mut ffi::sqlite3, sql: &str) -> Result<(), ()> {
    let s = prepare(db, sql.as_bytes()).map_err(|_| ())?;
    let Some(StmtPtr(s)) = s else { return Ok(()) };
    // SAFETY: `s` is a live statement of `db`.
    let rc = unsafe { ffi::sqlite3_step(s) };
    finalize(s);
    if rc == ffi::SQLITE_ROW || rc == ffi::SQLITE_DONE {
        Ok(())
    } else {
        Err(())
    }
}

/// Reads pass, and every write is refused, while nothing is flagged.
fn assert_reads_pass_and_writes_fail(db: *mut ffi::sqlite3) {
    let reads = [
        "SELECT * FROM t",
        "PRAGMA user_version",
        "PRAGMA table_info(t)",
        "SELECT * FROM pragma_table_info('t')",
    ];
    let writes = [
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET a = 2",
        "DELETE FROM t",
        "CREATE TABLE u (a)",
        "CREATE INDEX i ON t (a)",
        "ALTER TABLE t ADD COLUMN b",
        "ANALYZE",
        "REINDEX",
        "PRAGMA optimize",
        "PRAGMA incremental_vacuum",
        "PRAGMA cache_size = -64",
        "PRAGMA query_only = OFF",
        "PRAGMA shrink_memory",
        "SAVEPOINT s",
        "BEGIN",
    ];
    for sql in reads {
        assert!(run(db, sql).is_ok(), "{sql}");
    }
    for sql in writes {
        assert!(run(db, sql).is_err(), "{sql} unarmed");
    }
}

/// A flagged call writes (not attach, vacuum or checkpoint); an armed
/// connection writes in the transaction of the library and cannot begin or
/// end one.
fn assert_flagged_and_armed_calls(db: *mut ffi::sqlite3, ctl: &Control) {
    // Not even a flagged call attaches on a connection without `attach`.
    ctl.flagged.store(true, Relaxed);
    assert!(run(db, "ATTACH ':memory:' AS x").is_err());
    assert!(run(db, "VACUUM").is_err());
    assert!(run(db, "PRAGMA wal_checkpoint").is_err());
    assert!(run(db, "INSERT INTO t VALUES (1)").is_ok());
    assert!(run(db, "PRAGMA optimize").is_ok());
    ctl.flagged.store(false, Relaxed);
    // Armed: the transaction of the library writes and cannot begin or end one.
    ctl.expect_txn.store(9, Relaxed);
    assert!(run(db, "INSERT INTO t VALUES (1)").is_ok());
    assert!(run(db, "ANALYZE").is_ok());
    assert!(run(db, "BEGIN").is_err());
    assert!(run(db, "COMMIT").is_err());
}

#[test]
#[cfg_attr(miri, ignore = "calls SQLite")]
fn a_gated_connection_writes_only_in_a_transaction_or_flagged() {
    let db = mem();
    let ctl = Box::new(Control::new(false, 0).gate(7));
    let ctx = &*ctl as *const Control as *mut std::ffi::c_void;
    // SAFETY: `db` is live and `ctl` outlives it.
    unsafe { ffi::sqlite3_set_authorizer(db, Some(authorize), ctx) };

    ctl.flagged.store(true, Relaxed);
    assert!(run(db, "CREATE TABLE t (a)").is_ok());
    assert!(run(db, "CREATE INDEX k ON t (a)").is_ok());
    ctl.flagged.store(false, Relaxed);

    assert_reads_pass_and_writes_fail(db);
    assert_flagged_and_armed_calls(db, &ctl);
    // SAFETY: `db` is live and not used afterwards.
    unsafe { close_v2(db) };
}

#[test]
fn only_the_secret_flags_a_call() {
    let ctl = Control::new(false, 0).gate(7);
    assert!(ctl.flag(7));
    assert!(!ctl.flag(0));
    assert!(!ctl.flag(8));
    ctl.expect_txn.store(1, Relaxed);
    assert!(!ctl.flag(7), "a transaction of the library is open");
    assert!(ctl.key_ok(7) && !ctl.key_ok(0) && !ctl.key_ok(8));
    assert!(
        Control::new(false, 0).key_ok(0),
        "an ungated connection needs no secret"
    );
}

/// Every statement runs.
fn all_ok(db: *mut ffi::sqlite3, sqls: &[&str]) {
    for sql in sqls {
        assert!(run(db, sql).is_ok(), "{sql}");
    }
}

/// Every statement is refused.
fn all_err(db: *mut ffi::sqlite3, sqls: &[&str]) {
    for sql in sqls {
        assert!(run(db, sql).is_err(), "{sql}");
    }
}

#[test]
#[cfg_attr(miri, ignore = "calls SQLite")]
fn the_authorizer_reads_the_connection_mode() {
    let db = mem();
    let ctl = Box::new(Control::new(false, 0));
    let ctx = &*ctl as *const Control as *mut std::ffi::c_void;
    // SAFETY: `db` is live and `ctl` outlives it.
    unsafe { ffi::sqlite3_set_authorizer(db, Some(authorize), ctx) };

    all_ok(db, &["CREATE TABLE t (a)", "BEGIN", "ROLLBACK"]);
    all_err(db, &["ATTACH ':memory:' AS x", "VACUUM"]);

    ctl.read_only.store(true, Relaxed);
    all_ok(
        db,
        &[
            "SELECT * FROM t",
            "PRAGMA table_info(t)",
            "SELECT * FROM pragma_table_info('t')",
        ],
    );
    all_err(
        db,
        &["BEGIN", "SAVEPOINT s", "PRAGMA recursive_triggers(0)"],
    );
    ctl.read_only.store(false, Relaxed);
    all_ok(db, &["PRAGMA recursive_triggers(0)"]);

    // A user's text cannot end the transaction; savepoints are allowed.
    ctl.no_txn_control.store(true, Relaxed);
    all_err(
        db,
        &[
            "BEGIN",
            "BEGIN IMMEDIATE",
            "COMMIT",
            "END",
            "END TRANSACTION",
            "ROLLBACK",
        ],
    );
    all_ok(
        db,
        &[
            "SAVEPOINT s",
            "ROLLBACK TO s",
            "RELEASE s",
            "INSERT INTO t VALUES (1)",
        ],
    );
    ctl.no_txn_control.store(false, Relaxed);
    all_ok(db, &["BEGIN", "ROLLBACK"]);

    // While a transaction of the library is open, no call may control it.
    all_ok(db, &["BEGIN"]);
    ctl.expect_txn.store(1, Relaxed);
    all_err(db, &["BEGIN", "COMMIT", "END", "ROLLBACK"]);
    all_ok(db, &["SAVEPOINT s", "RELEASE s"]);
    ctl.expect_txn.store(0, Relaxed);
    all_ok(db, &["COMMIT"]);

    // SAFETY: `db` is live and not used afterwards.
    unsafe { close_v2(db) };
}

type Seen = Vec<(c_int, Option<String>, Option<String>)>;

unsafe extern "C" fn record(
    ctx: *mut std::ffi::c_void,
    action: c_int,
    a: *const c_char,
    b: *const c_char,
    _: *const c_char,
    _: *const c_char,
) -> c_int {
    let text = |p: *const c_char| {
        // SAFETY: SQLite passes NUL-terminated strings or null.
        (!p.is_null()).then(|| unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned())
    };
    // SAFETY: the context is the `Seen` of the test.
    unsafe { &mut *(ctx as *mut Seen) }.push((action, text(a), text(b)));
    ffi::SQLITE_OK
}

/// The layout `authorize` relies on: transaction control is
/// `SQLITE_TRANSACTION` named BEGIN, COMMIT or ROLLBACK (END is a COMMIT);
/// savepoints are `SQLITE_SAVEPOINT` named BEGIN, RELEASE or ROLLBACK
/// with the savepoint's name second.
#[test]
#[cfg_attr(miri, ignore = "calls SQLite")]
fn the_authorizer_arguments_of_transaction_control() {
    let db = mem();
    let mut seen: Seen = Vec::new();
    let ctx = &mut seen as *mut Seen as *mut std::ffi::c_void;
    // SAFETY: `db` is live and `seen` outlives it.
    unsafe { ffi::sqlite3_set_authorizer(db, Some(record), ctx) };
    let name = |s: &str| Some(s.to_string());
    let txn = ffi::SQLITE_TRANSACTION;
    let sp = ffi::SQLITE_SAVEPOINT;

    for (sql, expected) in [
        ("BEGIN", (txn, name("BEGIN"), None)),
        ("COMMIT", (txn, name("COMMIT"), None)),
        ("END", (txn, name("COMMIT"), None)),
        ("ROLLBACK", (txn, name("ROLLBACK"), None)),
        ("SAVEPOINT s", (sp, name("BEGIN"), name("s"))),
        ("RELEASE s", (sp, name("RELEASE"), name("s"))),
        ("ROLLBACK TO s", (sp, name("ROLLBACK"), name("s"))),
    ] {
        seen.clear();
        let _ = run(db, sql);
        assert_eq!(seen.first(), Some(&expected), "{sql}");
    }
    // SAFETY: `db` is live and not used afterwards.
    unsafe { close_v2(db) };
}

#[test]
#[cfg_attr(miri, ignore = "calls SQLite")]
fn the_progress_handler_stops_a_statement_at_its_deadline() {
    let db = mem();
    let ctl = Box::new(Control::new(false, 0));
    let ctx = &*ctl as *const Control as *mut std::ffi::c_void;
    // SAFETY: `db` is live and `ctl` outlives it.
    unsafe { ffi::sqlite3_progress_handler(db, PROGRESS_OPS, Some(progress), ctx) };
    let sql = "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n \
               WHERE x < 1000000000) SELECT count(*) FROM n";

    assert!(run(db, "SELECT 1").is_ok());
    ctl.deadline.store(now_us() + 50_000, Relaxed);
    let started = Instant::now();
    assert!(run(db, sql).is_err());
    assert!(ctl.timed_out.load(Relaxed));
    assert!(started.elapsed().as_secs() < 5);

    ctl.deadline.store(0, Relaxed);
    assert!(run(db, "SELECT 1").is_ok());
    // SAFETY: `db` is live and not used afterwards.
    unsafe { close_v2(db) };
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(24))]

    /// Whichever way the deadline is set, the call of the statement
    /// (`Call`) arms it: a call's own, or the connection's when the call
    /// sets none (migrations, scripts and the library's own statements).
    /// The statement ends near it and never runs on.
    #[test]
    #[cfg_attr(miri, ignore = "calls SQLite")]
    fn no_statement_runs_past_its_deadline(
        call_ms in proptest::option::of(20u64..120),
        default_ms in 0u64..120,
    ) {
        let expected = call_ms.unwrap_or(default_ms);
        proptest::prop_assume!(expected > 0);
        let db = mem();
        let ctl = Box::new(Control::new(false, default_ms));
        let ctx = &*ctl as *const Control as *mut std::ffi::c_void;
        // SAFETY: `db` is live and `ctl` outlives it.
        unsafe { ffi::sqlite3_progress_handler(db, PROGRESS_OPS, Some(progress), ctx) };
        let limits = Limits { timeout_ms: call_ms.unwrap_or(0), ..Limits::default() };

        let started = Instant::now();
        let ran = {
            let _call = Call::new(&ctl, db, &limits);
            run(db, "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n \
                     WHERE x < 1000000000) SELECT count(*) FROM n")
        };
        let took = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

        proptest::prop_assert!(ran.is_err());
        proptest::prop_assert!(ctl.timed_out.load(Relaxed));
        proptest::prop_assert!(took >= expected, "stopped after {took} ms, before {expected}");
        proptest::prop_assert!(took < expected + 1000, "ran {took} ms for {expected}");
        // SAFETY: `db` is live and not used afterwards.
        unsafe { close_v2(db) };
    }
}

#[test]
#[cfg_attr(miri, ignore = "calls SQLite")]
fn only_blank_text_may_follow_a_statement() {
    let db = mem();
    let next = |sql: &str| next_statement(db, sql.as_bytes()).ok().expect(sql);
    let kinds = |sql: &str| {
        let (stmt, end) = next(sql);
        let tail = &sql.as_bytes()[end..];
        let found = stmt.map(|StmtPtr(s)| finalize(s)).is_some();
        (found, refuse_tail(db, tail).is_ok())
    };
    for (sql, statement, tail_ok) in [
        ("SELECT 1", true, true),
        ("SELECT 1;", true, true),
        ("SELECT 1; \n", true, true),
        ("SELECT 1; -- c", true, true),
        ("SELECT 1 /* c */; ; /* d */", true, true),
        ("; SELECT 1", true, true),
        (";;; /* c */ SELECT 1; ;", true, true),
        ("", false, true),
        (" ; -- c", false, true),
        ("SELECT 1; SELECT 2", true, false),
        ("SELECT 1; nonsense", true, false),
        ("SELECT 1; COMMIT", true, false),
    ] {
        assert_eq!(kinds(sql), (statement, tail_ok), "{sql:?}");
    }
    let long = format!("SELECT 1; SELECT '{}'", "x".repeat(500));
    // The statement the first call prepared is finalized, or it would leak.
    let (stmt, end) = next(&long);
    if let Some(StmtPtr(s)) = stmt {
        finalize(s);
    }
    match refuse_tail(db, &long.as_bytes()[end..]) {
        Err(Failure::Multiple(tail)) => {
            assert!(tail.len() <= TAIL_SHOWN + 3 && tail.ends_with("..."))
        }
        _ => panic!("tail accepted"),
    }
    // SAFETY: `db` is live and not used afterwards.
    unsafe { close_v2(db) };
}

#[test]
fn a_schema_statement_starts_with_create_drop_or_alter() {
    for (sql, ddl) in [
        ("CREATE TABLE t (a)", true),
        ("  drop table t", true),
        ("-- c\nAlter TABLE t ADD b", true),
        ("/* x */ create /* y */ index i on t(a)", true),
        ("\u{FEFF}CREATE TABLE t (a)", true),
        (
            "\u{FEFF}\u{FEFF} /* c */ \u{FEFF}create view v as select 1",
            true,
        ),
        ("INSERT INTO t VALUES (1)", false),
        ("WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c", false),
        ("EXPLAIN CREATE TABLE t (a)", false),
        ("createx", false),
        ("create_table", false),
        ("COMMIT", false),
        ("", false),
        ("/* create */ SELECT 1", false),
        ("-- create", false),
        ("/* create", false),
    ] {
        assert_eq!(starts_ddl(sql.as_bytes()), ddl, "{sql:?}");
    }
}

#[test]
#[cfg_attr(miri, ignore = "calls SQLite")]
fn a_statement_does_not_run_once_the_expected_transaction_ended() {
    let db = mem();
    let ctl = Control::new(false, 0);
    assert!(check_transaction(&ctl, db).is_ok());
    assert!(run(db, "CREATE TABLE t (a)").is_ok());
    assert!(run(db, "BEGIN").is_ok());
    ctl.expect_txn.store(1, Relaxed);
    assert!(check_transaction(&ctl, db).is_ok());
    assert!(run(db, "COMMIT").is_ok());
    assert!(matches!(
        check_transaction(&ctl, db),
        Err(Failure::TransactionEnded)
    ));
    ctl.expect_txn.store(0, Relaxed);
    assert!(check_transaction(&ctl, db).is_ok());
    // SAFETY: `db` is live and not used afterwards.
    unsafe { close_v2(db) };
}

#[test]
fn lengths_over_an_int_are_refused() {
    assert!(c_len(c_int::MAX as usize).is_ok());
    assert!(c_len(c_int::MAX as usize + 1).is_err());
}
