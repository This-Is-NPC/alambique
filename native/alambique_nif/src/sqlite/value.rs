//! Conversion between SQLite column values/parameters and Elixir terms.

use std::ffi::{c_int, CStr};

use libsqlite3_sys as ffi;
use rustler::{Atom, Binary, Encoder, Env, NewBinary, Term, TermType};

use super::{atoms, message, Failure};

pub(super) fn binary<'a>(env: Env<'a>, bytes: &[u8]) -> Term<'a> {
    let mut b = NewBinary::new(env, bytes.len());
    b.as_mut_slice().copy_from_slice(bytes);
    Binary::from(b).to_term(env)
}

/// The bytes of a text or blob column, valid until the next call on `s`.
pub(crate) fn column_data<'s>(s: *mut ffi::sqlite3_stmt, i: c_int) -> &'s [u8] {
    // SAFETY: `s` is a live statement positioned on a row and `i` is a column
    // index.
    let data = unsafe { ffi::sqlite3_column_blob(s, i) }.cast::<u8>();
    // SAFETY: as above; the length is read after the blob.
    let len = unsafe { ffi::sqlite3_column_bytes(s, i) };
    let len = usize::try_from(len).unwrap_or(0);
    if data.is_null() || len == 0 {
        &[]
    } else {
        // SAFETY: SQLite holds `len` bytes at `data` until the next call on `s`.
        unsafe { std::slice::from_raw_parts(data, len) }
    }
}

fn column<'a>(env: Env<'a>, s: *mut ffi::sqlite3_stmt, i: c_int) -> Term<'a> {
    // SAFETY: `s` is a live statement positioned on a row and `i` is a column
    // index.
    match unsafe { ffi::sqlite3_column_type(s, i) } {
        // SAFETY: as above.
        ffi::SQLITE_INTEGER => unsafe { ffi::sqlite3_column_int64(s, i) }.encode(env),
        // SAFETY: as above.
        ffi::SQLITE_FLOAT => unsafe { ffi::sqlite3_column_double(s, i) }.encode(env),
        ffi::SQLITE_TEXT | ffi::SQLITE_BLOB => binary(env, column_data(s, i)),
        _ => atoms::nil().encode(env),
    }
}

fn column_count(s: *mut ffi::sqlite3_stmt) -> c_int {
    // SAFETY: `s` is a live statement.
    unsafe { ffi::sqlite3_column_count(s) }
}

pub(super) fn row<'a>(env: Env<'a>, s: *mut ffi::sqlite3_stmt) -> Term<'a> {
    let n = column_count(s);
    let cells: Vec<Term> = (0..n).map(|i| column(env, s, i)).collect();
    cells.encode(env)
}

pub(super) fn column_names<'a>(env: Env<'a>, s: *mut ffi::sqlite3_stmt) -> Term<'a> {
    let n = column_count(s);
    let names: Vec<Term> = (0..n)
        .map(|i| {
            // SAFETY: `s` is a live statement and `i` a column index.
            let name = unsafe { ffi::sqlite3_column_name(s, i) };
            if name.is_null() {
                binary(env, &[])
            } else {
                // SAFETY: the name is NUL-terminated and valid until the next
                // call on `s`.
                binary(env, unsafe { CStr::from_ptr(name) }.to_bytes())
            }
        })
        .collect();
    names.encode(env)
}

/// Bytes a row adds to the result: text and blobs by length, 8 for the rest.
pub(super) fn row_bytes(s: *mut ffi::sqlite3_stmt) -> u64 {
    (0..column_count(s))
        .map(|i| {
            // SAFETY: `s` is a live statement positioned on a row.
            match unsafe { ffi::sqlite3_column_type(s, i) } {
                ffi::SQLITE_TEXT | ffi::SQLITE_BLOB => {
                    // SAFETY: as above.
                    u64::try_from(unsafe { ffi::sqlite3_column_bytes(s, i) }).unwrap_or(0)
                }
                _ => 8,
            }
        })
        .sum()
}

/// A length for SQLite, which takes an `int`.
pub(super) fn c_len(len: usize) -> Result<c_int, Failure> {
    c_int::try_from(len).map_err(|_| Failure::Argument("value over 2 GiB".into()))
}

/// Binds `params` (a list) to `s`: integers, floats, `nil`, binaries and
/// iodata as text, other atoms as their name, `{:blob, binary | iodata}` as
/// blobs.
pub(super) fn bind_all(
    db: *mut ffi::sqlite3,
    s: *mut ffi::sqlite3_stmt,
    params: Term,
) -> Result<(), Failure> {
    let params: Vec<Term> = params
        .decode()
        .map_err(|_| Failure::Argument("parameters must be a list".into()))?;
    // SAFETY: `s` is a live statement.
    let expected = usize::try_from(unsafe { ffi::sqlite3_bind_parameter_count(s) }).unwrap_or(0);
    if expected != params.len() {
        return Err(Failure::Argument(format!(
            "expected {expected} arguments, got {}",
            params.len()
        )));
    }
    // SAFETY: as above.
    unsafe { ffi::sqlite3_reset(s) };
    for (i, term) in params.into_iter().enumerate() {
        let idx =
            c_int::try_from(i + 1).map_err(|_| Failure::Argument("too many arguments".into()))?;
        let rc = bind_one(s, idx, term)?;
        if rc != ffi::SQLITE_OK {
            return Err(Failure::Message(message(db)));
        }
    }
    Ok(())
}

/// A parameter, as SQLite takes it.
enum Value<'a> {
    Int(i64),
    Float(f64),
    Null,
    Text(&'a [u8]),
    Blob(&'a [u8]),
}

fn bind_value(s: *mut ffi::sqlite3_stmt, idx: c_int, value: Value) -> Result<c_int, Failure> {
    Ok(match value {
        Value::Int(i) => {
            // SAFETY: `s` is a live statement.
            unsafe { ffi::sqlite3_bind_int64(s, idx, i) }
        }
        Value::Float(f) => {
            // SAFETY: `s` is a live statement.
            unsafe { ffi::sqlite3_bind_double(s, idx, f) }
        }
        Value::Null => {
            // SAFETY: `s` is a live statement.
            unsafe { ffi::sqlite3_bind_null(s, idx) }
        }
        Value::Text(b) => {
            let len = c_len(b.len())?;
            // SAFETY: `s` is a live statement; SQLITE_TRANSIENT makes SQLite copy the
            // bytes before the call returns.
            unsafe {
                ffi::sqlite3_bind_text(s, idx, b.as_ptr().cast(), len, ffi::SQLITE_TRANSIENT())
            }
        }
        Value::Blob(b) => {
            let len = c_len(b.len())?;
            // SAFETY: `s` is a live statement; SQLITE_TRANSIENT makes SQLite copy the
            // bytes before the call returns.
            unsafe {
                ffi::sqlite3_bind_blob(s, idx, b.as_ptr().cast(), len, ffi::SQLITE_TRANSIENT())
            }
        }
    })
}

fn iodata(term: Term) -> Option<Binary> {
    match term.get_type() {
        TermType::Binary => term.decode().ok(),
        TermType::List => Binary::from_iolist(term).ok(),
        _ => None,
    }
}

fn bind_one(s: *mut ffi::sqlite3_stmt, idx: c_int, term: Term) -> Result<c_int, Failure> {
    let unsupported = |term: Term| Failure::Argument(format!("unsupported type: {term:?}"));
    // Own the bytes that the value borrows.
    let (text, name, blob);
    let value = match term.get_type() {
        TermType::Integer => Value::Int(term.decode().map_err(|_| unsupported(term))?),
        TermType::Float => Value::Float(term.decode().map_err(|_| unsupported(term))?),
        TermType::Binary | TermType::List => {
            text = iodata(term).ok_or_else(|| unsupported(term))?;
            Value::Text(text.as_slice())
        }
        TermType::Atom => {
            let atom: Atom = term.decode().map_err(|_| unsupported(term))?;
            if atom == atoms::nil() || atom == atoms::undefined() {
                Value::Null
            } else {
                name = term.atom_to_string().map_err(|_| unsupported(term))?;
                Value::Text(name.as_bytes())
            }
        }
        TermType::Tuple => {
            let (tag, bytes): (Atom, Term) = term.decode().map_err(|_| unsupported(term))?;
            if tag != atoms::blob() {
                return Err(unsupported(term));
            }
            blob = iodata(bytes).ok_or_else(|| unsupported(term))?;
            Value::Blob(blob.as_slice())
        }
        _ => return Err(unsupported(term)),
    };
    bind_value(s, idx, value)
}
