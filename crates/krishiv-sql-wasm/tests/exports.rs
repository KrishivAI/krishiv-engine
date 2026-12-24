// SPDX-License-Identifier: Apache-2.0
//! The exported functions as a page calls them. CI also runs this file under Miri.
#![expect(
    clippy::panic,
    clippy::unwrap_used,
    reason = "test helpers sit outside #[test] fns"
)]

use std::ptr;

use krishiv_sql_wasm::answer;
use krishiv_sql_wasm::exports::{PREFIX, alloc, free, parse};

/// A buffer of the module holding `bytes`.
fn put(bytes: &[u8]) -> (*mut u8, usize) {
    let at = alloc(bytes.len());
    assert!(!at.is_null());
    // SAFETY: `alloc` returned `bytes.len()` writable bytes that nothing else points at.
    unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), at, bytes.len()) };
    (at, bytes.len())
}

/// Reads an answer and frees it.
///
/// The null check is an `if`, because `CodeQL` does not see one inside `assert!`.
fn take(at: *mut u8) -> String {
    if at.is_null() {
        panic!("the answer is null");
    }
    // SAFETY: an answer starts with its length in `PREFIX` bytes, that many bytes follow, and it
    // is freed once, after the copy.
    unsafe {
        let len = u32::from_le_bytes(at.cast::<[u8; PREFIX]>().read()) as usize;
        let json = std::slice::from_raw_parts(at.add(PREFIX), len).to_vec();
        free(at, PREFIX + len);
        String::from_utf8(json).unwrap()
    }
}

fn call(sql: &[u8], conf: &[u8], release: u32) -> String {
    let (sql, sql_len) = put(sql);
    let (conf, conf_len) = put(conf);
    // SAFETY: both buffers are live for the call and freed once after it.
    unsafe {
        let out = parse(sql, sql_len, conf, conf_len, release);
        free(sql, sql_len);
        free(conf, conf_len);
        take(out)
    }
}

#[test]
fn parse_gives_the_answer_of_the_safe_function() {
    let conf = r#"{"spark.sql.ansi.enabled": false}"#;
    for sql in ["", "SELECT 1", "SELECT 1; PICK 'é😀'; SELECT ("] {
        for conf in ["", conf] {
            assert_eq!(
                call(sql.as_bytes(), conf.as_bytes(), 43),
                answer(sql, conf, 43)
            );
        }
    }
}

#[test]
fn null_is_an_empty_text() {
    // SAFETY: null with the length 0 is allowed.
    let out = unsafe { parse(ptr::null(), 0, ptr::null(), 0, 42) };
    assert_eq!(take(out), r#"{"errors":[]}"#);
    // SAFETY: null is allowed.
    unsafe { free(ptr::null_mut(), 0) };
}

#[test]
fn bytes_that_are_no_utf8_are_an_answer_too() {
    assert_eq!(call(b"SELECT '\xff'", b"", 43), r#"{"errors":[]}"#);
}

#[test]
fn a_length_no_memory_can_hold_gives_null() {
    assert!(alloc(usize::MAX).is_null());
}
