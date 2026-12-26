// SPDX-License-Identifier: Apache-2.0
//! The module's C ABI, and the crate's only `unsafe`: `alloc`, `free` and `parse`.
//!
//! A caller allocates a buffer for the text, writes UTF-8 into it, calls [`parse`], reads the
//! answer and frees both buffers. An answer is its length (4 bytes, little-endian) and then that
//! many bytes of JSON, so it is freed with `4 + length`. Calls do not overlap: the module has one
//! thread.
//!
//! The names are exported only in WebAssembly. In a native library a symbol named `free` would
//! take the place of the C library's. The WebAssembly targets with a C library of their own (WASI,
//! Emscripten) have the same clash, so the crate does not build for them.

use std::ptr;

use crate::answer;

#[cfg(all(target_family = "wasm", not(target_os = "unknown")))]
compile_error!(
    "krishiv-sql-wasm builds only for wasm32-unknown-unknown: its export `free` would replace the \
     C library's on this target"
);

/// The bytes before an answer's JSON.
pub const PREFIX: usize = 4;

/// Returns a zeroed buffer of `len` bytes, or null when there is no memory for it.
#[must_use]
#[cfg_attr(target_family = "wasm", unsafe(no_mangle))]
pub extern "C" fn alloc(len: usize) -> *mut u8 {
    let mut bytes = Vec::new();
    if bytes.try_reserve_exact(len).is_err() {
        return ptr::null_mut();
    }
    bytes.resize(len, 0);
    hand_over(bytes)
}

/// Frees a buffer of [`alloc`] or an answer of [`parse`]. Null is ignored.
///
/// # Safety
/// `ptr` is null, or came from [`alloc`] with this `len` or from [`parse`] with an answer of
/// `len` bytes (prefix included), and was not freed before. No such `len` is over `isize::MAX`.
#[cfg_attr(target_family = "wasm", unsafe(no_mangle))]
pub unsafe extern "C" fn free(ptr: *mut u8, len: usize) {
    if ptr.is_null() {
        return;
    }
    // SAFETY: by this function's contract the pointer is that of a `Box<[u8]>` of `len` bytes
    // that `hand_over` gave away, and nothing has taken it back yet.
    drop(unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(ptr, len)) });
}

/// Checks a text and returns the answer of [`crate::answer`] behind its length, or null when the
/// answer does not fit the 4 bytes of the length. The caller keeps both buffers and frees the
/// answer. A byte sequence that is no UTF-8 reads as U+FFFD.
///
/// # Safety
/// `sql` points at `sql_len` readable bytes and `conf` at `conf_len`; either may be null with the
/// length 0. Neither length is over `isize::MAX`. Nothing writes to them during the call.
#[must_use]
#[cfg_attr(target_family = "wasm", unsafe(no_mangle))]
pub unsafe extern "C" fn parse(
    sql: *const u8,
    sql_len: usize,
    conf: *const u8,
    conf_len: usize,
    release: u32,
) -> *mut u8 {
    // SAFETY: this function's contract is that of `text` for both pairs, and the borrows end
    // before the call returns.
    let (sql, conf) = unsafe { (text(sql, sql_len), text(conf, conf_len)) };
    let json = answer(
        &String::from_utf8_lossy(sql),
        &String::from_utf8_lossy(conf),
        release,
    );
    let Ok(len) = u32::try_from(json.len()) else {
        return ptr::null_mut();
    };
    let mut bytes = Vec::with_capacity(PREFIX + json.len());
    bytes.extend_from_slice(&len.to_le_bytes());
    bytes.extend_from_slice(json.as_bytes());
    hand_over(bytes)
}

/// The bytes of a caller's buffer.
///
/// # Safety
/// `ptr` is null with `len` 0, or points at `len` readable bytes that nothing writes to for `'a`;
/// `len` is at most `isize::MAX`.
unsafe fn text<'a>(ptr: *const u8, len: usize) -> &'a [u8] {
    if ptr.is_null() || len == 0 {
        return &[];
    }
    // SAFETY: by this function's contract the pointer is valid for `len` bytes for `'a`, and
    // `len` is at most `isize::MAX`; a byte needs no alignment.
    unsafe { std::slice::from_raw_parts(ptr, len) }
}

/// Gives the bytes to the caller, who returns them through [`free`].
fn hand_over(bytes: Vec<u8>) -> *mut u8 {
    Box::into_raw(bytes.into_boxed_slice()).cast()
}
