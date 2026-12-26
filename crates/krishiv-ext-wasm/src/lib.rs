// SPDX-License-Identifier: Apache-2.0
//! The WebAssembly host for user-defined functions: it runs a guest behind the executor's
//! [`UdfRuntime`], so a WASM UDF is evaluated by the same operator as a Python UDF.
//!
//! [`WasmHost`] is the shared part (engine, threads, compiled modules); [`WasmUdfs`] holds one
//! session's registrations.
//!
//! # The guest
//!
//! A core module that exports
//! - `memory`;
//! - `input(len: i32) -> i32`: a pointer to `len` writable bytes;
//! - `call(len: i32) -> i64`: runs the function over the `len` bytes written at `input`'s pointer and
//!   returns `pointer << 32 | length` of its result, or 0 when it failed;
//! - optionally `error() -> i64`: the message of the failure, packed the same way, UTF-8;
//! - optionally `init(len: i32) -> i32`: gets the registration's setup payload once per instance,
//!   written like `call`'s input; 0 is success.
//!
//! Arguments and result are Arrow IPC streams of one batch, copied once each way. A guest gets plain
//! strings and binaries, never views, and may return either. NULLs are the guest's to handle.
//! The one import a guest may have is `env.__rquickjs_host_now_us() -> f64`, microseconds since the
//! Unix epoch: always 0 for a deterministic function.
//!
//! # Limits
//!
//! See [`Limits`] and [`Registration::memory`]. A guest that breaks one, traps or returns something
//! invalid fails its call with `FAILED_EXECUTE_UDF`, and its instance is thrown away. Nothing a
//! guest returns is trusted.
#![forbid(unsafe_code)]

mod data;
mod guest;
mod host;
mod udfs;

pub use host::{Limits, WasmHost};
pub use udfs::{Registration, WasmFunction, WasmUdfs};

use krishiv_common::error::KrishivError;
use krishiv_functions::scalar::failed_execute;

#[cfg(doc)]
use krishiv_exec::python_eval::UdfRuntime;

/// `FAILED_EXECUTE_UDF` for function `name`.
fn failed(name: &str, reason: impl std::fmt::Display) -> KrishivError {
    failed_execute(name, "unknown", "unknown", &reason.to_string())
}
