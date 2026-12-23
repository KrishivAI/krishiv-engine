// SPDX-License-Identifier: Apache-2.0
//! Turns a panic of Vortex on corrupt bytes into a typed error.

use krishiv_io::{FormatError, FormatResult};

/// Runs `f`, turning a panic of Vortex on corrupt bytes into the error
/// `corrupt` makes (`what` says which step). The caller drops the state the
/// panic interrupted. As `krishiv-io`'s Parquet `contain`; it relies on
/// `panic = "unwind"`.
pub(crate) fn contain_as<T>(
    what: &str,
    corrupt: fn(String) -> FormatError,
    f: impl FnOnce() -> FormatResult<T>,
) -> FormatResult<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or_else(|payload| {
        let message = payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        tracing::warn!(what, message, "Vortex panicked on corrupt data");
        Err(corrupt(format!(
            "Vortex {what} failed on corrupt data: {message}"
        )))
    })
}
