// SPDX-License-Identifier: Apache-2.0
//! JavaScript and TypeScript scalar functions.
//!
//! The functions run in QuickJS, compiled to WebAssembly (`guest/javascript`), inside the engine's WebAssembly host:
//! this crate links no JavaScript engine and holds no `unsafe`. It prepares what the host needs from a
//! `CREATE FUNCTION ... LANGUAGE JAVASCRIPT` statement:
//!
//! 1. [`wrap`] makes a function expression of the parameter names and the body.
//! 2. For TypeScript, the module in `guest/typescript` removes the types from it, in the same sandbox;
//!    [`Script::from_stripped`] reads its answer.
//! 3. [`Script::payload`] is the setup payload of the JavaScript module.
//!
//! [`check_argument`] and the payload refuse types without a JavaScript form. The table is in
//! `docs/guides/javascript-udfs.md`.
#![forbid(unsafe_code)]

mod payload;
mod source;
mod types;

pub use payload::Script;
pub use source::{Language, wrap};
pub use types::{carrier, check_argument};

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};

/// The WebAssembly module that runs JavaScript functions (QuickJS). Built by `guest/build.sh`.
pub const JAVASCRIPT_MODULE: &[u8] = include_bytes!("../modules/js.wasm");
/// The WebAssembly module that removes the types from TypeScript (oxc). Built by `guest/build.sh`.
pub const TYPESCRIPT_MODULE: &[u8] = include_bytes!("../modules/ts.wasm");

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}
