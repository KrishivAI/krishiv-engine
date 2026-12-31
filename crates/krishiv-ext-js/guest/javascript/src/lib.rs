// SPDX-License-Identifier: Apache-2.0
//! The JavaScript guest: one user function in QuickJS, called once per row of an Arrow batch.
//!
//! The host ([`krishiv_guest_abi`]) sends a setup payload once per instance, then one-batch Arrow IPC streams. The
//! payload is an Arrow IPC stream without batches: its schema has one field, the result type, and the function's source
//! in the schema metadata ([`SOURCE_KEY`], [`LINES_KEY`]). `crates/krishiv-ext-js/src/payload.rs` writes it.

mod from_js;
mod function;
mod to_js;

use arrow_buffer::Buffer;
pub use function::JsFunction;
use krishiv_guest_abi::{Guest, Result};

/// Schema metadata key of the source: a JavaScript expression whose value is the function. Its first and last lines are
/// the wrapper's, so the user's line 1 is the source's line 2.
pub const SOURCE_KEY: &str = "krishiv.js.source";
/// Schema metadata key of the line table: for each line of the source, the line the user wrote, separated by commas.
/// Absent for plain JavaScript.
pub const LINES_KEY: &str = "krishiv.js.lines";
/// The file name that QuickJS puts into stack traces.
const FILE: &str = "function.js";

/// The module: `init` compiles the function, `call` runs it on a batch.
#[derive(Default)]
pub struct JavaScript(Option<JsFunction>);

impl Guest for JavaScript {
    fn init(&mut self, payload: &[u8]) -> Result<()> {
        self.0 = None;
        self.0 = Some(JsFunction::try_new(payload)?);
        Ok(())
    }

    fn call(&mut self, input: Buffer) -> Result<Vec<u8>> {
        let function = self.0.as_ref().ok_or("the function was not set up")?;
        function.call_ipc(input)
    }
}

#[cfg(target_arch = "wasm32")]
krishiv_guest_abi::export!(JavaScript);
