// SPDX-License-Identifier: Apache-2.0
//! Write a Krishiv user-defined function in Rust, compile it to WebAssembly and register it with
//! `CREATE TEMPORARY FUNCTION … LANGUAGE WASM`.
//!
//! The function takes one Arrow batch, a column per parameter, and returns one column with as many
//! rows. [`export!`] makes the module's exports:
//!
//! ```
//! use std::sync::Arc;
//!
//! use krishiv_ext_guest::arrow_array::{ArrayRef, Int64Array, RecordBatch};
//!
//! fn add_one(args: &RecordBatch) -> Result<ArrayRef, String> {
//!     let x = args.column(0).as_any().downcast_ref::<Int64Array>();
//!     let x = x.ok_or("add_one takes a BIGINT")?;
//!     Ok(Arc::new(x.unary::<_, krishiv_ext_guest::arrow_array::types::Int64Type>(|x| x.wrapping_add(1))))
//! }
//!
//! krishiv_ext_guest::export!(add_one);
//! ```
//!
//! Build it as a `cdylib` for `wasm32-unknown-unknown`. Strings and binaries arrive as `StringArray`
//! and `BinaryArray`, never as views. Return an error to fail the query with a message: a panic stops
//! the module without one. The module has no files, network, clock or random numbers.
#![forbid(unsafe_code)]

pub use {arrow_array, arrow_buffer, arrow_schema};

use std::fmt::Display;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{Buffer, MutableBuffer};
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, Field, Schema};

/// The state behind the exports of [`export!`]: the bytes of the current input, result and error.
#[doc(hidden)]
#[derive(Debug)]
pub struct Guest {
    input: Option<MutableBuffer>,
    output: Vec<u8>,
    error: String,
}

impl Guest {
    /// A guest that has not been called.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            input: None,
            output: Vec::new(),
            error: String::new(),
        }
    }

    /// Room for an input of `len` bytes, aligned for Arrow.
    pub fn input(&mut self, len: usize) -> &mut [u8] {
        self.output = Vec::new();
        self.input.insert(MutableBuffer::from_len_zeroed(len))
    }

    /// Runs `function` over the input; `None` when it failed.
    pub fn call<E: Display>(
        &mut self,
        function: impl FnOnce(&RecordBatch) -> Result<ArrayRef, E>,
    ) -> Option<&[u8]> {
        let input = self.input.take().unwrap_or_default();
        let result = decode(input.into())
            .map_err(|e| e.to_string())
            .and_then(|args| function(&args).map_err(|e| e.to_string()))
            .and_then(|column| encode(column).map_err(|e| e.to_string()));
        match result {
            Ok(bytes) => {
                self.output = bytes;
                Some(&self.output)
            }
            Err(e) => {
                self.error = e;
                None
            }
        }
    }

    /// The message of the last failed call.
    #[must_use]
    pub fn error(&self) -> &[u8] {
        self.error.as_bytes()
    }
}

impl Default for Guest {
    fn default() -> Self {
        Self::new()
    }
}

/// The one batch of an IPC stream; its columns share `bytes`.
fn decode(mut bytes: Buffer) -> Result<RecordBatch, ArrowError> {
    StreamDecoder::new()
        .decode(&mut bytes)?
        .ok_or_else(|| ArrowError::IpcError("the input holds no batch".into()))
}

fn encode(column: ArrayRef) -> Result<Vec<u8>, ArrowError> {
    let field = Field::new("result", column.data_type().clone(), true);
    let schema = Arc::new(Schema::new(vec![field]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column])?;
    let mut writer = StreamWriter::try_new(Vec::new(), &schema)?;
    writer.write(&batch)?;
    writer.into_inner()
}

/// Exports `$function`, a `fn(&RecordBatch) -> Result<ArrayRef, impl Display>`, as this module's
/// function. Use it once in a crate. For other targets than WebAssembly it only checks the type, so
/// the function can be unit-tested natively.
#[macro_export]
macro_rules! export {
    ($function:expr) => {
        #[cfg(not(target_arch = "wasm32"))]
        const _: fn(&mut $crate::Guest) -> bool = |guest| guest.call($function).is_some();

        #[cfg(target_arch = "wasm32")]
        const _: () = {
            ::std::thread_local! {
                static GUEST: ::std::cell::RefCell<$crate::Guest> =
                    const { ::std::cell::RefCell::new($crate::Guest::new()) };
            }

            /// `pointer << 32 | length`.
            fn packed(bytes: &[u8]) -> u64 {
                ((bytes.as_ptr() as u64) << 32) | bytes.len() as u64
            }

            #[unsafe(no_mangle)]
            extern "C" fn input(len: u32) -> u32 {
                GUEST.with_borrow_mut(|guest| guest.input(len as usize).as_mut_ptr() as u32)
            }

            #[unsafe(no_mangle)]
            extern "C" fn call(_len: u32) -> u64 {
                GUEST.with_borrow_mut(|guest| guest.call($function).map_or(0, packed))
            }

            #[unsafe(no_mangle)]
            extern "C" fn error() -> u64 {
                GUEST.with_borrow(|guest| packed(guest.error()))
            }
        };
    };
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{Array, Int64Array};

    use super::*;

    fn write(guest: &mut Guest, column: Int64Array) {
        let bytes = encode(Arc::new(column)).unwrap();
        guest.input(bytes.len()).copy_from_slice(&bytes);
    }

    #[test]
    fn a_batch_goes_in_and_a_column_comes_out() {
        let mut guest = Guest::new();
        for first in [1, 7] {
            write(&mut guest, Int64Array::from(vec![Some(first), None]));
            let result = guest.call(|args| {
                let x = args.column(0).as_primitive::<Int64Type>();
                Ok::<_, String>(Arc::new(x.unary::<_, Int64Type>(|x| x * 2)))
            });
            let result = decode(Buffer::from(result.unwrap())).unwrap();
            let result = result.column(0).as_primitive::<Int64Type>();
            assert_eq!(result.value(0), first * 2);
            assert!(result.is_null(1));
        }
    }

    #[test]
    fn a_failure_leaves_its_message() {
        let mut guest = Guest::new();
        write(&mut guest, Int64Array::from(vec![1]));
        assert_eq!(guest.call(|_| Err("no such row")), None);
        assert_eq!(guest.error(), b"no such row");
    }

    #[test]
    fn a_broken_input_is_an_error() {
        let mut guest = Guest::new();
        assert_eq!(guest.call(|_| Err("not reached")), None);
        assert_eq!(guest.error(), b"Ipc error: the input holds no batch");
    }
}
