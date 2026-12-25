// SPDX-License-Identifier: Apache-2.0
//! What both guest modules share: the exported functions that the host calls, and one-batch Arrow IPC streams.
//!
//! Lengths and pointers are 32-bit; a pair is `ptr << 32 | len`. `input(len) -> ptr` gives a buffer to fill;
//! `init(len) -> i32` sets the instance up (0 = done); `call(len) -> pair` runs a batch (0 = failed);
//! `error() -> pair` is the text of the last failure. The host throws the instance away after any failure.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{Buffer, MutableBuffer};
use arrow_ipc::{reader::StreamDecoder, writer::StreamWriter};
use arrow_schema::{ArrowError, FieldRef, Schema, SchemaRef};

/// A failure, as the text that the user reads.
pub type Result<T> = std::result::Result<T, String>;

/// One instance of a module.
pub trait Guest: Default {
    /// Reads the setup payload.
    ///
    /// # Errors
    /// When the payload cannot be used.
    fn init(&mut self, payload: &[u8]) -> Result<()>;

    /// Turns a one-batch stream into a one-batch stream with one column.
    ///
    /// # Errors
    /// When the batch cannot be computed.
    fn call(&mut self, input: Buffer) -> Result<Vec<u8>>;
}

/// The text of an Arrow failure.
#[must_use]
#[expect(clippy::needless_pass_by_value, reason = "for map_err")]
pub fn arrow(e: ArrowError) -> String {
    format!("Arrow data: {e}")
}

/// Reads a one-batch stream.
///
/// # Errors
/// For anything else.
pub fn read(mut input: Buffer) -> Result<RecordBatch> {
    StreamDecoder::new()
        .decode(&mut input)
        .map_err(arrow)?
        .ok_or_else(|| "the input has no batch".to_owned())
}

/// Writes one column as a one-batch stream.
///
/// # Errors
/// When the column does not match the field.
pub fn write(field: &FieldRef, column: ArrayRef) -> Result<Vec<u8>> {
    let schema: SchemaRef = Arc::new(Schema::new(vec![Arc::clone(field)]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column]).map_err(arrow)?;
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).map_err(arrow)?;
    writer.write(&batch).map_err(arrow)?;
    writer.into_inner().map_err(arrow)
}

/// The state behind the exported functions; use it through [`export!`].
#[derive(Default)]
#[doc(hidden)]
pub struct Instance<G> {
    input: Option<MutableBuffer>,
    output: Vec<u8>,
    error: String,
    guest: G,
}

fn pair(bytes: &[u8]) -> i64 {
    ((bytes.as_ptr() as u64) << 32 | bytes.len() as u64) as i64
}

#[doc(hidden)]
impl<G: Guest> Instance<G> {
    pub fn input(&mut self, len: i32) -> i32 {
        let buffer = self
            .input
            .insert(MutableBuffer::from_len_zeroed(len as u32 as usize));
        buffer.as_mut_ptr() as i32
    }

    /// The first `len` bytes of the buffer that the host filled.
    fn take_input(&mut self, len: i32) -> Result<Buffer> {
        let buffer = Buffer::from(self.input.take().ok_or("no input was sent")?);
        let len = len as u32 as usize;
        if len > buffer.len() {
            return Err("the input is longer than its buffer".to_owned());
        }
        Ok(buffer.slice_with_length(0, len))
    }

    pub fn init(&mut self, len: i32) -> i32 {
        match self.take_input(len).and_then(|p| self.guest.init(&p)) {
            Ok(()) => 0,
            Err(e) => {
                self.error = e;
                1
            }
        }
    }

    pub fn call(&mut self, len: i32) -> i64 {
        match self.take_input(len).and_then(|b| self.guest.call(b)) {
            Ok(out) => {
                self.output = out;
                pair(&self.output)
            }
            Err(e) => {
                self.error = e;
                0
            }
        }
    }

    pub fn error(&self) -> i64 {
        pair(self.error.as_bytes())
    }
}

/// Exports a [`Guest`] as the module's functions.
#[macro_export]
macro_rules! export {
    ($guest:ty) => {
        thread_local! {
            static INSTANCE: std::cell::RefCell<$crate::Instance<$guest>> = std::cell::RefCell::default();
        }

        /// Reserves `len` bytes for the next `init` or `call`.
        #[unsafe(no_mangle)]
        pub extern "C" fn input(len: i32) -> i32 {
            INSTANCE.with_borrow_mut(|i| i.input(len))
        }

        /// Reads the setup payload; 0 = done.
        #[unsafe(no_mangle)]
        pub extern "C" fn init(len: i32) -> i32 {
            INSTANCE.with_borrow_mut(|i| i.init(len))
        }

        /// Runs a batch; 0 = failed.
        #[unsafe(no_mangle)]
        pub extern "C" fn call(len: i32) -> i64 {
            INSTANCE.with_borrow_mut(|i| i.call(len))
        }

        /// The text of the last failure, UTF-8.
        #[unsafe(no_mangle)]
        pub extern "C" fn error() -> i64 {
            INSTANCE.with_borrow(|i| i.error())
        }
    };
}
