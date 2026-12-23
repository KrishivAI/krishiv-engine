// SPDX-License-Identifier: Apache-2.0
//! A Vortex file's footer, read through [`IoContext`]: the tail first, then
//! each range the footer's deserializer asks for (it is sans-IO, as our
//! decoders are). Every call into Vortex over the file's bytes runs inside
//! [`contain`], so a panic on corrupt input becomes a typed error.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_io::{
    FileMetadata, FileRef, FileStatistics, FormatError, FormatResult, IoContext, Precision,
};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBuffer;
use vortex_file::{DeserializeStep, EOF_SIZE, Footer, MAX_POSTSCRIPT_SIZE};

use crate::session::read_session;

/// At most this many extra reads for one footer: the deserializer asks for
/// the postscript's segments once, then the footer's own, so more than a few
/// means a file that points the reader around in circles.
const MAX_FOOTER_READS: usize = 8;

/// A Vortex file's metadata: its schema as Arrow and its row count. The
/// footer itself stays inside the crate (no Vortex type is public).
pub struct VortexMetadata {
    schema: SchemaRef,
    rows: u64,
    file_size: u64,
    /// Kept for the reader (bundle V2), which opens the file with it instead
    /// of reading the footer again.
    #[expect(dead_code, reason = "the reader of bundle V2 opens the file with it")]
    footer: Footer,
    /// Bytes of the footer as read, the closest bound of its heap size that
    /// Vortex lets us see.
    footer_bytes: usize,
}

impl fmt::Debug for VortexMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexMetadata")
            .field("schema", &self.schema)
            .field("rows", &self.rows)
            .field("file_size", &self.file_size)
            .finish_non_exhaustive()
    }
}

impl VortexMetadata {
    /// The number of rows the footer declares.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }
}

impl FileMetadata for VortexMetadata {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn statistics(&self) -> FileStatistics {
        let mut stats = FileStatistics::with_rows(Precision::Exact(self.rows));
        stats.bytes = Precision::Exact(self.file_size);
        stats
    }

    fn heap_size(&self) -> usize {
        self.footer_bytes + std::mem::size_of::<Self>()
    }
}

/// Reads `file`'s footer through `io`: one tail read of at least the largest
/// postscript, then the ranges the footer needs, each through the scheduler.
///
/// # Errors
/// [`FormatError::CorruptFooter`] when the bytes are not a Vortex footer this
/// release reads (a bad magic, a version, a truncated or inconsistent footer,
/// a top-level type that is not a struct), or when Vortex panics on them; the
/// scheduler's errors as they come.
pub async fn read_metadata(io: &IoContext, file: &FileRef) -> FormatResult<Arc<VortexMetadata>> {
    let first = u64::from(MAX_POSTSCRIPT_SIZE) + EOF_SIZE as u64;
    // Held (and so reserved) until the footer is parsed.
    let held = io.get_tail(file, first).await?;
    let tail = held.bytes.clone();
    let mut footer_bytes = tail.len();
    let session = read_session();
    let mut deserializer = contain("footer", || {
        Ok(Footer::deserializer(ByteBuffer::from(tail), session.clone()).with_size(file.size))
    })?;
    let mut reads = 0;
    // The later reads stay reserved until the parse ends, as the tail does.
    let mut prefixes = Vec::new();
    let footer = loop {
        let step = contain("footer", || {
            deserializer
                .deserialize()
                .map_err(|e| FormatError::CorruptFooter(format!("Vortex footer: {e}")))
        })?;
        match step {
            DeserializeStep::Done(footer) => break footer,
            DeserializeStep::NeedFileSize => {
                // `with_size` above gave it; Vortex asking again is a defect of the pin.
                return Err(FormatError::CorruptFooter(
                    "Vortex footer asked for the file size it was given".to_owned(),
                ));
            }
            DeserializeStep::NeedMoreData { offset, len } => {
                reads += 1;
                if reads > MAX_FOOTER_READS {
                    return Err(FormatError::CorruptFooter(format!(
                        "Vortex footer needs more than {MAX_FOOTER_READS} reads"
                    )));
                }
                let range = byte_range(offset, len, file.size)?;
                let read = io
                    .get_ranges_held(file, std::slice::from_ref(&range))
                    .await?;
                let more = read.first().cloned().ok_or_else(|| {
                    FormatError::CorruptFooter("the store returned no bytes".to_owned())
                })?;
                prefixes.push(read);
                footer_bytes += more.len();
                contain("footer", || {
                    deserializer.prefix_data(ByteBuffer::from(more));
                    Ok(())
                })?;
            }
        }
    };
    let (schema, rows) = contain("footer", || {
        segments_within(&footer, file.size)?;
        let schema = session
            .arrow()
            .to_arrow_schema(footer.dtype())
            .map_err(|e| FormatError::CorruptFooter(format!("Vortex schema: {e}")))?;
        Ok((Arc::new(schema), footer.row_count()))
    })?;
    drop((held, prefixes));
    Ok(Arc::new(VortexMetadata {
        schema,
        rows,
        file_size: file.size,
        footer,
        footer_bytes,
    }))
}

/// Every segment the footer declares, data and metadata, lies inside the
/// file: what `Footer::validate_file_size` checks at 0.97.0, which is not
/// public. Without it a footer could send the reader past the end.
fn segments_within(footer: &Footer, size: u64) -> FormatResult<()> {
    let data = footer.segment_map().iter();
    let meta = footer.metadata_segments().map(|(_, spec)| spec);
    for spec in data.chain(meta) {
        let end = spec.offset.checked_add(u64::from(spec.length));
        if end.is_none_or(|end| end > size) {
            return Err(FormatError::CorruptFooter(format!(
                "Vortex segment of {} bytes at {} lies past the file's {size}",
                spec.length, spec.offset
            )));
        }
    }
    Ok(())
}

/// `offset..offset + len`, refused when it leaves the file.
fn byte_range(offset: u64, len: usize, size: u64) -> FormatResult<Range<u64>> {
    u64::try_from(len)
        .ok()
        .and_then(|len| offset.checked_add(len))
        .filter(|end| *end <= size)
        .map(|end| offset..end)
        .ok_or_else(|| {
            FormatError::CorruptFooter(format!(
                "Vortex footer asks for {len} bytes at {offset}, past the file's {size}"
            ))
        })
}

/// Runs `f`, turning a panic of Vortex on corrupt bytes into
/// [`FormatError::CorruptFooter`] (`what` says which step). The caller drops
/// the state the panic interrupted. As `krishiv-io`'s Parquet `contain`; it
/// relies on `panic = "unwind"`.
fn contain<T>(what: &str, f: impl FnOnce() -> FormatResult<T>) -> FormatResult<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or_else(|payload| {
        let message = payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        tracing::warn!(what, message, "Vortex panicked on corrupt data");
        Err(FormatError::CorruptFooter(format!(
            "Vortex {what} failed on corrupt data: {message}"
        )))
    })
}
