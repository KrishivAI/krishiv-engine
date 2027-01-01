// SPDX-License-Identifier: Apache-2.0
//! A Vortex file's footer, read through [`IoContext`]: the tail first, then
//! each range the footer's deserializer asks for (it is sans-IO, as our
//! decoders are). Every call into Vortex over the file's bytes runs inside
//! [`contain`], so a panic on corrupt input becomes a typed error.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use futures::FutureExt as _;
use krishiv_arrow_bridge::{arrow59, schema_59_to_60};
use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, UnsupportedDataTypeForDatasource,
};
use krishiv_io::{
    FileMetadata, FileRef, FileStatistics, FormatError, FormatResult, IoContext, Precision,
    PushReadAt,
};
use krishiv_types::arrow::DECIMAL64_MAX_PRECISION;
use vortex_array::dtype::FieldPath;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBuffer;
use vortex_file::{DeserializeStep, EOF_SIZE, Footer, MAX_POSTSCRIPT_SIZE, OpenOptionsSessionExt};

use crate::contain::contain_as;
use crate::error::vortex_error;
use crate::read_at::ScanReadAt;
use crate::runtime::Tasks;
use crate::session::{read_session, scan_session};

/// At most this many extra reads for one footer: the deserializer asks for
/// the postscript's segments once, then the footer's own, so more than a few
/// means a file that points the reader around in circles.
const MAX_FOOTER_READS: usize = 8;

/// A Vortex file's metadata: its schema as Arrow and its row count. The
/// footer itself stays inside the crate (no Vortex type is public).
pub struct VortexMetadata {
    /// The columns in the engine's types ([`engine_type`]).
    pub(crate) schema: SchemaRef,
    /// The same columns in the types Vortex is asked to export
    /// ([`exported_type`]); the decoder casts those that differ.
    pub(crate) exported: SchemaRef,
    pub(crate) rows: u64,
    pub(crate) file_size: u64,
    /// The decoder opens the file with it instead of reading it again.
    pub(crate) footer: Footer,
    /// The file's natural row splits, in order and covering every row: each
    /// is one scan unit.
    pub(crate) splits: Vec<Range<u64>>,
    /// Encoded bytes of each column of `schema`, for decode estimates.
    pub(crate) encoded: Vec<u64>,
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

    /// Where `row` lies in the file if every row took the same bytes. Vortex
    /// may store a column's chunks anywhere, so a row split has no byte range
    /// of its own; this gives each a place, in order and without gaps, by
    /// which exactly one file split owns it.
    pub(crate) fn offset_of(&self, row: u64) -> u64 {
        if self.rows == 0 {
            return 0;
        }
        let at = u128::from(self.file_size) * u128::from(row) / u128::from(self.rows);
        u64::try_from(at).unwrap_or(self.file_size)
    }
}

#[cfg(test)]
impl VortexMetadata {
    /// The bytes read for the footer, without the rest of `heap_size`.
    pub(crate) fn footer_bytes(&self) -> usize {
        self.footer_bytes
    }
}

impl FileMetadata for VortexMetadata {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn statistics(&self) -> FileStatistics {
        file_statistics(self.rows, self.file_size)
    }

    fn heap_size(&self) -> usize {
        self.footer_bytes
            + std::mem::size_of::<Self>()
            + self.splits.capacity() * std::mem::size_of::<Range<u64>>()
            + self.encoded.capacity() * std::mem::size_of::<u64>()
    }
}

/// What is known of a file from its footer, for its reader and its writer.
pub(crate) fn file_statistics(rows: u64, bytes: u64) -> FileStatistics {
    let mut stats = FileStatistics::with_rows(Precision::Exact(rows));
    stats.bytes = Precision::Exact(bytes);
    stats
}

/// Whether a field inside `data_type` has a NUL byte in its name.
fn has_nul(data_type: &arrow59::DataType) -> bool {
    use arrow59::DataType as T;
    let field = |f: &arrow59::Field| f.name().contains('\0') || has_nul(f.data_type());
    match data_type {
        T::List(f)
        | T::LargeList(f)
        | T::ListView(f)
        | T::LargeListView(f)
        | T::FixedSizeList(f, _)
        | T::Map(f, _) => field(f),
        T::Struct(fields) => fields.iter().any(|f| field(f)),
        _ => false,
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
                .map_err(|e| vortex_error("Vortex footer", FormatError::CorruptFooter, &e))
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
    let (schema, exported, encoded, splits) = contain("footer", || {
        segments_within(&footer, file.size)?;
        let schema = session
            .arrow()
            .to_arrow_schema(footer.dtype())
            .map_err(|e| vortex_error("Vortex schema", FormatError::CorruptFooter, &e))?;
        // The Arrow C Data Interface the bridge uses has NUL-terminated names.
        let nul = |f: &&Arc<arrow59::Field>| f.name().contains('\0') || has_nul(f.data_type());
        if let Some(field) = schema.fields().iter().find(nul) {
            return Err(FormatError::Other(
                UnsupportedDataTypeForDatasource {
                    format: "Vortex".to_owned(),
                    column_name: format!("`{}`", field.name().escape_default()),
                    column_type: "a field name with a NUL byte".to_owned(),
                }
                .into(),
            ));
        }
        let schema =
            schema_59_to_60(&schema).map_err(|e| FormatError::CorruptFooter(e.to_string()))?;
        let sizes = footer
            .compressed_field_sizes()
            .map_err(|e| vortex_error("Vortex layout", FormatError::CorruptFooter, &e))?;
        let encoded: Vec<u64> = schema
            .fields()
            .iter()
            .map(|f| {
                sizes
                    .get(&FieldPath::from_name(f.name().as_str()))
                    .unwrap_or(0)
            })
            .collect();
        let splits = natural_splits(&footer, file.size)?;
        let (exported, schema) = read_types(&schema);
        Ok((Arc::new(schema), Arc::new(exported), encoded, splits))
    })?;
    drop((held, prefixes));
    Ok(Arc::new(VortexMetadata {
        schema,
        exported,
        rows: footer.row_count(),
        file_size: file.size,
        footer,
        splits,
        encoded,
        footer_bytes,
    }))
}

/// The row ranges Vortex would split a scan of every column into. The layout
/// tree is in the footer, so nothing is read.
fn natural_splits(footer: &Footer, size: u64) -> FormatResult<Vec<Range<u64>>> {
    let bad = |e: &dyn fmt::Display| vortex_error("Vortex layout", FormatError::CorruptFooter, e);
    let tasks = Tasks::new();
    let file = scan_session(tasks.handle())
        .open_options()
        .with_footer(footer.clone())
        .with_file_size(size)
        .without_segment_cache()
        .open_read(ScanReadAt::new(PushReadAt::new(size)))
        .now_or_never()
        .ok_or_else(|| bad(&"opening the file with its footer waited for a read"))?
        .map_err(|e| bad(&e))?;
    let splits = file.splits().map_err(|e| bad(&e))?;
    let mut next = 0;
    for split in &splits {
        if split.start != next || split.end <= split.start {
            return Err(bad(&"the row splits are not in order"));
        }
        next = split.end;
    }
    if next != footer.row_count() {
        return Err(bad(&"the row splits do not cover the file"));
    }
    Ok(splits)
}

/// For a file whose Vortex type is `schema` in Arrow: the types Vortex is asked
/// to export, and the engine's.
pub(crate) fn read_types(schema: &Schema) -> (Schema, Schema) {
    let exported = retyped(schema, exported_type);
    let engine = retyped(&exported, engine_type);
    (exported, engine)
}

/// `schema` with `leaf` applied to every type that holds no other type.
fn retyped(schema: &Schema, leaf: fn(&DataType) -> DataType) -> Schema {
    let fields: Fields = schema
        .fields()
        .iter()
        .map(|f| retyped_field(f, leaf))
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn retyped_field(field: &Field, leaf: fn(&DataType) -> DataType) -> Arc<Field> {
    let dt = match field.data_type() {
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|f| retyped_field(f, leaf)).collect())
        }
        DataType::List(f) => DataType::List(retyped_field(f, leaf)),
        DataType::LargeList(f) => DataType::LargeList(retyped_field(f, leaf)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(retyped_field(f, leaf), *n),
        DataType::Map(f, sorted) => DataType::Map(retyped_field(f, leaf), *sorted),
        other => leaf(other),
    };
    Arc::new(field.clone().with_data_type(dt))
}

/// The type Vortex is asked to export for its own: it differs only for
/// decimals that fit 64 bits. Strings and binaries are views already.
fn exported_type(dt: &DataType) -> DataType {
    match dt {
        DataType::Decimal128(p, s) if *p <= DECIMAL64_MAX_PRECISION => DataType::Decimal64(*p, *s),
        other => other.clone(),
    }
}

/// The engine's carrier of an exported type: Spark's timestamps are
/// microseconds, so vortex-spark reads every other unit as those.
fn engine_type(dt: &DataType) -> DataType {
    match dt {
        DataType::Timestamp(_, tz) => DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
        other => other.clone(),
    }
}

/// Refuses a column that holds, at any depth, a type vortex-spark cannot read
/// (0.97.0 on Spark 4.2.0 and 4.3.0, `tests/fixtures/vortex-duckdb-2.0.1`):
/// unsigned integers, times, and binaries and lists of a fixed size.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` naming the column and the type; Spark's
/// error has no class.
pub(crate) fn check_readable(field: &Field) -> Result<(), KrishivError> {
    unreadable(field.data_type()).map_or(Ok(()), |dt| {
        let name = field.name();
        Err(KrishivUnsupportedFeature {
            feature: format!("the type {dt} of the column `{name}` in a Vortex file"),
        }
        .into())
    })
}

fn unreadable(dt: &DataType) -> Option<&DataType> {
    match dt {
        DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::FixedSizeBinary(_)
        | DataType::FixedSizeList(..) => Some(dt),
        DataType::Struct(fields) => fields.iter().find_map(|f| unreadable(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
            unreadable(f.data_type())
        }
        _ => None,
    }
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

/// [`contain_as`] for the steps over the footer.
fn contain<T>(what: &str, f: impl FnOnce() -> FormatResult<T>) -> FormatResult<T> {
    contain_as(what, FormatError::CorruptFooter, f)
}
