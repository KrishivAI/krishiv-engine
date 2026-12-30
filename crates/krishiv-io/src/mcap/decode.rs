// SPDX-License-Identifier: Apache-2.0
//! The MCAP decoder: a sans-IO state machine over one of four plans
//! ([`Plan`]). Chunks of an indexed file go through `mcap`'s
//! [`IndexedReader`], one chunk fetched at a time, each checked against
//! `krishiv.mcap.maxChunkBytes` before it is inflated; a file without a
//! usable index goes through its [`LinearReader`], fed from the file in
//! windows. On both paths a compressed chunk is fetched and inflated whole,
//! its CRC and its records checked, and handed to the reader as an
//! uncompressed chunk, so the reader never streams a decompressor or sizes
//! a buffer from an unchecked record length. Rows are built into the
//! table's columns, then projected.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, Int32Builder, Int64Builder, MapBuilder, MapFieldNames,
    StringBuilder,
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use mcap::McapError;
use mcap::records::{MessageHeader, Record};
use mcap::sans_io::indexed_reader::ReadOrder;
use mcap::sans_io::{
    IndexedReadEvent, IndexedReader, IndexedReaderOptions, LinearReadEvent, LinearReader,
    LinearReaderOptions,
};

use super::check;
use super::codec::{Lz4Chunk, ZstdChunk, crc32, decompressors, inflate, scratch_bytes};
use super::meta::{Catalog, ChannelInfo, ChunkUnit, McapMetadata, SchemaInfo, per_channel_total};
use super::options::Table;
use super::typed::{Typed, message_column};
use crate::error::{FormatError, FormatResult, internal, unsupported};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::request::{Projector, ScanRequest};

mod chunk;

pub(crate) use self::chunk::check_chunk;
use self::chunk::*;

/// Rows a batch holds at most.
const BATCH_ROWS: usize = 8192;
/// Payload bytes a batch holds at most (before the row that passes it).
const BATCH_BYTES: usize = 32 << 20;
/// The least a catalog batch's builders allocate: each of its buffers is
/// rounded up to 64 bytes.
const CATALOG_BUFFERS: usize = 2048;
/// Rows of one row-count batch answered from the statistics.
const COUNT_ROWS: u64 = 1 << 20;
/// Bytes fetched at once by the linear reader.
const LINEAR_WINDOW: u64 = 4 << 20;
/// [`LINEAR_WINDOW`] as a length.
const LINEAR_WINDOW_BYTES: usize = 4 << 20;

/// The memory decoding `data`'s typed `message` value takes, when the read
/// decodes one (`typed`, and the payloads are read): its row
/// ([`Typed::message_bytes`]), and what decoding it holds only while it
/// reads it ([`Typed::scratch_bytes`]).
fn typed_bytes(typed: Option<&Typed>, with_payload: bool, data: &[u8]) -> (usize, usize) {
    match typed {
        Some(t) if with_payload => (t.message_bytes(data), t.scratch_bytes(data)),
        _ => (0, 0),
    }
}

/// Room announced beyond a batch's typed column bound when it passes what
/// is reserved, so the next rows of the batch need no reservation of their
/// own each.
const TYPED_AHEAD: usize = 1 << 20;

/// A data error.
pub(crate) fn corrupt(reason: impl Into<String>) -> FormatError {
    FormatError::Corrupt(reason.into())
}

/// A record time the reader cannot return: MCAP times are unsigned 64-bit
/// nanoseconds, its columns signed (as Spark's timestamps), so a time past
/// `i64::MAX` (2262-04-11) is a limit of this preview, not damage.
fn past_2262(record: &str, what: &str, t: u64) -> FormatError {
    FormatError::Other(unsupported(format!(
        "an MCAP {record} {what} of {t} ns (past 2262-04-11, the latest this reader returns)"
    )))
}

/// An `mcap` error while reading data.
pub(crate) fn mcap_error(e: McapError) -> FormatError {
    match e {
        McapError::UnsupportedCompression(c) => FormatError::Other(unsupported(format!(
            "MCAP chunks compressed with '{c}' (zstd, lz4 and uncompressed chunks are supported)"
        ))),
        other => corrupt(format!("an unreadable MCAP record: {other}")),
    }
}

/// The Spark name of an Arrow type, for an error message.
fn spark_name(t: &arrow_schema::DataType) -> String {
    krishiv_types::DataType::from_arrow(t).map_or_else(
        |_| t.to_string().to_ascii_lowercase(),
        |t| t.simple_string(),
    )
}

/// An `mcap` error while reading records, where a record or chunk over
/// `limit` bytes is the `maxChunkBytes` refusal.
fn read_error(e: McapError, limit: usize) -> FormatError {
    match e {
        McapError::ChunkTooLarge(_) | McapError::RecordTooLarge { .. } => {
            FormatError::ChunkTooLarge {
                codec: "MCAP".to_owned(),
                limit,
            }
        }
        other => mcap_error(other),
    }
}

/// How the units of a read are decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plan {
    /// A row count from the statistics, nothing read.
    Count(u64),
    /// Messages, chunk by chunk through the chunk index.
    Chunks,
    /// Everything, in one pass from the start of the file.
    Linear,
    /// The channels or schemas table, from the summary.
    Catalog,
    /// Attachments or metadata, one indexed record per unit.
    Records,
}

/// Whether a channels read needs its `message_count` column.
fn wants_counts(req: &ScanRequest) -> bool {
    req.predicate.is_some()
        || req
            .projection
            .iter()
            .any(|p| p.0.first().is_some_and(|c| c == "message_count"))
}

/// The plan of `req` on `meta`: the same in `plan_units` and `open`.
pub(crate) fn plan_of(meta: &McapMetadata, req: &ScanRequest) -> Plan {
    match meta.opts.table {
        Table::Messages => match meta.count {
            Some(n)
                if req.projection.is_empty()
                    && req.predicate.is_none()
                    && !req.metadata_cols.row_index =>
            {
                Plan::Count(n)
            }
            _ if meta.indexed => Plan::Chunks,
            _ => Plan::Linear,
        },
        Table::Schemas if meta.catalog_complete => Plan::Catalog,
        // Message counts come from the statistics only where the chunks'
        // message indexes confirm them; with no indexes to, they are
        // counted by a read of the file.
        Table::Channels
            if meta.catalog_complete && (meta.index_counts.is_some() || !wants_counts(req)) =>
        {
            Plan::Catalog
        }
        Table::Attachments if meta.attachments.is_some() => Plan::Records,
        Table::Metadata if meta.metadata.is_some() => Plan::Records,
        _ => Plan::Linear,
    }
}

/// The message rows of a batch.
struct MessageRows {
    topic: StringBuilder,
    channel_id: Int32Builder,
    sequence: Int64Builder,
    log_time: Int64Builder,
    publish_time: Int64Builder,
    message_encoding: StringBuilder,
    schema_name: StringBuilder,
    payload: BinaryBuilder,
    /// Whether `payload` is read at all.
    with_payload: bool,
    /// The memory decoding the rows' typed `message` column takes
    /// ([`Typed::message_bytes`]); 0 for an envelope read.
    typed: usize,
    /// The most any one row's decoding holds while it reads it
    /// ([`Typed::scratch_bytes`]): the rows are read one at a time.
    scratch: usize,
    schema_encoding: StringBuilder,
    schema_data: BinaryBuilder,
    /// Whether the rows have `schema_encoding` and `schema_data`
    /// (`includeSchema`), and whether the latter is read at all.
    include_schema: bool,
    with_schema_data: bool,
}

impl MessageRows {
    fn new(with_payload: bool, include_schema: bool, with_schema_data: bool) -> Self {
        Self {
            topic: StringBuilder::new(),
            channel_id: Int32Builder::new(),
            sequence: Int64Builder::new(),
            log_time: Int64Builder::new(),
            publish_time: Int64Builder::new(),
            message_encoding: StringBuilder::new(),
            schema_name: StringBuilder::new(),
            payload: BinaryBuilder::new(),
            with_payload,
            typed: 0,
            scratch: 0,
            schema_encoding: StringBuilder::new(),
            schema_data: BinaryBuilder::new(),
            include_schema,
            with_schema_data,
        }
    }

    /// Appends one message (already filtered), whose typed `message` value
    /// takes `typed` bytes to decode ([`typed_bytes`]).
    fn push(
        &mut self,
        catalog: &Catalog,
        h: &MessageHeader,
        data: &[u8],
        (typed, scratch): (usize, usize),
    ) -> FormatResult<()> {
        let ch = catalog
            .channels
            .get(&h.channel_id)
            .ok_or_else(|| corrupt(format!("a message on the unknown channel {}", h.channel_id)))?;
        let time = |t: u64, what: &str| i64::try_from(t).map_err(|_| past_2262("message", what, t));
        self.log_time.append_value(time(h.log_time, "log_time")?);
        self.publish_time
            .append_value(time(h.publish_time, "publish_time")?);
        self.topic.append_value(&ch.topic);
        self.channel_id.append_value(i32::from(h.channel_id));
        self.sequence.append_value(i64::from(h.sequence));
        self.message_encoding.append_value(&ch.message_encoding);
        self.schema_name
            .append_option(catalog.schema_of(ch).map(|s| &*s.name));
        if self.include_schema {
            let schema = catalog.schema_of(ch);
            self.schema_encoding
                .append_option(schema.map(|s| &*s.encoding));
            self.schema_data.append_option(
                schema
                    .filter(|_| self.with_schema_data)
                    .map(|s| &s.data[..]),
            );
        }
        if self.with_payload {
            self.payload.append_value(data);
        } else {
            self.payload.append_null();
        }
        self.typed = self.typed.saturating_add(typed);
        self.scratch = self.scratch.max(scratch);
        Ok(())
    }

    /// The memory decoding the rows' typed `message` column takes at most:
    /// the column, and the most one row holds while it is read.
    fn typed_need(&self) -> usize {
        self.typed.saturating_add(self.scratch)
    }

    fn len(&self) -> usize {
        self.topic.len()
    }

    /// The value bytes held: payloads and the three string columns, so a
    /// batch of small messages on long topics still flushes in time.
    fn bytes(&self) -> usize {
        self.payload.values_slice().len()
            + self.topic.values_slice().len()
            + self.message_encoding.values_slice().len()
            + self.schema_name.values_slice().len()
            + self.schema_encoding.values_slice().len()
            + self.schema_data.values_slice().len()
    }

    fn finish(&mut self) -> FormatResult<Vec<(&'static str, ArrayRef)>> {
        self.typed = 0;
        self.scratch = 0;
        let mut columns: Vec<(&'static str, ArrayRef)> = vec![
            ("topic", Arc::new(self.topic.finish())),
            ("channel_id", Arc::new(self.channel_id.finish())),
            ("sequence", Arc::new(self.sequence.finish())),
            ("log_time", Arc::new(self.log_time.finish())),
            ("publish_time", Arc::new(self.publish_time.finish())),
            ("message_encoding", Arc::new(self.message_encoding.finish())),
            ("schema_name", Arc::new(self.schema_name.finish())),
            ("payload", Arc::new(self.payload.finish())),
        ];
        if self.include_schema {
            columns.push(("schema_encoding", Arc::new(self.schema_encoding.finish())));
            columns.push(("schema_data", Arc::new(self.schema_data.finish())));
        }
        Ok(columns)
    }
}

/// A map<string, string> builder named as Spark names map fields.
fn map_builder() -> MapBuilder<StringBuilder, StringBuilder> {
    map_builder_of(StringBuilder::new(), StringBuilder::new())
}

fn map_builder_of(
    keys: StringBuilder,
    values: StringBuilder,
) -> MapBuilder<StringBuilder, StringBuilder> {
    MapBuilder::with_capacity(
        Some(MapFieldNames {
            entry: "entries".to_owned(),
            key: "key".to_owned(),
            value: "value".to_owned(),
        }),
        keys,
        values,
        0,
    )
}

fn append_map(
    b: &mut MapBuilder<StringBuilder, StringBuilder>,
    m: &BTreeMap<String, String>,
) -> FormatResult<()> {
    for (k, v) in m {
        b.keys().append_value(k);
        b.values().append_value(v);
    }
    b.append(true)
        .map_err(|e| FormatError::Other(internal(format!("a map column: {e}"))))
}

/// The attachments or metadata rows of a batch.
struct RecordRows {
    name: StringBuilder,
    media_type: StringBuilder,
    log_time: Int64Builder,
    create_time: Int64Builder,
    data: BinaryBuilder,
    metadata: MapBuilder<StringBuilder, StringBuilder>,
    /// The key and value bytes appended to `metadata` since the last batch.
    meta_bytes: usize,
}

impl RecordRows {
    fn new() -> Self {
        Self {
            name: StringBuilder::new(),
            media_type: StringBuilder::new(),
            log_time: Int64Builder::new(),
            create_time: Int64Builder::new(),
            data: BinaryBuilder::new(),
            metadata: map_builder(),
            meta_bytes: 0,
        }
    }

    fn len(&self) -> usize {
        self.name.len()
    }

    /// Before an attachment of up to `bytes` bytes of data is pushed into
    /// an empty batch: sizes its data buffer to hold exactly that, so the
    /// copy allocates what was reserved for it ([`McapDecoder::copy`]) and
    /// no more (a growing buffer would double).
    fn presize(&mut self, bytes: usize) {
        if self.len() == 0 {
            self.data = BinaryBuilder::with_capacity(1, bytes);
        }
    }

    /// Whether an attachment of `bytes` bytes is pushed into a batch of its
    /// own (the rows so far emitted first): one that does not fit in what
    /// is left of the batch.
    fn starts_batch(&self, bytes: usize) -> bool {
        self.len() > 0 && self.bytes().saturating_add(bytes) > BATCH_BYTES
    }

    /// The value bytes held: names, media types, attachment data and
    /// metadata keys and values.
    fn bytes(&self) -> usize {
        self.name.values_slice().len()
            + self.media_type.values_slice().len()
            + self.data.values_slice().len()
            + self.meta_bytes
    }

    fn push(&mut self, table: Table, record: Record<'_>) -> FormatResult<()> {
        match (table, record) {
            (Table::Attachments, Record::Attachment { header, data, .. }) => {
                let time = |t: u64, what: &str| {
                    i64::try_from(t).map_err(|_| past_2262("attachment", what, t))
                };
                self.name.append_value(&header.name);
                self.media_type.append_value(&header.media_type);
                self.log_time
                    .append_value(time(header.log_time, "log_time")?);
                self.create_time
                    .append_value(time(header.create_time, "create_time")?);
                self.data.append_value(&data);
                Ok(())
            }
            (Table::Metadata, Record::Metadata(m)) => {
                self.name.append_value(&m.name);
                self.meta_bytes += m
                    .metadata
                    .iter()
                    .map(|(k, v)| k.len() + v.len())
                    .sum::<usize>();
                append_map(&mut self.metadata, &m.metadata)
            }
            (_, other) => Err(corrupt(format!(
                "an index that points at a record of opcode {:#04x}",
                other.opcode()
            ))),
        }
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        self.meta_bytes = 0;
        vec![
            ("name", Arc::new(self.name.finish())),
            ("media_type", Arc::new(self.media_type.finish())),
            ("log_time", Arc::new(self.log_time.finish())),
            ("create_time", Arc::new(self.create_time.finish())),
            ("data", Arc::new(self.data.finish())),
            ("metadata", Arc::new(self.metadata.finish())),
        ]
    }
}

/// A batch of the channels or schemas table: its columns, its rows, and the
/// id the next batch starts at.
type CatalogBatch = (Vec<(&'static str, ArrayRef)>, usize, Option<u32>);

/// The value bytes of a schemas-table row.
fn schema_row_bytes(s: &SchemaInfo) -> usize {
    s.name.len() + s.encoding.len() + s.data.len()
}

/// As [`schema_copies`], for a chunk of a linear read: any schema met so far,
/// or in the chunk, may be its messages'.
fn linear_copies(catalog: &Catalog, chunk: &Checked) -> usize {
    let largest = catalog
        .schemas
        .values()
        .map(|s| s.data.len())
        .max()
        .unwrap_or(0)
        .max(chunk.schema);
    chunk
        .messages
        .saturating_mul(largest)
        .min(BATCH_BYTES.saturating_add(largest))
}

/// The value bytes of a channels-table row.
fn channel_row_bytes(catalog: &Catalog, c: &ChannelInfo) -> usize {
    c.topic.len()
        + c.message_encoding.len()
        + catalog.schema_of(c).map_or(0, |s| s.name.len())
        + c.metadata
            .iter()
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>()
}

/// Room for the `schema_data` one batch copies from a chunk of at most
/// `most_messages` messages, listed by channel in `by_channel` when the
/// chunk's message indexes name them: a batch closes once its values reach
/// [`BATCH_BYTES`], with the schema that took it there.
fn schema_copies(
    catalog: &Catalog,
    by_channel: Option<&BTreeMap<u16, u64>>,
    most_messages: usize,
) -> usize {
    let len = |id: &u16| {
        catalog
            .channels
            .get(id)
            .and_then(|c| catalog.schema_of(c))
            .map_or(0, |s| s.data.len())
    };
    let largest = match by_channel {
        Some(m) => m.keys().map(len).max(),
        None => catalog.channels.keys().map(len).max(),
    }
    .unwrap_or(0);
    let all = match by_channel {
        Some(m) => m.iter().fold(0_usize, |sum, (id, n)| {
            let n = usize::try_from(*n).unwrap_or(usize::MAX);
            sum.saturating_add(n.saturating_mul(len(id)))
        }),
        None => most_messages.saturating_mul(largest),
    };
    all.min(BATCH_BYTES.saturating_add(largest))
}

/// What building the batch [`catalog_columns`] makes from row `from` on may
/// take: its value bytes, offsets and fixed columns, twice over for the
/// builders' growth.
fn catalog_batch_need(table: Table, catalog: &Catalog, from: u32) -> usize {
    let Ok(from) = u16::try_from(from) else {
        return 0;
    };
    // Per row: value bytes, and the offsets of a map's entries.
    let rows: Box<dyn Iterator<Item = (usize, usize)> + '_> = if table == Table::Schemas {
        Box::new(
            catalog
                .schemas
                .range(from..)
                .map(|(_, s)| (schema_row_bytes(s), 0)),
        )
    } else {
        Box::new(
            catalog
                .channels
                .range(from..)
                .map(|(_, c)| (channel_row_bytes(catalog, c), c.metadata.len())),
        )
    };
    let (mut n, mut bytes, mut entries) = (0_usize, 0_usize, 0_usize);
    for (size, map) in rows {
        if n >= BATCH_ROWS || (n > 0 && bytes.saturating_add(size) > BATCH_BYTES) {
            break;
        }
        n += 1;
        bytes = bytes.saturating_add(size);
        entries = entries.saturating_add(map);
    }
    bytes
        .saturating_add(n * 64)
        .saturating_add(entries.saturating_mul(16))
        .saturating_mul(2)
        .saturating_add(CATALOG_BUFFERS)
}

/// Rows `from` (a channel or schema id) on of the channels or schemas table
/// of `catalog`, up to [`BATCH_ROWS`] rows and [`BATCH_BYTES`] of values,
/// and the id the next batch starts at, if any rows are left.
fn catalog_columns(
    table: Table,
    catalog: &Catalog,
    counts: &BTreeMap<u16, Option<u64>>,
    from: u32,
) -> FormatResult<CatalogBatch> {
    let from = u16::try_from(from).ok();
    let mut id = Int32Builder::with_capacity(0);
    let mut rows = 0_usize;
    let mut bytes = 0_usize;
    let mut next = None;
    if table == Table::Schemas {
        let (mut name, mut enc, mut data) = (
            StringBuilder::with_capacity(0, 0),
            StringBuilder::with_capacity(0, 0),
            BinaryBuilder::with_capacity(0, 0),
        );
        for (k, s) in from.into_iter().flat_map(|f| catalog.schemas.range(f..)) {
            let size = schema_row_bytes(s);
            if rows >= BATCH_ROWS || (rows > 0 && bytes.saturating_add(size) > BATCH_BYTES) {
                next = Some(u32::from(*k));
                break;
            }
            id.append_value(i32::from(*k));
            name.append_value(&s.name);
            enc.append_value(&s.encoding);
            data.append_value(&s.data);
            rows += 1;
            bytes = bytes.saturating_add(size);
        }
        return Ok((
            vec![
                ("id", Arc::new(id.finish())),
                ("name", Arc::new(name.finish())),
                ("encoding", Arc::new(enc.finish())),
                ("data", Arc::new(data.finish())),
            ],
            rows,
            next,
        ));
    }
    let (mut topic, mut enc, mut schema_id, mut schema_name, mut metadata, mut count) = (
        StringBuilder::with_capacity(0, 0),
        StringBuilder::with_capacity(0, 0),
        Int32Builder::with_capacity(0),
        StringBuilder::with_capacity(0, 0),
        map_builder_of(
            StringBuilder::with_capacity(0, 0),
            StringBuilder::with_capacity(0, 0),
        ),
        Int64Builder::with_capacity(0),
    );
    for (k, c) in from.into_iter().flat_map(|f| catalog.channels.range(f..)) {
        let schema = catalog.schema_of(c).map(|s| &*s.name);
        let size = channel_row_bytes(catalog, c);
        if rows >= BATCH_ROWS || (rows > 0 && bytes.saturating_add(size) > BATCH_BYTES) {
            next = Some(u32::from(*k));
            break;
        }
        id.append_value(i32::from(*k));
        topic.append_value(&c.topic);
        enc.append_value(&c.message_encoding);
        schema_id.append_value(i32::from(c.schema_id));
        schema_name.append_option(schema);
        append_map(&mut metadata, &c.metadata)?;
        count.append_option(
            counts
                .get(k)
                .copied()
                .flatten()
                .and_then(|n| i64::try_from(n).ok()),
        );
        rows += 1;
        bytes = bytes.saturating_add(size);
    }
    Ok((
        vec![
            ("id", Arc::new(id.finish())),
            ("topic", Arc::new(topic.finish())),
            ("message_encoding", Arc::new(enc.finish())),
            ("schema_id", Arc::new(schema_id.finish())),
            ("schema_name", Arc::new(schema_name.finish())),
            ("metadata", Arc::new(metadata.finish())),
            ("message_count", Arc::new(count.finish())),
        ],
        rows,
        next,
    ))
}

/// The linear pass's state.
struct Linear {
    reader: LinearReader,
    /// The next file offset the reader reads.
    pos: u64,
    /// Fetched bytes from `pos` on.
    window: Option<(u64, Bytes)>,
    /// Channels and schemas met so far.
    catalog: Catalog,
    /// Whether schemas keep their data (the schemas table needs it).
    keep_schemas: bool,
    /// The codecs compressed chunks are inflated with, whole, before the
    /// reader is fed them as uncompressed chunks.
    codecs: Box<(ZstdChunk, Lz4Chunk)>,
    /// The compressed chunk the reader is being fed, inflated.
    inflated: Option<Inflated>,
    /// Messages per channel (for the channels table).
    counts: BTreeMap<u16, u64>,
    /// The file is read through.
    finished: bool,
    /// The offset of the next record header not yet handed to the reader,
    /// or `None` once past the footer (or on a header that cannot be
    /// read, which the reader then reports).
    next_record: Option<u64>,
    /// The uncompressed chunk at this offset has had its records checked to
    /// fit in it (the mcap crate trusts their lengths).
    plain_checked: Option<u64>,
    /// The schema data that chunk's messages copy into rows.
    copies: usize,
}

/// A compressed chunk inflated for the linear reader, which is fed it in
/// its place as an uncompressed chunk: `head`, then `records`.
struct Inflated {
    /// The end of the chunk record in the file.
    end: u64,
    /// The header of the uncompressed chunk record that stands for it.
    head: Vec<u8>,
    /// The inflated records, checked to fit in it.
    records: Vec<u8>,
    /// The offset of the compressed chunk record it stands for.
    at: u64,
    /// How much of `head` and then `records` the reader was fed.
    fed: usize,
}

impl Inflated {
    /// The bytes the reader is fed next (all of `head` before `records`).
    fn rest(&self) -> &[u8] {
        match self.fed.checked_sub(self.head.len()) {
            None => &self.head[self.fed..],
            Some(i) => self.records.get(i..).unwrap_or_default(),
        }
    }
}

/// What the decoder walks.
enum State {
    Count(u64),
    Chunks {
        reader: Box<IndexedReader>,
        /// The units, in file order; `next` is the next to fetch.
        units: Vec<ChunkUnit>,
        next: usize,
        /// The codecs chunks are inflated with before their CRC is checked
        /// and they are handed to `reader` (as uncompressed chunks).
        codecs: Box<(ZstdChunk, Lz4Chunk)>,
    },
    Linear(Box<Linear>),
    /// The channels or schemas table, in batches: `next` is the id the next
    /// batch starts at; `counts`, the messages per channel, when known.
    /// `catalog` is the one a linear read met, or `None` for the
    /// metadata's.
    Catalog {
        catalog: Option<Box<Catalog>>,
        counts: BTreeMap<u16, Option<u64>>,
        next: u32,
    },
    Records {
        units: Vec<Range<u64>>,
        next: usize,
    },
    Done,
}

/// The MCAP decoder (see the module docs).
pub(crate) struct McapDecoder {
    meta: Arc<McapMetadata>,
    req: ScanRequest,
    out_schema: SchemaRef,
    projector: Projector,
    state: State,
    messages: MessageRows,
    records: RecordRows,
    pending: BTreeMap<u64, Bytes>,
    pending_bytes: usize,
    /// The inflated size of the chunk being read or about to be (announced
    /// before it is built: [`Step::NeedData`] without ranges).
    chunk_bytes: usize,
    /// The chunk (by offset) whose inflated size was announced, and the one
    /// the driver reserved it for.
    asked: Option<u64>,
    granted: Option<u64>,
    /// An upper bound on the buffer the reader keeps between chunks: the
    /// indexed reader's chunk slot ([`grown`]), or the linear reader's input
    /// buffer ([`linear_buffer`]).
    retained: usize,
    /// An upper bound on the capacity, in bytes, of the indexed reader's
    /// per-message index ([`index_bytes`]), which it keeps between chunks.
    index_cap: usize,
    /// The bytes of the attachment about to be copied into the batch,
    /// announced (in [`Decoder::buffered_bytes`]) before the copy is made;
    /// counted in the batch once it is.
    copy: usize,
    /// Scratch bytes reserved, with the next chunk, for checking its
    /// Channel records' keys ([`check::distinct_keys`]): none until a chunk
    /// shows it needs some, which is then reserved and the chunk read again.
    distinct: usize,
    /// Room for what the read copies out of the chunk being read: in an
    /// indexed read, its payloads, at most a batch's worth (a batch closed
    /// mid-chunk leaves those copies to come); in a linear read, its
    /// records, whose payloads or
    /// schema data the read copies out of the reader. Announced (in
    /// [`Decoder::buffered_bytes`]) with the chunk, before any copy.
    payload: usize,
    /// Room for the string maps of the Channel and Metadata records a
    /// linear read parses (into maps of strings, many times their bytes for
    /// short entries): the most a record outside a chunk, or the Channel
    /// records of a chunk, have needed so far, reserved before they are
    /// parsed ([`check::record`]).
    maps: usize,
    metrics: ScanUnitMetrics,
    /// The time zone typed JSON messages read in.
    zone: String,
    /// When the read started (microseconds since the epoch): the date a
    /// typed JSON time without one takes.
    start: i64,
    /// The memory reserved for decoding the batch's typed `message`
    /// column: announced (in [`Decoder::buffered_bytes`]) once the rows'
    /// own bound ([`MessageRows::typed_need`]) passes it, before the next
    /// row is read and before the column is decoded; batches are also closed
    /// by it.
    typed_held: usize,
    /// Whether `typed_held` was raised and the driver has not yet granted
    /// it: until it does, each step asks for it again, and no row is read
    /// and no column decoded.
    typed_pending: bool,
    /// The channels and schemas a catalog-only linear read met.
    scanned: Option<Catalog>,
    /// A linear read for its catalog alone ([`McapDecoder::catalog_only`]).
    catalog_only: bool,
}

impl McapDecoder {
    pub(crate) fn new(
        meta: &Arc<McapMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
    ) -> FormatResult<Self> {
        let out_schema = req.output_schema().map_err(FormatError::Other)?;
        let opts = &meta.opts;
        let column = if meta.typed.is_some() {
            "message"
        } else {
            "payload"
        };
        let with_payload = req
            .projection
            .iter()
            .any(|p| p.0.first().is_some_and(|c| c == column));
        let with_schema_data = opts.include_schema
            && req
                .projection
                .iter()
                .any(|p| p.0.first().is_some_and(|c| c == "schema_data"));
        let state = match plan_of(meta, req) {
            Plan::Count(n) => State::Count(if units.units.is_empty() { 0 } else { n }),
            Plan::Catalog => {
                if units.units.is_empty() {
                    State::Done
                } else {
                    // Per-channel counts from the statistics, when they add
                    // up to their total (checked once) and, where every
                    // chunk's message indexes count its messages by channel,
                    // agree with them (else that channel's count is NULL),
                    // whether or not the messages are read through them.
                    // When the chunks are read linearly, messages outside
                    // them make the two differ too; the count is then NULL
                    // (unknown) rather than one nothing confirms. With no
                    // message indexes to confirm them, the counts are NULL
                    // too.
                    let stats = meta
                        .summary
                        .as_ref()
                        .and_then(|s| s.stats.as_ref())
                        .filter(|s| per_channel_total(s) == Some(s.message_count));
                    let indexed = meta.index_counts.as_ref();
                    let counts = meta
                        .catalog
                        .channels
                        .keys()
                        .map(|id| {
                            let n = stats
                                .map(|s| s.channel_message_counts.get(id).copied().unwrap_or(0))
                                .filter(|n| {
                                    indexed.is_some_and(|i| i.get(id).copied().unwrap_or(0) == *n)
                                });
                            (*id, n)
                        })
                        .collect();
                    // The metadata's own catalog, shared (it is charged
                    // with the metadata), not copied.
                    State::Catalog {
                        catalog: None,
                        counts,
                        next: 0,
                    }
                }
            }
            Plan::Records => State::Records {
                units: units.units.iter().map(|u| u.bytes.clone()).collect(),
                next: 0,
            },
            Plan::Linear => {
                if units.units.is_empty() {
                    State::Done
                } else {
                    // No decompressors: the reader is fed every compressed
                    // chunk inflated, as an uncompressed chunk. Every chunk's
                    // CRC is checked here before its first record is fed, so
                    // the reader does not hash its records a second time.
                    let reader = LinearReader::new_with_options(
                        LinearReaderOptions::default()
                            .with_validate_chunk_crcs(false)
                            .with_record_length_limit(opts.max_chunk),
                    );
                    State::Linear(Box::new(Linear {
                        reader,
                        pos: 0,
                        window: None,
                        catalog: Catalog::default(),
                        keep_schemas: opts.table == Table::Schemas || with_schema_data,
                        codecs: Box::new(decompressors()),
                        inflated: None,
                        counts: BTreeMap::new(),
                        finished: false,
                        next_record: Some(mcap::MAGIC.len() as u64),
                        plain_checked: None,
                        copies: 0,
                    }))
                }
            }
            Plan::Chunks => {
                let chunks: Vec<ChunkUnit> = units
                    .units
                    .iter()
                    .map(|u| {
                        meta.chunks
                            .get(u.index)
                            .cloned()
                            .ok_or_else(|| corrupt("a unit past the chunk index"))
                    })
                    .collect::<FormatResult<_>>()?;
                let Some(summary) = &meta.summary else {
                    return Err(corrupt("an indexed read without a summary"));
                };
                // The reader is told every chunk is uncompressed: chunks are
                // inflated and their CRC checked here, then handed over.
                let mut scoped = summary.clone();
                scoped.chunk_indexes = chunks.iter().map(plain_index).collect();
                let mut ro = IndexedReaderOptions::new()
                    .with_order(ReadOrder::File)
                    .with_record_length_limit(opts.max_chunk);
                if let Some(t) = &opts.topics {
                    ro = ro.include_topics(t.iter().cloned());
                }
                if let Some(s) = opts.start {
                    ro = ro.starting_at(s);
                }
                if let Some(e) = opts.end {
                    ro = ro.ending_before(e);
                }
                for c in &chunks {
                    check_chunk(c, opts.max_chunk)?;
                }
                let reader = IndexedReader::new_with_options(&scoped, ro).map_err(mcap_error)?;
                State::Chunks {
                    reader: Box::new(reader),
                    units: chunks,
                    next: 0,
                    codecs: Box::new(decompressors()),
                }
            }
        };
        Ok(Self {
            meta: Arc::clone(meta),
            req: req.clone(),
            out_schema,
            projector: Projector::new(&req.projection),
            state,
            messages: MessageRows::new(with_payload, opts.include_schema, with_schema_data),
            records: RecordRows::new(),
            pending: BTreeMap::new(),
            pending_bytes: 0,
            chunk_bytes: 0,
            asked: None,
            granted: None,
            retained: 0,
            index_cap: 0,
            copy: 0,
            distinct: 0,
            payload: 0,
            maps: 0,
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..ScanUnitMetrics::default()
            },
            zone: "UTC".to_owned(),
            start: 0,
            typed_held: 0,
            typed_pending: false,
            scanned: None,
            catalog_only: false,
        })
    }

    /// Whether the inflated size `size` of the chunk at `at` is reserved,
    /// with `extra` bytes of scratch; if not, announces it (see
    /// [`Step::NeedData`]), refusing a chunk over `maxChunkBytes` before
    /// anything is built for it.
    fn reserved(&mut self, at: u64, size: u64, codec: &str, extra: usize) -> FormatResult<bool> {
        let limit = self.meta.opts.max_chunk;
        let size = usize::try_from(size)
            .ok()
            .filter(|n| *n <= limit)
            .ok_or_else(|| FormatError::ChunkTooLarge {
                codec: if codec.is_empty() {
                    "MCAP".to_owned()
                } else {
                    format!("MCAP {codec}")
                },
                limit,
            })?;
        if self.granted == Some(at) {
            return Ok(true);
        }
        self.asked = Some(at);
        // The reader still holds its buffer: the indexed reader copies the
        // chunk into its slot, which grows to [`grown`]; the linear reader's
        // share for a chunk is its size until its records are known.
        let reader = if matches!(self.state, State::Chunks { .. }) {
            grown(self.retained, size)
        } else {
            size.max(self.retained)
        };
        self.chunk_bytes = reader.saturating_add(extra);
        Ok(false)
    }

    /// Whether the bytes of exactly `range` are pushed.
    fn holds(&self, range: &Range<u64>) -> bool {
        usize::try_from(range.end - range.start).is_ok_and(|len| {
            self.pending
                .get(&range.start)
                .is_some_and(|b| b.len() == len)
        })
    }

    /// Takes the pushed bytes of exactly `range`, if pushed.
    fn take(&mut self, range: &Range<u64>) -> Option<Bytes> {
        let len = usize::try_from(range.end - range.start).ok()?;
        if self
            .pending
            .get(&range.start)
            .is_none_or(|b| b.len() != len)
        {
            return None;
        }
        let b = self.pending.remove(&range.start)?;
        self.pending_bytes = self.pending_bytes.saturating_sub(b.len());
        Some(b)
    }

    /// The batch of the rows built so far, in the output schema.
    fn emit(&mut self, columns: &[(&'static str, ArrayRef)], rows: usize) -> FormatResult<Step> {
        let table = &self.req.table_schema;
        let arrays = table
            .fields()
            .iter()
            .map(|f| match columns.iter().find(|(n, _)| *n == f.name()) {
                // A column the read does not build is NULL.
                None => Ok(new_null_array(f.data_type(), rows)),
                Some((_, a)) if a.data_type() == f.data_type() => Ok(Arc::clone(a)),
                // A column of another type than the request's: an error,
                // not NULLs. A file whose messages have another type than
                // the table's never gets here: the scan's schema mapping
                // asks the decoder for the file's own type and fills the
                // fields the file lacks with NULL afterwards.
                Some((_, a)) => Err(FormatError::TypeMismatch {
                    column: format!("[{}]", f.name()),
                    expected: spark_name(f.data_type()),
                    actual: spark_name(a.data_type()),
                }),
            })
            .collect::<FormatResult<Vec<_>>>()?;
        let full = RecordBatch::try_new_with_options(
            Arc::clone(table),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| corrupt(format!("an invalid batch: {e}")))?;
        let batch = self.projector.project(&full).map_err(FormatError::Other)?;
        debug_assert_eq!(batch.schema(), self.out_schema);
        self.metrics.rows += rows as u64;
        Ok(Step::Batch(batch))
    }

    fn emit_messages(&mut self) -> FormatResult<Step> {
        let rows = self.messages.len();
        let mut columns = self.messages.finish()?;
        if let Some(typed) = &self.meta.typed
            && self.messages.with_payload
            && let Some(at) = columns.iter().position(|(name, _)| *name == "payload")
        {
            let (_, payload) = columns.remove(at);
            columns.push((
                "message",
                message_column(typed, &payload, &self.zone, self.start)?,
            ));
        }
        // The column is the batch's now.
        self.typed_held = 0;
        self.emit(&columns, rows)
    }

    /// Whether the batch's typed column needs more than is reserved for it:
    /// if so, announces its bound and a step ahead, which the caller asks
    /// the driver to reserve ([`Step::NeedData`] without ranges) before it
    /// reads another row or decodes the column.
    fn typed_unreserved(&mut self) -> bool {
        let need = self.messages.typed_need();
        if need <= self.typed_held {
            return false;
        }
        self.typed_held = need.saturating_add(TYPED_AHEAD);
        self.typed_pending = true;
        true
    }

    /// Sets the time zone typed JSON messages read in, and when the read
    /// started: both are the read's, not the cached metadata's.
    pub(crate) fn set_read(&mut self, zone: &str, start: i64) {
        zone.clone_into(&mut self.zone);
        self.start = start;
    }

    /// Makes a linear read return no rows: once done, it keeps the
    /// channels and schemas it met, for [`McapDecoder::scanned`].
    pub(crate) fn catalog_only(&mut self) {
        self.catalog_only = true;
    }

    /// The channels and schemas a [`McapDecoder::catalog_only`] linear read
    /// met, once it is done.
    pub(crate) fn scanned(self) -> Option<Catalog> {
        self.scanned
    }

    fn emit_records(&mut self) -> FormatResult<Step> {
        let rows = self.records.len();
        let columns = self.records.finish();
        self.emit(&columns, rows)
    }

    /// Whether the batch being built is full.
    fn full(&self) -> bool {
        self.messages.len() >= BATCH_ROWS
            || self.messages.bytes() >= BATCH_BYTES
            || self.messages.typed >= BATCH_BYTES
            || self.records.len() >= BATCH_ROWS
            || self.records.bytes() >= BATCH_BYTES
    }

    /// The rest of a read that is out of input: the last batch, then done.
    fn finish(&mut self) -> FormatResult<Step> {
        if self.messages.len() > 0 {
            return self.emit_messages();
        }
        if self.records.len() > 0 {
            return self.emit_records();
        }
        self.state = State::Done;
        Ok(Step::Done)
    }

    /// The next batch of the channels or schemas table.
    fn step_catalog(&mut self) -> FormatResult<Step> {
        if self.typed_pending {
            // The batch's ask, not granted yet.
            return Ok(Step::NeedData(Vec::new()));
        }
        let State::Catalog {
            catalog,
            counts,
            next,
        } = &mut self.state
        else {
            return Err(corrupt("a catalog read out of order"));
        };
        let catalog = catalog.as_deref().unwrap_or(&self.meta.catalog);
        let table = self.meta.opts.table;
        let need = catalog_batch_need(table, catalog, *next);
        if need > self.typed_held {
            self.typed_held = need;
            self.typed_pending = true;
            return Ok(Step::NeedData(Vec::new()));
        }
        let (columns, rows, more) = catalog_columns(table, catalog, counts, *next)?;
        match more {
            Some(n) => *next = n,
            None => self.state = State::Done,
        }
        // The columns are the batch's now.
        self.typed_held = 0;
        self.emit(&columns, rows)
    }

    fn step_chunks(&mut self) -> FormatResult<Step> {
        loop {
            if self.typed_pending {
                // The typed column's ask, not granted yet.
                return Ok(Step::NeedData(Vec::new()));
            }
            if self.full() {
                return self.emit_messages();
            }
            let State::Chunks {
                reader,
                units,
                next,
                ..
            } = &mut self.state
            else {
                return Err(corrupt("a chunk read out of order"));
            };
            match reader.next_event() {
                None => return self.finish(),
                Some(Err(e)) => return Err(read_error(e, self.meta.opts.max_chunk)),
                Some(Ok(IndexedReadEvent::Message { header, data })) => {
                    let keep = self
                        .meta
                        .catalog
                        .channels
                        .get(&header.channel_id)
                        .is_none_or(|c| self.meta.opts.keeps(header.log_time, &c.topic));
                    if keep {
                        let typed =
                            typed_bytes(self.meta.typed.as_ref(), self.messages.with_payload, data);
                        self.messages
                            .push(&self.meta.catalog, &header, data, typed)?;
                        if self.typed_unreserved() {
                            return Ok(Step::NeedData(Vec::new()));
                        }
                    }
                }
                Some(Ok(IndexedReadEvent::ReadChunkRequest { offset, length })) => {
                    let Some(skipped) = units[*next..]
                        .iter()
                        .position(|u| u.bytes.start.checked_add(PLAIN_DATA) == Some(offset))
                    else {
                        return Err(corrupt("a chunk request outside the scan's units"));
                    };
                    // The reader skips a unit none of whose messages it
                    // wants: the unit after this one is the next it asks for.
                    let found = *next + skipped;
                    let unit = &units[found];
                    if unit.index.uncompressed_size != length as u64 {
                        return Err(corrupt("a chunk request of the wrong length"));
                    }
                    // The chunk's header (for its CRC) and its data.
                    let range = unit.bytes.start..unit.data.end;
                    let size = unit.index.uncompressed_size;
                    let codec = unit.index.compression.clone();
                    let chunk_length = unit.bytes.end - unit.bytes.start;
                    let data_length = unit.data.end - unit.data.start;
                    let header = usize::try_from(unit.data.start - unit.bytes.start)
                        .map_err(|_| corrupt("a chunk header too large"))?;
                    // The messages the reader will index: as the chunk's
                    // message indexes count them, else as many as fit.
                    let listed = unit.rows;
                    // Its messages by channel, as its message indexes list
                    // them, counted off as its records are checked.
                    let mut by_channel: Option<Vec<(u16, u64)>> = unit
                        .channel_rows
                        .as_ref()
                        .map(|m| m.iter().map(|(id, n)| (*id, *n)).collect());
                    let most_messages = unit
                        .rows
                        .and_then(|r| usize::try_from(r).ok())
                        .unwrap_or_else(|| {
                            usize::try_from(size).unwrap_or(usize::MAX) / MIN_MESSAGE_RECORD
                        });
                    let index = index_bytes(self.index_cap, most_messages);
                    // An inflated copy is made before the reader takes its
                    // own, the chunk's Channel records are checked (with
                    // the scratch an earlier try showed they need), and the
                    // reader indexes the chunk's messages.
                    let plain_size = usize::try_from(size).unwrap_or(usize::MAX);
                    let extra = if codec.is_empty() {
                        0
                    } else {
                        plain_size.saturating_add(scratch_bytes(&codec, unit.index.compressed_size))
                    }
                    .saturating_add(index);
                    // `schema_data` is copied into every message's row, so
                    // its copies can be far more than the chunk: room for
                    // them is reserved with the chunk.
                    let copies = if self.messages.with_schema_data {
                        schema_copies(
                            &self.meta.catalog,
                            unit.channel_rows.as_ref(),
                            most_messages,
                        )
                    } else {
                        0
                    };
                    let extra = extra.saturating_add(copies);
                    if !self.holds(&range) {
                        return Ok(Step::NeedData(vec![range]));
                    }
                    if !self.reserved(range.start, size, &codec, extra + self.distinct)? {
                        return Ok(Step::NeedData(Vec::new()));
                    }
                    let Some(bytes) = self.take(&range) else {
                        return Ok(Step::NeedData(vec![range]));
                    };
                    let State::Chunks {
                        reader,
                        next,
                        codecs,
                        ..
                    } = &mut self.state
                    else {
                        return Err(corrupt("a chunk read out of order"));
                    };
                    // The chunk record as written must be the one its index
                    // describes: the index places its data.
                    let head = chunk_head(&bytes).map_err(corrupt)?;
                    if head.len.checked_add(9) != Some(chunk_length)
                        || head.size != size
                        || head.codec != codec.as_bytes()
                        || head.records_at != header
                        || head.records.len() as u64 != data_length
                    {
                        return Err(corrupt("a chunk that disagrees with its chunk index"));
                    }
                    let crc = head.crc;
                    let data = bytes.slice(header..);
                    let plain = if codec.is_empty() {
                        data
                    } else {
                        let n = usize::try_from(size).unwrap_or(usize::MAX);
                        Bytes::from(inflate(codecs, &codec, &data, n).map_err(mcap_error)?)
                    };
                    if crc != 0 && crc32(&plain) != crc {
                        return Err(corrupt("a chunk whose CRC does not match its data"));
                    }
                    let checked = check_records(
                        &plain,
                        Some(self.distinct),
                        by_channel.as_deref_mut(),
                        Some(&self.meta.catalog),
                    )
                    .map_err(corrupt)?;
                    if checked.scratch > self.distinct {
                        // A Channel record whose keys take more scratch to
                        // check than is reserved: reserve it and read the
                        // chunk again.
                        self.distinct = checked.scratch;
                        self.pending_bytes = self.pending_bytes.saturating_add(bytes.len());
                        self.pending.insert(range.start, bytes);
                        self.granted = None;
                        self.reserved(range.start, size, &codec, extra + checked.scratch)?;
                        return Ok(Step::NeedData(Vec::new()));
                    }
                    let messages = checked.messages;
                    if listed.is_some_and(|r| r != messages as u64) {
                        return Err(corrupt(
                            "a chunk whose messages differ from its message indexes",
                        ));
                    }
                    if messages > most_messages {
                        return Err(corrupt(
                            "a chunk with more messages than its message indexes list",
                        ));
                    }
                    reader
                        .insert_chunk_record_data(offset, &plain)
                        .map_err(|e| read_error(e, self.meta.opts.max_chunk))?;
                    *next = found + 1;
                    // The inflated copy and the fetched bytes are dropped
                    // here; the reader keeps its slot, grown to hold this
                    // chunk, and its message index.
                    self.retained = grown(self.retained, plain.len());
                    self.index_cap = index;
                    self.distinct = 0;
                    self.chunk_bytes = self.retained.saturating_add(self.index_cap);
                    // Its messages are copied as the reader yields them:
                    // until a batch closes, into room the inflated copy and
                    // the fetched bytes leave; after one, into room
                    // announced with the chunk, before any copy: its
                    // payloads, at most what one batch takes (it closes
                    // once its payloads reach `BATCH_BYTES`, with the
                    // payload that took it there).
                    let payloads = if self.messages.with_payload {
                        checked
                            .payloads
                            .min(BATCH_BYTES.saturating_add(checked.payload))
                    } else {
                        0
                    };
                    self.payload = payloads.saturating_add(copies);
                }
            }
        }
    }

    fn step_linear(&mut self) -> FormatResult<Step> {
        let table = self.meta.opts.table;
        loop {
            if self.typed_pending {
                // The typed column's ask, not granted yet.
                return Ok(Step::NeedData(Vec::new()));
            }
            if self.full() {
                return if table == Table::Messages {
                    self.emit_messages()
                } else {
                    self.emit_records()
                };
            }
            let State::Linear(lin) = &mut self.state else {
                return Err(corrupt("a linear read out of order"));
            };
            if lin.finished {
                if self.catalog_only {
                    // The catalog alone, with no table built from it.
                    self.scanned = Some(std::mem::take(&mut lin.catalog));
                    self.state = State::Done;
                    return Ok(Step::Done);
                }
                if matches!(table, Table::Channels | Table::Schemas) {
                    let catalog = std::mem::take(&mut lin.catalog);
                    let counts = catalog
                        .channels
                        .keys()
                        .map(|id| (*id, Some(lin.counts.get(id).copied().unwrap_or(0))))
                        .collect();
                    self.state = State::Catalog {
                        catalog: Some(Box::new(catalog)),
                        counts,
                        next: 0,
                    };
                    return self.step_catalog();
                }
                return self.finish();
            }
            match lin.reader.next_event() {
                None => lin.finished = true,
                Some(Err(e)) => return Err(read_error(e, self.meta.opts.max_chunk)),
                Some(Ok(LinearReadEvent::ReadRequest(n))) => {
                    if let Some(inflated) = &mut lin.inflated {
                        // The inflated chunk stands in for the chunk record,
                        // once the reader's buffer for its records is
                        // reserved (see below).
                        if inflated.fed == 0 && self.granted != Some(inflated.at) {
                            return Ok(Step::NeedData(Vec::new()));
                        }
                        let rest = inflated.rest();
                        let k = n.min(rest.len());
                        lin.reader.insert(k).copy_from_slice(&rest[..k]);
                        lin.reader.notify_read(k);
                        inflated.fed += k;
                        if inflated.rest().is_empty() {
                            lin.pos = inflated.end;
                            lin.next_record = Some(inflated.end);
                            lin.inflated = None;
                            // The inflated copy is released; the reader keeps
                            // its input buffer, and the next chunk is
                            // reserved as it is met.
                            self.chunk_bytes = self.retained;
                        }
                        continue;
                    }
                    let size = self.meta.size;
                    let held = lin
                        .window
                        .as_ref()
                        .filter(|(start, b)| *start <= lin.pos && lin.pos < start + b.len() as u64);
                    match held {
                        Some((start, b)) => {
                            let (start, b) = (*start, b.clone());
                            // A chunk is reserved before the reader is handed
                            // its first byte past the chunk's header.
                            let mut until = start + b.len() as u64;
                            // What the read copies out of the reader.
                            let copied = match table {
                                Table::Attachments => Some(0x09),
                                Table::Messages if self.messages.with_payload => Some(0x05),
                                _ if lin.keep_schemas => Some(0x03),
                                _ => None,
                            };
                            match next_chunk(lin, start, &b, self.retained, copied, self.maps) {
                                Some(Walk::Blocked(at) | Walk::Body(at, _)) if lin.pos < at => {
                                    until = until.min(at);
                                }
                                Some(Walk::Blocked(at)) => {
                                    // At a header the window cuts: fetch again
                                    // from it, unless the window already
                                    // starts there and cannot grow (it
                                    // reaches the end of the file or is a
                                    // whole window). A window copied out of
                                    // an inflated chunk's record can be
                                    // shorter than one header.
                                    if start == at
                                        && (until >= size || b.len() >= LINEAR_WINDOW_BYTES)
                                    {
                                        return Err(if until >= size {
                                            corrupt(
                                                "a record header cut off by the end of the file",
                                            )
                                        } else {
                                            corrupt("a chunk header longer than the read window")
                                        });
                                    }
                                    lin.window = None;
                                    continue;
                                }
                                Some(Walk::Chunk(at, _, codec, _))
                                    if !codec.is_empty() && lin.pos < at =>
                                {
                                    // Fed up to a compressed chunk, which is
                                    // then inflated whole.
                                    until = until.min(at);
                                }
                                Some(Walk::Chunk(at, chunk, codec, len))
                                    if lin.pos + n as u64 > at =>
                                {
                                    // A compressed chunk is inflated into a copy
                                    // the reader is fed from (and copies record
                                    // by record): reserved with its scratch.
                                    let extra = if codec.is_empty() {
                                        0
                                    } else {
                                        usize::try_from(chunk)
                                            .unwrap_or(usize::MAX)
                                            .saturating_add(scratch_bytes(&codec, len))
                                    };
                                    // Payloads or schema data copied out of
                                    // the reader: at most the chunk's records.
                                    // A checked chunk's schema data in rows
                                    // is added to it.
                                    if self.granted != Some(at) {
                                        let records = if copied.is_some_and(|o| o != 0x09) {
                                            usize::try_from(chunk).unwrap_or(usize::MAX)
                                        } else {
                                            0
                                        };
                                        let rows = if lin.plain_checked == Some(at) {
                                            lin.copies
                                        } else {
                                            0
                                        };
                                        self.payload = records.saturating_add(rows);
                                    }
                                    if !self.reserved(at, chunk, &codec, extra)? {
                                        return Ok(Step::NeedData(Vec::new()));
                                    }
                                    let State::Linear(lin) = &mut self.state else {
                                        return Err(corrupt("a linear read out of order"));
                                    };
                                    if lin.plain_checked != Some(at) {
                                        let max = self.meta.opts.max_chunk;
                                        let record = match whole_chunk(at, start, &b, size, max)? {
                                            Whole::Fetch(range) => {
                                                // Fetch the whole chunk, then check it.
                                                let Some(bytes) = self.take(&range) else {
                                                    return Ok(Step::NeedData(vec![range]));
                                                };
                                                let State::Linear(lin) = &mut self.state else {
                                                    return Err(corrupt(
                                                        "a linear read out of order",
                                                    ));
                                                };
                                                lin.window = Some((range.start, bytes));
                                                continue;
                                            }
                                            Whole::Held(record) => record,
                                        };
                                        let head =
                                            chunk_head(&b[record.clone()]).map_err(corrupt)?;
                                        // The records field itself, compressed
                                        // or not, is held to the limit, as the
                                        // indexed path holds `compressed_size`;
                                        // the record's own fields are allowed
                                        // on top only for the fetch above.
                                        if head.records.len() > max {
                                            return Err(FormatError::ChunkTooLarge {
                                                codec: if codec.is_empty() {
                                                    "MCAP".to_owned()
                                                } else {
                                                    format!("MCAP {codec}")
                                                },
                                                limit: max,
                                            });
                                        }
                                        if codec.is_empty() {
                                            // The reader trusts the size and
                                            // only checks the CRC once it has
                                            // handed over the records.
                                            if head.size != head.records.len() as u64 {
                                                return Err(corrupt(
                                                    "a chunk whose sizes disagree",
                                                ));
                                            }
                                            if head.crc != 0 && crc32(head.records) != head.crc {
                                                return Err(corrupt(
                                                    "a chunk whose CRC does not match its data",
                                                ));
                                            }
                                            let checked =
                                                check_records(head.records, None, None, None)
                                                    .map_err(corrupt)?;
                                            let most = checked.most;
                                            // Bytes after the records (fields
                                            // a later version adds), which the
                                            // reader buffers whole to skip.
                                            let extension = len_after_records(&head);
                                            lin.plain_checked = Some(at);
                                            lin.copies = if self.messages.with_schema_data {
                                                linear_copies(&lin.catalog, &checked)
                                            } else {
                                                0
                                            };
                                            // The reader's buffer grows with
                                            // the largest record or the
                                            // extension: announced again if
                                            // that is more than its share.
                                            let share = usize::try_from(chunk)
                                                .unwrap_or(usize::MAX)
                                                .max(self.retained);
                                            let reader = linear_buffer(most.max(extension));
                                            self.retained = self.retained.max(reader);
                                            // Its Channel records' maps, once
                                            // parsed: likewise.
                                            let maps = checked.maps > self.maps;
                                            self.maps = self.maps.max(checked.maps);
                                            if reader > share || maps || lin.copies > 0 {
                                                self.granted = None;
                                                continue;
                                            }
                                        } else {
                                            let records = usize::try_from(head.size)
                                                .map_err(|_| corrupt("a chunk too large"))?;
                                            let records = inflate(
                                                &mut lin.codecs,
                                                &codec,
                                                head.records,
                                                records,
                                            )
                                            .map_err(mcap_error)?;
                                            if head.crc != 0 && crc32(&records) != head.crc {
                                                return Err(corrupt(
                                                    "a chunk whose CRC does not match its data",
                                                ));
                                            }
                                            let checked = check_records(&records, None, None, None)
                                                .map_err(corrupt)?;
                                            let most = checked.most;
                                            let copies = if self.messages.with_schema_data {
                                                linear_copies(&lin.catalog, &checked)
                                            } else {
                                                0
                                            };
                                            let end = start + record.end as u64;
                                            let inflated = Inflated {
                                                end,
                                                head: plain_head(head.times, records.len()),
                                                records,
                                                at,
                                                fed: 0,
                                            };
                                            // The compressed bytes are dropped:
                                            // the rest of the window is copied
                                            // out of them.
                                            lin.window = Some((
                                                end,
                                                Bytes::copy_from_slice(&b[record.end..]),
                                            ));
                                            // The inflated copy and the reader's
                                            // buffer, which grows with the
                                            // largest record: announced again if
                                            // that is more than was reserved
                                            // (the scratch is released).
                                            self.retained = self.retained.max(linear_buffer(most));
                                            let need = self.retained.saturating_add(
                                                inflated.head.len() + inflated.records.len(),
                                            );
                                            lin.inflated = Some(inflated);
                                            // Its Channel records' maps, once
                                            // parsed, are reserved too.
                                            let maps = checked.maps > self.maps;
                                            self.maps = self.maps.max(checked.maps);
                                            self.payload = self.payload.saturating_add(copies);
                                            if need > self.chunk_bytes || maps || copies > 0 {
                                                self.chunk_bytes = self.chunk_bytes.max(need);
                                                self.granted = None;
                                                return Ok(Step::NeedData(Vec::new()));
                                            }
                                            continue;
                                        }
                                    }
                                    // Up to the chunk's first byte: the walk then
                                    // moves past it to the next chunk.
                                    until = until.min(at + 1);
                                }
                                Some(Walk::Body(at, len)) => {
                                    // Fetched whole from its header, then
                                    // walked again.
                                    let end = at.saturating_add(9).saturating_add(len);
                                    if end > size {
                                        return Err(corrupt(
                                            "a record cut off by the end of the file",
                                        ));
                                    }
                                    // Refused, as the reader's buffer for it
                                    // would be, before it is fetched.
                                    let limit = self.meta.opts.max_chunk;
                                    if usize::try_from(len).map_or(true, |n| n > limit) {
                                        return Err(FormatError::ChunkTooLarge {
                                            codec: "MCAP".to_owned(),
                                            limit,
                                        });
                                    }
                                    let range = at..end;
                                    let Some(bytes) = self.take(&range) else {
                                        return Ok(Step::NeedData(vec![range]));
                                    };
                                    let State::Linear(lin) = &mut self.state else {
                                        return Err(corrupt("a linear read out of order"));
                                    };
                                    lin.window = Some((range.start, bytes));
                                    continue;
                                }
                                Some(Walk::Record(at, len, copy, map))
                                    if lin.pos + n as u64 > at =>
                                {
                                    // The reader holds the whole record (fed
                                    // from windows of LINEAR_WINDOW for a long
                                    // one): reserve its buffer for it, which
                                    // it then keeps. An attachment read into
                                    // the batch is copied out of it, so the
                                    // copy is reserved too, in a batch of its
                                    // own if it does not fit in this one.
                                    let body = usize::try_from(len).unwrap_or(usize::MAX);
                                    if copy
                                        && table == Table::Attachments
                                        && self.records.starts_batch(body)
                                    {
                                        return self.emit_records();
                                    }
                                    // The buffer is taken as the reader's
                                    // only once the driver granted it: the
                                    // walk stops here (it is more than the
                                    // share) until then, even if a wait for
                                    // it was cancelled and the read resumed.
                                    let reader =
                                        self.retained.max(linear_buffer(body.saturating_add(9)));
                                    if self.granted != Some(at) {
                                        self.copy = if copy { body } else { 0 };
                                    }
                                    // Its map, once parsed: reserved with it.
                                    self.maps = self.maps.max(map);
                                    let more = reader.saturating_sub(body.max(self.retained));
                                    if !self.reserved(at, len, "", more)? {
                                        return Ok(Step::NeedData(Vec::new()));
                                    }
                                    self.retained = reader;
                                    until = until.min(at + 1);
                                }
                                _ => {}
                            }
                            let State::Linear(lin) = &mut self.state else {
                                return Err(corrupt("a linear read out of order"));
                            };
                            let from = usize::try_from(lin.pos - start).unwrap_or(usize::MAX);
                            let k = n
                                .min(b.len().saturating_sub(from))
                                .min(usize::try_from(until - lin.pos).unwrap_or(usize::MAX));
                            lin.reader.insert(k).copy_from_slice(&b[from..from + k]);
                            lin.reader.notify_read(k);
                            lin.pos += k as u64;
                        }
                        None if lin.pos >= size => {
                            lin.window = None;
                            lin.reader.notify_read(0);
                        }
                        None => {
                            lin.window = None;
                            // One window at a time, however much the reader
                            // asks for: it takes a record in pieces, and a
                            // long one is reserved as it is met.
                            let end = lin.pos.saturating_add(LINEAR_WINDOW).min(size);
                            let range = lin.pos..end;
                            let Some(bytes) = self.take(&range) else {
                                return Ok(Step::NeedData(vec![range]));
                            };
                            let State::Linear(lin) = &mut self.state else {
                                return Err(corrupt("a linear read out of order"));
                            };
                            lin.window = Some((range.start, bytes));
                        }
                    }
                }
                Some(Ok(LinearReadEvent::Record { data, opcode })) => {
                    // The record whose copy was announced with it: counted
                    // where it is copied to once it is.
                    let announced = self.copy != 0 && data.len() == self.copy;
                    let mut pushed = false;
                    check::record(opcode, data).map_err(corrupt)?;
                    let record = mcap::parse_record(opcode, data).map_err(mcap_error)?;
                    match record {
                        Record::Schema { header, data } => {
                            lin.catalog
                                .add_schema(
                                    header.id,
                                    &header.name,
                                    &header.encoding,
                                    &data,
                                    lin.keep_schemas,
                                )
                                .map_err(corrupt)?;
                        }
                        Record::Channel(ch) => lin.catalog.add_channel(ch).map_err(corrupt)?,
                        Record::Message { header, data } => {
                            let Some(ch) = lin.catalog.channels.get(&header.channel_id) else {
                                return Err(corrupt(format!(
                                    "a message on the unknown channel {}",
                                    header.channel_id
                                )));
                            };
                            *lin.counts.entry(header.channel_id).or_default() += 1;
                            if table == Table::Messages
                                && self.meta.opts.keeps(header.log_time, &ch.topic)
                            {
                                let typed = typed_bytes(
                                    self.meta.typed.as_ref(),
                                    self.messages.with_payload,
                                    &data,
                                );
                                self.messages.push(&lin.catalog, &header, &data, typed)?;
                                pushed = true;
                            }
                        }
                        r @ Record::Attachment { .. } if table == Table::Attachments => {
                            if let Record::Attachment { data, .. } = &r {
                                self.records.presize(data.len());
                            }
                            self.records.push(table, r)?;
                        }
                        r @ Record::Metadata(_) if table == Table::Metadata => {
                            self.records.push(table, r)?;
                        }
                        _ => {}
                    }
                    if announced {
                        self.copy = 0;
                    }
                    if pushed && self.typed_unreserved() {
                        return Ok(Step::NeedData(Vec::new()));
                    }
                }
            }
        }
    }

    fn step_records(&mut self) -> FormatResult<Step> {
        let table = self.meta.opts.table;
        loop {
            if self.full() {
                return self.emit_records();
            }
            let State::Records { units, next } = &mut self.state else {
                return Err(corrupt("a record read out of order"));
            };
            let Some(range) = units.get(*next).cloned() else {
                return self.finish();
            };
            let limit = self.meta.opts.max_chunk;
            if usize::try_from(range.end.saturating_sub(range.start).saturating_sub(9))
                .map_or(true, |n| n > limit)
            {
                return Err(FormatError::ChunkTooLarge {
                    codec: "MCAP".to_owned(),
                    limit,
                });
            }
            // An attachment is copied into the batch: in a batch of its own
            // if it does not fit in this one, and reserved before the copy.
            if table == Table::Attachments {
                let body = usize::try_from(range.end - range.start - 9).unwrap_or(usize::MAX);
                if self.records.starts_batch(body) {
                    return self.emit_records();
                }
                if self.granted != Some(range.start) {
                    self.copy = body;
                }
                if !self.reserved(range.start, 0, "", 0)? {
                    return Ok(Step::NeedData(Vec::new()));
                }
            }
            // A Metadata record's map is parsed into a map of strings, many
            // times its bytes for short entries: once its bytes are here,
            // that is reserved before it is parsed.
            if table == Table::Metadata
                && let Some(b) = self.pending.get(&range.start)
                && b.len() as u64 == range.end - range.start
                && self.granted != Some(range.start)
            {
                let map = match (b.first(), b.get(9..)) {
                    (Some(&opcode), Some(body)) => check::record(opcode, body).map_err(corrupt)?,
                    _ => 0,
                };
                if map > 0 {
                    self.copy = map;
                    self.reserved(range.start, 0, "", 0)?;
                    return Ok(Step::NeedData(Vec::new()));
                }
            }
            let Some(bytes) = self.take(&range) else {
                return Ok(Step::NeedData(vec![range]));
            };
            if let State::Records { next, .. } = &mut self.state {
                *next += 1;
            }
            let (Some(&opcode), Some(len)) = (bytes.first(), bytes.get(1..9)) else {
                return Err(corrupt("a truncated indexed record"));
            };
            let len = u64::from_le_bytes(len.try_into().map_err(|_| corrupt("a bad record"))?);
            if len != bytes.len() as u64 - 9 {
                return Err(corrupt(
                    "an indexed record whose length disagrees with its index",
                ));
            }
            check::record(opcode, &bytes[9..]).map_err(corrupt)?;
            let record = mcap::parse_record(opcode, &bytes[9..]).map_err(mcap_error)?;
            if let Record::Attachment { data, .. } = &record {
                self.records.presize(data.len());
            }
            self.records.push(table, record)?;
            // Counted in the batch now.
            self.copy = 0;
        }
    }
}

impl Decoder for McapDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        match &mut self.state {
            State::Done => Ok(Step::Done),
            State::Count(left) => {
                if *left == 0 {
                    self.state = State::Done;
                    return Ok(Step::Done);
                }
                let n = (*left).min(COUNT_ROWS);
                *left -= n;
                let rows = usize::try_from(n).map_err(|_| corrupt("a count too large"))?;
                self.metrics.rows += n;
                let batch = RecordBatch::try_new_with_options(
                    Arc::clone(&self.out_schema),
                    Vec::new(),
                    &RecordBatchOptions::new().with_row_count(Some(rows)),
                )
                .map_err(|e| corrupt(format!("an invalid batch: {e}")))?;
                Ok(Step::Batch(batch))
            }
            State::Catalog { .. } => self.step_catalog(),
            State::Chunks { .. } => self.step_chunks(),
            State::Linear(_) => self.step_linear(),
            State::Records { .. } => self.step_records(),
        }
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        if data.is_empty() {
            // The driver reserved what was announced.
            self.granted = self.asked;
            self.typed_pending = false;
        }
        for (r, b) in data {
            if r.start > r.end || b.len() as u64 != r.end - r.start {
                return Err(FormatError::Other(internal(format!(
                    "pushed {} bytes for the range {r:?}",
                    b.len()
                ))));
            }
            self.pending_bytes += b.len();
            self.metrics.bytes_pushed += b.len() as u64;
            self.pending.insert(r.start, b);
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        // The fetched window, and the channels and schemas a linear read has
        // met so far, or the catalog a channels or schemas read emits: held
        // across units, and counted at the next fetch (at most a window or
        // a reserved chunk later).
        let held = match &self.state {
            State::Linear(lin) => lin
                .window
                .as_ref()
                .map_or(0, |(_, b)| b.len())
                .saturating_add(lin.catalog.heap_size()),
            State::Catalog { catalog, .. } => catalog.as_ref().map_or(0, |c| c.heap_size()),
            _ => 0,
        };
        self.pending_bytes
            .saturating_add(held)
            .saturating_add(self.chunk_bytes)
            .saturating_add(self.payload)
            .saturating_add(self.copy)
            .saturating_add(self.maps)
            .saturating_add(self.typed_held)
    }

    fn working_bytes(&self) -> usize {
        // The typed column, built from the payloads when the batch is
        // emitted, is reserved beside them (`typed_held`).
        self.messages
            .bytes()
            .saturating_add(self.messages.len() * 64)
            .saturating_add(self.records.bytes())
            .saturating_add(self.records.len() * 64)
    }

    fn next_decode_bytes(&self) -> usize {
        match &self.state {
            State::Chunks { units, next, .. } => units.get(*next).map_or(0, |u| {
                let size = usize::try_from(u.index.uncompressed_size).unwrap_or(usize::MAX);
                // The reader's copy (and any scratch to check its Channel
                // records), and for a compressed chunk the inflated copy
                // and its scratch.
                let plain = size.saturating_add(self.distinct);
                if u.index.compression.is_empty() {
                    plain
                } else {
                    plain.saturating_add(size).saturating_add(scratch_bytes(
                        &u.index.compression,
                        u.index.compressed_size,
                    ))
                }
            }),
            State::Linear(_) => self.meta.opts.max_chunk.min(LINEAR_WINDOW_BYTES * 2),
            _ => 0,
        }
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}

#[cfg(test)]
mod walk_tests;
