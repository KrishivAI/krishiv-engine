// SPDX-License-Identifier: Apache-2.0
//! The MCAP decoder: a sans-IO state machine over one of four plans
//! ([`Plan`]). Chunks of an indexed file go through `mcap`'s
//! [`IndexedReader`], one chunk fetched at a time, each checked against
//! `krishiv.mcap.maxChunkBytes` before it is inflated; a file without a
//! usable index goes through its [`LinearReader`], fed from the file in
//! windows. Rows are built into the table's columns, then projected.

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
use super::codec::decompressors;
use super::meta::{Catalog, ChunkUnit, McapMetadata, per_channel_total};
use super::options::Table;
use super::typed::message_column;
use crate::error::{FormatError, FormatResult, internal, unsupported};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::request::{Projector, ScanRequest};

/// Rows a batch holds at most.
const BATCH_ROWS: usize = 8192;
/// Payload bytes a batch holds at most (before the row that passes it).
const BATCH_BYTES: usize = 32 << 20;
/// Rows of one row-count batch answered from the statistics.
const COUNT_ROWS: u64 = 1 << 20;
/// Bytes fetched at once by the linear reader.
const LINEAR_WINDOW: u64 = 4 << 20;
/// [`LINEAR_WINDOW`] as a length.
const LINEAR_WINDOW_BYTES: usize = 4 << 20;

/// A data error.
pub(crate) fn corrupt(reason: impl Into<String>) -> FormatError {
    FormatError::Corrupt(reason.into())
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

/// An `mcap` error while reading records, where a record or chunk over
/// `limit` bytes is the `maxChunkBytes` refusal.
fn read_error(e: McapError, limit: usize) -> FormatError {
    match e {
        McapError::ChunkTooLarge(_) => FormatError::ChunkTooLarge {
            codec: "MCAP".to_owned(),
            limit,
        },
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
        Table::Channels | Table::Schemas if meta.catalog_complete => Plan::Catalog,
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
}

impl MessageRows {
    fn new(with_payload: bool) -> Self {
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
        }
    }

    /// Appends one message (already filtered).
    fn push(&mut self, catalog: &Catalog, h: &MessageHeader, data: &[u8]) -> FormatResult<()> {
        let ch = catalog
            .channels
            .get(&h.channel_id)
            .ok_or_else(|| corrupt(format!("a message on the unknown channel {}", h.channel_id)))?;
        let time = |t: u64, what: &str| {
            i64::try_from(t).map_err(|_| corrupt(format!("a message {what} past 2262")))
        };
        self.log_time.append_value(time(h.log_time, "log_time")?);
        self.publish_time
            .append_value(time(h.publish_time, "publish_time")?);
        self.topic.append_value(&ch.topic);
        self.channel_id.append_value(i32::from(h.channel_id));
        self.sequence.append_value(i64::from(h.sequence));
        self.message_encoding.append_value(&ch.message_encoding);
        self.schema_name
            .append_option(catalog.schema_of(ch).map(|s| &*s.name));
        if self.with_payload {
            self.payload.append_value(data);
        } else {
            self.payload.append_null();
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.topic.len()
    }

    fn bytes(&self) -> usize {
        self.payload.values_slice().len()
    }

    fn finish(&mut self) -> FormatResult<Vec<(&'static str, ArrayRef)>> {
        Ok(vec![
            ("topic", Arc::new(self.topic.finish())),
            ("channel_id", Arc::new(self.channel_id.finish())),
            ("sequence", Arc::new(self.sequence.finish())),
            ("log_time", Arc::new(self.log_time.finish())),
            ("publish_time", Arc::new(self.publish_time.finish())),
            ("message_encoding", Arc::new(self.message_encoding.finish())),
            ("schema_name", Arc::new(self.schema_name.finish())),
            ("payload", Arc::new(self.payload.finish())),
        ])
    }
}

/// A map<string, string> builder named as Spark names map fields.
fn map_builder() -> MapBuilder<StringBuilder, StringBuilder> {
    MapBuilder::new(
        Some(MapFieldNames {
            entry: "entries".to_owned(),
            key: "key".to_owned(),
            value: "value".to_owned(),
        }),
        StringBuilder::new(),
        StringBuilder::new(),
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
        }
    }

    fn len(&self) -> usize {
        self.name.len()
    }

    fn push(&mut self, table: Table, record: Record<'_>) -> FormatResult<()> {
        match (table, record) {
            (Table::Attachments, Record::Attachment { header, data, .. }) => {
                let time =
                    |t: u64| i64::try_from(t).map_err(|_| corrupt("an attachment time past 2262"));
                self.name.append_value(&header.name);
                self.media_type.append_value(&header.media_type);
                self.log_time.append_value(time(header.log_time)?);
                self.create_time.append_value(time(header.create_time)?);
                self.data.append_value(&data);
                Ok(())
            }
            (Table::Metadata, Record::Metadata(m)) => {
                self.name.append_value(&m.name);
                append_map(&mut self.metadata, &m.metadata)
            }
            (_, other) => Err(corrupt(format!(
                "an index that points at a record of opcode {:#04x}",
                other.opcode()
            ))),
        }
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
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

/// The channels or schemas table of `catalog`.
fn catalog_columns(
    table: Table,
    catalog: &Catalog,
    counts: &dyn Fn(u16) -> Option<u64>,
) -> FormatResult<(Vec<(&'static str, ArrayRef)>, usize)> {
    let mut id = Int32Builder::new();
    if table == Table::Schemas {
        let (mut name, mut enc, mut data) = (
            StringBuilder::new(),
            StringBuilder::new(),
            BinaryBuilder::new(),
        );
        for (k, s) in &catalog.schemas {
            id.append_value(i32::from(*k));
            name.append_value(&s.name);
            enc.append_value(&s.encoding);
            data.append_value(&s.data);
        }
        let n = catalog.schemas.len();
        return Ok((
            vec![
                ("id", Arc::new(id.finish())),
                ("name", Arc::new(name.finish())),
                ("encoding", Arc::new(enc.finish())),
                ("data", Arc::new(data.finish())),
            ],
            n,
        ));
    }
    let (mut topic, mut enc, mut schema_id, mut schema_name, mut metadata, mut count) = (
        StringBuilder::new(),
        StringBuilder::new(),
        Int32Builder::new(),
        StringBuilder::new(),
        map_builder(),
        Int64Builder::new(),
    );
    for (k, c) in &catalog.channels {
        id.append_value(i32::from(*k));
        topic.append_value(&c.topic);
        enc.append_value(&c.message_encoding);
        schema_id.append_value(i32::from(c.schema_id));
        schema_name.append_option(catalog.schema_of(c).map(|s| &*s.name));
        append_map(&mut metadata, &c.metadata)?;
        count.append_option(counts(*k).and_then(|n| i64::try_from(n).ok()));
    }
    let n = catalog.channels.len();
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
        n,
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
}

/// What the decoder walks.
enum State {
    Count(u64),
    Chunks {
        reader: Box<IndexedReader>,
        /// The units, in file order; `next` is the next to fetch.
        units: Vec<ChunkUnit>,
        next: usize,
    },
    Linear(Box<Linear>),
    Catalog,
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
    metrics: ScanUnitMetrics,
    /// The time zone typed JSON messages read in.
    zone: String,
    /// The channels and schemas a linear read of the channels table met.
    scanned: Option<Catalog>,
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
        let state = match plan_of(meta, req) {
            Plan::Count(n) => State::Count(if units.units.is_empty() { 0 } else { n }),
            Plan::Catalog => {
                if units.units.is_empty() {
                    State::Done
                } else {
                    State::Catalog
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
                    let mut reader = LinearReader::new_with_options(
                        LinearReaderOptions::default()
                            .with_validate_chunk_crcs(true)
                            .with_record_length_limit(opts.max_chunk),
                    );
                    let (zstd, lz4) = decompressors();
                    reader.add_decompressor(zstd).map_err(mcap_error)?;
                    reader.add_decompressor(lz4).map_err(mcap_error)?;
                    State::Linear(Box::new(Linear {
                        reader,
                        pos: 0,
                        window: None,
                        catalog: Catalog::default(),
                        counts: BTreeMap::new(),
                        finished: false,
                        next_record: Some(mcap::MAGIC.len() as u64),
                        plain_checked: None,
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
                let mut scoped = summary.clone();
                scoped.chunk_indexes = chunks.iter().map(|c| c.index.clone()).collect();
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
                let mut reader =
                    IndexedReader::new_with_options(&scoped, ro).map_err(mcap_error)?;
                let (zstd, lz4) = decompressors();
                reader.add_decompressor(zstd).map_err(mcap_error)?;
                reader.add_decompressor(lz4).map_err(mcap_error)?;
                State::Chunks {
                    reader: Box::new(reader),
                    units: chunks,
                    next: 0,
                }
            }
        };
        Ok(Self {
            meta: Arc::clone(meta),
            req: req.clone(),
            out_schema,
            projector: Projector::new(&req.projection),
            state,
            messages: MessageRows::new(with_payload),
            records: RecordRows::new(),
            pending: BTreeMap::new(),
            pending_bytes: 0,
            chunk_bytes: 0,
            asked: None,
            granted: None,
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..ScanUnitMetrics::default()
            },
            zone: "UTC".to_owned(),
            scanned: None,
        })
    }

    /// Whether the inflated size `size` of the chunk at `at` is reserved;
    /// if not, announces it (see [`Step::NeedData`]), refusing a chunk over
    /// `maxChunkBytes` before anything is built for it.
    fn reserved(&mut self, at: u64, size: u64, codec: &str) -> FormatResult<bool> {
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
        self.chunk_bytes = size;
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
            .map(|f| {
                columns
                    .iter()
                    .find(|(n, _)| *n == f.name())
                    .map(|(_, a)| Arc::clone(a))
                    .filter(|a| a.data_type() == f.data_type())
                    .unwrap_or_else(|| new_null_array(f.data_type(), rows))
            })
            .collect();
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
            && let Some((_, payload)) = columns.pop()
        {
            columns.push(("message", message_column(typed, &payload, &self.zone)?));
        }
        self.emit(&columns, rows)
    }

    /// Sets the time zone typed JSON messages read in.
    pub(crate) fn set_time_zone(&mut self, zone: &str) {
        zone.clone_into(&mut self.zone);
    }

    /// The channels and schemas a linear read of the channels table met,
    /// once it is done.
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
            || self.records.len() >= BATCH_ROWS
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

    fn step_chunks(&mut self) -> FormatResult<Step> {
        loop {
            if self.full() {
                return self.emit_messages();
            }
            let State::Chunks {
                reader,
                units,
                next,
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
                        self.messages.push(&self.meta.catalog, &header, data)?;
                    }
                }
                Some(Ok(IndexedReadEvent::ReadChunkRequest { offset, length })) => {
                    let Some(unit) = units[*next..].iter().position(|u| u.data.start == offset)
                    else {
                        return Err(corrupt("a chunk request outside the scan's units"));
                    };
                    let unit = &units[*next + unit];
                    if unit.data.end - unit.data.start != length as u64 {
                        return Err(corrupt("a chunk request of the wrong length"));
                    }
                    let range = unit.data.clone();
                    let size = unit.index.uncompressed_size;
                    let codec = unit.index.compression.clone();
                    if !self.holds(&range) {
                        return Ok(Step::NeedData(vec![range]));
                    }
                    if !self.reserved(range.start, size, &codec)? {
                        return Ok(Step::NeedData(Vec::new()));
                    }
                    let Some(bytes) = self.take(&range) else {
                        return Ok(Step::NeedData(vec![range]));
                    };
                    let State::Chunks { reader, next, .. } = &mut self.state else {
                        return Err(corrupt("a chunk read out of order"));
                    };
                    reader
                        .insert_chunk_record_data(offset, &bytes)
                        .map_err(mcap_error)?;
                    *next += 1;
                }
            }
        }
    }

    fn step_linear(&mut self) -> FormatResult<Step> {
        let table = self.meta.opts.table;
        loop {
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
                if matches!(table, Table::Channels | Table::Schemas) {
                    let scanned = lin.catalog.clone();
                    let counts = &lin.counts;
                    let (columns, rows) = catalog_columns(table, &lin.catalog, &|id| {
                        Some(counts.get(&id).copied().unwrap_or(0))
                    })?;
                    self.state = State::Done;
                    self.scanned = Some(scanned);
                    return self.emit(&columns, rows);
                }
                return self.finish();
            }
            match lin.reader.next_event() {
                None => lin.finished = true,
                Some(Err(e)) => return Err(read_error(e, self.meta.opts.max_chunk)),
                Some(Ok(LinearReadEvent::ReadRequest(n))) => {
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
                            if let Some((at, size, codec)) = next_chunk(lin, start, &b)
                                && lin.pos + n as u64 > at
                            {
                                if !self.reserved(at, size, &codec)? {
                                    return Ok(Step::NeedData(Vec::new()));
                                }
                                if codec.is_empty() {
                                    let State::Linear(lin) = &mut self.state else {
                                        return Err(corrupt("a linear read out of order"));
                                    };
                                    if lin.plain_checked != Some(at) {
                                        let max = self.meta.opts.max_chunk;
                                        match plain_chunk(at, start, &b, self.meta.size, max)? {
                                            Some(range) => {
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
                                            None => lin.plain_checked = Some(at),
                                        }
                                    }
                                }
                                // Up to the chunk's first byte: the walk then
                                // moves past it to the next chunk.
                                until = until.min(at + 1);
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
                            let end = lin
                                .pos
                                .saturating_add((n as u64).max(LINEAR_WINDOW))
                                .min(size);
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
                    check::record(opcode, data).map_err(corrupt)?;
                    let record = mcap::parse_record(opcode, data).map_err(mcap_error)?;
                    match record {
                        Record::Schema { header, data } => {
                            lin.catalog.add_schema(
                                header.id,
                                &header.name,
                                &header.encoding,
                                &data,
                            );
                        }
                        Record::Channel(ch) => lin.catalog.add_channel(ch),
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
                                self.messages.push(&lin.catalog, &header, &data)?;
                            }
                        }
                        r @ Record::Attachment { .. } if table == Table::Attachments => {
                            self.records.push(table, r)?;
                        }
                        r @ Record::Metadata(_) if table == Table::Metadata => {
                            self.records.push(table, r)?;
                        }
                        _ => {}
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
            self.records.push(table, record)?;
        }
    }
}

/// Walks the record headers of `lin` that start before its position, in the
/// fetched window `b` (from `start`), up to the next chunk: its offset,
/// inflated size and compression, while its header is in the window. A
/// header that cannot be read ends the walk (the reader reports the
/// damage).
fn next_chunk(lin: &mut Linear, start: u64, b: &Bytes) -> Option<(u64, u64, String)> {
    let end = start + b.len() as u64;
    loop {
        let at = lin.next_record?;
        if at < start || at + 9 > end {
            // Not in this window yet (the reader is before it), or the
            // header spans windows: read once the window moves.
            return None;
        }
        let i = usize::try_from(at - start).ok()?;
        let opcode = b[i];
        let len = u64::from_le_bytes(b[i + 1..i + 9].try_into().ok()?);
        let next = at.checked_add(9)?.checked_add(len);
        if opcode == 0x06 {
            // message_start_time, message_end_time, uncompressed_size,
            // uncompressed_crc, compression (u32 length + text).
            let h = i + 9;
            if b.len() < h + 32 {
                return None;
            }
            let size = u64::from_le_bytes(b[h + 16..h + 24].try_into().ok()?);
            let compressed_len = u32::from_le_bytes(b[h + 28..h + 32].try_into().ok()?) as usize;
            let codec = b
                .get(h + 32..h + 32 + compressed_len)
                .map(|c| String::from_utf8_lossy(c).into_owned())
                .unwrap_or_default();
            if lin.pos <= at {
                return Some((at, size, codec));
            }
        }
        lin.next_record = if opcode == 0x02 { None } else { next };
        lin.next_record?;
    }
}

/// Checks the uncompressed chunk record at `at` in the window `b` (from
/// `start`): its records must tile its data, because the mcap crate trusts
/// their lengths. `Ok(Some(range))` asks for a window holding the whole
/// chunk (from the window's start) first.
fn plain_chunk(
    at: u64,
    start: u64,
    b: &Bytes,
    size: u64,
    max_chunk: usize,
) -> FormatResult<Option<Range<u64>>> {
    let i = usize::try_from(at - start).map_err(|_| corrupt("a chunk past the window"))?;
    let head = b
        .get(i..i + 9)
        .ok_or_else(|| corrupt("a truncated chunk header"))?;
    let len = u64::from_le_bytes(head[1..9].try_into().map_err(|_| corrupt("a bad chunk"))?);
    let end = at
        .checked_add(9)
        .and_then(|e| e.checked_add(len))
        .filter(|e| *e <= size)
        .ok_or_else(|| corrupt("a chunk past the end of the file"))?;
    if usize::try_from(len).map_or(true, |n| n > max_chunk.saturating_add(1 << 16)) {
        return Err(FormatError::ChunkTooLarge {
            codec: "MCAP".to_owned(),
            limit: max_chunk,
        });
    }
    let held = start + b.len() as u64;
    if end > held {
        return Ok(Some(start..end));
    }
    let j = usize::try_from(end - start).map_err(|_| corrupt("a chunk past the window"))?;
    check_plain(&b[i + 9..j]).map_err(corrupt)?;
    Ok(None)
}

/// Checks that the records of an uncompressed chunk body fit in it.
fn check_plain(body: &[u8]) -> Result<(), String> {
    // message_start_time, message_end_time, uncompressed_size,
    // uncompressed_crc, then the compression string and the records.
    let compressed_len = body
        .get(28..32)
        .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]) as usize)
        .ok_or("a truncated chunk header")?;
    let at = 32usize
        .checked_add(compressed_len)
        .ok_or("a bad chunk compression")?;
    let n = body
        .get(at..at + 8)
        .map(|c| u64::from_le_bytes(c.try_into().unwrap_or([0; 8])))
        .ok_or("a truncated chunk header")?;
    let records = body.get(at + 8..).ok_or("a truncated chunk")?;
    if n != records.len() as u64 {
        return Err("a chunk whose record size disagrees with its length".to_owned());
    }
    let mut pos = 0usize;
    while pos < records.len() {
        let len = records
            .get(pos + 1..pos + 9)
            .map(|c| u64::from_le_bytes(c.try_into().unwrap_or([0; 8])))
            .ok_or("a record header past the end of its chunk")?;
        pos = usize::try_from(len)
            .ok()
            .and_then(|l| (pos + 9).checked_add(l))
            .filter(|e| *e <= records.len())
            .ok_or("a record past the end of its chunk")?;
    }
    Ok(())
}

/// Refuses a chunk larger than the reader holds at once, before anything is
/// fetched or allocated.
pub(crate) fn check_chunk(c: &ChunkUnit, limit: usize) -> FormatResult<()> {
    let too_large = |n: u64| usize::try_from(n).map_or(true, |n| n > limit);
    if too_large(c.index.uncompressed_size) || too_large(c.index.compressed_size) {
        return Err(FormatError::ChunkTooLarge {
            codec: if c.index.compression.is_empty() {
                "MCAP".to_owned()
            } else {
                format!("MCAP {}", c.index.compression)
            },
            limit,
        });
    }
    Ok(())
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
            State::Catalog => {
                let stats = self.meta.summary.as_ref().and_then(|s| s.stats.as_ref());
                let counts = |id: u16| {
                    stats.and_then(|s| {
                        (per_channel_total(s) == Some(s.message_count))
                            .then(|| s.channel_message_counts.get(&id).copied().unwrap_or(0))
                    })
                };
                let (columns, rows) =
                    catalog_columns(self.meta.opts.table, &self.meta.catalog, &counts)?;
                self.state = State::Done;
                self.emit(&columns, rows)
            }
            State::Chunks { .. } => self.step_chunks(),
            State::Linear(_) => self.step_linear(),
            State::Records { .. } => self.step_records(),
        }
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        if data.is_empty() {
            // The driver reserved what was announced.
            self.granted = self.asked;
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
        let window = match &self.state {
            State::Linear(lin) => lin.window.as_ref().map_or(0, |(_, b)| b.len()),
            _ => 0,
        };
        self.pending_bytes + window + self.chunk_bytes
    }

    fn working_bytes(&self) -> usize {
        self.messages
            .bytes()
            .saturating_add(self.messages.len() * 64)
    }

    fn next_decode_bytes(&self) -> usize {
        match &self.state {
            State::Chunks { units, next, .. } => units.get(*next).map_or(0, |u| {
                usize::try_from(u.index.uncompressed_size).unwrap_or(usize::MAX)
            }),
            State::Linear(_) => self.meta.opts.max_chunk.min(LINEAR_WINDOW_BYTES * 2),
            _ => 0,
        }
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
