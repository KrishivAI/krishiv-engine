// SPDX-License-Identifier: Apache-2.0
//! The metadata pass of an MCAP file: the start magic, then the summary
//! section through `mcap`'s sans-IO [`SummaryReader`] (fed from the
//! [`IoContext`] in windows from the end of the file), checked against the
//! file's length before anything relies on it. A file with a summary and a
//! chunk index is read chunk by chunk; anything else is read in one linear
//! pass ([`McapMetadata::indexed`]).

use std::collections::BTreeMap;
use std::io::SeekFrom;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use bytes::Bytes;
use krishiv_memory::Reservation;
use mcap::Summary;
use mcap::records::{AttachmentIndex, ChunkIndex, MetadataIndex};
use mcap::sans_io::{SummaryReadEvent, SummaryReader, SummaryReaderOptions};

use super::check;
use super::codec::{crc32, crc32_extend};
use super::decode::{McapDecoder, check_chunk};
use super::options::{Decode, McapOptions, Table};
use super::typed::Typed;
use crate::error::{FormatError, FormatResult};
use crate::format::{Decoder, FileMetadata, Step};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::request::{ColumnPath, ScalarValue, ScanRequest};
use crate::stats::{ColumnStatistics, FileStatistics, Precision};

/// The bytes fetched at once while reading the summary.
const WINDOW: u64 = 1 << 20;

/// The smallest valid file: magic, footer record (29 bytes), magic.
const MIN_FILE: u64 = 8 + 29 + 8;

/// Each message index record's bytes besides its entries (opcode, length,
/// channel id, array length); each entry is 16 bytes.
const MESSAGE_INDEX_HEAD: u64 = 1 + 8 + 2 + 4;
/// A record's opcode and length: the shortest record.
const RECORD_HEAD: u64 = 1 + 8;

/// A corrupt-metadata error.
pub(crate) fn corrupt_footer(reason: impl Into<String>) -> FormatError {
    FormatError::CorruptFooter(reason.into())
}

/// A schema record.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SchemaInfo {
    pub name: Arc<str>,
    pub encoding: Arc<str>,
    pub data: Bytes,
}

/// A channel record.
#[derive(Debug, Clone)]
pub(crate) struct ChannelInfo {
    pub topic: Arc<str>,
    pub message_encoding: Arc<str>,
    /// 0 for a schemaless channel.
    pub schema_id: u16,
    pub metadata: BTreeMap<String, String>,
}

/// The channels and schemas known so far, by id.
#[derive(Debug, Clone, Default)]
pub(crate) struct Catalog {
    pub channels: BTreeMap<u16, ChannelInfo>,
    pub schemas: BTreeMap<u16, SchemaInfo>,
    /// The length and CRC-32 of the data of each schema read from the data
    /// section, so that a repeat of it is checked even when its data is
    /// not kept.
    digests: BTreeMap<u16, (usize, u32)>,
}

impl Catalog {
    /// The channels and schemas of a summary.
    fn of(summary: &Summary) -> Self {
        let mut c = Self::default();
        for (id, s) in &summary.schemas {
            c.schemas.insert(
                *id,
                SchemaInfo {
                    name: s.name.as_str().into(),
                    encoding: s.encoding.as_str().into(),
                    data: Bytes::copy_from_slice(&s.data),
                },
            );
        }
        for (id, ch) in &summary.channels {
            c.channels.insert(
                *id,
                ChannelInfo {
                    topic: ch.topic.as_str().into(),
                    message_encoding: ch.message_encoding.as_str().into(),
                    schema_id: ch.schema.as_ref().map_or(0, |s| s.id),
                    metadata: ch.metadata.clone(),
                },
            );
        }
        c
    }

    /// Adds a schema record read from the data section; its `data` is kept
    /// only when `keep_data` (the schemas table and schema discovery need
    /// it, a messages or channels read does not).
    ///
    /// # Errors
    /// A schema whose id an earlier one with another name, encoding or data
    /// took (the format allows a repeat only of the same schema).
    pub(crate) fn add_schema(
        &mut self,
        id: u16,
        name: &str,
        encoding: &str,
        data: &[u8],
        keep_data: bool,
    ) -> Result<(), String> {
        if id == 0 {
            return Ok(());
        }
        let digest = (data.len(), crc32(data));
        if let Some(s) = self.schemas.get(&id) {
            let same = *s.name == *name
                && *s.encoding == *encoding
                && self.digests.get(&id) == Some(&digest)
                && (!keep_data || s.data[..] == *data);
            return if same {
                Ok(())
            } else {
                Err(format!("the schema {id} defined twice, differently"))
            };
        }
        self.digests.insert(id, digest);
        self.schemas.insert(
            id,
            SchemaInfo {
                name: name.into(),
                encoding: encoding.into(),
                data: if keep_data {
                    Bytes::copy_from_slice(data)
                } else {
                    Bytes::new()
                },
            },
        );
        Ok(())
    }

    /// Adds a channel record read from the data section.
    ///
    /// # Errors
    /// A channel whose id an earlier one with another topic, encoding,
    /// schema or metadata took (the format allows a repeat only of the
    /// same channel).
    pub(crate) fn add_channel(&mut self, ch: mcap::records::Channel) -> Result<(), String> {
        if let Some(c) = self.channels.get(&ch.id) {
            let same = *c.topic == *ch.topic
                && *c.message_encoding == *ch.message_encoding
                && c.schema_id == ch.schema_id
                && c.metadata == ch.metadata;
            return if same {
                Ok(())
            } else {
                Err(format!("the channel {} defined twice, differently", ch.id))
            };
        }
        self.channels.insert(
            ch.id,
            ChannelInfo {
                topic: ch.topic.as_str().into(),
                message_encoding: ch.message_encoding.as_str().into(),
                schema_id: ch.schema_id,
                metadata: ch.metadata,
            },
        );
        Ok(())
    }

    /// The schema of channel `ch`, if it has one.
    pub(crate) fn schema_of(&self, ch: &ChannelInfo) -> Option<&SchemaInfo> {
        (ch.schema_id != 0)
            .then(|| self.schemas.get(&ch.schema_id))
            .flatten()
    }

    /// Heap bytes, roughly.
    pub(crate) fn heap_size(&self) -> usize {
        self.digests.len() * 48
            + self
                .schemas
                .values()
                .map(|s| s.name.len() + s.encoding.len() + s.data.len() + 64)
                .sum::<usize>()
            + self
                .channels
                .values()
                .map(|c| {
                    c.topic.len()
                        + c.message_encoding.len()
                        + c.metadata
                            .iter()
                            .map(|(k, v)| k.len() + v.len() + check::MAP_ENTRY_BYTES)
                            .sum::<usize>()
                        + 96
                })
                .sum::<usize>()
    }
}

/// One chunk of an indexed file: a scan unit.
#[derive(Debug, Clone)]
pub(crate) struct ChunkUnit {
    pub index: ChunkIndex,
    /// The whole chunk record (its midpoint decides its split).
    pub bytes: Range<u64>,
    /// The compressed records within it (what is fetched).
    pub data: Range<u64>,
    /// Messages in the chunk, from its message indexes when it has them
    /// (in an indexed read, the entries their records hold).
    pub rows: Option<u64>,
    /// Messages per channel in the chunk, from the entries its message
    /// index records hold; set only once every chunk's records are checked
    /// ([`count_entries`]).
    pub channel_rows: Option<BTreeMap<u16, u64>>,
    /// Per-chunk statistics: `log_time`, and `channel_id` and `topic` when
    /// the chunk's message indexes name its channels.
    pub stats: FileStatistics,
}

/// The parsed metadata of one MCAP file, under the options it was read with
/// (they join the cache key).
#[derive(Debug)]
pub(crate) struct McapMetadata {
    pub size: u64,
    pub opts: McapOptions,
    /// The schema of the table read.
    pub arrow: SchemaRef,
    /// The summary section, if the file has one.
    pub summary: Option<Summary>,
    /// The summary's channels and schemas.
    pub catalog: Catalog,
    /// Whether the summary lists every channel and schema (its statistics
    /// say how many there are).
    pub catalog_complete: bool,
    /// Messages are read chunk by chunk through the chunk index.
    pub indexed: bool,
    /// The chunks, in file order (empty unless `indexed`).
    pub chunks: Vec<ChunkUnit>,
    /// Messages each listed channel has in the chunks, as every chunk's
    /// message index records count them, when they all do: kept when the
    /// file is read linearly too, so a count they contradict is not
    /// reported (nor one that messages outside the chunks would explain:
    /// the file does not say which).
    pub index_counts: Option<BTreeMap<u16, u64>>,
    /// Messages under the topic filter, from the summary's statistics,
    /// when they say (no time filter).
    pub count: Option<u64>,
    /// The attachment indexes, when the summary lists every attachment.
    pub attachments: Option<Vec<AttachmentIndex>>,
    /// The metadata indexes, when the summary lists every metadata record.
    pub metadata: Option<Vec<MetadataIndex>>,
    /// How payloads decode under `decode=typed`.
    pub typed: Option<Typed>,
}

impl FileMetadata for McapMetadata {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.arrow)
    }

    fn statistics(&self) -> FileStatistics {
        let rows = match self.opts.table {
            Table::Messages => match (
                self.count,
                self.summary.as_ref().and_then(|s| s.stats.as_ref()),
            ) {
                (Some(n), _) => Precision::Exact(n),
                (None, Some(s)) => Precision::Inexact(s.message_count),
                (None, None) => Precision::Absent,
            },
            Table::Channels if self.catalog_complete => {
                Precision::Exact(self.catalog.channels.len() as u64)
            }
            Table::Schemas if self.catalog_complete => {
                Precision::Exact(self.catalog.schemas.len() as u64)
            }
            Table::Attachments => self
                .attachments
                .as_ref()
                .map_or(Precision::Absent, |a| Precision::Exact(a.len() as u64)),
            Table::Metadata => self
                .metadata
                .as_ref()
                .map_or(Precision::Absent, |m| Precision::Exact(m.len() as u64)),
            Table::Channels | Table::Schemas => Precision::Absent,
        };
        FileStatistics {
            rows,
            bytes: Precision::Exact(self.size),
            ..FileStatistics::default()
        }
    }

    fn heap_size(&self) -> usize {
        let attachment = |a: &AttachmentIndex| 128 + a.name.len() + a.media_type.len();
        let metadata = |m: &MetadataIndex| 96 + m.name.len();
        // The summary's own copies of the indexes, then the units and the
        // complete lists kept beside it.
        let summary = self.summary.as_ref().map_or(0, |s| {
            s.chunk_indexes.iter().map(index_heap).sum::<usize>()
                + s.attachment_indexes.iter().map(attachment).sum::<usize>()
                + s.metadata_indexes.iter().map(metadata).sum::<usize>()
                + s.stats
                    .as_ref()
                    .map_or(0, |st| st.channel_message_counts.len() * 48)
        });
        size_of::<Self>()
            + summary
            + self.catalog.heap_size() * 2
            + self.index_counts.as_ref().map_or(0, |c| c.len() * 48)
            + self
                .chunks
                .iter()
                .map(|c| {
                    size_of::<ChunkUnit>()
                        + 256
                        + stats_heap(&c.stats)
                        + index_heap(&c.index)
                        + c.channel_rows.as_ref().map_or(0, |r| r.len() * 48)
                })
                .sum::<usize>()
            + self
                .attachments
                .as_ref()
                .map_or(0, |a| a.iter().map(attachment).sum())
            + self
                .metadata
                .as_ref()
                .map_or(0, |m| m.iter().map(metadata).sum())
            + self.arrow.fields().len() * 64
            + self.typed.as_ref().map_or(0, Typed::heap_size)
    }

    fn unit_count(&self) -> Option<u64> {
        self.indexed.then_some(self.chunks.len() as u64)
    }

    fn unit_statistics(&self, index: usize) -> Option<&FileStatistics> {
        self.chunks.get(index).map(|c| &c.stats)
    }
}

/// A map<string, string> field as Spark writes one.
pub(crate) fn string_map(name: &str) -> Field {
    let entries = Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ])),
        false,
    );
    Field::new(name, DataType::Map(Arc::new(entries), false), true)
}

/// The envelope columns of the messages table before `payload`.
pub(crate) fn envelope_fields() -> Vec<Field> {
    vec![
        Field::new("topic", DataType::Utf8, true),
        Field::new("channel_id", DataType::Int32, true),
        Field::new("sequence", DataType::Int64, true),
        Field::new("log_time", DataType::Int64, true),
        Field::new("publish_time", DataType::Int64, true),
        Field::new("message_encoding", DataType::Utf8, true),
        Field::new("schema_name", DataType::Utf8, true),
    ]
}

/// The channel's schema columns (`includeSchema`).
fn schema_fields() -> [Field; 2] {
    [
        Field::new("schema_encoding", DataType::Utf8, true),
        Field::new("schema_data", DataType::Binary, true),
    ]
}

/// The schema of a typed messages read: the envelope (with the channel's
/// schema columns when `include_schema`), then `message`.
pub(crate) fn typed_schema(typed: &Typed, include_schema: bool) -> SchemaRef {
    let mut f = envelope_fields();
    if include_schema {
        f.extend(schema_fields());
    }
    f.push(Field::new("message", typed.arrow_type(), true));
    Arc::new(Schema::new(f))
}

/// The schema of `table` (for messages, the envelope schema, with the
/// channel's schema columns when `include_schema`).
pub(crate) fn table_schema(table: Table, include_schema: bool) -> SchemaRef {
    let fields = match table {
        Table::Messages => {
            let mut f = envelope_fields();
            f.push(Field::new("payload", DataType::Binary, true));
            if include_schema {
                f.extend(schema_fields());
            }
            f
        }
        Table::Channels => vec![
            Field::new("id", DataType::Int32, true),
            Field::new("topic", DataType::Utf8, true),
            Field::new("message_encoding", DataType::Utf8, true),
            Field::new("schema_id", DataType::Int32, true),
            Field::new("schema_name", DataType::Utf8, true),
            string_map("metadata"),
            Field::new("message_count", DataType::Int64, true),
        ],
        Table::Schemas => vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("encoding", DataType::Utf8, true),
            Field::new("data", DataType::Binary, true),
        ],
        Table::Attachments => vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("media_type", DataType::Utf8, true),
            Field::new("log_time", DataType::Int64, true),
            Field::new("create_time", DataType::Int64, true),
            Field::new("data", DataType::Binary, true),
        ],
        Table::Metadata => vec![
            Field::new("name", DataType::Utf8, true),
            string_map("metadata"),
        ],
    };
    Arc::new(Schema::new(fields))
}

/// Bytes of `file` fetched once and read from by position, held under a
/// memory reservation with the copy the reader makes of what it is handed.
pub(crate) struct Window {
    start: u64,
    bytes: Bytes,
    mem: Option<Reservation>,
}

impl Window {
    pub(crate) fn new(io: &IoContext) -> Self {
        Self {
            start: 0,
            bytes: Bytes::new(),
            mem: io.reservation(),
        }
    }

    /// Up to `n` bytes at `pos` (fewer at the end of the file), fetching
    /// at least [`WINDOW`] bytes when they are not held.
    async fn read(
        &mut self,
        io: &IoContext,
        file: &FileRef,
        pos: u64,
        n: usize,
    ) -> FormatResult<&[u8]> {
        let end = pos.saturating_add(n as u64).min(file.size);
        if pos >= end {
            return Ok(&[]);
        }
        let held = self.start..self.start + self.bytes.len() as u64;
        if pos < held.start || end > held.end {
            let to = pos.saturating_add((n as u64).max(WINDOW)).min(file.size);
            // The window and the reader's copy of what it is handed.
            self.bytes = Bytes::new();
            let want = usize::try_from((to - pos).saturating_add(end - pos)).unwrap_or(usize::MAX);
            io.resize_reservation(&mut self.mem, want).await?;
            self.bytes = fetch(io, file, pos, to).await?;
            self.start = pos;
        }
        let from =
            usize::try_from(pos - self.start).map_err(|_| corrupt_footer("an offset too large"))?;
        let to =
            usize::try_from(end - self.start).map_err(|_| corrupt_footer("an offset too large"))?;
        self.bytes
            .get(from..to)
            .ok_or_else(|| corrupt_footer("a short read of the summary"))
    }
}

/// The bytes `start..end` of `file`.
///
/// # Errors
/// What the scheduler reports (storage failures); a corrupt-footer error
/// for a short read.
pub(crate) async fn fetch(
    io: &IoContext,
    file: &FileRef,
    start: u64,
    end: u64,
) -> FormatResult<Bytes> {
    let end = end.min(file.size);
    if start >= end {
        return Ok(Bytes::new());
    }
    let mut chunks = io
        .get_ranges(file, std::slice::from_ref(&(start..end)))
        .await
        .map_err(FormatError::Other)?;
    let out = if chunks.len() == 1 {
        chunks.pop().unwrap_or_default()
    } else {
        let mut out = Vec::with_capacity(usize::try_from(end - start).unwrap_or(0));
        for bytes in chunks {
            out.extend_from_slice(&bytes);
        }
        Bytes::from(out)
    };
    if (out.len() as u64) != end - start {
        return Err(corrupt_footer("a short read"));
    }
    Ok(out)
}

/// The summary section of `file`, if it has one. The records it keeps (up
/// to the summary bytes read) are reserved in `kept` as they are read,
/// twice: once as parsed, once for the catalog copied from them; so are
/// the string maps its Channel records parse into, before any is parsed.
async fn read_summary(
    io: &IoContext,
    file: &FileRef,
    limit: usize,
    kept: &mut Option<Reservation>,
) -> FormatResult<Option<Summary>> {
    let mut reader = SummaryReader::new_with_options(
        SummaryReaderOptions::default()
            .with_file_size(file.size)
            .with_record_length_limit(limit),
    );
    let mut window = Window::new(io);
    // Start with the end of the file, where the footer and usually the
    // whole summary are.
    window
        .read(io, file, file.size.saturating_sub(WINDOW), usize::MAX)
        .await?;
    let maps = check_summary(io, file, &mut window, limit).await?;
    let maps = maps.saturating_mul(2);
    let mut pos = 0_u64;
    let mut fed = 0_usize;
    while let Some(event) = reader.next_event() {
        let event = match event {
            Ok(e) => e,
            // A summary may repeat channels without their schemas, which
            // the data section defines (the spec allows it). The `mcap`
            // crate cannot list such a summary, so the file is read as if
            // it had none: linearly, learning both from the data section.
            // What the summary held is released, as nothing of it is kept.
            Err(mcap::McapError::UnknownSchema(..)) => {
                *kept = None;
                return Ok(None);
            }
            Err(e) => return Err(corrupt_footer(format!("an unreadable summary: {e}"))),
        };
        match event {
            SummaryReadEvent::ReadRequest(n) => {
                let k =
                    usize::try_from(file.size.saturating_sub(pos)).map_or(n, |left| n.min(left));
                fed = fed.saturating_add(k);
                io.resize_reservation(kept, fed.saturating_mul(2).saturating_add(maps))
                    .await?;
                let data = window.read(io, file, pos, n).await?;
                let k = data.len();
                reader.insert(k).copy_from_slice(data);
                reader.notify_read(k);
                pos += k as u64;
            }
            SummaryReadEvent::SeekRequest(to) => {
                let target = match to {
                    SeekFrom::Start(p) => Some(p),
                    SeekFrom::End(d) => file.size.checked_add_signed(d),
                    SeekFrom::Current(d) => pos.checked_add_signed(d),
                };
                let target = target
                    .filter(|t| *t <= file.size)
                    .ok_or_else(|| corrupt_footer("a summary offset past the end of the file"))?;
                pos = target;
                reader.notify_seeked(target);
            }
        }
    }
    Ok(reader.finish())
}

/// Walks the summary section record by record and checks each one's
/// length fields ([`check::record`]) before the `mcap` crate parses them,
/// and the summary's CRC when the footer records one (a zero CRC means
/// none). A footer record must be 20 bytes long, whether or not the file
/// has a summary. A file whose footer cannot be read is left to the
/// summary reader, which reports it. Returns the memory the summary's
/// string maps (its Channel records' metadata) take once parsed.
async fn check_summary(
    io: &IoContext,
    file: &FileRef,
    window: &mut Window,
    limit: usize,
) -> FormatResult<usize> {
    // Footer record (opcode, length, 20 bytes) and the end magic.
    const TAIL: u64 = 1 + 8 + 20 + 8;
    let Some(footer_at) = file.size.checked_sub(TAIL) else {
        return Ok(0);
    };
    // The footer up to its CRC: opcode, length, summary start, summary
    // offset start; then the CRC.
    const SIGNED: usize = 1 + 8 + 8 + 8;
    let footer = window.read(io, file, footer_at, SIGNED + 4).await?;
    if footer.len() < SIGNED + 4 || footer[0] != 0x02 {
        return Ok(0);
    }
    let field = |r: Range<usize>| -> [u8; 8] {
        let mut b = [0; 8];
        b[..r.len()].copy_from_slice(&footer[r]);
        b
    };
    if u64::from_le_bytes(field(1..9)) != 20 {
        return Err(corrupt_footer("a footer record that is not 20 bytes long"));
    }
    let mut pos = u64::from_le_bytes(field(9..17));
    let crc = u64::from_le_bytes(field(SIGNED..SIGNED + 4));
    let signed = footer[..SIGNED].to_vec();
    if pos == 0 {
        return Ok(0);
    }
    if pos < MIN_FILE - TAIL || pos > footer_at {
        return Err(corrupt_footer("a summary start outside the file"));
    }
    let mut sum = 0_u32;
    let mut maps = 0_usize;
    while pos < footer_at {
        let head = window.read(io, file, pos, 9).await?;
        if head.len() < 9 {
            return Err(corrupt_footer("a summary record past the footer"));
        }
        let opcode = head[0];
        let mut len = [0; 8];
        len.copy_from_slice(&head[1..9]);
        let len = u64::from_le_bytes(len);
        let body = pos + 9;
        let end = body
            .checked_add(len)
            .filter(|e| *e <= footer_at)
            .ok_or_else(|| corrupt_footer("a summary record past the footer"))?;
        let n = usize::try_from(len)
            .ok()
            .filter(|n| *n <= limit)
            .ok_or_else(|| FormatError::ChunkTooLarge {
                codec: "MCAP".to_owned(),
                limit,
            })?;
        sum = crc32_extend(sum, &head[..9]);
        let data = window.read(io, file, body, n).await?;
        sum = crc32_extend(sum, data);
        let map = check::record(opcode, data)
            .map_err(|e| corrupt_footer(format!("a damaged summary record: {e}")))?;
        maps = maps.saturating_add(map);
        pos = end;
    }
    if crc != 0 && u64::from(crc32_extend(sum, &signed)) != crc {
        return Err(corrupt_footer("a summary whose CRC does not match"));
    }
    Ok(maps)
}

/// Whether `range` lies within a file of `size` bytes.
fn within(start: u64, len: u64, size: u64) -> Option<Range<u64>> {
    let end = start.checked_add(len)?;
    (end <= size).then_some(start..end)
}

/// A chunk index checked against the file, as a unit.
fn chunk_unit(index: &ChunkIndex, size: u64, catalog: &Catalog) -> FormatResult<ChunkUnit> {
    let bytes = within(index.chunk_start_offset, index.chunk_length, size)
        .ok_or_else(|| corrupt_footer("a chunk index past the end of the file"))?;
    let data_start = index
        .compressed_data_offset()
        .map_err(|_| corrupt_footer("a chunk index with a bad offset"))?;
    let data = within(data_start, index.compressed_size, size)
        .filter(|d| d.end <= bytes.end)
        .ok_or_else(|| corrupt_footer("a chunk index whose data overruns its chunk"))?;
    if index.compression.is_empty() && index.compressed_size != index.uncompressed_size {
        return Err(corrupt_footer("an uncompressed chunk whose sizes disagree"));
    }
    // The message index records follow the chunk: their length counts its
    // rows, so it must lie within the file.
    within(bytes.end, index.message_index_length, size).ok_or_else(|| {
        corrupt_footer("a chunk index whose message indexes pass the end of the file")
    })?;
    let k = index.message_index_offsets.len() as u64;
    let rows = (k > 0)
        .then(|| {
            index
                .message_index_length
                .checked_sub(MESSAGE_INDEX_HEAD * k)
        })
        .flatten()
        .filter(|entries| entries % 16 == 0)
        .map(|entries| entries / 16);
    let mut stats = FileStatistics {
        rows: rows.map_or(Precision::Absent, Precision::Exact),
        bytes: Precision::Exact(bytes.end - bytes.start),
        columns: Vec::new(),
    };
    if let (Ok(lo), Ok(hi)) = (
        i64::try_from(index.message_start_time),
        i64::try_from(index.message_end_time),
    ) && lo <= hi
    {
        let mut c = ColumnStatistics::new(ColumnPath::new("log_time"));
        c.null_count = Precision::Exact(0);
        c.min = Precision::Exact(ScalarValue::Int64(lo));
        c.max = Precision::Exact(ScalarValue::Int64(hi));
        stats.columns.push(c);
    }
    let ids: Vec<u16> = index.message_index_offsets.keys().copied().collect();
    if let (Some(lo), Some(hi)) = (ids.first(), ids.last()) {
        let mut c = ColumnStatistics::new(ColumnPath::new("channel_id"));
        c.null_count = Precision::Exact(0);
        c.min = Precision::Exact(ScalarValue::Int32(i32::from(*lo)));
        c.max = Precision::Exact(ScalarValue::Int32(i32::from(*hi)));
        stats.columns.push(c);
        if let Some((lo, hi)) = topic_bounds(index, catalog) {
            let mut c = ColumnStatistics::new(ColumnPath::new("topic"));
            c.null_count = Precision::Exact(0);
            c.min = Precision::Exact(ScalarValue::Utf8(lo.to_owned()));
            c.max = Precision::Exact(ScalarValue::Utf8(hi.to_owned()));
            stats.columns.push(c);
        }
    }
    Ok(ChunkUnit {
        index: index.clone(),
        bytes,
        data,
        rows,
        channel_rows: None,
        stats,
    })
}

/// The least and greatest topic of the channels the message indexes of
/// `index` name, when the catalog lists them all.
fn topic_bounds<'a>(index: &ChunkIndex, catalog: &'a Catalog) -> Option<(&'a str, &'a str)> {
    let mut bounds: Option<(&str, &str)> = None;
    for id in index.message_index_offsets.keys() {
        let t = &*catalog.channels.get(id)?.topic;
        bounds = Some(bounds.map_or((t, t), |(lo, hi)| (lo.min(t), hi.max(t))));
    }
    bounds
}

/// Heap bytes of the unit built from `index`, roughly (as
/// [`McapMetadata`]'s `heap_size` counts it): its statistics own copies of
/// its least and greatest topic.
fn unit_heap(index: &ChunkIndex, catalog: &Catalog) -> usize {
    let topics = topic_bounds(index, catalog).map_or(0, |(lo, hi)| lo.len() + hi.len());
    size_of::<ChunkUnit>()
        + 256
        + topics
        + index_heap(index)
        + index.message_index_offsets.len() * 48
}

/// The bytes of the strings a unit's statistics own (its topic bounds).
fn stats_heap(stats: &FileStatistics) -> usize {
    let len = |p: &Precision<ScalarValue>| match p {
        Precision::Exact(ScalarValue::Utf8(s)) | Precision::Inexact(ScalarValue::Utf8(s)) => {
            s.len()
        }
        _ => 0,
    };
    stats
        .columns
        .iter()
        .map(|c| len(&c.min) + len(&c.max))
        .sum()
}

/// Message index record heads fetched and checked together, at most (a
/// chunk's own records are never split between batches). Tests use a few,
/// so that small files take several batches.
#[cfg(not(test))]
const HEADS_PER_BATCH: usize = 4096;
#[cfg(test)]
const HEADS_PER_BATCH: usize = 8;

/// Sets each chunk's row counts, in total and by channel, from its message
/// index records. Each record's length is known from the chunk index (the
/// records fill the chunk's index region one after another), and a record
/// of `15 + 16k` bytes (head included) holding only its entries holds `k`:
/// when every record's length gives a whole count and the counts add up to
/// the statistics' `message_count` (`expected`), they are taken from the
/// lengths, with no read. Otherwise a record may be longer than its
/// entries (a later version of the format may add fields), so the head of
/// every record is read (opcode, length, channel and the length of its
/// entry array) and the counts come from the entries the records hold. A
/// count taken from a length is checked again when its chunk is read: a
/// chunk whose messages differ from it is refused. `false`, with nothing
/// set, when a chunk's index region runs into the next chunk, the records
/// do not fill each chunk's index region one after another, a head
/// disagrees with its chunk index, or the heads do not fit in memory: the
/// file is then read linearly. The heads are fetched and checked in
/// batches of about [`HEADS_PER_BATCH`], each reserved and released in
/// turn; the counts are set only once every batch is checked, and are
/// reserved while they wait (a file whose counts do not fit is read
/// linearly too).
///
/// # Errors
/// Store errors.
async fn count_entries(
    io: &IoContext,
    file: &FileRef,
    chunks: &mut [ChunkUnit],
    expected: u64,
) -> FormatResult<bool> {
    // Message index records lie between chunks, never inside the next.
    if !regions_apart(chunks) {
        return Ok(false);
    }
    let mut counted = Vec::with_capacity(chunks.len());
    // The counts kept until every batch is checked.
    let mut staged = io.reservation();
    if let Some(r) = staged.as_mut()
        && r.try_grow(
            chunks
                .len()
                .saturating_mul(size_of::<(u64, BTreeMap<u16, u64>)>()),
        )
        .is_err()
    {
        return Ok(false);
    }
    // From the records' lengths alone, when they settle the counts.
    let mut total = Some(0_u64);
    for c in chunks.iter() {
        if total.is_none() {
            break;
        }
        let Some(rows) = count_lengths(c) else {
            total = None;
            break;
        };
        if let Some(r) = staged.as_mut()
            && r.try_grow(rows.1.len().saturating_mul(48)).is_err()
        {
            return Ok(false);
        }
        total = total.and_then(|t| t.checked_add(rows.0));
        counted.push(rows);
    }
    if total == Some(expected) {
        drop(staged);
        for (c, (total, rows)) in chunks.iter_mut().zip(counted) {
            c.rows = Some(total);
            c.stats.rows = Precision::Exact(total);
            c.channel_rows = Some(rows);
        }
        return Ok(true);
    }
    counted.clear();
    if let Some(r) = staged.as_mut() {
        r.shrink(r.size());
        if r.try_grow(
            chunks
                .len()
                .saturating_mul(size_of::<(u64, BTreeMap<u16, u64>)>()),
        )
        .is_err()
        {
            return Ok(false);
        }
    }
    let mut mem = io.reservation();
    let mut first = 0;
    while first < chunks.len() {
        // The batch's records, chunk by chunk in file order, as (offset,
        // channel), with the end of each chunk's index region.
        let mut ranges = Vec::new();
        let mut layout = Vec::new();
        let mut last = first;
        while let Some(c) = chunks.get(last) {
            let k = c.index.message_index_offsets.len();
            if last > first && ranges.len().saturating_add(k) > HEADS_PER_BATCH {
                break;
            }
            let Some(at) = heads_of(c, &mut ranges) else {
                return Ok(false);
            };
            layout.push(at);
            last += 1;
        }
        let span = usize::try_from(io.request_bytes(file, &ranges)).unwrap_or(usize::MAX);
        if let Some(r) = mem.as_mut() {
            r.shrink(r.size());
            if r.try_grow(span).is_err() {
                return Ok(false);
            }
        }
        let heads = io
            .get_ranges(file, &ranges)
            .await
            .map_err(FormatError::Other)?;
        let mut heads = heads.iter();
        for (at, end) in &layout {
            let Some(rows) = count_heads(at, *end, &mut heads) else {
                return Ok(false);
            };
            if let Some(r) = staged.as_mut()
                && r.try_grow(rows.1.len().saturating_mul(48)).is_err()
            {
                return Ok(false);
            }
            counted.push(rows);
        }
        first = last;
    }
    drop(mem);
    // The counts move into the units, which are reserved for them.
    drop(staged);
    for (c, (total, rows)) in chunks.iter_mut().zip(counted) {
        c.rows = Some(total);
        c.stats.rows = Precision::Exact(total);
        c.channel_rows = Some(rows);
    }
    Ok(true)
}

/// The message index records of chunk `c`, in file order, as (offset,
/// channel), with the end of its index region; their head ranges are
/// pushed to `ranges`. `None` when they do not start where the chunk ends
/// or a head passes the region.
fn heads_of(c: &ChunkUnit, ranges: &mut Vec<Range<u64>>) -> Option<(Vec<(u64, u16)>, u64)> {
    let mut at: Vec<(u64, u16)> = c
        .index
        .message_index_offsets
        .iter()
        .map(|(id, o)| (*o, *id))
        .collect();
    at.sort_unstable();
    let end = c.bytes.end.checked_add(c.index.message_index_length)?;
    if at.first().map(|(o, _)| *o) != Some(c.bytes.end) {
        return None;
    }
    for (o, _) in &at {
        let e = o.checked_add(MESSAGE_INDEX_HEAD).filter(|e| *e <= end)?;
        ranges.push(*o..e);
    }
    Some((at, end))
}

/// The rows of chunk `c`, in total and by channel, from the lengths of its
/// message index records alone, taking each record to hold only its
/// entries: a record of `15 + 16k` bytes holds `k`. `None` when the
/// records do not start where the chunk ends or a length is not of that
/// form.
fn count_lengths(c: &ChunkUnit) -> Option<(u64, BTreeMap<u16, u64>)> {
    let mut at: Vec<(u64, u16)> = c
        .index
        .message_index_offsets
        .iter()
        .map(|(id, o)| (*o, *id))
        .collect();
    at.sort_unstable();
    let end = c.bytes.end.checked_add(c.index.message_index_length)?;
    if at.first().map(|(o, _)| *o) != Some(c.bytes.end) {
        return None;
    }
    let mut rows = BTreeMap::new();
    let mut total = 0_u64;
    for (i, (start, id)) in at.iter().enumerate() {
        let next = at.get(i + 1).map_or(end, |(o, _)| *o);
        let entries = next
            .checked_sub(*start)?
            .checked_sub(MESSAGE_INDEX_HEAD)
            .filter(|n| n % 16 == 0)?;
        rows.insert(*id, entries / 16);
        total = total.checked_add(entries / 16)?;
    }
    Some((total, rows))
}

/// Whether each chunk's index region ends before the next chunk in the
/// file starts: a region that runs into a chunk is not one whose lengths
/// can be trusted.
fn regions_apart(chunks: &[ChunkUnit]) -> bool {
    let mut spans: Vec<(u64, Option<u64>)> = chunks
        .iter()
        .map(|c| {
            let end = c.bytes.end.checked_add(c.index.message_index_length);
            (c.bytes.start, end)
        })
        .collect();
    spans.sort_unstable();
    spans.iter().all(|(_, end)| end.is_some())
        && spans
            .windows(2)
            .all(|w| matches!((w[0].1, w[1].0), (Some(end), start) if end <= start))
}

/// The rows of one chunk, in total and by channel, from the heads of its
/// message index records `at` (ending at `end`), taken from `heads`.
/// `None` when a head disagrees with its chunk index or the records do not
/// follow one another.
fn count_heads<'a>(
    at: &[(u64, u16)],
    end: u64,
    heads: &mut impl Iterator<Item = &'a Bytes>,
) -> Option<(u64, BTreeMap<u16, u64>)> {
    let mut rows = BTreeMap::new();
    let mut total = 0_u64;
    for (i, (start, id)) in at.iter().enumerate() {
        let h = heads.next()?;
        let field = |r: Range<usize>| h.get(r);
        let (op, len, channel, array) = (field(0..1)?, field(1..9)?, field(9..11)?, field(11..15)?);
        let len = u64::from_le_bytes(len.try_into().ok()?);
        let channel = u16::from_le_bytes(channel.try_into().ok()?);
        let array = u64::from(u32::from_le_bytes(array.try_into().ok()?));
        let next = at.get(i + 1).map_or(end, |(o, _)| *o);
        let record_end = start.checked_add(9).and_then(|e| e.checked_add(len));
        if op != [0x07]
            || channel != *id
            || array % 16 != 0
            || len < 6 + array
            || record_end != Some(next)
        {
            return None;
        }
        rows.insert(*id, array / 16);
        total = total.saturating_add(array / 16);
    }
    Some((total, rows))
}

/// The messages of each channel of `catalog` in `chunks`, summed in one
/// pass over the counts of their message index records; `None` when a
/// chunk has none (or a sum overflows). A channel a chunk's records do not
/// name has no messages there.
fn channel_counts(chunks: &[ChunkUnit], catalog: &Catalog) -> Option<BTreeMap<u16, u64>> {
    let mut counts: BTreeMap<u16, u64> = catalog.channels.keys().map(|id| (*id, 0)).collect();
    for c in chunks {
        for (id, n) in c.channel_rows.as_ref()? {
            if let Some(sum) = counts.get_mut(id) {
                *sum = sum.checked_add(*n)?;
            }
        }
    }
    Some(counts)
}

/// Whether the messages each channel has in the chunks, as their message
/// indexes count them (`indexed`), are those the statistics count, when
/// the statistics count by channel: chunks are skipped by channel only
/// when the two agree. Statistics that count no channel leave nothing to
/// compare.
fn counts_agree(indexed: Option<&BTreeMap<u16, u64>>, st: &mcap::records::Statistics) -> bool {
    if st.channel_message_counts.is_empty() {
        return true;
    }
    let Some(indexed) = indexed else {
        return false;
    };
    per_channel_total(st) == Some(st.message_count)
        && indexed
            .keys()
            .chain(st.channel_message_counts.keys())
            .all(|id| {
                indexed.get(id).copied().unwrap_or(0)
                    == st.channel_message_counts.get(id).copied().unwrap_or(0)
            })
}

/// Whether the chunks that hold messages span the statistics' message time
/// range, from its start to its end: a message outside the chunks at
/// another time would widen the range, and chunks are skipped by time only
/// when nothing does.
fn times_covered(chunks: &[ChunkUnit], st: &mcap::records::Statistics) -> bool {
    let full = chunks.iter().filter(|c| c.rows.is_some_and(|r| r > 0));
    let lo = full.clone().map(|c| c.index.message_start_time).min();
    let hi = full.map(|c| c.index.message_end_time).max();
    match (lo, hi) {
        (Some(lo), Some(hi)) => lo == st.message_start_time && hi == st.message_end_time,
        _ => st.message_count == 0,
    }
}

/// Heap bytes of a chunk index, roughly.
fn index_heap(i: &ChunkIndex) -> usize {
    128 + i.compression.len() + i.message_index_offsets.len() * 48
}

/// The metadata of `file` under `opts`; `arrow` is the table's schema.
///
/// # Errors
/// `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` for a file that is not MCAP,
/// is truncated, or whose summary does not fit the file.
pub(crate) async fn read_meta(
    io: &IoContext,
    file: &FileRef,
    opts: &McapOptions,
) -> FormatResult<McapMetadata> {
    if file.size < MIN_FILE {
        return Err(corrupt_footer("a file too short to be MCAP"));
    }
    if fetch(io, file, 0, 8).await?[..] != mcap::MAGIC[..] {
        return Err(corrupt_footer("not an MCAP file (bad magic)"));
    }
    // Held until the metadata is built (and then counted by its estimate).
    let mut kept = io.reservation();
    let summary = read_summary(io, file, opts.max_chunk, &mut kept).await?;
    let stats = summary.as_ref().and_then(|s| s.stats.as_ref());
    let catalog = summary.as_ref().map(Catalog::of).unwrap_or_default();
    let catalog_complete = stats.is_some_and(|s| {
        catalog.channels.len() == s.channel_count as usize
            && catalog.schemas.len() == usize::from(s.schema_count)
    });
    // Chunks through the chunk index when the summary has one for every
    // chunk. A summary with no chunk index is read linearly, even when its
    // statistics say there are no messages: a damaged count must not hide
    // messages.
    let mut indexed = false;
    let mut chunks = Vec::new();
    let mut index_counts = None;
    // The units, reserved as they are built (with `try_grow`): an index
    // that does not fit is dropped and the file read linearly.
    let mut units_mem = io.reservation();
    if let Some(s) = &summary {
        // The indexed reader learns channels and schemas from the summary
        // alone, so it is used only when the statistics show the summary
        // lists them all; a summary that leaves some to the data section is
        // read linearly, where every channel is seen before its messages.
        let all_indexed = catalog_complete
            && !s.chunk_indexes.is_empty()
            && stats.is_none_or(|st| st.chunk_count as usize == s.chunk_indexes.len());
        if all_indexed && let Some(st) = stats {
            let mut fits = true;
            for index in &s.chunk_indexes {
                if let Some(r) = units_mem.as_mut()
                    && r.try_grow(unit_heap(index, &catalog)).is_err()
                {
                    fits = false;
                    break;
                }
                chunks.push(chunk_unit(index, file.size, &catalog)?);
            }
            if fits {
                chunks.sort_by_key(|c| c.bytes.start);
                if chunks.windows(2).any(|w| w[0].bytes.end > w[1].bytes.start) {
                    return Err(corrupt_footer("chunk indexes that overlap"));
                }
                // Messages may also sit outside chunks: the chunks are read
                // through their indexes only when their message index
                // records, read for their entry counts, count every message
                // the statistics count.
                if count_entries(io, file, &mut chunks, st.message_count).await? {
                    let rows = chunks
                        .iter()
                        .try_fold(0_u64, |n, c| c.rows.and_then(|r| n.checked_add(r)));
                    index_counts = channel_counts(&chunks, &catalog);
                    indexed = rows == Some(st.message_count)
                        && counts_agree(index_counts.as_ref(), st)
                        && times_covered(&chunks, st);
                }
            }
            if !indexed {
                chunks = Vec::new();
                units_mem = None;
            }
        }
    }
    let attachments = summary.as_ref().and_then(|s| {
        stats
            .filter(|st| st.attachment_count as usize == s.attachment_indexes.len())
            .map(|_| s.attachment_indexes.clone())
    });
    if let Some(a) = &attachments
        && a.iter()
            .any(|i| i.length < RECORD_HEAD || within(i.offset, i.length, file.size).is_none())
    {
        return Err(corrupt_footer(
            "an attachment index past the end of the file",
        ));
    }
    if let Some(a) = &attachments
        && overlap(a.iter().map(|i| (i.offset, i.length)))
    {
        return Err(corrupt_footer(
            "attachment indexes that repeat or overlap a record",
        ));
    }
    let metadata = summary.as_ref().and_then(|s| {
        stats
            .filter(|st| st.metadata_count as usize == s.metadata_indexes.len())
            .map(|_| s.metadata_indexes.clone())
    });
    if let Some(m) = &metadata
        && m.iter()
            .any(|i| i.length < RECORD_HEAD || within(i.offset, i.length, file.size).is_none())
    {
        return Err(corrupt_footer("a metadata index past the end of the file"));
    }
    if let Some(m) = &metadata
        && overlap(m.iter().map(|i| (i.offset, i.length)))
    {
        return Err(corrupt_footer(
            "metadata indexes that repeat or overlap a record",
        ));
    }
    let count = count_of(opts, stats, &catalog, catalog_complete, &chunks);
    let typed = match opts.decode {
        Decode::Envelope => None,
        Decode::Typed => {
            let scanned;
            // Holds the scanned catalog's memory until the type is built from it.
            let _scanned_mem;
            let from = if catalog_complete {
                &catalog
            } else {
                (scanned, _scanned_mem) = scan_catalog(io, file, opts).await?;
                &scanned
            };
            // A schema past the limit is refused with the message that names it, then the parse
            // (many times the size of the schema) is reserved.
            Typed::refuse_oversized(from, opts)?;
            let mut parse_mem = io.reservation();
            io.resize_reservation(&mut parse_mem, Typed::build_bytes(from, opts))
                .await?;
            let typed = Typed::of(from, opts)?;
            drop(parse_mem);
            Some(typed)
        }
    };
    drop(units_mem);
    let arrow = match &typed {
        None => table_schema(opts.table, opts.include_schema),
        Some(t) => typed_schema(t, opts.include_schema),
    };
    Ok(McapMetadata {
        size: file.size,
        opts: opts.clone(),
        arrow,
        summary,
        catalog,
        catalog_complete,
        indexed,
        chunks,
        index_counts,
        count,
        attachments,
        metadata,
        typed,
    })
}

/// The channels and schemas of a file whose summary does not list them all:
/// a read of the whole file (one chunk at a time, as a linear scan).
/// Returns it with the reservation of the memory it holds.
async fn scan_catalog(
    io: &IoContext,
    file: &FileRef,
    opts: &McapOptions,
) -> FormatResult<(Catalog, Option<Reservation>)> {
    // The schemas table: a linear read of it keeps the schemas' data,
    // which the typed decoders are built from.
    let scan_opts = McapOptions {
        decode: Decode::Envelope,
        table: Table::Schemas,
        topics: None,
        start: None,
        end: None,
        message_schema: None,
        ..opts.clone()
    };
    // A linear read needs none of the summary: the metadata of one is
    // built here, so the summary already read (and reserved) by the caller
    // is not read and reserved a second time.
    let meta = Arc::new(McapMetadata {
        size: file.size,
        opts: scan_opts,
        arrow: table_schema(Table::Schemas, false),
        summary: None,
        catalog: Catalog::default(),
        catalog_complete: false,
        indexed: false,
        chunks: Vec::new(),
        index_counts: None,
        count: None,
        attachments: None,
        metadata: None,
        typed: None,
    });
    let req = ScanRequest::all(Arc::clone(&meta.arrow));
    let units = super::plan_units(&meta, &ByteRange::whole(file.size), &req);
    let mut d = McapDecoder::new(&meta, &units, &req)?;
    d.catalog_only();
    // What the decoder holds and builds, and what is fetched for it.
    let mut mem = io.reservation();
    loop {
        match d.step()? {
            Step::NeedData(ranges) if ranges.is_empty() => {
                let want = d.buffered_bytes().saturating_add(d.working_bytes());
                io.resize_reservation(&mut mem, want).await?;
                d.push(Vec::new())?;
            }
            Step::NeedData(ranges) => {
                let incoming = ranges
                    .iter()
                    .map(|r| usize::try_from(r.end - r.start).unwrap_or(usize::MAX))
                    .fold(0_usize, usize::saturating_add);
                let want = d
                    .buffered_bytes()
                    .saturating_add(d.working_bytes())
                    .saturating_add(incoming);
                io.resize_reservation(&mut mem, want).await?;
                let mut got = Vec::with_capacity(ranges.len());
                for r in ranges {
                    let bytes = fetch(io, file, r.start, r.end).await?;
                    got.push((r, bytes));
                }
                d.push(got)?;
            }
            Step::Batch(_) => {}
            Step::Done => break,
        }
    }
    let catalog = d
        .scanned()
        .ok_or_else(|| corrupt_footer("an MCAP file whose channels could not be listed"))?;
    io.resize_reservation(&mut mem, catalog.heap_size()).await?;
    Ok((catalog, mem))
}

/// Whether any two of the records at `(offset, length)` share a byte: two
/// index entries for one record, or for records that cannot both be there.
/// The ranges are within the file (checked before), so they do not overflow.
fn overlap(ranges: impl Iterator<Item = (u64, u64)>) -> bool {
    let mut r: Vec<(u64, u64)> = ranges.collect();
    r.sort_unstable();
    r.windows(2)
        .any(|w| w[0].0 == w[1].0 || w[0].0.saturating_add(w[0].1) > w[1].0)
}

/// The messages a read returns, from the statistics, when they say.
fn count_of(
    opts: &McapOptions,
    stats: Option<&mcap::records::Statistics>,
    catalog: &Catalog,
    complete: bool,
    chunks: &[ChunkUnit],
) -> Option<u64> {
    let stats = stats?;
    if opts.table != Table::Messages || opts.start.is_some() || opts.end.is_some() {
        return None;
    }
    // The statistics answer only when they agree with themselves (the
    // per-channel counts add up to the total) and with the chunks' message
    // indexes, which then count every message (see [`read_meta`]): a count
    // nothing else confirms is read, never returned.
    if per_channel_total(stats) != Some(stats.message_count) {
        return None;
    }
    // A chunk past `maxChunkBytes` fails a read of its messages, so it fails
    // the count too: the count is read, and the read reports it.
    if chunks
        .iter()
        .any(|c| check_chunk(c, opts.max_chunk).is_err())
    {
        return None;
    }
    let indexed: Option<u64> = chunks
        .iter()
        .try_fold(0_u64, |n, c| c.rows.and_then(|r| n.checked_add(r)));
    if chunks.is_empty() || indexed != Some(stats.message_count) {
        return None;
    }
    let Some(topics) = &opts.topics else {
        return Some(stats.message_count);
    };
    if !complete {
        return None;
    }
    // A per-channel count answers only when every chunk's message indexes
    // give the same count for each selected channel. They are summed in one
    // pass over the entries the indexes hold: a channel a chunk's map does
    // not name has none there, but a chunk with no map gives no count.
    let indexed = channel_counts(chunks, catalog)?;
    let selected = catalog
        .channels
        .iter()
        .filter(|(_, c)| topics.iter().any(|t| **t == *c.topic));
    let mut total = 0_u64;
    for (id, _) in selected {
        let n = indexed.get(id).copied().unwrap_or(0);
        let claimed = stats.channel_message_counts.get(id).copied().unwrap_or(0);
        if n != claimed {
            return None;
        }
        total = total.checked_add(claimed)?;
    }
    Some(total)
}

/// The sum of the statistics' per-channel message counts, `None` on
/// overflow.
pub(crate) fn per_channel_total(stats: &mcap::records::Statistics) -> Option<u64> {
    stats
        .channel_message_counts
        .values()
        .try_fold(0_u64, |n, c| n.checked_add(*c))
}
