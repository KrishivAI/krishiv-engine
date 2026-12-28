// SPDX-License-Identifier: Apache-2.0
//! The MCAP writer, envelope mode: one message per row, its payload bytes
//! written unchanged, from the columns the reader returns (with
//! `includeSchema=true` when the channels have schemas). Rows are written in
//! the order they arrive; MCAP does not require messages in time order.

use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType, TimestampNanosecondType};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema, TimeUnit};
use bytes::Bytes;
use mcap::records::MessageHeader;
use mcap::write::NoSeek;
use mcap::{Compression, McapError, WriteOptions, Writer};

use crate::error::{FormatError, FormatResult, internal, unsupported};
use crate::format::{Encoder, WrittenFile};
use crate::options::FormatOptions;
use crate::stats::{FileStatistics, Precision};

/// The uncompressed bytes a chunk holds before it is closed.
const CHUNK_BYTES: u64 = 768 << 10;

/// The bytes of a message record around its payload.
const MESSAGE_RECORD: u64 = 31;

/// The writer's index entry of a message of the open chunk: 16 bytes, in a
/// vector that may have twice the room it uses.
const MESSAGE_INDEX: u64 = 32;

/// One channel's entry in the index of a closed chunk, and the first node of
/// that index's map.
const CHUNK_CHANNEL: u64 = 32;
const CHUNK_MAP: u64 = 192;

/// What the writer and the encoder keep for a channel besides its texts and
/// schema: map nodes, ids and counts.
const CHANNEL_FIXED: u64 = 256;

/// The columns a write accepts. `channel_id` is accepted and ignored: ids are
/// assigned anew, from the channel's topic, encoding and schema.
const COLUMNS: &[&str] = &[
    "topic",
    "channel_id",
    "sequence",
    "log_time",
    "publish_time",
    "message_encoding",
    "schema_name",
    "schema_encoding",
    "schema_data",
    "payload",
];

pub(super) fn refuse(what: impl std::fmt::Display) -> FormatError {
    FormatError::Other(unsupported(format!("writing MCAP {what}")))
}

fn failed(e: &McapError) -> FormatError {
    FormatError::WriteFailed(format!("MCAP: {e}"))
}

/// Whether a column of this type holds strings; the engine's are views.
pub(super) fn is_text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8)
}

fn is_binary(t: &DataType) -> bool {
    matches!(
        t,
        DataType::BinaryView | DataType::Binary | DataType::LargeBinary
    )
}

/// Whether a column of this type can be a message time.
pub(super) fn is_time(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int64 | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
    )
}

/// Checks that rows of `schema` can be written.
pub(super) fn check(schema: &Schema, o: &FormatOptions) -> FormatResult<()> {
    if o.str("table").is_some_and(|t| t != "messages") {
        return Err(refuse("a side table (only `table` = messages is written)"));
    }
    for f in schema.fields() {
        let name = f.name().as_str();
        if !COLUMNS.contains(&name) {
            return Err(refuse(format!(
                "with the column `{name}` (the columns are {})",
                COLUMNS.join(", ")
            )));
        }
        let t = f.data_type();
        let fits = match name {
            "topic" | "message_encoding" | "schema_name" | "schema_encoding" => is_text(t),
            "payload" | "schema_data" => is_binary(t),
            "log_time" | "publish_time" => is_time(t),
            "sequence" => matches!(t, DataType::Int32 | DataType::Int64),
            _ => true,
        };
        if !fits {
            return Err(crate::error::unsupported_column("MCAP", f));
        }
    }
    for required in ["topic", "log_time", "message_encoding", "payload"] {
        if schema.column_with_name(required).is_none() {
            return Err(refuse(format!("without the column `{required}`")));
        }
    }
    Ok(())
}

/// The bytes written and not yet taken.
#[derive(Debug, Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);

impl Sink {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<u8>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A channel already written for a topic.
#[derive(Debug)]
struct Channel {
    encoding: String,
    /// Name, encoding and data; `None` for a channel without a schema.
    schema: Option<(String, String, Vec<u8>)>,
    id: u16,
}

/// The text of a row's optional string column.
pub(super) fn text(column: Option<&ArrayRef>, row: usize) -> Option<&str> {
    let c = column.filter(|c| c.is_valid(row))?;
    match c.data_type() {
        DataType::Utf8View => c.as_string_view_opt().map(|a| a.value(row)),
        DataType::LargeUtf8 => c.as_string_opt::<i64>().map(|a| a.value(row)),
        _ => c.as_string_opt::<i32>().map(|a| a.value(row)),
    }
}

/// The bytes of a row's optional binary column.
fn binary(column: Option<&ArrayRef>, row: usize) -> Option<&[u8]> {
    let c = column.filter(|c| c.is_valid(row))?;
    match c.data_type() {
        DataType::BinaryView => c.as_binary_view_opt().map(|a| a.value(row)),
        DataType::LargeBinary => c.as_binary_opt::<i64>().map(|a| a.value(row)),
        _ => c.as_binary_opt::<i32>().map(|a| a.value(row)),
    }
}

/// A row's optional time as nanoseconds since the epoch.
pub(super) fn nanos(
    column: Option<&ArrayRef>,
    name: &str,
    row: usize,
) -> FormatResult<Option<u64>> {
    let Some(c) = column.filter(|c| c.is_valid(row)) else {
        return Ok(None);
    };
    let ns = match c.data_type() {
        DataType::Int64 => Some(c.as_primitive::<Int64Type>().value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => c
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .checked_mul(1000),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            Some(c.as_primitive::<TimestampNanosecondType>().value(row))
        }
        other => return Err(FormatError::Other(internal(format!("`{name}` is {other}")))),
    };
    ns.and_then(|n| u64::try_from(n).ok())
        .map(Some)
        .ok_or_else(|| refuse(format!("a `{name}` before 1970 or past the year 2262")))
}

/// A row's `sequence`; 0 when absent or NULL.
pub(super) fn sequence(column: Option<&ArrayRef>, row: usize) -> FormatResult<u32> {
    let Some(c) = column.filter(|c| c.is_valid(row)) else {
        return Ok(0);
    };
    let n = if c.data_type() == &DataType::Int32 {
        i64::from(c.as_primitive::<Int32Type>().value(row))
    } else {
        c.as_primitive::<Int64Type>().value(row)
    };
    u32::try_from(n).map_err(|_| refuse("a `sequence` outside 0 to 4294967295"))
}

/// One message and its channel.
pub(super) struct Message<'a> {
    pub(super) topic: &'a str,
    pub(super) encoding: &'a str,
    /// Name, encoding and data.
    pub(super) schema: Option<(&'a str, &'a str, &'a [u8])>,
    pub(super) sequence: u32,
    pub(super) log_time: u64,
    pub(super) publish_time: u64,
    pub(super) payload: &'a [u8],
}

/// Writes one file of messages.
pub(super) struct McapEncoder {
    writer: Writer<NoSeek<Sink>>,
    sink: Sink,
    /// Bytes handed out by `take_bytes`.
    taken: u64,
    /// Uncompressed bytes of the open chunk, counted as the writer counts
    /// them, so that it closes where the writer closes it.
    open: u64,
    /// Messages of the open chunk; the writer indexes each until it closes.
    open_messages: u64,
    /// The indexes of the closed chunks, which the writer keeps to the end.
    chunk_indexes: u64,
    /// The channels and schemas, kept here and in the writer.
    channel_bytes: u64,
    channel_count: u64,
    channels: HashMap<String, Vec<Channel>>,
    rows: u64,
}

impl McapEncoder {
    pub(super) fn new(schema: &Schema, o: &FormatOptions) -> FormatResult<Self> {
        check(schema, o)?;
        Self::open(o)
    }

    /// An empty file, its columns already checked.
    pub(super) fn open(o: &FormatOptions) -> FormatResult<Self> {
        let compression = (o.str("compression") != Some("none")).then_some(Compression::Zstd);
        let sink = Sink::default();
        let writer = WriteOptions::new()
            .compression(compression)
            // No zstd worker threads: a task compresses on its own thread.
            .compression_threads(0)
            .chunk_size(Some(CHUNK_BYTES))
            .library("krishiv")
            .disable_seeking(true)
            .create(NoSeek::new(sink.clone()))
            .map_err(|e| failed(&e))?;
        Ok(Self {
            writer,
            sink,
            taken: 0,
            open: 0,
            open_messages: 0,
            chunk_indexes: 0,
            channel_bytes: 0,
            channel_count: 0,
            channels: HashMap::new(),
            rows: 0,
        })
    }

    /// The id of the channel of a row, writing its schema and channel records
    /// the first time.
    fn channel(
        &mut self,
        topic: &str,
        encoding: &str,
        schema: Option<(&str, &str, &[u8])>,
    ) -> FormatResult<u16> {
        let same = |c: &Channel| {
            c.encoding == encoding
                && c.schema
                    .as_ref()
                    .map(|(n, e, d)| (n.as_str(), e.as_str(), d.as_slice()))
                    == schema
        };
        if let Some(c) = self
            .channels
            .get(topic)
            .and_then(|v| v.iter().find(|c| same(c)))
        {
            return Ok(c.id);
        }
        let schema_id = match schema {
            Some((name, enc, data)) => self
                .writer
                .add_schema(name, enc, data)
                .map_err(|e| failed(&e))?,
            None => 0,
        };
        let id = self
            .writer
            .add_channel(
                schema_id,
                topic,
                encoding,
                &std::collections::BTreeMap::new(),
            )
            .map_err(|e| failed(&e))?;
        self.channels
            .entry(topic.to_owned())
            .or_default()
            .push(Channel {
                encoding: encoding.to_owned(),
                schema: schema.map(|(n, e, d)| (n.to_owned(), e.to_owned(), d.to_vec())),
                id,
            });
        let texts = topic.len() + encoding.len();
        let of_schema = schema.map_or(0, |(n, e, d)| n.len() + e.len() + d.len());
        // Both records go into the open chunk, and both are kept twice.
        self.open += (texts + of_schema) as u64;
        self.channel_bytes += 2 * (texts + of_schema) as u64 + CHANNEL_FIXED;
        self.channel_count += 1;
        Ok(id)
    }

    /// Counts what stays in memory of the open chunk once it is closed.
    fn close_chunk(&mut self) {
        if self.open == 0 {
            return;
        }
        // Twice: the vector of indexes may have twice the room it uses.
        let index = 2 * size_of::<mcap::records::ChunkIndex>() as u64;
        let channels = self.open_messages.min(self.channel_count);
        self.chunk_indexes += index + CHUNK_MAP + CHUNK_CHANNEL * channels;
        self.open = 0;
        self.open_messages = 0;
    }

    /// Appends one message.
    pub(super) fn put(&mut self, m: &Message<'_>) -> FormatResult<()> {
        let channel_id = self.channel(m.topic, m.encoding, m.schema)?;
        let header = MessageHeader {
            channel_id,
            sequence: m.sequence,
            log_time: m.log_time,
            publish_time: m.publish_time,
        };
        // The writer closes a full chunk before it takes the next message.
        if self.open > CHUNK_BYTES {
            self.close_chunk();
        }
        self.writer
            .write_to_known_channel(&header, m.payload)
            .map_err(|e| failed(&e))?;
        self.open += MESSAGE_RECORD + m.payload.len() as u64;
        self.open_messages += 1;
        self.rows += 1;
        Ok(())
    }
}

impl Encoder for McapEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        let col = |name: &str| batch.column_by_name(name);
        let required = |name: &str| format!("a NULL `{name}`");
        let (topics, encodings, payloads) = (col("topic"), col("message_encoding"), col("payload"));
        let (names, schema_encodings, data_column) = (
            col("schema_name"),
            col("schema_encoding"),
            col("schema_data"),
        );
        let (log_times, publish_times, sequences) =
            (col("log_time"), col("publish_time"), col("sequence"));
        for row in 0..batch.num_rows() {
            let topic = text(topics, row).ok_or_else(|| refuse(required("topic")))?;
            let encoding =
                text(encodings, row).ok_or_else(|| refuse(required("message_encoding")))?;
            let payload = binary(payloads, row).ok_or_else(|| refuse(required("payload")))?;
            let schema = match text(names, row) {
                None => None,
                Some(name) => {
                    let (Some(enc), Some(data)) =
                        (text(schema_encodings, row), binary(data_column, row))
                    else {
                        return Err(refuse(format!(
                            "a message of schema `{name}` without `schema_encoding` and \
                             `schema_data` (read the source with `includeSchema` = true)"
                        )));
                    };
                    Some((name, enc, data))
                }
            };
            let log_time =
                nanos(log_times, "log_time", row)?.ok_or_else(|| refuse(required("log_time")))?;
            let publish_time = nanos(publish_times, "publish_time", row)?.unwrap_or(log_time);
            self.put(&Message {
                topic,
                encoding,
                schema,
                sequence: sequence(sequences, row)?,
                log_time,
                publish_time,
                payload,
            })?;
        }
        Ok(())
    }

    fn flush(&mut self) -> FormatResult<()> {
        self.writer.flush().map_err(|e| failed(&e))?;
        self.close_chunk();
        Ok(())
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        let out = std::mem::take(&mut *self.sink.lock());
        self.taken += out.len() as u64;
        (!out.is_empty()).then(|| Bytes::from(out))
    }

    fn finish(mut self: Box<Self>) -> FormatResult<WrittenFile> {
        self.writer.finish().map_err(|e| failed(&e))?;
        let tail = std::mem::take(&mut *self.sink.lock());
        let size = self.taken + tail.len() as u64;
        Ok(WrittenFile::new(
            Bytes::from(tail),
            FileStatistics {
                rows: Precision::Exact(self.rows),
                bytes: Precision::Exact(size),
                ..FileStatistics::default()
            },
        ))
    }

    fn buffered_bytes(&self) -> usize {
        // The open chunk lives inside the writer: at most its uncompressed
        // size, in a buffer that may have twice the room. The channels,
        // schemas and indexes stay there until the file is finished.
        let writer = 2 * self.open
            + MESSAGE_INDEX * self.open_messages
            + self.channel_bytes
            + self.chunk_indexes;
        self.sink
            .lock()
            .capacity()
            .saturating_add(usize::try_from(writer).unwrap_or(usize::MAX))
    }

    fn written_bytes(&self) -> u64 {
        self.taken + self.sink.lock().len() as u64
    }
}
