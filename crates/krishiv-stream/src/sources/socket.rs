// SPDX-License-Identifier: Apache-2.0
//! Spark's `socket` source, for tests only: every line read from a TCP server is a row.
//!
//! One logical split. Its offset is a count of lines. The first cut connects, on a thread that buffers
//! lines until a checkpoint commits them. A line lives only in that buffer, so the source is not
//! replayable: a restarted query cannot read it again. A query restarted after a commit goes on with the
//! lines of its new connection; one stopped between a batch's plan and its commit fails.

use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead, BufReader};
use std::net::{Shutdown, TcpStream};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{ArrayRef, RecordBatch, StringViewArray, TimestampMicrosecondArray};
use arrow_schema::{Field, Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, LegacyErrorTemp1295,
    LegacyErrorTemp1296, LegacyErrorTemp1297,
};
use krishiv_exec::Result;
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

const FORMAT: &str = "socket";
const SPLIT: &str = "0";
const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;
/// The most `numPartitions` accepted, as the rate sources.
const MAX_PARTITIONS: u32 = 10_000;
/// Rows of one [`SplitEvent::Data`] at most.
const ROWS_PER_EVENT: usize = 8192;

/// The `socket` source.
#[derive(Debug)]
pub struct SocketSource {
    id: SourceId,
    schema: SchemaRef,
    host: String,
    port: u16,
    partitions: u32,
    timestamps: bool,
    lines: Arc<Mutex<Lines>>,
}

/// What the reading thread shares with the source.
#[derive(Debug, Default)]
struct Lines {
    /// Lines committed and dropped: the offset of `buffer[0]`.
    committed: u64,
    /// Each line with the microseconds at which it arrived.
    buffer: VecDeque<(String, i64)>,
    started: bool,
    stopped: bool,
    /// The connection, kept so that dropping the source ends a blocked read.
    stream: Option<TcpStream>,
    failure: Option<String>,
}

impl SocketSource {
    /// Spark's name for this source in a progress report (`SourceProgress.description`).
    #[must_use]
    pub fn description(&self) -> String {
        format!("TextSocketV2[host: {}, port: {}]", self.host, self.port)
    }

    /// A source from the reader's options; option names are case-insensitive, as in Spark.
    /// `numPartitions` defaults to 1: the partition count changes no row.
    ///
    /// # Errors
    /// Spark's classes for a missing `host` or `port` and a bad `includeTimestamp`;
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a `port` or `numPartitions` out of range.
    pub fn try_new(id: SourceId, options: &BTreeMap<String, String>) -> Result<Self> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        let host = get("host").ok_or_else(|| KrishivError::from(LegacyErrorTemp1295 {}))?;
        let port = get("port").ok_or_else(|| KrishivError::from(LegacyErrorTemp1296 {}))?;
        let timestamps = match get("includeTimestamp") {
            None => false,
            Some(text) if text.eq_ignore_ascii_case("true") => true,
            Some(text) if text.eq_ignore_ascii_case("false") => false,
            Some(_) => return Err(LegacyErrorTemp1297 {}.into()),
        };
        let port = port
            .parse::<u16>()
            .map_err(|_| invalid("port", port, "The port must be between 0 and 65535"))?;
        let partitions = match get("numPartitions") {
            None => 1,
            Some(text) => text
                .parse::<u32>()
                .ok()
                .filter(|n| (1..=MAX_PARTITIONS).contains(n))
                .ok_or_else(|| {
                    let reason = format!("The partition count must be 1 to {MAX_PARTITIONS}");
                    invalid("numPartitions", text, &reason)
                })?,
        };
        let mut fields = vec![Field::new("value", DataType::String.to_arrow(), true)];
        if timestamps {
            fields.push(Field::new(
                "timestamp",
                DataType::Timestamp.to_arrow(),
                true,
            ));
        }
        Ok(Self {
            id,
            schema: Arc::new(Schema::new(fields)),
            host: host.to_owned(),
            port,
            partitions,
            timestamps,
            lines: Arc::default(),
        })
    }

    /// Starts the reading thread once. `from`: the checkpoint's offset, which the first new line gets. Counted
    /// from 0 instead, the new lines up to that offset would be taken for committed ones and skipped.
    fn start(&self, from: u64) -> Result<()> {
        let mut lines = lock(&self.lines);
        if lines.started {
            return Ok(());
        }
        let shared = Arc::clone(&self.lines);
        let (host, port) = (self.host.clone(), self.port);
        std::thread::Builder::new()
            .name(format!("socket-source-{}", self.id.0))
            .spawn(move || {
                if let Err(e) = receive(&host, port, &shared) {
                    let mut lines = lock(&shared);
                    if !lines.stopped {
                        lines.failure = Some(format!("socket source {host}:{port}: {e}"));
                    }
                }
            })
            .map_err(|e| internal(&format!("the socket source's thread did not start: {e}")))?;
        lines.started = true;
        lines.committed = from;
        Ok(())
    }

    fn cut(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let from = start.get(&SplitId::new(SPLIT)).map_or(Ok(0), decode)?;
        self.start(from)?;
        let lines = lock(&self.lines);
        if let Some(failure) = &lines.failure {
            return Err(internal(failure));
        }
        let total = lines.committed + lines.buffer.len() as u64;
        start
            .iter()
            .map(|(split, offset)| Ok((split.clone(), encode(decode(offset)?.max(total)))))
            .collect()
    }

    fn units(
        &self,
        split: &SplitId,
        from: &SourceOffset,
        to: Option<&SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        let from = decode(from)?;
        let to = decode(to.ok_or_else(|| internal("the socket source has no unbounded read"))?)?;
        let rows = to.saturating_sub(from).max(1);
        let partitions = u32::try_from(rows).map_or(self.partitions, |r| r.min(self.partitions));
        Ok((0..partitions)
            .map(|index| {
                let mut bytes = Vec::with_capacity(20);
                bytes.extend_from_slice(&from.to_le_bytes());
                bytes.extend_from_slice(&to.to_le_bytes());
                bytes.extend_from_slice(&partitions.to_le_bytes());
                ReadUnit {
                    split: split.clone(),
                    index,
                    version: UNIT_VERSION,
                    descriptor: bytes.into(),
                }
            })
            .collect())
    }

    fn open(&self, unit: &ReadUnit) -> Result<Box<dyn SplitReader>> {
        let bad = || internal("not a socket read unit");
        let bytes: &[u8] = &unit.descriptor;
        if unit.version != UNIT_VERSION || bytes.len() != 20 {
            return Err(bad());
        }
        let (from, rest) = bytes.split_first_chunk::<8>().ok_or_else(bad)?;
        let (to, rest) = rest.split_first_chunk::<8>().ok_or_else(bad)?;
        let partitions = u32::from_le_bytes(*rest.first_chunk::<4>().ok_or_else(bad)?);
        let (from, to) = (u64::from_le_bytes(*from), u64::from_le_bytes(*to));
        if partitions == 0 || unit.index >= partitions {
            return Err(bad());
        }
        Ok(Box::new(SocketReader {
            schema: Arc::clone(&self.schema),
            lines: Arc::clone(&self.lines),
            timestamps: self.timestamps,
            next: from + u64::from(unit.index),
            step: u64::from(partitions),
            from,
            to,
        }))
    }

    fn drop_committed(&self, offsets: &BTreeMap<SplitId, SourceOffset>) -> Result<()> {
        let Some(offset) = offsets.get(&SplitId::new(SPLIT)) else {
            return Ok(());
        };
        let end = decode(offset)?;
        let mut lines = lock(&self.lines);
        while lines.committed < end && lines.buffer.pop_front().is_some() {
            lines.committed += 1;
        }
        Ok(())
    }
}

impl Drop for SocketSource {
    fn drop(&mut self) {
        let mut lines = lock(&self.lines);
        lines.stopped = true;
        if let Some(stream) = lines.stream.take() {
            // An error means the server has already closed the connection.
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

impl StreamSource for SocketSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        false
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![SplitId::new(SPLIT)])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        ready(Ok(encode(0))).boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        _limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        ready(self.cut(start)).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        ready(self.units(&split, &from, to.as_ref())).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        ready(self.open(&unit)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(internal(
            "the socket source does not run in the continuous profile",
        ))
    }

    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(self.drop_committed(offsets)).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        true
    }
}

struct SocketReader {
    schema: SchemaRef,
    lines: Arc<Mutex<Lines>>,
    timestamps: bool,
    next: u64,
    step: u64,
    from: u64,
    to: u64,
}

impl SocketReader {
    fn read(&mut self) -> Result<SplitEvent> {
        if self.next >= self.to {
            return Ok(SplitEvent::End);
        }
        let mut values = Vec::new();
        let mut arrived = Vec::new();
        let mut next = self.next;
        {
            let lines = lock(&self.lines);
            while next < self.to && values.len() < ROWS_PER_EVENT {
                let line = next
                    .checked_sub(lines.committed)
                    .and_then(|i| usize::try_from(i).ok())
                    .and_then(|i| lines.buffer.get(i))
                    .ok_or_else(|| internal("the socket source no longer holds these lines"))?;
                values.push(line.0.clone());
                arrived.push(line.1);
                next += self.step;
            }
        }
        let mut columns: Vec<ArrayRef> = vec![Arc::new(StringViewArray::from_iter_values(values))];
        if self.timestamps {
            let arrived = TimestampMicrosecondArray::from(arrived);
            columns.push(Arc::new(
                arrived.with_data_type(DataType::Timestamp.to_arrow()),
            ));
        }
        let data = RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .map_err(|e| internal(&e.to_string()))?;
        self.next = next;
        Ok(SplitEvent::Data(Batch::new(data)))
    }
}

impl SplitReader for SocketReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        ready(self.read()).boxed()
    }

    fn position(&self) -> SourceOffset {
        encode(if self.next < self.to {
            self.from
        } else {
            self.to
        })
    }
}

/// Connects and buffers lines until the server closes. A line ends at `\n`, `\r` or `\r\n`, as Java's
/// `BufferedReader.readLine`, and bytes that are not UTF-8 become replacement characters.
fn receive(host: &str, port: u16, shared: &Mutex<Lines>) -> std::io::Result<()> {
    let stream = TcpStream::connect((host, port))?;
    {
        let mut lines = lock(shared);
        if lines.stopped {
            return Ok(());
        }
        lines.stream = Some(stream.try_clone()?);
    }
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    let mut after_cr = false;
    loop {
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            if !line.is_empty() {
                push(shared, &mut line);
            }
            return Ok(());
        }
        let read = chunk.len();
        for &byte in chunk {
            match byte {
                b'\n' if after_cr => {}
                b'\n' | b'\r' => push(shared, &mut line),
                _ => line.push(byte),
            }
            after_cr = byte == b'\r';
        }
        reader.consume(read);
    }
}

fn push(shared: &Mutex<Lines>, line: &mut Vec<u8>) {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    let text = String::from_utf8_lossy(line).into_owned();
    line.clear();
    // Spark stamps a line with milliseconds.
    lock(shared)
        .buffer
        .push_back((text, millis.saturating_mul(1000)));
}

fn lock(lines: &Mutex<Lines>) -> MutexGuard<'_, Lines> {
    lines.lock().unwrap_or_else(PoisonError::into_inner)
}

fn encode(lines: u64) -> SourceOffset {
    SourceOffset::new(OFFSET_VERSION, &lines.to_le_bytes())
}

fn decode(offset: &SourceOffset) -> Result<u64> {
    let bytes: &[u8] = &offset.bytes;
    match <[u8; 8]>::try_from(bytes) {
        Ok(bytes) if offset.version == OFFSET_VERSION => Ok(u64::from_le_bytes(bytes)),
        _ => Err(internal("not a socket source offset")),
    }
}

fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: format!("\"{FORMAT}\""),
        reason: reason.to_owned(),
    }
    .into()
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}
