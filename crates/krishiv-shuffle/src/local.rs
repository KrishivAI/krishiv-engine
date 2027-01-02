// SPDX-License-Identifier: Apache-2.0
//! [`LocalShuffle`]: the [`Exchange`] of the tasks of one process (design
//! P2-T176 §2.3, blocking mode). Map outputs are frames of format v1
//! ([`crate::frame`]), kept in memory or, with a spill scope, appended to
//! one file per map output attempt in the scope's directory, so a stage's
//! output does not hold memory once written.
//!
//! - **Commit before read.** A writer's frames are its own until
//!   [`commit`](ExchangeWriter::commit); the first committed attempt of a
//!   map partition is the one every reader reads, and a later commit of the
//!   same map partition is dropped with its file (I10). A writer dropped
//!   without a commit removes its file.
//! - **Checks on read.** Each frame's checksum and version are checked, and
//!   its header must name the map output, reduce partition and sequence the
//!   reader expects; a reduce partition must end in an `End` frame. Damage
//!   is `KRISHIV_SPILL_FILE_CORRUPT`, never wrong rows.
//!
//! In memory, [`LocalShuffle::in_memory_charged`] charges every frame to a
//! memory pool until its map output is dropped, and a write that the pool
//! refuses fails with the pool's memory error. [`LocalShuffle::in_memory`]
//! charges nothing: it is for tests and the simulation, whose stages are
//! small. Files count against the spill cap (`krishiv.spill.maxBytes`) from
//! before each frame is written until the file is deleted.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivSpillFileCorrupt, KrishivSpillIoError,
};
use krishiv_exec::exchange::{
    Exchange, ExchangeFrame, ExchangeReader, ExchangeWriter, MapOutputId,
};
use krishiv_exec::physical::ExchangeId;
use krishiv_memory::{ConsumerHandle, DiskCharge, DiskUse, MemoryPool, Reservation, SpillScope};

use crate::frame::{self, FrameHeader, FrameKind, HEADER_BYTES};

type Result<T> = std::result::Result<T, KrishivError>;

/// The exchanges of one process's tasks (see the module docs).
#[derive(Debug)]
pub struct LocalShuffle {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    scope: Option<SpillScope>,
    /// What frames kept in memory are charged to.
    consumer: Option<Arc<ConsumerHandle>>,
    next_file: AtomicU64,
    /// Committed map outputs, by exchange and stage attempt, then map
    /// partition: the first commit of each.
    committed: Mutex<HashMap<(ExchangeId, u32), Committed>>,
}

/// The committed outputs of one exchange at one stage attempt, by map
/// partition.
type Committed = BTreeMap<u32, Arc<MapOutput>>;

/// Where one frame is.
#[derive(Debug)]
enum Location {
    Memory(Vec<u8>),
    File { offset: u64, len: u64 },
}

/// One committed (or still written) map output.
#[derive(Debug)]
struct MapOutput {
    id: MapOutputId,
    /// The frames of each reduce partition, ending in `End` once committed.
    frames: Vec<Vec<Location>>,
    /// The file the frames on disk are in.
    file: Option<OutputFile>,
    /// The pool bytes of the frames in memory, returned when the output
    /// drops.
    memory: Option<Reservation>,
}

#[derive(Debug)]
struct OutputFile {
    path: PathBuf,
    /// Open while the output is written; each reader opens its own, so a
    /// committed output holds no descriptor.
    file: Option<File>,
    /// The file's bytes under the spill cap: given back after `drop` below
    /// has deleted the file.
    charge: DiskCharge,
}

impl Drop for OutputFile {
    fn drop(&mut self) {
        // Best effort: the scope's directory goes with the scope anyway.
        let _ = std::fs::remove_file(&self.path);
    }
}

impl LocalShuffle {
    /// A shuffle keeping its frames in memory.
    #[must_use]
    pub fn in_memory() -> Self {
        Self::with(None, None)
    }

    /// A shuffle keeping its frames in memory and charging them to `pool`.
    #[must_use]
    pub fn in_memory_charged(pool: Arc<dyn MemoryPool>) -> Self {
        Self::with(
            None,
            Some(ConsumerHandle::register(pool, "local shuffle", None)),
        )
    }

    /// A shuffle writing its frames to files in `scope`'s directory.
    #[must_use]
    pub fn on_disk(scope: SpillScope) -> Self {
        Self::with(Some(scope), None)
    }

    fn with(scope: Option<SpillScope>, consumer: Option<Arc<ConsumerHandle>>) -> Self {
        Self {
            inner: Arc::new(Inner {
                scope,
                consumer,
                next_file: AtomicU64::new(0),
                committed: Mutex::default(),
            }),
        }
    }

    /// The map partitions of `exchange` at `stage_attempt` with a committed
    /// output, and the attempt each reader reads (diagnostics and tests).
    #[must_use]
    #[doc(hidden)]
    pub fn committed(&self, exchange: ExchangeId, stage_attempt: u32) -> BTreeMap<u32, u32> {
        self.inner
            .committed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(exchange, stage_attempt))
            .map(|maps| maps.iter().map(|(m, o)| (*m, o.id.attempt)).collect())
            .unwrap_or_default()
    }
}

impl Exchange for LocalShuffle {
    fn committed_bytes(
        &self,
        exchange: ExchangeId,
        stage_attempt: u32,
        reduce: u32,
    ) -> Option<u64> {
        let committed = self
            .inner
            .committed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let maps = committed.get(&(exchange, stage_attempt))?;
        let r = usize::try_from(reduce).ok()?;
        Some(
            maps.values()
                .filter_map(|o| o.frames.get(r))
                .flatten()
                .map(|l| match l {
                    Location::Memory(b) => b.len() as u64,
                    Location::File { len, .. } => *len,
                })
                .sum(),
        )
    }

    fn writer(
        &self,
        output: MapOutputId,
        partitions: u32,
        schema: SchemaRef,
    ) -> Result<Box<dyn ExchangeWriter>> {
        if partitions == 0 {
            return Err(internal(format!(
                "exchange {} written to no partitions",
                output.exchange.0
            )));
        }
        let file = match &self.inner.scope {
            Some(scope) => {
                let charge = scope
                    .charge(DiskUse::Shuffle, 0)
                    .map_err(|e| KrishivError::from(&e))?;
                let n = self.inner.next_file.fetch_add(1, Ordering::Relaxed);
                let path = scope.dir().join(format!(
                    "x{}-s{}-m{}-a{}-{n}.frames",
                    output.exchange.0, output.stage_attempt, output.map, output.attempt
                ));
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(&path)
                    .map_err(|e| io("create", &path, &e))?;
                Some(OutputFile {
                    path,
                    file: Some(file),
                    charge,
                })
            }
            None => None,
        };
        Ok(Box::new(LocalWriter {
            shuffle: Arc::clone(&self.inner),
            schema,
            output: MapOutput {
                id: output,
                frames: (0..partitions).map(|_| Vec::new()).collect(),
                file,
                memory: self
                    .inner
                    .consumer
                    .as_ref()
                    .map(ConsumerHandle::reservation),
            },
            offset: 0,
        }))
    }

    fn reader(
        &self,
        exchange: ExchangeId,
        stage_attempt: u32,
        map: u32,
        reduce: u32,
    ) -> Result<Box<dyn ExchangeReader>> {
        let output = self
            .inner
            .committed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(exchange, stage_attempt))
            .and_then(|maps| maps.get(&map))
            .cloned()
            .ok_or_else(|| {
                internal(format!(
                    "exchange {} has no committed output of map partition {map} at stage attempt {stage_attempt}",
                    exchange.0
                ))
            })?;
        if output.frames.get(reduce as usize).is_none() {
            return Err(internal(format!(
                "reduce partition {reduce} of exchange {} is out of range",
                exchange.0
            )));
        }
        let file = match &output.file {
            Some(f) => Some(File::open(&f.path).map_err(|e| io("open", &f.path, &e))?),
            None => None,
        };
        Ok(Box::new(LocalReader {
            output,
            file,
            reduce,
            next: 0,
        }))
    }
}

struct LocalWriter {
    shuffle: Arc<Inner>,
    schema: SchemaRef,
    output: MapOutput,
    /// The file's length so far.
    offset: u64,
}

impl LocalWriter {
    fn append(&mut self, reduce: u32, kind: FrameKind, body: &[u8]) -> Result<()> {
        let id = self.output.id;
        let frames = self
            .output
            .frames
            .get_mut(reduce as usize)
            .ok_or_else(|| internal(format!("reduce partition {reduce} is out of range")))?;
        let header = FrameHeader {
            kind,
            id: id.exchange.0,
            stage_attempt: id.stage_attempt,
            map: id.map,
            attempt: id.attempt,
            sequence: u32::try_from(frames.len())
                .map_err(|_| internal("too many frames in one partition".to_owned()))?,
            reduce,
        };
        match &mut self.output.file {
            None => {
                if let Some(memory) = &mut self.output.memory {
                    // Asked before the frame is built.
                    memory.try_grow(HEADER_BYTES + body.len())?;
                }
                frames.push(Location::Memory(
                    frame::encode(&header, body).map_err(|e| internal(e.to_string()))?,
                ));
            }
            Some(f) => {
                let head =
                    frame::header_bytes(&header, body).map_err(|e| internal(e.to_string()))?;
                let file = f
                    .file
                    .as_mut()
                    .ok_or_else(|| internal("a frame written after its commit".to_owned()))?;
                let len = (head.len() + body.len()) as u64;
                f.charge.grow(len).map_err(|e| KrishivError::from(&e))?;
                file.write_all(&head)
                    .and_then(|()| file.write_all(body))
                    .map_err(|e| io("write", &f.path, &e))?;
                frames.push(Location::File {
                    offset: self.offset,
                    len,
                });
                self.offset += len;
            }
        }
        Ok(())
    }
}

impl ExchangeWriter for LocalWriter {
    fn write(&mut self, reduce: u32, batch: &RecordBatch) -> Result<()> {
        if batch.schema().fields() != self.schema.fields() {
            return Err(internal(format!(
                "exchange {} written with {:?} where it has {:?}",
                self.output.id.exchange.0,
                batch.schema().fields(),
                self.schema.fields()
            )));
        }
        let body = frame::batch_body(batch).map_err(|e| internal(e.to_string()))?;
        self.append(reduce, FrameKind::Data, &body)
    }

    fn commit(mut self: Box<Self>) -> Result<()> {
        for reduce in 0..self.output.frames.len() {
            let reduce = u32::try_from(reduce)
                .map_err(|_| internal(format!("reduce partition {reduce}")))?;
            self.append(reduce, FrameKind::End, &[])?;
        }
        let LocalWriter {
            shuffle,
            mut output,
            ..
        } = *self;
        if let Some(f) = &mut output.file {
            // Closed: readers open their own.
            f.file = None;
        }
        let key = (output.id.exchange, output.id.stage_attempt);
        let map = output.id.map;
        // A later attempt of a committed map partition is dropped here,
        // with its file.
        shuffle
            .committed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key)
            .or_default()
            .entry(map)
            .or_insert_with(|| Arc::new(output));
        Ok(())
    }
}

struct LocalReader {
    output: Arc<MapOutput>,
    /// The output's file, opened for this reader.
    file: Option<File>,
    reduce: u32,
    next: usize,
}

impl LocalReader {
    fn frame(&mut self) -> Result<ExchangeFrame> {
        let o = &self.output;
        let frames = o
            .frames
            .get(self.reduce as usize)
            .ok_or_else(|| internal(format!("reduce partition {} is out of range", self.reduce)))?;
        let at = self.next;
        let location = frames.get(at).ok_or_else(|| {
            corrupt(
                o,
                self.reduce,
                "the partition ended without its end frame".to_owned(),
            )
        })?;
        let read;
        let bytes: &[u8] = match location {
            Location::Memory(b) => b,
            Location::File { offset, len } => {
                let (Some(f), Some(file)) = (o.file.as_ref(), self.file.as_ref()) else {
                    return Err(internal("a frame on disk without its file".to_owned()));
                };
                let mut buf = vec![
                    0_u8;
                    usize::try_from(*len)
                        .map_err(|_| internal(format!("a frame of {len} bytes")))?
                ];
                read_exact_at(file, &mut buf, *offset).map_err(|e| io("read", &f.path, &e))?;
                read = buf;
                &read
            }
        };
        if bytes.len() < HEADER_BYTES {
            return Err(corrupt(
                o,
                self.reduce,
                format!("a frame of {} bytes", bytes.len()),
            ));
        }
        let (header, body) =
            frame::decode(bytes).map_err(|e| corrupt(o, self.reduce, e.to_string()))?;
        let want = (
            o.id.exchange.0,
            o.id.stage_attempt,
            o.id.map,
            o.id.attempt,
            self.reduce,
            u32::try_from(at).unwrap_or(u32::MAX),
        );
        let got = (
            header.id,
            header.stage_attempt,
            header.map,
            header.attempt,
            header.reduce,
            header.sequence,
        );
        if got != want {
            return Err(corrupt(
                o,
                self.reduce,
                format!("frame {got:?} where {want:?} was expected"),
            ));
        }
        self.next += 1;
        match header.kind {
            FrameKind::Data => Ok(ExchangeFrame::Data(
                frame::body_batch(body).map_err(|e| corrupt(o, self.reduce, e.to_string()))?,
            )),
            // The header is not under the checksum: an `End` must be the
            // partition's last frame, or a damaged kind would cut it short.
            FrameKind::End if self.next == frames.len() => Ok(ExchangeFrame::End),
            FrameKind::End => Err(corrupt(
                o,
                self.reduce,
                format!("an end frame at {at} of {}", frames.len()),
            )),
            FrameKind::Value => Err(corrupt(
                o,
                self.reduce,
                "a value frame among exchange rows".to_owned(),
            )),
        }
    }
}

impl ExchangeReader for LocalReader {
    fn next(&mut self) -> BoxFuture<'_, Result<ExchangeFrame>> {
        let frame = self.frame();
        Box::pin(std::future::ready(frame))
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn io(operation: &str, path: &std::path::Path, e: &std::io::Error) -> KrishivError {
    KrishivSpillIoError {
        operation: operation.to_owned(),
        path: path.display().to_string(),
        reason: e.to_string(),
    }
    .into()
}

fn corrupt(o: &MapOutput, reduce: u32, reason: String) -> KrishivError {
    let path = o.file.as_ref().map_or_else(
        || {
            format!(
                "exchange {} map {} attempt {} reduce {reduce} (memory)",
                o.id.exchange.0, o.id.map, o.id.attempt
            )
        },
        |f| f.path.display().to_string(),
    );
    KrishivSpillFileCorrupt { path, reason }.into()
}

/// Fills `buf` from `file` at `offset` without moving a shared cursor (positional read).
#[cfg(unix)]
fn read_exact_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt as _;
    file.read_exact_at(buf, offset)
}

/// Fills `buf` from `file` at `offset` (Windows port): `seek_read` takes the offset with each
/// call, so concurrent readers of one handle each read their own range. It does move the
/// handle's cursor, so no sequential reader may share a handle with these reads.
#[cfg(windows)]
fn read_exact_at(file: &std::fs::File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt as _;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
