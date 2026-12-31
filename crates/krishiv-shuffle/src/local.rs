// SPDX-License-Identifier: Apache-2.0
//! [`LocalShuffle`]: the [`Exchange`] of the tasks of one process (design
//! P2-T176 §2.3, blocking mode). Map outputs are frames of format v1
//! ([`crate::frame`]), kept in memory while the query has room for them and
//! moved to one file per map output attempt in the spill scope's directory
//! when it does not.
//!
//! - **Commit before read.** A writer's frames are its own until
//!   [`commit`](ExchangeWriter::commit); the first committed attempt of a
//!   map partition is the one every reader reads, and a later commit of the
//!   same map partition is dropped with its file (I10). A writer dropped
//!   without a commit removes its file.
//! - **Memory** ([`LocalShuffle::managed`]). The query's pool is charged for
//!   every frame kept and for the one being encoded. Under pressure a map
//!   task's sink writes all its partitions through to the file as one
//!   segment, and the outputs' spill hook moves kept frames there
//!   (`local/held.rs`), so an output that fits is never written. A commit
//!   copies a file of more than 16 segments into one (`local/output.rs`).
//! - **Disk.** Files count against `krishiv.spill.maxBytes` and are opened
//!   through a bounded set of shared descriptors (`local/files.rs`).
//! - **Checks on read.** Each frame's checksum and version are checked, and
//!   its header must name the map output, reduce partition and sequence the
//!   reader expects; a reduce partition must end in an `End` frame. Damage
//!   is `KRISHIV_SPILL_FILE_CORRUPT`, never wrong rows.
//!
//! [`LocalShuffle::in_memory`] charges no pool: it is for tests and the
//! simulation, whose stages are small.

mod files;
mod held;
mod output;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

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
use krishiv_exec::{Executor, PartitionStats, QueryContext};
use krishiv_memory::{Reservation, SpillScope};

use self::held::Held;
use self::output::{Output, held_bytes, partition};
use crate::frame::{self, FrameHeader, FrameKind, HEADER_BYTES};

#[cfg(test)]
pub(crate) use self::files::open_files;

type Result<T> = std::result::Result<T, KrishivError>;

/// The exchanges of one process's tasks (see the module docs).
#[derive(Debug)]
pub struct LocalShuffle {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    storage: Storage,
    /// Committed map outputs, by exchange and stage attempt, then map
    /// partition: the first commit of each.
    committed: Mutex<HashMap<(ExchangeId, u32), Committed>>,
}

/// Where frames go.
#[derive(Debug)]
enum Storage {
    /// Memory no pool is charged for.
    Memory,
    /// The output's file, at once.
    Disk(SpillScope),
    /// The query's memory, and the file when it has no room.
    Managed(Arc<Held>, Option<SpillScope>),
}

/// The committed outputs of one exchange at one stage attempt, by map
/// partition.
type Committed = BTreeMap<u32, Arc<Output>>;

impl LocalShuffle {
    /// A shuffle keeping its frames in memory, charged to no pool.
    #[must_use]
    pub fn in_memory() -> Self {
        Self::with(Storage::Memory)
    }

    /// A shuffle writing its frames to files in `scope`'s directory.
    #[must_use]
    pub fn on_disk(scope: SpillScope) -> Self {
        Self::with(Storage::Disk(scope))
    }

    /// The shuffle of `query`: frames stay in the query's memory while its
    /// pool has room, and move to files in `scope`'s directory when it does
    /// not. Without a scope a refused frame is the memory error. Drop the
    /// shuffle before the query's pool is expected to be empty.
    #[must_use]
    pub fn managed(
        scope: Option<SpillScope>,
        query: &Arc<QueryContext>,
        executor: &Arc<dyn Executor>,
    ) -> Self {
        let held = Held::new(scope.clone(), query, executor);
        Self::with(Storage::Managed(held, scope))
    }

    fn with(storage: Storage) -> Self {
        Self {
            inner: Arc::new(Inner {
                storage,
                committed: Mutex::default(),
            }),
        }
    }

    /// The map partitions of `exchange` at `stage_attempt` with a committed
    /// output, and the attempt each reader reads (diagnostics and tests).
    #[must_use]
    #[doc(hidden)]
    pub fn committed(&self, exchange: ExchangeId, stage_attempt: u32) -> BTreeMap<u32, u32> {
        lock(&self.inner.committed)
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
        let committed = lock(&self.inner.committed);
        let maps = committed.get(&(exchange, stage_attempt))?;
        let r = usize::try_from(reduce).ok()?;
        Some(maps.values().map(|o| o.bytes_of(r)).sum())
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
        let (memory, scratch) = match &self.inner.storage {
            Storage::Managed(held, _) => (Some(held.reservation()), Some(held.reservation())),
            _ => (None, None),
        };
        let output = Arc::new(Output::new(output, partitions, memory));
        if let Storage::Managed(held, _) = &self.inner.storage {
            held.add_output(&output);
        }
        Ok(Box::new(LocalWriter {
            shuffle: Arc::clone(&self.inner),
            schema,
            output,
            scratch,
            stats: vec![PartitionStats::default(); partitions as usize],
        }))
    }

    fn reader(
        &self,
        exchange: ExchangeId,
        stage_attempt: u32,
        map: u32,
        reduce: u32,
    ) -> Result<Box<dyn ExchangeReader>> {
        let output = lock(&self.inner.committed)
            .get(&(exchange, stage_attempt))
            .and_then(|maps| maps.get(&map))
            .cloned()
            .ok_or_else(|| {
                internal(format!(
                    "exchange {} has no committed output of map partition {map} at stage attempt {stage_attempt}",
                    exchange.0
                ))
            })?;
        if output.frames_of(reduce).is_none() {
            return Err(internal(format!(
                "reduce partition {reduce} of exchange {} is out of range",
                exchange.0
            )));
        }
        Ok(Box::new(LocalReader {
            output,
            reduce,
            next: 0,
        }))
    }
}

struct LocalWriter {
    shuffle: Arc<Inner>,
    schema: SchemaRef,
    output: Arc<Output>,
    /// The charge of the frame being encoded; empty between frames, `None`
    /// when no pool is charged.
    scratch: Option<Reservation>,
    stats: Vec<PartitionStats>,
}

/// What encoding `batch` may hold at once: Arrow IPC collects the buffers
/// in a vector grown by doubling, then copies them into the frame.
fn encoding_bytes(batch: &RecordBatch) -> usize {
    batch
        .get_array_memory_size()
        .saturating_mul(3)
        .saturating_add(4096)
}

impl LocalWriter {
    fn header(&self, reduce: u32, kind: FrameKind) -> Result<FrameHeader> {
        let id = self.output.id;
        let sequence = self
            .output
            .frames_of(reduce)
            .ok_or_else(|| internal(format!("reduce partition {reduce} is out of range")))?;
        Ok(FrameHeader {
            kind,
            id: id.exchange.0,
            stage_attempt: id.stage_attempt,
            map: id.map,
            attempt: id.attempt,
            sequence: u32::try_from(sequence)
                .map_err(|_| internal("too many frames in one partition".to_owned()))?,
            reduce,
        })
    }

    /// Makes the frame of `encode`, which holds at most `bytes` meanwhile,
    /// and stores it; `through` when it must not stay in memory.
    fn put(
        &mut self,
        reduce: u32,
        bytes: usize,
        through: bool,
        encode: impl FnOnce() -> std::result::Result<Vec<u8>, frame::FrameError>,
    ) -> Result<()> {
        let shuffle = Arc::clone(&self.shuffle);
        let encoded = || encode().map_err(|e| internal(e.to_string()));
        let (held, scope) = match &shuffle.storage {
            Storage::Memory => {
                self.output.keep(reduce, encoded()?, None)?;
                return Ok(());
            }
            Storage::Disk(scope) => return self.output.append(scope, reduce, &encoded()?),
            Storage::Managed(held, scope) => (held, scope.as_ref()),
        };
        // Taken out for this frame: dropped with it, whatever happens.
        let mut charge = held.reservation();
        if let Some(scratch) = &mut self.scratch {
            charge.absorb(scratch.split(usize::MAX));
        }
        let mut charged = charge.try_grow(bytes);
        if let (Err(_), Some(scope)) = (&charged, scope) {
            // Room made by this output's own frames, as one segment.
            held.freed(self.output.spill(scope)?);
            charged = charge.try_grow(bytes);
        }
        match (charged, scope) {
            (Ok(()), Some(scope)) if through => self.output.append(scope, reduce, &encoded()?),
            (Ok(()), _) => {
                let mut frame = encoded()?;
                frame.shrink_to_fit();
                let want = held_bytes(&frame);
                // Never more than was charged to encode it, but for a frame
                // Arrow pads past three times its rows.
                if want > charge.size()
                    && let Err(e) = charge.try_grow(want - charge.size())
                {
                    return match scope {
                        Some(scope) => self.output.append(scope, reduce, &frame),
                        None => Err(e.into()),
                    };
                }
                charge.shrink(charge.size() - want);
                held.grew(self.output.keep(reduce, frame, Some(charge))?);
                Ok(())
            }
            // One frame (up to about 1 MiB of rows) past the pool, gone when
            // written: refusing it here could free nothing.
            (Err(_), Some(scope)) => self.output.append(scope, reduce, &encoded()?),
            (Err(e), None) => Err(e.into()),
        }
    }

    fn batch(&mut self, reduce: u32, batch: &RecordBatch, through: bool) -> Result<()> {
        if batch.schema().fields() != self.schema.fields() {
            return Err(internal(format!(
                "exchange {} written with {:?} where it has {:?}",
                self.output.id.exchange.0,
                batch.schema().fields(),
                self.schema.fields()
            )));
        }
        let header = self.header(reduce, FrameKind::Data)?;
        self.put(reduce, encoding_bytes(batch), through, || {
            frame::batch_frame(&header, batch)
        })?;
        if let Some(s) = self.stats.get_mut(reduce as usize) {
            s.rows += batch.num_rows() as u64;
            s.bytes += batch.get_array_memory_size() as u64;
        }
        Ok(())
    }
}

impl ExchangeWriter for LocalWriter {
    fn write(&mut self, reduce: u32, batch: &RecordBatch) -> Result<()> {
        self.batch(reduce, batch, false)
    }

    fn write_through(&mut self, reduce: u32, batch: &RecordBatch) -> Result<()> {
        self.batch(reduce, batch, true)
    }

    fn commit_blocks(&self) -> bool {
        self.output.needs_merge()
    }

    fn commit(mut self: Box<Self>) -> Result<Vec<PartitionStats>> {
        for reduce in 0..self.stats.len() {
            let reduce = partition(reduce)?;
            let header = self.header(reduce, FrameKind::End)?;
            // Twice the frame: its place in the output is charged with it.
            self.put(reduce, 4 * HEADER_BYTES, false, || {
                frame::encode(&header, &[])
            })?;
        }
        let scope = match &self.shuffle.storage {
            Storage::Memory => None,
            Storage::Disk(scope) => Some(scope),
            Storage::Managed(_, scope) => scope.as_ref(),
        };
        if let Some(scope) = scope
            && self.output.needs_merge()
        {
            // Only an order to read faster: without room for the copy the
            // segments stay as they are.
            let _ = self.output.merge(scope);
        }
        let id = self.output.id;
        // A later attempt of a committed map partition is dropped here,
        // with its file.
        lock(&self.shuffle.committed)
            .entry((id.exchange, id.stage_attempt))
            .or_default()
            .entry(id.map)
            .or_insert_with(|| {
                self.output.committed.store(true, Ordering::Release);
                Arc::clone(&self.output)
            });
        Ok(std::mem::take(&mut self.stats))
    }
}

struct LocalReader {
    output: Arc<Output>,
    reduce: u32,
    next: usize,
}

impl LocalReader {
    fn frame(&mut self) -> Result<ExchangeFrame> {
        let o = &self.output;
        let at = self.next;
        let (bytes, count) = o.frame(self.reduce, at)?.ok_or_else(|| {
            corrupt(
                o,
                self.reduce,
                "the partition ended without its end frame".to_owned(),
            )
        })?;
        if bytes.len() < HEADER_BYTES {
            return Err(corrupt(
                o,
                self.reduce,
                format!("a frame of {} bytes", bytes.len()),
            ));
        }
        let (header, body) =
            frame::decode(&bytes).map_err(|e| corrupt(o, self.reduce, e.to_string()))?;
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
            FrameKind::End if self.next == count => Ok(ExchangeFrame::End),
            FrameKind::End => Err(corrupt(
                o,
                self.reduce,
                format!("an end frame at {at} of {count}"),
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

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn io_error(operation: &str, path: &std::path::Path, e: &std::io::Error) -> KrishivError {
    KrishivSpillIoError {
        operation: operation.to_owned(),
        path: path.display().to_string(),
        reason: e.to_string(),
    }
    .into()
}

fn corrupt(o: &Output, reduce: u32, reason: String) -> KrishivError {
    KrishivSpillFileCorrupt {
        path: o.place(reduce),
        reason,
    }
    .into()
}
