// SPDX-License-Identifier: Apache-2.0
//! The overlay's spill runs (S8 design D4). An epoch may write more than a task can hold (the
//! triggered profile has the whole input in one epoch), so [`super::overlay`] moves its sorted
//! writes into runs on local disk and reads them back merged.
//!
//! A run is one spill file of sorted `(key, value)` rows (a null value is a delete) in frames of
//! about [`FRAME_BYTES`], with the first key of each frame kept in memory. Newer runs win over
//! older ones. A range delete hides the matching entries of the runs that exist when it is made
//! (`Slot::hidden`), so entries spilled later stay visible without a sequence number per entry.
//! [`FAN_IN`] runs of one level merge into one of the next, so a read opens few files.
//!
//! Runs belong to one epoch and one task attempt: a commit drops them, nothing restores them, and
//! their format is the spill file's.

use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::builder::LargeBinaryBuilder;
use arrow_array::{Array as _, ArrayRef, LargeBinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use futures::channel::oneshot;
use krishiv_memory::{Reservation, SpillError, SpillFile, SpillFrames, SpillScope};
use krishiv_types::batch::Batch;

use super::ranges::RangeSet;
use crate::backend::{Result, internal};

/// Keys and values per frame: what one point read decodes and one open run holds.
const FRAME_BYTES: usize = 64 * 1024;
/// Runs of one level that merge into one.
const FAN_IN: usize = 16;
/// A chunk of runs is at least this, so a tiny budget does not cost a blocking task per entry.
const MIN_CHUNK_BYTES: usize = 4 * 1024;

/// Work that blocks on disk.
pub type BlockingWork = Box<dyn FnOnce() + Send>;

/// Where and when an overlay spills. Clones share the scope.
#[derive(Clone)]
pub struct OverlaySpill {
    scope: SpillScope,
    reservation: Arc<dyn Fn() -> Reservation + Send + Sync>,
    run: Arc<dyn Fn(BlockingWork) + Send + Sync>,
    run_bytes: usize,
}

impl std::fmt::Debug for OverlaySpill {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OverlaySpill")
            .field("run_bytes", &self.run_bytes)
            .finish_non_exhaustive()
    }
}

impl OverlaySpill {
    /// Spills into `scope` when a flush finds at least `run_bytes` of writes held. `reservation`
    /// makes an empty reservation of the task's consumer, for the frames being read and the
    /// writers' scratch memory. `run` starts work that blocks on disk on a thread that may block
    /// (the engine's blocking pool); it must run or drop what it is given.
    #[must_use]
    pub fn new(
        scope: SpillScope,
        run_bytes: usize,
        reservation: impl Fn() -> Reservation + Send + Sync + 'static,
        run: impl Fn(BlockingWork) + Send + Sync + 'static,
    ) -> Self {
        Self {
            scope,
            reservation: Arc::new(reservation),
            run: Arc::new(run),
            run_bytes: run_bytes.max(1),
        }
    }

    /// Runs `work` on a blocking thread. Dropping the future does not stop the work, whose
    /// result (a run's file, say) is then dropped.
    async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        (self.run)(Box::new(move || {
            // The reader is gone only when its future was dropped.
            let _ = tx.send(work());
        }));
        rx.await
            .map_err(|_| internal("the blocking work of a state spill was dropped".to_owned()))
    }
}

/// One entry of a run: `None` is a delete.
pub(super) type Entry = (Bytes, Option<Bytes>);
/// Merged entries of the runs, deletes included, and where the next chunk starts.
pub(super) type RunChunk = (Vec<Entry>, Option<Bytes>);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::LargeBinary, false),
        Field::new("value", DataType::LargeBinary, true),
    ]))
}

/// A decoded frame.
#[derive(Debug, Clone)]
struct Frame {
    keys: LargeBinaryArray,
    values: LargeBinaryArray,
}

impl Frame {
    fn new(batch: &RecordBatch) -> Result<Self, SpillError> {
        let column = |i: usize| {
            batch
                .columns()
                .get(i)
                .and_then(|c| c.as_any().downcast_ref::<LargeBinaryArray>())
                .cloned()
                .ok_or_else(|| SpillError::Internal("a state spill run has other columns".into()))
        };
        Ok(Self {
            keys: column(0)?,
            values: column(1)?,
        })
    }

    fn len(&self) -> usize {
        self.keys.len()
    }

    fn value(&self, row: usize) -> Option<&[u8]> {
        (!self.values.is_null(row)).then(|| self.values.value(row))
    }

    /// The first row whose key is at least `key`.
    fn lower_bound(&self, key: &[u8]) -> usize {
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.keys.value(mid) < key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }
}

/// An open run: its file and the frame read last.
struct Open {
    frames: SpillFrames,
    last: Option<(usize, Frame)>,
}

struct Run {
    file: SpillFile,
    /// First key and offset of each frame.
    index: Vec<(Bytes, u64)>,
    last_key: Bytes,
    reservation: Arc<dyn Fn() -> Reservation + Send + Sync>,
    open: Mutex<Option<Open>>,
}

impl Run {
    fn held(&self) -> usize {
        let index: usize = self
            .index
            .iter()
            .map(|(k, _)| k.len() + size_of::<(Bytes, u64)>())
            .sum();
        index + self.last_key.len()
    }

    fn first_key(&self) -> &[u8] {
        self.index.first().map_or(&[], |(k, _)| k)
    }

    /// Frees the frame held and the file descriptor; the next read opens the run again.
    fn close(&self) {
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    fn frame(&self, i: usize) -> Result<Option<Frame>, SpillError> {
        let Some((_, offset)) = self.index.get(i) else {
            return Ok(None);
        };
        let mut guard = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let open = match &mut *guard {
            Some(o) => o,
            none => none.insert(Open {
                frames: self.file.random_reader((self.reservation)())?,
                last: None,
            }),
        };
        if let Some((at, frame)) = &open.last
            && *at == i
        {
            return Ok(Some(frame.clone()));
        }
        // The reader frees this frame's reservation when it reads the next one.
        open.last = None;
        let frame = Frame::new(open.frames.read(*offset)?.data())?;
        open.last = Some((i, frame.clone()));
        Ok(Some(frame))
    }

    /// The frame that holds `key`, if any does.
    fn frame_of(&self, key: &[u8]) -> usize {
        self.index
            .partition_point(|(first, _)| first.as_ref() <= key)
            .saturating_sub(1)
    }

    fn get(&self, key: &[u8]) -> Result<Option<Option<Bytes>>, SpillError> {
        if key < self.first_key() || key > self.last_key.as_ref() {
            return Ok(None);
        }
        let Some(frame) = self.frame(self.frame_of(key))? else {
            return Ok(None);
        };
        let row = frame.lower_bound(key);
        if row < frame.len() && frame.keys.value(row) == key {
            return Ok(Some(frame.value(row).map(Bytes::copy_from_slice)));
        }
        Ok(None)
    }
}

/// Writes sorted entries as one run.
struct RunWriter {
    writer: krishiv_memory::SpillWriter,
    schema: SchemaRef,
    keys: LargeBinaryBuilder,
    values: LargeBinaryBuilder,
    rows: usize,
    bytes: usize,
    first: Bytes,
    last: Vec<u8>,
    index: Vec<(Bytes, u64)>,
}

impl RunWriter {
    fn new(spill: &OverlaySpill) -> Result<Self, SpillError> {
        let schema = schema();
        let scratch = (spill.reservation)().for_spill_scratch();
        Ok(Self {
            writer: spill.scope.writer(Arc::clone(&schema), scratch)?,
            schema,
            keys: LargeBinaryBuilder::new(),
            values: LargeBinaryBuilder::new(),
            rows: 0,
            bytes: 0,
            first: Bytes::new(),
            last: Vec::new(),
            index: Vec::new(),
        })
    }

    fn push(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<(), SpillError> {
        let size = key.len() + value.map_or(0, <[u8]>::len);
        if self.rows > 0 && self.bytes + size > FRAME_BYTES {
            self.end_frame()?;
        }
        if self.rows == 0 {
            self.first = Bytes::copy_from_slice(key);
        }
        self.keys.append_value(key);
        self.values.append_option(value);
        self.last.clear();
        self.last.extend_from_slice(key);
        self.rows += 1;
        self.bytes += size;
        Ok(())
    }

    fn end_frame(&mut self) -> Result<(), SpillError> {
        if self.rows == 0 {
            return Ok(());
        }
        let columns: Vec<ArrayRef> =
            vec![Arc::new(self.keys.finish()), Arc::new(self.values.finish())];
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .map_err(|e| SpillError::Internal(format!("a state spill frame: {e}")))?;
        let offset = self.writer.bytes_written();
        self.writer.write(&Batch::new(batch))?;
        self.index.push((std::mem::take(&mut self.first), offset));
        self.rows = 0;
        self.bytes = 0;
        Ok(())
    }

    /// The run; `None` if nothing was pushed.
    fn finish(mut self, spill: &OverlaySpill) -> Result<Option<Run>, SpillError> {
        self.end_frame()?;
        if self.index.is_empty() {
            return Ok(None);
        }
        self.index.shrink_to_fit();
        Ok(Some(Run {
            file: self.writer.finish()?,
            index: self.index,
            last_key: Bytes::from(self.last),
            reservation: Arc::clone(&spill.reservation),
            open: Mutex::new(None),
        }))
    }
}

/// A run in the overlay's list.
#[derive(Clone)]
struct Slot {
    run: Arc<Run>,
    level: u32,
    /// Ranges deleted after the run was written.
    hidden: Arc<RangeSet>,
}

/// A position in one run's visible entries.
struct Cursor<'a> {
    slot: &'a Slot,
    at: usize,
    frame: Option<Frame>,
    row: usize,
}

impl<'a> Cursor<'a> {
    /// At the first visible entry with a key of at least `from`.
    fn seek(slot: &'a Slot, from: &[u8]) -> Result<Self, SpillError> {
        let mut c = Self {
            slot,
            at: 0,
            frame: None,
            row: 0,
        };
        c.jump(from)?;
        c.settle()?;
        Ok(c)
    }

    fn jump(&mut self, key: &[u8]) -> Result<(), SpillError> {
        let run = &self.slot.run;
        if key > run.last_key.as_ref() {
            self.frame = None;
            return Ok(());
        }
        let at = run.frame_of(key);
        if self.frame.is_none() || at != self.at {
            self.frame = None;
            self.at = at;
            self.frame = run.frame(at)?;
        }
        self.row = self.frame.as_ref().map_or(0, |f| f.lower_bound(key));
        Ok(())
    }

    /// Moves on to a visible entry: into the next frame, over hidden ranges.
    fn settle(&mut self) -> Result<(), SpillError> {
        while let Some(frame) = &self.frame {
            if self.row >= frame.len() {
                self.frame = None;
                self.at += 1;
                self.row = 0;
                self.frame = self.slot.run.frame(self.at)?;
                continue;
            }
            let slot = self.slot;
            match slot.hidden.end_of(frame.keys.value(self.row)) {
                Some(end) => self.jump(end)?,
                None => break,
            }
        }
        Ok(())
    }

    fn key(&self) -> Option<&[u8]> {
        self.frame.as_ref().map(|f| f.keys.value(self.row))
    }

    fn value(&self) -> Option<&[u8]> {
        self.frame.as_ref().and_then(|f| f.value(self.row))
    }

    fn advance(&mut self) -> Result<(), SpillError> {
        self.row += 1;
        self.settle()
    }
}

/// The merged visible entries of `slots` (oldest first) from `from` on: the newest entry of each
/// key, deletes included. `each` returns `false` to stop before the entry it was given.
fn merge(
    slots: &[Slot],
    from: &[u8],
    mut each: impl FnMut(&[u8], Option<&[u8]>) -> Result<bool, SpillError>,
) -> Result<(), SpillError> {
    let mut cursors = slots
        .iter()
        .map(|s| Cursor::seek(s, from))
        .collect::<Result<Vec<_>, _>>()?;
    // The cursors at the smallest key, the newest run's last.
    let mut at_least: Vec<usize> = Vec::with_capacity(cursors.len());
    loop {
        at_least.clear();
        let mut least: Option<&[u8]> = None;
        for (i, c) in cursors.iter().enumerate() {
            let Some(key) = c.key() else { continue };
            match least.map(|l| key.cmp(l)) {
                Some(std::cmp::Ordering::Greater) => continue,
                Some(std::cmp::Ordering::Equal) => {}
                None | Some(std::cmp::Ordering::Less) => {
                    at_least.clear();
                    least = Some(key);
                }
            }
            at_least.push(i);
        }
        let newest = at_least.last().and_then(|i| cursors.get(*i));
        let (Some(key), Some(newest)) = (least, newest) else {
            return Ok(());
        };
        if !each(key, newest.value())? {
            return Ok(());
        }
        for i in &at_least {
            if let Some(c) = cursors.get_mut(*i) {
                c.advance()?;
            }
        }
    }
}

fn scan(slots: &[Slot], from: &[u8], to: &[u8], budget: usize) -> Result<RunChunk, SpillError> {
    let (mut out, mut next, mut used) = (Vec::new(), None, 0);
    merge(slots, from, |key, value| {
        if key >= to {
            return Ok(false);
        }
        if used >= budget {
            next = Some(Bytes::copy_from_slice(key));
            return Ok(false);
        }
        used += key.len() + value.map_or(0, <[u8]>::len);
        // Copies: a slice would keep its whole frame alive.
        out.push((
            Bytes::copy_from_slice(key),
            value.map(Bytes::copy_from_slice),
        ));
        Ok(true)
    })?;
    Ok((out, next))
}

/// The runs of one overlay.
pub(super) struct Runs {
    spill: OverlaySpill,
    /// Oldest first; levels do not increase.
    slots: Vec<Slot>,
}

impl Runs {
    pub(super) fn new(spill: OverlaySpill) -> Self {
        Self {
            spill,
            slots: Vec::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.slots.len()
    }

    /// Bytes the runs keep in memory beside the frames being read, which the reservation counts.
    pub(super) fn held(&self) -> usize {
        self.slots
            .iter()
            .map(|s| s.run.held() + s.hidden.held())
            .sum()
    }

    /// Whether `points` bytes of writes are worth a run.
    pub(super) fn wants(&self, points: usize) -> bool {
        points >= self.spill.run_bytes
    }

    pub(super) fn clear(&mut self) {
        self.slots.clear();
    }

    /// Hides `[from, to)` in the runs there are now.
    pub(super) fn delete_range(&mut self, from: &[u8], to: &[u8]) {
        self.slots.retain_mut(|s| {
            if s.run.first_key() < to && from <= s.run.last_key.as_ref() {
                Arc::make_mut(&mut s.hidden).insert(from, to);
            }
            // Gone once one range covers the whole run.
            s.hidden
                .end_of(s.run.first_key())
                .is_none_or(|end| end <= s.run.last_key.as_ref())
        });
    }

    /// Writes `points` as the newest run. An error leaves the runs as they were.
    pub(super) async fn push(
        &mut self,
        points: Arc<std::collections::BTreeMap<Bytes, Option<Bytes>>>,
    ) -> Result<()> {
        // The memory is short: free the frames held for reads.
        for s in &self.slots {
            s.run.close();
        }
        let spill = self.spill.clone();
        let run = self
            .spill
            .blocking(move || {
                let mut w = RunWriter::new(&spill)?;
                for (k, v) in points.iter() {
                    w.push(k, v.as_deref())?;
                }
                // Freed before the caller hears of it, so it holds the only reference again.
                drop(points);
                w.finish(&spill)
            })
            .await??;
        if let Some(run) = run {
            self.slots.push(Slot {
                run: Arc::new(run),
                level: 0,
                hidden: Arc::default(),
            });
        }
        Ok(())
    }

    /// The first run of the newest level that has [`FAN_IN`] runs.
    fn full_level(&self) -> Option<usize> {
        let mut end = self.slots.len();
        while let Some(last) = end.checked_sub(1).and_then(|i| self.slots.get(i)) {
            let from = self.slots.partition_point(|s| s.level > last.level);
            if end - from >= FAN_IN {
                return Some(from);
            }
            end = from;
        }
        None
    }

    /// Merges runs while [`FAN_IN`] of them share a level, the oldest of the level first. Without
    /// the memory to read [`FAN_IN`] runs at once it merges fewer, down to two; without the memory
    /// for two the runs stay as they are, for a later call.
    pub(super) async fn compact(&mut self) -> Result<()> {
        let mut fan_in = FAN_IN;
        while let Some(from) = self.full_level() {
            let inputs: Vec<Slot> = self.slots.iter().skip(from).take(fan_in).cloned().collect();
            let level = inputs.first().map_or(0, |s| s.level);
            let spill = self.spill.clone();
            let merged = self
                .spill
                .blocking(move || {
                    let mut w = RunWriter::new(&spill)?;
                    let r = merge(&inputs, &[], |k, v| w.push(k, v).map(|()| true));
                    for s in &inputs {
                        s.run.close();
                    }
                    r?;
                    w.finish(&spill)
                })
                .await?;
            let run = match merged {
                Ok(run) => run,
                Err(SpillError::Memory(_)) if fan_in > 2 => {
                    fan_in /= 2;
                    continue;
                }
                Err(SpillError::Memory(_)) => return Ok(()),
                Err(e) => return Err(e.into()),
            };
            // In place of its inputs, so the runs stay oldest first and the levels in order.
            let merged = run.map(|run| Slot {
                run: Arc::new(run),
                level: level + 1,
                hidden: Arc::default(),
            });
            self.slots.splice(from..from + fan_in, merged);
        }
        Ok(())
    }

    /// What the runs know of `keys`: `None` nothing, `Some(None)` deleted.
    pub(super) async fn get(&self, keys: Vec<Bytes>) -> Result<Vec<Option<Option<Bytes>>>> {
        let slots = self.slots.clone();
        let got = self
            .spill
            .blocking(move || {
                let mut out = vec![None; keys.len()];
                // Run by run, so sorted keys read each frame once.
                for s in slots.iter().rev() {
                    for (key, out) in keys.iter().zip(&mut out) {
                        if out.is_none() && s.hidden.end_of(key).is_none() {
                            *out = s.run.get(key)?;
                        }
                    }
                }
                Ok::<_, SpillError>(out)
            })
            .await??;
        Ok(got)
    }

    /// The entries with `from <= key < to`, up to about `budget` bytes.
    pub(super) async fn scan(&self, from: Bytes, to: Bytes, budget: usize) -> Result<RunChunk> {
        let slots: Vec<Slot> = self
            .slots
            .iter()
            .filter(|s| s.run.first_key() < to.as_ref() && from <= s.run.last_key)
            .cloned()
            .collect();
        if slots.is_empty() {
            return Ok((Vec::new(), None));
        }
        let budget = budget.max(MIN_CHUNK_BYTES);
        let chunk = self
            .spill
            .blocking(move || scan(&slots, &from, &to, budget))
            .await??;
        Ok(chunk)
    }
}
