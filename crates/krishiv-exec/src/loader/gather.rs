// SPDX-License-Identifier: Apache-2.0
//! One rank's side of the loader: it reads the windows of its lanes ahead and
//! gathers the rows of each step out of them.
//!
//! One producer task walks the steps. Of every lane it holds the windows the
//! step takes rows from and, when that is one window, the next one too: two
//! windows, which is what [`super::MemoryBound`] counts. Each window is read
//! by a task of its own; its units are read side by side, at most
//! [`RankShape::decode_threads`] of them over all windows. A window keeps the
//! batches as they were read, and a step picks its rows out of them, so a row
//! is copied once here.
//!
//! What a step holds depends on the [`EpochOrder`] alone; threads and timing
//! only decide how soon it is ready. Starting at step `s` reads the windows
//! step `s` needs and nothing before them, which is all a resume is.
//!
//! Dropping [`Steps`] aborts the producer, which aborts its reads.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_select::interleave::interleave_record_batch;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use krishiv_common::error::KrishivMlLoaderInvalidArgument;
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};
use tokio::sync::{Semaphore, mpsc, oneshot};

use super::units::{LoaderUnit, UnitReader, owned_views, wrong_rows};
use super::{EpochOrder, RankShape};
use crate::error::{Result, internal};
use crate::executor::{Executor, TaskHandle, WorkloadClass, run_blocking};

/// Where a row of a step is: its batch, and its row there.
type Place = (usize, usize);

/// What `gather` holds for a row of the batch it makes, beside the batch; the
/// memory bound counts it.
pub(super) const PLACE_BYTES: u64 = size_of::<Place>() as u64;

/// The batch of one step on one rank.
#[derive(Debug)]
pub struct Step {
    /// The step in its epoch.
    pub step: u64,
    /// The rank's rows: lane by lane, in each lane's order.
    pub batch: RecordBatch,
    /// The batch's bytes in the pool; dropping it gives them back.
    pub reservation: Reservation,
}

/// Loads one rank's batches.
#[derive(Clone)]
pub struct RankLoader {
    units: Arc<[LoaderUnit]>,
    reader: Arc<dyn UnitReader>,
    executor: Arc<dyn Executor>,
    memory: Arc<ConsumerHandle>,
    lanes: Arc<[u32]>,
    decoders: Arc<Semaphore>,
    threads: usize,
    prefetch: usize,
}

impl fmt::Debug for RankLoader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RankLoader")
            .field("units", &self.units.len())
            .field("lanes", &self.lanes)
            .field("prefetch", &self.prefetch)
            .finish_non_exhaustive()
    }
}

impl RankLoader {
    /// The loader of `rank`, which serves the lanes `l` of `lanes` with
    /// `l mod shape.ranks = rank`. `units` are the plan's, in plan order.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.INVALID_ARGUMENT` for a rank outside the shape.
    pub fn new(
        units: Arc<[LoaderUnit]>,
        lanes: u32,
        rank: u32,
        shape: RankShape,
        reader: Arc<dyn UnitReader>,
        executor: Arc<dyn Executor>,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Self> {
        if rank >= shape.ranks {
            return Err(KrishivMlLoaderInvalidArgument {
                argument: "rank".to_owned(),
                reason: format!("rank {rank} of {} ranks does not exist", shape.ranks),
            }
            .into());
        }
        Ok(Self {
            units,
            reader,
            executor,
            memory: ConsumerHandle::register(pool, "ml loader", None),
            lanes: (0..lanes).filter(|l| l % shape.ranks == rank).collect(),
            decoders: Arc::new(Semaphore::new(shape.decode_threads.max(1) as usize)),
            threads: shape.decode_threads.max(1) as usize,
            prefetch: shape.prefetch_batches.max(1) as usize,
        })
    }

    /// The steps of `order` from `first` on, prepared in the background.
    #[must_use]
    pub fn steps(&self, order: Arc<EpochOrder>, first: u64) -> Steps {
        let (tx, rx) = mpsc::channel(self.prefetch);
        let end = order.steps();
        let failed = tx.clone();
        let loader = self.clone();
        let producer = self.executor.spawn(
            WorkloadClass::Batch,
            async move {
                if let Err(e) = loader.produce(&order, first, &tx).await {
                    // A receiver that is gone wants no error either.
                    let _ = failed.send(Err(e)).await;
                }
            }
            .boxed(),
        );
        Steps {
            rx,
            producer,
            next: first,
            end,
        }
    }

    async fn produce(
        &self,
        order: &Arc<EpochOrder>,
        first: u64,
        tx: &mpsc::Sender<Result<Step>>,
    ) -> Result<()> {
        let mut held: Vec<BTreeMap<usize, Slot>> =
            self.lanes.iter().map(|_| BTreeMap::new()).collect();
        for step in first..order.steps() {
            // A place in the channel first: the batches made and not handed
            // out stay within the prefetch the memory bound counts.
            let Ok(place) = tx.reserve().await else {
                return Ok(());
            };
            let mut picks = Vec::new();
            let mut taken = Vec::with_capacity(self.lanes.len());
            for (&lane, slots) in self.lanes.iter().zip(&mut held) {
                let slices = order.lane_step(lane, step);
                let mut wanted: Vec<usize> = Vec::with_capacity(2);
                for slice in &slices {
                    if !wanted.contains(&slice.window) {
                        wanted.push(slice.window);
                    }
                }
                if let [only] = wanted[..]
                    && only + 1 < order.windows(lane).len()
                {
                    wanted.push(only + 1);
                }
                slots.retain(|window, _| wanted.contains(window));
                for window in wanted {
                    slots
                        .entry(window)
                        .or_insert_with(|| self.load(order, lane, window));
                }
                taken.push(slices);
            }
            for (slices, slots) in taken.into_iter().zip(&mut held) {
                for slice in slices {
                    let slot = slots
                        .get_mut(&slice.window)
                        .ok_or_else(|| internal("a loader window was not loaded".to_owned()))?;
                    picks.push((slot.rows().await?, slice.places));
                }
            }
            // `gather` lists every row's place before it copies.
            let places: usize = picks.iter().map(|(_, places)| places.len()).sum();
            let mut scratch = self.memory.reservation();
            scratch.try_grow(places.saturating_mul(size_of::<Place>()))?;
            // Taken before the batch is built, at the mean row of its windows.
            let mut reservation = self.memory.reservation();
            reservation.try_grow(estimate(&picks))?;
            let batch = run_blocking(self.executor.as_ref(), move || {
                let _scratch = scratch;
                gather(&picks)
            })
            .await?;
            let size = batch.get_array_memory_size();
            if size > reservation.size() {
                reservation.try_grow(size - reservation.size())?;
            } else {
                reservation.shrink(reservation.size() - size);
            }
            place.send(Ok(Step {
                step,
                batch,
                reservation,
            }));
        }
        Ok(())
    }

    /// Starts reading a window.
    fn load(&self, order: &Arc<EpochOrder>, lane: u32, window: usize) -> Slot {
        let (tx, rx) = oneshot::channel();
        let (loader, order) = (self.clone(), Arc::clone(order));
        let task = self.executor.spawn(
            WorkloadClass::Batch,
            async move {
                // The producer may have ended meanwhile.
                let _ = tx.send(loader.read_window(order, lane, window).await);
            }
            .boxed(),
        );
        Slot {
            task,
            state: SlotState::Loading(rx),
        }
    }

    async fn read_window(
        &self,
        order: Arc<EpochOrder>,
        lane: u32,
        window: usize,
    ) -> Result<WindowRows> {
        let units = order
            .windows(lane)
            .get(window)
            .map(|w| w.units.clone())
            .ok_or_else(|| internal(format!("lane {lane} has no window {window}")))?;
        // As many unit reads at a time as there are decoders, in the window's order.
        let loader = self.clone();
        let read: Vec<_> = stream::iter(units)
            .map(move |unit| {
                let loader = loader.clone();
                async move { loader.read_unit(unit).await }
            })
            .buffered(self.threads)
            .try_collect()
            .await?;
        let mut rows = WindowRows {
            batches: Vec::new(),
            starts: Vec::new(),
            order: None,
            _reservations: Vec::with_capacity(read.len() + 1),
        };
        let mut start = 0_usize;
        for (batches, reservation) in read {
            for batch in batches {
                rows.starts.push(start);
                start += batch.num_rows();
                rows.batches.push(batch);
            }
            rows._reservations.push(reservation);
        }
        if order.shuffled() {
            // Taken before the permutation is built, and kept with the window.
            let mut reservation = self.memory.reservation();
            reservation.try_grow(start.saturating_mul(size_of::<u32>()))?;
            rows._reservations.push(reservation);
        }
        rows.order = run_blocking(self.executor.as_ref(), move || {
            order.row_order(lane, window)
        })
        .await?;
        Ok(rows)
    }

    /// The rows of one unit and the memory they hold.
    async fn read_unit(&self, unit: u32) -> Result<(Vec<RecordBatch>, Reservation)> {
        let unit = self
            .units
            .get(unit as usize)
            .ok_or_else(|| internal(format!("the loader plan has no unit {unit}")))?;
        let _decoder = self
            .decoders
            .acquire()
            .await
            .map_err(|e| internal(e.to_string()))?;
        let mut reservation = self.memory.reservation();
        let (mut batches, mut rows) = (Vec::new(), 0_u64);
        let mut read = self.reader.read(unit);
        while let Some(batch) = read.next().await {
            let batch = owned_views(batch?)?;
            rows += batch.num_rows() as u64;
            // More rows than planned: stop before they take memory.
            if rows > unit.size.rows {
                return Err(wrong_rows(unit, rows));
            }
            if batch.num_rows() > 0 {
                reservation.try_grow(batch.get_array_memory_size())?;
                batches.push(batch);
            }
        }
        if rows != unit.size.rows {
            return Err(wrong_rows(unit, rows));
        }
        Ok((batches, reservation))
    }
}

/// A window being read, or its rows.
struct Slot {
    task: TaskHandle,
    state: SlotState,
}

enum SlotState {
    Loading(oneshot::Receiver<Result<WindowRows>>),
    Ready(Arc<WindowRows>),
}

impl Slot {
    async fn rows(&mut self) -> Result<Arc<WindowRows>> {
        match &mut self.state {
            SlotState::Ready(rows) => Ok(Arc::clone(rows)),
            SlotState::Loading(rx) => {
                let rows = Arc::new(
                    rx.await
                        .map_err(|_| internal("a loader read stopped early".to_owned()))??,
                );
                self.state = SlotState::Ready(Arc::clone(&rows));
                Ok(rows)
            }
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The rows of a window as they were read.
struct WindowRows {
    batches: Vec<RecordBatch>,
    /// The first row of each batch, counted over the window.
    starts: Vec<usize>,
    /// The row at each place; `None` when places are rows.
    order: Option<Vec<u32>>,
    /// The memory of the batches and `order`, given back with them.
    _reservations: Vec<Reservation>,
}

/// The bytes the rows of `picks` take, at the mean row of each window.
fn estimate(picks: &[(Arc<WindowRows>, std::ops::Range<u32>)]) -> usize {
    picks
        .iter()
        .map(|(window, places)| {
            let rows: usize = window.batches.iter().map(RecordBatch::num_rows).sum();
            let bytes: usize = window
                .batches
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum();
            bytes.saturating_mul(places.len()) / rows.max(1)
        })
        .sum()
}

/// Picks the rows of a step.
fn gather(picks: &[(Arc<WindowRows>, std::ops::Range<u32>)]) -> Result<RecordBatch> {
    let mut sources: Vec<&RecordBatch> = Vec::new();
    // Its exact size: a list that grows would hold more than was reserved.
    let places: usize = picks.iter().map(|(_, places)| places.len()).sum();
    let mut rows: Vec<Place> = Vec::with_capacity(places);
    for (window, places) in picks {
        let base = sources.len();
        sources.extend(&window.batches);
        for place in places.clone() {
            let row = match &window.order {
                None => place,
                Some(order) => *order
                    .get(place as usize)
                    .ok_or_else(|| internal(format!("a loader window has no place {place}")))?,
            } as usize;
            // Batches are never empty, so the starts strictly increase.
            let batch = window.starts.partition_point(|&s| s <= row) - 1;
            rows.push((base + batch, row - window.starts[batch]));
        }
    }
    let batch = interleave_record_batch(&sources, &rows).map_err(|e| internal(e.to_string()))?;
    owned_views(batch)
}

/// The steps of one epoch on one rank, in order.
#[derive(Debug)]
pub struct Steps {
    rx: mpsc::Receiver<Result<Step>>,
    producer: TaskHandle,
    next: u64,
    end: u64,
}

impl Steps {
    /// The next step; `None` after the epoch's last one, or after an error.
    ///
    /// # Errors
    /// The error that stopped the loader.
    pub async fn next(&mut self) -> Result<Option<Step>> {
        if self.next >= self.end {
            return Ok(None);
        }
        match self.rx.recv().await {
            Some(Ok(step)) => {
                self.next = step.step + 1;
                Ok(Some(step))
            }
            Some(Err(e)) => {
                self.next = self.end;
                Err(e)
            }
            None => {
                self.next = self.end;
                Err(internal(
                    "the loader stopped before its epoch's end".to_owned(),
                ))
            }
        }
    }
}

impl Drop for Steps {
    fn drop(&mut self) {
        self.producer.abort();
    }
}
