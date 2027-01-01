// SPDX-License-Identifier: Apache-2.0
//! The nested-loop join's build sink: collects the build rows, spills them
//! under memory pressure, and at finalize numbers them for the build-match
//! bitmap ([`Ready`]). The rows of drivers that ended stay spillable until
//! then (`combined.rs`).

mod combined;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_memory::{
    ConsumerHandle, Reservation, SpillFile, SpillScope, SpillSignal, SpillWriter,
};
use krishiv_types::batch::Batch;

use super::{Marks, Shared, unit_weights};
use crate::context::{QueryContext, TaskContext};
use crate::error::{Result, internal};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus};
use crate::operators::{global_ref, local_mut, owned_rows};
use crate::output_spill::{is_refusal, refused};
use crate::sync::{Event, Mutex, lock};

/// A spill writer's working memory, lent from the rows it writes: more than
/// one bounded slice needs ([`SPILL_SCRATCH`](crate::join::grace::SPILL_SCRATCH)).
const SCRATCH_BYTES: usize = 1 << 20;
const _: () = assert!(SCRATCH_BYTES >= crate::join::grace::SPILL_SCRATCH);

/// A run of build batches: in memory, or in one spill file.
enum Segment {
    Memory {
        batches: Vec<RecordBatch>,
        reservation: Reservation,
    },
    File(Arc<SpillFile>),
}

/// The bytes the in-memory segments hold.
fn held(segments: &[Segment]) -> usize {
    segments
        .iter()
        .map(|s| match s {
            Segment::Memory { reservation, .. } => reservation.size(),
            Segment::File(_) => 0,
        })
        .sum()
}

/// What the drivers that ended collected.
#[derive(Default)]
struct Collect {
    segments: Vec<Segment>,
    /// `finalize` has begun: the combined rows' hook frees nothing.
    finalizing: bool,
    /// The combined rows' hook is writing them (`finalize` waits).
    hook_writing: bool,
}

/// The build's shared state.
pub(super) struct BuildGlobal {
    collect: Mutex<Collect>,
    /// The combined rows' own consumer and spill hook (with a spill scope).
    combined: Option<combined::Combined>,
    /// The combined rows' hook finished a write.
    changed: Event,
    ready: OnceLock<Arc<Ready>>,
    /// Runs on `finalize`'s thread at each [`Unoffered`] moment.
    #[cfg(test)]
    at: Mutex<Option<AtMoment>>,
}

/// The moments of a `finalize` whose rows no hook offers for spill and whose
/// write has not begun (for tests: what another driver's round sees then).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unoffered {
    /// The rows are still the combined rows' consumer's.
    Combined,
    /// The rows are the finalizing driver's.
    Merged,
}

/// What a test runs at each [`Unoffered`] moment.
#[cfg(test)]
type AtMoment = Box<dyn FnMut(Unoffered) + Send>;

#[cfg(test)]
impl BuildGlobal {
    fn reached(&self, moment: Unoffered) {
        if let Some(f) = &mut *lock(&self.at) {
            f(moment);
        }
    }
}

/// The finalized build. Rows are numbered for [`Marks`] in the collected
/// segments' order, so `memory_bases` need not start at 0.
pub(super) struct Ready {
    /// The build batches held in memory.
    pub(super) memory: Arc<[RecordBatch]>,
    /// The first row number of each `memory` batch.
    pub(super) memory_bases: Arc<[u64]>,
    /// The spilled batches: each file with the number of its first row.
    pub(super) files: Vec<(Arc<SpillFile>, u64)>,
    /// The build-match bitmap of a join that returns build rows.
    pub(super) marks: Option<Marks>,
    /// The next `memory` batch a flushing driver emits build rows of.
    pub(super) claim: AtomicUsize,
    /// Probe drivers whose input ended, and those done with every chunk
    /// (a spilled build: the last one emits the build rows).
    pub(super) drivers: AtomicUsize,
    pub(super) finished: AtomicUsize,
    /// The local half of a split join published the bitmap (a build in
    /// memory: the first driver to flush does).
    pub(super) published: AtomicBool,
    /// What `memory` and `marks` are charged to.
    _memory: Vec<Reservation>,
}

impl Ready {
    /// Whether part of the build is on disk (a block nested loop).
    pub(super) fn spilled(&self) -> bool {
        !self.files.is_empty()
    }
}

/// The finalized build of the probe's dependency.
pub(super) fn ready(global: &GlobalState) -> Result<Arc<Ready>> {
    global_ref::<BuildGlobal>(global, "NestedLoopJoinBuild")?
        .ready
        .get()
        .cloned()
        .ok_or_else(|| internal("nested-loop probe before its build finalized".to_owned()))
}

/// Writes `batches` to a new spill file in `scope`, lending the writer's
/// working memory from `reservation`, which holds them: a full pool cannot
/// grant it afresh. Another driver's reservation (a segment combined at
/// finalize) is first re-charged to this driver's consumer, whose credit the
/// writer draws. Batches are written in slices of a bounded size, so the
/// writer's scratch stays within the loan whatever their width. On success
/// the batches' bytes are released and the file returned; on failure nothing
/// was freed and the reservation holds what it held before.
///
/// Rows fewer than a write's scratch ([`write_scratch`]) cannot fund it on a
/// full pool. With `must` (the driver's own steps: rows that go to disk
/// whatever the pool holds) the rest is reserved through arbitration first,
/// which may wait for other drivers' spills; a spill the arbitrator asked for
/// (`must` false, run by its service, which must not arbitrate) is refused
/// when the writer's scratch is, freeing nothing.
pub(super) async fn write(
    ctx: &TaskContext,
    scope: &SpillScope,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    reservation: &mut Reservation,
    must: bool,
) -> Result<SpillFile> {
    if reservation.consumer() != ctx.consumer().id() {
        reservation
            .transfer_to(ctx.consumer().consumer())
            .map_err(KrishivError::from)?;
    }
    let lent = reservation.size().min(SCRATCH_BYTES);
    let short = write_scratch(&batches).saturating_sub(lent);
    if must && short > 0 {
        // What the writer would draw itself (the spill-scratch floor
        // included), else what spilling others, or waiting for their spill
        // writes, frees; parked as grant credit, which the writer draws
        // first. Best effort: refused, the write still tries (`short` is a
        // bound, the writer may need less).
        let mut topup = ctx.consumer().reservation().for_spill_scratch();
        if topup.try_grow(short).is_err() {
            match topup.grow_without_abort(short).await {
                Ok(()) | Err(krishiv_memory::MemoryError::Exhausted { .. }) => {}
                Err(e) => return Err(KrishivError::from(e)),
            }
        }
        topup.shrink_to_credit(topup.size());
    }
    // From here until the freed credit is back in the pool, the rows count
    // as about to be released: another driver's round that cannot spill
    // waits for them instead of failing (the writer's own count ends a
    // little before `release_credit` below). Not before the top-up: two
    // drivers topping up would each wait for the other's rows.
    let _writing = ctx.consumer().consumer().spilling();
    let consumer = ctx.consumer().consumer();
    let (lent, writer) = lend(consumer, scope, schema, reservation);
    let written = match writer {
        Ok(writer) => {
            ctx.run_blocking(write_job(Arc::clone(ctx.query()), writer, batches))
                .await
        }
        Err(e) => Err(e),
    };
    settle(consumer, reservation, lent, written)
}

/// Lends a spill writer its working memory from `reservation` (held by
/// `consumer`, as its credit, which the writer draws) and opens the writer.
/// Returns the bytes lent too: [`settle`] gives them back or frees them,
/// also when the open failed.
fn lend(
    consumer: &Arc<ConsumerHandle>,
    scope: &SpillScope,
    schema: SchemaRef,
    reservation: &mut Reservation,
) -> (usize, Result<SpillWriter>) {
    let lent = reservation.size().min(SCRATCH_BYTES);
    reservation.shrink_to_credit(lent);
    // The scratch returns to credit when dropped, so a refused write can
    // always take back what was lent.
    let scratch = consumer
        .reservation()
        .for_spill_scratch()
        .releasing_to_credit();
    let writer = scope.writer(schema, scratch).map_err(KrishivError::from);
    (lent, writer)
}

/// The blocking part of a write: every batch, in slices of a bounded size.
fn write_job(
    query: Arc<QueryContext>,
    mut writer: SpillWriter,
    batches: Vec<RecordBatch>,
) -> impl FnOnce() -> Result<SpillFile> + Send + 'static {
    move || {
        for b in batches {
            query.check_cancelled()?;
            crate::join::grace::write_sliced(&mut writer, &Batch::new(b))?;
        }
        writer.finish().map_err(KrishivError::from)
    }
}

/// Ends a write that [`lend`] began: releases the rows' bytes once they are
/// in the file, or gives `reservation` back the `lent` ones.
fn settle(
    consumer: &ConsumerHandle,
    reservation: &mut Reservation,
    lent: usize,
    written: Result<SpillFile>,
) -> Result<SpillFile> {
    if written.is_ok() {
        consumer.release_credit();
        let rest = reservation.size();
        reservation.shrink(rest);
    } else {
        // Nothing was freed: the lent bytes go back, from credit only.
        let _ = reservation.try_grow(lent);
        consumer.release_credit();
    }
    written
}

/// The most scratch one write of `batches` in [`write_sliced`] slices takes:
/// [`SpillWriter::scratch_bound`](krishiv_memory::SpillWriter::scratch_bound)
/// of the largest slice it encodes (see [`SPILL_SCRATCH`], the bound for a
/// full slice).
///
/// [`write_sliced`]: crate::join::grace::write_sliced
/// [`SPILL_SCRATCH`]: crate::join::grace::SPILL_SCRATCH
fn write_scratch(batches: &[RecordBatch]) -> usize {
    use crate::join::grace::WRITE_SLICE;
    let slice = batches
        .iter()
        .map(|b| krishiv_memory::SpillWriter::frame_bytes(&Batch::new(b.clone())).min(WRITE_SLICE))
        .max()
        .unwrap_or(0);
    krishiv_memory::SpillWriter::scratch_bound(slice)
}

/// Takes every in-memory segment out of `segments` as one: their batches in
/// order and one reservation, on `consumer`, holding all their bytes (moved
/// without touching the pool). `None` when no segment is in memory.
fn merged_memory(
    consumer: &Arc<ConsumerHandle>,
    segments: &mut Vec<Segment>,
) -> Result<Option<(Vec<RecordBatch>, Reservation)>> {
    let mut merged: Option<(Vec<RecordBatch>, Reservation)> = None;
    let mut files = Vec::with_capacity(segments.len());
    for s in segments.drain(..) {
        match s {
            Segment::File(f) => files.push(Segment::File(f)),
            Segment::Memory {
                batches,
                mut reservation,
            } => {
                if reservation.consumer() != consumer.id() {
                    reservation
                        .transfer_to(consumer)
                        .map_err(KrishivError::from)?;
                }
                match &mut merged {
                    None => merged = Some((batches, reservation)),
                    Some((all, held)) => {
                        all.extend(batches);
                        held.absorb(reservation).map_err(KrishivError::from)?;
                    }
                }
            }
        }
    }
    *segments = files;
    Ok(merged)
}

pub(super) struct BuildSink(pub(super) Arc<Shared>);

struct BuildLocal {
    segments: Vec<Segment>,
    batches: Vec<RecordBatch>,
    reservation: Reservation,
    signal: Arc<SpillSignal>,
}

impl Sink for BuildSink {
    fn name(&self) -> &'static str {
        "NestedLoopJoinBuild"
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let spilling = self.0.spec.spill.is_some();
        Ok(Arc::new_cyclic(|me: &Weak<BuildGlobal>| BuildGlobal {
            collect: Mutex::new(Collect::default()),
            combined: spilling
                .then(|| combined::Combined::register(ctx, Weak::clone(me), Arc::clone(&self.0))),
            changed: Event::default(),
            ready: OnceLock::new(),
            #[cfg(test)]
            at: Mutex::new(None),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        let memory = ctx.consumer();
        Ok(Box::new(BuildLocal {
            segments: Vec::new(),
            batches: Vec::new(),
            reservation: memory.reservation(),
            signal: Arc::clone(memory.signal()),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        _global: &GlobalState,
    ) -> Result<SinkStatus> {
        if input.num_rows() == 0 {
            return Ok(SinkStatus::NeedMoreInput);
        }
        unit_weights(&input)?;
        let l = local_mut::<BuildLocal>(local, "NestedLoopJoinBuild")?;
        // A scan's morsel can be a slice of a much larger batch: held as is,
        // every driver would keep and be charged the whole buffers.
        let input = owned_rows(input)?;
        let bytes = input.data().get_array_memory_size();
        if l.reservation.try_grow(bytes).is_err() {
            return Ok(SinkStatus::NeedMemory { bytes });
        }
        l.batches.push(input.into_parts().0);
        if self.0.spec.spill.is_some() {
            l.signal.set_spillable_bytes(l.reservation.size());
        }
        Ok(SinkStatus::NeedMoreInput)
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let l = local
            .downcast::<BuildLocal>()
            .map_err(|_| internal("nested-loop build state".to_owned()))?;
        let BuildLocal {
            segments,
            batches,
            mut reservation,
            signal,
        } = *l;
        let g = global_ref::<BuildGlobal>(global, "NestedLoopJoinBuild")?;
        let mut collect = lock(&g.collect);
        collect.segments.extend(segments);
        if !batches.is_empty() {
            // This driver ends: its rows go to the combined rows' consumer,
            // whose hook any arbitration round can ask.
            if let Some(c) = &g.combined {
                reservation
                    .transfer_to(&c.consumer)
                    .map_err(KrishivError::from)?;
            }
            collect.segments.push(Segment::Memory {
                batches,
                reservation,
            });
        }
        // Offered there before they stop being offered here: a round that
        // plans in between finds them.
        if let Some(c) = &g.combined {
            c.hook.set_spillable_bytes(held(&collect.segments));
        }
        signal.set_spillable_bytes(0);
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let g = global_ref::<BuildGlobal>(global, "NestedLoopJoinBuild")?;
            let (mut segments, combined) = loop {
                let written = g.changed.listen();
                {
                    let mut collect = lock(&g.collect);
                    // The hook's file joins the segments when its write ends.
                    if !collect.hook_writing {
                        collect.finalizing = true;
                        // From here until this finalize has written the rows
                        // or decided to keep them, no hook offers them:
                        // another driver's round that cannot spill enough
                        // waits for this finalize instead of failing its
                        // request or aborting a query. First the combined
                        // rows' consumer counts as finishing, then, once the
                        // rows are this driver's, its own.
                        let combined = g.combined.as_ref().map(|c| {
                            let finishing = c.consumer.finishing();
                            c.hook.set_spillable_bytes(0);
                            finishing
                        });
                        break (std::mem::take(&mut collect.segments), combined);
                    }
                }
                written.await;
            };
            // A failed hook write lost the rows it took: the query failed,
            // and no result may be read without them.
            ctx.query().check_cancelled()?;
            #[cfg(test)]
            g.reached(Unoffered::Combined);
            // Once part of the build is on disk, so is the rest: batches kept
            // in memory would stay reserved through the whole flush phase,
            // beside every driver's chunk and spill readers. One exception:
            // rows whose write is refused on a full pool stay in memory (see
            // the refusal arm below, #1243).
            let unwritten = if segments.iter().any(|s| matches!(s, Segment::File(_))) {
                // Held until the rows are written or kept. While this driver
                // waits in a round of its own (the write's scratch) it counts
                // for nothing, so two finalizes never wait for each other.
                let finishing = ctx.consumer().consumer().finishing();
                merged_memory(ctx.consumer().consumer(), &mut segments)?
                    .map(|(batches, reservation)| (batches, reservation, finishing))
            } else {
                None
            };
            // The rows are this driver's now, or stay in memory for the
            // probe: nothing of the combined rows' consumer is about to be
            // released, and this driver may wait for memory below.
            drop(combined);
            if let Some(scope) = &self.0.spec.spill
                && let Some((batches, mut reservation, _finishing)) = unwritten
            {
                #[cfg(test)]
                g.reached(Unoffered::Merged);
                // One write of every in-memory segment: their rows together
                // lend its scratch. Written one by one, a small segment
                // cannot fund its writer on a full pool while the others,
                // which only this write frees, hold the rest.
                //
                // Refused even after arbitration (what holds the pool frees
                // nothing: another task's finalized build kept for its probe
                // phase), the rows stay in memory beside the files: they are
                // reserved already, and become the block nested loop's first
                // chunk (#1243). `write` restored their reservation.
                let schema = Arc::clone(&self.0.spec.build_schema);
                match write(ctx, scope, schema, batches.clone(), &mut reservation, true).await {
                    Ok(file) => {
                        self.0.counters.build_spills.fetch_add(1, Ordering::Relaxed);
                        segments.push(Segment::File(Arc::new(file)));
                    }
                    Err(e) if is_refusal(&e) => {
                        let held = reservation.size();
                        tracing::debug!(
                            held,
                            error = %e,
                            "nested-loop build rows kept in memory at finalize"
                        );
                        segments.push(Segment::Memory {
                            batches,
                            reservation,
                        });
                    }
                    Err(e) => return Err(e),
                }
            }
            // Numbered in segment order, which with one ordered driver is the
            // exchange order a split join's unmatched-build half replays: a
            // refused write leaves memory rows after the spilled ones.
            let mut memory = Vec::new();
            let mut memory_bases = Vec::new();
            let mut reservations = Vec::new();
            let mut files = Vec::new();
            let mut rows = 0u64;
            for s in segments {
                match s {
                    Segment::Memory {
                        batches,
                        reservation,
                    } => {
                        for batch in batches {
                            memory_bases.push(rows);
                            rows += batch.num_rows() as u64;
                            memory.push(batch);
                        }
                        reservations.push(reservation);
                    }
                    Segment::File(f) => {
                        let base = rows;
                        rows += f.num_rows();
                        files.push((f, base));
                    }
                }
            }
            let marks = if self.0.join_type().builds_preserved() {
                let mut r = ctx.consumer().reservation();
                r.grow(Marks::bytes(rows))
                    .await
                    .map_err(KrishivError::from)?;
                reservations.push(r);
                Some(Marks::new(rows))
            } else {
                None
            };
            let ready = Arc::new(Ready {
                memory: memory.into(),
                memory_bases: memory_bases.into(),
                files,
                marks,
                claim: AtomicUsize::new(0),
                drivers: AtomicUsize::new(0),
                finished: AtomicUsize::new(0),
                published: AtomicBool::new(false),
                _memory: reservations,
            });
            g.ready
                .set(ready)
                .map_err(|_| internal("a nested-loop build finalized twice".to_owned()))
        })
    }

    fn spill<'a>(
        &'a self,
        local: &'a mut LocalState,
        _target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let Some(scope) = &self.0.spec.spill else {
                return Ok(0);
            };
            let l = local_mut::<BuildLocal>(local, "NestedLoopJoinBuild")?;
            if l.batches.is_empty() {
                return Ok(0);
            }
            let freed = l.reservation.size();
            // The batches stay in the local state until the file is complete.
            let batches = l.batches.clone();
            let schema = Arc::clone(&self.0.spec.build_schema);
            let file = match write(ctx, scope, schema, batches, &mut l.reservation, false).await {
                Ok(f) => f,
                Err(e) => {
                    tracing::debug!(held = freed, error = %e, "nested-loop build spill refused");
                    return refused(e);
                }
            };
            l.batches.clear();
            l.signal.set_spillable_bytes(0);
            l.segments.push(Segment::File(Arc::new(file)));
            self.0.counters.build_spills.fetch_add(1, Ordering::Relaxed);
            Ok(freed)
        })
    }
}

#[cfg(test)]
mod tests;
