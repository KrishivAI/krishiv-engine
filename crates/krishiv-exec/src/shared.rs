// SPDX-License-Identifier: Apache-2.0
//! The rows of a shared plan (P2-T198, design §3.4): a subplan run once per
//! query, kept in a list, and read in full by each [`PhysNode::SharedRead`]
//! (crate::physical::PhysNode::SharedRead).
//!
//! [`SharedSink`] ends the shared plan's pipeline. Each driver collects its
//! batches in memory (charged to its own consumer, spillable: a spill writes
//! them to a file of the driver's) and `combine` hands the pieces to the
//! global state in the order the drivers finish (a sink that keeps source
//! order, `Sink::combine_unordered`, is sorted by driver partition at
//! `finalize` instead). When the body is ordered
//! (it ends in a sort), the pipeline runs with one driver, so the list keeps
//! the producer's order.
//!
//! `finalize` publishes the list as an [`Output`], a memory consumer of its
//! own whose spill hook ([`OutputSpill`]) writes **every** batch still in
//! memory to files and frees it: with several full readers no batch can be
//! dropped because one reader passed it (this differs from the "part no
//! reader has claimed" of a sort's output). Each reader ([`SharedSource`])
//! has its own cursor over the segments and, for a segment on disk, its own
//! [`SpillReader`] charged to the reader. A batch a reader holds stays alive
//! through its `Arc` when the segment it came from is spilled. A driver
//! claims a run of batches in memory at a time, so it can hold up to
//! [`MAX_RUN`] batches and about [`RUN_BYTES`] (or one batch, when one is
//! larger) that a spill of the segment reports freed: that is what a reader's
//! drivers keep outside the pool, about `drivers x RUN_BYTES` a reader plus
//! the batch each has in flight. "About": a run is sized by the segment's
//! average batch, so a segment of uneven batches, or one whose reservation a
//! spill is lowering while it writes, can give a longer run.
//!
//! The coordinator keeps the sink's finalized state and drops it when the
//! last reading pipeline ended (or the query failed), which drops the list,
//! its memory and its files.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_memory::{
    ConsumerHandle, Reservation, SpillFile, SpillReader, SpillScope, SpillSignal,
};
use krishiv_types::batch::Batch;

use crate::context::{QueryContext, TaskContext};
use crate::error::{Result, internal};
use crate::executor::{Executor, run_blocking};
use crate::morsel::{Lane, MorselCursor};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus, Source};
use crate::operators::{global_ref, local_mut, owned_rows};
use crate::output_spill::{OutputSpill, SpillUnread, is_refusal, refused};
use crate::sync::{Mutex, lock};

/// What a spill writer is lent from the memory it frees.
const SCRATCH_BYTES: usize = 1 << 20;

/// Times a spill read that the pool refused waits for memory and repeats.
const READ_RETRIES: usize = 64;

/// A run of batches of the list: in memory, or in one spill file (in the
/// same order).
enum Segment {
    Memory {
        batches: Vec<Batch>,
        /// The memory the batches are charged to.
        reservation: Reservation,
    },
    File(Arc<SpillFile>),
}

impl Segment {
    fn len(&self) -> u64 {
        match self {
            Self::Memory { batches, .. } => batches.len() as u64,
            Self::File(f) => f.num_batches(),
        }
    }
}

/// The rows of a finalized shared plan's list held in memory; `None` before
/// it finalized or when a part of it is on disk (tests count results).
#[cfg(test)]
pub(crate) fn memory_rows(state: &GlobalState) -> Option<usize> {
    let sink = state.downcast_ref::<SinkGlobal>()?;
    let output = sink.done.get()?;
    let segments = lock(&output.state);
    segments.iter().try_fold(0, |n, s| match s {
        Segment::Memory { batches, .. } => {
            Some(n + batches.iter().map(Batch::num_rows).sum::<usize>())
        }
        Segment::File(_) => None,
    })
}

/// The batches of a finalized shared plan's list held in memory, in order;
/// `None` before it finalized or when a part of it is on disk (tests read
/// results).
#[cfg(test)]
pub(crate) fn memory_batches(state: &GlobalState) -> Option<Vec<Batch>> {
    let sink = state.downcast_ref::<SinkGlobal>()?;
    let output = sink.done.get()?;
    let segments = lock(&output.state);
    let mut out = Vec::new();
    for s in segments.iter() {
        match s {
            Segment::Memory { batches, .. } => out.extend(batches.iter().cloned()),
            Segment::File(_) => return None,
        }
    }
    Some(out)
}

/// What one driver collected: spilled segments first, then the batches in
/// memory.
struct SinkLocal {
    /// The driver's partition id: where its pieces go in the list.
    partition: u32,
    segments: Vec<Segment>,
    batches: Vec<Batch>,
    reservation: Reservation,
    signal: Arc<SpillSignal>,
}

/// The sink side's global state: the segments of every driver, each with its
/// driver's partition id, and the published list once finalized.
pub(crate) struct SinkGlobal {
    parts: Mutex<Vec<(u32, Segment)>>,
    done: std::sync::OnceLock<Arc<Output>>,
}

/// The list of a finalized shared plan.
pub(crate) struct Output {
    state: Mutex<Vec<Segment>>,
    schema: SchemaRef,
    /// The hook and consumer of the list, and where a spill writes (with a
    /// spill scope only).
    spill: Option<(Arc<OutputSpill>, Arc<ConsumerHandle>, SpillScope)>,
    executor: Arc<dyn Executor>,
    query: Arc<QueryContext>,
    /// Where an [`append`](Output::append) takes its memory (a list that is
    /// written after it was made; none for a finalized shared plan).
    owner: Option<Arc<ConsumerHandle>>,
    /// Read by one driver, in order: a recursive CTE's small working table,
    /// which Spark makes a `LocalRelation` (one partition).
    one_reader: AtomicBool,
}

impl Output {
    /// An empty list whose batches are appended one run at a time, in
    /// memory under a consumer of its own and spilled to `scope` under
    /// pressure (without a scope the list stays in memory and a full pool
    /// is an error). Used for the rounds of a recursive CTE.
    pub(crate) fn open(
        query: &Arc<QueryContext>,
        executor: &Arc<dyn Executor>,
        op: crate::context::OperatorId,
        schema: SchemaRef,
        scope: Option<SpillScope>,
        name: &str,
    ) -> Arc<Self> {
        let (spill, owner) = match scope {
            Some(scope) => {
                let (hook, consumer) = OutputSpill::register_for(query, executor, op, name);
                (Some((hook, Arc::clone(&consumer), scope)), consumer)
            }
            None => (
                None,
                ConsumerHandle::register_counted(
                    Arc::clone(query.pool()),
                    name,
                    None,
                    query.spill_stats(op),
                ),
            ),
        };
        let out = Arc::new(Self {
            state: Mutex::new(Vec::new()),
            schema,
            spill,
            executor: Arc::clone(executor),
            query: Arc::clone(query),
            owner: Some(owner),
            one_reader: AtomicBool::new(false),
        });
        if let Some((hook, _, _)) = &out.spill {
            let weak: Weak<dyn SpillUnread> = Arc::downgrade(&out) as Weak<Output>;
            hook.attach(weak);
        }
        out
    }

    /// Appends `batches` as one run (spilled to one file together). A full
    /// pool first spills this list's own memory.
    ///
    /// # Errors
    /// The pool refuses the memory and nothing in memory can be spilled; a
    /// failed spill write.
    pub(crate) async fn append(self: &Arc<Self>, batches: Vec<Batch>) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let owner = self
            .owner
            .as_ref()
            .ok_or_else(|| internal("a finalized list was appended to".to_owned()))?;
        let bytes: usize = batches
            .iter()
            .map(|b| b.data().get_array_memory_size())
            .sum();
        let mut reservation = owner.reservation();
        while let Err(e) = reservation.try_grow(bytes) {
            let freed = if self.spill.is_some() {
                Arc::clone(self).spill_unread(usize::MAX).await?
            } else {
                0
            };
            if freed == 0 {
                // Nothing of this list is left to spill: arbitrate, so
                // other consumers (the previous round's list, still read
                // by the loop) release memory before the append fails.
                drop(e);
                reservation.grow(bytes).await.map_err(KrishivError::from)?;
                break;
            }
        }
        lock(&self.state).push(Segment::Memory {
            batches,
            reservation,
        });
        if let Some((hook, _, _)) = &self.spill {
            hook.set_spillable_bytes(self.memory_bytes());
        }
        Ok(())
    }

    /// Has every reader read the list on one driver, in order.
    pub(crate) fn read_by_one_driver(&self) {
        self.one_reader.store(true, Ordering::Relaxed);
    }

    fn batches(&self) -> u64 {
        lock(&self.state).iter().map(Segment::len).sum()
    }

    /// Where the batch `idx` of segment `seg` is; in memory, it and the
    /// batches after it in the segment, `run(left, bytes)` of them in all,
    /// where `left` counts the batches from `idx` to the segment's end and
    /// `bytes` is the segment's average batch size.
    fn at(&self, seg: usize, idx: u64, run: impl FnOnce(u64, usize) -> usize) -> Place {
        match lock(&self.state).get(seg) {
            None => Place::End,
            Some(s) if idx >= s.len() => Place::NextSegment,
            Some(Segment::Memory {
                batches,
                reservation,
            }) => {
                let Ok(i) = usize::try_from(idx) else {
                    return Place::NextSegment;
                };
                let average = reservation.size() / batches.len().max(1);
                let n = run(batches.len().saturating_sub(i) as u64, average).max(1);
                let taken: Vec<Batch> = batches.iter().skip(i).take(n).cloned().collect();
                if taken.is_empty() {
                    Place::NextSegment
                } else {
                    Place::Memory(taken)
                }
            }
            Some(Segment::File(f)) => Place::File(Arc::clone(f)),
        }
    }

    fn memory_bytes(&self) -> usize {
        lock(&self.state)
            .iter()
            .map(|s| match s {
                Segment::Memory { reservation, .. } => reservation.size(),
                Segment::File(_) => 0,
            })
            .sum()
    }
}

enum Place {
    /// One batch or more, in order.
    Memory(Vec<Batch>),
    File(Arc<SpillFile>),
    NextSegment,
    End,
}

impl SpillUnread for Output {
    fn spill_unread(self: Arc<Self>, _target: usize) -> BoxFuture<'static, Result<usize>> {
        Box::pin(async move {
            let Some((hook, consumer, scope)) = &self.spill else {
                return Ok(0);
            };
            // The batches in memory, by segment. A reader that holds one
            // keeps it alive; readers keep reading the old segment until
            // the file replaces it below.
            let work: Vec<(usize, Vec<Batch>)> = lock(&self.state)
                .iter()
                .enumerate()
                .filter_map(|(i, s)| match s {
                    Segment::Memory { batches, .. } if !batches.is_empty() => {
                        Some((i, batches.clone()))
                    }
                    _ => None,
                })
                .collect();
            if work.is_empty() {
                hook.set_spillable_bytes(0);
                return Ok(0);
            }
            // Until the written segments' memory is back in the pool, it counts
            // as about to be released, so another driver's round that cannot
            // spill waits for it instead of failing. No arbitration inside: the
            // writers' scratch is a sync grow, the writes run on the blocking
            // pool.
            let _writing = consumer.spilling();
            // Working memory for the writers, lent from the first segment in memory (grant credit).
            let lent = lock(&self.state)
                .iter_mut()
                .find_map(|s| match s {
                    Segment::Memory { reservation, .. } => {
                        let lent = reservation.size().min(SCRATCH_BYTES);
                        reservation.shrink_to_credit(lent);
                        Some(lent)
                    }
                    Segment::File(_) => None,
                })
                .unwrap_or(0);
            let written = match self.write_segments(scope, consumer, work).await {
                Ok(Some(w)) => {
                    consumer.release_credit();
                    w
                }
                other => {
                    // Nothing was replaced: the lent bytes go back to the segment they came from.
                    for s in lock(&self.state).iter_mut() {
                        if let Segment::Memory { reservation, .. } = s {
                            let _ = reservation.try_grow(lent);
                            break;
                        }
                    }
                    consumer.release_credit();
                    hook.set_spillable_bytes(self.memory_bytes());
                    return match other {
                        Err(e) => refused(e),
                        _ => Ok(0),
                    };
                }
            };
            let mut freed = lent;
            {
                let mut segments = lock(&self.state);
                for (i, file) in written {
                    if let Some(slot) = segments.get_mut(i) {
                        if let Segment::Memory { reservation, .. } = slot {
                            freed += reservation.size();
                        }
                        // Drops the batches and their reservation.
                        *slot = Segment::File(file);
                    }
                }
            }
            hook.set_spillable_bytes(self.memory_bytes());
            Ok(freed)
        })
    }
}

impl Output {
    /// Writes each `(segment, batches)` to a file of its own; `None` when the pool refused a writer its working
    /// memory (nothing was written).
    async fn write_segments(
        &self,
        scope: &SpillScope,
        consumer: &Arc<ConsumerHandle>,
        work: Vec<(usize, Vec<Batch>)>,
    ) -> Result<Option<Vec<(usize, Arc<SpillFile>)>>> {
        let mut written = Vec::with_capacity(work.len());
        for (i, batches) in work {
            // Back to credit when dropped, so a refused write can return what was lent.
            let scratch = consumer
                .reservation()
                .for_spill_scratch()
                .releasing_to_credit();
            let writer = match scope.writer(Arc::clone(&self.schema), scratch) {
                Ok(w) => w,
                Err(e) => return refused(KrishivError::from(e)).map(|_| None),
            };
            let query = Arc::clone(&self.query);
            let guard = self.query.blocking_started();
            let file = run_blocking(&*self.executor, move || {
                let mut writer = writer;
                for b in &batches {
                    query.check_cancelled()?;
                    writer.write(b).map_err(KrishivError::from)?;
                }
                let file = writer.finish().map_err(KrishivError::from)?;
                Ok((file, guard))
            })
            .await?
            .0;
            written.push((i, Arc::new(file)));
        }
        Ok(Some(written))
    }
}

/// The sink ending a shared plan's pipeline.
pub(crate) struct SharedSink {
    schema: SchemaRef,
    scope: Option<SpillScope>,
}

impl SharedSink {
    /// A sink for rows of `schema`; `scope` is where spilled batches go
    /// (without one the list stays in memory).
    pub(crate) fn new(schema: SchemaRef, scope: Option<SpillScope>) -> Arc<Self> {
        Arc::new(Self { schema, scope })
    }

    /// Whether a part added by [`Self::add_spilled_part`] is written out
    /// (the sink has a spill scope) rather than waited for.
    pub(crate) fn spills(&self) -> bool {
        self.scope.is_some()
    }

    /// Adds `batches`, charged to `reservation`, after the parts the driver of
    /// `partition` added so far: what a `PythonEval` finishes once its drivers
    /// have combined.
    /// Call before `finalize`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a state of another sink.
    pub(crate) fn add_part(
        &self,
        global: &GlobalState,
        partition: u32,
        batches: Vec<Batch>,
        reservation: Reservation,
    ) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let g = global_ref::<SinkGlobal>(global, "SharedSink")?;
        let part = Segment::Memory {
            batches,
            reservation,
        };
        lock(&g.parts).push((partition, part));
        Ok(())
    }

    /// Adds `batches` as [`Self::add_part`] does when the pool has no
    /// memory for them: written to a spill file (the writer's working
    /// memory from the spill scratch reserve); without a spill scope,
    /// after waiting for the memory. Call before `finalize`.
    ///
    /// # Errors
    /// A failed write, the memory refused, or a cancel.
    pub(crate) async fn add_spilled_part(
        &self,
        global: &GlobalState,
        partition: u32,
        batches: Vec<Batch>,
        ctx: &TaskContext,
    ) -> Result<()> {
        let Some(scope) = &self.scope else {
            let bytes = batches
                .iter()
                .map(|b| b.data().get_array_memory_size())
                .sum();
            let mut reservation = ctx.consumer().reservation();
            reservation.grow(bytes).await.map_err(KrishivError::from)?;
            return self.add_part(global, partition, batches, reservation);
        };
        if batches.is_empty() {
            return Ok(());
        }
        let g = global_ref::<SinkGlobal>(global, "SharedSink")?;
        let scratch = ctx.consumer().reservation().for_spill_scratch();
        let writer = scope
            .writer(Arc::clone(&self.schema), scratch)
            .map_err(KrishivError::from)?;
        let query = Arc::clone(ctx.query());
        let file = ctx
            .run_blocking(move || {
                let mut writer = writer;
                for b in &batches {
                    query.check_cancelled()?;
                    writer.write(b).map_err(KrishivError::from)?;
                }
                writer.finish().map_err(KrishivError::from)
            })
            .await?;
        lock(&g.parts).push((partition, Segment::File(Arc::new(file))));
        Ok(())
    }
}

impl Sink for SharedSink {
    fn global_state(&self, _ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(SinkGlobal {
            parts: Mutex::new(Vec::new()),
            done: std::sync::OnceLock::new(),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        let memory = ctx.consumer();
        Ok(Box::new(SinkLocal {
            partition: ctx.partition(),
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
        let l = local_mut::<SinkLocal>(local, "SharedSink")?;
        // A scan's morsel can be a slice of a much larger batch: kept as is,
        // every segment would hold and be charged the whole buffers.
        // The split tag belongs to the pipeline that produced the batch: every reader numbers the
        // batches it reads itself, so a stored batch carries none.
        let input = owned_rows(input)?.with_split(None);
        let bytes = input.data().get_array_memory_size();
        if l.reservation.try_grow(bytes).is_err() {
            return Ok(SinkStatus::NeedMemory { bytes });
        }
        l.batches.push(input);
        if self.scope.is_some() {
            l.signal.set_spillable_bytes(l.reservation.size());
        }
        Ok(SinkStatus::NeedMoreInput)
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let g = global_ref::<SinkGlobal>(global, "SharedSink")?;
        let l = local
            .downcast::<SinkLocal>()
            .map_err(|_| internal("wrong local state for SharedSink".to_owned()))?;
        let SinkLocal {
            partition,
            segments,
            batches,
            reservation,
            ..
        } = *l;
        let mut parts = lock(&g.parts);
        parts.extend(segments.into_iter().map(|s| (partition, s)));
        if !batches.is_empty() {
            let rest = Segment::Memory {
                batches,
                reservation,
            };
            parts.push((partition, rest));
        }
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let g = global_ref::<SinkGlobal>(global, "SharedSink")?;
            let mut parts = std::mem::take(&mut *lock(&g.parts));
            // In driver-partition order, whatever order the drivers combined
            // in; stable, so each driver's pieces keep theirs.
            parts.sort_by_key(|(partition, _)| *partition);
            let mut segments: Vec<Segment> = parts.into_iter().map(|(_, s)| s).collect();
            let spill = match &self.scope {
                Some(scope) => {
                    // The list gets a consumer of its own: charged to the
                    // finalizing driver's it could not be spilled once that
                    // driver ended.
                    let (hook, consumer) = OutputSpill::register(ctx, "SharedPlan output");
                    for s in &mut segments {
                        if let Segment::Memory { reservation, .. } = s {
                            reservation
                                .transfer_to(&consumer)
                                .map_err(KrishivError::from)?;
                        }
                    }
                    Some((hook, consumer, scope.clone()))
                }
                None => None,
            };
            let out = Arc::new(Output {
                state: Mutex::new(segments),
                schema: Arc::clone(&self.schema),
                spill,
                executor: Arc::clone(ctx.executor()),
                query: Arc::clone(ctx.query()),
                owner: None,
                one_reader: AtomicBool::new(false),
            });
            if let Some((hook, _, _)) = &out.spill {
                let weak: Weak<dyn SpillUnread> = Arc::downgrade(&out) as Weak<Output>;
                hook.attach(weak);
                hook.set_spillable_bytes(out.memory_bytes());
            }
            g.done
                .set(out)
                .map_err(|_| internal("a shared plan finalized twice".to_owned()))
        })
    }

    fn spill<'a>(
        &'a self,
        local: &'a mut LocalState,
        _target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let Some(scope) = &self.scope else {
                return Ok(0);
            };
            let l = local_mut::<SinkLocal>(local, "SharedSink")?;
            if l.batches.is_empty() {
                return Ok(0);
            }
            // Until the batches are freed below, they count as about to be released, so another driver's
            // round that cannot spill waits for them instead of failing. No arbitration inside.
            let _writing = ctx.consumer().consumer().spilling();
            // The writer's working memory is lent from the batches' own reservation (as grant credit, so no
            // other consumer takes it meanwhile): a full pool cannot grant it afresh.
            let lent = l.reservation.size().min(SCRATCH_BYTES);
            l.reservation.shrink_to_credit(lent);
            // Back to credit when dropped, so a refused write can return what was lent.
            let scratch = ctx
                .consumer()
                .reservation()
                .for_spill_scratch()
                .releasing_to_credit();
            let restore = |l: &mut SinkLocal| {
                // Nothing was written: the lent bytes go back to the batches' reservation.
                let _ = l.reservation.try_grow(lent);
                ctx.consumer().consumer().release_credit();
            };
            let writer = match scope.writer(Arc::clone(&self.schema), scratch) {
                Ok(w) => w,
                Err(e) => {
                    restore(l);
                    return refused(KrishivError::from(e));
                }
            };
            // The batches stay in the local state until the file is complete.
            let batches = l.batches.clone();
            let query = Arc::clone(ctx.query());
            let written = ctx
                .run_blocking(move || {
                    let mut writer = writer;
                    for b in &batches {
                        query.check_cancelled()?;
                        writer.write(b).map_err(KrishivError::from)?;
                    }
                    writer.finish().map_err(KrishivError::from)
                })
                .await;
            let written = match written {
                Ok(file) => {
                    ctx.consumer().consumer().release_credit();
                    file
                }
                Err(e) => {
                    restore(l);
                    return refused(e);
                }
            };
            l.batches.clear();
            let freed = l.reservation.size() + lent;
            let rest = l.reservation.size();
            l.reservation.shrink(rest);
            l.signal.set_spillable_bytes(0);
            l.segments.push(Segment::File(Arc::new(written)));
            Ok(freed)
        })
    }
}

/// One `SharedRead`: reads every batch of the list.
pub(crate) struct SharedSource {
    schema: SchemaRef,
    /// The list's order shows (a Python node's output): the reader reports
    /// positions, and splits into lanes a segment at a time.
    ordered: bool,
    /// The list read when it is not a finalized shared plan's.
    fixed: Option<Arc<Output>>,
}

impl SharedSource {
    /// A reader of the list `output` (the previous round of a recursive
    /// CTE), which must not be appended to any more.
    pub(crate) fn over(output: Arc<Output>) -> Arc<Self> {
        Arc::new(Self {
            schema: Arc::clone(&output.schema),
            ordered: false,
            fixed: Some(output),
        })
    }

    /// A reader of rows of `schema` (the shared plan's, in its own order).
    pub(crate) fn new(schema: SchemaRef) -> Arc<Self> {
        Arc::new(Self {
            schema,
            ordered: false,
            fixed: None,
        })
    }

    /// As [`new`](Self::new), keeping the list's order: the rows a Python
    /// node made, which Spark returns in the order of their partitions.
    pub(crate) fn ordered(schema: SchemaRef) -> Arc<Self> {
        Arc::new(Self {
            schema,
            ordered: true,
            fixed: None,
        })
    }
}

/// One reader's global state: its cursor over the list.
///
/// The cursor is a plain mutex held only to claim a batch, never across an
/// await: a batch in memory is taken without waiting. A fair async lock here
/// handed the cursor to a driver still waiting for a worker thread, and
/// every other driver queued behind it (TPC-DS q14: 12 drivers of one read
/// waited 4.2 s in total for 8.6M rows already in memory). A segment on disk
/// is read in order, one driver at a time, under `file_gate`.
struct ReaderGlobal {
    output: Arc<Output>,
    cursor: Mutex<Cursor>,
    file_gate: tokio::sync::Mutex<()>,
    batches: u64,
    /// The list's segments, for the lanes of an ordered reader.
    segments: MorselCursor,
    /// The drivers reading: a claim in memory takes a run of batches sized
    /// so every driver still gets some of the segment's rest. A sizing hint
    /// only: it counts the local states made and never goes down.
    drivers: AtomicUsize,
}

/// The most in-memory batches one claim takes: claiming each alone, the
/// readers of one list (TPC-DS q28: six of twelve drivers each, 7,032
/// batches) spin on the cursor and list locks.
const MAX_RUN: u64 = 16;

/// The most bytes one claim takes (by the segment's average batch size):
/// the batches a driver queues stay alive when the segment is spilled, but
/// the spill reports them freed. 2 MiB keeps q28's 283-row batches at
/// [`MAX_RUN`].
const RUN_BYTES: usize = 2 << 20;

/// The batches a claim takes from the `left` of a segment in memory with
/// `drivers` reading and batches of `batch_bytes` on average: half of an
/// even share, at least 1, at most [`MAX_RUN`] and [`RUN_BYTES`].
fn run_length(left: u64, drivers: usize, batch_bytes: usize) -> usize {
    let share = left / (2 * drivers.max(1) as u64);
    let by_bytes = u64::try_from(RUN_BYTES / batch_bytes.max(1)).unwrap_or(MAX_RUN);
    usize::try_from(share.clamp(1, MAX_RUN.min(by_bytes.max(1)))).unwrap_or(1)
}

/// One driver of a reader.
struct ReaderLocal {
    consumer: Arc<ConsumerHandle>,
    /// Batches claimed in memory and not yet returned, in order.
    queue: VecDeque<Batch>,
    /// Where the last claim came from ([`Source::position`]).
    position: Option<u64>,
    /// A logical partition of an ordered reader: its lane, the segments it
    /// claimed and where it is in the last one.
    lane: Option<Lane>,
    taken: usize,
    own: Option<Cursor>,
}

struct Cursor {
    segment: usize,
    index: u64,
    /// The batches claimed before this place (the shared cursor's).
    claimed: u64,
    /// The reader of a segment on disk, positioned at `index`.
    file: Option<SpillReader>,
}

impl Source for SharedSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let output =
            if let Some(fixed) = &self.fixed {
                Arc::clone(fixed)
            } else {
                let mut state = ctx.dependency().cloned().ok_or_else(|| {
                    internal("a shared plan was read before it was built".to_owned())
                })?;
                if !state.is::<SinkGlobal>() {
                    // A `PythonEval`, a Python relation node or an `AiEval`
                    // keeps its rows in a shared plan's list.
                    state = match crate::python_relation::sink::store_state(&state)
                        .or_else(|| crate::ai_eval::store_state(&state))
                    {
                        Some(store) => store,
                        None => crate::python_eval::store_state(&state)?,
                    };
                }
                let sink = global_ref::<SinkGlobal>(&state, "SharedSource")?;
                sink.done.get().cloned().ok_or_else(|| {
                    internal("a shared plan was read before it finalized".to_owned())
                })?
            };
        let batches = output.batches();
        let segments = MorselCursor::new(lock(&output.state).len(), None);
        Ok(Arc::new(ReaderGlobal {
            output,
            segments,
            cursor: Mutex::new(Cursor {
                segment: 0,
                index: 0,
                claimed: 0,
                file: None,
            }),
            file_gate: tokio::sync::Mutex::new(()),
            batches,
            drivers: AtomicUsize::new(0),
        }))
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        global_ref::<ReaderGlobal>(global, "SharedSource").map_or(1, |g| {
            if g.output.one_reader.load(Ordering::Relaxed) {
                return 1;
            }
            usize::try_from(g.batches).unwrap_or(usize::MAX).max(1)
        })
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        global_ref::<ReaderGlobal>(global, "SharedSource")?
            .drivers
            .fetch_add(1, Ordering::Relaxed);
        // A spill file this driver opens is read through the driver's own consumer.
        Ok(Box::new(ReaderLocal {
            consumer: Arc::clone(ctx.consumer().consumer()),
            queue: VecDeque::new(),
            position: None,
            lane: ctx.lane().filter(|_| self.ordered),
            taken: 0,
            own: None,
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            let g = global_ref::<ReaderGlobal>(global, "SharedSource")?;
            let local = local_mut::<ReaderLocal>(local, "SharedSource")?;
            if let Some(b) = local.queue.pop_front() {
                return Ok(Some(b));
            }
            if local.lane.is_some() {
                return g.next_of_lane(local).await;
            }
            let consumer = Arc::clone(&local.consumer);
            let drivers = g.drivers.load(Ordering::Relaxed);
            // Holds the file gate once a batch on disk was met.
            let mut gate = None;
            loop {
                g.output.query.check_cancelled()?;
                let claimed = {
                    let mut c = lock(&g.cursor);
                    match g.output.at(c.segment, c.index, |left, bytes| {
                        run_length(left, drivers, bytes)
                    }) {
                        Place::End => return Ok(None),
                        Place::NextSegment => {
                            c.segment += 1;
                            c.index = 0;
                            c.file = None;
                            continue;
                        }
                        Place::Memory(run) => {
                            c.index += run.len() as u64;
                            local.position = Some(c.claimed);
                            c.claimed += run.len() as u64;
                            let mut run = VecDeque::from(run);
                            let first = run.pop_front();
                            local.queue = run;
                            return Ok(first);
                        }
                        // No driver moves the cursor past a batch on disk
                        // without the gate, so the place is looked at again
                        // once it is held.
                        Place::File(_) if gate.is_none() => None,
                        Place::File(file) => Some((file, c.index, c.file.take())),
                    }
                };
                let Some((file, want, reader)) = claimed else {
                    gate = Some(g.file_gate.lock().await);
                    continue;
                };
                let (batch, reader) = g.read_file(file, want, reader, &consumer).await?;
                {
                    let mut c = lock(&g.cursor);
                    c.index += 1;
                    local.position = Some(c.claimed);
                    c.claimed += 1;
                    c.file = Some(reader);
                }
                return batch.map(Some).ok_or_else(ended_early);
            }
        })
    }

    fn reports_positions(&self) -> bool {
        self.ordered
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        local.downcast_ref::<ReaderLocal>().and_then(|l| l.position)
    }

    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        let g = global.downcast_ref::<ReaderGlobal>()?;
        self.ordered.then(|| g.segments.len().max(1))
    }
}

/// A short result is never returned.
fn ended_early() -> KrishivError {
    internal("a shared plan's spill file ended early".to_owned())
}

impl ReaderGlobal {
    /// The next batch of `file` from `reader`, or from a new one positioned at
    /// batch `want` (a segment spilled under its reader continues where it
    /// was).
    async fn read_file(
        &self,
        file: Arc<SpillFile>,
        want: u64,
        reader: Option<SpillReader>,
        consumer: &Arc<ConsumerHandle>,
    ) -> Result<(Option<Batch>, SpillReader)> {
        // A reader's frame is reserved when it is read, and a refusal leaves
        // the reader at the start of the frame: lanes read several files at
        // once, so under pressure the read waits for memory (arbitrating, as
        // a grow does) and is repeated instead of failing the query.
        let mut state = (reader, 0);
        let fresh = state.0.is_none();
        if fresh {
            state.1 = want;
        }
        for attempt in 0.. {
            let reservation = consumer.reservation();
            let opened = Arc::clone(&file);
            let (reader, skip) = state;
            let (next, out) = run_blocking(&*self.output.executor, move || {
                let (mut reader, mut skip) = match reader {
                    Some(r) => (r, skip),
                    None => match opened.reader(reservation) {
                        Ok(r) => (r, skip),
                        Err(e) => return Ok((None, Err(KrishivError::from(e)))),
                    },
                };
                while skip > 0 {
                    match reader.next().transpose() {
                        Ok(_) => skip -= 1,
                        Err(e) => return Ok((Some((reader, skip)), Err(KrishivError::from(e)))),
                    }
                }
                match reader.next().transpose() {
                    Ok(batch) => Ok((Some((reader, 0)), Ok(batch))),
                    Err(e) => Ok((Some((reader, 0)), Err(KrishivError::from(e)))),
                }
            })
            .await?;
            match out {
                Ok(batch) => {
                    let Some((reader, _)) = next else {
                        return Err(internal("a spill read lost its reader".to_owned()));
                    };
                    return Ok((batch, reader));
                }
                Err(e) if is_refusal(&e) && attempt < READ_RETRIES => {
                    // Waits for the pool (arbitrating: others spill) for what
                    // the file can need, so a read is not refused again; a
                    // wait that cannot be met fails this read, it aborts no
                    // other query.
                    consumer
                        .reservation()
                        .grow_without_abort(file.max_read_reservation().max(SCRATCH_BYTES))
                        .await
                        .map_err(KrishivError::from)?;
                    state = match next {
                        Some((r, skip)) => (Some(r), skip),
                        None => (None, want),
                    };
                }
                Err(e) => return Err(e),
            }
        }
        Err(internal("a spill read did not end".to_owned()))
    }

    /// The next batch of a lane: the segments dealt to it, each read from its
    /// start by this driver alone. The position is the segment's ordinal.
    async fn next_of_lane(&self, local: &mut ReaderLocal) -> Result<Option<Batch>> {
        loop {
            self.output.query.check_cancelled()?;
            let Some(c) = &mut local.own else {
                let Some((ordinal, segment)) =
                    self.segments.claim_for(local.lane, &mut local.taken)
                else {
                    return Ok(None);
                };
                local.position = Some(ordinal);
                local.own = Some(Cursor {
                    segment,
                    index: 0,
                    claimed: 0,
                    file: None,
                });
                continue;
            };
            match self.output.at(c.segment, c.index, |_, _| 1) {
                Place::End | Place::NextSegment => local.own = None,
                Place::Memory(run) => {
                    c.index += run.len() as u64;
                    let mut run = VecDeque::from(run);
                    let first = run.pop_front();
                    local.queue = run;
                    return Ok(first);
                }
                Place::File(file) => {
                    let (batch, reader) = self
                        .read_file(file, c.index, c.file.take(), &local.consumer)
                        .await?;
                    c.index += 1;
                    c.file = Some(reader);
                    return batch.map(Some).ok_or_else(ended_early);
                }
            }
        }
    }
}

#[cfg(all(test, not(loom)))]
#[expect(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "test-only runtime plumbing via #[tokio::test] and test assertions; never runs on a compute worker"
)]
mod tests {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_memory::{
        MemoryConfig, MemoryPool as _, SpillConfig, SpillManager, SpillOwner, TreePool,
    };

    use super::*;
    use crate::context::{ExecConfig, OperatorId, QueryId};
    use crate::executor::{ExecutorConfig, TokioExecutor, WorkloadClass};

    /// The deterministic executor on a current-thread test runtime, else
    /// one of its own (a multi-thread test runs its readers on threads).
    fn test_executor() -> Arc<TokioExecutor> {
        match tokio::runtime::Handle::current().runtime_flavor() {
            tokio::runtime::RuntimeFlavor::CurrentThread => {
                TokioExecutor::deterministic(1).unwrap()
            }
            _ => TokioExecutor::new(&ExecutorConfig::default()).unwrap(),
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
    }

    fn batch(start: i64, rows: i64) -> Batch {
        let col = Int64Array::from_iter_values(start..start + rows);
        Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(col)]).unwrap())
    }

    fn values(b: &Batch) -> Vec<i64> {
        let col = b
            .data()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        col.values().to_vec()
    }

    /// A finalized list of `batches` (in one driver's order) and a context to read it with.
    async fn finalized(
        batches: Vec<Batch>,
        spill_first: bool,
    ) -> (
        Arc<SharedSink>,
        GlobalState,
        Arc<QueryContext>,
        TaskContext,
        tempfile::TempDir,
    ) {
        finalized_in(
            &TreePool::new(&MemoryConfig::default()),
            batches,
            spill_first,
        )
        .await
    }

    /// [`finalized`] in the query `q` of `pool`.
    async fn finalized_in(
        pool: &Arc<TreePool>,
        batches: Vec<Batch>,
        spill_first: bool,
    ) -> (
        Arc<SharedSink>,
        GlobalState,
        Arc<QueryContext>,
        TaskContext,
        tempfile::TempDir,
    ) {
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            pool.child("q", None),
        );
        let executor = test_executor();
        let ctx = TaskContext::new(
            Arc::clone(&query),
            executor,
            SpillOwner::new(),
            OperatorId(1),
            "shared",
        );
        let dir = tempfile::tempdir().unwrap();
        let scope = SpillManager::open(&SpillConfig {
            dir: dir.path().join("spill"),
            ..SpillConfig::default()
        })
        .unwrap()
        .scope()
        .unwrap();
        let sink = SharedSink::new(schema(), Some(scope));
        let global = sink.global_state(&ctx).unwrap();
        let mut local = sink.local_state(&ctx, &global).unwrap();
        for (i, b) in batches.into_iter().enumerate() {
            let status = sink.sink(b, &mut local, &global).unwrap();
            assert!(matches!(status, SinkStatus::NeedMoreInput));
            if spill_first && i == 0 {
                // The driver's own spill: the batches so far go to a file.
                assert!(sink.spill(&mut local, 1, &ctx).await.unwrap() > 0);
            }
        }
        sink.combine(local, &global).unwrap();
        sink.finalize(&global, &ctx).await.unwrap();
        (sink, global, query, ctx, dir)
    }

    /// A driver's spill whose writer is refused (here a cancelled scope)
    /// gives back the scratch it lent: the batches stay in memory, charged
    /// as much as before, and the pool holds what it held. (That nobody else
    /// takes the lent bytes meanwhile, which the scratch's return to credit
    /// ensures, needs a concurrent claimant; this test has none.)
    #[tokio::test]
    async fn a_refused_spill_write_restores_the_batches_reservation() {
        let pool = TreePool::new(&MemoryConfig::default());
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            pool.child("q", None),
        );
        let ctx = TaskContext::new(
            Arc::clone(&query),
            TokioExecutor::deterministic(1).unwrap(),
            SpillOwner::new(),
            OperatorId(1),
            "shared",
        );
        let dir = tempfile::tempdir().unwrap();
        let scope = SpillManager::open(&SpillConfig {
            dir: dir.path().join("spill"),
            ..SpillConfig::default()
        })
        .unwrap()
        .scope()
        .unwrap();
        let sink = SharedSink::new(schema(), Some(scope.clone()));
        let global = sink.global_state(&ctx).unwrap();
        let mut local = sink.local_state(&ctx, &global).unwrap();
        for start in [0, 3, 6] {
            sink.sink(batch(start, 3), &mut local, &global).unwrap();
        }
        let held = local_mut::<SinkLocal>(&mut local, "test")
            .unwrap()
            .reservation
            .size();
        assert!(held > 0);
        let reserved = pool.reserved();
        scope.cancel().unwrap();
        assert!(sink.spill(&mut local, 1, &ctx).await.is_err());
        let l = local_mut::<SinkLocal>(&mut local, "test").unwrap();
        assert_eq!(l.reservation.size(), held);
        assert_eq!(l.batches.len(), 3);
        assert!(l.segments.is_empty());
        assert_eq!(pool.reserved(), reserved);
    }

    /// A reader's context: the finalized sink state as its dependency.
    fn reader_ctx(query: &Arc<QueryContext>, dep: &GlobalState) -> TaskContext {
        TaskContext::new(
            Arc::clone(query),
            test_executor(),
            SpillOwner::new(),
            OperatorId(2),
            "shared read",
        )
        .with_dependency(Arc::clone(dep))
    }

    async fn read_all(
        source: &SharedSource,
        query: &Arc<QueryContext>,
        dep: &GlobalState,
    ) -> Vec<i64> {
        let ctx = reader_ctx(query, dep);
        let g = source.global_state(&ctx).unwrap();
        let mut local = source.local_state(&ctx, &g).unwrap();
        let mut out = Vec::new();
        while let Some(b) = source.get_data(&mut local, &g).await.unwrap() {
            out.extend(values(&b));
        }
        out
    }

    /// Drivers' pieces are listed by driver partition, whatever order they
    /// combined in, and the parts a driver adds later follow its own.
    #[tokio::test]
    async fn the_list_is_in_driver_partition_order() {
        let (sink, _, query, ctx, _dir) = finalized(vec![batch(0, 1)], false).await;
        let global = sink.global_state(&ctx).unwrap();
        for p in [2, 0, 1] {
            let d = reader_ctx(&query, &global).with_partition(p);
            let mut local = sink.local_state(&d, &global).unwrap();
            sink.sink(batch(i64::from(p) * 10, 2), &mut local, &global)
                .unwrap();
            sink.combine(local, &global).unwrap();
        }
        let b = batch(2, 1);
        let mut reservation = ctx.consumer().reservation();
        reservation
            .try_grow(b.data().get_array_memory_size())
            .unwrap();
        sink.add_part(&global, 0, vec![b], reservation).unwrap();
        sink.add_spilled_part(&global, 1, vec![batch(12, 1)], &ctx)
            .await
            .unwrap();
        sink.finalize(&global, &ctx).await.unwrap();
        let source = SharedSource::new(schema());
        assert_eq!(
            read_all(&source, &query, &global).await,
            [0, 1, 2, 10, 11, 12, 20, 21]
        );
    }

    /// The lanes of an ordered reader deal the segments out in blocks: read in
    /// lane order they are the list, from a file as from memory, and each
    /// batch reports its segment as its position.
    #[tokio::test]
    async fn the_lanes_of_an_ordered_reader_read_the_list_in_order() {
        let (_sink, global, query, _ctx, _dir) =
            finalized(vec![batch(0, 3), batch(3, 3), batch(6, 3)], true).await;
        let source = SharedSource::ordered(schema());
        assert!(source.reports_positions());
        let ctx = reader_ctx(&query, &global);
        let g = source.global_state(&ctx).unwrap();
        let segments = source.deterministic_split(&g).unwrap();
        assert!(segments >= 2, "a spilled and a memory segment");
        for lanes in [1, 2, 5] {
            let g = source.global_state(&ctx).unwrap();
            let mut got = Vec::new();
            let mut positions = Vec::new();
            for index in 0..lanes {
                let lane = Lane {
                    index,
                    count: lanes,
                    contiguous: true,
                };
                let d = reader_ctx(&query, &global).with_lane(Some(lane));
                let mut local = source.local_state(&d, &g).unwrap();
                while let Some(b) = source.get_data(&mut local, &g).await.unwrap() {
                    got.extend(values(&b));
                    positions.push(source.position(&local).unwrap());
                }
            }
            assert_eq!(got, (0..9).collect::<Vec<i64>>(), "{lanes} lanes");
            assert!(positions.is_sorted(), "{positions:?}");
        }
        // Without lanes the position counts the batches claimed before.
        let g = source.global_state(&ctx).unwrap();
        let mut local = source.local_state(&ctx, &g).unwrap();
        let mut positions = Vec::new();
        while source.get_data(&mut local, &g).await.unwrap().is_some() {
            positions.push(source.position(&local).unwrap());
        }
        assert!(positions.is_sorted() && positions.first() == Some(&0));
        let unordered = SharedSource::new(schema());
        assert!(!unordered.reports_positions());
        assert_eq!(unordered.deterministic_split(&g), None);
    }

    #[tokio::test]
    async fn a_reader_reads_every_batch_of_a_list_that_was_spilled_by_the_driver_and_after_finalize()
     {
        let (sink, global, query, _ctx, _dir) =
            finalized(vec![batch(0, 3), batch(3, 3), batch(6, 3)], true).await;
        let source = SharedSource::new(schema());
        let want: Vec<i64> = (0..9).collect();
        assert_eq!(read_all(&source, &query, &global).await, want);
        // The list after finalize spills as a whole: the memory segment goes to a file.
        let g = global_ref::<SinkGlobal>(&global, "test").unwrap();
        let output = Arc::clone(g.done.get().unwrap());
        let freed = Arc::clone(&output).spill_unread(usize::MAX).await.unwrap();
        assert!(freed > 0, "the batches in memory were freed");
        assert_eq!(
            Arc::clone(&output).spill_unread(usize::MAX).await.unwrap(),
            0
        );
        assert_eq!(read_all(&source, &query, &global).await, want);
        drop(sink);
    }

    #[tokio::test]
    async fn a_reader_part_way_through_a_segment_continues_from_the_file_after_a_spill() {
        let (_sink, global, query, _ctx, _dir) =
            finalized(vec![batch(0, 2), batch(2, 2), batch(4, 2)], false).await;
        let source = SharedSource::new(schema());
        let ctx = reader_ctx(&query, &global);
        let g = source.global_state(&ctx).unwrap();
        let mut local = source.local_state(&ctx, &g).unwrap();
        let mut read = Vec::new();
        for _ in 0..2 {
            read.extend(values(
                &source.get_data(&mut local, &g).await.unwrap().unwrap(),
            ));
        }
        let sink_g = global_ref::<SinkGlobal>(&global, "test").unwrap();
        let output = Arc::clone(sink_g.done.get().unwrap());
        assert!(output.spill_unread(usize::MAX).await.unwrap() > 0);
        // The reader was two batches in: the file continues at the third.
        while let Some(b) = source.get_data(&mut local, &g).await.unwrap() {
            read.extend(values(&b));
        }
        assert_eq!(read, (0..6).collect::<Vec<i64>>());
    }

    /// A competitor that gives up what it holds when asked.
    struct Yielding {
        held: Mutex<Option<krishiv_memory::Reservation>>,
        asked: AtomicUsize,
    }

    impl krishiv_memory::Spillable for Yielding {
        fn spillable_bytes(&self) -> usize {
            lock(&self.held)
                .as_ref()
                .map_or(0, krishiv_memory::Reservation::size)
        }

        fn request_spill(&self, target: usize) -> krishiv_memory::SpillTicket {
            self.asked.fetch_add(1, Ordering::Relaxed);
            let mut held = lock(&self.held);
            let freed = held.as_ref().map_or(0, |r| target.min(r.size()));
            if let Some(r) = held.as_mut() {
                r.shrink(freed);
            }
            krishiv_memory::SpillTicket::ready(freed)
        }

        fn spill_requested(&self) -> Option<usize> {
            None
        }
    }

    /// A frame wider than 1 MiB is read when a competitor holds the pool's
    /// free bytes: the refused read waits for what the file can need (the
    /// competitor spills), instead of failing with a 1 MiB wait too small
    /// for the frame.
    #[tokio::test]
    async fn a_spilled_frame_wider_than_1_mib_is_read_when_a_competitor_must_spill() {
        // 3 batches of 1.5 MiB each.
        let rows = 200_000;
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(24 << 20),
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let batches = (0..3).map(|i| batch(i * rows, rows)).collect::<Vec<_>>();
        let (_sink, global, query, _ctx, _dir) = finalized_in(&pool, batches, true).await;
        let sink_g = global_ref::<SinkGlobal>(&global, "test").unwrap();
        let output = Arc::clone(sink_g.done.get().unwrap());
        assert!(output.spill_unread(usize::MAX).await.unwrap() > 0);
        // The competitor takes all that is free but half a frame.
        let competitor = Arc::new(Yielding {
            held: Mutex::new(None),
            asked: AtomicUsize::new(0),
        });
        let id = pool.register(
            "competitor",
            Some(Arc::clone(&competitor) as Arc<dyn krishiv_memory::Spillable>),
        );
        let mut r = krishiv_memory::Reservation::new(
            Arc::clone(&pool) as Arc<dyn krishiv_memory::MemoryPool>,
            id,
        );
        let mut step = 1 << 20;
        while step >= 1 << 10 {
            while r.try_grow(step).is_ok() {}
            step >>= 1;
        }
        *lock(&competitor.held) = Some(r);
        let source = SharedSource::new(schema());
        let read = read_all(&source, &query, &global).await;
        assert_eq!(read, (0..3 * rows).collect::<Vec<i64>>());
        assert!(competitor.asked.load(Ordering::Relaxed) > 0);
    }

    /// The drivers of one reader, each with its local state.
    fn drivers(
        source: &SharedSource,
        query: &Arc<QueryContext>,
        dep: &GlobalState,
        n: usize,
    ) -> (GlobalState, Vec<LocalState>) {
        let ctx = reader_ctx(query, dep);
        let g = source.global_state(&ctx).unwrap();
        let locals = (0..n)
            .map(|_| source.local_state(&ctx, &g).unwrap())
            .collect();
        (g, locals)
    }

    fn cursor_index(g: &GlobalState) -> u64 {
        cursor_at(g).1
    }

    /// The reader's cursor: `(segment, index in it)`.
    fn cursor_at(g: &GlobalState) -> (usize, u64) {
        let c = lock(&global_ref::<ReaderGlobal>(g, "test").unwrap().cursor);
        (c.segment, c.index)
    }

    #[test]
    fn a_claim_takes_half_an_even_share_of_the_rest_capped() {
        assert_eq!(run_length(200, 4, 1), 16);
        assert_eq!(run_length(40, 4, 1), 5);
        assert_eq!(run_length(7, 4, 1), 1);
        assert_eq!(run_length(0, 4, 1), 1);
        assert_eq!(run_length(5, 0, 1), 2);
        assert_eq!(run_length(5, 0, 0), 2);
    }

    #[test]
    fn a_claim_takes_at_most_run_bytes_and_at_least_one_batch() {
        // 512 KiB batches: four make 2 MiB.
        assert_eq!(run_length(200, 4, 512 << 10), 4);
        // 300 KiB: six whole batches fit.
        assert_eq!(run_length(200, 4, 300 << 10), 6);
        // A batch past RUN_BYTES is still claimed alone.
        assert_eq!(run_length(200, 4, 8 << 20), 1);
        // The even share stays the cap when it is lower.
        assert_eq!(run_length(16, 4, 512 << 10), 2);
        // q28's batches (283 rows of a few columns) keep the count cap.
        assert_eq!(run_length(7_032, 12, 283 * 40), 16);
    }

    #[tokio::test]
    async fn a_claim_of_wide_batches_is_bounded_by_bytes() {
        // 64 batches of 120,000 eight-byte values (under 1 MiB each), so a
        // claim takes two though the even share is eight.
        let batches: Vec<Batch> = (0..64).map(|i| batch(i * 120_000, 120_000)).collect();
        let (_sink, global, query, _ctx, _dir) = finalized(batches, false).await;
        let source = SharedSource::new(schema());
        let (g, mut locals) = drivers(&source, &query, &global, 4);
        let first = source.get_data(&mut locals[0], &g).await.unwrap().unwrap();
        assert_eq!(values(&first)[0], 0);
        assert_eq!(cursor_index(&g), 2);
    }

    #[tokio::test]
    async fn drivers_claim_runs_in_memory_and_read_every_batch_once() {
        let batches: Vec<Batch> = (0..200).map(|i| batch(i, 1)).collect();
        let (_sink, global, query, _ctx, _dir) = finalized(batches, false).await;
        let source = SharedSource::new(schema());
        let (g, mut locals) = drivers(&source, &query, &global, 4);
        let first = source.get_data(&mut locals[0], &g).await.unwrap().unwrap();
        assert_eq!(values(&first), vec![0]);
        // 200 left, 4 drivers: one claim took 16 batches.
        assert_eq!(cursor_index(&g), 16);
        let mut read = values(&first);
        let mut open: Vec<bool> = vec![true; locals.len()];
        while open.iter().any(|o| *o) {
            for (i, local) in locals.iter_mut().enumerate() {
                if !open[i] {
                    continue;
                }
                match source.get_data(local, &g).await.unwrap() {
                    Some(b) => read.extend(values(&b)),
                    None => open[i] = false,
                }
            }
        }
        read.sort_unstable();
        assert_eq!(read, (0..200).collect::<Vec<i64>>());
    }

    #[tokio::test]
    async fn drivers_holding_claimed_runs_finish_from_the_file_after_a_spill() {
        let batches: Vec<Batch> = (0..120).map(|i| batch(i, 1)).collect();
        let (_sink, global, query, _ctx, _dir) = finalized(batches, false).await;
        let source = SharedSource::new(schema());
        let (g, mut locals) = drivers(&source, &query, &global, 3);
        let mut read = Vec::new();
        for local in &mut locals {
            read.extend(values(&source.get_data(local, &g).await.unwrap().unwrap()));
        }
        let sink_g = global_ref::<SinkGlobal>(&global, "test").unwrap();
        let output = Arc::clone(sink_g.done.get().unwrap());
        assert!(output.spill_unread(usize::MAX).await.unwrap() > 0);
        // Each driver still returns the batches it claimed, then the rest
        // comes from the file, one batch a claim.
        for local in &mut locals {
            while let Some(b) = source.get_data(local, &g).await.unwrap() {
                read.extend(values(&b));
            }
        }
        read.sort_unstable();
        assert_eq!(read, (0..120).collect::<Vec<i64>>());
    }

    /// A driver parked on the file gate looks at the cursor again once it
    /// holds the gate: here the cursor moved one batch while it waited (as a
    /// read by another driver moves it), so it returns the batch at the new
    /// place, and no batch is read twice.
    #[tokio::test]
    async fn a_driver_parked_on_the_file_gate_reads_at_the_cursor_it_finds_under_it() {
        let (_sink, global, query, _ctx, _dir) =
            finalized(vec![batch(0, 2), batch(2, 2), batch(4, 2)], false).await;
        let sink_g = global_ref::<SinkGlobal>(&global, "test").unwrap();
        let output = Arc::clone(sink_g.done.get().unwrap());
        assert!(output.spill_unread(usize::MAX).await.unwrap() > 0);
        let source = SharedSource::new(schema());
        let (g, mut locals) = drivers(&source, &query, &global, 2);
        let reader = global_ref::<ReaderGlobal>(&g, "test").unwrap();
        let held = reader.file_gate.lock().await;
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        let mut parked = source.get_data(&mut locals[0], &g);
        assert!(parked.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cursor_index(&g), 0, "nothing was read without the gate");
        // Another driver's read of batch 0 moves the cursor past it.
        lock(&reader.cursor).index = 1;
        drop(held);
        let got = parked.await.unwrap().unwrap();
        assert_eq!(values(&got), vec![2, 3]);
        let mut read = vec![0, 1];
        read.extend(values(&got));
        for local in &mut locals {
            while let Some(b) = source.get_data(local, &g).await.unwrap() {
                read.extend(values(&b));
            }
        }
        assert_eq!(read, (0..6).collect::<Vec<i64>>());
    }

    /// Drivers on several threads read a list of a file segment and a memory
    /// segment, and the memory segment turns into a file under them: each
    /// driver claims its first run (the gate on the file segment, then runs
    /// queued from memory), all stop at a barrier, the spill runs to its end
    /// with batches still unread, and the drivers finish, the queued runs
    /// first, then the rest from the new file under the gate. Every batch is
    /// read exactly once (review of 0b160f3ca: the interleaving is certain,
    /// not timed).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn drivers_on_threads_read_every_batch_once_after_the_list_spills_under_them() {
        const DRIVERS: usize = 6;
        for round in 0..4_u64 {
            let batches: Vec<Batch> = (0..400).map(|i| batch(i, 1)).collect();
            // The first batch goes to a file: a file segment, then memory.
            let (_sink, global, query, _ctx, _dir) = finalized(batches, true).await;
            let sink_g = global_ref::<SinkGlobal>(&global, "test").unwrap();
            let output = Arc::clone(sink_g.done.get().unwrap());
            let source = Arc::new(SharedSource::new(schema()));
            let (g, locals) = drivers(&source, &query, &global, DRIVERS);
            let claimed = Arc::new(tokio::sync::Barrier::new(DRIVERS + 1));
            let spilled = Arc::new(tokio::sync::Barrier::new(DRIVERS + 1));
            let mut tasks = Vec::new();
            for mut local in locals {
                let (source, g) = (Arc::clone(&source), Arc::clone(&g));
                let (claimed, spilled) = (Arc::clone(&claimed), Arc::clone(&spilled));
                tasks.push(tokio::spawn(async move {
                    let mut read = Vec::new();
                    let first = source.get_data(&mut local, &g).await.unwrap().unwrap();
                    read.extend(values(&first));
                    claimed.wait().await;
                    spilled.wait().await;
                    while let Some(b) = source.get_data(&mut local, &g).await.unwrap() {
                        read.extend(values(&b));
                        for _ in 0..round {
                            tokio::task::yield_now().await;
                        }
                    }
                    read
                }));
            }
            claimed.wait().await;
            // Past the one-batch file segment, inside the memory segment of
            // 399 batches, with batches left for the spill to write.
            let at_spill = cursor_at(&g);
            assert_eq!(at_spill.0, 1, "round {round}");
            assert!(
                at_spill.1 < 399,
                "round {round}: nothing left to spill under the readers"
            );
            assert!(
                output.spill_unread(usize::MAX).await.unwrap() > 0,
                "round {round}"
            );
            assert_eq!(
                cursor_at(&g),
                at_spill,
                "round {round}: read during the spill"
            );
            spilled.wait().await;
            let mut read = Vec::new();
            for t in tasks {
                read.extend(t.await.unwrap());
            }
            read.sort_unstable();
            assert_eq!(read, (0..400).collect::<Vec<i64>>(), "round {round}");
        }
    }
}
