// SPDX-License-Identifier: Apache-2.0
//! The build rows of drivers that ended, spillable until `finalize`.
//!
//! A driver whose input ended hands its rows to the global state
//! (`combine`) and ends; its spill hook goes with it. Until `finalize` the
//! rows belong to no running driver: charged to the ended driver's
//! consumer, no arbitration round could ask for them. A slower driver that
//! needed memory then had only its own rows to spill, too few to fund
//! their writer, and the query failed with `UNABLE_TO_ACQUIRE_MEMORY`
//! (#1329) although most of its memory could have gone to disk.
//!
//! With a spill scope, [`Combined`] gives those rows a consumer of their
//! own whose hook ([`crate::output_spill`]) writes them to one spill file,
//! as the aggregate does for its combined tables
//! (`aggregate/sink/combined.rs`). Once `finalize` begins
//! (`Collect::finalizing`) the hook frees nothing: `finalize` writes the
//! rows itself or keeps them for the probe. A `finalize` waits for a hook
//! write in progress (`Collect::hook_writing`), so it sees the rows either
//! in memory or in a file, never neither.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use futures::future::BoxFuture;
use krishiv_memory::ConsumerHandle;

use super::super::Shared;
use super::{BuildGlobal, Segment, held, lend, merged_memory, settle, write_job};
use crate::context::{QueryContext, TaskContext};
use crate::error::Result;
use crate::executor::{Executor, run_blocking};
use crate::output_spill::{OutputSpill, SpillUnread, is_refusal};
use crate::sync::lock;

/// The consumer of the combined rows and its spill hook.
pub(super) struct Combined {
    pub(super) hook: Arc<OutputSpill>,
    pub(super) consumer: Arc<ConsumerHandle>,
    /// Kept alive here: the hook holds it weakly.
    _spill: Arc<CombinedSpill>,
}

impl Combined {
    /// Registers the consumer for `ctx`'s operator.
    pub(super) fn register(
        ctx: &TaskContext,
        global: Weak<BuildGlobal>,
        shared: Arc<Shared>,
    ) -> Self {
        let (hook, consumer) = OutputSpill::register(ctx, "NestedLoopJoinBuild combined");
        let spill = Arc::new(CombinedSpill {
            global,
            shared,
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
        });
        let weak: Weak<dyn SpillUnread> = Arc::downgrade(&spill) as Weak<CombinedSpill>;
        hook.attach(weak);
        Self {
            hook,
            consumer,
            _spill: spill,
        }
    }
}

/// The spill side of the combined rows.
struct CombinedSpill {
    global: Weak<BuildGlobal>,
    shared: Arc<Shared>,
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
}

/// Clears `Collect::hook_writing` and wakes a waiting `finalize`, on every
/// path (a cancelled query drops the spill mid-write).
struct Writing(Arc<BuildGlobal>);

impl Drop for Writing {
    fn drop(&mut self) {
        lock(&self.0.collect).hook_writing = false;
        self.0.changed.notify();
    }
}

impl SpillUnread for CombinedSpill {
    fn spill_unread(self: Arc<Self>, _target: usize) -> BoxFuture<'static, Result<usize>> {
        Box::pin(async move {
            let (Some(g), Some(scope)) = (self.global.upgrade(), &self.shared.spec.spill) else {
                return Ok(0);
            };
            let Some(c) = &g.combined else {
                return Ok(0);
            };
            // Until the freed credit is back in the pool, the rows count as
            // about to be released (`ConsumerHandle::spilling`), from before
            // they stop being offered: a round of another driver in between
            // finds one or the other. No arbitration inside: the scratch is
            // a sync grow.
            let spilling = c.consumer.spilling();
            let (batches, mut reservation) = {
                let mut collect = lock(&g.collect);
                if collect.finalizing {
                    return Ok(0);
                }
                // All of them as one write: their rows together lend its
                // scratch.
                let Some(rows) = merged_memory(&c.consumer, &mut collect.segments)? else {
                    return Ok(0);
                };
                collect.hook_writing = true;
                // Under the lock: a `combine` after it offers its own rows.
                c.hook.set_spillable_bytes(0);
                rows
            };
            let writing = Writing(Arc::clone(&g));
            let held_before = reservation.size();
            let written = {
                let schema = Arc::clone(&self.shared.spec.build_schema);
                let (lent, writer) = lend(&c.consumer, scope, schema, &mut reservation);
                let file = match writer {
                    Ok(writer) => {
                        let job = write_job(Arc::clone(&self.query), writer, batches.clone());
                        let guard = self.query.blocking_started();
                        // The guard travels with the result, as in
                        // `TaskContext::run_blocking`.
                        run_blocking(&*self.executor, move || job().map(|f| (f, guard)))
                            .await
                            .map(|(f, _guard)| f)
                    }
                    Err(e) => Err(e),
                };
                settle(&c.consumer, &mut reservation, lent, file)
            };
            let freed = match written {
                Ok(file) => {
                    drop(batches);
                    self.shared
                        .counters
                        .build_spills
                        .fetch_add(1, Ordering::Relaxed);
                    lock(&g.collect)
                        .segments
                        .push(Segment::File(Arc::new(file)));
                    held_before
                }
                // A refused scratch frees nothing and is no error (as
                // `output_spill::refused`): the rows go back, offered again.
                Err(e) if is_refusal(&e) => {
                    tracing::debug!(
                        held = held_before,
                        error = %e,
                        "nested-loop combined rows spill refused"
                    );
                    let mut collect = lock(&g.collect);
                    collect.segments.push(Segment::Memory {
                        batches,
                        reservation,
                    });
                    c.hook.set_spillable_bytes(held(&collect.segments));
                    0
                }
                Err(e) => {
                    // The rows are gone: the query fails before `finalize`
                    // (waiting on this write) can run on what is left.
                    self.query.fail(e.clone());
                    return Err(e);
                }
            };
            drop(writing);
            // After refused rows are offered again.
            drop(spilling);
            Ok(freed)
        })
    }
}
