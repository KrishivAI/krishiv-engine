// SPDX-License-Identifier: Apache-2.0
//! The memory of the map outputs a query keeps: one consumer of the query's
//! pool, whose spill hook moves outputs to their files.
//!
//! No driver owns a finished output, so the hook runs on a task of its own
//! (`krishiv_exec::exchange::OutputSpill`), before running operators are
//! asked. It also takes the frames of a map task still writing: they are
//! immutable once kept, and the output's own lock orders the two.

use std::sync::{Arc, Mutex, Weak};

use futures::future::BoxFuture;
use krishiv_exec::exchange::{OutputSpill, SpillUnread};
use krishiv_exec::{Executor, QueryContext};
use krishiv_memory::{ConsumerHandle, Reservation, SpillScope};

use super::output::Output;
use super::{Result, internal, lock};

/// The outputs of one query's shuffle that may hold memory.
pub(super) struct Held {
    /// `None` without a scope: nothing can be spilled.
    spill: Option<(SpillScope, Arc<OutputSpill>)>,
    consumer: Arc<ConsumerHandle>,
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
    outputs: Mutex<Vec<Weak<Output>>>,
    /// The bytes held, published to the arbitrator under this lock so that
    /// the last value published is the last one computed.
    bytes: Mutex<usize>,
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Held")
            .field("bytes", &*lock(&self.bytes))
            .finish_non_exhaustive()
    }
}

impl Held {
    pub(super) fn new(
        scope: Option<SpillScope>,
        query: &Arc<QueryContext>,
        executor: &Arc<dyn Executor>,
    ) -> Arc<Self> {
        let (spill, consumer) = match scope {
            Some(scope) => {
                let (hook, consumer) = OutputSpill::register_idle(query, executor, "exchange");
                (Some((scope, hook)), consumer)
            }
            None => (
                None,
                ConsumerHandle::register(Arc::clone(query.pool()), "exchange", None),
            ),
        };
        let held = Arc::new(Self {
            spill,
            consumer,
            query: Arc::clone(query),
            executor: Arc::clone(executor),
            outputs: Mutex::default(),
            bytes: Mutex::new(0),
        });
        if let Some((_, hook)) = &held.spill {
            let me: Weak<Self> = Arc::downgrade(&held);
            hook.attach(me);
        }
        held
    }

    pub(super) fn reservation(&self) -> Reservation {
        self.consumer.reservation()
    }

    /// Lets the hook spill `output`.
    pub(super) fn add_output(&self, output: &Arc<Output>) {
        let mut outputs = lock(&self.outputs);
        if outputs.len() == outputs.capacity() {
            outputs.retain(|o| o.strong_count() > 0);
        }
        outputs.push(Arc::downgrade(output));
    }

    pub(super) fn grew(&self, bytes: usize) {
        self.publish(|held| held.saturating_add(bytes));
    }

    pub(super) fn freed(&self, bytes: usize) {
        self.publish(|held| held.saturating_sub(bytes));
    }

    fn publish(&self, change: impl FnOnce(usize) -> usize) {
        let mut bytes = lock(&self.bytes);
        *bytes = change(*bytes);
        if let Some((_, hook)) = &self.spill {
            hook.set_spillable_bytes(*bytes);
        }
    }

    /// Spills whole outputs until `target` bytes are free: finished ones
    /// first (a running map task may still be filling its next segment),
    /// the largest first.
    fn free(&self, target: usize) -> Result<usize> {
        let Some((scope, _)) = &self.spill else {
            return Ok(0);
        };
        let mut outputs: Vec<_> = {
            let mut outputs = lock(&self.outputs);
            outputs.retain(|o| o.strong_count() > 0);
            outputs.iter().filter_map(Weak::upgrade).collect()
        };
        outputs.sort_by_cached_key(|o| (!o.is_committed(), std::cmp::Reverse(o.held())));
        let mut freed = 0;
        for o in outputs {
            if freed >= target || self.query.is_ended() {
                break;
            }
            let bytes = o.spill(scope)?;
            self.freed(bytes);
            freed += bytes;
        }
        Ok(freed)
    }
}

impl SpillUnread for Held {
    fn spill_unread(self: Arc<Self>, target: usize) -> BoxFuture<'static, Result<usize>> {
        Box::pin(async move {
            // The closure may outlive this future when the query is
            // cancelled; the query does not end before it.
            let in_flight = self.query.blocking_started();
            let out = Arc::new(Mutex::new(None));
            let (slot, me) = (Arc::clone(&out), Arc::clone(&self));
            self.executor
                .spawn_blocking(Box::new(move || {
                    let freed = me.free(target);
                    drop(me);
                    *lock(&slot) = Some(freed);
                    drop(in_flight);
                }))
                .await?;
            let freed = lock(&out).take();
            freed.ok_or_else(|| internal("an exchange spill without a result".to_owned()))?
        })
    }
}
