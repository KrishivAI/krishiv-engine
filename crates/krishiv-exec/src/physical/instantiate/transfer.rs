// SPDX-License-Identifier: Apache-2.0
//! Transfer steps at run time (F-39, experiment E28): each step's key read is a pipeline of its own
//! that finalizes before the plan's result pipeline starts, ending in a sink that builds the
//! step's runtime filters.
//!
//! A filter is optional everywhere: a value the builder refuses or memory the pool refuses
//! disables it, and the scan that applies it then keeps every row. Nothing here waits for memory
//! or spills.

use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::DataType;
use futures::future::BoxFuture;
use krishiv_io::{DisabledReason, FilterId, FilterSnapshot, KeyFilterBuilder, KeyFilterOptions};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use super::{Instantiation, Result, internal};
use crate::context::TaskContext;
use crate::join::FilterPublisher;
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus};
use crate::physical::TransferStep;
use crate::pipeline::{ExecNode, PipelineBuilder};
use crate::sync::{Mutex, lock};

/// One filter the sink builds.
struct Target {
    id: FilterId,
    column: usize,
    key_type: DataType,
    options: KeyFilterOptions,
}

/// Builds the filters of one step from its key rows.
struct TransferSink {
    targets: Vec<Target>,
    publisher: FilterPublisher,
}

/// The filters under construction, with the memory they hold. `None` is a disabled filter.
struct Building {
    builders: Vec<Option<KeyFilterBuilder>>,
    held: Reservation,
}

impl Building {
    fn bytes(&self) -> usize {
        self.builders
            .iter()
            .flatten()
            .map(KeyFilterBuilder::heap_bytes)
            .sum()
    }

    /// Reserves what the builders hold; gives up the hashes, then the filters, when the pool
    /// refuses.
    fn fit(&mut self) {
        if self.cover() {
            return;
        }
        for b in self.builders.iter_mut().flatten() {
            b.drop_hashes();
        }
        if !self.cover() {
            self.builders.iter_mut().for_each(|b| *b = None);
        }
    }

    fn cover(&mut self) -> bool {
        let (want, held) = (self.bytes(), self.held.size());
        want <= held || self.held.try_grow(want - held).is_ok()
    }
}

/// The step's state shared by its drivers. It lives until the query's pipelines have ended, as no
/// source reads it, and so does the memory it reserves for the finished filters.
struct Shared(Mutex<Building>);

impl TransferSink {
    fn building(&self, ctx: &TaskContext) -> Building {
        Building {
            builders: self
                .targets
                .iter()
                .map(|t| KeyFilterBuilder::new(t.key_type.clone(), t.options))
                .collect(),
            held: ctx.consumer().reservation(),
        }
    }
}

fn building(local: &mut LocalState) -> Result<&mut Building> {
    local
        .downcast_mut::<Building>()
        .ok_or_else(|| internal("wrong local state for TransferSink".to_owned()))
}

fn shared(global: &GlobalState) -> Result<&Shared> {
    global
        .downcast_ref::<Shared>()
        .ok_or_else(|| internal("wrong global state for TransferSink".to_owned()))
}

impl Sink for TransferSink {
    fn name(&self) -> &'static str {
        crate::physical::TRANSFER_STEP
    }

    fn published_filters(&self) -> Vec<FilterId> {
        self.targets.iter().map(|t| t.id).collect()
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(Shared(Mutex::new(self.building(ctx)))))
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(self.building(ctx)))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        _global: &GlobalState,
    ) -> Result<SinkStatus> {
        let building = building(local)?;
        for (t, slot) in self.targets.iter().zip(&mut building.builders) {
            let Some(builder) = slot else { continue };
            let key = input
                .data()
                .columns()
                .get(t.column)
                .ok_or_else(|| internal(format!("transfer key {} out of range", t.column)))?;
            // A NULL key joins nothing.
            let valid = key.logical_nulls();
            if builder.add(key.as_ref(), valid.as_ref()).is_err() {
                *slot = None;
            }
        }
        building.fit();
        Ok(SinkStatus::NeedMoreInput)
    }

    /// The finished filter holds the same keys whatever order the drivers ran in, and no row
    /// passes through here.
    fn lane_safe(&self) -> bool {
        true
    }

    fn combine(&self, mut local: LocalState, global: &GlobalState) -> Result<()> {
        let local = building(&mut local)?;
        let builders = std::mem::take(&mut local.builders);
        let mut all = lock(&shared(global)?.0);
        for (dst, src) in all.builders.iter_mut().zip(builders) {
            match (dst.as_mut(), src) {
                (Some(a), Some(b)) => a.merge(b),
                // One driver's keys are missing: the filter would drop rows they match.
                _ => *dst = None,
            }
        }
        all.fit();
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut all = lock(&shared(global)?.0);
            let builders = std::mem::take(&mut all.builders);
            let mut published = 0usize;
            for (t, builder) in self.targets.iter().zip(builders) {
                let snapshot = match builder {
                    None => FilterSnapshot::Disabled(DisabledReason::ProducerFailed),
                    Some(b) => {
                        let built = b.heap_bytes();
                        let keys = b.finish();
                        // The builder is consumed: give its bytes back before
                        // reserving the filter's.
                        all.held.shrink(built);
                        // Beside what the builders held: a finished filter may be the larger one.
                        let keys = if all.held.try_grow(keys.heap_bytes()).is_ok() {
                            keys
                        } else {
                            keys.range_only()
                        };
                        published = published.saturating_add(keys.heap_bytes());
                        FilterSnapshot::Final(Arc::new(keys))
                    }
                };
                self.publisher.publish(t.id, snapshot);
            }
            // The builders are gone: only the published filters stay charged.
            let excess = all.held.size().saturating_sub(published);
            all.held.shrink(excess);
            Ok(())
        })
    }
}

/// The plan's nodes with its transfer steps, which run first.
struct TransferNode {
    steps: Vec<(Arc<dyn Sink>, Arc<dyn ExecNode>)>,
    inner: Arc<dyn ExecNode>,
}

impl ExecNode for TransferNode {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        // The scans that apply a step's filters, in later steps and under the joins, start after
        // it through the filters its sink names (`runner.rs`).
        for (sink, keys) in &self.steps {
            b.child_pipeline(Arc::clone(sink), Arc::clone(keys))?;
        }
        Arc::clone(&self.inner).build_pipelines(b)
    }
}

impl Instantiation<'_> {
    /// `inner` run after `steps`.
    pub(super) fn after_transfers(
        &mut self,
        steps: &[TransferStep],
        inner: Arc<dyn ExecNode>,
    ) -> Result<Arc<dyn ExecNode>> {
        if steps.is_empty() {
            return Ok(inner);
        }
        let mut built = Vec::with_capacity(steps.len());
        for step in steps {
            let keys = self.node(&step.plan)?;
            let mut targets = Vec::with_capacity(step.filters.len());
            for f in &step.filters {
                let field =
                    keys.schema.fields().get(f.column).ok_or_else(|| {
                        internal(format!("transfer key {} out of range", f.column))
                    })?;
                self.values.filter_options(f.id, f.options)?;
                targets.push(Target {
                    id: f.id,
                    column: f.column,
                    key_type: field.data_type().clone(),
                    options: f.options,
                });
            }
            let sink: Arc<dyn Sink> = Arc::new(TransferSink {
                targets,
                publisher: FilterPublisher {
                    values: Arc::clone(&self.values),
                    producer: self.worker.producer,
                },
            });
            built.push((sink, keys.node));
        }
        Ok(Arc::new(TransferNode {
            steps: built,
            inner,
        }))
    }
}
