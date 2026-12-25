// SPDX-License-Identifier: Apache-2.0
//! Whether Spark runs an aggregation's two phases as one.
//!
//! Spark 4.3 (`CombineAdjacentAggregation`) replaces a final phase right over
//! its partial one, with no exchange between them, by one complete phase.
//! `mode` shows it: a tie falls to the slot order of Spark's hash table, and
//! one phase fills one table where two fill three (`mode.rs`).
//!
//! Two things decide it here:
//! - the plan, at instantiation ([`HashAggregate::combining_phases`]): a
//!   fused partial and final phase whose grouping keys are not all
//!   constants. Over constants alone Spark's two phases name their keys
//!   differently and stay apart. An aggregation with a `DISTINCT` call is
//!   never fused, so it keeps its phases;
//! - the input, when the pipeline starts
//!   ([`Sink::expect_single_partition`](crate::operator::Sink::expect_single_partition)):
//!   Spark needs no exchange over a single partition.
//!
//! Spark also needs none over several partitions that are already split by
//! the grouping keys. That case keeps two phases here.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::{AggregateFunction, AggregateOutput, HashAggregate};

/// Whether one aggregate folds in one phase: when the plan allows it and the
/// input is one partition. Two phases until both are set.
#[derive(Debug, Default)]
pub(super) struct OnePhase {
    /// The plan allows it.
    planned: bool,
    /// The input is one partition. The run stores it before its first table
    /// is made. A plan is instantiated anew for every run, so no other run
    /// writes here.
    single: AtomicBool,
}

impl OnePhase {
    /// The input is (or is not) one partition.
    pub(super) fn set(&self, single: bool) {
        // The runner spawns the drivers after this, which orders the store
        // before their loads.
        self.single.store(single, Ordering::Relaxed);
    }

    /// Whether the tables made from now on fold in one phase.
    pub(super) fn now(&self) -> bool {
        self.planned && self.single.load(Ordering::Relaxed)
    }
}

impl HashAggregate {
    /// `agg`, a fused partial and final phase whose grouping keys are not
    /// all constants, in one phase over a single partition where Spark does
    /// it (see the module docs); unchanged when `agg` is already shared.
    pub(crate) fn combining_phases(mut agg: Arc<Self>) -> Arc<Self> {
        if let Some(core) = Arc::get_mut(&mut agg).and_then(|a| Arc::get_mut(&mut a.core)) {
            let spec = &core.spec;
            core.one_phase.planned = spec.moments.spark_4_3
                && spec.output == AggregateOutput::Final
                && spec.aggregates.iter().any(|a| {
                    matches!(
                        a.function,
                        AggregateFunction::Mode | AggregateFunction::ModeBuilt { .. }
                    )
                });
        }
        agg
    }
}
