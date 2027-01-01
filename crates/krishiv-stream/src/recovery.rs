// SPDX-License-Identifier: Apache-2.0
//! The rules a streaming query's start applies before it opens any state (S0 §5.4, §5.5; design
//! 0.4-S6-S7 D3-D5): the failed-start count of S0 §5.5 (r30), and [`start`], S0 §5.4 steps 1 to 3a.

use krishiv_common::error::{KrishivError, KrishivStreamFailedStartsLimit};

use crate::generation::{EndReason, GenerationEnd, GenerationFiles};

mod background;
mod operator;
mod recorded;
mod replay;
mod sinks;
#[cfg(feature = "slatedb")]
mod slate;
mod source_check;
mod start;
mod state;
pub(crate) mod token;

pub use background::{
    BackgroundCheck, BackgroundOutcome, FullCheckFiles, StateFile, VerifiedFiles,
};
pub use krishiv_state::StateCache;
pub use operator::{
    DamagedHead, Fenced, LoggedHeader, NamedStart, RootSink, fence, fence_damaged, headers, seal,
};
pub use recorded::{RecordedStore, recorded_store};
pub use replay::{ConfSource, Replay, ReplayError, ReplayFiles, StoredRecord, plan_replay};
pub use sinks::{PlanSinks, SinkLedger, manifest_offsets};
pub(crate) use sinks::{floor as staged_floor, left_staged_warning};
pub use source_check::SourceFacts;
pub(crate) use source_check::{check_sources, source_warning};
pub use start::{
    ANCESTRY_WARNING, StartChecks, StartConfig, Started, VerifyError, full_due_after, start,
    start_named,
};
pub(crate) use state::SLATEDB;
pub use state::{
    AssignedState, CheckpointLocation, FallBackFacts, OpenState, PartitionsKept, QueryState,
    StateAssignment, StateClaim, StatePlan, StateStart, instance_budget,
};
pub use token::{FormatVersions, NamedOutcome, StartReport, StateFormatUpgrade, WriterClaim};

/// From this many failed starts a start warns (S0 §5.5 r30).
pub const FAILED_STARTS_WARNING: u32 = 10;

/// The failed starts since the newest manifest (S0 §5.5 r30, design D3 "Crash loops"): the
/// generations whose `.end` is absent (a kill, out of memory) or does not say `state_removed`.
/// Each left instances and pins that only a later manifest's fence cleans. Shown in
/// `system.streams`; `krishiv.stream.recovery.maxFailedStarts` refuses at it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedStarts {
    /// How many.
    pub count: u32,
    /// The newest counted generation's cause, for the error and `system.streams`.
    pub last_cause: Option<String>,
}

impl FailedStarts {
    /// Counts over `generations`, the generations after the one that won the newest manifest (all
    /// of them when no manifest reads), as `CheckpointLog::generations` lists them; `starting` is
    /// the generation now starting, which has written its own record and is not counted.
    ///
    /// A start refused by a limit or by the D1, D2 or D5 checks writes `state_removed: true`, so
    /// it is not counted. A damaged `.end` is counted: the safe side, as a failed delete is.
    #[must_use]
    pub fn count(generations: &[GenerationFiles], starting: u32) -> Self {
        let mut count = 0_u32;
        let mut last_cause = None;
        for g in generations.iter().filter(|g| g.generation < starting) {
            let cause = match &g.end {
                None => format!(
                    "generation {} ended without a record (killed or out of memory)",
                    g.generation
                ),
                Some(Ok(GenerationEnd {
                    state_removed: true,
                    ..
                })) => continue,
                Some(Ok(end)) => describe(g.generation, &end.reason),
                Some(Err(e)) => format!(
                    "the end record `{}` of generation {} is damaged: {e}",
                    GenerationEnd::path(g.generation),
                    g.generation
                ),
            };
            count = count.saturating_add(1);
            last_cause = Some(cause);
        }
        Self { count, last_cause }
    }

    /// Whether the start warns ([`FAILED_STARTS_WARNING`] or more).
    #[must_use]
    pub fn warn(&self) -> bool {
        self.count >= FAILED_STARTS_WARNING
    }

    /// Whether `max` (`maxFailedStarts`' effective value; 0 = no limit) refuses this start.
    #[must_use]
    pub fn refused_by(&self, max: u32) -> bool {
        max != 0 && self.count >= max
    }

    /// The refusal of S0 §5.5 (r30): before anything is cloned, when `max` refuses this start.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_FAILED_STARTS_LIMIT`, naming the count, the last cause and the key.
    pub fn check(&self, max: u32) -> Result<(), KrishivError> {
        if !self.refused_by(max) {
            return Ok(());
        }
        Err(KrishivStreamFailedStartsLimit {
            count: self.count.to_string(),
            key: "`krishiv.stream.recovery.maxFailedStarts`".to_owned(),
            limit: max.to_string(),
            cause: self
                .last_cause
                .clone()
                .unwrap_or_else(|| "not recorded".to_owned()),
        }
        .into())
    }
}

fn describe(generation: u32, reason: &EndReason) -> String {
    match reason {
        EndReason::Graceful => format!("generation {generation} stopped"),
        EndReason::StateReadError { file, cause } => {
            format!("generation {generation} failed to read state file `{file}`: {cause}")
        }
        EndReason::Failed { error_class } => {
            format!("generation {generation} failed with {error_class}")
        }
        EndReason::Retried => format!("generation {generation} was retried"),
    }
}

#[cfg(test)]
mod tests;
