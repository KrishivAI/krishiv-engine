// SPDX-License-Identifier: Apache-2.0
//! The grouped map that keeps state between the batches of a streaming query
//! ([`PlanNode::StatefulMap`](super::PlanNode::StatefulMap)): `transformWithState`,
//! `transformWithStateInPandas` and `applyInPandasWithState`.
//!
//! The time mode and the timeout here are the plan's own; the streaming lowering maps them to the
//! operator's. An event-time column of the output (`eventTimeColumnName`) has no field: the front ends
//! refuse it.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, StatefulProcessorUnknownTimeMode};
use krishiv_types::DataType;

use super::LogicalPlan;
use crate::analyzer::OutputMode;
use crate::{BoundColumn, Expr, PythonUdfRef};

/// A Python UDF over each group's rows and the state kept for its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatefulMap {
    /// Input.
    pub input: Arc<LogicalPlan>,
    /// Grouping keys over `input`; empty means one group.
    pub keys: Vec<Arc<Expr>>,
    /// The rows the state starts from (`transformWithState*` only).
    pub initial_state: Option<InitialState>,
    /// The registered UDF.
    pub udf: PythonUdfRef,
    /// The declared result columns.
    pub output: Vec<BoundColumn>,
    /// The output mode the call names, which is not the query's.
    pub output_mode: OutputMode,
    /// Which of the two APIs the UDF is written for.
    pub kind: StatefulKind,
}

/// The initial state of a [`StatefulMap`]: a batch relation, grouped as the input is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitialState {
    /// The relation.
    pub input: Arc<LogicalPlan>,
    /// Its grouping keys.
    pub keys: Vec<Arc<Expr>>,
}

/// The API of a [`StatefulMap`]'s UDF, with what only that API declares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatefulKind {
    /// `transformWithState` and `transformWithStateInPandas`: a processor with named states and timers.
    TransformWithState(TimeMode),
    /// `applyInPandasWithState`: a function with one state row per key and a timeout.
    GroupState {
        /// The declared type of the state, a struct.
        state: DataType,
        /// What the timeout of a key is measured in.
        timeout: GroupStateTimeout,
    },
}

/// What the timers of `transformWithState` are measured in (Spark's `TimeMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimeMode {
    /// No timers.
    None,
    /// The time of the batch.
    ProcessingTime,
    /// The watermark.
    EventTime,
}

impl TimeMode {
    /// The mode `name` names, in any case.
    ///
    /// # Errors
    /// `STATEFUL_PROCESSOR_UNKNOWN_TIME_MODE` for any other name.
    pub fn parse(name: &str) -> Result<Self, KrishivError> {
        [Self::None, Self::ProcessingTime, Self::EventTime]
            .into_iter()
            .find(|m| m.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                StatefulProcessorUnknownTimeMode {
                    time_mode: name.to_owned(),
                }
                .into()
            })
    }

    /// The mode's name as `timeMode` takes it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ProcessingTime => "processingTime",
            Self::EventTime => "eventTime",
        }
    }
}

/// What the timeout of `applyInPandasWithState` is measured in (Spark's `GroupStateTimeout`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupStateTimeout {
    /// Keys do not time out.
    None,
    /// The time of the batch.
    ProcessingTime,
    /// The watermark.
    EventTime,
}

impl GroupStateTimeout {
    /// The timeout `name` names, spelled exactly as `timeoutConf` takes it.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        [Self::None, Self::ProcessingTime, Self::EventTime]
            .into_iter()
            .find(|t| t.name() == name)
    }

    /// The timeout's name as `timeoutConf` takes it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "NoTimeout",
            Self::ProcessingTime => "ProcessingTimeTimeout",
            Self::EventTime => "EventTimeTimeout",
        }
    }
}

impl StatefulKind {
    /// The Python call's name, without its Pandas or `Row` form.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::TransformWithState(_) => "transformWithState",
            Self::GroupState { .. } => "applyInPandasWithState",
        }
    }

    /// The name of the time mode or of the timeout.
    #[must_use]
    pub const fn time_name(&self) -> &'static str {
        match self {
            Self::TransformWithState(mode) => mode.name(),
            Self::GroupState { timeout, .. } => timeout.name(),
        }
    }
}

impl StatefulMap {
    /// The grouping keys, then those of the initial state.
    pub fn keys(&self) -> impl Iterator<Item = &Arc<Expr>> {
        self.keys
            .iter()
            .chain(self.initial_state.iter().flat_map(|i| &i.keys))
    }

    /// As [`StatefulMap::keys`], to rewrite.
    pub fn keys_mut(&mut self) -> impl Iterator<Item = &mut Arc<Expr>> {
        self.keys
            .iter_mut()
            .chain(self.initial_state.iter_mut().flat_map(|i| &mut i.keys))
    }
}
