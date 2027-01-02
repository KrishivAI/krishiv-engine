// SPDX-License-Identifier: Apache-2.0
//! Stateful processing with user functions: `transformWithState` and `applyInPandasWithState`.
//!
//! [`StatefulOperator`] is one [`StreamStateOp`](crate::StreamStateOp) for both. It buffers the rows of an
//! epoch, and at the barrier it calls the user's code through a [`ProcessorCaller`]: the initial state (first
//! epoch only), the input rows key by key, the expired timers or timed-out groups, and the end. The code reads
//! and writes its state through the [`KeyedStateServer`] it gets with each step; its writes stay in memory
//! until a checkpoint barrier commits them. The caller decides where the code runs: this module knows no Python.

mod definitions;
mod expiry;
mod group_state;
mod initial;
mod layout;
pub(crate) mod lower;
mod operator;
mod overlay;
mod server;
#[cfg(test)]
mod tests;
mod timers;

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Fields, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_exec::Result;
use krishiv_exec::rows::row_value::decode_rows;
use krishiv_plan::analyzer::OutputMode;
use krishiv_state::KeyGroup;

pub use group_state::GroupStateChange;
pub use initial::InitialRows;
pub use operator::{
    StatefulOperator, StatefulOperatorSpec, expired_values, next_due_ms, state_definitions,
};
pub use server::{
    HandleState, IteratorId, KeyedStateServer, StatePage, VariableDefinition, VariableId,
    VariableKind,
};

/// Which clock expires the timers of `transformWithState` (Spark's `TimeMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeMode {
    /// There are no timers.
    None,
    /// The batch timestamp.
    ProcessingTime,
    /// The watermark.
    EventTime,
}

impl TimeMode {
    /// The mode as Spark's error messages name it.
    #[must_use]
    pub fn spark_name(self) -> &'static str {
        match self {
            Self::None => "NoTime",
            Self::ProcessingTime => "ProcessingTime",
            Self::EventTime => "EventTime",
        }
    }
}

/// Which clock times out the groups of `applyInPandasWithState` (Spark's `GroupStateTimeout`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupStateTimeout {
    /// Groups do not time out.
    None,
    /// The batch timestamp.
    ProcessingTime,
    /// The watermark.
    EventTime,
}

/// The API a user function is written for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessorKind {
    /// `transformWithState`: named state variables and timers.
    TransformWithState(TimeMode),
    /// `applyInPandasWithState`: one state per group and its timeout.
    GroupState(GroupStateTimeout),
}

impl ProcessorKind {
    /// Whether rows at or before the watermark are dropped. Spark drops them only when the watermark is the clock of the
    /// timers or timeouts; with any other mode the code sees every row.
    #[must_use]
    pub fn drops_late_rows(self) -> bool {
        matches!(
            self,
            Self::TransformWithState(TimeMode::EventTime)
                | Self::GroupState(GroupStateTimeout::EventTime)
        )
    }
}

/// What a caller needs to know to run the user's code.
#[derive(Debug, Clone)]
pub struct ProcessorSpec {
    /// The API the code is written for.
    pub kind: ProcessorKind,
    /// Whether a state variable can have a time to live in [`TimeMode::EventTime`], measured on the watermark
    /// (`krishiv.stream.transformWithState.eventTimeTtl`). Spark refuses one.
    pub event_time_ttl: bool,
    /// The output mode of the user's call. `transformWithState` refuses a restart with another one.
    pub output_mode: OutputMode,
    /// The grouping columns.
    pub key_fields: Fields,
    /// The schema of the input rows, with the grouping columns.
    pub input_schema: SchemaRef,
    /// The schema of the rows the code returns.
    pub output_schema: SchemaRef,
    /// The schema of the initial state's rows, when there is one.
    pub initial_state_schema: Option<SchemaRef>,
}

impl ProcessorSpec {
    /// The grouping columns of `keys`, one row per key.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a key was not written with these grouping columns.
    pub fn key_columns<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a StateKey>,
    ) -> Result<Vec<ArrayRef>> {
        let rows: Vec<&[u8]> = keys.into_iter().map(|key| key.row.as_ref()).collect();
        decode_rows(&self.key_fields, &rows)
            .map_err(|error| layout::internal(format!("a grouping key cannot be read: {error}")))
    }
}

/// A grouping key as the state stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateKey {
    /// The key group.
    pub(crate) group: KeyGroup,
    /// The normalized key: equal for keys that SQL groups together, and ordered as they are.
    pub(crate) user: Bytes,
    /// The key's values.
    pub(crate) row: Bytes,
}

/// The rows of one key in a [`KeyRows`].
#[derive(Debug, Clone)]
pub struct KeySpan {
    /// The key.
    pub key: StateKey,
    /// Its rows, counted over all chunks.
    pub rows: Range<usize>,
}

/// Rows grouped by key. The rows of a key are never split over two calls.
#[derive(Debug, Clone)]
pub struct KeyRows {
    /// The rows, in the order of `keys`.
    pub chunks: Vec<RecordBatch>,
    /// The keys and their rows, one after the other.
    pub keys: Vec<KeySpan>,
}

/// A key whose timer expired or whose group timed out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiredKey {
    /// The key.
    pub key: StateKey,
    /// The time in milliseconds it was set for.
    pub expiry_ms: i64,
}

/// One call of the user's code. The keys of a call are numbered in its order for
/// [`KeyedStateServer::set_key`].
#[derive(Debug, Clone)]
pub enum Call {
    /// Rows of the initial state (`handleInitialState`).
    InitialState(KeyRows),
    /// Input rows (`handleInputRows`, or the function of `applyInPandasWithState`).
    Data(KeyRows),
    /// Expired timers in the order of their times (`handleExpiredTimer`), all of one key group.
    Timers(Vec<ExpiredKey>),
    /// Timed-out groups. Their timeouts have ended already.
    TimedOut(Vec<ExpiredKey>),
    /// All calls of the epoch are done (`transformWithState` only). It has no keys.
    Complete,
}

/// What a step of a call gave.
#[derive(Debug, Clone)]
pub enum CallStep {
    /// Rows of the output; the call goes on.
    Output(RecordBatch),
    /// The call is done.
    Done,
}

/// Runs the user's code for one task. The code ends when its caller is dropped.
pub trait ProcessorCaller: Send {
    /// Starts the code and runs its `init`, which defines the state variables.
    fn open<'a>(
        &'a mut self,
        spec: &'a ProcessorSpec,
        state: &'a mut KeyedStateServer,
    ) -> BoxFuture<'a, Result<()>>;

    /// Starts a call. The one before is done.
    ///
    /// # Errors
    /// When the code cannot be called.
    fn start(&mut self, call: Call) -> Result<()>;

    /// Runs the started call up to its next output or its end, and answers its state requests from `state`.
    fn step<'a>(&'a mut self, state: &'a mut KeyedStateServer) -> BoxFuture<'a, Result<CallStep>>;
}

/// Makes the caller of each task.
pub trait ProcessorCallerFactory: Send + Sync {
    /// The caller of one task.
    ///
    /// # Errors
    /// When the user's code cannot be run here.
    fn caller(&self) -> Result<Box<dyn ProcessorCaller>>;
}

impl<F> ProcessorCallerFactory for F
where
    F: Fn() -> Result<Box<dyn ProcessorCaller>> + Send + Sync,
{
    fn caller(&self) -> Result<Box<dyn ProcessorCaller>> {
        self()
    }
}

/// A factory shared by the tasks.
pub type SharedCallerFactory = Arc<dyn ProcessorCallerFactory>;
