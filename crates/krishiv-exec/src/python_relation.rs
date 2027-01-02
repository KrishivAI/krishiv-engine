// SPDX-License-Identifier: Apache-2.0
//! The runtime seam of the Python UDF relation kinds (design P3-T085 §3.2):
//! map, grouped map, cogrouped map, grouped aggregate (and, later, window
//! aggregate and UDTF).
//!
//! The scalar kinds keep [`PreparedUdf::call`](crate::python_eval::PreparedUdf)
//! (a column per argument in, a column out). A relation kind sees a
//! relation, so its call is a **task fed by frames**: the worker prepares
//! the call site once ([`UdfRuntime::prepare_relation`]), opens one
//! [`UdfTask`] per driver (a partition read by several drivers opens one
//! task per driver, an empty one none), sends it the driver's rows as
//! [`Frame`]s and reads whatever batches it yields. Output rows are not
//! aligned to input rows.
//!
//! [`Frame`] mirrors Spark's grouped wire form (`PythonArrowInput.scala`
//! L251-300 at v4.2.0): a group's batches, cut by
//! `spark.sql.execution.arrow.maxRecordsPerBatch` (and
//! `maxBytesPerBatch`), then a marker. A map task gets batches then
//! [`Frame::End`]; a grouped task ends each group with
//! [`Frame::EndGroup`]; a cogrouped task gets a key's left rows (side 0),
//! then its right rows (side 1), then `EndGroup`. The embedded runtime
//! (PR-48) and the worker pool (PR-26c) carry the same frames: one
//! protocol, two transports.
//!
//! **Keys.** A grouped or cogrouped kind's frames lead with the
//! [`RelationCallSpec::key_count`] key columns (computed keys included),
//! then the side's data columns: Spark's layout
//! (`PandasGroupUtils.resolveArgOffsets`), from which the Python side builds
//! `key` for `f(key, pdf)` and the frame from the rest. Every row of a
//! group has the same key values.
//!
//! **Cogroup sides.** Every key gets a frame for both sides: a side without
//! rows for a key gets one zero-row [`Frame::Batch`] (its columns' names and
//! types in the batch's schema, as [`RelationCallSpec::input_names`] and
//! [`RelationCallSpec::input_types`] list them), so the Python side builds
//! Spark's empty DataFrame for it. The side order stays left then right.
//!
//! [`UdfRuntime::prepare_relation`] has a default that refuses with
//! `KRISHIV_UDF_NOT_AVAILABLE`, so a runtime that implements only the
//! scalar kinds keeps compiling and a plan calling a relation kind fails
//! on it as on a worker without a runtime.
//!
//! [`UdfRuntime::prepare_relation`]: crate::python_eval::UdfRuntime::prepare_relation

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::InternalError;
use krishiv_memory::MemoryPool;
use krishiv_plan::PythonEvalType;
use krishiv_types::DataType;

use crate::context::TaskContext;
use crate::error::Result;
use crate::views::compact_views;

mod admit;
mod lane;
mod pair;
mod schema_check;
mod shape;
pub(crate) mod sink;

pub use schema_check::{SchemaCheck, VALIDATE_SCHEMA};
pub use shape::RelationShape;
pub use sink::{DEFAULT_WINDOW, InputColumn, RelationLane, RelationLimits, RelationSink};

/// What a runtime prepares one relation call site from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationCallSpec {
    /// The UDF's canonical (lower-case) name.
    pub name: String,
    /// The registration version the plan was analyzed with.
    pub version: u32,
    /// How it is converted and called (a relation kind).
    pub eval_type: PythonEvalType,
    /// Whether tasks may run concurrently.
    pub thread_safe: bool,
    /// The Spark types of the columns of each side's frames, in frame
    /// order: one side, two for a cogroup. A grouped kind's frames lead
    /// with its [`Self::key_count`] key columns, then the side's data
    /// columns.
    pub input_types: Vec<Vec<DataType>>,
    /// The names of the columns of each side's frames, as
    /// [`Self::input_types`] orders them: what an empty side's DataFrame is
    /// built from. Names need not be unique: a column key is also a data
    /// column (`groupBy("a")` gives `a, a, b`), so a runtime splits the
    /// columns by [`Self::key_count`], never by name.
    pub input_names: Vec<Vec<String>>,
    /// The grouping keys (0 for a map kind and an aggregate's arguments):
    /// the leading columns of every side's frames. With [`Self::arity`]
    /// what the Python side needs to call `f(pdf)` or `f(key, pdf)`.
    pub key_count: usize,
    /// The data columns of a side's frames, keys excluded (the first
    /// side's for a cogroup; the other's is its `input_types` length less
    /// `key_count`).
    pub arity: usize,
    /// The declared result: names and Spark types, one per column.
    pub output_names: Vec<String>,
    /// The declared result's Spark types.
    pub output_types: Vec<DataType>,
    /// The Arrow schema the task's batches must have: the declared types'
    /// client forms (decimals on `Decimal128`, strings and binaries as
    /// views), as [`UdfCallSpec::return_arrow`](crate::python_eval::UdfCallSpec).
    pub output_arrow: SchemaRef,
    /// The runner configuration (Spark's `PythonRunner` conf): the session's
    /// explicit settings the Python side reads.
    pub conf: RunnerConf,
    /// A Python table function's call (eval types 300, 301, 302): its
    /// arguments, partitioning and `analyze` result. `None` for every other
    /// kind.
    pub udtf: Option<crate::python_udtf::UdtfCall>,
    /// The call of a stateful kind (eval types 208 and 211 to 214), `None` for every other: the task keeps
    /// a state per key while it runs. With an initial state side 0 is its rows and side 1 the input's.
    pub stateful: Option<StatefulCall>,
}

/// What a stateful Python UDF is called with, besides its rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatefulCall {
    /// The API the UDF is written for.
    pub kind: krishiv_plan::StatefulKind,
    /// Whether a state variable can have a time to live in event time
    /// (`krishiv.stream.transformWithState.eventTimeTtl`).
    pub event_time_ttl: bool,
    /// The output mode the call names.
    pub output_mode: krishiv_plan::analyzer::OutputMode,
}

/// The settings a Python runner reads (Spark's runner conf).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RunnerConf {
    /// `spark.sql.execution.arrow.maxRecordsPerBatch`: most rows per frame;
    /// 0 is no limit.
    pub max_records_per_batch: usize,
    /// `spark.sql.execution.arrow.maxBytesPerBatch`: a frame ends at the
    /// row that brings its columns to this many bytes (at least one row);
    /// 0 is no limit.
    pub max_bytes_per_batch: usize,
    /// Every explicit session setting, by key.
    pub settings: BTreeMap<String, String>,
}

/// One message to a [`UdfTask`].
#[derive(Debug, Clone)]
pub enum Frame {
    /// Rows of the current group (of the partition, for a map kind); for
    /// a cogroup, zero rows for a side the key has no rows on.
    Batch {
        /// The relation the rows come from: 0, or 1 for a cogroup's right.
        side: u8,
        /// The rows, every column in its client form.
        batch: RecordBatch,
    },
    /// The current group has no more rows.
    EndGroup,
    /// The partition has no more rows: the last frame.
    End,
}

/// `frames` (one or more of one schema) as one batch that shares no buffer with them, for a runtime that keeps rows:
/// a frame is a slice of its input batch, whose whole buffers it would keep.
///
/// # Errors
/// `INTERNAL_ERROR` when the frames differ in their columns' types or do not fit one batch.
pub fn joined_frames(frames: &[RecordBatch]) -> Result<RecordBatch> {
    let failed = |e| InternalError {
        message: format!("joining the frames of a Python UDF: {e}"),
    };
    let Some(first) = frames.first() else {
        return Err(InternalError {
            message: "no frames of a Python UDF to join".to_owned(),
        }
        .into());
    };
    let rows = if frames.len() == 1 {
        // `concat` of one batch is that batch.
        let all =
            UInt32Array::from_iter_values(0..u32::try_from(first.num_rows()).unwrap_or(u32::MAX));
        arrow_select::take::take_record_batch(first, &all).map_err(failed)?
    } else {
        arrow_select::concat::concat_batches(&first.schema(), frames).map_err(failed)?
    };
    let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
    let columns = rows.columns().iter().cloned().map(compact_views).collect();
    Ok(RecordBatch::try_new_with_options(rows.schema(), columns, &options).map_err(failed)?)
}

/// The bytes of a frame's own rows once [`joined_frames`] copied them, for a runtime that charges the frames it keeps:
/// not the whole buffers of the input batch it is a slice of, also inside lists and maps.
#[must_use]
pub fn frame_bytes(frame: &RecordBatch) -> usize {
    frame.columns().iter().map(crate::views::row_bytes).sum()
}

/// One prepared relation call site.
pub trait PreparedRelationUdf: Send + Sync {
    /// One task per driver: the frames in, the result batches out.
    ///
    /// `slot` is one slot of a grant of [`Self::capacity`]'s slots (`None`
    /// when that is `None`); the task holds it until it ends, so a runtime
    /// whose tasks hold a scarce resource for their whole life (a worker
    /// process) never starts one behind its own tasks.
    ///
    /// # Errors
    /// What the runtime raises starting it.
    fn open(&self, slot: Option<RelationSlot>) -> Result<Box<dyn UdfTask>>;

    /// [`Self::open`], with the memory the runtime needs outside the engine
    /// (a worker process) reserved in `pool`, the query's. A runtime that
    /// keeps no such memory ignores `pool`. `context` builds a task context
    /// of the query with its own memory consumer, for a runtime whose task
    /// drives an operator of its own (a stateful processor); `None` if the
    /// task runs outside a query.
    ///
    /// # Errors
    /// As [`Self::open`].
    fn open_in(
        &self,
        pool: &Arc<dyn MemoryPool>,
        slot: Option<RelationSlot>,
        context: Option<&dyn Fn() -> Arc<TaskContext>>,
    ) -> Result<Box<dyn UdfTask>> {
        let _ = (pool, context);
        self.open(slot)
    }

    /// The capacity hint (design P3-T085 §3.3a): the slots every task of
    /// this call site needs one of, shared with the runtime's other call
    /// sites of the session; `None` when tasks are not bounded.
    ///
    /// A driver opens all its lanes' tasks at once, so it takes one slot per
    /// lane together ([`RelationSlots::poll_take`]), or parks until slots
    /// free: a task that waits for a slot while its peers wait for frames
    /// would hang the driver.
    ///
    /// Identity contract: call sites that share slots return clones of the
    /// same `Arc`; the operator groups a driver's lanes by its pointer, so a
    /// fresh `Arc` per call splits one driver into groups of one.
    fn capacity(&self) -> Option<Arc<dyn RelationSlots>> {
        None
    }
}

/// The slots of a runtime whose relation tasks are bounded (the pool's
/// workers of one session).
pub trait RelationSlots: Send + Sync {
    /// The most tasks that can be open at once.
    fn limit(&self) -> usize;

    /// `n` slots at once, or none: `Pending` (the waker registered, woken
    /// when slots may have freed) while they cannot be granted. `ticket` is
    /// the caller's place in the queue: the runtime sets it when the caller
    /// first waits and clears it on the grant; the caller keeps it between
    /// polls and drops it when it stops waiting, so grants can go in arrival
    /// order without a dropped waiter blocking the queue.
    ///
    /// # Errors
    /// When `n` is over [`Self::limit`]: the driver could never start, so it
    /// fails with a classed error naming the setting that bounds it.
    fn poll_take(
        &self,
        n: usize,
        ticket: &mut Option<RelationTicket>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Vec<RelationSlot>>>;
}

/// A waiter's place in a [`RelationSlots`] queue; dropping it leaves the
/// queue. Opaque to the operator.
pub struct RelationTicket(Box<dyn Any + Send + Sync>);

impl RelationTicket {
    /// A ticket holding `inner`, which leaves the queue when it drops.
    pub fn new(inner: impl Any + Send + Sync) -> Self {
        Self(Box::new(inner))
    }

    /// What [`Self::new`] was given, for the runtime that made it.
    #[must_use]
    pub fn into_inner(self) -> Box<dyn Any + Send + Sync> {
        self.0
    }
}

impl fmt::Debug for RelationTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RelationTicket")
    }
}

/// One slot of a [`RelationSlots`] grant: what the runtime frees (and wakes
/// waiters on) when it is dropped. Opaque to the operator.
pub struct RelationSlot(Box<dyn Any + Send + Sync>);

impl RelationSlot {
    /// A slot holding `inner`, which frees the slot when it drops.
    pub fn new(inner: impl Any + Send + Sync) -> Self {
        Self(Box::new(inner))
    }

    /// What [`Self::new`] was given, for the runtime that made it.
    #[must_use]
    pub fn into_inner(self) -> Box<dyn Any + Send + Sync> {
        self.0
    }
}

impl fmt::Debug for RelationSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RelationSlot")
    }
}

/// A running relation call. The two methods may be awaited at once (the
/// operator sends while it reads, so a runtime may wait for its results to
/// be taken before it takes more frames); each is awaited by one caller at a
/// time. The work runs off the caller, on the runtime's own threads:
/// polling only moves frames and batches. Dropping the task cancels it.
///
/// Both take `&self` (and the task is `Sync`) so the operator can await
/// them at once; the operator polls their futures while it holds a lock of
/// its own, so a runtime must not call back into the operator from them.
pub trait UdfTask: Send + Sync {
    /// Queues `frame`; waits while the task's bounded input window is full.
    /// A task that ended well before the frame (its UDF stopped reading)
    /// drops it.
    ///
    /// # Errors
    /// The task's failure (a Python error, a crashed worker).
    fn send(&self, frame: Frame) -> BoxFuture<'_, Result<()>>;

    /// The next result batch (the client forms of the declared types);
    /// `None` once [`Frame::End`] is processed and every result was read.
    ///
    /// # Errors
    /// The task's failure.
    fn next(&self) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
}

impl fmt::Debug for dyn UdfTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UdfTask")
    }
}

#[cfg(test)]
mod slot_tests;
#[cfg(test)]
mod tests;
