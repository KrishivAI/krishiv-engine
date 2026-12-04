// SPDX-License-Identifier: Apache-2.0
//! The sink of the Python relation nodes (`PythonMap`, `PythonGroupMap`,
//! `PythonCoGroupMap`, `PythonAggregate`; design P3-T085 §3.1-§3.2).
//!
//! **Shape.** As `PythonEval`'s (P2-T059): a pipeline break whose sink sends
//! the input to the runtime and returns at once, and whose results are kept
//! in a shared plan's list (`crate::shared`: memory under the driver's
//! consumer, spilled under pressure) that a `SharedSource` reads after
//! `finalize`. Compute workers never run Python and never wait inside
//! `sink`: each driver opens one [`UdfTask`](super::UdfTask) per lane (one
//! UDF; an aggregate has a lane per call) at its first frame, queues frames,
//! and while a lane's bounded window of frames in flight is full returns
//! [`SinkStatus::Blocked`], whose future moves frames and results until the
//! window has room. Unlike `PythonEval`, output rows are not aligned to
//! input rows: a task's batches are stored as it yields them, by `sink` and
//! then by `finalize` while the tasks finish.
//!
//! **Groups.** The planner sorts a grouped input by its keys after a hash
//! exchange on them (one partition without keys), so each driver sees a
//! key's rows together; the sink cuts groups where the key changes
//! (compared as the sort compares them, floats canonical) and ends each
//! with [`Frame::EndGroup`]. A cogroup's input is both relations in one
//! stream sorted by key then side: a key's left rows, then its right rows;
//! a side without rows for a key gets one zero-row frame.
//! Rows are cut into frames of `maxRecordsPerBatch` rows (and, when set,
//! closed by the row that brings the frame's columns to `maxBytesPerBatch`
//! bytes as Spark's Arrow writer sizes them; the columns evaluated to size
//! a frame are its columns) or at the end of their group or side, as Spark
//! cuts a group's Arrow stream; a group is never held whole. A grouped
//! aggregate's rows are not cut by either limit (Spark sends each group as
//! one batch): they go as each input batch brings them.
//!
//! **Window.** The window bounds the frames queued per lane and is checked
//! frame by frame: input rows cut but not framed yet wait in the driver's
//! backlog (raw rows, reserved), are framed as the window frees, and the
//! driver is `Blocked` while a lane's window is full or cuts wait: its
//! future frames the backlog as the windows free, so no input is taken
//! before the backlog drained and the cuts held stay within about one
//! input batch.
//!
//! **Memory (I11).** Every byte the sink holds is reserved in the driver's
//! consumer: input rows held or in the backlog, queued frames (an input
//! batch's one reservation, shared by every cut and frame that slices it
//! and released with the last of them, since a slice keeps the whole
//! batch's buffers; and what a frame's columns hold beyond those rows: a computed
//! argument's result, a client form's copy), the results a task
//! yielded until they are stored (`lane.rs`: a refused result stops the
//! task's reads until reserved), and an aggregate's pending group keys
//! (`pair.rs`). A refusal in `sink` returns `NeedMemory` before the input
//! is taken, so the retry is exact. In `finalize` a refused map or grouped
//! result is stored as the others, written to a spill file when the pool
//! is full; an aggregate's refused value waits for its memory while the
//! other lanes move, which hold at most one result batch past it while it
//! has frames to take (`lane.rs`, Peers). A stored result's bytes pass to the store's
//! reservation through the consumer's credit, never counted twice.
//!
//! **Slots.** A runtime whose tasks are bounded (the worker pool) gives a
//! capacity hint; a driver opens its lanes' tasks together once it holds a
//! slot for each, or stays `Blocked` until slots free, and a driver needing
//! more than the runtime ever has fails at once (`admit.rs`). A driver that
//! combined still holds its tasks' slots until they end, so while a driver
//! waits for slots its `Blocked` future also polls the combined drivers'
//! pumps: their `End` frames go out and their results come in before
//! `finalize`, and their slots free (design P3-T085 §3.3a). A combined
//! result the pool refuses makes the waiting driver's next `sink` return
//! `NeedMemory`, so the arbitrator spills or aborts rather than the query
//! hanging. The registry of combined drivers is this operator's, while the
//! slots are the session's: a driver waiting for slots held by another
//! operator's combined driver relies on that operator's own waiting drivers
//! or its `finalize` to move them (operators of one query run as separate
//! pipelines, each with drivers of its own; no trace found where neither
//! comes).
//! Below an operator with a flush phase (a Python window's frame counts, a
//! hash probe) a driver holding slots waits at that operator's barrier for
//! every other driver before it combines, so there a driver waiting for
//! slots is never `Blocked`: it takes its input into its reserved backlog
//! (a refusal is `NeedMemory`), reaches the barrier, and `finalize` frames
//! the backlog once slots free (`TaskContext::flush_below`).
//!
//! **Wakers.** No poll here uses a waker nobody listens to (review round
//! 4). Polls made by `sink` and `combine` (lanes, framing, slot requests)
//! register the driver's own waker (`DriverWake`), which remembers an event
//! and passes it to whichever future waits for the driver next (its
//! `Blocked` future or `finalize`'s `wait`). A pump waiting for a frame or
//! for its refused result to be reserved is woken by whoever queues the
//! frame or moves the result (`lane.rs` `wake_pump`). A driver that combines
//! gives up its place in a slot queue (`finalize` asks again), so no place is
//! held by a driver nobody polls. A `Blocked` future that leaves a combined
//! driver's result refused (the pool had no room for it) ends, so the next
//! `sink` asks for the memory: memory freeing is no event a waker can wait
//! for, the driver's memory request is.
//!
//! **Errors and cancellation.** The first failure of a task fails the
//! query. Dropping the state (query end, cancel, error) drops every task,
//! which cancels it, and every reservation.

use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_row::OwnedRow;
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivPythonUdfResultMismatch};
use krishiv_memory::{ConsumerHandle, Reservation, SpillScope};
use krishiv_types::batch::Batch;

use super::admit::poll_admit;
use super::lane::{FrameMem, Lane, SharedMem};
use super::pair::{self, Pending};
use super::{Frame, PreparedRelationUdf};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus};
use crate::operators::{KeyEncoder, ScalarExpr, SortKey, global_ref, local_mut};
use crate::shared::SharedSink;
use crate::sync::{AtomicBool, Mutex, Ordering, lock, register, wake_all};

/// How a relation node's input reaches its tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationShape {
    /// Every row of the partition, in batches, then [`Frame::End`]
    /// (`mapInPandas`, `mapInArrow`).
    Map,
    /// Groups of equal `keys` (input columns), each ended by
    /// [`Frame::EndGroup`]; no keys is one group.
    Grouped {
        /// The key columns.
        keys: Vec<usize>,
    },
    /// Two relations in one stream sorted by `keys` then the `side` column
    /// (0 left, 1 right): per key, the left rows then the right rows.
    CoGrouped {
        /// The key columns.
        keys: Vec<usize>,
        /// The column (`INT`) naming each row's relation.
        side: usize,
    },
    /// As [`Self::Grouped`]; each lane's task yields one value per group,
    /// and the output is the values of `key_values` in the group's first
    /// row, then one column per lane.
    Aggregate {
        /// The columns groups are compared by (a collated key's comparison
        /// key).
        keys: Vec<usize>,
        /// The key columns the output shows, as many as `keys`.
        key_values: Vec<usize>,
    },
    /// Each lane's task yields one value per input row, in input order, in
    /// batches of any size: the output is every input column, then one
    /// column per lane (Spark's window aggregate and scalar iterator kinds,
    /// whose JVM side queues the input rows and joins each with its result:
    /// `ArrowWindowPythonEvaluatorFactory.scala` L235-390,
    /// `EvalPythonEvaluatorFactory` at v4.2.0). With `keys`, groups of equal
    /// keys each ended by [`Frame::EndGroup`] (a window's partitions; no keys
    /// is one group); without, the partition's batches then [`Frame::End`]
    /// (a scalar iterator).
    Aligned {
        /// The group key columns, if the rows come in groups.
        keys: Option<Vec<usize>>,
    },
}

impl RelationShape {
    fn keys(&self) -> Option<&[usize]> {
        match self {
            Self::Map => None,
            Self::Grouped { keys }
            | Self::CoGrouped { keys, .. }
            | Self::Aggregate { keys, .. } => Some(keys),
            Self::Aligned { keys } => keys.as_deref(),
        }
    }

    /// Whether each lane yields values the sink joins with rows it keeps
    /// (`pair.rs`): one per group, or one per row.
    fn paired(&self) -> bool {
        matches!(self, Self::Aggregate { .. } | Self::Aligned { .. })
    }

    /// What one value of a paired lane stands for, in errors.
    fn unit(&self) -> &'static str {
        if matches!(self, Self::Aligned { .. }) {
            "row"
        } else {
            "group"
        }
    }
}

/// One UDF of a relation node: the prepared call site and the columns of its
/// frames, per side (expressions over the input; a column read for a map or
/// grouped kind, an argument for an aggregate).
pub struct RelationLane {
    /// The UDF's name, for errors.
    pub name: String,
    /// The prepared call site.
    pub udf: Arc<dyn PreparedRelationUdf>,
    /// Each side's frame columns, evaluated over the input.
    pub sides: Vec<Vec<Arc<dyn ScalarExpr>>>,
    /// Each side's frame column names.
    pub names: Vec<Vec<String>>,
    /// The Arrow types the task's batches must have (client forms), one per
    /// result column.
    pub client: Vec<ArrowType>,
}

impl fmt::Debug for RelationLane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelationLane")
            .field("name", &self.name)
            .field("sides", &self.sides)
            .field("names", &self.names)
            .field("client", &self.client)
            .finish_non_exhaustive()
    }
}

/// Frames in flight per lane when nothing else is configured.
pub const DEFAULT_WINDOW: usize = 4;

/// The sink side of a Python relation node.
pub struct RelationSink {
    shape: RelationShape,
    /// Shared with the drivers' `Blocked` futures, which frame with them.
    lanes: Arc<[RelationLane]>,
    encoder: Option<Arc<KeyEncoder>>,
    /// The output (canonical carriers).
    schema: SchemaRef,
    /// An aggregate's key columns, as their rows are kept.
    key_schema: Option<SchemaRef>,
    input: SchemaRef,
    max_rows: usize,
    max_bytes: usize,
    window: usize,
    store: Arc<SharedSink>,
}

impl fmt::Debug for RelationSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelationSink")
            .field("shape", &self.shape)
            .field("lanes", &self.lanes)
            .field("max_rows", &self.max_rows)
            .field("window", &self.window)
            .finish_non_exhaustive()
    }
}

/// Batching and buffering limits of a [`RelationSink`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationLimits {
    /// Most rows per frame; 0 is no limit.
    pub max_rows: usize,
    /// The bytes that end a frame: its rows up to the one that brings its
    /// columns to them (Spark's `maxBytesPerBatch`); 0 is no limit.
    pub max_bytes: usize,
    /// Frames in flight per lane before the driver blocks.
    pub window: usize,
}

impl RelationSink {
    /// A sink over input of `input` running `lanes` as `shape` says; its
    /// rows have `schema` (canonical carriers). Finished rows spill to
    /// `scope`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for lanes that do not fit the shape;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a key type that cannot be compared.
    pub fn try_new(
        input: SchemaRef,
        shape: RelationShape,
        lanes: Vec<RelationLane>,
        schema: SchemaRef,
        limits: RelationLimits,
        scope: Option<SpillScope>,
    ) -> Result<Arc<Self>> {
        let sides = match shape {
            RelationShape::CoGrouped { .. } => 2,
            _ => 1,
        };
        if lanes.is_empty()
            || lanes
                .iter()
                .any(|l| l.sides.len() != sides || l.names.len() != sides)
        {
            return Err(internal(
                "Python relation lanes do not fit their shape".to_owned(),
            ));
        }
        let encoder = match shape.keys() {
            Some(keys) => {
                let keys: Vec<SortKey> = keys.iter().map(|&k| SortKey::asc(k)).collect();
                Some(KeyEncoder::new(&input, &keys)?)
            }
            None => None,
        };
        let key_schema = match &shape {
            RelationShape::Aggregate { keys, key_values } => {
                if key_values.len() != keys.len() {
                    return Err(internal(
                        "a Python aggregate's key values do not match its keys".to_owned(),
                    ));
                }
                let fields: Vec<Field> = key_values
                    .iter()
                    .map(|&k| {
                        input
                            .fields()
                            .get(k)
                            .map(|f| (**f).clone())
                            .ok_or_else(|| internal(format!("key column {k} out of range")))
                    })
                    .collect::<Result<_>>()?;
                Some(Arc::new(Schema::new(fields)))
            }
            // The rows are kept whole.
            RelationShape::Aligned { .. } => Some(Arc::clone(&input)),
            _ => None,
        };
        Ok(Arc::new(Self {
            shape,
            lanes: lanes.into(),
            encoder,
            store: SharedSink::new(Arc::clone(&schema), scope),
            schema,
            key_schema,
            input,
            max_rows: limits.max_rows,
            max_bytes: limits.max_bytes,
            window: limits.window.max(1),
        }))
    }

    /// The output schema.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Input rows cut into what a lane's task gets, not framed yet.
enum Cut {
    /// Rows of one side (zero for a cogroup side without rows), with the
    /// reservation of their bytes.
    Rows {
        side: u8,
        rows: RecordBatch,
        memory: Vec<SharedMem>,
        /// The frames' columns of every lane (in lane order) when they were
        /// already evaluated to size the frame (`maxBytesPerBatch`).
        columns: Option<Vec<ArrayRef>>,
    },
    EndGroup,
    End,
}

/// One driver's state (and, after `combine`, what `finalize` finishes).
struct Driver {
    lanes: Vec<Lane>,
    /// A finished batch the store could not take yet (it asked for
    /// memory), with the memory of the results it came from.
    ready: Option<(Batch, Vec<Reservation>)>,
    partition: u32,
    /// The key of the open group's last row seen.
    current: Option<OwnedRow>,
    /// A group is open (grouped shapes).
    group_open: bool,
    /// Rows of the open group (and side) not cut yet.
    held: Vec<RecordBatch>,
    held_rows: usize,
    held_side: u8,
    /// The cogroup sides the open group has rows on.
    sides_seen: [bool; 2],
    /// Grows the reservation of each input batch (and of sized frame
    /// columns); empty between calls.
    input_bytes: Reservation,
    /// The reservations of the input batches the held rows slice. A slice
    /// keeps all of its batch's buffers alive, so every cut of a batch
    /// shares the batch's one reservation, freed with its last slice.
    held_mem: Vec<SharedMem>,
    /// Cut, waiting for room in the lanes' windows (shared with the
    /// driver's `Blocked` future, which frames it as the windows free).
    feed: Arc<Mutex<Feed>>,
    /// Memory reserved for the next frame's copies (`finalize` waits for
    /// it; `sink` asks the driver for it).
    spare: Reservation,
    /// In `finalize`, the bytes the next frame's copies wait for (0: none).
    wants: usize,
    /// An aggregate's groups waiting for their values.
    pending: Pending,
    /// In `finalize`, the backlog waits for the runtime's slots.
    awaiting_slots: bool,
    /// The waker every poll of the driver's lanes, framing and slot requests
    /// registers when no future of its own polls them (`sink`, `combine`,
    /// `finalize`): an event it gets is remembered and passed to the future
    /// that waits for the driver next (its `Blocked` future, `finalize`'s
    /// `wait`). No poll in this operator uses a waker nobody listens to
    /// (review round 4).
    wake: Arc<DriverWake>,
}

/// The waker of one driver's polls outside its futures (see [`Driver::wake`]).
struct DriverWake {
    woken: AtomicBool,
    /// The waker of the future waiting for the driver now.
    waker: Mutex<Option<Waker>>,
}

impl DriverWake {
    /// The waker its events go to from now on (the poll of a future that
    /// waits for the driver); whether one came since the last call.
    fn listen(&self, waker: &Waker) -> bool {
        *lock(&self.waker) = Some(waker.clone());
        self.woken.swap(false, Ordering::SeqCst)
    }
}

impl DriverWake {
    fn new() -> Self {
        Self {
            woken: AtomicBool::new(false),
            waker: Mutex::new(None),
        }
    }
}

impl Wake for DriverWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::SeqCst);
        let waker = lock(&self.waker).clone();
        if let Some(w) = waker {
            w.wake();
        }
    }
}

/// A driver's backlog, shared with its `Blocked` future.
struct Feed {
    /// Cut, not framed yet.
    backlog: VecDeque<Cut>,
    /// A failure of the `Blocked` future's framing: the next call's error.
    failed: Option<KrishivError>,
    /// The driver's places in the runtimes' slot queues while it waits
    /// for slots (`admit.rs`); dropped with the state.
    tickets: Vec<Option<super::RelationTicket>>,
    /// The driver's waker ([`Driver::wake`]), for its `Blocked` future.
    wake: Arc<DriverWake>,
}

/// What [`flush_feed`] stopped at.
#[derive(Clone, Copy)]
enum Flushed {
    /// The backlog is empty.
    All,
    /// A lane's window is full.
    Window,
    /// The next frame's copies need this many more bytes.
    Memory(usize),
    /// The lanes' tasks wait for the runtime's slots (the context's waker
    /// is woken when slots free).
    Slots,
}

/// One driver's sink state.
struct RelLocal {
    store: LocalState,
    driver: Driver,
    /// The driver's consumer, whose credit hands results to the store.
    consumer: Arc<ConsumerHandle>,
}

/// The global state: the store's, and what drivers left.
struct RelGlobal {
    store: GlobalState,
    leftover: Mutex<Vec<Driver>>,
    /// The lanes of the drivers that combined, polled by a driver waiting
    /// for slots (their tasks hold them until they end).
    combined: Arc<Mutex<Combined>>,
    /// An operator below has a flush phase ([`TaskContext::flush_below`]):
    /// a driver holding slots may wait at its barrier for a driver waiting
    /// for those slots, so a driver waiting for slots keeps taking input.
    flush_below: bool,
}

/// The drivers that combined, as the drivers waiting for slots see them.
#[derive(Default)]
struct Combined {
    /// Their lanes.
    lanes: Vec<Lane>,
    /// Their backlogs (what `combine` could not frame: a window was full,
    /// or the pool refused a frame's copies), with their lanes and
    /// partitions. A driver waiting for slots frames them where their tasks
    /// are open ([`frame_combined`]), so a combined driver's `End` reaches
    /// its tasks, and their slots free, before `finalize` (which waits for
    /// the waiting driver).
    feeds: Vec<CombinedFeed>,
    /// The `Blocked` futures waiting for slots, woken when a driver
    /// combines (its lanes are theirs to poll from then on).
    parked: Vec<Waker>,
}

/// A combined driver's backlog, its lanes and its partition.
type CombinedFeed = (Arc<Mutex<Feed>>, Vec<Lane>, u32);

/// A run of input rows within one group and side.
struct Run {
    start: usize,
    len: usize,
    /// It starts a group (its first row's key differs from the open one).
    new_group: bool,
    side: u8,
}

impl RelationSink {
    /// The runs of `batch` and the key of its last row: rows of one group
    /// and side, in order.
    fn runs(
        &self,
        batch: &RecordBatch,
        current: Option<&OwnedRow>,
    ) -> Result<(Vec<Run>, Option<OwnedRow>)> {
        let n = batch.num_rows();
        let sides: Option<&arrow_array::Int32Array> = match &self.shape {
            RelationShape::CoGrouped { side, .. } => Some(
                batch
                    .column(*side)
                    .as_any()
                    .downcast_ref()
                    .ok_or_else(|| internal("a cogroup side column is not INT".to_owned()))?,
            ),
            _ => None,
        };
        let side_of = |i: usize| -> u8 { sides.map_or(0, |s| u8::from(s.value(i) != 0)) };
        let Some(encoder) = &self.encoder else {
            let run = Run {
                start: 0,
                len: n,
                new_group: false,
                side: 0,
            };
            return Ok((vec![run], None));
        };
        let rows = encoder.encode(batch)?;
        let mut runs: Vec<Run> = Vec::new();
        for i in 0..n {
            let new_group = if i == 0 {
                current.is_none_or(|c| c.row() != rows.row(0))
            } else {
                rows.row(i) != rows.row(i - 1)
            };
            let side = side_of(i);
            match runs.last_mut() {
                Some(r) if !new_group && r.side == side => r.len += 1,
                _ => runs.push(Run {
                    start: i,
                    len: 1,
                    new_group,
                    side,
                }),
            }
        }
        let last = n.checked_sub(1).map(|i| rows.row(i).owned());
        Ok((runs, last.or_else(|| current.cloned())))
    }

    /// The frame of `lane` over `rows` (one side): its columns evaluated,
    /// in their client forms; and the bytes they hold beyond the rows'
    /// buffers (a computed argument's result, a client form's copy).
    ///
    /// `sized` are the columns already evaluated (and reserved) to size the
    /// frame: they are used as they are, and hold nothing more.
    fn frame(
        lane: &RelationLane,
        side: u8,
        rows: &RecordBatch,
        partition: u32,
        sized: Option<&[ArrayRef]>,
    ) -> Result<(Frame, usize)> {
        let exprs = &lane.sides[usize::from(side)];
        let names = &lane.names[usize::from(side)];
        let mut fields = Vec::with_capacity(exprs.len());
        let mut columns = Vec::with_capacity(exprs.len());
        let mut copied = 0;
        let mut input = Vec::new();
        if sized.is_none() {
            for c in rows.columns() {
                buffer_ranges(&c.to_data(), &mut input);
            }
        }
        for (i, (e, name)) in exprs.iter().zip(names).enumerate() {
            let a = match sized.and_then(|s| s.get(i)) {
                Some(a) => Arc::clone(a),
                None => {
                    let a = client_column(e.as_ref(), rows, partition)?;
                    copied += fresh_bytes(&a.to_data(), &input);
                    a
                }
            };
            fields.push(Field::new(name, a.data_type().clone(), e.nullable()));
            columns.push(a);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
        let batch =
            RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
                .map_err(|e| internal(format!("Python UDF frame: {e}")))?;
        Ok((Frame::Batch { side, batch }, copied))
    }

    /// Cuts the held rows into frames of at most `maxRecordsPerBatch` rows
    /// (and `maxBytesPerBatch` bytes); with `all` the rows left over too
    /// (the end of a group or side). A grouped aggregate's rows are not
    /// cut by either limit: Spark writes each group as one batch
    /// (`ArrowAggregatePythonExec` runs a `BasicPythonArrowInput`,
    /// ArrowPythonRunner.scala L78-91 and PythonArrowInput.scala L126-156
    /// at v4.2.0), so its rows go as they come. A group that spans input
    /// batches still reaches its task as several frames: the runtime must
    /// concatenate an aggregate's frames up to `EndGroup` before it calls
    /// the UDF (the worker pool does, `krishiv-udf-pool`).
    fn cut_held(&self, d: &mut Driver, all: bool) -> Result<()> {
        if d.held_rows == 0 {
            return Ok(());
        }
        let held = std::mem::take(&mut d.held);
        let rows = std::mem::take(&mut d.held_rows);
        let mut memory = std::mem::take(&mut d.held_mem);
        let aggregate = matches!(self.shape, RelationShape::Aggregate { .. });
        let data = if held.len() == 1 {
            held.into_iter()
                .next()
                .ok_or_else(|| internal("no held rows".to_owned()))?
        } else {
            let copy = arrow_select::concat::concat_batches(&self.input, &held)
                .map_err(|e| internal(format!("held Python UDF rows: {e}")))?;
            // A leftover joined with the rows that fill its frame (`feed`
            // adds no more than that): at most `maxRecordsPerBatch` rows.
            // Without that limit `feed` adds whole runs: with only
            // `maxBytesPerBatch` the copy is the leftover plus the next
            // run (up to a whole input batch), and with neither limit the
            // rows of the group (or side) held across input batches. The copy holds them now: its slices
            // share a reservation of its own, and the batches it was cut
            // from are freed with their other slices (carried on, a long
            // group would keep every batch it spans). If the pool refuses
            // the copy's, the source batches' reservations stay with its
            // slices instead: they cover at least its rows, so nothing the
            // copy holds goes unreserved.
            drop(held);
            let bytes = copy.get_array_memory_size();
            if d.input_bytes.try_grow(bytes).is_ok() {
                memory.clear();
                memory.push(Arc::new(Mutex::new(d.input_bytes.split(bytes))));
            }
            copy
        };
        let step = if self.max_rows == 0 || aggregate {
            rows
        } else {
            self.max_rows
        };
        // The frames' columns as the tasks get them (computed arguments,
        // client forms), sized as Spark's Arrow writer sizes them.
        let sized = if self.max_bytes > 0 && !aggregate {
            let mut columns = Vec::new();
            for lane in self.lanes.iter() {
                for e in &lane.sides[usize::from(d.held_side)] {
                    columns.push(client_column(e.as_ref(), &data, d.partition)?);
                }
            }
            Some(columns)
        } else {
            None
        };
        // The sized columns are the frames' columns too, if what they hold
        // beyond the rows can be reserved (else each frame evaluates its
        // own, reserved as it is framed). One reservation for all their
        // slices, as for the input's.
        let mut kept: Option<(&[ArrayRef], Option<SharedMem>)> = None;
        if let Some(columns) = &sized {
            let mut input = Vec::new();
            for c in data.columns() {
                buffer_ranges(&c.to_data(), &mut input);
            }
            let copied: usize = columns
                .iter()
                .map(|a| fresh_bytes(&a.to_data(), &input))
                .sum();
            if copied == 0 {
                kept = Some((columns, None));
            } else if d.input_bytes.try_grow(copied).is_ok() {
                let memory = Arc::new(Mutex::new(d.input_bytes.split(copied)));
                kept = Some((columns, Some(memory)));
            }
        }
        // A map's rows travel as one struct column (its validity counts).
        let wrapped = if matches!(self.shape, RelationShape::Map) {
            self.lanes.len()
        } else {
            0
        };
        let mut feed = lock(&d.feed);
        let mut offset = 0;
        while offset < rows {
            let most = step.min(rows - offset);
            let (len, capped) = match &sized {
                Some(columns) => sized_rows(columns, wrapped, offset, most, self.max_bytes),
                None => (most, false),
            };
            let full = capped || len == step;
            if !full && !all {
                // Too few for a full frame: held for the next input.
                d.held.push(data.slice(offset, len));
                d.held_rows = len;
                d.held_mem = memory;
                break;
            }
            let mut shared = memory.clone();
            if let Some((_, Some(m))) = &kept {
                shared.push(Arc::clone(m));
            }
            feed.backlog.push_back(Cut::Rows {
                side: d.held_side,
                rows: data.slice(offset, len),
                memory: shared,
                columns: kept
                    .as_ref()
                    .map(|(c, _)| c.iter().map(|a| a.slice(offset, len)).collect()),
            });
            offset += len;
        }
        Ok(())
    }

    /// A zero-row frame of `side`: a cogroup key without rows on that side
    /// (Spark gives the UDF an empty DataFrame for it). The side counts as
    /// seen, so a key whose rows span input batches gets it once.
    fn empty_side(&self, d: &mut Driver, side: u8) {
        d.sides_seen[usize::from(side)] = true;
        lock(&d.feed).backlog.push_back(Cut::Rows {
            side,
            rows: RecordBatch::new_empty(Arc::clone(&self.input)),
            memory: Vec::new(),
            columns: None,
        });
    }

    fn cogrouped(&self) -> bool {
        matches!(self.shape, RelationShape::CoGrouped { .. })
    }

    /// Ends the open group: its held rows (a cogroup's empty right side),
    /// then `EndGroup`.
    fn end_group(&self, d: &mut Driver) -> Result<()> {
        self.cut_held(d, true)?;
        if self.cogrouped() && !d.sides_seen[1] {
            self.empty_side(d, 1);
        }
        lock(&d.feed).backlog.push_back(Cut::EndGroup);
        Ok(())
    }

    /// Cuts `batch` (reserved in `memory`) into the backlog.
    fn feed(
        &self,
        d: &mut Driver,
        batch: &RecordBatch,
        runs: Vec<Run>,
        memory: &SharedMem,
    ) -> Result<()> {
        let grouped = self.encoder.is_some();
        // The rows of a full frame, when frames are cut by count.
        let frame_rows = (self.max_rows > 0
            && !matches!(self.shape, RelationShape::Aggregate { .. }))
        .then_some(self.max_rows);
        for run in runs {
            if run.new_group {
                if d.group_open {
                    self.end_group(d)?;
                }
                d.group_open = true;
                d.sides_seen = [false; 2];
            } else if grouped && !d.group_open {
                return Err(internal("Python UDF rows before their group".to_owned()));
            }
            if run.side != d.held_side {
                self.cut_held(d, true)?;
                d.held_side = run.side;
            }
            if self.cogrouped() && run.side == 1 && !d.sides_seen[0] {
                // A key on the right only: its empty left side first.
                self.empty_side(d, 0);
            }
            d.sides_seen[usize::from(run.side)] = true;
            // Behind a leftover, only the rows that fill its frame join it
            // (the one copy, `cut_held`); the rest of the run is cut from
            // the batch itself, without a copy.
            let mut at = run.start;
            let end = run.start + run.len;
            while at < end {
                let n = match frame_rows {
                    Some(step) if d.held_rows > 0 => step.saturating_sub(d.held_rows).max(1),
                    _ => end - at,
                }
                .min(end - at);
                d.held.push(batch.slice(at, n));
                d.held_rows += n;
                if !d.held_mem.iter().any(|m| Arc::ptr_eq(m, memory)) {
                    d.held_mem.push(Arc::clone(memory));
                }
                self.cut_held(d, false)?;
                at += n;
            }
        }
        Ok(())
    }

    /// Frames the driver's backlog as [`flush_feed`] does; the failure of
    /// a `Blocked` future's framing first.
    fn flush(&self, d: &mut Driver, cx: &mut Context<'_>) -> Result<Flushed> {
        let mut guard = lock(&d.feed);
        let feed = &mut *guard;
        if let Some(e) = feed.failed.take() {
            return Err(e);
        }
        flush_feed(
            &self.lanes,
            self.window,
            d.partition,
            &d.lanes,
            feed,
            &mut d.spare,
            cx,
        )
    }

    /// [`Self::flush`] from `sink` or `combine`, with the driver's waker:
    /// a backlog waiting for slots makes `sink` return `Blocked`, whose
    /// future listens to that waker.
    fn flush_now(&self, d: &mut Driver) -> Result<Flushed> {
        let waker = Waker::from(Arc::clone(&d.wake));
        self.flush(d, &mut Context::from_waker(&waker))
    }

    /// [`Self::flush`] in `finalize`, with the driver's waker (`wait`
    /// listens to it).
    fn flush_finalizing(&self, d: &mut Driver) -> Result<Flushed> {
        let flushed = self.flush_now(d)?;
        d.awaiting_slots = matches!(flushed, Flushed::Slots);
        Ok(flushed)
    }

    /// A task's batch as an output batch: its columns checked against the
    /// declared client types, then moved to the canonical carriers. The
    /// runtime checks the result against the declared schema first; this is
    /// the engine's own guard.
    fn output(&self, lane: &RelationLane, batch: &RecordBatch) -> Result<Batch> {
        if batch.num_columns() != lane.client.len() {
            return Err(mismatch(
                lane,
                format!(
                    "{} columns where {} were declared",
                    batch.num_columns(),
                    lane.client.len()
                ),
            ));
        }
        let mut columns = Vec::with_capacity(batch.num_columns());
        for ((c, client), field) in batch
            .columns()
            .iter()
            .zip(&lane.client)
            .zip(self.schema.fields())
        {
            columns.push(recarried(lane, c, client, field.data_type())?);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let out = RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)
            .map_err(|e| mismatch(lane, format!("{e}")))?;
        Ok(Batch::new(out))
    }

    /// The next finished output batch of a driver, with the memory of the
    /// results it came from: a lane's next result (map and grouped shapes)
    /// or the groups every lane has a value for (aggregate).
    fn next_output(&self, d: &mut Driver) -> Result<Option<(Batch, Vec<Reservation>)>> {
        if let (true, Some(key_schema)) = (self.shape.paired(), &self.key_schema) {
            return pair::joined(
                &mut d.pending,
                key_schema,
                &self.schema,
                &self.lanes,
                &d.lanes,
                self.shape.unit(),
            );
        }
        for (lane, state) in self.lanes.iter().zip(&d.lanes) {
            let next = lock(&state.io).pop_output();
            if let Some((batch, memory)) = next {
                return Ok(Some((self.output(lane, &batch)?, vec![memory])));
            }
        }
        Ok(None)
    }

    /// Stores `batch` in the list, its results' bytes (`memory`) handed to
    /// the store's reservation; or keeps it, reserved again, for the retry
    /// after the memory the store asked for.
    fn store(
        &self,
        l: &mut RelLocal,
        batch: Batch,
        memory: Vec<Reservation>,
        g: &RelGlobal,
    ) -> Result<Option<SinkStatus>> {
        // As the store keeps it, so the bytes lent are the bytes it takes.
        let batch = crate::operators::owned_rows(batch)?;
        let lent = lend(memory, &l.consumer, batch.data().get_array_memory_size());
        match self.store.sink(batch.clone(), &mut l.store, &g.store)? {
            SinkStatus::NeedMemory { bytes } => {
                // Taken back from the credit the store refunded, by a
                // reservation with the consumer's handle: the retry lends it
                // to the credit again, not to the pool (which another
                // consumer could take it from in between).
                let mut back = l.consumer.reservation();
                if back.try_grow(lent).is_err() {
                    back = l.consumer.reservation_from_credit(lent);
                }
                l.driver.ready = Some((batch, vec![back]));
                Ok(Some(SinkStatus::NeedMemory {
                    bytes: bytes.saturating_sub(lent).max(1),
                }))
            }
            _ => Ok(None),
        }
    }

    /// Moves each lane's frames and results without waiting; the first
    /// failure of a lane.
    fn progress(d: &Driver) -> Result<()> {
        let waker = Waker::from(Arc::clone(&d.wake));
        let mut cx = Context::from_waker(&waker);
        for lane in &d.lanes {
            if let Some(Err(e)) = lane.poll(&mut cx) {
                return Err(e);
            }
        }
        Ok(())
    }

    /// Stores what the driver's tasks yielded, reserving refused results
    /// first; a status to return if the pool or the store asked for memory.
    fn store_results(&self, l: &mut RelLocal, g: &RelGlobal) -> Result<Option<SinkStatus>> {
        if let Some((ready, memory)) = l.driver.ready.take()
            && let Some(status) = self.store(l, ready, memory, g)?
        {
            return Ok(Some(status));
        }
        Self::progress(&l.driver)?;
        while let Some((batch, memory)) = self.next_output(&mut l.driver)? {
            if let Some(status) = self.store(l, batch, memory, g)? {
                return Ok(Some(status));
            }
        }
        for lane in &l.driver.lanes {
            if let Some(bytes) = lane.try_take_refused() {
                return Ok(Some(SinkStatus::NeedMemory { bytes }));
            }
        }
        // The pumps read on past a result just reserved.
        Self::progress(&l.driver)?;
        Ok(None)
    }

    /// Takes `input` into the backlog: `NeedMemory` (nothing changed) if
    /// the pool refuses its bytes.
    fn take_input(&self, d: &mut Driver, input: Batch) -> Result<Option<SinkStatus>> {
        if !input.is_unweighted() {
            // A retracting row sent to Python would come back as an insert.
            return Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: "a weighted (change-stream) input to a Python UDF relation".to_owned(),
            }
            .into());
        }
        let input = crate::operators::owned_rows(input)?;
        let data = input.data();
        let (runs, last) = self.runs(data, d.current.as_ref())?;
        if matches!(self.shape, RelationShape::Aligned { .. }) {
            // Every row waits for its values. The kept rows and the frames
            // cut from them share the batch's buffers, so they share its one
            // reservation, freed with the last of them.
            let bytes = data.get_array_memory_size();
            if d.input_bytes.try_grow(bytes).is_err() {
                return Ok(Some(SinkStatus::NeedMemory { bytes }));
            }
            let memory = Arc::new(Mutex::new(d.input_bytes.split(bytes)));
            d.pending.push_shared(data.clone(), Arc::clone(&memory));
            self.feed(d, data, runs, &memory)?;
            d.current = last;
            return Ok(None);
        }
        let keys = match (&self.shape, &self.key_schema) {
            (RelationShape::Aggregate { key_values, .. }, Some(schema)) => {
                let starts: Vec<u32> = runs
                    .iter()
                    .filter(|r| r.new_group)
                    .map(|r| u32::try_from(r.start))
                    .collect::<std::result::Result<_, _>>()
                    .map_err(|_| internal("a batch over u32 rows".to_owned()))?;
                pair::key_rows(data, key_values, schema, &starts)?
            }
            _ => None,
        };
        let key_bytes = keys.as_ref().map_or(0, RecordBatch::get_array_memory_size);
        let bytes = data.get_array_memory_size() + key_bytes;
        if d.input_bytes.try_grow(bytes).is_err() {
            return Ok(Some(SinkStatus::NeedMemory { bytes }));
        }
        if let Some(keys) = keys {
            let memory = d.input_bytes.split(key_bytes);
            d.pending.push(keys, memory);
        }
        let memory = Arc::new(Mutex::new(d.input_bytes.split(bytes - key_bytes)));
        self.feed(d, data, runs, &memory)?;
        d.current = last;
        Ok(None)
    }
}

/// A result that does not match what the UDF declared.
pub(super) fn mismatch(lane: &RelationLane, reason: String) -> KrishivError {
    KrishivPythonUdfResultMismatch {
        name: lane.name.clone(),
        reason,
    }
    .into()
}

/// `c` checked to be `client`, moved to the canonical `canonical`.
pub(super) fn recarried(
    lane: &RelationLane,
    c: &ArrayRef,
    client: &ArrowType,
    canonical: &ArrowType,
) -> Result<ArrayRef> {
    if c.data_type() != client {
        return Err(mismatch(
            lane,
            format!("{} where {client} was declared", c.data_type()),
        ));
    }
    crate::carrier::recarried_array(c, canonical)
}

/// Lends the bytes `parts` hold (results being stored) to `handle`'s grant
/// credit, up to `bytes`, so the reservation that stores the same rows takes
/// them without asking the pool again; the rest is freed. The bytes lent:
/// what to take back with `reservation_from_credit` if that reservation is
/// refused.
fn lend(parts: Vec<Reservation>, handle: &Arc<ConsumerHandle>, bytes: usize) -> usize {
    let mut lent = 0;
    for mut part in parts {
        if part.consumer() != handle.id() && part.transfer_to(handle).is_err() {
            // Freed as it drops.
            continue;
        }
        let take = part.size().min(bytes - lent);
        part.shrink_to_credit(take);
        lent += take;
    }
    lent
}

/// Frames the `feed` backlog into `lanes` while every lane's window has room, the
/// copies reserved in `spare`. Nothing changes for a frame whose copies the
/// pool refuses, nor for one whose lanes' tasks wait for slots (`cx` is
/// woken when slots free).
fn flush_feed(
    specs: &[RelationLane],
    window: usize,
    partition: u32,
    lanes: &[Lane],
    feed: &mut Feed,
    spare: &mut Reservation,
    cx: &mut Context<'_>,
) -> Result<Flushed> {
    let Feed {
        backlog, tickets, ..
    } = feed;
    loop {
        if lanes.iter().any(|l| lock(&l.io).in_flight() >= window) {
            return Ok(Flushed::Window);
        }
        let Some(cut) = backlog.front() else {
            return Ok(Flushed::All);
        };
        match cut {
            Cut::Rows {
                side,
                rows,
                columns,
                ..
            } => {
                let mut frames = Vec::with_capacity(specs.len());
                let mut at = 0;
                for lane in specs {
                    let n = lane.sides[usize::from(*side)].len();
                    let sized = columns.as_deref().and_then(|c| c.get(at..at + n));
                    at += n;
                    frames.push(RelationSink::frame(lane, *side, rows, partition, sized)?);
                }
                let copied: usize = frames.iter().map(|(_, c)| c).sum();
                let more = copied.saturating_sub(spare.size());
                if more > 0 && spare.try_grow(more).is_err() {
                    return Ok(Flushed::Memory(more));
                }
                let Some(mut slots) = admitted(specs, lanes, tickets, cx)? else {
                    return Ok(Flushed::Slots);
                };
                let Some(Cut::Rows { memory, .. }) = backlog.pop_front() else {
                    return Err(internal("the Python UDF backlog changed".to_owned()));
                };
                for (((lane, state), (frame, copied)), slot) in
                    specs.iter().zip(lanes).zip(frames).zip(&mut slots)
                {
                    let memory = FrameMem {
                        _shared: memory.clone(),
                        _own: spare.split(copied),
                    };
                    state.queue(lane.udf.as_ref(), frame, memory, slot.take())?;
                }
            }
            Cut::EndGroup | Cut::End => {
                let end = matches!(cut, Cut::End);
                // A task never opened (no rows) gets no `End`; an `EndGroup`
                // opens one, as rows do.
                let mut slots = if end {
                    Vec::new()
                } else {
                    let Some(slots) = admitted(specs, lanes, tickets, cx)? else {
                        return Ok(Flushed::Slots);
                    };
                    slots
                };
                backlog.pop_front();
                for (i, (lane, state)) in specs.iter().zip(lanes).enumerate() {
                    if end && !state.opened() {
                        continue;
                    }
                    let frame = if end { Frame::End } else { Frame::EndGroup };
                    let memory = FrameMem {
                        _shared: Vec::new(),
                        _own: spare.split(0),
                    };
                    let slot = slots.get_mut(i).and_then(Option::take);
                    state.queue(lane.udf.as_ref(), frame, memory, slot)?;
                }
            }
        }
    }
}

/// Reserves each combined driver's refused result in a reservation of the
/// waiting driver (`reserve`: its consumer, whose grant credit a
/// `NeedMemory` adds to, so the retry uses what the driver was given;
/// review R3-2), moves it to that lane's outputs and polls the lane again
/// with `cx`, so its pump reads on in this poll rather than only when its
/// stored waker runs (R3-1). The bytes still missing for the first one the
/// pool refuses; a failure that poll meets is the waiting driver's error at
/// once (review R7e-1), as [`drive_combined`]'s own poll makes it.
fn reserve_combined(
    lanes: &[Lane],
    mut reserve: impl FnMut() -> Reservation,
    cx: &mut Context<'_>,
) -> Result<Option<usize>> {
    for lane in lanes {
        // The poll after a reservation may read the next result and meet
        // another refusal (R4-2): on until none is left or one does not fit.
        while lane.refused_bytes().is_some() {
            if let Err(bytes) = lane.reserve_refused_with(reserve()) {
                return Ok(Some(bytes));
            }
            if let Some(Err(e)) = lane.poll(cx) {
                return Err(e);
            }
        }
    }
    Ok(None)
}

/// Frames the combined drivers' backlogs (`feeds`) while their windows have
/// room, the copies reserved in `spare`, only where their tasks are open:
/// they hold slots, and a combined driver never queues for slots through
/// another's poll (review R4-1). A lane whose task failed is not skipped
/// here (its driver's other lanes would keep their slots, waiting for the
/// `End` it holds back): [`drive_combined`]'s poll makes its failure the
/// waiting driver's error first. Whether a cut moved, and the bytes the first frame whose copies
/// the pool refuses still needs: nothing the waiting driver waits on frees
/// them, so its caller asks for them (`Blocked` ends, the next `sink`
/// returns `NeedMemory`) rather than leaving them to `finalize`, which
/// waits for that driver.
///
/// The copies are charged to the waiting driver's consumer (`spare` is its
/// reservation: the grant credit a `NeedMemory` adds to is what the retry
/// uses), and in `blocked` its own frame's reserved copies are lent first
/// (its frame grows them again on its next pass). They are freed when the
/// combined task takes the frame; the arbitrator may ask that consumer to
/// spill, which spills only the store.
///
/// A framing failure is the waiting driver's error (the combined driver's
/// task, open and holding its slot, would wait for the frame forever, and
/// `finalize` cannot start while the waiting driver waits); a copy stays in
/// the combined feed.
fn frame_combined(
    specs: &[RelationLane],
    window: usize,
    feeds: &[CombinedFeed],
    spare: &mut Reservation,
    cx: &mut Context<'_>,
) -> Result<(bool, Option<usize>)> {
    let mut moved = false;
    for (feed, lanes, partition) in feeds {
        if !lanes.iter().all(Lane::opened) {
            continue;
        }
        let mut theirs = lock(feed);
        if theirs.backlog.is_empty() || theirs.failed.is_some() {
            continue;
        }
        let before = theirs.backlog.len();
        let flushed = flush_feed(specs, window, *partition, lanes, &mut theirs, spare, cx);
        moved |= theirs.backlog.len() < before;
        match flushed {
            Ok(Flushed::Memory(bytes)) => return Ok((moved, Some(bytes))),
            Ok(Flushed::All | Flushed::Window | Flushed::Slots) => {}
            Err(e) => {
                theirs.failed = Some(e.clone());
                return Err(e);
            }
        }
    }
    Ok((moved, None))
}

/// Moves the combined drivers on for a driver waiting for their slots, in
/// passes: their lanes polled with `cx`, their refused results reserved
/// ([`reserve_combined`], in reservations split from `spare`), then their
/// backlogs framed ([`frame_combined`]); again while a cut moved. A pump
/// that takes a frame inside a poll can empty its window with no event to
/// come (no result follows a frame mid-group), so the framing comes after
/// the poll in every pass, as for the driver's own backlog (review R7-1,
/// R7b-1): a pass that frames nothing saw each backlog's windows as the
/// latest poll left them, so the loop ends only with a window still full
/// after that poll (its pump's send pending, which wakes `cx`) or with
/// nothing left to frame. A combined lane's failure is the waiting
/// driver's error (R7b-2: the query fails, and `finalize`, which would
/// report it, cannot start while this driver waits). The bytes the pool
/// refuses (a result or a frame's copies), for the caller to ask for.
fn drive_combined(
    specs: &[RelationLane],
    window: usize,
    others: &[Lane],
    feeds: &[CombinedFeed],
    spare: &mut Reservation,
    cx: &mut Context<'_>,
) -> Result<Option<usize>> {
    loop {
        for lane in others {
            if let Some(Err(e)) = lane.poll(cx) {
                return Err(e);
            }
        }
        // A combined driver's result the pool refused stops its task, which
        // then never frees its slot: reserved here if the pool has room
        // (its lane polled again), else the caller asks for the memory
        // (R2-2).
        if let Some(bytes) = reserve_combined(others, || spare.split(0), cx)? {
            return Ok(Some(bytes));
        }
        let (moved, missing) = frame_combined(specs, window, feeds, spare, cx)?;
        if missing.is_some() {
            return Ok(missing);
        }
        if !moved {
            return Ok(None);
        }
    }
}

/// One slot per lane when a lane's task is not open yet (all of them at
/// once, `admit.rs`), else none per lane; `None` while they wait for slots.
fn admitted(
    specs: &[RelationLane],
    lanes: &[Lane],
    tickets: &mut Vec<Option<super::RelationTicket>>,
    cx: &mut Context<'_>,
) -> Result<Option<Vec<Option<super::RelationSlot>>>> {
    if lanes.iter().all(Lane::opened) {
        return Ok(Some(specs.iter().map(|_| None).collect()));
    }
    match poll_admit(specs, tickets, cx) {
        Poll::Ready(slots) => slots.map(Some),
        Poll::Pending => Ok(None),
    }
}

/// `e` over `rows`, in its client form.
fn client_column(e: &dyn ScalarExpr, rows: &RecordBatch, partition: u32) -> Result<ArrayRef> {
    let a = e.evaluate_in(rows, partition)?;
    let client = krishiv_types::arrow::client_arrow_type(a.data_type());
    if a.data_type() == &client {
        Ok(a)
    } else {
        crate::carrier::recarried_array(&a, &client)
    }
}

/// The rows of the frame starting at row `start` of `columns`, at most
/// `most`, under a `maxBytesPerBatch` of `cap`; and whether the cap closed
/// it.
///
/// Spark writes rows into the frame while its Arrow size is under the cap
/// and closes it once a row brings it to the cap or past
/// (`BatchedPythonArrowInput.writeSizedBatch`, PythonArrowInput.scala:226-233
/// at v4.2.0): the frame is the fewest rows whose size reaches the cap, at
/// least one, so the row that crosses the cap is the frame's last. The size
/// grows with the rows, so the cut is a binary search over the columns'
/// offsets, never a copy.
fn sized_rows(
    columns: &[ArrayRef],
    wrapped: usize,
    start: usize,
    most: usize,
    cap: usize,
) -> (usize, bool) {
    let size = |rows: usize| -> usize {
        let wrap = wrapped * validity_bytes(rows);
        columns.iter().fold(wrap, |n, c| {
            n.saturating_add(arrow_size(c.as_ref(), start, rows))
        })
    };
    if size(most) < cap {
        return (most, false);
    }
    // The fewest rows in `1..=most` whose size reaches the cap.
    let (mut lo, mut hi) = (1, most);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if size(mid) >= cap {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    (lo, true)
}

/// The bytes of a validity bitmap of `rows` rows.
fn validity_bytes(rows: usize) -> usize {
    rows.div_ceil(8)
}

/// The size Spark's Arrow writer gives rows `start..start + rows` of `a`
/// (`ArrowFieldWriter.getSizeInBytes`, ArrowWriter.scala:183-187 at
/// v4.2.0: Arrow Java's `getBufferSizeFor`): validity, offsets and values,
/// a validity bitmap for every vector, `rows + 1` offsets, the values the
/// offsets span; nothing for zero rows.
fn arrow_size(a: &dyn Array, start: usize, rows: usize) -> usize {
    use arrow_array::cast::AsArray;
    if rows == 0 {
        return 0;
    }
    let validity = validity_bytes(rows);
    // Offsets, then the child rows they span.
    let nested = |width: usize, (from, len): (usize, usize), child: &dyn Array| {
        validity + (rows + 1) * width + arrow_size(child, from, len)
    };
    match a.data_type() {
        ArrowType::Null => 0,
        ArrowType::Boolean => 2 * validity,
        ArrowType::Utf8 => {
            validity + (rows + 1) * 4 + span(a.as_string::<i32>().value_offsets(), start, rows).1
        }
        ArrowType::Binary => {
            validity + (rows + 1) * 4 + span(a.as_binary::<i32>().value_offsets(), start, rows).1
        }
        ArrowType::LargeUtf8 => {
            validity + (rows + 1) * 8 + span(a.as_string::<i64>().value_offsets(), start, rows).1
        }
        ArrowType::LargeBinary => {
            validity + (rows + 1) * 8 + span(a.as_binary::<i64>().value_offsets(), start, rows).1
        }
        ArrowType::FixedSizeBinary(width) => validity + rows * usize::try_from(*width).unwrap_or(0),
        ArrowType::List(_) => {
            let l = a.as_list::<i32>();
            nested(4, span(l.value_offsets(), start, rows), l.values().as_ref())
        }
        ArrowType::LargeList(_) => {
            let l = a.as_list::<i64>();
            nested(8, span(l.value_offsets(), start, rows), l.values().as_ref())
        }
        ArrowType::Map(..) => {
            let m = a.as_map();
            nested(4, span(m.value_offsets(), start, rows), m.entries())
        }
        ArrowType::FixedSizeList(_, width) => {
            let width = usize::try_from(*width).unwrap_or(0);
            let l = a.as_fixed_size_list();
            validity + arrow_size(l.values().as_ref(), start * width, rows * width)
        }
        ArrowType::Struct(_) => a.as_struct().columns().iter().fold(validity, |n, c| {
            n.saturating_add(arrow_size(c.as_ref(), start, rows))
        }),
        t => match t.primitive_width() {
            Some(width) => validity + rows * width,
            // A form Spark's writer has no vector for: the rows' share of
            // the array's buffers.
            None => a
                .get_buffer_memory_size()
                .saturating_mul(rows)
                .div_ceil(a.len().max(1)),
        },
    }
}

/// The first child row and the count of child rows (or bytes) that rows
/// `start..start + rows` span in `offsets`.
fn span<O: arrow_array::OffsetSizeTrait>(
    offsets: &[O],
    start: usize,
    rows: usize,
) -> (usize, usize) {
    let at = |i: usize| offsets.get(i).map_or(0, |o| o.as_usize());
    let from = at(start);
    (from, at(start + rows).saturating_sub(from))
}

/// The address ranges of `data`'s buffers (validity and children too).
fn buffer_ranges(data: &arrow_data::ArrayData, out: &mut Vec<(usize, usize)>) {
    let mut add = |b: &arrow_buffer::Buffer| {
        let start = b.as_ptr() as usize;
        out.push((start, start + b.len()));
    };
    if let Some(nulls) = data.nulls() {
        add(nulls.buffer());
    }
    for b in data.buffers() {
        add(b);
    }
    for c in data.child_data() {
        buffer_ranges(c, out);
    }
}

/// The bytes of `data`'s buffers that lie outside every range of `input`:
/// what evaluating a frame column allocated (a column read shares the
/// input's buffers, a computed argument does not).
fn fresh_bytes(data: &arrow_data::ArrayData, input: &[(usize, usize)]) -> usize {
    let size = |b: &arrow_buffer::Buffer| {
        let at = b.as_ptr() as usize;
        if input.iter().any(|&(start, end)| start <= at && at < end) {
            0
        } else {
            b.capacity()
        }
    };
    let mut bytes = data.nulls().map_or(0, |n| size(n.buffer()));
    bytes += data.buffers().iter().map(size).sum::<usize>();
    bytes
        + data
            .child_data()
            .iter()
            .map(|c| fresh_bytes(c, input))
            .sum::<usize>()
}

/// The future of a `Blocked` driver. It frames the driver's backlog as the
/// windows free (the driver takes no input before the backlog drained, so
/// the cuts held stay within about one input batch), and is ready once the
/// backlog is empty and every lane's window has room; or early when a
/// lane ended (its failure is the next call's), a result waits for memory,
/// a frame's copies need memory or framing failed (the next call asks for
/// the memory or returns the failure). While the lanes' tasks wait for
/// slots it frames the `combined` drivers' backlogs ([`frame_combined`];
/// ready early when such a frame's copies need memory) and polls their
/// lanes, whose tasks hold slots until they end.
fn blocked(
    specs: Arc<[RelationLane]>,
    lanes: Vec<Lane>,
    feed: Arc<Mutex<Feed>>,
    mut spare: Reservation,
    window: usize,
    partition: u32,
    combined: Arc<Mutex<Combined>>,
) -> BoxFuture<'static, ()> {
    let wake = Arc::clone(&lock(&feed).wake);
    Box::pin(poll_fn(move |cx| {
        // The driver's own polls (in `sink`) registered its waker: their
        // events come here from now on.
        let _ = wake.listen(cx.waker());
        loop {
            for lane in &lanes {
                if lane.poll(cx).is_some() || lock(&lane.io).refused.is_some() {
                    return Poll::Ready(());
                }
            }
            let mut f = lock(&feed);
            if f.failed.is_some() {
                return Poll::Ready(());
            }
            let before = f.backlog.len();
            let flushed = flush_feed(&specs, window, partition, &lanes, &mut f, &mut spare, cx);
            match flushed {
                Err(e) => {
                    f.failed = Some(e);
                    return Poll::Ready(());
                }
                Ok(Flushed::Memory(_)) => return Poll::Ready(()),
                Ok(Flushed::Slots) => {
                    drop(f);
                    // Their `End` frames out and results in, so their tasks
                    // end and free the slots this driver waits for.
                    let (others, feeds) = {
                        let mut c = lock(&combined);
                        register(&mut c.parked, cx.waker());
                        (c.lanes.clone(), c.feeds.clone())
                    };
                    // Memory the pool refuses ends this future: the next
                    // `sink` asks for it; a failure of their framing or of
                    // a lane is its error.
                    return match drive_combined(&specs, window, &others, &feeds, &mut spare, cx) {
                        Ok(None) => Poll::Pending,
                        Ok(Some(_)) => Poll::Ready(()),
                        Err(e) => {
                            lock(&feed).failed.get_or_insert(e);
                            Poll::Ready(())
                        }
                    };
                }
                Ok(Flushed::All | Flushed::Window) => {
                    let (moved, empty) = (f.backlog.len() < before, f.backlog.is_empty());
                    drop(f);
                    if moved {
                        // The pumps take the new frames, then frame again.
                        continue;
                    }
                    let room = lanes.iter().all(|l| lock(&l.io).in_flight() < window);
                    return if empty && room {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    };
                }
            }
        }
    }))
}

impl Sink for RelationSink {
    fn name(&self) -> &'static str {
        "PythonRelation"
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(RelGlobal {
            store: self.store.global_state(ctx)?,
            leftover: Mutex::new(Vec::new()),
            combined: Arc::new(Mutex::new(Combined::default())),
            flush_below: ctx.flush_below(),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        let g = global_ref::<RelGlobal>(global, "PythonRelation")?;
        let consumer = ctx.consumer().consumer();
        let wake = Arc::new(DriverWake::new());
        Ok(Box::new(RelLocal {
            consumer: Arc::clone(consumer),
            store: self.store.local_state(ctx, &g.store)?,
            driver: Driver {
                lanes: Lane::group(
                    self.lanes.iter().map(|_| consumer.reservation()),
                    self.shape.paired(),
                ),
                ready: None,
                partition: ctx.partition(),
                current: None,
                group_open: false,
                held: Vec::new(),
                held_rows: 0,
                held_side: 0,
                sides_seen: [false; 2],
                input_bytes: consumer.reservation(),
                held_mem: Vec::new(),
                feed: Arc::new(Mutex::new(Feed {
                    backlog: VecDeque::new(),
                    failed: None,
                    tickets: Vec::new(),
                    wake: Arc::clone(&wake),
                })),
                spare: consumer.reservation(),
                wants: 0,
                pending: Pending::default(),
                awaiting_slots: false,
                wake,
            },
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        global: &GlobalState,
    ) -> Result<SinkStatus> {
        let g = global_ref::<RelGlobal>(global, "PythonRelation")?;
        let l = local_mut::<RelLocal>(local, "PythonRelation")?;
        // Results and the backlog first: a `NeedMemory` here leaves the
        // input untaken, so the retry with the same batch is exact.
        if let Some(status) = self.store_results(l, g)? {
            return Ok(status);
        }
        match self.flush_now(&mut l.driver)? {
            Flushed::Memory(bytes) => return Ok(SinkStatus::NeedMemory { bytes }),
            Flushed::Slots => {
                // The slots wait for a combined driver whose result the pool
                // refused: the arbitrator decides (a spill, or the query's
                // abort), never a hang. The input is not taken yet.
                // So do the slots of a combined driver whose backlog's frame
                // the pool refused its copies.
                let (others, feeds) = {
                    let c = lock(&g.combined);
                    (c.lanes.clone(), c.feeds.clone())
                };
                // A fresh reservation of the driver's consumer: what a
                // `NeedMemory` grant credits is what the retry draws.
                let mut spare = l.consumer.reservation();
                let waker = Waker::from(Arc::clone(&l.driver.wake));
                let mut cx = Context::from_waker(&waker);
                if let Some(bytes) = drive_combined(
                    &self.lanes,
                    self.window,
                    &others,
                    &feeds,
                    &mut spare,
                    &mut cx,
                )? {
                    return Ok(SinkStatus::NeedMemory { bytes });
                }
            }
            Flushed::All | Flushed::Window => {}
        }
        if input.num_rows() > 0 {
            if let Some(status) = self.take_input(&mut l.driver, input)? {
                return Ok(status);
            }
            // A refusal here waits for the next call, which asks for it.
            self.flush_now(&mut l.driver)?;
            Self::progress(&l.driver)?;
        }
        // Blocked while cuts wait or a window is full: the future frames
        // the backlog, so no more input is taken before it drained.
        let d = &mut l.driver;
        if g.flush_below && !d.lanes.iter().all(Lane::opened) {
            // Waiting for slots below a flushing operator: a driver holding
            // them may be waiting at that operator's barrier for this one,
            // its open group ended only by its `combine` after the barrier
            // (a Python window's frame counts, `planner/window.rs`). So this
            // driver takes its input into the backlog, reserved (a refusal
            // is the next call's `NeedMemory`), reaches the barrier and
            // combines; `finalize` frames the backlog once slots free. It
            // keeps no place in the slot queue while it is not polled
            // (review R4-1): the next call asks again.
            lock(&d.feed).tickets.clear();
            return Ok(SinkStatus::NeedMoreInput);
        }
        if !lock(&d.feed).backlog.is_empty()
            || d.lanes
                .iter()
                .any(|lane| lock(&lane.io).in_flight() >= self.window)
        {
            return Ok(SinkStatus::Blocked(blocked(
                Arc::clone(&self.lanes),
                d.lanes.clone(),
                Arc::clone(&d.feed),
                d.spare.split(0),
                self.window,
                d.partition,
                Arc::clone(&g.combined),
            )));
        }
        Ok(SinkStatus::NeedMoreInput)
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let g = global_ref::<RelGlobal>(global, "PythonRelation")?;
        let l = local
            .downcast::<RelLocal>()
            .map_err(|_| internal("wrong local state for PythonRelation".to_owned()))?;
        let RelLocal {
            store, mut driver, ..
        } = *l;
        // The input ended: the open group ends, then the partition. What the
        // windows do not take now, `finalize` frames.
        if driver.group_open {
            self.end_group(&mut driver)?;
        } else {
            self.cut_held(&mut driver, true)?;
        }
        lock(&driver.feed).backlog.push_back(Cut::End);
        self.flush_now(&mut driver)?;
        Self::progress(&driver)?;
        // Its place in a slot queue would be polled again only in
        // `finalize`, after every driver combined, and it holds back the
        // siblings asking after it (review R4-1): it leaves the queue, and
        // `finalize` asks again.
        lock(&driver.feed).tickets.clear();
        let parked = {
            let mut c = lock(&g.combined);
            c.lanes.extend(driver.lanes.iter().cloned());
            c.feeds.push((
                Arc::clone(&driver.feed),
                driver.lanes.clone(),
                driver.partition,
            ));
            std::mem::take(&mut c.parked)
        };
        wake_all(parked);
        lock(&g.leftover).push(driver);
        self.store.combine(store, &g.store)
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let g = global_ref::<RelGlobal>(global, "PythonRelation")?;
            let mut drivers = std::mem::take(&mut *lock(&g.leftover));
            // Every task at once; results are stored as they arrive. The
            // first failure (or a cancel) ends the phase, and the error
            // drops the other tasks, which cancels them.
            loop {
                ctx.query().check_cancelled()?;
                let mut done = true;
                for d in &mut drivers {
                    done &= self.finish_step(d, g, ctx).await?;
                }
                if done {
                    break;
                }
                // A frame waiting for its copies' memory: every driver's
                // results are stored by now (written out where a frame
                // waits), so only the pool can give it.
                if let Some(d) = drivers.iter_mut().find(|d| d.wants > 0) {
                    let bytes = std::mem::take(&mut d.wants);
                    d.spare.grow(bytes).await.map_err(KrishivError::from)?;
                    continue;
                }
                self.wait(&drivers, ctx).await?;
            }
            if self.shape.paired() {
                for d in &drivers {
                    pair::check_complete(&d.pending, &self.lanes, &d.lanes, self.shape.unit())?;
                }
            }
            drop(drivers);
            self.store.finalize(&g.store, ctx).await
        })
    }

    fn spill<'a>(
        &'a self,
        local: &'a mut LocalState,
        target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let l = local_mut::<RelLocal>(local, "PythonRelation")?;
            self.store.spill(&mut l.store, target, ctx).await
        })
    }
}

impl RelationSink {
    /// One step of a finished driver in `finalize`: the backlog framed as
    /// far as the windows and the pool allow, the results stored, a refused
    /// map or grouped result with them (written to a spill file when the
    /// pool has no room, or when a frame waits for its copies' memory: the
    /// results' memory is what it can get), the backlog framed again, then
    /// an aggregate's refused values reserved if the pool has room now. A
    /// frame still refused leaves its bytes in `wants`, which `finalize`
    /// waits for once every driver stored its results. Whether the driver
    /// is done: no backlog, every task ended, every result stored (an
    /// aggregate's values left over are `check_complete`'s error).
    async fn finish_step(&self, d: &mut Driver, g: &RelGlobal, ctx: &TaskContext) -> Result<bool> {
        d.wants = wanted(self.flush_finalizing(d)?);
        let mut batches = Vec::new();
        let mut held = Vec::new();
        if let Some((batch, memory)) = d.ready.take() {
            batches.push(batch);
            held.extend(memory);
        }
        while let Some((batch, memory)) = self.next_output(d)? {
            batches.push(batch);
            held.extend(memory);
        }
        let aggregate = self.shape.paired();
        if !aggregate {
            // After the lane's reserved results, in its order.
            for (lane, state) in self.lanes.iter().zip(&d.lanes) {
                if let Some(batch) = state.take_refused_unreserved() {
                    batches.push(self.output(lane, &batch)?);
                }
            }
        }
        if !batches.is_empty() {
            let bytes = batches
                .iter()
                .map(|b| b.data().get_array_memory_size())
                .sum();
            // Kept in memory if the pool has room, else written out: the
            // list can spill only once the store finalized.
            let handle = ctx.consumer().consumer();
            let lent = lend(std::mem::take(&mut held), handle, bytes);
            let mut reservation = ctx.consumer().reservation();
            let free = d.wants > 0 && self.store.spills();
            if !free && reservation.try_grow(bytes).is_ok() {
                self.store.add_part(&g.store, batches, reservation)?;
            } else {
                // The results' bytes stay lent to the consumer's credit
                // until they are written out, and the writer's scratch (a
                // reservation of the same consumer) draws them first, when
                // the pool may have nothing else. So the spill write's
                // working memory is not counted on top of the batches: the
                // pool counts max(lent, scratch) during the write, not
                // their sum. What is left goes back after.
                drop(reservation);
                let written = self.store.add_spilled_part(&g.store, batches, ctx).await;
                drop(handle.reservation_from_credit(lent));
                written?;
            }
        }
        if d.wants > 0 {
            d.wants = wanted(self.flush_finalizing(d)?);
        }
        if aggregate {
            // The stored results' memory is free again; a value still
            // refused waits in `wait` while the other lanes move.
            for lane in &d.lanes {
                let _missing = lane.try_take_refused();
            }
        }
        Ok(lock(&d.feed).backlog.is_empty()
            && d.ready.is_none()
            && d.lanes
                .iter()
                .all(|l| l.finished() && (aggregate || !lock(&l.io).has_results())))
    }

    /// Waits until a driver can move: a lane yielded (for an aggregate:
    /// every lane, as `pair::joined` needs, or a refused value got its
    /// memory), failed, ended or freed room in its window for a backlog, or
    /// the slots its backlog waits for freed; or the query was cancelled.
    async fn wait(&self, drivers: &[Driver], ctx: &TaskContext) -> Result<()> {
        let aggregate = self.shape.paired();
        let mut reserving: Vec<BoxFuture<'static, Result<()>>> = if aggregate {
            drivers
                .iter()
                .flat_map(|d| d.lanes.iter().filter_map(Lane::reserve_refused))
                .collect()
        } else {
            Vec::new()
        };
        let mut cancelled = std::pin::pin!(ctx.query().cancelled());
        poll_fn(|cx| {
            if cancelled.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(ctx.query().cancellation()));
            }
            for f in &mut reserving {
                if let Poll::Ready(r) = f.as_mut().poll(cx) {
                    return Poll::Ready(r);
                }
            }
            let mut ready = false;
            let mut all_done = true;
            for d in drivers {
                if d.wake.listen(cx.waker()) {
                    ready = true;
                }
                let mut room = true;
                let mut joinable = aggregate;
                for lane in &d.lanes {
                    if let Some(Err(e)) = lane.poll(cx) {
                        return Poll::Ready(Err(e));
                    }
                    all_done &= lane.finished();
                    let q = lock(&lane.io);
                    if aggregate {
                        // Only rows can be joined: a lane holding nothing but
                        // empty batches would make `finalize` spin.
                        joinable &= q.outputs.iter().any(|(b, _)| b.num_rows() > 0);
                    } else {
                        ready |= q.has_results();
                    }
                    room &= q.in_flight() < self.window;
                }
                let backlog = !lock(&d.feed).backlog.is_empty();
                ready |= joinable || (room && backlog && !d.awaiting_slots);
                all_done &= !backlog && d.ready.is_none();
            }
            if ready || all_done {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

/// The bytes a [`Flushed`] frame waits for (0: none).
fn wanted(flushed: Flushed) -> usize {
    match flushed {
        Flushed::Memory(bytes) => bytes,
        Flushed::All | Flushed::Window | Flushed::Slots => 0,
    }
}

/// Per lane the frames in flight, and the cuts in the backlog, of a
/// driver's state.
#[cfg(test)]
pub(super) fn queued(local: &mut LocalState) -> Result<(Vec<usize>, usize)> {
    let l = local_mut::<RelLocal>(local, "PythonRelation")?;
    let d = &l.driver;
    let lanes = d.lanes.iter().map(|l| lock(&l.io).in_flight()).collect();
    let backlog = lock(&d.feed).backlog.len();
    Ok((lanes, backlog))
}

/// The global state a relation node's reader takes its list from: the
/// store's own; `None` for a state of another sink.
pub(crate) fn store_state(global: &GlobalState) -> Option<GlobalState> {
    global
        .downcast_ref::<RelGlobal>()
        .map(|g| Arc::clone(&g.store))
}

/// A column of the input, as a frame reads it.
#[derive(Debug)]
pub struct InputColumn {
    /// The column.
    pub index: usize,
    /// Its type.
    pub data_type: ArrowType,
    /// Whether it may hold nulls.
    pub nullable: bool,
}

impl ScalarExpr for InputColumn {
    fn data_type(&self) -> ArrowType {
        self.data_type.clone()
    }

    fn nullable(&self) -> bool {
        self.nullable
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        batch
            .columns()
            .get(self.index)
            .cloned()
            .ok_or_else(|| internal(format!("input column {} out of range", self.index)))
    }
}
