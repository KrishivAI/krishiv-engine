// SPDX-License-Identifier: Apache-2.0

//! The AI operator: adds the answers of model calls to its input as columns.
//!
//! Each input batch becomes one slice. The sink evaluates guards and arguments
//! on the compute worker, sends equal inputs once, and leaves the requests to
//! one I/O task per call (`requests.rs`). Requests of several batches are in
//! flight together; slices are stored in input order. Dropping the sink's state
//! ends the tasks, and with them the requests.

mod log;
mod requests;
mod runtime;
mod typed;
mod usage;

use std::collections::VecDeque;
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::builder::{
    BooleanBuilder, Float32Builder, Int32Builder, ListBuilder, StringViewBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, StringArray, StructArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType as ArrowType, Schema, SchemaRef};
use futures::future::BoxFuture;
use futures::task::noop_waker_ref;
use hashbrown::HashMap;
use krishiv_ai_sdk::CompleteParams;
use krishiv_common::error::KrishivError;
use krishiv_functions::ai_tasks;
use krishiv_memory::{Reservation, SpillScope};
use krishiv_plan::AiFunction;
use krishiv_types::batch::Batch;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

pub use self::log::MemoryCallLog;
use self::requests::{Answers, CallSpec, Queue, RequestEnv, answer_all};
pub use self::runtime::{AiLimits, AiRuntime, Answer, CallKey, CallLog, ResolvedModel};
pub(crate) use self::typed::TypedAnswer;
pub use self::usage::{CallRecord, CallSink, LIMITED_MAX_TOKENS, QueryUsage, UsageTotals};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus};
use crate::operators::{ScalarExpr, global_ref, local_mut};
use crate::shared::SharedSink;
use crate::sync::{Mutex, lock};

const NAME: &str = "AiEval";

/// A task holds at most this many slices per request it may have in flight.
/// Slices wait for the ones before them, so one slow request must not let the
/// input pile up.
const SLICES_PER_REQUEST: usize = 4;

/// The largest block of a text column, unless one text is longer.
const MAX_TEXT_BLOCK: u32 = 2 << 20;

/// What a row of an output column takes besides its answer: views, offsets,
/// null bits and the class of a `try_` error.
const ROW_BYTES: usize = 64;

/// One call of the operator.
pub(crate) struct AiEvalCall {
    pub(crate) function: AiFunction,
    /// The name the query used.
    pub(crate) name: &'static str,
    /// Whether a failure is a value of the row.
    pub(crate) is_try: bool,
    /// The template version, response format and options, as one text.
    pub(crate) identity: Arc<str>,
    pub(crate) template_version: u32,
    pub(crate) resolved: ResolvedModel,
    pub(crate) params: CompleteParams,
    /// The type a completion's answers must have, when it has a `response_format`.
    pub(crate) typed: Option<TypedAnswer>,
    /// The labels an answer may be; any other answer is NULL.
    pub(crate) labels: Option<Vec<String>>,
    /// Rows for which this is not true are not sent.
    pub(crate) guard: Option<Arc<dyn ScalarExpr>>,
    pub(crate) input: Arc<dyn ScalarExpr>,
    /// The type of the output column.
    pub(crate) output: ArrowType,
}

struct Call {
    spec: Arc<CallSpec>,
    guard: Option<Arc<dyn ScalarExpr>>,
    input: Arc<dyn ScalarExpr>,
    output: ArrowType,
}

/// The sink of an `AiEval` node.
pub(crate) struct AiEvalSink {
    calls: Vec<Call>,
    schema: SchemaRef,
    runtime: Arc<dyn AiRuntime>,
    store: Arc<SharedSink>,
}

impl fmt::Debug for AiEvalSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AiEvalSink")
            .field("calls", &self.calls.len())
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl AiEvalSink {
    /// Adds `batch` to `driver`'s partition of the output, spilling it when
    /// the pool has no memory for it.
    async fn store_part(
        &self,
        global: &GlobalState,
        driver: u32,
        batch: Batch,
        ctx: &TaskContext,
    ) -> Result<()> {
        let mut reservation = ctx.consumer().reservation();
        if reservation
            .try_grow(batch.data().get_array_memory_size())
            .is_ok()
        {
            self.store
                .add_part(global, driver, vec![batch], reservation)
        } else {
            self.store
                .add_spilled_part(global, driver, vec![batch], ctx)
                .await
        }
    }

    /// A sink over input of `schema` that appends one column per call.
    pub(crate) fn new(
        schema: &Schema,
        calls: Vec<AiEvalCall>,
        runtime: Arc<dyn AiRuntime>,
        spill: Option<SpillScope>,
    ) -> Arc<Self> {
        let columns: Vec<(String, ArrowType)> = calls
            .iter()
            .map(|c| (c.name.to_owned(), c.output.clone()))
            .collect();
        let schema = crate::python_eval::output_schema(schema, &columns);
        let limited = runtime.usage().is_some_and(|usage| usage.is_limited());
        let calls = calls
            .into_iter()
            .map(|c| {
                let mut spec = CallSpec {
                    function: c.function,
                    name: c.name,
                    is_try: c.is_try,
                    identity: c.identity,
                    template_version: c.template_version,
                    resolved: c.resolved,
                    params: c.params,
                    typed: c.typed,
                    labels: c.labels,
                };
                if limited {
                    spec.limit_output();
                }
                Call {
                    spec: Arc::new(spec),
                    guard: c.guard,
                    input: c.input,
                    output: c.output,
                }
            })
            .collect();
        Arc::new(Self {
            calls,
            store: SharedSink::new(Arc::clone(&schema), spill),
            schema,
            runtime,
        })
    }

    /// The input's columns and one per call.
    pub(crate) fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Starts the calls over `input`, whose bytes `reservation` covers, or
    /// none of them when there is no memory for the texts to send.
    fn submit(
        &self,
        l: &EvalLocal,
        input: Batch,
        mut reservation: Reservation,
    ) -> Result<Option<Slice>> {
        let mut sent = Vec::with_capacity(self.calls.len());
        for call in &self.calls {
            match call.inputs(input.data(), l.partition, &mut reservation)? {
                Some(found) => sent.push(found),
                None => return Ok(None),
            }
        }
        let queue = Arc::new(Queue::new(self.calls.len()));
        let mut slots = Vec::with_capacity(self.calls.len());
        for (call, (inputs, rows)) in self.calls.iter().zip(sent) {
            let task = answer_all(
                Arc::clone(&call.spec),
                Arc::clone(&l.env),
                Arc::clone(&queue),
                inputs,
            );
            slots.push(Slot {
                rows,
                state: SlotState::Pending(Task(l.io.spawn(task))),
            });
        }
        Ok(Some(Slice {
            input,
            slots,
            queue,
            reservation,
        }))
    }

    /// Stores `batch`, or keeps it for the next call and says what is missing.
    fn store(
        &self,
        l: &mut EvalLocal,
        batch: Batch,
        global: &EvalGlobal,
    ) -> Result<Option<SinkStatus>> {
        match self
            .store
            .sink(batch.clone(), &mut l.store, &global.store)?
        {
            status @ SinkStatus::NeedMemory { .. } => {
                l.ready = Some(batch);
                Ok(Some(status))
            }
            _ => Ok(None),
        }
    }
}

/// The rows of a batch as one call sees them.
struct Rows {
    /// The rows the guard lets through; `None` without a guard.
    called: Option<BooleanArray>,
    /// For each row, the input that answers it: `None` for a row outside the
    /// guard and for a NULL input.
    entries: Vec<Option<usize>>,
}

impl Call {
    /// The distinct inputs to send, and the rows they answer; `None` when
    /// `reservation` cannot grow by their copies.
    fn inputs(
        &self,
        batch: &RecordBatch,
        partition: u32,
        reservation: &mut Reservation,
    ) -> Result<Option<(Vec<Arc<str>>, Rows)>> {
        let mask = match &self.guard {
            Some(guard) => Some(true_rows(&guard.evaluate_in(batch, partition)?)?),
            None => None,
        };
        // The argument is evaluated on the guard's rows only: it may fail on
        // the others.
        let kept = match &mask {
            Some(mask) => arrow_select::filter::filter_record_batch(batch, mask)
                .map_err(|e| internal(format!("filtering the rows of an AI call: {e}")))?,
            None => batch.clone(),
        };
        let texts = self.input.evaluate_in(&kept, partition)?;
        let texts = crate::carrier::recarried_array(&texts, &ArrowType::Utf8View)?;
        let mut texts = texts.as_string_view().iter();

        let mut seen: HashMap<Arc<str>, usize, foldhash::fast::RandomState> = HashMap::default();
        let mut inputs = Vec::new();
        let mut entries = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let sent = mask.as_ref().is_none_or(|m| m.value(row));
            let text = if sent { texts.next().flatten() } else { None };
            let entry = match text {
                None => None,
                Some(text) => Some(match seen.get(text) {
                    Some(entry) => *entry,
                    None => {
                        let bytes = text.len() + size_of::<Arc<str>>();
                        if reservation.try_grow(bytes).is_err() {
                            return Ok(None);
                        }
                        let text: Arc<str> = text.into();
                        inputs.push(Arc::clone(&text));
                        seen.insert(text, inputs.len() - 1);
                        inputs.len() - 1
                    }
                }),
            };
            entries.push(entry);
        }
        let called = mask;
        Ok(Some((inputs, Rows { called, entries })))
    }

    /// The output column: for each row the answer its entry names. A row
    /// outside the guard is NULL.
    fn column(&self, answers: &[Result<Answer>], of: &Rows) -> Result<ArrayRef> {
        let rows: Vec<Option<&Result<Answer>>> = of
            .entries
            .iter()
            .map(|entry| match entry {
                Some(i) => answers
                    .get(*i)
                    .map(Some)
                    .ok_or_else(|| internal("an AI call lost an answer".to_owned())),
                None => Ok(None),
            })
            .collect::<Result<_>>()?;
        if !self.spec.is_try {
            // A failure of a plain call ended the query before this.
            if let Some(Err(e)) = rows.iter().flatten().find(|r| r.is_err()) {
                return Err(e.clone());
            }
            return self.values(&rows, &self.output);
        }
        let ArrowType::Struct(fields) = &self.output else {
            return Err(internal(
                "a try_ AI call does not return a struct".to_owned(),
            ));
        };
        let [result, error] = fields.as_ref() else {
            return Err(internal(
                "a try_ AI call returns other than two fields".to_owned(),
            ));
        };
        let ArrowType::Struct(error_fields) = error.data_type() else {
            return Err(internal(
                "the error of a try_ AI call is not a struct".to_owned(),
            ));
        };
        let mut classes = StringViewBuilder::with_capacity(rows.len());
        let mut messages = StringViewBuilder::with_capacity(rows.len());
        let mut failed = Vec::with_capacity(rows.len());
        for row in &rows {
            let e = row.and_then(|r| r.as_ref().err());
            classes.append_option(e.map(|e| e.error_class().name()));
            messages.append_option(e.map(KrishivError::message));
            failed.push(e.is_some());
        }
        let parts: [ArrayRef; 2] = [Arc::new(classes.finish()), Arc::new(messages.finish())];
        let parts = error_fields
            .iter()
            .zip(&parts)
            .map(|(f, a)| crate::carrier::recarried_array(a, f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let errors = StructArray::try_new(error_fields.clone(), parts, Some(failed.into()))
            .map_err(|e| internal(format!("the errors of a try_ AI call: {e}")))?;
        let columns = vec![self.values(&rows, result.data_type())?, Arc::new(errors)];
        // No call was made outside the guard, so there is no result there. A
        // NULL input inside it is a call, with a NULL result.
        let called = of
            .called
            .as_ref()
            .map(|mask| NullBuffer::new(mask.values().clone()));
        let out = StructArray::try_new(fields.clone(), columns, called)
            .map_err(|e| internal(format!("the column of a try_ AI call: {e}")))?;
        Ok(Arc::new(out))
    }

    /// The answers as a column of `to`; NULL without one.
    fn values(&self, rows: &[Option<&Result<Answer>>], to: &ArrowType) -> Result<ArrayRef> {
        // The builders get their size at once: one that doubles may take twice
        // the bytes reserved for the column.
        let answers = rows.iter().map(|r| r.and_then(|r| r.as_ref().ok()));
        let mismatch = || internal("an AI provider answered another function".to_owned());
        let array: ArrayRef = match self.spec.function {
            AiFunction::Filter => {
                let mut out = BooleanBuilder::with_capacity(rows.len());
                for answer in answers {
                    match answer {
                        Some(Answer::Text(c)) => out.append_option(ai_tasks::read_boolean(&c.text)),
                        None => out.append_null(),
                        Some(_) => return Err(mismatch()),
                    }
                }
                Arc::new(out.finish())
            }
            f if f.is_completion() => {
                let text: usize = answers
                    .clone()
                    .map(|a| match a {
                        Some(Answer::Text(c)) => c.text.len(),
                        _ => 0,
                    })
                    .fold(0, usize::saturating_add);
                let block = u32::try_from(text).unwrap_or(u32::MAX);
                let mut out = StringViewBuilder::with_capacity(rows.len())
                    .with_fixed_block_size(block.clamp(1, MAX_TEXT_BLOCK));
                for answer in answers {
                    match answer {
                        Some(Answer::Text(c)) => {
                            let value = match &self.spec.labels {
                                Some(labels) => ai_tasks::read_label(&c.text, labels),
                                None => Some(c.text.as_str()),
                            };
                            match value {
                                Some(v) => out
                                    .try_append_value(v)
                                    .map_err(|e| internal(format!("an AI answer: {e}")))?,
                                None => out.append_null(),
                            }
                        }
                        None => out.append_null(),
                        Some(_) => return Err(mismatch()),
                    }
                }
                let texts = out.finish();
                match &self.spec.typed {
                    Some(typed) => typed.column(&texts.iter().collect::<StringArray>())?,
                    None => Arc::new(texts),
                }
            }
            AiFunction::Embed => {
                let values: usize = answers
                    .clone()
                    .map(|a| match a {
                        Some(Answer::Embedding(e)) => e.values.len(),
                        _ => 0,
                    })
                    .sum();
                let values = Float32Builder::with_capacity(values);
                let mut out = ListBuilder::with_capacity(values, rows.len());
                if let ArrowType::List(item) = to {
                    out = out.with_field(Arc::clone(item));
                }
                for answer in answers {
                    match answer {
                        Some(Answer::Embedding(e)) => {
                            out.values().append_slice(&e.values);
                            out.append(true);
                        }
                        None => out.append(false),
                        Some(_) => return Err(mismatch()),
                    }
                }
                Arc::new(out.finish())
            }
            AiFunction::CountTokens => {
                let mut out = Int32Builder::with_capacity(rows.len());
                for answer in answers {
                    match answer {
                        Some(Answer::Tokens(n)) => {
                            out.append_value(i32::try_from(*n).unwrap_or(i32::MAX));
                        }
                        None => out.append_null(),
                        Some(_) => return Err(mismatch()),
                    }
                }
                Arc::new(out.finish())
            }
            _ => {
                return Err(internal(
                    "an AI function without an output column".to_owned(),
                ));
            }
        };
        crate::carrier::recarried_array(&array, to)
    }
}

/// The rows where `guard` is true; NULL is not.
fn true_rows(guard: &ArrayRef) -> Result<BooleanArray> {
    let guard = guard
        .as_boolean_opt()
        .ok_or_else(|| internal("the guard of an AI call is not a boolean".to_owned()))?;
    Ok(if guard.null_count() > 0 {
        arrow_select::filter::prep_null_mask_filter(guard)
    } else {
        guard.clone()
    })
}

/// A spawned task that ends when this is dropped.
struct Task(JoinHandle<Result<Answers>>);

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One call over one slice.
struct Slot {
    rows: Rows,
    state: SlotState,
}

enum SlotState {
    Pending(Task),
    Done(Answers),
    Failed(KrishivError),
}

/// One input batch and its calls.
struct Slice {
    input: Batch,
    slots: Vec<Slot>,
    queue: Arc<Queue>,
    /// Covers `input`, and the output while it is built.
    reservation: Reservation,
}

impl Slice {
    /// Polls every call that is not done; whether all are.
    fn poll(&mut self, cx: &mut Context<'_>) -> bool {
        let mut done = true;
        for slot in &mut self.slots {
            if let SlotState::Pending(task) = &mut slot.state {
                slot.state = match Pin::new(&mut task.0).poll(cx) {
                    Poll::Pending => {
                        done = false;
                        continue;
                    }
                    Poll::Ready(Ok(Ok(answers))) => SlotState::Done(answers),
                    Poll::Ready(Ok(Err(e))) => SlotState::Failed(e),
                    Poll::Ready(Err(e)) => {
                        SlotState::Failed(internal(format!("a task of an AI call ended: {e}")))
                    }
                };
            }
        }
        done
    }

    fn is_done(&self) -> bool {
        self.slots
            .iter()
            .all(|s| !matches!(s.state, SlotState::Pending(_)))
    }

    fn failure(&self) -> Option<&KrishivError> {
        self.slots.iter().find_map(|s| match &s.state {
            SlotState::Failed(e) => Some(e),
            _ => None,
        })
    }

    /// The most the columns of the calls take. Rows with equal inputs share an
    /// answer, but each row gets its own copy in the column.
    fn output_bytes(&self) -> usize {
        let mut bytes = 0_usize;
        for slot in &self.slots {
            let SlotState::Done(answers) = &slot.state else {
                continue;
            };
            for entry in &slot.rows.entries {
                let answer = match entry.and_then(|i| answers.rows.get(i)) {
                    Some(Ok(answer)) => answer.bytes(),
                    Some(Err(e)) => e.message().len(),
                    None => 0,
                };
                bytes = bytes.saturating_add(answer).saturating_add(ROW_BYTES);
            }
        }
        bytes
    }

    /// The input with the calls' columns, and the reservation that covers it.
    /// Every call is done, and `output_bytes` are reserved.
    fn finish(self, calls: &[Call], schema: &SchemaRef) -> Result<(Batch, Reservation)> {
        let (data, weights) = self.input.into_parts();
        let rows = data.num_rows();
        let mut columns = data.columns().to_vec();
        for (call, slot) in calls.iter().zip(self.slots) {
            match slot.state {
                SlotState::Done(answers) => {
                    columns.push(call.column(&answers.rows, &slot.rows)?);
                    drop(answers.reservation);
                }
                SlotState::Failed(e) => return Err(e),
                SlotState::Pending(_) => return Err(internal("an AI call is not done".to_owned())),
            }
        }
        let out = RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| internal(format!("the output of an AI call: {e}")))?;
        Ok((Batch::with_weights(out, weights)?, self.reservation))
    }
}

/// The slices of a task, oldest first.
#[derive(Default)]
struct Pending {
    slices: VecDeque<Slice>,
}

impl Pending {
    /// Polls every call once; the first failure, if there is one.
    fn poll(&mut self, cx: &mut Context<'_>) -> Option<KrishivError> {
        for slice in &mut self.slices {
            slice.poll(cx);
        }
        self.slices.iter().find_map(Slice::failure).cloned()
    }

    /// Whether the task may go on: a call failed, or every request got its
    /// permit and there is room for a slice.
    fn unblocked(&mut self, cx: &mut Context<'_>, most: usize) -> bool {
        if self.poll(cx).is_some() {
            return true;
        }
        // Only the newest slice can have waiting requests: the task did not
        // take it before the others had none.
        let waits = self
            .slices
            .back()
            .is_some_and(|s| !s.is_done() && s.queue.waits(cx.waker()));
        let full = self.slices.len() >= most && self.slices.front().is_some_and(|s| !s.is_done());
        !waits && !full
    }

    /// The oldest slice, when it is done.
    fn take_ready(&mut self) -> Option<Slice> {
        if self.slices.front()?.is_done() {
            self.slices.pop_front()
        } else {
            None
        }
    }
}

struct EvalLocal {
    store: LocalState,
    pending: Arc<Mutex<Pending>>,
    /// A finished batch the store had no memory for.
    ready: Option<Batch>,
    env: Arc<RequestEnv>,
    io: Handle,
    driver: u32,
    partition: u32,
}

/// What a driver had left when its input ended.
type Leftover = (u32, Option<Batch>, VecDeque<Slice>);

struct EvalGlobal {
    store: GlobalState,
    leftover: Mutex<Vec<Leftover>>,
}

impl Sink for AiEvalSink {
    fn name(&self) -> &'static str {
        NAME
    }

    fn keeps_source_order(&self) -> bool {
        true
    }

    fn lane_safe(&self) -> bool {
        true
    }

    fn combine_unordered(&self) -> bool {
        true
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(EvalGlobal {
            store: self.store.global_state(ctx)?,
            leftover: Mutex::new(Vec::new()),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        let g = global_ref::<EvalGlobal>(global, NAME)?;
        let limits = self.runtime.limits();
        Ok(Box::new(EvalLocal {
            store: self.store.local_state(ctx, &g.store)?,
            pending: Arc::new(Mutex::new(Pending::default())),
            ready: None,
            env: Arc::new(RequestEnv {
                query: ctx.query().id().0.to_string(),
                limits,
                task: Semaphore::new(limits.per_task.max(1)),
                session: self.runtime.session_permits(),
                deadline: self.runtime.deadline().map(Into::into),
                log: self.runtime.call_log(),
                usage: self.runtime.usage(),
                memory: Arc::clone(ctx.consumer().consumer()),
            }),
            io: ctx.executor().io_handle().clone(),
            driver: ctx.partition(),
            partition: ctx.partition().wrapping_sub(ctx.numbering_base()),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        global: &GlobalState,
    ) -> Result<SinkStatus> {
        let g = global_ref::<EvalGlobal>(global, NAME)?;
        let l = local_mut::<EvalLocal>(local, NAME)?;
        if let Some(ready) = l.ready.take()
            && let Some(status) = self.store(l, ready, g)?
        {
            return Ok(status);
        }
        let failure = lock(&l.pending).poll(&mut Context::from_waker(noop_waker_ref()));
        if let Some(e) = failure {
            return Err(e);
        }
        loop {
            let next = lock(&l.pending).take_ready();
            let Some(mut done) = next else { break };
            let bytes = done.output_bytes();
            if done.reservation.try_grow(bytes).is_err() {
                lock(&l.pending).slices.push_front(done);
                return Ok(SinkStatus::NeedMemory { bytes });
            }
            let (batch, reservation) = done.finish(&self.calls, &self.schema)?;
            // The store reserves the batch itself.
            drop(reservation);
            if let Some(status) = self.store(l, batch, g)? {
                return Ok(status);
            }
        }
        if input.num_rows() > 0 {
            let input = crate::operators::owned_rows(input)?;
            // Beside its input a slice keeps, per call, one entry per row and a
            // copy of each distinct text.
            let held = input.data().get_array_memory_size();
            let entries = input.num_rows() * size_of::<Option<usize>>();
            let bytes = held.saturating_add(self.calls.len() * entries);
            let mut reservation = l.env.memory.reservation();
            if reservation.try_grow(bytes).is_err() {
                return Ok(SinkStatus::NeedMemory { bytes });
            }
            let Some(slice) = self.submit(l, input, reservation)? else {
                // The most the copies can take.
                let bytes = bytes.saturating_add(self.calls.len() * held);
                return Ok(SinkStatus::NeedMemory { bytes });
            };
            lock(&l.pending).slices.push_back(slice);
        }
        let most = l.env.limits.per_task.max(1) * SLICES_PER_REQUEST;
        let pending = Arc::clone(&l.pending);
        Ok(SinkStatus::Blocked(Box::pin(poll_fn(move |cx| {
            if lock(&pending).unblocked(cx, most) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))))
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let g = global_ref::<EvalGlobal>(global, NAME)?;
        let l = local
            .downcast::<EvalLocal>()
            .map_err(|_| internal("wrong local state for AiEval".to_owned()))?;
        let EvalLocal {
            store,
            pending,
            ready,
            driver,
            ..
        } = *l;
        let slices = std::mem::take(&mut lock(&pending).slices);
        if ready.is_some() || !slices.is_empty() {
            lock(&g.leftover).push((driver, ready, slices));
        }
        self.store.combine(store, &g.store)
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let g = global_ref::<EvalGlobal>(global, NAME)?;
            let mut leftover = std::mem::take(&mut *lock(&g.leftover));
            let mut cancelled = std::pin::pin!(ctx.query().cancelled());
            poll_fn(|cx| {
                if cancelled.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Err(ctx.query().cancellation()));
                }
                let mut done = true;
                for slice in leftover.iter_mut().flat_map(|(_, _, s)| s.iter_mut()) {
                    done &= slice.poll(cx);
                    if let Some(e) = slice.failure() {
                        return Poll::Ready(Err(e.clone()));
                    }
                }
                if done {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
            .await?;
            for (driver, ready, slices) in leftover {
                ctx.query().check_cancelled()?;
                if let Some(ready) = ready {
                    let batch = crate::operators::owned_rows(ready)?;
                    self.store_part(&g.store, driver, batch, ctx).await?;
                }
                // One part per slice, so the next slice is built with the
                // finished ones already in the store (or spilled).
                for mut slice in slices {
                    let bytes = slice.output_bytes();
                    let grown = slice.reservation.grow(bytes).await;
                    grown.map_err(KrishivError::from)?;
                    let (batch, built) = slice.finish(&self.calls, &self.schema)?;
                    let batch = crate::operators::owned_rows(batch)?;
                    // The part has its own reservation, so the batch moves to it.
                    drop(built);
                    self.store_part(&g.store, driver, batch, ctx).await?;
                }
            }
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
            let l = local_mut::<EvalLocal>(local, NAME)?;
            self.store.spill(&mut l.store, target, ctx).await
        })
    }
}

/// The global state the operator's reader takes its batches from: the store's
/// own; `None` for the state of another sink.
pub(crate) fn store_state(global: &GlobalState) -> Option<GlobalState> {
    global
        .downcast_ref::<EvalGlobal>()
        .map(|g| Arc::clone(&g.store))
}

#[cfg(test)]
mod tests;
