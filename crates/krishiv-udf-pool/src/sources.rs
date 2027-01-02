// SPDX-License-Identifier: Apache-2.0
//! A Spark Connect client's Python data sources on the pool (design P3-T040 part 2 §5.3): the three steps
//! Spark runs in Python workers of their own, each on a worker of the session's owner, in the sandbox like any
//! call, on a pool call thread. [`SourceClass::create`] makes the instance (at analysis), [`SourceInstance::plan`]
//! its reader and partitions (once per physical plan, with the filters over the scan; no rows) and
//! [`SourceRead::open`] reads one partition as a stream of batches (`source_read.rs`), each partition a call of its
//! own, so they run in parallel up to the pool's caps. Dropping a step's future, or a partition's stream, cancels
//! it: its worker is killed.
//!
//! What a step hands the next (the pickled instance, the pickled reader with its partitions) stays here as opaque
//! bytes, so the steps may run on different workers. Wire `source`/`sourced` (`pool_worker.py`): both directions
//! in memfds. The Python side is `python/krishiv/_udf/source.py`.
//!
//! A failure of `create` or `plan` is `PYTHON_DATA_SOURCE_ERROR` with Spark's action and type
//! (`UserDefinedPythonDataSource.scala`); one of `read` is `PYTHON_EXCEPTION`, as a failed read task's.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_schema::{Schema, SchemaRef};
use futures::channel::oneshot;
use futures::future::BoxFuture;
use krishiv_common::error::{
    InternalError, KrishivError, OperationCanceled, PythonDataSourceError,
};
use krishiv_exec::SourceFilter;
use krishiv_io::{ColumnPath, ScalarValue};
use krishiv_types::arrow::client_arrow_type;
use krishiv_types::{DataType, StructField, StructType};
use serde_json::{Value, json};

use crate::artifacts::ArtifactSet;
use crate::pool::{Owner, Pool};
use crate::runtime::{CallState, CancelOnDrop, NEXT_PAYLOAD, Registered, SessionUdfs, with_worker};
use crate::source_read::{PartitionRead, SpillTo, partition_read};
use crate::worker::{PythonPayload, Worker};

/// The eval type a data source's class is loaded under (`pool_worker.py` `SOURCE_EVAL_TYPE`; none of Spark's).
const SOURCE_EVAL_TYPE: i32 = -1;

/// The most bytes a `create` or `plan` answer may hold: the pickled instance, or the reader and its partitions.
/// The server keeps them for as long as the plan lives and no memory reservation counts them, so the bound is what
/// a pickled reader needs. Spark sets no limit.
pub(crate) const MAX_STEP_RESULT: u64 = 16 << 20;

/// The most bytes of JSON in an answer: a schema, or the positions of the filters a reader took.
pub(crate) const MAX_STEP_JSON: u64 = 1 << 20;

/// What the server reads of a `create` or `plan` answer (untrusted).
#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct StepJson {
    /// `create`: the schema as Spark's JSON.
    json: Option<String>,
    /// `create`: the schema as DDL text, when `schema()` returned a string.
    ddl: Option<String>,
    /// `plan`: the positions of the offered filters the reader took.
    pushed: Vec<u32>,
    /// `plan`, and a stream's `partitions`: how many partitions there are.
    count: u64,
    /// A stream's `initialOffset` and `latestOffset`: the offset's JSON text, as Python wrote it.
    pub(crate) offset: Option<String>,
    /// A stream's `partitions`: the reader read the batch's rows ahead, and its worker holds them.
    pub(crate) fetched: bool,
}

impl StepJson {
    /// The JSON part `bytes` of an answer.
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(bytes)
            .map_err(|e| format!("a data source answer that is not the step's JSON: {e}"))
    }
}

/// A registered Python data source: a worker loads its class once, so keep one per registration.
#[derive(Clone)]
pub struct SourcePayload(pub(crate) Registered);

impl std::fmt::Debug for SourcePayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SourcePayload").field(&self.0.name).finish()
    }
}

impl SourcePayload {
    /// The class `command` (Spark Connect's `PythonDataSource.command`: the class alone, cloudpickled for Python
    /// `python_ver`) registered under `name`.
    pub fn new(name: impl Into<String>, command: Arc<[u8]>, python_ver: impl Into<String>) -> Self {
        SourcePayload(Registered {
            id: NEXT_PAYLOAD.fetch_add(1, Ordering::Relaxed),
            name: name.into(),
            payload: PythonPayload {
                command,
                eval_type: SOURCE_EVAL_TYPE,
                python_ver: python_ver.into(),
            },
        })
    }
}

/// A registered Python data source class of one session, as [`SessionUdfs::source_class`] gives it.
///
/// [`SessionUdfs::source_class`]: crate::SessionUdfs::source_class
#[derive(Clone)]
pub struct SourceClass {
    host: Arc<Host>,
}

/// Where a source's steps run, and what its class is.
pub(crate) struct Host {
    pub(crate) pool: Pool,
    pub(crate) owner: Owner,
    pub(crate) artifacts: Arc<ArtifactSet>,
    /// The class, loaded once per worker.
    pub(crate) registered: Registered,
    pub(crate) conf: Arc<BTreeMap<String, String>>,
}

impl std::fmt::Debug for SourceClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SourceClass")
            .field(&self.host.registered.name)
            .finish()
    }
}

/// An instance `create` made: pickled, with its schema. It holds up to 16 MiB that no memory reservation counts.
#[derive(Clone)]
pub struct SourceInstance {
    pub(crate) host: Arc<Host>,
    pub(crate) pickled: Buffer,
    schema: StructType,
}

impl std::fmt::Debug for SourceInstance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceInstance")
            .field("name", &self.host.registered.name)
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

/// A planned read: the pickled reader and its partitions. It holds up to 16 MiB beside its instance's, with no
/// memory reservation.
#[derive(Clone)]
pub struct SourceRead {
    instance: SourceInstance,
    /// The pickled reader, then the pickled partitions.
    planned: Buffer,
    /// Where each of them ends in `planned`.
    ends: Arc<[usize]>,
    /// Per offered filter, in order: the reader took it, so the engine need not apply it again.
    pub pushed: Vec<bool>,
}

impl std::fmt::Debug for SourceRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceRead")
            .field("name", &self.instance.host.registered.name)
            .field("partitions", &self.count())
            .field("pushed", &self.pushed)
            .finish_non_exhaustive()
    }
}

/// What [`SourceRead::open`] may use.
#[derive(Debug, Clone)]
pub struct SourceReadLimits {
    /// The most rows of a batch made of rows (`spark.sql.execution.arrow.maxRecordsPerBatch`; none for 0 or less,
    /// as in Spark); a source that yields batches sizes its own.
    pub max_records_per_batch: i64,
    /// Where batches go that wait for their consumer while other calls wait for the pool. Name a directory on a
    /// disk: on a `tmpfs` (often `/tmp`) they would take memory that no reservation counts.
    pub spill_dir: PathBuf,
    /// The most bytes one partition may hold there, give or take a block of the file system.
    pub max_spill_bytes: u64,
}

impl SourceClass {
    pub(crate) fn new(
        pool: &Pool,
        owner: &Owner,
        artifacts: Arc<ArtifactSet>,
        conf: Arc<BTreeMap<String, String>>,
        registered: Registered,
    ) -> Self {
        SourceClass {
            host: Arc::new(Host {
                pool: pool.clone(),
                owner: owner.clone(),
                artifacts,
                registered,
                conf,
            }),
        }
    }

    /// Makes an instance of the class with `options`, its schema the user's `schema` or else its own; `parse`
    /// reads the DDL text of a `schema()` that returns a string (the session's parser).
    ///
    /// # Errors
    /// `PYTHON_DATA_SOURCE_ERROR` when the user's code fails or gives no schema Spark takes;
    /// `OPERATION_CANCELED` once the future is dropped; the pool's own refusals.
    pub fn create(
        &self,
        options: &[(String, String)],
        schema: Option<&StructType>,
        parse: impl FnOnce(&str) -> Result<DataType, KrishivError> + Send + 'static,
    ) -> BoxFuture<'static, Result<SourceInstance, KrishivError>> {
        let host = Arc::clone(&self.host);
        let request = json!({
            "name": host.registered.name,
            "options": options,
            "schema": schema.map(|s| DataType::Struct(s.clone()).json()),
        });
        let step = host.step("create", Buffer::from(&[0u8; 0]), request, MAX_STEP_RESULT);
        Box::pin(async move {
            let answer = step.await?;
            let schema = schema_of(&answer.json, parse)?;
            Ok(SourceInstance {
                host,
                pickled: answer.blob,
                schema,
            })
        })
    }
}

impl SourceInstance {
    /// The same instance, its steps run by `session`'s workers with that session's files: for a session
    /// copied from the one the instance was made in, which may end first. The class and the
    /// configuration it was loaded with stay.
    #[must_use]
    pub fn for_session(&self, session: &SessionUdfs) -> Self {
        Self {
            host: Arc::new(session.host_of(&self.host)),
            ..self.clone()
        }
    }

    /// The schema of the rows a read gives.
    #[must_use]
    pub fn schema(&self) -> &StructType {
        &self.schema
    }

    /// The Arrow schema of the batches a read gives: the engine's forms, but decimals as `Decimal128`, as
    /// Python sends them.
    #[must_use]
    pub fn arrow_schema(&self) -> SchemaRef {
        Arc::new(Schema::new(
            self.schema
                .fields()
                .iter()
                .map(|f| {
                    let field = f.data_type().to_arrow_field(f.name(), f.nullable());
                    let client = client_arrow_type(field.data_type());
                    field.with_data_type(client)
                })
                .collect::<Vec<_>>(),
        ))
    }

    /// Plans one read: the reader, offered `filters` when `pushdown`
    /// (`spark.sql.python.filterPushdown.enabled`) is on, and its partitions.
    ///
    /// # Errors
    /// `PYTHON_DATA_SOURCE_ERROR` when the user's code fails, or the reader takes filters while `pushdown` is off;
    /// otherwise as [`SourceClass::create`].
    pub fn plan(
        &self,
        filters: &[SourceFilter],
        pushdown: bool,
    ) -> BoxFuture<'static, Result<SourceRead, KrishivError>> {
        let specs: Result<Vec<Value>, KrishivError> = filters.iter().map(filter_spec).collect();
        let specs = match specs {
            Ok(specs) => specs,
            Err(e) => return Box::pin(std::future::ready(Err(e))),
        };
        let instance = self.clone();
        let offered = filters.len();
        let request = json!({
            "schema": DataType::Struct(self.schema.clone()).json(),
            "filters": specs,
            "pushdown": pushdown,
        });
        let step = self
            .host
            .step("plan", self.pickled.clone(), request, MAX_STEP_RESULT);
        Box::pin(async move {
            let answer = step.await?;
            let pushed = pushed_flags(&answer.json, offered)?;
            let (planned, ends) = planned_pieces(&answer)?;
            Ok(SourceRead {
                instance,
                planned,
                ends,
                pushed,
            })
        })
    }
}

impl SourceRead {
    /// The same planned read on `session`'s workers ([`SourceInstance::for_session`]).
    #[must_use]
    pub fn for_session(&self, session: &SessionUdfs) -> Self {
        Self {
            instance: self.instance.for_session(session),
            ..self.clone()
        }
    }

    /// How many partitions there are; at least one (a reader without partitions is read once, as in Spark).
    #[must_use]
    pub fn count(&self) -> usize {
        self.ends.len() - 1
    }

    /// What a worker needs to read `partition`: the reader and that partition alone, and the reader's length.
    fn partition(&self, partition: usize) -> Option<(Vec<u8>, usize)> {
        let reader = *self.ends.first()?;
        let (from, to) = (self.ends.get(partition)?, self.ends.get(partition + 1)?);
        let bytes = self.planned.as_slice();
        Some((
            [bytes.get(..reader)?, bytes.get(*from..*to)?].concat(),
            reader,
        ))
    }

    /// Starts reading partition `partition` (from 0) with a reader of its own, on a pool call thread: it holds one
    /// worker until the partition's end, and waits for one as any call does. So open a partition only when its
    /// rows are wanted next, and drop the stream when the query ends: an open partition nobody reads spills as
    /// soon as another call waits for a worker, and a worker that never answers is held until the drop.
    ///
    /// The stream fails with `PYTHON_EXCEPTION` when the user's code fails or returns rows unlike the schema, with
    /// `KRISHIV_PYTHON_DATA_SOURCE_LIMIT` when more than `limits.max_spill_bytes` wait on disk, and otherwise as
    /// [`SourceClass::create`].
    ///
    /// # Errors
    /// `KRISHIV_PYTHON_WORKER_LIMIT` when the session's only worker (`maxPerSession` 1) is held by an open Python
    /// operator, which may wait for these rows; `INTERNAL_ERROR` for a partition that does not exist.
    pub fn open(
        &self,
        partition: usize,
        limits: SourceReadLimits,
    ) -> Result<PartitionRead, KrishivError> {
        let Some((planned, reader)) = self.partition(partition) else {
            return Err(internal("a data source partition that does not exist"));
        };
        self.instance.open_read("read", planned, reader, limits)
    }
}

impl SourceReadLimits {
    /// `max_records_per_batch` as the worker takes it.
    pub(crate) fn max_rows(&self) -> i64 {
        if self.max_records_per_batch > 0 {
            self.max_records_per_batch
        } else {
            i64::from(i32::MAX)
        }
    }

    /// Where the batches of source `name` spill.
    pub(crate) fn spill_to(self, name: &str) -> SpillTo {
        SpillTo {
            source: name.to_owned(),
            dir: self.spill_dir,
            limit: self.max_spill_bytes,
        }
    }
}

impl SourceInstance {
    /// Runs `step`, a read of one partition, as a call of its own ([`SourceRead::open`] says how it behaves). `blob`
    /// is what the step reads: a first part of `first` bytes (the reader, or the instance), then the partition.
    pub(crate) fn open_read(
        &self,
        step: &'static str,
        blob: Vec<u8>,
        first: usize,
        limits: SourceReadLimits,
    ) -> Result<PartitionRead, KrishivError> {
        let host = Arc::clone(&self.host);
        let request = json!({
            "schema": DataType::Struct(self.schema.clone()).json(),
            "max_rows": limits.max_rows(),
            "reader": first,
            "conf": *host.conf,
        });
        let spill = limits.spill_to(&host.registered.name);
        let call = Arc::new(Mutex::new(CallState::default()));
        let cancel = CancelOnDrop(Arc::clone(&call));
        let (sender, stream) = partition_read(self.arrow_schema(), cancel);
        self.host.pool.submit(
            &self.host.owner,
            Box::new(move || {
                let max = host.pool.max_result_bytes();
                let result = with_worker(
                    &host.pool,
                    &host.owner,
                    &host.registered,
                    &host.artifacts,
                    &call,
                    None,
                    |worker| {
                        worker.start_source_read(&host.registered, step, &blob, &request)?;
                        while let Some(batch) = worker.source_batch(max)? {
                            let refused = match sender.put(
                                batch,
                                || host.pool.calls().contended(&host.owner),
                                &spill,
                            ) {
                                Ok(true) => None,
                                Ok(false) => Some(OperationCanceled {}.into()),
                                Err(e) => Some(e),
                            };
                            if let Some(e) = refused {
                                // It waits for a `next` that never comes.
                                worker.abandon();
                                return Err(e);
                            }
                            worker.send_next()?;
                        }
                        Ok(())
                    },
                );
                // The worker is given back by now.
                sender.finish(result);
            }),
        )?;
        Ok(stream)
    }
}

/// A step's answer: the bytes for the next step, and what the server reads of it.
pub(crate) struct StepAnswer {
    pub(crate) blob: Buffer,
    pub(crate) json: StepJson,
}

impl Host {
    /// Runs `step` over `blob` and `request` on a worker (see the module doc).
    pub(crate) fn step(
        self: &Arc<Self>,
        step: &'static str,
        blob: Buffer,
        request: Value,
        max: u64,
    ) -> BoxFuture<'static, Result<StepAnswer, KrishivError>> {
        self.run(request, move |worker, host, request| {
            worker.source_step(&host.registered, step, blob.as_slice(), request, max)
        })
    }

    /// Runs `step`, which writes `rows`, as [`Self::step`] does.
    pub(crate) fn write_step(
        self: &Arc<Self>,
        step: &'static str,
        blob: Buffer,
        request: Value,
        mut rows: impl Iterator<Item = Result<RecordBatch, KrishivError>> + Send + 'static,
        max: u64,
    ) -> BoxFuture<'static, Result<StepAnswer, KrishivError>> {
        self.run(request, move |worker, host, request| {
            let blob = blob.as_slice();
            worker.source_write(&host.registered, step, blob, request, &mut rows, max)
        })
    }

    /// Runs `body` with `request` and the session's conf on a worker, as a call of its own.
    fn run(
        self: &Arc<Self>,
        mut request: Value,
        body: impl FnOnce(&mut Worker, &Host, &Value) -> Result<StepAnswer, KrishivError>
        + Send
        + 'static,
    ) -> BoxFuture<'static, Result<StepAnswer, KrishivError>> {
        request["conf"] = json!(*self.conf);
        let (done, result) = oneshot::channel();
        let call = Arc::new(Mutex::new(CallState::default()));
        let cancel = CancelOnDrop(Arc::clone(&call));
        let host = Arc::clone(self);
        let submitted = self.pool.submit(
            &self.owner,
            Box::new(move || {
                let answer = with_worker(
                    &host.pool,
                    &host.owner,
                    &host.registered,
                    &host.artifacts,
                    &call,
                    None,
                    |worker| body(worker, &host, &request),
                );
                let _ = done.send(answer);
            }),
        );
        if let Err(e) = submitted {
            return Box::pin(std::future::ready(Err(e)));
        }
        Box::pin(async move {
            let _cancel = cancel;
            result.await.unwrap_or_else(|_| {
                Err(internal(
                    "a Python data source's step ended without a result",
                ))
            })
        })
    }
}

pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

fn create_failed(msg: String) -> KrishivError {
    PythonDataSourceError {
        action: "create".to_owned(),
        r#type: "instance".to_owned(),
        msg,
    }
    .into()
}

/// The schema of a `create` answer: Spark's JSON, or DDL text when `schema()` returned a string, whose parse error
/// is the caller's. A type that is no struct is one column `value`, as the embedded host reads it. The answer is
/// the worker's (untrusted).
fn schema_of(
    answer: &StepJson,
    parse: impl FnOnce(&str) -> Result<DataType, KrishivError>,
) -> Result<StructType, KrishivError> {
    let parsed = match (answer.json.as_deref(), answer.ddl.as_deref()) {
        (Some(json), _) => DataType::from_json(json)
            .map_err(|e| create_failed(format!("the source's schema is unreadable: {e}")))?,
        (None, Some(ddl)) => parse(ddl)?,
        (None, None) => return Err(create_failed("the source gave no schema".to_owned())),
    };
    Ok(match parsed {
        DataType::Struct(fields) => fields,
        other => StructType::new([StructField::new("value", other, true)]),
    })
}

/// Per offered filter, whether a `plan` answer (untrusted) says the reader took it.
fn pushed_flags(answer: &StepJson, offered: usize) -> Result<Vec<bool>, KrishivError> {
    let mut pushed = vec![false; offered];
    for &position in &answer.pushed {
        let flag = usize::try_from(position)
            .ok()
            .and_then(|i| pushed.get_mut(i))
            .ok_or_else(|| {
                KrishivError::from(PythonDataSourceError {
                    action: "initialize".to_owned(),
                    r#type: "reader".to_owned(),
                    msg: "the Python worker named a filter it was not offered".to_owned(),
                })
            })?;
        *flag = true;
    }
    Ok(pushed)
}

/// The reader and partitions of a `plan` answer (untrusted), one after the other, and where each ends: the answer
/// starts with their lengths (`source.py` `plan`), at least two, which must cover the rest of it exactly.
fn planned_pieces(answer: &StepAnswer) -> Result<(Buffer, Arc<[usize]>), KrishivError> {
    if answer.json.count == 0 {
        return Err(wrong_pieces(answer));
    }
    pieces_of(answer)
}

/// [`planned_pieces`] of an answer that may have no partitions (a stream's batch).
pub(crate) fn pieces_of(answer: &StepAnswer) -> Result<(Buffer, Arc<[usize]>), KrishivError> {
    let bytes = answer.blob.as_slice();
    let pieces = || {
        let count = usize::try_from(answer.json.count).ok()?;
        let table = count.checked_add(1)?.checked_mul(size_of::<u64>())?;
        let (lengths, _) = bytes.split_at_checked(table)?.0.as_chunks();
        let mut end = 0_usize;
        let ends = lengths
            .iter()
            .map(|n| {
                end = end.checked_add(usize::try_from(u64::from_le_bytes(*n)).ok()?)?;
                Some(end)
            })
            .collect::<Option<Arc<[usize]>>>()?;
        (end == bytes.len() - table).then(|| (answer.blob.slice(table), ends))
    };
    pieces().ok_or_else(|| wrong_pieces(answer))
}

fn wrong_pieces(answer: &StepAnswer) -> KrishivError {
    PythonDataSourceError {
        action: "generate".to_owned(),
        r#type: "read partitions".to_owned(),
        msg: format!(
            "the Python worker answered with {} partitions in {} bytes",
            answer.json.count,
            answer.blob.len()
        ),
    }
    .into()
}

/// One filter as `source.py` `_filter` reads it: `[kind, attribute path, value]`; `Not` holds the inner one.
fn filter_spec(filter: &SourceFilter) -> Result<Value, KrishivError> {
    let leaf = |kind: &str, p: &ColumnPath, value: Value| json!([kind, p.0, value]);
    Ok(match filter {
        SourceFilter::EqualTo(p, v) => leaf("EqualTo", p, value_spec(v)?),
        SourceFilter::EqualNullSafe(p, v) => leaf("EqualNullSafe", p, value_spec(v)?),
        SourceFilter::GreaterThan(p, v) => leaf("GreaterThan", p, value_spec(v)?),
        SourceFilter::GreaterThanOrEqual(p, v) => leaf("GreaterThanOrEqual", p, value_spec(v)?),
        SourceFilter::LessThan(p, v) => leaf("LessThan", p, value_spec(v)?),
        SourceFilter::LessThanOrEqual(p, v) => leaf("LessThanOrEqual", p, value_spec(v)?),
        SourceFilter::In(p, values) => {
            let values = values
                .iter()
                .map(value_spec)
                .collect::<Result<Vec<_>, _>>()?;
            leaf("In", p, Value::Array(values))
        }
        SourceFilter::IsNull(p) => leaf("IsNull", p, Value::Null),
        SourceFilter::IsNotNull(p) => leaf("IsNotNull", p, Value::Null),
        SourceFilter::StringStartsWith(p, s) => leaf("StringStartsWith", p, json!(s)),
        SourceFilter::StringEndsWith(p, s) => leaf("StringEndsWith", p, json!(s)),
        SourceFilter::StringContains(p, s) => leaf("StringContains", p, json!(s)),
        SourceFilter::Not(inner) => json!(["Not", [], filter_spec(inner)?]),
    })
}

/// A pushed value as `source.py` `_value` reads it: plain JSON where that is exact, else `[type, text]`.
fn value_spec(value: &ScalarValue) -> Result<Value, KrishivError> {
    use ScalarValue as V;
    Ok(match value {
        V::Null => Value::Null,
        V::Boolean(v) => json!(v),
        V::Int8(v) => json!(v),
        V::Int16(v) => json!(v),
        V::Int32(v) => json!(v),
        V::Int64(v) => json!(v),
        // JSON has no NaN or infinity; Rust's text of a float reads back exactly in Python.
        V::Float32(v) => json!(["float", f64::from(*v).to_string()]),
        V::Float64(v) => json!(["float", v.to_string()]),
        V::Utf8(v) => json!(v),
        V::Binary(v) => json!(["binary", crate::relation::hex(v)]),
        V::Decimal128 {
            unscaled, scale, ..
        } => json!(["decimal", format!("{unscaled}E{}", -i32::from(*scale))]),
        V::Date32(days) => json!(["date", days]),
        V::TimestampMicros(micros) => json!(["timestamp", micros]),
        V::TimestampNtzMicros(micros) => json!(["timestamp_ntz", micros]),
        _ => return Err(internal("a pushed value of a type with no Python form")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(name: &str) -> ColumnPath {
        ColumnPath(vec![name.to_owned()])
    }

    #[test]
    fn filters_keep_their_values_exactly() {
        let spec = |v: ScalarValue| filter_spec(&SourceFilter::EqualTo(path("a"), v)).unwrap();
        assert_eq!(
            spec(ScalarValue::Int64(i64::MAX)),
            json!(["EqualTo", ["a"], i64::MAX])
        );
        assert_eq!(
            spec(ScalarValue::Float64(f64::NAN)),
            json!(["EqualTo", ["a"], ["float", "NaN"]])
        );
        assert_eq!(
            spec(ScalarValue::Binary(vec![0, 255])),
            json!(["EqualTo", ["a"], ["binary", "00ff"]])
        );
        let not = SourceFilter::Not(Box::new(SourceFilter::IsNull(path("b"))));
        assert_eq!(
            filter_spec(&not).unwrap(),
            json!(["Not", [], ["IsNull", ["b"], null]])
        );
    }

    #[test]
    fn a_worker_cannot_claim_a_filter_it_was_not_offered() {
        let plan = |text: &str| StepJson::parse(text.as_bytes());
        assert_eq!(
            pushed_flags(&plan(r#"{"pushed":[1]}"#).unwrap(), 2).unwrap(),
            [false, true]
        );
        assert!(pushed_flags(&plan(r#"{"pushed":[2]}"#).unwrap(), 2).is_err());
    }

    #[test]
    fn an_answer_is_only_the_json_of_its_step() {
        for bad in [
            r#"{"pushed":["0"]}"#,
            r#"{"pushed":[[[[0]]]]}"#,
            r#"{"pushed":[-1]}"#,
            r#"{"count":-1}"#,
            r#"{"other":1}"#,
            "[1]",
            "",
        ] {
            assert!(StepJson::parse(bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_worker_cannot_claim_other_partitions_than_it_sent() {
        let planned = |count: u64, lengths: &[u64], rest: &[u8]| {
            let mut blob: Vec<u8> = lengths.iter().flat_map(|n| n.to_le_bytes()).collect();
            blob.extend(rest);
            planned_pieces(&StepAnswer {
                blob: Buffer::from_vec(blob),
                json: answer(&json!({"count": count}).to_string()),
            })
        };
        let (pieces, ends) = planned(2, &[2, 0, 3], b"rrppp").unwrap();
        assert_eq!((pieces.as_slice(), &*ends), (&b"rrppp"[..], &[2, 2, 5][..]));
        for (count, lengths, rest) in [
            (0, &[5][..], &b"rrppp"[..]),
            (1, &[2], b""),
            (1, &[2, 2], b"rrppp"),
            (1, &[2, 4], b"rrppp"),
            (1, &[u64::MAX, 6], b"rrppp"),
            (3, &[2, 3], b"rrppp"),
            (u64::MAX, &[2, 3], b"rrppp"),
        ] {
            let e = planned(count, lengths, rest).unwrap_err();
            assert!(
                e.to_string().contains("generate"),
                "{count} {lengths:?}: {e}"
            );
        }
    }

    fn answer(text: &str) -> StepJson {
        StepJson::parse(text.as_bytes()).unwrap()
    }

    #[test]
    fn a_schema_is_json_or_ddl_and_a_type_is_wrapped() {
        let ddl = |text: &str| {
            assert_eq!(text, "int");
            Ok(DataType::Integer)
        };
        let wrapped = schema_of(&answer(r#"{"ddl":"int"}"#), ddl).unwrap();
        assert_eq!(
            wrapped,
            StructType::new([StructField::new("value", DataType::Integer, true)])
        );
        let never = |_: &str| Err(internal("not DDL"));
        for bad in [answer("{}"), answer(r#"{"json":"{"}"#)] {
            let e = schema_of(&bad, never).unwrap_err();
            assert!(e.to_string().contains("create"), "{e}");
        }
    }
}
