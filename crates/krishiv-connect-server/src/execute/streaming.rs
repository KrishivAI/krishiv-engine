// SPDX-License-Identifier: Apache-2.0
//! Structured Streaming over Connect (P4 S20; Spark's `SparkConnectPlanner` `handleWriteStreamOperationStart` and the
//! two streaming query commands): the same `readStream` and `writeStream` calls the Rust API makes, so a Connect query
//! and an embedded one share every check and error. A started query is kept with the session after it ends, so that
//! `exception()` still answers. A `foreachBatch` function's requests are served
//! by the `loopback` module (Linux). Progress and listeners are not carried yet.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use krishiv_common::error::{
    ConnectInvalidPlanStreamingQueryNotFound, ConnectInvalidPlanStreamingQueryRunIdMismatch,
    KrishivError, KrishivUnsupportedFeature,
};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::execute_plan_response::ResponseType;
use krishiv_connect::translate::{
    StreamDestination, StreamRead, StreamStartSpec, StreamTriggerSpec,
};
use krishiv_plan::PlanNode;
#[cfg(target_os = "linux")]
use krishiv_session::stream::OwnThread;
use krishiv_session::stream::StreamingQuery;
use krishiv_session::{DataFrame, Session, Trigger};

use crate::execute::Caller;
#[cfg(target_os = "linux")]
use crate::loopback::Loopback;
use crate::manager::SessionEntry;
#[cfg(target_os = "linux")]
use crate::operation::{random_uuid, replay::uuid_text};
#[cfg(target_os = "linux")]
use crate::udf::ForeachBatchCall;
#[cfg(target_os = "linux")]
use krishiv_common::error::InternalError;
#[cfg(target_os = "linux")]
use krishiv_udf_pool::RemoteBatch;

/// The queries this Connect session started, by query id. A later run of a query replaces the earlier one.
#[derive(Default)]
pub(crate) struct Queries(Mutex<HashMap<String, StreamingQuery>>);

impl std::fmt::Debug for Queries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Queries").finish_non_exhaustive()
    }
}

impl Queries {
    fn map(&self) -> std::sync::MutexGuard<'_, HashMap<String, StreamingQuery>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The query `id` names, which must be the run `run_id`.
    fn get(&self, id: &str, run_id: &str) -> Result<StreamingQuery, KrishivError> {
        let query = self.map().get(id).cloned().ok_or_else(|| -> KrishivError {
            ConnectInvalidPlanStreamingQueryNotFound { id: id.to_owned() }.into()
        })?;
        if query.run_id() != run_id {
            return Err(ConnectInvalidPlanStreamingQueryRunIdMismatch {
                id: id.to_owned(),
                run_id: run_id.to_owned(),
                server_run_id: query.run_id().to_owned(),
            }
            .into());
        }
        Ok(query)
    }
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// The plan leaf of a streaming read: what `readStream...load` or `readStream...table` builds.
pub(crate) fn read(session: &Session, read: StreamRead) -> Result<PlanNode, KrishivError> {
    let mut reader = session
        .read_stream()
        .format(&read.format)
        .options(read.options.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    if let Some(name) = read.table {
        return Ok(wait(reader.table(&name))?.plan().node.clone());
    }
    if let Some(schema) = read.schema {
        reader = reader.schema(schema);
    }
    let df = match read.paths.as_slice() {
        [] => reader.load()?,
        [path] => reader.load_path(path)?,
        _ => return Err(unsupported("more than one path in a streaming read")),
    };
    Ok(df.plan().node.clone())
}

/// Waits for `f` inside the synchronous translation. `readStream.table` looks the table up on the session's own
/// executor, so this thread only waits; on a multi-threaded runtime its other tasks move to another worker meanwhile.
fn wait<F: Future>(f: F) -> F::Output {
    use tokio::runtime::{Handle, RuntimeFlavor};

    let run = || futures::executor::block_on(f);
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(run),
        _ => run(),
    }
}

/// Gives one micro-batch to a `foreachBatch` function: the session holds it as a cached relation for
/// the call, and the function's requests about it come back through `loopback`.
#[cfg(target_os = "linux")]
fn run_batch(
    call: &ForeachBatchCall,
    loopback: &Loopback,
    frame: DataFrame,
    batch_id: u64,
) -> Result<(), KrishivError> {
    // Weak: the session holds the query, so the query must not hold the session.
    let Some(entry) = loopback.entry.upgrade() else {
        return Err(InternalError {
            message: "the session of this query is closed".to_owned(),
        }
        .into());
    };
    let frame_id = uuid_text(random_uuid()?);
    entry.cache_frame(frame_id.clone(), frame);
    let done = call(
        RemoteBatch {
            session_id: entry.client_session_id().to_owned(),
            frame_id: frame_id.clone(),
            // Read here, on the query's own thread; the calls come on a pool thread.
            rpc: Loopback {
                own: OwnThread::current(),
                ..loopback.clone()
            }
            .into_rpc(),
        },
        batch_id,
    );
    entry.remove_cached_frame(&frame_id);
    done
}

/// Starts a query over `source` and answers its ids.
pub(crate) async fn start(
    entry: &Arc<SessionEntry>,
    source: &DataFrame,
    spec: StreamStartSpec,
    caller: &Caller,
) -> Result<ResponseType, KrishivError> {
    let mut writer = source
        .write_stream()
        .options(spec.options.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .partition_by(&spec.partition_by);
    if !spec.format.is_empty() {
        writer = writer.format(&spec.format);
    }
    if !spec.output_mode.is_empty() {
        writer = writer.output_mode(&spec.output_mode);
    }
    if !spec.query_name.is_empty() {
        writer = writer.query_name(&spec.query_name);
    }
    if let Some(trigger) = spec.trigger {
        writer = writer.trigger(trigger_of(trigger)?);
    }
    if let Some(foreach) = &spec.foreach {
        // The writer is client code: the check every other Python UDF passes, before it is loaded.
        let session = entry.session();
        crate::auth::enforce(&crate::auth::client_code(), session).await?;
        let call = entry
            .python()
            .foreach(session, &foreach.command, &foreach.python_ver)?;
        // Runs on the query's own thread; a failure replays the batch under the same id.
        writer = writer.foreach_batch(move |df, batch_id| {
            call(futures::executor::block_on(df.collect())?, batch_id)
        });
    }
    #[cfg(target_os = "linux")]
    if let Some(function) = &spec.foreach_batch {
        let session = entry.session();
        crate::auth::enforce(&crate::auth::client_code(), session).await?;
        let call =
            entry
                .python()
                .foreach_batch(session, &function.command, &function.python_ver)?;
        let loopback = Loopback {
            entry: Arc::downgrade(entry),
            limits: caller.limits.clone(),
            budget: caller.budget.clone(),
            inbound: caller.inbound.clone(),
            runtime: tokio::runtime::Handle::current(),
            own: OwnThread::default(),
        };
        writer =
            writer.foreach_batch(move |df, batch_id| run_batch(&call, &loopback, df, batch_id));
    }
    #[cfg(not(target_os = "linux"))]
    let _ = caller;
    #[cfg(not(target_os = "linux"))]
    if spec.foreach_batch.is_some() {
        return Err(KrishivUnsupportedFeature {
            feature: "writeStream.foreachBatch on this server's platform".to_owned(),
        }
        .into());
    }
    let query = match &spec.destination {
        StreamDestination::None => writer.start().await?,
        StreamDestination::Path(path) => writer.start_path(path).await?,
        StreamDestination::Table(name) => writer.to_table(name).await?,
    };
    let result = pb::WriteStreamOperationStartResult {
        query_id: Some(instance_id(&query)),
        name: query.name().unwrap_or_default().to_owned(),
        ..Default::default()
    };
    entry.streams().map().insert(query.id().to_owned(), query);
    Ok(ResponseType::WriteStreamOperationStartResult(result))
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn trigger_of(spec: StreamTriggerSpec) -> Result<Trigger, KrishivError> {
    Ok(match spec {
        StreamTriggerSpec::ProcessingTime(d) => Trigger::ProcessingTime {
            interval_ms: millis(d),
        },
        StreamTriggerSpec::Once => Trigger::Once,
        StreamTriggerSpec::AvailableNow => Trigger::AvailableNow,
        StreamTriggerSpec::Continuous(d) => Trigger::Continuous {
            interval_ms: millis(d),
        },
        StreamTriggerSpec::RealTime(d) => {
            Trigger::real_time(i64::try_from(d.as_millis()).unwrap_or(i64::MAX))?
        }
    })
}

fn instance_id(query: &StreamingQuery) -> pb::StreamingQueryInstanceId {
    pb::StreamingQueryInstanceId {
        id: query.id().to_owned(),
        run_id: query.run_id().to_owned(),
    }
}

/// `streaming_query_command`.
pub(crate) async fn command(
    entry: &SessionEntry,
    command: pb::StreamingQueryCommand,
) -> Result<ResponseType, KrishivError> {
    use pb::streaming_query_command::Command;
    use pb::streaming_query_command_result as res;

    let asked = command.query_id.unwrap_or_default();
    let query = entry.streams().get(&asked.id, &asked.run_id)?;
    let result = match command.command {
        Some(Command::Status(_)) => Some(res::ResultType::Status(status(&query))),
        Some(Command::Stop(_)) => {
            query.stop().await?;
            None
        }
        Some(Command::ProcessAllAvailable(_)) => {
            query.process_all_available().await?;
            None
        }
        Some(Command::Explain(_)) => Some(res::ResultType::Explain(res::ExplainResult {
            result: query.explain(),
        })),
        Some(Command::Exception(_)) => {
            let error = query.exception();
            Some(res::ResultType::Exception(res::ExceptionResult {
                exception_message: error.as_ref().map(ToString::to_string),
                error_class: error.as_ref().map(|e| e.error_class().name().to_owned()),
                stack_trace: None,
            }))
        }
        Some(Command::AwaitTermination(a)) => {
            let terminated = match timeout(a.timeout_ms) {
                Some(limit) => query.await_termination_timeout(limit).await?,
                None => {
                    query.await_termination().await?;
                    true
                }
            };
            Some(res::ResultType::AwaitTermination(
                res::AwaitTerminationResult { terminated },
            ))
        }
        Some(Command::LastProgress(_) | Command::RecentProgress(_)) => {
            return Err(unsupported("streaming query progress over Connect"));
        }
        None => return Err(unsupported("an empty streaming query command")),
    };
    Ok(ResponseType::StreamingQueryCommandResult(
        pb::StreamingQueryCommandResult {
            query_id: Some(instance_id(&query)),
            result_type: result,
        },
    ))
}

fn timeout(ms: Option<i64>) -> Option<Duration> {
    ms.map(|ms| Duration::from_millis(u64::try_from(ms).unwrap_or(0)))
}

fn status(query: &StreamingQuery) -> pb::streaming_query_command_result::StatusResult {
    let status = query.status();
    pb::streaming_query_command_result::StatusResult {
        status_message: status.message,
        is_data_available: status.is_data_available,
        is_trigger_active: status.is_trigger_active,
        is_active: query.is_active(),
    }
}

/// `streaming_query_manager_command`.
pub(crate) async fn manager(
    entry: &SessionEntry,
    command: pb::StreamingQueryManagerCommand,
) -> Result<ResponseType, KrishivError> {
    use pb::streaming_query_manager_command::Command;
    use pb::streaming_query_manager_command_result as res;

    let manager = entry.session().streams();
    let instance = |q: &StreamingQuery| res::StreamingQueryInstance {
        id: Some(instance_id(q)),
        name: q.name().map(str::to_owned),
    };
    let result = match command.command {
        Some(Command::Active(_)) => Some(res::ResultType::Active(res::ActiveResult {
            active_queries: manager.active().iter().map(instance).collect(),
        })),
        // Spark answers no result for an unknown id: PySpark's `get` then returns `None`.
        Some(Command::GetQuery(id)) => manager
            .get(&id)
            .map(|q| res::ResultType::Query(instance(&q))),
        Some(Command::AwaitAnyTermination(a)) => {
            let terminated = match timeout(a.timeout_ms) {
                Some(limit) => manager.await_any_termination_timeout(limit).await?,
                None => {
                    manager.await_any_termination().await?;
                    true
                }
            };
            Some(res::ResultType::AwaitAnyTermination(
                res::AwaitAnyTerminationResult { terminated },
            ))
        }
        Some(Command::ResetTerminated(_)) => {
            manager.reset_terminated();
            Some(res::ResultType::ResetTerminated(true))
        }
        Some(Command::AddListener(_) | Command::RemoveListener(_) | Command::ListListeners(_)) => {
            return Err(unsupported("streaming query listeners over Connect"));
        }
        None => return Err(unsupported("an empty streaming query manager command")),
    };
    Ok(ResponseType::StreamingQueryManagerCommandResult(
        pb::StreamingQueryManagerCommandResult {
            result_type: result,
        },
    ))
}
