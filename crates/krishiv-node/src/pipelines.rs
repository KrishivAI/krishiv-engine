// SPDX-License-Identifier: Apache-2.0
//! `NativePipelineRun` and the pipeline calls of a session: `js/src/pipelines.ts` over
//! `krishiv_session::{pipeline_graph, pipelines}`. Requests and answers are JSON text; the
//! answers are the documents every surface shares (`DeployPlan::to_json` and its siblings).

use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_session::Session;
use krishiv_session::pipeline_graph::{
    NameScope, PipelineGraphBuilder, PipelineSpec, PipelineStart, RunSelection, SpecError,
    register_sql,
};
use krishiv_session::pipelines::{PipelineKey, PipelineStatus, RunEvent, RunRecord};
use napi_derive::napi;
use serde_json::{Value, json};

use crate::NativeSession;
use crate::error::to_json;
use crate::query::Cancel;

/// A dataset name as the plan and status JSON write it.
fn shown(parts: &[String]) -> String {
    let quoted = parts.iter().map(|p| quote_if_needed(p, NameRule::Spark4));
    quoted.collect::<Vec<_>>().join(".")
}

/// The name a definition given as text has in an error.
const INLINE: &str = "<sql>";

/// What a request asks for: a specification on disk, or one written in the program.
#[derive(Debug)]
struct Request {
    source: Source,
    refresh: Vec<String>,
    full_refresh: Vec<String>,
    full_refresh_all: bool,
    dry_run: bool,
    force: bool,
}

#[derive(Debug)]
enum Source {
    /// A specification file, or a folder with one.
    Path(PathBuf),
    /// SQL definitions and the specification's other fields.
    Inline { spec: PipelineSpec, sql: String },
}

impl Request {
    /// Reads the JSON `js/src/pipelines.ts` writes.
    fn parse(text: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(text).map_err(|e| invalid(&e.to_string()))?;
        let source = match optional(&value, "path")? {
            Some(path) => Source::Path(PathBuf::from(path)),
            None => {
                let storage = required(&value, "storage")?;
                Source::Inline {
                    spec: PipelineSpec {
                        name: optional(&value, "name")?.unwrap_or_else(|| storage.clone()),
                        storage,
                        catalog: optional(&value, "catalog")?,
                        database: optional(&value, "database")?,
                        configuration: configuration(&value)?,
                        libraries: Vec::new(),
                        root: PathBuf::new(),
                    },
                    sql: required(&value, "sql")?,
                }
            }
        };
        Ok(Self {
            source,
            refresh: names(&value, "refresh")?,
            full_refresh: names(&value, "fullRefresh")?,
            full_refresh_all: flag(&value, "fullRefreshAll")?,
            dry_run: flag(&value, "dryRun")?,
            force: flag(&value, "force")?,
        })
    }
}

impl Source {
    /// The specification and its graph with every definition registered. Files are read here,
    /// so each run sees them as they are now.
    fn register(self, session: &Session) -> Result<(PipelineSpec, PipelineGraphBuilder), String> {
        let parser = session.parser_options();
        let scope = NameScope {
            catalog: session.catalog().current_catalog(),
            database: session.catalog().current_database(),
        };
        match self {
            Self::Path(path) => {
                let file = if path.is_dir() {
                    PipelineSpec::find(&path).map_err(|e| spec_json(&e))?
                } else {
                    path
                };
                let spec = PipelineSpec::load(&file).map_err(|e| spec_json(&e))?;
                let mut graph = spec.graph(scope);
                for file in spec.files().map_err(|e| spec_json(&e))? {
                    file.register(&mut graph, &parser)
                        .map_err(|e| spec_json(&e))?;
                }
                Ok((spec, graph))
            }
            Self::Inline { spec, sql } => {
                let mut graph = spec.graph(scope);
                register_sql(&mut graph, INLINE, &sql, &parser).map_err(|e| to_json(&e))?;
                Ok((spec, graph))
            }
        }
    }
}

/// A specification error in the shape of `error::to_json`.
fn spec_json(error: &SpecError) -> String {
    match error {
        SpecError::Definition(e) => to_json(e),
        SpecError::Refused {
            class,
            parameters,
            message,
        } => json!({
            "errorClass": class,
            "sqlState": null,
            "messageParameters": parameters,
            "message": format!("[{class}] {message}"),
        })
        .to_string(),
        other => plain(&other.to_string()),
    }
}

/// An error without a class.
fn plain(message: &str) -> String {
    json!({"errorClass": null, "sqlState": null, "messageParameters": {}, "message": message})
        .to_string()
}

fn invalid(why: &str) -> String {
    plain(&format!("Invalid pipeline request: {why}"))
}

/// The string `key`; absent and `null` are the same.
fn optional(value: &Value, key: &str) -> Result<Option<String>, String> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(invalid(&format!("`{key}` must be a string"))),
    }
}

fn required(value: &Value, key: &str) -> Result<String, String> {
    optional(value, key)?.ok_or_else(|| invalid(&format!("`{key}` is missing")))
}

fn flag(value: &Value, key: &str) -> Result<bool, String> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(set)) => Ok(*set),
        Some(_) => Err(invalid(&format!("`{key}` must be true or false"))),
    }
}

fn names(value: &Value, key: &str) -> Result<Vec<String>, String> {
    let wrong = || invalid(&format!("`{key}` must be a list of names"));
    match value.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| item.as_str().map(str::to_owned).ok_or_else(wrong))
            .collect(),
        Some(_) => Err(wrong()),
    }
}

fn configuration(value: &Value) -> Result<BTreeMap<String, String>, String> {
    let wrong = || invalid("`configuration` must map keys to strings");
    match value.get("configuration") {
        None | Some(Value::Null) => Ok(BTreeMap::new()),
        Some(Value::Object(entries)) => entries
            .iter()
            .map(|(key, item)| {
                let item = item.as_str().ok_or_else(wrong)?;
                Ok((key.clone(), item.to_owned()))
            })
            .collect(),
        Some(_) => Err(wrong()),
    }
}

impl NativeSession {
    /// Reads the request's definitions and answers `{name, storage}`; nothing is written.
    pub(crate) fn spec_of(&self, request: &str) -> Result<Result<String, String>, KrishivError> {
        let session = self.session()?;
        Ok((|| {
            let (spec, graph) = Request::parse(request)?.source.register(&session)?;
            graph.finish().map_err(|e| to_json(&e))?;
            Ok(json!({"name": spec.name, "storage": spec.storage}).to_string())
        })())
    }

    /// One lifecycle call on the pipeline that `by` (`storage`, `name` or `id`) `value` names.
    pub(crate) async fn call(
        &self,
        verb: &str,
        by: &str,
        value: String,
        limit: u32,
    ) -> Result<Result<String, String>, KrishivError> {
        let session = self.session()?;
        let pipelines = session.pipelines();
        if verb == "list" {
            let found = pipelines.list().await?;
            let found: Value = found.iter().map(PipelineStatus::to_json).collect();
            return Ok(Ok(found.to_string()));
        }
        let key = match by {
            "storage" => PipelineKey::Storage(value),
            "name" => PipelineKey::Name(value),
            "id" => PipelineKey::Id(value),
            other => return Ok(Err(invalid(&format!("no pipeline key `{other}`")))),
        };
        let status = match verb {
            "runs" => {
                let limit = usize::try_from(limit).unwrap_or(usize::MAX);
                let found = pipelines.runs(&key, limit).await?;
                let found: Value = found.iter().map(RunRecord::to_json).collect();
                return Ok(Ok(found.to_string()));
            }
            "status" => pipelines.status(&key).await?,
            "stop" => pipelines.stop(&key).await?,
            "pause" => pipelines.pause(&key).await?,
            "resume" => pipelines.resume(&key).await?,
            other => return Ok(Err(invalid(&format!("no pipeline call `{other}`")))),
        };
        Ok(Ok(status.to_json().to_string()))
    }
}

/// The messages a run has made and `next()` has not taken.
#[derive(Clone, Default)]
struct Messages(Arc<Mutex<VecDeque<String>>>);

impl Messages {
    fn queue(&self) -> MutexGuard<'_, VecDeque<String>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, message: &Value) {
        self.queue().push_back(message.to_string());
    }

    fn pop(&self) -> Option<String> {
        self.queue().pop_front()
    }
}

/// Where the run is.
enum State {
    Running(BoxFuture<'static, Result<(), String>>),
    /// The run is over; its error, if any, follows the messages still queued.
    Finished(Option<String>),
    Ended,
}

/// One dry run or run of a pipeline. It works only while a `next()` is waiting.
#[napi]
pub struct NativePipelineRun {
    state: tokio::sync::Mutex<State>,
    messages: Messages,
    cancel: Cancel,
}

impl std::fmt::Debug for NativePipelineRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativePipelineRun").finish_non_exhaustive()
    }
}

impl NativePipelineRun {
    pub(crate) fn new(session: Session, request: String) -> Self {
        let messages = Messages::default();
        let work = work(session, request, messages.clone()).boxed();
        Self {
            state: tokio::sync::Mutex::new(State::Running(work)),
            messages,
            cancel: Cancel::default(),
        }
    }

    /// The next message: `{"event"}` for each progress event, then one `{"plan", "run"}`,
    /// then `None`. The inner error is the run's, as JSON.
    pub(crate) async fn step(&self) -> Result<Result<Option<String>, String>, KrishivError> {
        let mut state = self.state.lock().await;
        if matches!(*state, State::Ended) {
            return Ok(Ok(None));
        }
        let next = self
            .cancel
            .guard(poll_fn(|cx| {
                loop {
                    if let Some(message) = self.messages.pop() {
                        return Poll::Ready(Ok(Ok(Some(message))));
                    }
                    match &mut *state {
                        State::Running(work) => match work.poll_unpin(cx) {
                            Poll::Ready(done) => *state = State::Finished(done.err()),
                            Poll::Pending => {
                                // The poll may have pushed an event before it had to wait.
                                return match self.messages.pop() {
                                    Some(message) => Poll::Ready(Ok(Ok(Some(message)))),
                                    None => Poll::Pending,
                                };
                            }
                        },
                        State::Finished(error) => {
                            return Poll::Ready(Ok(match error.take() {
                                Some(error) => Err(error),
                                None => Ok(None),
                            }));
                        }
                        State::Ended => return Poll::Ready(Ok(Ok(None))),
                    }
                }
            }))
            .await;
        if !matches!(next, Ok(Ok(Some(_)))) {
            *state = State::Ended;
        }
        next
    }

    /// Cancels the run; the next `next()` rejects with `OPERATION_CANCELED` unless it had ended.
    pub(crate) fn stop(&self) {
        self.cancel.trip();
        // A waiting `next()` holds the lock and drops the work itself.
        if let Ok(mut state) = self.state.try_lock()
            && !matches!(*state, State::Ended)
        {
            *state = State::Finished(None);
        }
    }
}

/// The run itself; its last message is the result.
async fn work(session: Session, request: String, messages: Messages) -> Result<(), String> {
    let Request {
        source,
        refresh,
        full_refresh,
        full_refresh_all,
        dry_run,
        force,
    } = Request::parse(&request)?;
    let (spec, graph) = source.register(&session)?;
    let selection = RunSelection::new(
        full_refresh_all,
        &refresh,
        &full_refresh,
        graph.scope(),
        &session.parser_options(),
    )
    .map_err(|e| to_json(&e))?;
    let graph = graph.finish().map_err(|e| to_json(&e))?;
    let start = PipelineStart::new(&graph, spec.storage, selection, dry_run)
        .map_err(|e| to_json(&e))?
        .by_hand()
        .named(Some(spec.name))
        .forced(force);
    let mut progress = |event: RunEvent| {
        let member = event.member.as_deref().map(shown);
        messages.push(&json!({"event": {"member": member, "message": event.message}}));
    };
    let (plan, run) = start
        .run(&session, &mut progress)
        .await
        .map_err(|e| to_json(&e))?;
    let run = run.map(|r| json!({"run_id": r.run_id, "status": r.status.as_str()}));
    messages.push(&json!({"plan": plan.to_json(), "run": run}));
    Ok(())
}
