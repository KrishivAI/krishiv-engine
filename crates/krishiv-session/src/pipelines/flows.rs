// SPDX-License-Identifier: Apache-2.0
//! The runner of streaming tables and sinks: it starts the flows of a member as streaming queries on this process,
//! waits for them, starts a failed one again in a continuous run, and stops them all when the run may not go on.
//!
//! A flow is known by its name. Its checkpoint is a folder of its own below the pipeline's storage, and every run goes
//! on from the folder the newest run that came to the flow recorded. Flows start from nothing at the member's first
//! run and at a full refresh: then
//!
//! 1. each flow of the member is recorded with its new folder and no query id,
//! 2. a streaming table is emptied, under the run's writer token,
//! 3. the flows start, and each start records its query id.
//!
//! A run that finds a flow without a query id was preceded by one that died between 1 and 3 and does all three again, so
//! the table never keeps rows that no checkpoint knows of. For a sink a full refresh is only the new folder.
//!
//! Before the first member of a run is touched, [`check`] asks for every streaming table of the run whether its flows
//! can start and whether the auxiliary table of an AUTO CDC flow is its own: a flow that is refused only after step 2
//! would leave an empty table.
//!
//! Each flow has a session of its own, so the settings and temporary views of one are not the next's. Dropping it stops
//! the flow's query.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::{BoxFuture, join_all, try_join_all};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_memory::{Clock as _, SystemClock};
use krishiv_plan::analyzer::AccessPolicy;
use krishiv_stream::trigger::StreamTrigger;

use super::analysis::{self, Form, Graph, flow_of};
use super::auto_cdc::Type1;
use super::diff::quoted;
use super::flow_start::FlowStart;
use super::policy::OwnFolder;
use super::record::{Member, StoredDefinition, StoredKind};
use super::refresh::{check_table, empty, mark_id, may_modify};
use super::run::{RefreshJob, RefreshKind, Streams, case_sensitive, stored_request};
use super::run_record::{EntryWrite, FlowRun, RunRecord};
use super::storage::{is_managed, located};
use super::work::over;
use super::{DeployRequest, unsupported};
use crate::stream::{StreamingQuery, is_fenced};
use crate::{DataFrame, DataStreamWriter, Session};

/// The folder below a pipeline's storage that holds its flows' checkpoints.
const FOLDER: &str = "_krishiv_flows";

/// The writer's option that names the checkpoint folder.
const CHECKPOINT: &str = "checkpointLocation";

/// The trigger of the flows of a continuous run: batch after batch.
const CONTINUOUS: StreamTrigger = StreamTrigger::ProcessingTime { interval_ms: 0 };

/// The format of the streaming tables' catalogs, which an AUTO CDC flow's auxiliary table has too.
const TABLE_FORMAT: &str = "iceberg";

/// How often a wait looks whether the run may go on.
const LOOK: Duration = Duration::from_millis(250);

/// How a continuous run treats a flow that fails.
#[derive(Debug, Clone, Copy)]
struct Restarts {
    /// Failures in a row after which the run fails.
    most: u32,
    /// The wait before the first start again; each further one in a row waits twice as long.
    wait: Duration,
    /// A query that ran this long before it failed counts as a first failure again.
    steady: Duration,
}

const RESTARTS: Restarts = Restarts {
    most: 5,
    wait: Duration::from_secs(1),
    steady: Duration::from_secs(60),
};

/// What a flow writes.
#[derive(Debug, Clone)]
enum Target {
    /// A table, its name as SQL text.
    Table(String),
    /// The table of an AUTO CDC flow, and its auxiliary table.
    AutoCdc(Arc<Type1>),
    Sink {
        format: String,
        options: BTreeMap<String, String>,
    },
}

impl Target {
    /// The table as a streaming query's target; `None` for a sink.
    fn table(&self) -> Option<crate::stream::Target> {
        match self {
            Self::Table(table) => Some(crate::stream::Target::Table(table.clone())),
            Self::AutoCdc(type1) => Some(crate::stream::Target::AutoCdc(Arc::clone(type1))),
            Self::Sink { .. } => None,
        }
    }
}

/// One flow, ready to start.
struct Flow {
    name: String,
    /// The name of its query: the flow's, or for the memory sink the view that sink makes, which has one part.
    query_name: String,
    /// Holds the flow's session, whose end stops the query.
    df: DataFrame,
    target: Target,
    checkpoint: String,
}

impl Flow {
    async fn start(
        &self,
        run: &RunRecord,
        trigger: StreamTrigger,
    ) -> Result<StreamingQuery, KrishivError> {
        let start = FlowStart::new(&self.df.session, run, self.name.clone())?;
        let writer = self.writer(trigger);
        match self.target.table() {
            Some(target) => writer.start_flow(Some(target), start).await,
            None => writer.start_flow(None, start).await,
        }
    }

    /// Checks that a flow into a table can start, and starts nothing. A sink is not asked.
    async fn can_start(&self, trigger: StreamTrigger) -> Result<(), KrishivError> {
        match self.target.table() {
            Some(target) => self.writer(trigger).can_start_flow(target).await,
            None => Ok(()),
        }
    }

    fn writer(&self, trigger: StreamTrigger) -> DataStreamWriter {
        let writer = self
            .df
            .write_stream()
            .query_name(&self.query_name)
            .trigger(trigger);
        let writer = match &self.target {
            Target::Sink { format, options } => {
                // Spark lets a sink's own `checkpointLocation` replace the pipeline's. Here a run goes on from the
                // folder it recorded and a full refresh takes a new one, so the option has no effect.
                let options = options
                    .iter()
                    .filter(|(key, _)| !key.eq_ignore_ascii_case(CHECKPOINT))
                    .map(|(key, value)| (key.as_str(), value.as_str()));
                writer.format(format).options(options)
            }
            Target::Table(_) | Target::AutoCdc(_) => writer,
        };
        writer.option(CHECKPOINT, &self.checkpoint)
    }
}

/// A flow and its query.
struct Running {
    flow: Flow,
    query: StreamingQuery,
    since: Instant,
    failures: u32,
}

/// The running flows of one member.
struct MemberFlows {
    running: Vec<Running>,
    restarts: Restarts,
}

/// Brings a member up to what its sources have now.
pub(super) async fn refresh(job: &RefreshJob<'_>) -> Result<String, KrishivError> {
    let flows = prepare(job).await?;
    run_triggered(flows, job.session, job.run).await?;
    Ok(crate::session::job_uuid())
}

/// Checks that the flows of a streaming table can start and that no other dataset holds its auxiliary table. Changes
/// nothing. A sink has nothing to lose and is checked when it starts.
pub(super) async fn check(job: &RefreshJob<'_>) -> Result<(), KrishivError> {
    if job.member.kind != StoredKind::StreamingTable {
        return Ok(());
    }
    let trigger = if job.run.continuous {
        CONTINUOUS
    } else {
        StreamTrigger::AvailableNow
    };
    for flow in &defined(job).await?.flows {
        if let Target::AutoCdc(type1) = &flow.target {
            type1
                .check_owner(&flow.df.session, Some(&job.run.pipeline_id))
                .await?;
        }
        flow.can_start(trigger).await?;
    }
    Ok(())
}

/// Starts the flows of a member, which go on until they are stopped.
pub(super) async fn start(job: &RefreshJob<'_>) -> Result<Box<dyn Streams>, KrishivError> {
    let flows = prepare(job).await?;
    let running = start_all(flows, job.run, CONTINUOUS).await?;
    Ok(Box::new(MemberFlows {
        running,
        restarts: RESTARTS,
    }))
}

/// Whether the run may go on: nothing stopped it, its pipeline or its record.
fn may_continue(session: &Session, run: &RunRecord) -> bool {
    let store = &session.state.runtime.catalog_store;
    store.pipelines(|catalog| catalog.run_may_continue(run))
}

/// Starts `flows` in order. When one does not start, those before it are stopped.
async fn start_all(
    flows: Vec<Flow>,
    run: &RunRecord,
    trigger: StreamTrigger,
) -> Result<Vec<Running>, KrishivError> {
    let mut running = Vec::with_capacity(flows.len());
    for flow in flows {
        match flow.start(run, trigger).await {
            Ok(query) => running.push(Running {
                flow,
                query,
                since: Instant::now(),
                failures: 0,
            }),
            Err(error) => {
                stop_all(&running).await;
                return Err(error);
            }
        }
    }
    Ok(running)
}

async fn stop_all(running: &[Running]) {
    let stops = running.iter().map(|one| async {
        if let Err(error) = one.query.stop().await {
            // The query still counts as work of the run, so the run's record claims no end of its writes.
            let class = error.error_class();
            let class = class.name();
            tracing::warn!(flow = %one.flow.name, "a pipeline's flow has not stopped yet: {class}");
        }
    });
    join_all(stops).await;
}

async fn run_triggered(
    flows: Vec<Flow>,
    session: &Session,
    run: &RunRecord,
) -> Result<(), KrishivError> {
    let running = start_all(flows, run, StreamTrigger::AvailableNow).await?;
    let ends = running.iter().map(|one| async {
        while !one.query.await_termination_timeout(LOOK).await? {
            if !may_continue(session, run) {
                return Err(over(&run.run_id));
            }
        }
        Ok(())
    });
    let ended = try_join_all(ends).await;
    // Also after a success: a query that was stopped from outside has ended and is no error.
    stop_all(&running).await;
    ended.map(drop)
}

impl Streams for MemberFlows {
    fn keep<'a>(
        &'a mut self,
        session: &'a Session,
        run: &'a RunRecord,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        let restarts = self.restarts;
        let kept = self
            .running
            .iter_mut()
            .map(move |one| keep(one, session, run, restarts));
        let kept: Vec<_> = kept.collect();
        Box::pin(async move { try_join_all(kept).await.map(drop) })
    }

    fn stop(&self) -> BoxFuture<'_, ()> {
        Box::pin(stop_all(&self.running))
    }
}

/// Keeps one flow running until the run may not go on. Fails when the flow cannot be kept.
async fn keep(
    one: &mut Running,
    session: &Session,
    run: &RunRecord,
    restarts: Restarts,
) -> Result<(), KrishivError> {
    loop {
        let ended = one.query.await_termination_timeout(LOOK).await;
        if !may_continue(session, run) {
            return Ok(());
        }
        let (mut error, mut fenced) = match ended {
            Ok(false) => continue,
            // Stopped from outside the run, which still wants it.
            Ok(true) => (None, false),
            Err(error) => (Some(error), one.query.is_fenced()),
        };
        if one.since.elapsed() >= restarts.steady {
            one.failures = 0;
        }
        loop {
            one.failures = one.failures.saturating_add(1);
            // A newer writer took the flow over: starting again would only fail, or take it back.
            if fenced || one.failures > restarts.most {
                return Err(error.unwrap_or_else(|| {
                    internal(format!(
                        "the flow {} was stopped again and again",
                        one.flow.name
                    ))
                }));
            }
            let class = error.as_ref().map(|e| e.error_class().name().to_owned());
            tracing::warn!(
                target: "krishiv::pipelines",
                run = %run.run_id,
                flow = %one.flow.name,
                failures = one.failures,
                class = class.as_deref().unwrap_or("stopped"),
                "a flow of a continuous pipeline ended and starts again"
            );
            let doubled = 1_u32.checked_shl(one.failures - 1).unwrap_or(u32::MAX);
            if !pause(session, run, restarts.wait.saturating_mul(doubled)).await? {
                return Ok(());
            }
            let trigger = StreamTrigger::ProcessingTime { interval_ms: 0 };
            match one.flow.start(run, trigger).await {
                Ok(query) => {
                    one.query = query;
                    one.since = Instant::now();
                    break;
                }
                Err(_) if !may_continue(session, run) => return Ok(()),
                Err(next) => {
                    fenced = is_fenced(&next);
                    error = Some(next);
                }
            }
        }
    }
}

/// Waits `time`; `false` as soon as the run may not go on.
async fn pause(session: &Session, run: &RunRecord, time: Duration) -> Result<bool, KrishivError> {
    let clock = SystemClock::default();
    let from = Instant::now();
    loop {
        if !may_continue(session, run) {
            return Ok(false);
        }
        let left = time.saturating_sub(from.elapsed());
        if left.is_zero() {
            return Ok(true);
        }
        clock.sleep_until(Instant::now() + left.min(LOOK))?.await;
    }
}

/// The flows of a member as its definition has them.
struct Defined {
    flows: Vec<Flow>,
    /// The folder of the pipeline's checkpoints.
    root: String,
}

/// The flows of the job's member without checkpoints, once the member is one that runs and the owner may write it.
async fn defined(job: &RefreshJob<'_>) -> Result<Defined, KrishivError> {
    let &RefreshJob {
        session: owner,
        member,
        deployment,
        storage,
        ..
    } = job;
    let Some(storage) = storage else {
        return Err(unsupported(
            "running the streaming tables and sinks of a pipeline without a storage location",
        ));
    };
    if member.kind == StoredKind::StreamingTable {
        check_table(member)?;
        may_modify(owner, member).await?;
    }
    let sources = member
        .source
        .iter()
        .chain(member.flows.iter().map(|f| &f.source));
    if sources
        .into_iter()
        .any(|source| matches!(source, StoredDefinition::Connect { .. }))
    {
        return Err(unsupported(
            "running a pipeline flow whose query is not SQL text",
        ));
    }
    let root = format!("{}/{FOLDER}", located(storage).trim_end_matches('/'));
    let policy = flow_policy(owner, storage, &root)?;
    let sensitive = case_sensitive(owner, deployment);
    let request = stored_request(deployment)?;
    let graph = analysis::lower_graph(owner, &request, sensitive).await?;
    let flows = frames(owner, &policy, &request, &graph, member).await?;
    Ok(Defined { flows, root })
}

/// The flows of the job's member, with the checkpoints they start at. The table of flows that start from nothing is
/// empty when this returns.
async fn prepare(job: &RefreshJob<'_>) -> Result<Vec<Flow>, KrishivError> {
    let Defined { mut flows, root } = defined(job).await?;
    let &RefreshJob {
        session: owner,
        run,
        member,
        kind,
        ..
    } = job;
    let is_table = member.kind == StoredKind::StreamingTable;
    let pipeline = &run.pipeline_id;
    let store = &owner.state.runtime.catalog_store;
    let known: Vec<Option<FlowRun>> = store.pipelines(|catalog| {
        flows
            .iter()
            .map(|flow| catalog.newest_flow(pipeline, &flow.name).cloned())
            .collect()
    });
    if from_nothing(kind, &known) {
        let recorded: Vec<FlowRun> = flows
            .iter_mut()
            .map(|flow| {
                flow.checkpoint = new_checkpoint(&root, run, member, &flow.name);
                planned(flow)
            })
            .collect();
        let (pipeline, run_id) = (pipeline.clone(), run.run_id.clone());
        let running = store
            .commit_pipelines(move |catalog| {
                let mut running = true;
                for flow in recorded {
                    running &= catalog.record_flow(&pipeline, &run_id, flow);
                }
                running
            })
            .await?;
        if !running {
            return Err(over(&run.run_id));
        }
        if is_table {
            // A session of its own: the emptying reads the table's columns with the server's settings.
            let session = owner.deploy_session(
                Arc::clone(store),
                owner.state.principal.as_ref().clone(),
                Arc::clone(&owner.state.policy),
            );
            for flow in &flows {
                if let Target::AutoCdc(type1) = &flow.target {
                    type1.check_owner(&session, Some(&run.pipeline_id)).await?;
                }
            }
            empty(&session, run, member).await?;
            for flow in &flows {
                if let Target::AutoCdc(type1) = &flow.target {
                    type1
                        .create_auxiliary(&session, &flow.df, TABLE_FORMAT, &run.pipeline_id)
                        .await?;
                }
            }
        }
    } else {
        for flow in &flows {
            if let Target::AutoCdc(type1) = &flow.target {
                type1.check_state(&flow.df.session, &flow.df).await?;
            }
        }
        for (flow, known) in flows.iter_mut().zip(known) {
            flow.checkpoint = match known {
                Some(known) => known.checkpoint_root,
                // A flow added to a member that has others: it starts at its own beginning, beside their rows.
                None => new_checkpoint(&root, run, member, &flow.name),
            };
        }
    }
    Ok(flows)
}

/// Whether the flows of a member start from nothing, given what the newest run that came to each says of it.
fn from_nothing(kind: RefreshKind, known: &[Option<FlowRun>]) -> bool {
    kind == RefreshKind::Full
        || known.iter().all(Option::is_none)
        // A start from nothing that was not finished.
        || known.iter().flatten().any(|flow| flow.query_id.is_empty())
}

/// The record of a flow that is to start from nothing.
fn planned(flow: &Flow) -> FlowRun {
    FlowRun {
        flow: flow.name.clone(),
        query_id: String::new(),
        checkpoint_root: flow.checkpoint.clone(),
        start_slot: None,
        entry: EntryWrite::NotWritten,
        checkpoint_enforced: false,
        sinks: BTreeMap::new(),
    }
}

/// The folder a flow starts from nothing in: one for each run, so a full refresh never finds the epochs before it.
fn new_checkpoint(root: &str, run: &RunRecord, member: &Member, flow: &str) -> String {
    let mut name = member.ident.clone();
    name.push(flow.to_owned());
    let id = mark_id(&run.pipeline_id, &name);
    format!("{root}/{id}/{}", run.run_id)
}

/// The owner's policy. In storage the engine manages it also allows the folder of the flows' checkpoints: no grant names
/// that storage, and the run has made sure that it is this pipeline's.
fn flow_policy(
    owner: &Session,
    storage: &str,
    root: &str,
) -> Result<Arc<dyn AccessPolicy>, KrishivError> {
    let policy = Arc::clone(&owner.state.policy);
    let env = owner.query_env();
    if !is_managed(&env.config, storage) {
        return Ok(policy);
    }
    let folder = owner.locate_write_path(root, &BTreeMap::new(), &env)?;
    Ok(Arc::new(OwnFolder::new(policy, folder.at.display)))
}

/// The flows of `member` over their sources' streams, without checkpoints yet.
async fn frames(
    owner: &Session,
    policy: &Arc<dyn AccessPolicy>,
    request: &DeployRequest,
    graph: &Graph,
    member: &Member,
) -> Result<Vec<Flow>, KrishivError> {
    let members = &request.graph.members;
    let index = members.iter().position(|m| m.name == member.ident);
    let Some((index, spec)) = index.and_then(|i| Some((i, members.get(i)?))) else {
        return Err(internal(format!(
            "{} is not deployed",
            quoted(&member.ident)
        )));
    };
    let mut flows = Vec::new();
    for (n, (_, definition)) in graph.of_member(index).enumerate() {
        let Some((name, once)) = flow_of(spec, n) else {
            return Err(internal(format!(
                "{} has a query without a flow",
                quoted(&member.ident)
            )));
        };
        if once {
            return Err(unsupported("running a pipeline flow that runs once"));
        }
        let uses = members
            .iter()
            .flat_map(|m| (0..).map_while(move |n| flow_of(m, n)))
            .filter(|(other, _)| *other == name)
            .count();
        if uses > 1 {
            // Runs know a flow by its name alone.
            return Err(analysis::graph_invalid(format!(
                "two flows of the pipeline are named {}",
                quoted(name)
            )));
        }
        let session = owner.deploy_session(
            Arc::clone(&owner.state.runtime.catalog_store),
            owner.state.principal.as_ref().clone(),
            Arc::clone(policy),
        );
        let df = analysis::prepare_definition(&session, members, graph, definition, Form::Stream);
        let target = match &definition.cdc {
            Some(spec) => Target::AutoCdc(Arc::new(Type1::new(
                member.ident.clone(),
                spec.as_ref().clone(),
            )?)),
            None => target(member)?,
        };
        let in_memory =
            matches!(&target, Target::Sink { format, .. } if format.eq_ignore_ascii_case("memory"));
        flows.push(Flow {
            name: quoted(name),
            query_name: match name.last() {
                Some(last) if in_memory => last.clone(),
                _ => quoted(name),
            },
            df: df.await?,
            target,
            checkpoint: String::new(),
        });
    }
    if flows.is_empty() {
        return Err(internal(format!("{} has no flow", quoted(&member.ident))));
    }
    Ok(flows)
}

fn target(member: &Member) -> Result<Target, KrishivError> {
    if member.kind == StoredKind::StreamingTable {
        return Ok(Target::Table(crate::catalog::quote_parts(&member.ident)));
    }
    let Some(format) = member.sink_format.clone() else {
        return Err(internal(format!("{} has no format", quoted(&member.ident))));
    };
    Ok(Target::Sink {
        format,
        options: member.options.sink_options.clone(),
    })
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

#[cfg(test)]
#[path = "flows_tests.rs"]
mod tests;
