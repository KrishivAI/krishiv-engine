// SPDX-License-Identifier: Apache-2.0
//! `Pipelines::run`: one run of a deployed pipeline, start to end (design M4 §6).
//!
//! A run is queued in the catalog, waits for the pipeline's run lock, fixes the version it
//! runs, checks the owner's access to the pipeline's storage and its marker, then refreshes the
//! members in dependency order as the pipeline's owner. It stops at the first member that fails,
//! or before the next member once `stop` recorded a cancel. Members already refreshed keep their
//! data; only a run whose members all succeeded records an epoch.
//!
//! A continuous run starts the flows of its streaming tables and sinks and goes on until it is stopped, a flow fails
//! for good, or a run with a newer writer token waits for the pipeline. It ends cancelled or failed, never with an
//! epoch.
//!
//! One [`EngineRuntime`](crate::EngineRuntime) holds one [`RunLocks`], shared by its sessions: a pipeline has at most one run at work and one waiting, and
//! a request that finds a waiting run joins it. A run ends with its last caller: dropping the
//! future of the caller that drives it, or of the last one waiting for it, cancels it.
//!
//! The refresh itself is behind [`Refresher`]; the engine's is [`refresh::FullRefresher`]. The
//! pipeline's tag is not removed yet from tables that left it (`untag_pending`).

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use futures::future::{BoxFuture, Either, join_all, select, try_join_all};
use krishiv_common::config::{Config, PIPELINE_HISTORY_RETENTION};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::error::{
    KrishivPipelineDefinitionChanged, KrishivPipelineSelectionInvalid,
    KrishivPipelineStorageAccessDenied, KrishivPipelineStorageNotEmpty,
};
use krishiv_common::secret::OptionValue;
use krishiv_exec::WorkloadClass;
use krishiv_exec::files::PathLocator as _;
use krishiv_io::PutIfAbsent;
use krishiv_plan::analyzer::{Privilege, Securable};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use super::analysis::{self, Graph, folded};
use super::diff::{OnChange, quoted};
use super::record::{DefFp, Member, PipelineDeployment, StoredDecision, StoredKind, StoredSurface};
use super::run_record::{MemberOutcome, RunError, RunRecord, Selections};
use super::storage::{is_managed, located};
use super::store::PipelineCatalog;
use super::store::image::PipelineImage;
use super::store::runs::{LifecycleRefused, RunEnd};
use super::work::RunWork;
use super::{
    DatasetName, DeployPlan, DeployRequest, FlowSpec, MemberSpec, PipelineGraph, PipelineKey,
    PipelineRun, RunEvent, RunRequest, RunStatus, Surface, deploy, durable, lifecycle, marker,
    refresh,
};
use crate::Session;
use crate::store::InMemoryCatalogStore;

/// The run locks of one engine process, and who waits for which run.
#[derive(Debug)]
pub(crate) struct RunLocks {
    /// Names this process in the run records it writes.
    pub(super) instance: String,
    locks: Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Callers per open run. May be taken while the catalog changes, never held around a change.
    waiters: Mutex<BTreeMap<String, usize>>,
    /// What each run has at work.
    pub(super) work: RunWork,
}

impl RunLocks {
    pub(crate) fn new() -> Self {
        Self {
            instance: crate::session::job_uuid(),
            locks: Mutex::default(),
            waiters: Mutex::default(),
            work: RunWork::default(),
        }
    }

    /// Names this process, and with it the catalog it holds in memory.
    pub(crate) fn instance(&self) -> &str {
        &self.instance
    }

    /// Changes the run's record for a caller that cannot wait, and forgets the run once nothing is left to remember.
    /// `write` may be made again (see [`InMemoryCatalogStore::hand_over`]); `done` runs once after it.
    pub(super) fn hand_over(
        self: &Arc<Self>,
        store: &Arc<InMemoryCatalogStore>,
        pipeline: &str,
        run_id: &str,
        write: impl Fn(&Self, &mut PipelineCatalog) + Send + 'static,
        done: impl FnOnce(&Self, &str) + Send + 'static,
    ) {
        let (runs, shown) = (Arc::clone(self), Arc::downgrade(store));
        let (pipeline, run_id) = (pipeline.to_owned(), run_id.to_owned());
        let written = Arc::clone(self);
        store.hand_over(
            move |catalog| write(&runs, catalog),
            move || {
                done(&written, &run_id);
                if let Some(store) = shown.upgrade() {
                    store.pipelines(|shown| written.work.forget(shown, &pipeline, &run_id));
                }
            },
        );
    }

    pub(super) fn of(&self, pipeline: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(locks.entry(pipeline.to_owned()).or_default())
    }

    fn waiters(&self) -> MutexGuard<'_, BTreeMap<String, usize>> {
        self.waiters.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// How a member's data is brought up to its definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RefreshKind {
    /// The pipeline has not written the member yet. A table that existed before the pipeline is
    /// adopted, as in Spark: a streaming table is emptied and its columns are merged in, a
    /// materialized view is overwritten with its own schema. The table keeps its other properties
    /// and its format. The refresher checks that the owner may modify it, since it may have been
    /// created after the deploy, and marks it as the pipeline's.
    Initial,
    /// Its data is kept and brought forward.
    Incremental,
    /// Its data is computed again from nothing.
    Full,
}

impl RefreshKind {
    /// `initial`, `incremental` or `full`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::Incremental => "incremental",
            Self::Full => "full",
        }
    }
}

/// One member the run refreshes, how and why.
struct Step {
    index: usize,
    kind: RefreshKind,
    reasons: Vec<String>,
    def: DefFp,
}

/// One member's refresh.
pub(super) struct RefreshJob<'a> {
    /// A session of the pipeline's owner.
    pub(super) session: &'a Session,
    /// The run the refresh belongs to.
    pub(super) run: &'a RunRecord,
    /// The member, as deployed in the run's version.
    pub(super) member: &'a Member,
    /// The version the run fixed, which holds the member.
    pub(super) deployment: &'a PipelineDeployment,
    /// What the member needs. [`refresh::FullRefresher`] computes a materialized view all again for every kind.
    pub(super) kind: RefreshKind,
    /// The pipeline's storage location.
    pub(super) storage: Option<&'a str>,
}

/// The running flows of one member of a continuous run. Dropping it stops them too, without waiting for their end.
pub(super) trait Streams: Send + Sync {
    /// Keeps the flows running until the run may not go on. Fails when one cannot be kept.
    fn keep<'a>(
        &'a mut self,
        session: &'a Session,
        run: &'a RunRecord,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// Stops the flows and waits for their end.
    fn stop(&self) -> BoxFuture<'_, ()>;
}

/// What refreshes a member and commits the result. Returns the refresh id.
pub(super) trait Refresher: Send + Sync {
    /// The kind of refresh this refresher does for `member` when the run planned `planned`,
    /// and why if that is another kind. Records and events carry this one.
    fn effective(
        &self,
        _member: &Member,
        planned: RefreshKind,
    ) -> (RefreshKind, Option<&'static str>) {
        (planned, None)
    }

    /// Checks a member before the run changes any: an error here ends the run with every dataset as it was.
    fn check<'a>(&'a self, _job: RefreshJob<'a>) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }

    fn refresh<'a>(&'a self, job: RefreshJob<'a>) -> BoxFuture<'a, Result<String, KrishivError>>;

    /// Starts the flows of a streaming table or a sink for a continuous run.
    fn start_streams<'a>(
        &'a self,
        _job: RefreshJob<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn Streams>, KrishivError>> {
        Box::pin(async { Err(super::unsupported("continuous pipeline runs")) })
    }
}

pub(super) async fn run(
    session: &Session,
    request: RunRequest,
    events: &mut (dyn FnMut(RunEvent) + Send),
) -> Result<PipelineRun, KrishivError> {
    run_with(session, request, events, Arc::new(refresh::FullRefresher)).await
}

/// Queues a run and returns its id; the run goes on in a task of its own, which holds the session.
pub(super) async fn start(session: &Session, request: RunRequest) -> Result<String, KrishivError> {
    let (queued, id) = oneshot::channel();
    let (failed, error) = oneshot::channel();
    let driver = session.clone();
    let work = async move {
        let this = driver.clone();
        let run = driver.on_executor(async move {
            // Nobody listens for the progress: the run record holds the outcome.
            let (events, _) = mpsc::channel(EVENT_QUEUE);
            execute(
                &this,
                request,
                &Events(events),
                Some(queued),
                &refresh::FullRefresher,
            )
            .await
        });
        if let Err(error) = run.await {
            // After the run was queued nobody waits here, and the record has the error.
            let _ = failed.send(error);
        }
    };
    let runtime = &session.state.runtime;
    // Dropping the handle detaches the task.
    drop(
        runtime
            .executor
            .spawn(WorkloadClass::Interactive, Box::pin(work)),
    );
    match id.await {
        Ok(id) => Ok(id),
        Err(_) => Err(error.await.unwrap_or_else(|_| {
            crate::partitions::internal("a pipeline run ended before it was queued".to_owned())
        })),
    }
}

/// A run that reached its end, and what failed it when something did.
pub(crate) struct Ran {
    pub(crate) run: PipelineRun,
    pub(crate) failed: Option<KrishivError>,
}

impl Ran {
    fn into_result(self) -> Result<PipelineRun, KrishivError> {
        self.failed.map_or(Ok(self.run), Err)
    }
}

pub(super) async fn start_to_end(
    session: &Session,
    request: RunRequest,
    events: &mut (dyn FnMut(RunEvent) + Send),
) -> Result<Ran, KrishivError> {
    run_to_end(session, request, events, Arc::new(refresh::FullRefresher)).await
}

/// Runs on the session's executor and hands the events to the caller as they come.
pub(super) async fn run_with(
    session: &Session,
    request: RunRequest,
    events: &mut (dyn FnMut(RunEvent) + Send),
    refresher: Arc<dyn Refresher>,
) -> Result<PipelineRun, KrishivError> {
    run_to_end(session, request, events, refresher)
        .await?
        .into_result()
}

/// [`run_with`], keeping a run that failed apart from one that never started.
pub(super) async fn run_to_end(
    session: &Session,
    request: RunRequest,
    events: &mut (dyn FnMut(RunEvent) + Send),
    refresher: Arc<dyn Refresher>,
) -> Result<Ran, KrishivError> {
    let (send, mut receive) = mpsc::channel(EVENT_QUEUE);
    let this = session.clone();
    let mut work = pin!(session.on_executor(async move {
        execute(&this, request, &Events(send), None, refresher.as_ref()).await
    }));
    let result = loop {
        let next = pin!(receive.recv());
        match select(next, work.as_mut()).await {
            Either::Left((Some(event), _)) => events(event),
            Either::Left((None, work)) => break work.await,
            Either::Right((result, _)) => break result,
        }
    };
    while let Ok(event) = receive.try_recv() {
        events(event);
    }
    result
}

/// Events that may wait for a slow caller; a run then waits for it too.
const EVENT_QUEUE: usize = 256;

struct Events(mpsc::Sender<RunEvent>);

impl Events {
    async fn send(&self, member: Option<&DatasetName>, message: String) {
        self.reserve().await.send(member, message);
    }

    /// Waits for room for one event.
    async fn reserve(&self) -> Slot<'_> {
        // The caller may be gone; its run is then being cancelled.
        Slot(self.0.reserve().await.ok())
    }
}

/// Room for one event; none when the caller is gone.
struct Slot<'a>(Option<mpsc::Permit<'a, RunEvent>>);

impl Slot<'_> {
    fn send(self, member: Option<&DatasetName>, message: String) {
        if let Some(permit) = self.0 {
            permit.send(RunEvent {
                member: member.cloned(),
                message,
                refresh_kind: None,
                refresh_reasons: Vec::new(),
            });
        }
    }

    /// An event of one member's refresh.
    fn send_refresh(
        self,
        member: &DatasetName,
        kind: RefreshKind,
        reasons: &[String],
        message: String,
    ) {
        if let Some(permit) = self.0 {
            permit.send(RunEvent {
                member: Some(member.clone()),
                message,
                refresh_kind: Some(kind),
                refresh_reasons: reasons.to_vec(),
            });
        }
    }
}

/// One caller's hold on a run. Dropped before the run ended, it cancels the run when this caller
/// drives it or nobody else waits for it.
struct Waiter {
    locks: Arc<RunLocks>,
    store: Weak<InMemoryCatalogStore>,
    pipeline: String,
    run: String,
    /// Whether this caller starts the run, and then drives it.
    driving: bool,
    /// Whether the run goes on in a task of its own: only the end of the server drops that.
    detached: bool,
}

impl Drop for Waiter {
    fn drop(&mut self) {
        {
            let mut waiters = self.locks.waiters();
            let left = waiters.get(&self.run).map_or(0, |n| n.saturating_sub(1));
            if left == 0 {
                waiters.remove(&self.run);
            } else {
                waiters.insert(self.run.clone(), left);
            }
        }
        // Without the store nobody is left to ask.
        let Some(store) = self.store.upgrade() else {
            return;
        };
        let (pipeline, run, driving) = (self.pipeline.clone(), self.run.clone(), self.driving);
        let (end, detached) = (ended(RunStatus::Cancelled), self.detached);
        self.locks.hand_over(
            &store,
            &self.pipeline,
            &self.run,
            move |locks, catalog| {
                // Another caller may have joined since.
                let waited = locks.waiters().contains_key(&run);
                if !waited || (driving && catalog.is_running(&pipeline, &run)) {
                    let mut end = end.clone();
                    if detached && let Some(error) = cut_off(catalog, &pipeline, &run) {
                        end.status = RunStatus::Failed;
                        end.error = Some(error);
                    }
                    locks.work.finish(catalog, &pipeline, &run, end);
                }
            },
            |_, _| {},
        );
    }
}

/// The error of a continuous run that only the end of its server ends: the next server starts it again.
fn cut_off(catalog: &PipelineCatalog, pipeline: &str, run_id: &str) -> Option<RunError> {
    let run = catalog.run(pipeline, run_id)?;
    let lost = run.continuous && run.is_open() && catalog.still_wanted(run);
    lost.then(|| Some(durable::abandoned(catalog.pipeline(pipeline)?, run)))?
}

fn ended(status: RunStatus) -> RunEnd {
    RunEnd {
        status,
        error: None,
        epoch: None,
        at: crate::table_commands::now_ms(),
    }
}

/// The deployment of the run that `request`'s writer started before, and `None` for a new request, one without a
/// writer, or a pipeline the caller cannot see: the deploy that follows makes that pipeline or refuses the caller.
///
/// A start sent again so late that the catalog may have forgotten its request is refused as `REQUEST_EXPIRED`
/// ([`RunRequest::first_sent`]), here and at each later step that would deploy or queue it.
pub(super) async fn repeated(
    session: &Session,
    request: &RunRequest,
) -> Result<Option<DeployPlan>, KrishivError> {
    let Some(writer) = &request.writer else {
        return Ok(None);
    };
    lifecycle::writable(session)?;
    let target = match lifecycle::resolve(session, &request.key).await {
        Ok(target) => target,
        Err(error) if error.error_class() == ErrorClass::KrishivPipelineNotFound => {
            if let Some(first) = &request.first_sent {
                first.at(0);
            }
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    writer.check_scope(&target.id, &target.shown)?;
    let store = &session.state.runtime.catalog_store;
    let version = store
        .pipelines(|catalog| {
            let run = catalog.run_of_start(&target.id, writer, request.first_sent.as_ref())?;
            Ok(run.map(|run| run.version))
        })
        .map_err(|why| lifecycle::refusal(why, &target.shown))?;
    Ok(version.map(|version| deploy::repeated(store, target.id, version)))
}

/// What a request finds before it is queued.
enum Found {
    /// The run that an earlier send of it started, and whether it still goes on: the caller then waits for it.
    Repeated(String, bool),
    /// It is new: the deployment it selects from.
    New(Arc<PipelineDeployment>),
}

/// Looks the request up and reads the current deployment under one lock: between two, its first send could be queued and
/// a deploy could remove what it selects. A repeated request changes nothing, so this comes before the selections are
/// read and before a transfer is accepted. Counts the caller among the waiters of a repeated run that is still open.
fn find(
    session: &Session,
    request: &RunRequest,
    target: &lifecycle::Target,
) -> Result<Found, LifecycleRefused> {
    let runtime = &session.state.runtime;
    runtime.catalog_store.pipelines(|catalog| {
        target.still().check(catalog)?;
        if let Some(writer) = &request.writer
            && let Some(run) =
                catalog.run_of_start(&target.id, writer, request.first_sent.as_ref())?
        {
            let (id, open) = (run.run_id.clone(), run.is_open());
            if open {
                let mut waiters = runtime.pipeline_runs.waiters();
                *waiters.entry(id.clone()).or_default() += 1;
            }
            return Ok(Found::Repeated(id, open));
        }
        let row = catalog.row(&target.id);
        let row = row.ok_or(LifecycleRefused::NotFound)?;
        // `queue` refuses it too, but only after the selections were read.
        catalog.check_version(&target.id, request.writer.as_ref())?;
        let deployment = catalog
            .deployment(&target.id, row.current_version)
            .ok_or(LifecycleRefused::NotFound)?;
        Ok(Found::New(Arc::clone(deployment)))
    })
}

/// Queues a run of `request`, or joins the one that waits, and counts the caller among its waiters. Returns that hold on
/// the run. `deployment` is what [`find`] read; `detached` is [`Waiter::detached`].
async fn queue(
    session: &Session,
    request: &RunRequest,
    target: &lifecycle::Target,
    deployment: &PipelineDeployment,
    detached: bool,
) -> Result<Waiter, KrishivError> {
    let store = &session.state.runtime.catalog_store;
    let locks = &session.state.runtime.pipeline_runs;
    if request.continuous && store.pipeline_catalog_id().is_none() {
        // After a restart nothing would know of the run or of its flows' checkpoints.
        return Err(super::unsupported(
            "a continuous pipeline run without krishiv.pipeline.catalogLocation",
        ));
    }
    let refused = |why| lifecycle::refusal(why, &target.shown);
    let selections = selections(session, request, deployment)?;
    let still = target.still();
    let record = RunRecord {
        run_id: crate::session::job_uuid(),
        pipeline_id: target.id.clone(),
        version: deployment.version,
        trigger: request.trigger,
        triggered_by: target.caller.clone(),
        run_as: target.caller.clone(),
        selections,
        started_at: crate::table_commands::now_ms(),
        ended_at: None,
        status: RunStatus::Queued,
        error: None,
        epoch: None,
        members: Vec::new(),
        instance: locks.instance.clone(),
        writer: request.writer.clone(),
        continuous: request.continuous,
        flows: Vec::new(),
        ended_by: None,
    };
    let keep = history_retention(session, deployment);
    let (joined, shown) = (Arc::clone(locks), Arc::downgrade(store));
    let first_sent = request.first_sent.clone();
    // The hold is made with the change: when the change is not written, or this caller is gone by then, it is dropped.
    store
        .commit_pipelines(move |catalog| {
            still.check(catalog)?;
            // Since the request was looked up, its run can have come, ended and been forgotten.
            let repeated = match &record.writer {
                Some(writer) => catalog
                    .run_of_start(&record.pipeline_id, writer, first_sent.as_ref())?
                    .is_some(),
                None => false,
            };
            let row = catalog.row(&record.pipeline_id);
            let awaited =
                row.is_some_and(|row| row.awaiting_owner.as_ref() == Some(&record.triggered_by));
            if awaited && !repeated {
                // The new owner's first run accepts the transfer, in the write that queues it: a run that is refused
                // accepts nothing. Once accepted, a pause or stop is the owner's own, and `queue_run` refuses the run.
                catalog.accept_transfer(
                    &record.pipeline_id,
                    &record.triggered_by,
                    record.writer.as_ref(),
                    lifecycle::foreign_code,
                    record.started_at,
                )?;
            }
            let mut waiters = joined.waiters();
            let pipeline = record.pipeline_id.clone();
            let run = catalog.queue_run(record, keep, |id| {
                waiters.contains_key(id) || joined.work.is_open(id)
            })?;
            *waiters.entry(run.clone()).or_default() += 1;
            drop(waiters);
            Ok(Waiter {
                locks: joined,
                store: shown,
                pipeline,
                run,
                driving: false,
                detached,
            })
        })
        .await?
        .map_err(refused)
}

/// A request that the catalog took.
enum Taken {
    /// The caller waits for its run.
    Waiting(Waiter),
    /// It was sent before, and the run it started then has ended.
    Ended(String),
}

/// Finds the run of a repeated request, or queues a new one. `detached` is [`Waiter::detached`].
async fn take(
    session: &Session,
    request: &RunRequest,
    target: &lifecycle::Target,
    detached: bool,
) -> Result<Taken, KrishivError> {
    let runtime = &session.state.runtime;
    let found = find(session, request, target);
    let waiter = match found.map_err(|why| lifecycle::refusal(why, &target.shown))? {
        Found::Repeated(run, true) => Waiter {
            locks: Arc::clone(&runtime.pipeline_runs),
            store: Arc::downgrade(&runtime.catalog_store),
            pipeline: target.id.clone(),
            run,
            driving: false,
            detached,
        },
        Found::Repeated(run, false) => return Ok(Taken::Ended(run)),
        Found::New(deployment) => queue(session, request, target, &deployment, detached).await?,
    };
    Ok(Taken::Waiting(waiter))
}

async fn execute(
    session: &Session,
    request: RunRequest,
    events: &Events,
    queued_id: Option<oneshot::Sender<String>>,
    refresher: &dyn Refresher,
) -> Result<Ran, KrishivError> {
    lifecycle::writable(session)?;
    let mut target = lifecycle::resolve(session, &request.key).await?;
    if let Some(writer) = &request.writer {
        writer.check_scope(&target.id, &target.shown)?;
    }
    let detached = queued_id.is_some();
    let taken = match take(session, &request, &target, detached).await {
        Err(error) if target.manages_instead(session, &error).await => {
            take(session, &request, &target, detached).await?
        }
        taken => taken?,
    };
    let store = &session.state.runtime.catalog_store;
    let locks = &session.state.runtime.pipeline_runs;
    let refused = |why| lifecycle::refusal(why, &target.shown);
    let queued = match taken {
        Taken::Waiting(waiter) => waiter,
        // A run that ended needs no wait for the pipeline.
        Taken::Ended(run_id) => {
            if let Some(queued_id) = queued_id {
                let _ = queued_id.send(run_id.clone());
            }
            let run = outcome(session, &target.id, run_id)
                .ok_or_else(|| refused(LifecycleRefused::NotFound))?;
            return Ok(Ran { run, failed: None });
        }
    };
    let run_id = queued.run.clone();
    if let Some(queued_id) = queued_id {
        // The caller may have stopped waiting for the id; the run goes on.
        let _ = queued_id.send(run_id.clone());
    }
    let _held = locks.of(&target.id).lock_owned().await;
    // Declared after the lock, so an abandoned run is closed before the next one starts.
    let mut waiter = queued;

    // Before the start is written: a caller that goes away meanwhile leaves nobody to drive the run.
    waiter.driving = true;
    let (pipeline, starting) = (target.id.clone(), run_id.clone());
    let begun = store
        .commit_pipelines(move |catalog| {
            let now = crate::table_commands::now_ms();
            match catalog.start_run(&pipeline, &starting, now)? {
                None => Ok(None),
                Some(run) => Snapshot::take(catalog, run)
                    .map(Some)
                    .ok_or(LifecycleRefused::NotFound),
            }
        })
        .await?
        .map_err(refused)?;
    let Some(mut snapshot) = begun else {
        // Another caller of the same run drove it, or a stop cancelled it while it waited.
        let run = outcome(session, &target.id, run_id)
            .ok_or_else(|| refused(LifecycleRefused::NotFound))?;
        return Ok(Ran { run, failed: None });
    };

    // A deploy since the run was queued may have dropped a dataset it selected.
    let driven = match snapshot.reselect(session) {
        Ok(()) => drive(session, &snapshot, events, refresher).await,
        Err(err) => Err(err),
    };
    let mut end = match &driven {
        Ok(Driven::Finished) => ended(RunStatus::Succeeded),
        Ok(Driven::Stopped) => ended(RunStatus::Cancelled),
        Err(_) => ended(RunStatus::Failed),
    };
    end.error = driven.as_ref().err().map(run_error);
    let written = {
        let (locks, pipeline, run_id) = (Arc::clone(locks), target.id.clone(), run_id.clone());
        let mut end = end.clone();
        store.commit_pipelines(move |catalog| {
            if end.status == RunStatus::Succeeded {
                let last = catalog.last_epoch(&pipeline);
                end.epoch = Some(last.map_or(1, |last| last.saturating_add(1)));
            }
            locks.work.finish(catalog, &pipeline, &run_id, end);
        })
    };
    if let Err(unwritten) = written.await {
        // The caller is told of no success that a restart would not know of; the record says the same once it can.
        if end.status == RunStatus::Succeeded {
            end.status = RunStatus::Failed;
            end.error = Some(run_error(&unwritten));
        }
        let status = end.status;
        let (pipeline, run) = (target.id.clone(), run_id.clone());
        locks.hand_over(
            store,
            &target.id,
            &run_id,
            move |locks, catalog| locks.work.finish(catalog, &pipeline, &run, end.clone()),
            |_, _| {},
        );
        return Ok(Ran {
            run: PipelineRun { run_id, status },
            failed: Some(driven.err().unwrap_or(unwritten)),
        });
    }
    let run =
        outcome(session, &target.id, run_id).ok_or_else(|| refused(LifecycleRefused::NotFound))?;
    Ok(Ran {
        run,
        failed: driven.err(),
    })
}

/// The run as its record tells it: a stop can win against the last member's end.
fn outcome(session: &Session, pipeline: &str, run_id: String) -> Option<PipelineRun> {
    let store = &session.state.runtime.catalog_store;
    let status = store.pipelines(|catalog| Some(catalog.run(pipeline, &run_id)?.status))?;
    Some(PipelineRun { run_id, status })
}

fn run_error(error: &KrishivError) -> RunError {
    let class = error.error_class();
    RunError {
        class: class.name().to_owned(),
        sqlstate: class.sql_state().map(str::to_owned),
    }
}

fn history_retention(session: &Session, deployment: &PipelineDeployment) -> usize {
    let key = PIPELINE_HISTORY_RETENTION.key;
    let stored = deployment.analysis.conf.get(key);
    let stored = stored.and_then(|value| value.parse::<usize>().ok());
    stored
        .or_else(|| {
            let value = session.conf().get(key)?;
            value.parse().ok()
        })
        .unwrap_or(1_000)
}

pub(super) fn case_sensitive(session: &Session, deployment: &PipelineDeployment) -> bool {
    match analysis::case_sensitivity(&deployment.analysis.conf) {
        Some(value) => value,
        None => {
            deploy::clean_session(session)
                .query_env()
                .analysis
                .conf
                .case_sensitive
        }
    }
}

fn fold_name(name: &DatasetName, case_sensitive: bool) -> DatasetName {
    name.iter()
        .map(|part| folded(part, case_sensitive))
        .collect()
}

/// The one of `members` that `name` means: a name matches a member by its full name, or by its last
/// parts when only one member has them. `refuse` makes the error for a name that is no member or more
/// than one.
pub(super) fn named_member<'a>(
    members: impl IntoIterator<Item = &'a DatasetName>,
    name: &DatasetName,
    case_sensitive: bool,
    refuse: impl FnOnce(String) -> KrishivError,
) -> Result<&'a DatasetName, KrishivError> {
    let wanted = fold_name(name, case_sensitive);
    let mut found = members.into_iter().filter(|member| {
        !wanted.is_empty() && fold_name(member, case_sensitive).ends_with(&wanted)
    });
    match (found.next(), found.next()) {
        (Some(member), None) => Ok(member),
        (None, _) => Err(refuse(format!(
            "the pipeline has no dataset {}",
            quoted(name)
        ))),
        (Some(_), Some(_)) => Err(refuse(format!(
            "more than one dataset of the pipeline is called {}",
            quoted(name)
        ))),
    }
}

/// The request's selections as the members' own names.
fn selections(
    session: &Session,
    request: &RunRequest,
    deployment: &PipelineDeployment,
) -> Result<Selections, KrishivError> {
    let sensitive = case_sensitive(session, deployment);
    Ok(Selections {
        refresh: resolved(&request.refresh_selection, deployment, sensitive)?,
        full_refresh: resolved(&request.full_refresh_selection, deployment, sensitive)?,
        full_refresh_all: request.full_refresh_all,
    })
}

fn selection_invalid(message: String) -> KrishivError {
    KrishivPipelineSelectionInvalid { message }.into()
}

/// The members of `deployment` the names stand for; `KRISHIV_PIPELINE_SELECTION_INVALID` for a name
/// that is none.
fn resolved<'a>(
    names: impl IntoIterator<Item = &'a DatasetName>,
    deployment: &PipelineDeployment,
    case_sensitive: bool,
) -> Result<BTreeSet<DatasetName>, KrishivError> {
    names
        .into_iter()
        .map(|name| {
            let members = deployment.members.iter().map(|member| &member.ident);
            named_member(members, name, case_sensitive, selection_invalid).cloned()
        })
        .collect()
}

/// What a run reads of the catalog, taken in the write that starts it.
struct Snapshot {
    run: RunRecord,
    deployment: Arc<PipelineDeployment>,
    /// The version each member's data was last refreshed with.
    refreshed: BTreeMap<DatasetName, u64>,
    /// Each refreshed member's fingerprint in that version, when the version is still kept.
    before: BTreeMap<DatasetName, DefFp>,
    /// What deployments since then decided about each member's data.
    decided: BTreeMap<DatasetName, StoredDecision>,
    storage: Option<String>,
    adopted_marker: Option<String>,
    /// Members refreshed after the last epoch: those that read them have not caught up.
    out_of_step: BTreeSet<DatasetName>,
}

impl Snapshot {
    /// Names the run's selections as the members of the version it starts at.
    fn reselect(&mut self, session: &Session) -> Result<(), KrishivError> {
        let sensitive = case_sensitive(session, &self.deployment);
        let selections = &mut self.run.selections;
        selections.refresh = resolved(&selections.refresh, &self.deployment, sensitive)?;
        selections.full_refresh = resolved(&selections.full_refresh, &self.deployment, sensitive)?;
        Ok(())
    }

    fn take(catalog: &PipelineCatalog, run: RunRecord) -> Option<Self> {
        let id = run.pipeline_id.as_str();
        let row = catalog.row(id)?;
        let deployment = Arc::clone(catalog.deployment(id, run.version)?);
        let refreshed = catalog.refreshed_versions(id);
        let member_in = |version: u64, name: &DatasetName| {
            let members = &catalog.deployment(id, version)?.members;
            members.iter().find(|member| member.ident == *name)
        };
        let mut before = BTreeMap::new();
        let mut decided = BTreeMap::new();
        for (name, &version) in &refreshed {
            if let Some(member) = member_in(version, name) {
                let def = catalog.refreshed_def(id, name).unwrap_or(member.def_fp);
                before.insert(name.clone(), def);
            }
            let carried = row.carried_decisions.get(name);
            let carried = carried
                .filter(|carried| carried.version > version)
                .map(|carried| carried.decision);
            let since = (version.saturating_add(1)..=run.version)
                .filter_map(|version| member_in(version, name)?.decision);
            // A full refresh asked for by any version since is owed, whatever came after it.
            let decision = carried.into_iter().chain(since).reduce(|a, b| match a {
                StoredDecision::FullRefresh => a,
                StoredDecision::Keep => b,
            });
            if let Some(decision) = decision {
                decided.insert(name.clone(), decision);
            }
        }
        let storage = row.storage.clone();
        let adopted_marker = storage
            .as_deref()
            .and_then(|uri| catalog.storage_mapping(uri)?.adopted_marker);
        Some(Self {
            out_of_step: catalog.out_of_step(id),
            deployment,
            refreshed,
            before,
            decided,
            storage,
            adopted_marker,
            run,
        })
    }
}

/// A member's end that the catalog has not taken yet, with the definition a finished refresh brought it to.
type Unwritten = (MemberOutcome, Option<DefFp>);

/// What the members of a running run came to and the catalog has not taken yet. Their tables are committed, so what is
/// left when this is dropped is owed to the catalog: the next run must know that the members were refreshed.
struct Ends<'a> {
    session: &'a Session,
    run: &'a RunRecord,
    unwritten: Vec<Unwritten>,
}

impl Ends<'_> {
    /// Records the ends in order. They stay when the catalog could not be written.
    async fn write(&mut self) -> Result<(), KrishivError> {
        let record = self.record();
        let store = &self.session.state.runtime.catalog_store;
        store.commit_pipelines(record).await?;
        self.unwritten.clear();
        Ok(())
    }

    /// The change that records the ends. Made twice, it changes nothing more.
    fn record(&self) -> impl Fn(&mut PipelineCatalog) + Send + 'static {
        let run = self.run;
        let (pipeline, run_id, version) =
            (run.pipeline_id.clone(), run.run_id.clone(), run.version);
        let ends = self.unwritten.clone();
        move |catalog| {
            for (end, refreshed) in &ends {
                if let Some(def) = refreshed {
                    catalog.mark_refreshed(&pipeline, &end.member, version, def.clone());
                }
                catalog.record_member(&pipeline, &run_id, end.clone());
            }
        }
    }
}

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        if self.unwritten.is_empty() {
            return;
        }
        let record = self.record();
        let runtime = &self.session.state.runtime;
        runtime.pipeline_runs.hand_over(
            &runtime.catalog_store,
            &self.run.pipeline_id,
            &self.run.run_id,
            move |_, catalog| record(catalog),
            |_, _| {},
        );
    }
}

enum Driven {
    Finished,
    /// A `stop` recorded a cancel before the next member.
    Stopped,
}

async fn drive(
    session: &Session,
    snapshot: &Snapshot,
    events: &Events,
    refresher: &dyn Refresher,
) -> Result<Driven, KrishivError> {
    let mut ends = Ends {
        session,
        run: &snapshot.run,
        unwritten: Vec::new(),
    };
    let driven = refresh_members(session, snapshot, events, refresher, &mut ends).await;
    if ends.unwritten.is_empty() {
        return driven;
    }
    // A run that cannot record its members fails. They are recorded once the store is back.
    match ends.write().await {
        Ok(()) => driven,
        Err(error) => driven.and(Err(error)),
    }
}

/// Refreshes the run's members in order; a continuous run then keeps their flows running until it may not go on. What
/// the catalog did not take of the members' ends is left in `ends`.
async fn refresh_members(
    session: &Session,
    snapshot: &Snapshot,
    events: &Events,
    refresher: &dyn Refresher,
    ends: &mut Ends<'_>,
) -> Result<Driven, KrishivError> {
    let state = &session.state;
    let run = &snapshot.run;
    let owner = session.run_session(
        Arc::clone(&state.runtime.catalog_store),
        deploy::owner_principal(&run.run_as, &state.principal),
        Arc::clone(&state.policy),
        run.writer.as_ref().map(|writer| writer.request_id.as_str()),
    );
    claim_storage(&owner, snapshot).await?;
    let steps = plan(&owner, snapshot, events).await?;
    if run.continuous {
        let members = &snapshot.deployment.members;
        let view = steps
            .iter()
            .filter_map(|step| members.get(step.index))
            .find(|member| member.kind == StoredKind::MaterializedView);
        if view.is_some() {
            return Err(super::unsupported(
                "a continuous run of a pipeline with materialized views",
            ));
        }
    }
    for step in &steps {
        let Some(member) = snapshot.deployment.members.get(step.index) else {
            continue;
        };
        let (kind, forced) = refresher.effective(member, step.kind);
        let job = RefreshJob {
            session: &owner,
            run,
            member,
            deployment: &snapshot.deployment,
            kind,
            storage: snapshot.storage.as_deref(),
        };
        let Err(error) = refresher.check(job).await else {
            continue;
        };
        let store = &state.runtime.catalog_store;
        if !store.pipelines(|catalog| catalog.run_may_continue(run)) {
            return Ok(Driven::Stopped);
        }
        // The run's record names the member that stopped it.
        let mut reasons = step.reasons.clone();
        reasons.extend(forced.map(str::to_owned));
        let failed = MemberOutcome {
            member: member.ident.clone(),
            status: RunStatus::Failed,
            refresh_id: None,
            error: Some(run_error(&error)),
            kind: Some(kind),
            reasons,
        };
        ends.unwritten.push((failed, None));
        return Err(error);
    }
    let mut streams = Vec::new();
    let went = refresh_steps(
        &owner,
        snapshot,
        steps,
        events,
        refresher,
        ends,
        &mut streams,
    )
    .await;
    let went = match went {
        Ok(Driven::Finished) if !streams.is_empty() => {
            let kept = streams.iter_mut().map(|one| one.keep(&owner, run));
            try_join_all(kept).await.map(|_| Driven::Stopped)
        }
        went => went,
    };
    join_all(streams.iter().map(|one| one.stop())).await;
    went
}

/// Brings the member of each step up to date, or starts its flows into `streams` in a continuous run.
async fn refresh_steps(
    owner: &Session,
    snapshot: &Snapshot,
    steps: Vec<Step>,
    events: &Events,
    refresher: &dyn Refresher,
    ends: &mut Ends<'_>,
    streams: &mut Vec<Box<dyn Streams>>,
) -> Result<Driven, KrishivError> {
    let run = &snapshot.run;
    let store = &owner.state.runtime.catalog_store;
    let may_continue = || store.pipelines(|catalog| catalog.run_may_continue(run));
    for Step {
        index,
        kind,
        reasons,
        def,
    } in steps
    {
        let Some(member) = snapshot.deployment.members.get(index) else {
            continue;
        };
        let (kind, forced) = refresher.effective(member, kind);
        let mut reasons = reasons;
        reasons.extend(forced.map(str::to_owned));
        let name = quoted(&member.ident);
        let how = match kind {
            RefreshKind::Initial => "first refresh",
            RefreshKind::Incremental => "refresh",
            RefreshKind::Full => "full refresh",
        };
        // Wait for a slow caller first: a `stop` recorded during the wait keeps the member from starting.
        let slot = events.reserve().await;
        if !may_continue() {
            return Ok(Driven::Stopped);
        }
        let why = if reasons.is_empty() {
            String::new()
        } else {
            format!(" ({})", reasons.join(", "))
        };
        slot.send_refresh(
            &member.ident,
            kind,
            &reasons,
            format!("{how} of {name} started{why}"),
        );
        let job = RefreshJob {
            session: owner,
            run,
            member,
            deployment: &snapshot.deployment,
            kind,
            storage: snapshot.storage.as_deref(),
        };
        let refreshed = if run.continuous {
            // Recorded as refreshed once its flows run: the next run goes on from their checkpoints.
            refresher.start_streams(job).await.map(|started| {
                streams.push(started);
                crate::session::job_uuid()
            })
        } else {
            refresher.refresh(job).await
        };
        // Flows end with an error when the run is stopped under them.
        let stopped =
            refreshed.is_err() && member.kind != StoredKind::MaterializedView && !may_continue();
        let done = MemberOutcome {
            member: member.ident.clone(),
            status: match &refreshed {
                Ok(_) => RunStatus::Succeeded,
                Err(_) if stopped => RunStatus::Cancelled,
                Err(_) => RunStatus::Failed,
            },
            refresh_id: refreshed.as_ref().ok().cloned(),
            error: refreshed.as_ref().err().filter(|_| !stopped).map(run_error),
            kind: Some(kind),
            reasons: reasons.clone(),
        };
        ends.unwritten
            .push((done, refreshed.is_ok().then_some(def)));
        if let Err(error) = ends.write().await {
            let class = error.error_class();
            let class = class.name();
            tracing::warn!("the end of a pipeline member's refresh is not recorded yet: {class}");
        }
        let ending = match &refreshed {
            Ok(_) if run.continuous => "is done, its flows run",
            Ok(_) => "finished",
            Err(_) if stopped => "stopped",
            Err(_) => "failed",
        };
        events.reserve().await.send_refresh(
            &member.ident,
            kind,
            &reasons,
            format!("{how} of {name} {ending}"),
        );
        if stopped {
            return Ok(Driven::Stopped);
        }
        refreshed?;
    }
    Ok(Driven::Finished)
}

/// Checks that the owner may write the pipeline's storage and that the storage is the pipeline's:
/// no pipeline marked a directory above it, and its marker names this pipeline of this catalog or is
/// written now.
async fn claim_storage(owner: &Session, snapshot: &Snapshot) -> Result<(), KrishivError> {
    let Some(uri) = snapshot.storage.as_deref() else {
        return Ok(());
    };
    let managed = is_managed(&owner.query_env().config, uri);
    let uri = &*located(uri);
    let path = Securable::Path(OptionValue::from_user("path", uri));
    if !managed && !deploy::holds(owner, &path, Privilege::Modify).await {
        return Err(KrishivPipelineStorageAccessDenied {}.into());
    }
    let env = owner.query_env();
    let at = deploy::object_paths(owner, &env.config).locate(uri)?;
    // Another catalog's pipeline may have claimed a directory above since the deploy looked.
    if deploy::marker_above(&env.io, &at).await {
        return Err(KrishivPipelineStorageNotEmpty {}.into());
    }
    let marker = at.path.clone().join(deploy::MARKER);
    let runtime = &owner.state.runtime;
    let catalog_id = runtime.catalog_store.pipeline_catalog_id();
    let written_by = catalog_id.unwrap_or(runtime.pipeline_runs.instance());
    let id = &*marker::content(written_by, &snapshot.run.pipeline_id);
    let write = || id.to_vec().into();
    let found = env.io.get_object(&at.store, &marker).await?;
    if found.as_deref() == Some(id) {
        return Ok(());
    }
    // Or one below, whose pipeline ran first: this run's tables would lie around its own.
    let listed = env.io.list_directory(&at.store, &at.path).await?;
    if listed.into_iter().flatten().any(|object| {
        object.location.filename() == Some(deploy::MARKER) && object.location != marker
    }) {
        return Err(KrishivPipelineStorageNotEmpty {}.into());
    }
    match found {
        Some(found) => {
            let adopted = snapshot.adopted_marker.as_deref();
            if adopted.is_none() || marker::pipeline_of(&found, catalog_id).as_deref() != adopted {
                return Err(KrishivPipelineStorageNotEmpty {}.into());
            }
            env.io.put_object(&at.store, &marker, write()).await?;
        }
        None => match env.io.put_if_absent(&at.store, &marker, write()).await? {
            PutIfAbsent::Created => return Ok(()),
            PutIfAbsent::Exists => {}
            PutIfAbsent::Unsupported => env.io.put_object(&at.store, &marker, write()).await?,
        },
    }
    // Another pipeline may have written its own in between.
    match env.io.get_object(&at.store, &marker).await? {
        Some(found) if found.as_ref() == id => Ok(()),
        _ => Err(KrishivPipelineStorageNotEmpty {}.into()),
    }
}

/// The members this run refreshes, in dependency order, each with how.
async fn plan(
    owner: &Session,
    snapshot: &Snapshot,
    events: &Events,
) -> Result<Vec<Step>, KrishivError> {
    let deployment = &snapshot.deployment;
    let sensitive = case_sensitive(owner, deployment);
    let request = stored_request(deployment)?;
    let graph = analysis::lower_graph(owner, &request, sensitive).await?;
    let added = deployment
        .members
        .iter()
        .filter(|member| is_dataset(member.kind) && !snapshot.refreshed.contains_key(&member.ident))
        .map(|member| fold_name(&member.ident, sensitive))
        // An adopted table still has its old rows, and the grants on them.
        .filter(|name| !deploy::is_unowned_table(owner, name))
        .collect();
    let found = analysis::analyse_graph(
        owner,
        &request,
        &graph,
        &owner.state.principal,
        &added,
        sensitive,
    )
    .await
    .map_err(|failed| failed.error)?;
    let on_change = deploy::on_change(owner, &request)?;
    let chosen = run_set(snapshot, &graph, sensitive);

    let mut steps = Vec::new();
    let mut undecided = Vec::new();
    for &index in &graph.order {
        let (Some(member), Some(spec)) = (
            deployment.members.get(index),
            request.graph.members.get(index),
        ) else {
            continue;
        };
        if !is_dataset(member.kind) {
            continue;
        }
        let (now, _) = deploy::fingerprints(spec, index, &graph, &found);
        let decided = decide(snapshot, member, now, on_change);
        if chosen.contains(&index) {
            match decided {
                Some((kind, reason)) => steps.push(Step {
                    index,
                    kind,
                    reasons: reason.map(str::to_owned).into_iter().collect(),
                    def: now,
                }),
                None => undecided.push(undecided_name(snapshot, &member.ident)),
            }
        } else if snapshot.before.get(&member.ident) != Some(&now) {
            events.send(
                Some(&member.ident),
                format!(
                    "{} has a definition its data was not refreshed with, and is not part of this run",
                    quoted(&member.ident)
                ),
            ).await;
        }
    }
    if undecided.is_empty() {
        return Ok(steps);
    }
    Err(KrishivPipelineDefinitionChanged {
        members: undecided.join(", "),
        how_to: "Run with a full refresh of them, or deploy again with a decision for each."
            .to_owned(),
    }
    .into())
}

/// A member the run has no decision for, with the reason when it is not a changed definition: the
/// version it was last refreshed with is gone, so nothing says whether it changed.
fn undecided_name(snapshot: &Snapshot, member: &DatasetName) -> String {
    let name = quoted(member);
    if snapshot.refreshed.contains_key(member) && !snapshot.before.contains_key(member) {
        return format!("{name} (history_expired)");
    }
    name
}

fn is_dataset(kind: StoredKind) -> bool {
    kind != StoredKind::TemporaryView
}

/// The members the run's selections name: all without one; otherwise the named members, those left
/// out of step by an earlier run, and everything that reads any of them.
fn run_set(snapshot: &Snapshot, graph: &Graph, case_sensitive: bool) -> BTreeSet<usize> {
    let members = member_names(&snapshot.deployment);
    let selections = &snapshot.run.selections;
    if !selections.some() {
        return (0..members.len()).collect();
    }
    with_readers(graph, &members, case_sensitive, |member| {
        selections.names(member) || snapshot.out_of_step.contains(member)
    })
}

fn member_names(deployment: &PipelineDeployment) -> Vec<&DatasetName> {
    let members = deployment.members.iter();
    members.map(|member| &member.ident).collect()
}

/// The members a run that was running when its server went away may have refreshed, by the rule of [`run_set`] for the
/// run's own version. All of them when that version is gone or cannot be read: too many only cost a refresh, a missing
/// one leaves its readers behind.
pub(super) fn may_have_refreshed(
    config: &Config,
    pipeline: &PipelineImage,
    run: &RunRecord,
) -> BTreeSet<DatasetName> {
    let all = || -> BTreeSet<DatasetName> {
        let versions = pipeline.deployments.values();
        versions
            .flat_map(|deployment| &deployment.members)
            .map(|member| member.ident.clone())
            .collect()
    };
    let Some(deployment) = pipeline.deployments.get(&run.version) else {
        return all();
    };
    let members = member_names(deployment);
    if !run.selections.some() {
        return members.into_iter().cloned().collect();
    }
    let sensitive = analysis::case_sensitivity(&deployment.analysis.conf)
        .unwrap_or_else(|| analysis::configured_case(config));
    let graph = stored_request(deployment)
        .and_then(|request| analysis::stored_graph(config, &request, sensitive));
    // The run may have been queued at another version, whose names for the same members can differ.
    let selections = &run.selections;
    let named = resolved(
        selections.refresh.iter().chain(&selections.full_refresh),
        deployment,
        sensitive,
    );
    let (Ok(graph), Ok(named)) = (graph, named) else {
        return all();
    };
    with_readers(&graph, &members, sensitive, |member| {
        named.contains(member) || pipeline.out_of_step.contains(member)
    })
    .into_iter()
    .filter_map(|index| members.get(index).map(|name| (*name).clone()))
    .collect()
}

/// The members `named` holds for and everything that reads one of them, directly or not.
pub(super) fn with_readers(
    graph: &Graph,
    members: &[&DatasetName],
    case_sensitive: bool,
    named: impl Fn(&DatasetName) -> bool,
) -> BTreeSet<usize> {
    let mut chosen = BTreeSet::new();
    let mut names = BTreeSet::new();
    for &index in &graph.order {
        let Some(&member) = members.get(index) else {
            continue;
        };
        let reads_chosen = graph
            .definitions
            .iter()
            .filter(|definition| definition.member == index)
            .any(|definition| !definition.reads.is_disjoint(&names));
        if reads_chosen || named(member) {
            chosen.insert(index);
            names.insert(fold_name(member, case_sensitive));
        }
    }
    chosen
}

/// How a member is refreshed and, unless it is its first or an ordinary one, why. `None`: its
/// definition changed and nobody decided about its data.
fn decide(
    snapshot: &Snapshot,
    member: &Member,
    now: DefFp,
    on_change: OnChange,
) -> Option<(RefreshKind, Option<&'static str>)> {
    let selections = &snapshot.run.selections;
    if !snapshot.refreshed.contains_key(&member.ident) {
        return Some((RefreshKind::Initial, None));
    }
    if selections.full_refresh_all || selections.full_refresh.contains(&member.ident) {
        return Some((RefreshKind::Full, Some("full_refresh_requested")));
    }
    let decided = snapshot.decided.get(&member.ident);
    if decided == Some(&StoredDecision::FullRefresh) {
        return Some((RefreshKind::Full, Some("decision_full_refresh")));
    }
    if snapshot.before.get(&member.ident) == Some(&now) {
        return Some((RefreshKind::Incremental, None));
    }
    let changed = Some("definition_changed");
    if decided.is_some() {
        return Some((RefreshKind::Incremental, changed));
    }
    match on_change {
        OnChange::Error => None,
        OnChange::Spark if matches!(member.kind, StoredKind::StreamingTable | StoredKind::Sink) => {
            Some((RefreshKind::Incremental, changed))
        }
        OnChange::Spark | OnChange::Replace => Some((RefreshKind::Full, changed)),
    }
}

/// The deployment as the request it came from, for the same analysis deploy made.
pub(super) fn stored_request(
    deployment: &PipelineDeployment,
) -> Result<DeployRequest, KrishivError> {
    let members = deployment
        .members
        .iter()
        .map(member_spec)
        .collect::<Result<_, _>>()?;
    let surface = match deployment.surface {
        StoredSurface::Sdp => Surface::Sdp,
        StoredSurface::Api => Surface::Api,
        StoredSurface::Sql => Surface::Sql,
    };
    let mut request = DeployRequest::new(
        PipelineKey::Id(deployment.pipeline_id.clone()),
        surface,
        PipelineGraph { members },
    );
    request.analysis = deployment.analysis.clone().into();
    Ok(request)
}

/// The parts of a member its analysis and fingerprint read.
fn member_spec(member: &Member) -> Result<MemberSpec, KrishivError> {
    let mut spec = MemberSpec::new(member.ident.clone(), member.kind.into());
    spec.source = member.source.clone().map(Into::into);
    spec.analysis = member.analysis.clone().map(Into::into);
    spec.flows = member
        .flows
        .iter()
        .map(|flow| {
            let mut spec = FlowSpec::new(flow.name.clone(), flow.source.clone().into());
            spec.once = flow.once;
            spec.analysis = flow.analysis.clone().map(Into::into);
            spec
        })
        .collect();
    spec.primary_key.clone_from(&member.primary_key);
    spec.partition_columns.clone_from(&member.partition_columns);
    spec.clustering_columns
        .clone_from(&member.clustering_columns);
    if let Some(json) = &member.schema {
        let krishiv_types::DataType::Struct(schema) = krishiv_types::DataType::from_json(json)?
        else {
            return Err(analysis::graph_invalid(format!(
                "the stored schema of {} is not a struct",
                quoted(&member.ident)
            )));
        };
        spec.schema = Some(schema);
    }
    Ok(spec)
}

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;
