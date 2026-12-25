// SPDX-License-Identifier: Apache-2.0
//! The worker process: runs map tasks, keeps their outputs on disk and serves them to the processes that read them.
//!
//! The leader decides everything: a worker runs what it is told, reports how it ended and holds a query's outputs
//! until the leader releases the query.

use std::collections::HashMap;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::Exchange;
use krishiv_exec::physical::{ExchangeId, PhysNode, PhysicalPlan, TaskSpec, instantiate_task};
use krishiv_exec::values::{LocalValues, ValueService};
use krishiv_exec::{BroadcastTables, ExecConfig, QueryContext};
use krishiv_memory::MemoryPool;
use krishiv_scheduler::produced;
use krishiv_shuffle::LocalShuffle;
use krishiv_shuffle::stream_flight::StreamInputs;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use crate::events::emit;
use crate::flight::{
    Outputs, Peers, RowSender, RowSource, RowTicket, SharedLoss, TaskExchange, send_outputs, serve,
    status_text,
};
use crate::messages::{
    CancelTasks, Envelope, Heartbeat, HeartbeatReply, HeldOutputs, HeldQuery, HeldTask, Kind,
    LostOutput, Node, Register, Registered, ReleaseQuery, RunStage, RunTasks, Task, TaskReport,
    TaskReports, Term, call,
};
use crate::session::{Host, HostArgs};
use crate::task::{decode_task, encode_partials};
use crate::{Result, internal};

/// How often a worker tells the leader that it is alive.
const HEARTBEAT: Duration = Duration::from_secs(1);

/// How long a worker waits before it calls a leader again that did not answer.
const RETRY: Duration = Duration::from_millis(250);

/// The most task reports in one call.
const MAX_REPORTS: usize = 256;

/// What a worker process is started with.
#[derive(Debug, Clone, clap::Args)]
pub struct WorkerArgs {
    /// Its tables, directory, threads and memory.
    #[command(flatten)]
    pub host: HostArgs,
    /// The coordinators' addresses, `host:port`, with commas between them.
    #[arg(
        long = "leader",
        env = "KRISHIV_PROTO_LEADER",
        value_delimiter = ',',
        required = true
    )]
    pub leaders: Vec<String>,
    /// Where to serve; port 0 takes a free one.
    #[arg(long, env = "KRISHIV_PROTO_LISTEN", default_value = "127.0.0.1:0")]
    pub listen: SocketAddr,
    /// For tests: the process dies when a stage starts that reads an output this worker holds.
    #[arg(long)]
    pub die_holding_outputs: bool,
    /// For tests: the first map output with rows is damaged on disk after its commit.
    #[arg(long)]
    pub damage_output: bool,
}

/// Runs a worker until `stop` resolves.
///
/// # Errors
/// The tables, the directory or the address cannot be used.
pub async fn run(args: WorkerArgs, stop: impl Future<Output = ()>) -> Result<()> {
    let host = Host::open(&args.host).await?;
    let listener = TcpListener::bind(args.listen)
        .await
        .map_err(|e| internal(format!("listening on {}: {e}", args.listen)))?;
    let address = listener
        .local_addr()
        .map_err(|e| internal(format!("the listening address: {e}")))?
        .to_string();
    let (reports, inbox) = mpsc::unbounded_channel();
    let worker = Arc::new(Worker {
        host,
        term: Term::default(),
        id: Mutex::new(Identity::new()),
        peers: Arc::new(Peers::new(Handle::current())),
        jobs: Mutex::default(),
        streams: StreamInputs::new(),
        reports,
        die_holding_outputs: args.die_holding_outputs,
        damage: Mutex::new(args.damage_output.then(|| args.host.dir.clone())),
    });
    emit("listening", json!({ "addr": address, "mode": "worker" }));
    // Heartbeats have a thread and connections of their own, so that busy tasks cannot delay them.
    let pulse = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| internal(format!("the heartbeat runtime: {e}")))?;
    let link = Arc::new(Link {
        worker: Arc::clone(&worker),
        leaders: args.leaders,
        at: AtomicUsize::new(0),
        beats: Peers::new(pulse.handle().clone()),
        address,
        slots: args.host.slots.max(1),
    });
    let (_running, stopped) = oneshot::channel::<()>();
    let beating = Arc::clone(&link);
    std::thread::Builder::new()
        .name("heartbeat".to_owned())
        .spawn(move || {
            pulse.block_on(async {
                tokio::select! {
                    () = beating.heartbeats() => {}
                    // Resolves when `run` returns and drops the sender.
                    _ = stopped => {}
                }
            });
        })
        .map_err(|e| internal(format!("the heartbeat thread: {e}")))?;
    let rows = Arc::new(Held(Arc::clone(&worker)));
    let streams = worker.streams.clone();
    let result = tokio::select! {
        served = serve(listener, Control(Arc::clone(&worker)), rows, streams, stop) => served,
        () = link.send_reports(inbox) => Ok(()),
    };
    worker.forget_jobs();
    result
}

/// Whether another try of the task must fail the same way: the statement or its data is at fault (a cast, an overflow,
/// a missing column), and not the memory, the files or the processes it met.
fn repeats(error: &KrishivError) -> bool {
    error.sql_state().is_some_and(|state| {
        ["0A", "21", "22", "23", "42"]
            .iter()
            .any(|class| state.starts_with(class))
    })
}

/// Who this worker is to the leader.
#[derive(Debug, Clone, Copy)]
struct Identity {
    /// The id the leader gave; 0 until the leader answers the registration.
    worker: u64,
    /// New for every registration, and known here before the leader can send an order for it.
    incarnation: u64,
    /// The term of the leader that knows it.
    term: u64,
}

impl Identity {
    fn new() -> Self {
        Self {
            worker: 0,
            incarnation: incarnation(),
            term: 0,
        }
    }
}

/// Tells one registration from any other, of this process or of an earlier one at the same address.
fn incarnation() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    nanos ^ u64::from(std::process::id())
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What the parts of a worker process share.
struct Worker {
    host: Host,
    term: Term,
    id: Mutex<Identity>,
    peers: Arc<Peers>,
    jobs: Mutex<HashMap<u64, Arc<Job>>>,
    /// The pipelined inputs its tasks wait for.
    streams: StreamInputs,
    /// Reports with the incarnation that took the task.
    reports: mpsc::UnboundedSender<(u64, TaskReport)>,
    /// See [`WorkerArgs::die_holding_outputs`].
    die_holding_outputs: bool,
    /// See [`WorkerArgs::damage_output`]: this process's directory until an output was damaged.
    damage: Mutex<Option<PathBuf>>,
}

/// Changes the last byte of the first file under `dir` whose name starts with `name`; false if there is none with data.
fn flip_last_byte(dir: &Path, name: &str) -> std::io::Result<bool> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            if flip_last_byte(&path, name)? {
                return Ok(true);
            }
        } else if entry.file_name().to_string_lossy().starts_with(name)
            && entry.metadata()?.len() > 0
        {
            let mut file = std::fs::File::options().read(true).write(true).open(path)?;
            let mut last = [0];
            file.seek(SeekFrom::End(-1))?;
            file.read_exact(&mut last)?;
            file.seek(SeekFrom::End(-1))?;
            file.write_all(&[!last[0]])?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// A stage as this worker read it, or why it cannot run here.
type KnownStage = std::result::Result<Arc<StageRun>, String>;

/// One query's state on this worker.
struct Job {
    shuffle: Arc<LocalShuffle>,
    broadcasts: Mutex<Broadcasts>,
    /// The memory of the broadcast tables.
    pool: Arc<dyn MemoryPool>,
    /// By stage and stage attempt; the text says why a stage cannot run here.
    stages: Mutex<HashMap<(u32, u32), KnownStage>>,
    running: Mutex<Running>,
}

/// The broadcast tables the tasks of a query share. A table that could not be built stays failed in them, so a task
/// that fails leaves new ones to those that start after it.
#[derive(Clone)]
struct Broadcasts {
    tables: Arc<BroadcastTables>,
    /// The map output that one of the tasks could not read.
    lost: SharedLoss,
}

impl Broadcasts {
    fn new(host: &Host, pool: &Arc<dyn MemoryPool>) -> Self {
        let executor = Arc::clone(&host.executor) as _;
        Self {
            tables: Arc::new(BroadcastTables::new(executor, Arc::clone(pool))),
            lost: SharedLoss::default(),
        }
    }
}

#[derive(Default)]
struct Running {
    cancelled: bool,
    tasks: HashMap<TaskId, Arc<QueryContext>>,
}

/// Stage, stage attempt, partition and attempt of a task.
type TaskId = (u32, u32, u32, u32);

/// One attempt of a stage, as [`RunStage`] described it.
struct StageRun {
    plan: PhysicalPlan,
    /// The whole-stage task: only its filters matter.
    common: TaskSpec,
    settings: ExecConfig,
    outputs: Arc<Outputs>,
}

impl StageRun {
    fn read(message: &RunStage) -> Result<Self> {
        let plan = krishiv_plan_codec::decode(&message.plan)
            .map_err(|e| internal(format!("the plan of stage {}: {e}", message.stage)))?;
        let (common, settings) = decode_task(&message.settings)?;
        Ok(Self {
            plan,
            common,
            settings,
            outputs: Arc::new(Outputs::new(&message.locations, &message.peers)?),
        })
    }
}

impl Job {
    /// The map outputs committed here.
    fn outputs(&self) -> Vec<HeldTask> {
        let mut outputs = Vec::new();
        for (&(stage, stage_attempt), run) in &*lock(&self.stages) {
            let Ok(run) = run else { continue };
            let PhysNode::Exchange(sink) = run.plan.root() else {
                continue;
            };
            let committed = self.shuffle.committed(sink.id, stage_attempt);
            outputs.extend(committed.into_iter().map(|(partition, attempt)| HeldTask {
                stage,
                stage_attempt,
                partition,
                attempt,
            }));
        }
        outputs
    }

    fn cancel(&self) {
        let mut running = lock(&self.running);
        running.cancelled = true;
        for query in running.tasks.values() {
            query.cancel();
        }
    }
}

impl Worker {
    fn job(&self, query: u64) -> Option<Arc<Job>> {
        lock(&self.jobs).get(&query).cloned()
    }

    fn forget_jobs(&self) {
        let jobs = std::mem::take(&mut *lock(&self.jobs));
        for job in jobs.into_values() {
            job.cancel();
        }
    }

    /// Cancels and forgets the queries that are not in `keep`.
    fn keep_jobs(&self, keep: &[u64]) {
        let mut jobs = lock(&self.jobs);
        jobs.retain(|query, job| {
            let kept = keep.contains(query);
            if !kept {
                job.cancel();
            }
            kept
        });
    }

    /// What this worker has of every query, for a leader that takes over.
    fn held(&self) -> Vec<HeldQuery> {
        let jobs: Vec<_> = lock(&self.jobs)
            .iter()
            .map(|(query, job)| (*query, Arc::clone(job)))
            .collect();
        jobs.into_iter()
            .map(|(query, job)| {
                // Before the outputs: a task that ends in between is then in both lists, not in none.
                let running = lock(&job.running)
                    .tasks
                    .keys()
                    .map(|&(stage, stage_attempt, partition, attempt)| HeldTask {
                        stage,
                        stage_attempt,
                        partition,
                        attempt,
                    })
                    .collect();
                HeldQuery {
                    query,
                    outputs: job.outputs(),
                    running,
                }
            })
            .collect()
    }

    /// Takes a stage; the first one of a query opens its shuffle directory.
    ///
    /// A stage this worker cannot read is kept as an error that each of its tasks reports: the message is at fault
    /// then, not the worker.
    fn run_stage(&self, message: &RunStage) -> Result<()> {
        if self.die_holding_outputs {
            let me = lock(&self.id).worker;
            let held = message.locations.iter().flat_map(|l| &l.maps);
            let held = held.filter(|m| me != 0 && m.worker == me).count();
            if held > 0 {
                emit(
                    "dying",
                    json!({ "query": message.query, "stage": message.stage, "held": held }),
                );
                std::process::exit(9);
            }
        }
        let stage = StageRun::read(message);
        let shared = stage
            .as_ref()
            .ok()
            .and_then(|s| s.settings.shared_broadcast_bytes);
        let job = {
            let mut jobs = lock(&self.jobs);
            if let Some(job) = jobs.get(&message.query) {
                Arc::clone(job)
            } else {
                let name = format!("query-{}-broadcasts", message.query);
                let pool = self.host.pool.child(&name, shared);
                let job = Arc::new(Job {
                    shuffle: Arc::new(LocalShuffle::on_disk(self.host.scope()?)),
                    broadcasts: Mutex::new(Broadcasts::new(&self.host, &pool)),
                    pool,
                    stages: Mutex::default(),
                    running: Mutex::default(),
                });
                jobs.insert(message.query, Arc::clone(&job));
                job
            }
        };
        lock(&job.stages).insert(
            (message.stage, message.stage_attempt),
            stage.map(Arc::new).map_err(|e| e.to_string()),
        );
        Ok(())
    }

    /// Starts tasks; each reports for itself how it ended.
    fn run_tasks(self: &Arc<Self>, message: RunTasks) -> std::result::Result<(), Status> {
        let unknown = || {
            Status::not_found(format!(
                "query {} stage {} attempt {} is not known here",
                message.query, message.stage, message.stage_attempt
            ))
        };
        let job = self.job(message.query).ok_or_else(unknown)?;
        let stage = lock(&job.stages)
            .get(&(message.stage, message.stage_attempt))
            .cloned()
            .ok_or_else(unknown)?;
        let incarnation = lock(&self.id).incarnation;
        for task in message.tasks {
            let (worker, job, stage) = (Arc::clone(self), Arc::clone(&job), stage.clone());
            let (query, stage_id, stage_attempt) =
                (message.query, message.stage, message.stage_attempt);
            tokio::spawn(async move {
                let mut report = TaskReport {
                    query,
                    stage: stage_id,
                    stage_attempt,
                    partition: task.partition,
                    attempt: task.attempt,
                    ..TaskReport::default()
                };
                let mut lost = None;
                let result = match &stage {
                    Ok(stage) => {
                        let run =
                            worker.run_task(query, &job, stage, stage_attempt, &task, &mut lost);
                        run.await
                    }
                    Err(e) => Err(internal(e.clone())),
                };
                match result {
                    Ok(done) => {
                        report.committed = done.committed;
                        report.bytes_read = done.bytes_read;
                        report.partials = done.partials;
                    }
                    Err(e) => {
                        report.last = lost.is_none() && repeats(&e);
                        report.lost = lost;
                        let text = e.to_string();
                        // An empty error would read as success.
                        report.error = if text.is_empty() {
                            "an error without text".to_owned()
                        } else {
                            text
                        };
                    }
                }
                emit(
                    "task",
                    json!({
                        "query": query, "stage": stage_id, "stage_attempt": stage_attempt,
                        "partition": report.partition, "attempt": report.attempt, "term": worker.term.known(),
                        "error": report.error, "lost_exchange": report.lost.map(|l| l.exchange),
                    }),
                );
                // The receiver only goes away with the process.
                let _ = worker.reports.send((incarnation, report));
            });
        }
        Ok(())
    }

    /// Runs one task; `lost` names the map output it failed on, if it was one.
    async fn run_task(
        &self,
        query: u64,
        job: &Job,
        stage: &StageRun,
        stage_attempt: u32,
        task: &Task,
        lost: &mut Option<LostOutput>,
    ) -> Result<Done> {
        let (mut spec, _) = decode_task(&task.spec)?;
        spec.filters.clone_from(&stage.common.filters);
        // The spec was written once, for the first attempt of the stage.
        spec.stage_attempt = stage_attempt;
        spec.attempt = task.attempt;
        let PhysNode::Exchange(sink) = stage.plan.root() else {
            return Err(internal("a map stage that does not end in an exchange"));
        };
        let exchange: ExchangeId = sink.id;
        let seed = stage
            .settings
            .seed
            .ok_or_else(|| internal("a stage without an execution seed"))?;
        let config = ExecConfig {
            seed: Some(task_seed(seed, query, spec.stage, spec.partition)),
            ..stage.settings.clone()
        };
        let id: TaskId = (spec.stage, spec.stage_attempt, spec.partition, spec.attempt);
        let name = format!("query-{query}-{}.{}.{}.{}", id.0, id.1, id.2, id.3);
        let context = self.host.query(&name, config);
        {
            let mut running = lock(&job.running);
            if running.cancelled {
                return Err(internal("the query was cancelled"));
            }
            if running.tasks.contains_key(&id) {
                return Err(internal("this attempt already runs here"));
            }
            running.tasks.insert(id, Arc::clone(&context));
        }
        let broadcasts = lock(&job.broadcasts).clone();
        let inputs = Arc::new(TaskExchange::new(
            Some((lock(&self.id).worker, Arc::clone(&job.shuffle))),
            query,
            Arc::clone(&stage.outputs),
            Arc::clone(&self.peers),
            Arc::clone(&broadcasts.lost),
        ));
        let tables = Arc::clone(&broadcasts.tables);
        let result = self
            .drive(stage, &spec, &context, Arc::clone(&inputs), tables)
            .await;
        lock(&job.running).tasks.remove(&id);
        if let Err(e) = &result {
            *lost = inputs.lost();
            // An error of this task alone is not taken for the loss that another one met.
            if lost.is_none() && !repeats(e) {
                *lost = *lock(&broadcasts.lost);
            }
            let mut current = lock(&job.broadcasts);
            if Arc::ptr_eq(&current.tables, &broadcasts.tables) {
                *current = Broadcasts::new(&self.host, &job.pool);
            }
        }
        let (partials, bytes_read) = result?;
        let committed = job
            .shuffle
            .committed(exchange, spec.stage_attempt)
            .get(&spec.partition)
            .copied()
            .ok_or_else(|| internal("the task ended without a committed output"))?;
        self.damage(query, exchange, &spec);
        Ok(Done {
            committed,
            bytes_read,
            partials,
        })
    }

    /// Damages the output `spec` just wrote if the worker was started to damage one and it has rows.
    fn damage(&self, query: u64, exchange: ExchangeId, spec: &TaskSpec) {
        let mut dir = lock(&self.damage);
        let Some(root) = &*dir else { return };
        let name = format!(
            "x{}-s{}-m{}-a{}-",
            exchange.0, spec.stage_attempt, spec.partition, spec.attempt
        );
        match flip_last_byte(root, &name) {
            Ok(false) => {}
            Ok(true) => {
                *dir = None;
                emit(
                    "damaged",
                    json!({ "query": query, "stage": spec.stage, "map": spec.partition }),
                );
            }
            Err(e) => emit("damage_failed", json!({ "error": e.to_string() })),
        }
    }

    /// Runs the task's plan to its end and returns its filter partials and the bytes it read.
    async fn drive(
        &self,
        stage: &StageRun,
        spec: &TaskSpec,
        context: &Arc<QueryContext>,
        inputs: Arc<TaskExchange>,
        tables: Arc<BroadcastTables>,
    ) -> Result<(Vec<u8>, u64)> {
        let values = Arc::new(LocalValues::new());
        let worker = self
            .host
            .worker
            .clone()
            .with_exchange(inputs as Arc<dyn Exchange>)
            .with_broadcasts(tables)
            .with_values(Arc::clone(&values) as Arc<dyn ValueService>);
        let node = instantiate_task(&stage.plan, &worker, spec)?;
        let reads = krishiv_io::ReadBudget::new(u64::MAX, Box::new(|_| {}));
        context.set_read_budget(Arc::clone(&reads));
        let mut stream = self.host.runner.execute(node, Arc::clone(context)).await?;
        let mut outcome: Result<()> = Ok(());
        while let Some(batch) = stream.next().await {
            match batch {
                Ok(batch) if batch.num_rows() == 0 => {}
                Ok(_) => outcome = Err(internal("a map task returned rows")),
                Err(e) => outcome = Err(e),
            }
            if outcome.is_err() {
                context.cancel();
                break;
            }
        }
        drop(stream);
        context.finished().await;
        outcome?;
        context.error().map_or(Ok(()), Err)?;
        Ok((
            encode_partials(&produced(&stage.plan, values.as_ref())),
            reads.used(),
        ))
    }
}

/// What a finished task reports.
struct Done {
    committed: u32,
    bytes_read: u64,
    partials: Vec<u8>,
}

/// The hash seed of one task: the same for every attempt, different between tasks.
fn task_seed(seed: u64, query: u64, stage: u32, partition: u32) -> u64 {
    let mut x = seed;
    for part in [query, u64::from(stage), u64::from(partition)] {
        x = x.wrapping_add(part).wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^= x >> 31;
    }
    x
}

/// The leader's calls.
struct Control(Arc<Worker>);

#[tonic::async_trait]
impl Node for Control {
    async fn call(
        &self,
        request: Request<Envelope>,
    ) -> std::result::Result<Response<Envelope>, Status> {
        let envelope = request.into_inner();
        let worker = &self.0;
        worker.term.admit(&envelope)?;
        match envelope.kind() {
            Kind::RunStage => worker
                .run_stage(&envelope.open()?)
                .map_err(|e: KrishivError| Status::internal(e.to_string()))?,
            Kind::RunTasks => worker.run_tasks(envelope.open()?)?,
            Kind::CancelTasks => {
                let message: CancelTasks = envelope.open()?;
                if let Some(job) = worker.job(message.query) {
                    job.cancel();
                }
            }
            Kind::ReleaseQuery => {
                let message: ReleaseQuery = envelope.open()?;
                // Readers that still stream keep the files until they end.
                let job = lock(&worker.jobs).remove(&message.query);
                if let Some(job) = job {
                    job.cancel();
                }
                emit(
                    "released",
                    json!({ "query": message.query, "term": worker.term.known() }),
                );
            }
            other => {
                return Err(Status::unimplemented(format!(
                    "a worker does not take {other:?}"
                )));
            }
        }
        Ok(Response::new(Envelope::ack(worker.term.known())))
    }
}

/// Serves the map outputs this worker holds.
struct Held(Arc<Worker>);

impl RowSource for Held {
    fn get(&self, ticket: RowTicket, tx: RowSender) -> BoxFuture<'static, ()> {
        let job = self.0.job(ticket.query);
        Box::pin(async move {
            let sent = match job {
                Some(job) => send_outputs(&job.shuffle, &ticket, &tx).await,
                None => Err(Status::not_found(format!(
                    "query {} is not known here",
                    ticket.query
                ))),
            };
            if let Err(status) = sent {
                // A reader that went away does not need the error.
                let _ = tx.send(Err(status)).await;
            }
        })
    }
}

/// The worker's own calls to the leader.
struct Link {
    worker: Arc<Worker>,
    /// Every coordinator; one of them leads.
    leaders: Vec<String>,
    /// Which one to call, counted on without end.
    at: AtomicUsize,
    /// The heartbeat thread's connection.
    beats: Peers,
    address: String,
    slots: u32,
}

impl Link {
    async fn call(
        &self,
        peers: &Peers,
        kind: Kind,
        body: &impl prost::Message,
    ) -> std::result::Result<Envelope, Status> {
        let at = self.at.load(Ordering::Acquire);
        let result = self.call_at(at, peers, kind, body).await;
        // `NotFound` comes from the leader itself: this worker has to register with it first.
        if result
            .as_ref()
            .is_err_and(|s| s.code() != tonic::Code::NotFound)
        {
            // Only from the address this call used, so that two callers do not skip one.
            let next = at.wrapping_add(1);
            let _ = self
                .at
                .compare_exchange(at, next, Ordering::AcqRel, Ordering::Acquire);
        }
        result
    }

    async fn call_at(
        &self,
        at: usize,
        peers: &Peers,
        kind: Kind,
        body: &impl prost::Message,
    ) -> std::result::Result<Envelope, Status> {
        let leader = self
            .leaders
            .get(at % self.leaders.len().max(1))
            .ok_or_else(|| Status::unavailable("no leader address"))?;
        let channel = peers
            .channel(leader)
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let reply = call(channel, Envelope::new(kind, self.worker.term.known(), body)).await?;
        self.worker.term.admit(&reply)?;
        Ok(reply)
    }

    /// Registers, then beats; registers again when the leader does not know this worker any more.
    async fn heartbeats(&self) {
        let mut last_error = String::new();
        loop {
            match self.beat().await {
                Ok(()) => {
                    last_error.clear();
                    tokio::time::sleep(HEARTBEAT).await;
                }
                Err(status) => {
                    let text = status_text(&status);
                    // Once per kind of trouble: a leader may be away for long.
                    if text != last_error {
                        emit("leader_unreachable", json!({ "error": text }));
                        last_error = text;
                    }
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    }

    async fn beat(&self) -> std::result::Result<(), Status> {
        let me = *lock(&self.worker.id);
        if me.worker != 0 {
            let beat = Heartbeat {
                worker: me.worker,
                incarnation: me.incarnation,
            };
            let reply = self.call(&self.beats, Kind::Heartbeat, &beat).await?;
            if reply.open::<HeartbeatReply>()?.known {
                return Ok(());
            }
            if reply.term > me.term {
                return self.rejoin(me).await;
            }
            // The leader gave this worker's tasks and outputs up. It comes back as a new worker, and what the old
            // tasks still report carries the old incarnation.
            self.worker.forget_jobs();
            *lock(&self.worker.id) = Identity::new();
        }
        let register = Register {
            address: self.address.clone(),
            slots: self.slots,
            incarnation: lock(&self.worker.id).incarnation,
            worker: 0,
        };
        let reply = self.call(&self.beats, Kind::Register, &register).await?;
        let id = reply.open::<Registered>()?.worker;
        {
            let mut me = lock(&self.worker.id);
            me.worker = id;
            me.term = reply.term;
        }
        emit("registered", json!({ "worker": id, "term": reply.term }));
        Ok(())
    }

    /// Goes over to a new leader with what this worker has. When a call fails, the next heartbeat finds the worker
    /// still unknown and all of it is done again.
    async fn rejoin(&self, me: Identity) -> std::result::Result<(), Status> {
        let register = Register {
            address: self.address.clone(),
            slots: self.slots,
            incarnation: me.incarnation,
            worker: me.worker,
        };
        let reply = self.call(&self.beats, Kind::Register, &register).await?;
        let Registered { worker, keep } = reply.open()?;
        self.worker.keep_jobs(&keep);
        let held = HeldOutputs {
            worker: me.worker,
            incarnation: me.incarnation,
            queries: self.worker.held(),
        };
        self.call(&self.beats, Kind::HeldOutputs, &held).await?;
        lock(&self.worker.id).term = reply.term;
        emit(
            "registered",
            json!({ "worker": worker, "term": reply.term }),
        );
        Ok(())
    }

    /// Sends the reports in order, each batch until the leader has taken it.
    async fn send_reports(&self, mut inbox: mpsc::UnboundedReceiver<(u64, TaskReport)>) {
        let mut batch = Vec::new();
        while inbox.recv_many(&mut batch, MAX_REPORTS).await > 0 {
            for reports in batch.chunk_by(|a, b| a.0 == b.0) {
                let message = TaskReports {
                    incarnation: reports.first().map_or(0, |(incarnation, _)| *incarnation),
                    reports: reports.iter().map(|(_, report)| report.clone()).collect(),
                };
                let peers = &self.worker.peers;
                while self.call(peers, Kind::TaskReports, &message).await.is_err() {
                    // The leader gave that registration up: nobody waits for its reports.
                    if message.incarnation != lock(&self.worker.id).incarnation {
                        break;
                    }
                    tokio::time::sleep(RETRY).await;
                }
            }
            batch.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn only_errors_of_the_query_itself_are_final() {
        let divide = KrishivError::from(krishiv_common::error::DivideByZero {
            config: "\"spark.sql.ansi.enabled\"".to_owned(),
        });
        assert!(repeats(&divide));
        assert!(!repeats(&internal("a disk")));
    }

    #[test]
    fn a_task_seed_depends_on_the_task_and_not_on_its_attempt() {
        let seeds: BTreeMap<u64, (u64, u32, u32)> = (0..3)
            .flat_map(|q| (0..3).flat_map(move |s| (0..3).map(move |p| (q, s, p))))
            .map(|(q, s, p)| (task_seed(42, q, s, p), (q, s, p)))
            .collect();
        assert_eq!(seeds.len(), 27);
        assert_ne!(task_seed(42, 1, 1, 1), task_seed(43, 1, 1, 1));
    }
}
