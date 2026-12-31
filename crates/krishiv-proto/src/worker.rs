// SPDX-License-Identifier: Apache-2.0
//! The worker process: runs map tasks, keeps their outputs on disk and serves them to the processes that read them.
//!
//! The leader decides everything: a worker runs what it is told, reports how it ended and holds a query's outputs
//! until the leader releases the query.

use std::collections::{HashMap, HashSet};
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_schema::SchemaRef;
use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::Exchange;
use krishiv_exec::physical::{ExchangeId, PhysNode, PhysicalPlan, TaskSpec, instantiate_task};
use krishiv_exec::values::{LocalValues, ValueService};
use krishiv_exec::{BroadcastTables, ExecConfig, QueryContext};
use krishiv_memory::MemoryPool;
use krishiv_scheduler::produced;
use krishiv_shuffle::stream_flight::StreamInputs;
use krishiv_shuffle::{LocalShuffle, ShuffleBytes};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use crate::edges::plan_nodes;
use crate::events::emit;
use crate::flight::{
    Outputs, Peers, RowSender, RowSource, RowTicket, SharedLoss, TaskExchange, send_outputs, serve,
    status_text,
};
use crate::messages::{
    CancelTasks, Envelope, Heartbeat, HeartbeatReply, HeldOutputs, HeldQuery, HeldTask, Kind,
    LostOutput, Node, PeerRead, Register, Registered, ReleaseQuery, RunStage, RunTasks, StagePipes,
    Task, TaskReport, TaskReports, Term, call,
};
use crate::net::{Net, Objects};
use crate::pipe::{PipeExchange, PipeInput, PipeLimits, PipeOutput, PipeScope};
use crate::session::{Host, HostArgs};
use crate::task::{decode_task, encode_partials};
use crate::{Result, internal, version};

/// How often a worker tells the leader that it is alive.
const HEARTBEAT: Duration = Duration::from_secs(1);

/// How long a worker waits before it calls a leader again that did not answer.
const RETRY: Duration = Duration::from_millis(250);

/// How long a task waits until the tasks that read its rows are there.
const PIPE_CONNECT: Duration = Duration::from_secs(10);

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
    /// For tests: what the first attempt of one task does before it runs, `fail`, `die` (the whole process) or `slow`,
    /// then `:stage.partition` and `:milliseconds` to wait before it. For all workers: only the one with the task acts.
    #[arg(long)]
    pub fault: Option<Fault>,
    /// For tests: this worker is slow, `FACTOR[:TASK_MS[:READ_MS]]`. A task takes TASK_MS and FACTOR times as long, and
    /// each message of map outputs is served READ_MS late.
    #[arg(long)]
    pub slow: Option<Slowness>,
}

/// How slow a worker is, see [`WorkerArgs::slow`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Slowness {
    factor: f64,
    task: Duration,
    read: Duration,
}

impl std::str::FromStr for Slowness {
    type Err = String;

    fn from_str(text: &str) -> std::result::Result<Self, String> {
        let wrong = || format!("{text:?} is not like 8 or 8:200:20");
        let mut parts = text.split(':');
        let factor: f64 = (parts.next().and_then(|p| p.parse().ok()))
            .filter(|f| (1.0..=1e6).contains(f))
            .ok_or_else(wrong)?;
        let mut ms = || match parts.next() {
            Some(p) => p.parse().map(Duration::from_millis).map_err(|_| wrong()),
            None => Ok(Duration::ZERO),
        };
        let (task, read) = (ms()?, ms()?);
        if parts.next().is_some() {
            return Err(wrong());
        }
        Ok(Self { factor, task, read })
    }
}

/// A fault in one task, see [`WorkerArgs::fault`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fault {
    kind: FaultKind,
    stage: u32,
    partition: u32,
    wait: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultKind {
    Fail,
    Die,
    Slow,
}

impl std::str::FromStr for Fault {
    type Err = String;

    fn from_str(text: &str) -> std::result::Result<Self, String> {
        let wrong = || format!("{text:?} is not like fail:2.0 or slow:2.0:500");
        let mut parts = text.split(':');
        let kind = match parts.next() {
            Some("fail") => FaultKind::Fail,
            Some("die") => FaultKind::Die,
            Some("slow") => FaultKind::Slow,
            _ => return Err(wrong()),
        };
        let task = parts.next().and_then(|t| t.split_once('.'));
        let (stage, partition) = task.ok_or_else(wrong)?;
        let wait = parts.next().unwrap_or("0");
        if parts.next().is_some() {
            return Err(wrong());
        }
        Ok(Self {
            kind,
            stage: stage.parse().map_err(|_| wrong())?,
            partition: partition.parse().map_err(|_| wrong())?,
            wait: Duration::from_millis(wait.parse().map_err(|_| wrong())?),
        })
    }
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
        peers: Arc::new(Peers::new(Handle::current()).with_net(Net::open(&args.host.net)?)),
        jobs: Mutex::default(),
        streams: StreamInputs::new(),
        reports,
        die_holding_outputs: args.die_holding_outputs,
        damage: Mutex::new(args.damage_output.then(|| args.host.dir.clone())),
        fault: args.fault,
        slow: args.slow,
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
    let (refusal, refused) = oneshot::channel::<Status>();
    let beating = Arc::clone(&link);
    std::thread::Builder::new()
        .name("heartbeat".to_owned())
        .spawn(move || {
            pulse.block_on(async {
                tokio::select! {
                    status = beating.heartbeats() => {
                        let _ = refusal.send(status);
                    }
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
        Ok(status) = refused => Err(internal(status.message())),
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
    fault: Option<Fault>,
    slow: Option<Slowness>,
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
    /// What its tasks wrote.
    bytes: Arc<ShuffleBytes>,
    /// Its outputs in the object store.
    objects: Objects,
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
    /// The query is over here.
    cancelled: bool,
    /// Raised by each order to stop what runs: a task taken before it must not start after it.
    epoch: u64,
    /// Attempts that were stopped one by one: such an order may be here before the attempt.
    stopped: HashSet<TaskId>,
    tasks: HashMap<TaskId, RunningTask>,
}

struct RunningTask {
    context: Arc<QueryContext>,
    /// It has streams to or from other tasks, which a new leader cannot take over.
    piped: bool,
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
    pipes: Option<StageStreams>,
}

/// The pipelined exchanges of a stage in one start of its group.
struct StageStreams {
    generation: u32,
    /// Bytes per pair of tasks.
    pair: usize,
    /// The exchanges read from streams, with their schemas.
    inputs: Vec<(ExchangeId, SchemaRef)>,
    /// The address of the worker of each task that reads the output; empty when the output is kept.
    targets: Vec<String>,
}

impl StageStreams {
    fn read(message: &RunStage, pipes: &StagePipes, plan: &PhysicalPlan) -> Result<Self> {
        let nodes = plan_nodes(plan);
        let schema = |exchange: u64| {
            let found = nodes.iter().find_map(|n| match n {
                PhysNode::ExchangeSource { id, schema, .. } if id.0 == exchange => {
                    Some((*id, Arc::clone(schema)))
                }
                _ => None,
            });
            found.ok_or_else(|| {
                internal(format!(
                    "stage {} does not read exchange {exchange}",
                    message.stage
                ))
            })
        };
        let address = |worker: &u64| {
            let peer = message.peers.iter().find(|p| p.worker == *worker);
            peer.map(|p| p.address.clone())
                .ok_or_else(|| internal(format!("no address for worker {worker}")))
        };
        Ok(Self {
            generation: pipes.generation,
            pair: usize::try_from(pipes.pair)
                .map_err(|_| internal("a stream buffer that is too large"))?,
            inputs: pipes
                .inputs
                .iter()
                .map(|&e| schema(e))
                .collect::<Result<_>>()?,
            targets: pipes.targets.iter().map(address).collect::<Result<_>>()?,
        })
    }
}

impl StageRun {
    fn read(message: &RunStage) -> Result<Self> {
        let plan = krishiv_plan_codec::decode(&message.plan)
            .map_err(|e| internal(format!("the plan of stage {}: {e}", message.stage)))?;
        let (common, settings) = decode_task(&message.settings)?;
        let pipes = message.pipes.as_ref();
        Ok(Self {
            pipes: pipes
                .map(|pipes| StageStreams::read(message, pipes, &plan))
                .transpose()?,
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

    /// Stops the tasks that were given before now; later ones may run.
    fn stop_tasks(&self) {
        self.stop(|_| true);
    }

    /// Stops one attempt.
    fn stop_task(&self, id: TaskId) {
        let mut running = lock(&self.running);
        running.stopped.insert(id);
        if let Some(task) = running.tasks.get(&id) {
            task.context.cancel();
        }
    }

    fn stop(&self, which: impl Fn(&RunningTask) -> bool) {
        let mut running = lock(&self.running);
        running.epoch += 1;
        for task in running.tasks.values().filter(|t| which(t)) {
            task.context.cancel();
        }
    }

    /// Stops all tasks for good.
    fn end(&self, query: u64, streams: &StreamInputs) {
        lock(&self.running).cancelled = true;
        self.stop_tasks();
        let all = PipeScope {
            query,
            generation: u32::MAX,
        };
        all.forget(streams);
    }
}

impl Worker {
    fn job(&self, query: u64) -> Option<Arc<Job>> {
        lock(&self.jobs).get(&query).cloned()
    }

    fn forget_jobs(&self) {
        let jobs = std::mem::take(&mut *lock(&self.jobs));
        for (query, job) in jobs {
            job.end(query, &self.streams);
        }
    }

    /// Cancels and forgets the queries that are not in `keep`.
    fn keep_jobs(&self, keep: &[u64]) {
        let mut jobs = lock(&self.jobs);
        jobs.retain(|query, job| {
            let kept = keep.contains(query);
            if !kept {
                job.end(*query, &self.streams);
            }
            kept
        });
    }

    /// Stops the tasks with streams: a new leader does not know their group and runs its stages one by one. What the
    /// last stage of a group has committed stays valid.
    fn stop_piped(&self) {
        for job in lock(&self.jobs).values() {
            job.stop(|t| t.piped);
        }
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
                    .iter()
                    .filter(|(_, task)| !task.piped)
                    .map(
                        |(&(stage, stage_attempt, partition, attempt), _)| HeldTask {
                            stage,
                            stage_attempt,
                            partition,
                            attempt,
                        },
                    )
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
                let bytes = Arc::<ShuffleBytes>::default();
                let job = Arc::new(Job {
                    shuffle: Arc::new(LocalShuffle::on_disk_with(
                        self.host.scope()?,
                        self.peers.net.codec,
                        Arc::clone(&bytes),
                    )),
                    bytes,
                    objects: Objects::default(),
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
        let epoch = lock(&job.running).epoch;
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
                let mut cause = Cause::default();
                let result = match &stage {
                    Ok(stage) => {
                        let at = (stage_attempt, epoch);
                        worker
                            .run_task(query, &job, stage, at, &task, &mut cause)
                            .await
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
                        report.last = cause.lost.is_none() && repeats(&e);
                        report.lost = cause.lost;
                        report.broken = cause.broken;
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
                        "broken": report.broken,
                    }),
                );
                // The receiver only goes away with the process.
                let _ = worker.reports.send((incarnation, report));
            });
        }
        Ok(())
    }

    /// Runs one task that was given at `epoch`; `cause` says what of others it failed on.
    async fn run_task(
        &self,
        query: u64,
        job: &Job,
        stage: &StageRun,
        (stage_attempt, epoch): (u32, u64),
        task: &Task,
        cause: &mut Cause,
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
            if running.cancelled || running.epoch != epoch || running.stopped.contains(&id) {
                return Err(internal("the task was cancelled"));
            }
            if running.tasks.contains_key(&id) {
                return Err(internal("this attempt already runs here"));
            }
            let entry = RunningTask {
                context: Arc::clone(&context),
                piped: stage.pipes.is_some(),
            };
            running.tasks.insert(id, entry);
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
        let mut streams = None;
        let result = async {
            let mut exchange = Arc::clone(&inputs) as Arc<dyn Exchange>;
            if let Some(pipes) = &stage.pipes {
                let piped = self.pipe(query, pipes, &spec, &context, exchange, sink.id)?;
                exchange = Arc::clone(&piped) as Arc<dyn Exchange>;
                streams = Some(piped);
            }
            self.fault(&spec, query, &context).await?;
            let start = Instant::now();
            if let Some(slow) = self.slow {
                pause(slow.task, &context).await?;
            }
            let done = self.drive(stage, &spec, &context, exchange, tables).await?;
            if let Some(slow) = self.slow {
                let ran = start.elapsed().saturating_sub(slow.task);
                pause(ran.mul_f64(slow.factor - 1.0), &context).await?;
            }
            Ok(done)
        }
        .await;
        let over = {
            let mut running = lock(&job.running);
            running.tasks.remove(&id);
            running.cancelled
        };
        if let (true, Some(pipes)) = (over, &stage.pipes) {
            // This task may have registered its inputs after the query was forgotten here.
            let generation = pipes.generation;
            PipeScope { query, generation }.forget(&self.streams);
        }
        if let Err(e) = &result {
            cause.lost = inputs.lost();
            cause.broken = streams.is_some_and(|s| s.broken());
            // An error of this task alone is not taken for the loss that another one met.
            if cause.lost.is_none() && !repeats(e) {
                cause.lost = *lock(&broadcasts.lost);
            }
            let mut current = lock(&job.broadcasts);
            if Arc::ptr_eq(&current.tables, &broadcasts.tables) {
                *current = Broadcasts::new(&self.host, &job.pool);
            }
        }
        let (partials, bytes_read) = result?;
        if stage.pipes.as_ref().is_some_and(|p| !p.targets.is_empty()) {
            // Its rows are with their readers; nothing of them is kept here.
            return Ok(Done {
                committed: spec.attempt,
                bytes_read,
                partials,
            });
        }
        let committed = job
            .shuffle
            .committed(exchange, spec.stage_attempt)
            .get(&spec.partition)
            .copied()
            .ok_or_else(|| internal("the task ended without a committed output"))?;
        if committed == spec.attempt {
            let output = (exchange.0, spec.stage_attempt, spec.partition, committed);
            job.objects
                .put(&self.peers.net, &job.shuffle, query, output)
                .await?;
        }
        self.damage(query, exchange, &spec);
        Ok(Done {
            committed,
            bytes_read,
            partials,
        })
    }

    /// The exchange of a task in a group: its streams, and `kept` for all else.
    fn pipe(
        &self,
        query: u64,
        pipes: &StageStreams,
        spec: &TaskSpec,
        context: &Arc<QueryContext>,
        kept: Arc<dyn Exchange>,
        output: ExchangeId,
    ) -> Result<Arc<PipeExchange>> {
        let input = |(exchange, schema): &(ExchangeId, SchemaRef)| {
            let of = spec.exchanges.get(exchange).ok_or_else(|| {
                internal(format!("the task does not read exchange {}", exchange.0))
            })?;
            let [reduce] = of.reduce[..] else {
                return Err(internal("a task with streams reads one partition"));
            };
            Ok(PipeInput {
                exchange: *exchange,
                maps: of.maps,
                reduce,
                schema: Arc::clone(schema),
            })
        };
        let inputs = pipes.inputs.iter().map(input).collect::<Result<Vec<_>>>()?;
        let targets = (pipes.targets.iter())
            .map(|address| self.peers.channel(address))
            .collect::<Result<Vec<_>>>()?;
        let exchange = PipeExchange::new(
            kept,
            PipeScope {
                query,
                generation: pipes.generation,
            },
            PipeLimits {
                pair: pipes.pair,
                connect: PIPE_CONNECT,
            },
            Handle::current(),
            Arc::clone(context.pool()),
            &self.streams,
            (!targets.is_empty()).then_some(PipeOutput {
                exchange: output,
                targets,
            }),
            &inputs,
        )?;
        Ok(Arc::new(exchange))
    }

    /// Does what the worker was started to do to this task, see [`WorkerArgs::fault`].
    async fn fault(&self, spec: &TaskSpec, query: u64, context: &Arc<QueryContext>) -> Result<()> {
        let first = (spec.stage_attempt, spec.attempt) == (0, 0);
        let task = (spec.stage, spec.partition);
        let Some(fault) = (self.fault).filter(|f| first && (f.stage, f.partition) == task) else {
            return Ok(());
        };
        emit(
            "fault",
            json!({
                "query": query, "stage": fault.stage, "partition": fault.partition,
                "kind": format!("{:?}", fault.kind),
            }),
        );
        pause(fault.wait, context).await?;
        match fault.kind {
            FaultKind::Fail => Err(internal("the fault that was asked for")),
            FaultKind::Die => std::process::exit(9),
            FaultKind::Slow => Ok(()),
        }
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
        exchange: Arc<dyn Exchange>,
        tables: Arc<BroadcastTables>,
    ) -> Result<(Vec<u8>, u64)> {
        let values = Arc::new(LocalValues::new());
        let worker = self
            .host
            .worker
            .clone()
            .with_exchange(exchange)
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

/// Waits, unless the task is cancelled.
async fn pause(time: Duration, context: &QueryContext) -> Result<()> {
    tokio::select! {
        () = tokio::time::sleep(time) => Ok(()),
        () = context.cancelled() => Err(internal("the task was cancelled")),
    }
}

/// What of other tasks a failed one met.
#[derive(Default)]
struct Cause {
    /// The map output it could not read.
    lost: Option<LostOutput>,
    /// One of its streams broke.
    broken: bool,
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
        version::follow(envelope.protocol);
        match envelope.kind() {
            Kind::RunStage => worker
                .run_stage(&envelope.open()?)
                .map_err(|e: KrishivError| Status::internal(e.to_string()))?,
            Kind::RunTasks => worker.run_tasks(envelope.open()?)?,
            Kind::CancelTasks => {
                let message: CancelTasks = envelope.open()?;
                if let Some(job) = worker.job(message.query) {
                    match message.task {
                        Some(t) => {
                            job.stop_task((t.stage, t.stage_attempt, t.partition, t.attempt));
                        }
                        None => job.stop_tasks(),
                    }
                }
            }
            Kind::ReleaseQuery => {
                let message: ReleaseQuery = envelope.open()?;
                // Readers that still stream keep the files until they end.
                let job = lock(&worker.jobs).remove(&message.query);
                let mut written = [0; 4];
                if let Some(job) = job {
                    job.end(message.query, &worker.streams);
                    let bytes = &job.bytes;
                    written = [&bytes.raw, &bytes.stored, &bytes.frames, &bytes.kept_raw]
                        .map(|n| n.load(Ordering::Relaxed));
                    let peers = Arc::clone(&worker.peers);
                    tokio::spawn(async move { job.objects.delete(&peers.net).await });
                }
                let [raw, stored, frames, kept_raw] = written;
                // Of the process since its last release, so only exact for queries that run one by one.
                let [sent, received, gets] = worker.peers.net.take();
                emit(
                    "released",
                    json!({
                        "query": message.query, "term": worker.term.known(), "shuffle_raw": raw,
                        "shuffle_stored": stored, "frames": frames, "frames_kept_raw": kept_raw,
                        "sent": sent, "received": received, "gets": gets,
                    }),
                );
            }
            other => {
                return Err(Status::unimplemented(format!(
                    "a worker does not take {other:?}"
                )));
            }
        }
        Ok(Response::new(
            Envelope::ack(worker.term.known()).answering(envelope.protocol),
        ))
    }
}

/// Serves the map outputs this worker holds.
struct Held(Arc<Worker>);

impl RowSource for Held {
    fn get(&self, ticket: RowTicket, tx: RowSender) -> BoxFuture<'static, ()> {
        let job = self.0.job(ticket.query);
        let delay = self.0.slow.map_or(Duration::ZERO, |s| s.read);
        let peers = Arc::clone(&self.0.peers);
        Box::pin(async move {
            let sent = match job {
                Some(job) => {
                    send_outputs(&job.shuffle, &job.objects, &peers.net, &ticket, &tx, delay).await
                }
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

    /// Registers, then beats; registers again when the leader does not know this worker any more. Ends when the leader
    /// refuses this process's version, which no later try can change.
    async fn heartbeats(&self) -> Status {
        let mut last_error = String::new();
        loop {
            match self.beat().await {
                Ok(()) => {
                    last_error.clear();
                    tokio::time::sleep(HEARTBEAT).await;
                }
                Err(status) if version::is_mismatch(&status) => return status,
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
            let reads = self.worker.peers.take_reads().into_iter();
            let beat = Heartbeat {
                worker: me.worker,
                incarnation: me.incarnation,
                reads: reads
                    .map(|(worker, (bytes, time))| PeerRead {
                        worker,
                        bytes,
                        nanos: u64::try_from(time.as_nanos()).unwrap_or(u64::MAX),
                    })
                    .collect(),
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
            version: version::own(),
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
            version: version::own(),
        };
        let reply = self.call(&self.beats, Kind::Register, &register).await?;
        let Registered { worker, keep } = reply.open()?;
        self.worker.keep_jobs(&keep);
        self.worker.stop_piped();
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
    fn a_fault_names_one_task() {
        let fault = |wait| Fault {
            kind: FaultKind::Slow,
            stage: 2,
            partition: 1,
            wait: Duration::from_millis(wait),
        };
        assert_eq!("slow:2.1".parse(), Ok(fault(0)));
        assert_eq!("slow:2.1:500".parse(), Ok(fault(500)));
        for wrong in [
            "",
            "slow",
            "slow:2",
            "stop:2.1",
            "slow:2.1:x",
            "slow:2.1:5:6",
        ] {
            assert!(wrong.parse::<Fault>().is_err(), "{wrong}");
        }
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
