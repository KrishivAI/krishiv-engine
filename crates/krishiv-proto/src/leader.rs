// SPDX-License-Identifier: Apache-2.0
//! The leader process: takes queries, cuts them into stages, hands their tasks to workers and runs the last stage
//! itself.
//!
//! One task, [`Leader::run`], owns all state and takes [`Message`]s in order. What happens next is decided by
//! [`Sched`]; this module turns its actions into calls and its records into events. Each worker has its own ordered
//! queue of outgoing calls, so a slow worker delays only itself.

mod write;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_exec::exchange::Exchange;
use krishiv_exec::physical::{PhysicalPlan, TaskSpec, instantiate_task};
use krishiv_exec::{ExecConfig, QueryContext};
use krishiv_scheduler::{Partials, Stage, merge_partials};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use crate::commit::{Committed, Intent};
use crate::edges::{Edge, Limits, edges};
use crate::events::emit;
use crate::flight::{
    Outputs, Peers, RowSender, RowSource, RowTicket, SharedLoss, TaskExchange, end_message,
    rows_message, serve, status_text,
};
use crate::journal::{self, Entry};
use crate::lease::Lease;
use crate::messages::{
    CancelTasks, Envelope, Heartbeat, HeartbeatReply, HeldOutputs, HeldTask, Kind, Locations,
    LostOutput, MapLocation, Node, Peer, Register, Registered, ReleaseQuery, RunStage, RunTasks,
    StagePipes, Submit, Submitted, Task, TaskReport, TaskReports, call,
};
use crate::net::Net;
use crate::sched::{
    Action, Event, Failure, Lost, MAX_BATCH, Made, Pipes, Read, Record, Sched, SlowPolicy,
    StageSpec, TaskKey,
};
use crate::session::{Host, HostArgs};
use crate::store::{Leadership, MetaStore, StoreError};
use crate::store_net::StoreClient;
use crate::task::{decode_partials, decode_task, encode_task};
use crate::{Result, internal, version};

/// How often the leader looks for workers and clients that went away.
const TICK: Duration = Duration::from_millis(250);

/// How often a coordinator that does not lead asks who does.
const CAMPAIGN: Duration = Duration::from_secs(1);

/// How long a query runs on while its client neither reads nor sends it again.
const CLIENT_SILENT: Duration = Duration::from_secs(30);

/// The attempt numbers of one leader: the next leader of a query starts above them.
const ATTEMPTS: u32 = 1024;

/// How long a client may take to read one batch of its result.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the unread end of a result is kept after its query.
const RESULT_KEPT: Duration = Duration::from_secs(60);

/// Result batches waiting for the client.
const RESULT_QUEUE: usize = 8;

/// What the streams of one group of connected stages may buffer, and what one pair of tasks gets of it.
const PIPE_TOTAL: u64 = 64 << 20;
const PIPE_MOST: u64 = 1 << 20;
const PIPE_LEAST: u64 = 64 << 10;

/// The longest error text in a status: it travels in the HTTP/2 trailers.
const MAX_ERROR: usize = 2_000;

/// How the stages of a query hand over their rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ExchangeMode {
    /// Every map output is written to disk, and a stage starts when those before it have ended.
    Blocking,
    /// Rows go straight to running tasks wherever the rules of [`crate::edges`] allow it.
    Pipelined,
}

/// What a leader process is started with.
#[derive(Debug, Clone, clap::Args)]
pub struct LeaderArgs {
    /// Its tables, directory, threads and memory.
    #[command(flatten)]
    pub host: HostArgs,
    /// The directory where clients leave their plans.
    #[arg(long, env = "KRISHIV_PROTO_SHARED")]
    pub shared: PathBuf,
    /// Where to serve; port 0 takes a free one.
    #[arg(long, env = "KRISHIV_PROTO_LISTEN", default_value = "127.0.0.1:0")]
    pub listen: SocketAddr,
    /// The most tasks of a stage.
    #[arg(long, env = "KRISHIV_PROTO_PARTITIONS", default_value_t = 4)]
    pub partitions: u32,
    /// The most bytes of table files one map task reads.
    #[arg(long, env = "KRISHIV_PROTO_MAX_PARTITION_BYTES", default_value_t = 128 << 20)]
    pub max_partition_bytes: u64,
    /// How stages hand over their rows. A query that another leader takes over goes on with blocking exchanges.
    #[arg(
        long,
        value_enum,
        env = "KRISHIV_PROTO_EXCHANGE",
        default_value = "blocking"
    )]
    pub exchange: ExchangeMode,
    /// The leader's term; workers refuse calls of a lower one than they have seen.
    #[arg(long, env = "KRISHIV_PROTO_TERM", default_value_t = 1)]
    pub term: u64,
    /// The address of the store. With one, the term comes from the store and leaders take over from each other.
    #[arg(long, env = "KRISHIV_PROTO_STORE")]
    pub store: Option<String>,
    /// This leader's name in the store; its address if not given.
    #[arg(long, env = "KRISHIV_PROTO_NODE")]
    pub node: Option<String>,
    /// For tests: stops all work once the n-th record of a kind is saved and before anything follows from it.
    /// `query`, `output`, `released`, `ended` or `takeover`, then `:n` if not the first.
    ///
    /// Also `intent` and `committed`, the records of a write, and `before-commit` and `after-commit`, where only the
    /// write stops and the leader goes on.
    #[arg(long, env = "KRISHIV_PROTO_PAUSE_AT")]
    pub pause_at: Option<PauseAt>,
    /// How long a write stops at `before-commit` or `after-commit`; 0 is for good.
    #[arg(long, env = "KRISHIV_PROTO_PAUSE_MS", default_value_t = 0)]
    pub pause_ms: u64,
    /// What to do about slow workers.
    #[command(flatten)]
    pub slow: SlowArgs,
}

/// How the leader treats slow workers. Nothing is done about them unless `--slow-worker` says so.
#[derive(Debug, Clone, clap::Args)]
pub struct SlowArgs {
    /// Any of `exclude` (no new tasks for a while), `duplicate` (second attempts of late tasks) and `rerun` (make
    /// outputs again that are slow to read from an excluded worker), with commas between them.
    #[arg(long, env = "KRISHIV_PROTO_SLOW_WORKER", default_value = "")]
    pub slow_worker: String,
    /// How many times slower than the others is slow.
    #[arg(long, env = "KRISHIV_PROTO_SLOW_RATIO", default_value_t = 3.0)]
    pub slow_ratio: f64,
    /// Milliseconds that must be lost before anything is done.
    #[arg(long, env = "KRISHIV_PROTO_SLOW_LEAST_MS", default_value_t = 100)]
    pub slow_least_ms: u64,
    /// Seconds a slow worker gets no tasks.
    #[arg(long, env = "KRISHIV_PROTO_SLOW_EXCLUDE_S", default_value_t = 30)]
    pub slow_exclude_s: u64,
    /// The share of a query's task time that second attempts may take.
    #[arg(long, env = "KRISHIV_PROTO_SLOW_SHARE", default_value_t = 0.3)]
    pub slow_share: f64,
}

impl SlowArgs {
    fn policy(&self) -> Result<SlowPolicy> {
        let positive = |x: f64| x.is_finite() && x >= 0.0;
        if !positive(self.slow_share) || !positive(self.slow_ratio) || self.slow_ratio < 1.0 {
            return Err(internal(
                "--slow-ratio is at least 1, --slow-share at least 0",
            ));
        }
        let mut policy = SlowPolicy {
            ratio: self.slow_ratio,
            least: Duration::from_millis(self.slow_least_ms),
            exclude_for: Duration::from_secs(self.slow_exclude_s),
            share: self.slow_share,
            ..SlowPolicy::default()
        };
        policy.switch_on(&self.slow_worker).map_err(internal)?;
        Ok(policy)
    }
}

/// A record at which a leader stops.
#[derive(Debug, Clone)]
pub struct PauseAt {
    kind: String,
    nth: u32,
}

impl std::str::FromStr for PauseAt {
    type Err = String;

    fn from_str(text: &str) -> std::result::Result<Self, String> {
        let (kind, nth) = text.split_once(':').unwrap_or((text, "1"));
        const POINTS: [&str; 9] = [
            "query",
            "output",
            "released",
            "ended",
            "takeover",
            "intent",
            "committed",
            write::BEFORE_COMMIT,
            write::AFTER_COMMIT,
        ];
        if !POINTS.contains(&kind) {
            return Err(format!("no point is called {kind:?}"));
        }
        Ok(Self {
            kind: kind.to_owned(),
            nth: nth.parse().map_err(|e| format!("{nth:?}: {e}"))?,
        })
    }
}

impl PauseAt {
    fn is(&self, entry: &Entry) -> bool {
        let kind = match &entry.record {
            Some(journal::Record::Query(_)) => "query",
            Some(journal::Record::Output(_)) => "output",
            Some(journal::Record::Released(_)) => "released",
            Some(journal::Record::Ended(_)) => "ended",
            Some(journal::Record::Takeover(_)) => "takeover",
            Some(journal::Record::Intent(_)) => "intent",
            Some(journal::Record::Committed(_)) => "committed",
            Some(journal::Record::Leader(_)) | None => return false,
        };
        kind == self.kind
    }
}

/// Runs a leader until `stop` resolves.
///
/// # Errors
/// The tables, the directory or the address cannot be used.
pub async fn run(args: LeaderArgs, stop: impl Future<Output = ()>) -> Result<()> {
    let slow = args.slow.policy()?;
    let host = Arc::new(Host::open(&args.host).await?);
    let listener = TcpListener::bind(args.listen)
        .await
        .map_err(|e| internal(format!("listening on {}: {e}", args.listen)))?;
    let address = listener
        .local_addr()
        .map_err(|e| internal(format!("the listening address: {e}")))?;
    let office = Office {
        slow,
        node: args.node.clone().unwrap_or_else(|| address.to_string()),
        host,
        peers: Arc::new(Peers::new(Handle::current()).with_net(Net::open(&args.host.net)?)),
        args: Arc::new(args),
        results: Arc::new(Results::default()),
        seat: Arc::new(Seat::default()),
    };
    emit(
        "listening",
        json!({
            "addr": address.to_string(), "mode": "coordinator", "node": office.node, "term": office.args.term,
        }),
    );
    let control = Control {
        host: Arc::clone(&office.host),
        args: Arc::clone(&office.args),
        seat: Arc::clone(&office.seat),
    };
    let results = Arc::clone(&office.results);
    tokio::select! {
        served = serve(listener, control, results, krishiv_shuffle::stream_flight::StreamInputs::new(), stop) => served,
        led = office.lead() => led,
    }
}

/// What a coordinator process keeps while leaders come and go.
struct Office {
    node: String,
    host: Arc<Host>,
    args: Arc<LeaderArgs>,
    results: Arc<Results>,
    peers: Arc<Peers>,
    seat: Arc<Seat>,
    slow: SlowPolicy,
}

impl Office {
    /// Leads at once without a store; with one, each time no other node does.
    async fn lead(&self) -> Result<()> {
        let Some(address) = &self.args.store else {
            let (inbox, messages) = mpsc::unbounded_channel();
            let leader = Leader::new(self, self.args.term, Lease::always(), None, inbox.clone());
            self.seat.set(Some((self.args.term, inbox)));
            leader.run(messages).await;
            return Ok(());
        };
        let store = StoreClient::new(&self.peers, address)?;
        loop {
            // A process that starts again under its old name need not wait for its own lease to run out.
            let free = match store.leader().await {
                Ok(leader) => leader.is_none_or(|(node, _)| node == self.node),
                Err(_) => false,
            };
            if free {
                // The lease counts from before the call: the store cannot have started it earlier.
                let sent = Instant::now();
                match store.campaign(&self.node).await {
                    Ok(leadership) => {
                        let term = leadership.term;
                        emit("leading", json!({ "node": self.node, "term": term }));
                        let reason = self.reign(&store, leadership, Lease::won(sent)).await;
                        emit("stepped_down", json!({ "term": term, "reason": reason }));
                        // It would win again and again and keep a coordinator away that can read the log.
                        if reason.contains(version::MISMATCH) {
                            return Err(internal(reason));
                        }
                    }
                    Err(StoreError::Held) => {}
                    Err(e) => emit("campaign_failed", json!({ "error": e.to_string() })),
                }
            }
            tokio::time::sleep(CAMPAIGN).await;
        }
    }

    /// Leads one term and says why it ended.
    async fn reign<S: MetaStore>(&self, store: &S, leadership: Leadership, lease: Lease) -> String {
        let term = leadership.term;
        let work = async {
            let state = match journal::replay(store).await {
                Ok(state) => state,
                Err(e) => return e.to_string(),
            };
            let (steps, queue) = mpsc::unbounded_channel();
            let (inbox, messages) = mpsc::unbounded_channel();
            let mut leader = Leader::new(self, term, lease.clone(), Some(steps), inbox.clone());
            leader.resume(state).await;
            self.seat.set(Some((term, inbox.clone())));
            let saved = |step| {
                let _ = inbox.send(Message::Saved(step));
            };
            tokio::select! {
                written = journal::write(store, leadership, &self.node, queue, saved) => {
                    written.map_or_else(|e| e.to_string(), |()| String::from("the log was closed"))
                }
                () = leader.run(messages) => String::from("the leader stopped"),
            }
        };
        let reason = tokio::select! {
            reason = lease.keep(store, term) => reason,
            reason = work => reason,
        };
        self.seat.set(None);
        // The next leader has results of its own.
        lock(&self.results.0).clear();
        reason
    }
}

/// Where the calls of clients and workers go while this process leads: the term and the leader's inbox.
#[derive(Default)]
struct Seat(Mutex<Option<(u64, mpsc::UnboundedSender<Message>)>>);

impl Seat {
    fn set(&self, leader: Option<(u64, mpsc::UnboundedSender<Message>)>) {
        *lock(&self.0) = leader;
    }

    fn get(&self) -> std::result::Result<(u64, mpsc::UnboundedSender<Message>), Status> {
        lock(&self.0)
            .clone()
            .ok_or_else(|| Status::unavailable("this coordinator is not the leader"))
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The status a client gets for a failed query.
fn failure(text: &str) -> Status {
    Status::aborted(text.chars().take(MAX_ERROR).collect::<String>())
}

/// What the leader's task is told.
enum Message {
    /// Answered with the worker's id and the queries that are live.
    Register(Register, oneshot::Sender<(u64, Vec<u64>)>),
    /// Answered with whether the worker is registered, as the next two.
    Heartbeat(Heartbeat, oneshot::Sender<bool>),
    Held(HeldOutputs, oneshot::Sender<bool>),
    Reports(TaskReports, oneshot::Sender<bool>),
    Submit(Box<Prepared>, oneshot::Sender<u64>),
    /// The log holds everything up to this step.
    Saved(u64),
    /// The last stage has its first rows and may send them once this is answered.
    FirstRow {
        query: u64,
        reply: oneshot::Sender<()>,
    },
    /// A call to this worker failed.
    CallFailed {
        worker: u64,
        error: String,
    },
    /// A write is ready to be committed, and may be once this is answered.
    Intent {
        intent: Intent,
        reply: oneshot::Sender<()>,
    },
    /// How a commit ended.
    Settled {
        query: u64,
        outcome: std::result::Result<Committed, String>,
    },
    /// The last stage ended, well or not; not for a write with an intent.
    RootDone {
        query: u64,
        error: Option<String>,
        /// The output it could not read, if it can run again.
        lost: Option<LostOutput>,
    },
}

/// A query that is ready to run.
struct Prepared {
    key: String,
    /// What the client sent, for the log.
    submit: Submit,
    traceparent: String,
    settings: ExecConfig,
    maps: Vec<MapStage>,
    root: RootStage,
    /// The stages with their tasks, to choose the pipelined exchanges from; none when all are to be blocking.
    cut: Option<(Vec<Stage>, Vec<Vec<TaskSpec>>)>,
    /// The buffer of a pair of tasks, for the stages at both ends of a pipelined exchange.
    pairs: BTreeMap<u32, u64>,
}

/// A stage that workers run.
struct MapStage {
    plan: PhysicalPlan,
    /// `plan` for the workers.
    encoded: Vec<u8>,
    /// The exchange it writes.
    exchange: u64,
    /// The exchanges it reads.
    inputs: Vec<u64>,
    /// Each partition's task descriptor, without runtime filters.
    tasks: Vec<Vec<u8>>,
}

/// The stage the leader runs.
struct RootStage {
    plan: PhysicalPlan,
    inputs: Vec<u64>,
    task: TaskSpec,
}

/// Cuts a plan into stages and tasks.
fn prepare(
    host: &Host,
    args: &LeaderArgs,
    submit: Submit,
    plan: &PhysicalPlan,
    traceparent: String,
) -> Result<Prepared> {
    let (_, settings) = decode_task(&submit.settings)?;
    if settings.seed.is_none() {
        return Err(internal(
            "a query needs an execution seed: a task that runs again must repeat its rows",
        ));
    }
    let (mut stages, mut tasks) = host.cut(plan, args.partitions, args.max_partition_bytes)?;
    let cut = (args.exchange == ExchangeMode::Pipelined).then(|| (stages.clone(), tasks.clone()));
    let (Some(root), Some(root_tasks)) = (stages.pop(), tasks.pop()) else {
        return Err(internal("a plan without stages"));
    };
    let mut maps = Vec::with_capacity(stages.len());
    for (stage, tasks) in stages.into_iter().zip(tasks) {
        let (exchange, _) = stage
            .output
            .as_ref()
            .ok_or_else(|| internal(format!("stage {} writes nothing", stage.id)))?;
        maps.push(MapStage {
            encoded: krishiv_plan_codec::encode(&stage.plan)
                .map_err(|e| internal(format!("encoding stage {}: {e}", stage.id)))?,
            exchange: exchange.0,
            inputs: stage.inputs.iter().map(|i| i.exchange.0).collect(),
            tasks: tasks
                .iter()
                .map(|t| encode_task(t, &ExecConfig::default()))
                .collect::<Result<_>>()?,
            plan: stage.plan,
        });
    }
    Ok(Prepared {
        key: submit.key.clone(),
        submit,
        traceparent,
        settings,
        maps,
        root: RootStage {
            inputs: root.inputs.iter().map(|i| i.exchange.0).collect(),
            task: root_tasks
                .into_iter()
                .next()
                .ok_or_else(|| internal("a last stage without a task"))?,
            plan: root.plan,
        },
        cut,
        pairs: BTreeMap::new(),
    })
}

/// The calls of workers and clients.
struct Control {
    host: Arc<Host>,
    args: Arc<LeaderArgs>,
    seat: Arc<Seat>,
}

/// Asks the leader's task and waits for its answer.
async fn ask<T>(
    inbox: &mpsc::UnboundedSender<Message>,
    message: impl FnOnce(oneshot::Sender<T>) -> Message,
) -> std::result::Result<T, Status> {
    let (tx, rx) = oneshot::channel();
    let gone = || Status::unavailable("the leader is stopping");
    inbox.send(message(tx)).map_err(|_| gone())?;
    rx.await.map_err(|_| gone())
}

/// Reads the plan a client left in the shared directory and prepares it.
async fn read(
    host: &Host,
    args: &LeaderArgs,
    submit: Submit,
    traceparent: String,
) -> Result<Prepared> {
    write::check_target(&submit.into)?;
    let location = Path::new(&submit.location);
    if !location
        .components()
        .all(|c| matches!(c, Component::Normal(_)))
    {
        return Err(internal(format!(
            "the plan location {:?} is not a path below the shared directory",
            submit.location
        )));
    }
    let path = args.shared.join(location);
    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|e| internal(format!("reading {}: {e}", path.display())))?;
    if Sha256::digest(&bytes).as_slice() != submit.digest.as_slice() {
        return Err(internal(format!(
            "{} does not match its digest",
            path.display()
        )));
    }
    let plan =
        krishiv_plan_codec::decode(&bytes).map_err(|e| internal(format!("the plan: {e}")))?;
    prepare(host, args, submit, &plan, traceparent)
}

#[tonic::async_trait]
impl Node for Control {
    async fn call(
        &self,
        request: Request<Envelope>,
    ) -> std::result::Result<Response<Envelope>, Status> {
        let envelope = request.into_inner();
        // First of all: a coordinator that does not lead refuses nobody, the leader may be of another version.
        let (term, inbox) = self.seat.get()?;
        // A worker that starts knows no term yet, so only the version and the features count here.
        envelope.check(0)?;
        // Not `unavailable`: the worker is to register here, not to look for another leader.
        let unknown = || Status::not_found("the worker is not registered");
        let reply = match envelope.kind() {
            Kind::Register => {
                let message: Register = envelope.open()?;
                let (its, active) = (message.version.max(1), version::active());
                if its < active {
                    let why = format!(
                        "worker {} has version {its}, the cluster writes {active}",
                        message.address
                    );
                    let why = version::refused(version::MISMATCH, &why);
                    return Err(Status::failed_precondition(why));
                }
                let (worker, keep) = ask(&inbox, |tx| Message::Register(message, tx)).await?;
                Envelope::new(Kind::Register, term, &Registered { worker, keep })
            }
            Kind::HeldOutputs => {
                let message: HeldOutputs = envelope.open()?;
                if !ask(&inbox, |tx| Message::Held(message, tx)).await? {
                    return Err(unknown());
                }
                Envelope::ack(term)
            }
            Kind::Heartbeat => {
                let message: Heartbeat = envelope.open()?;
                let known = ask(&inbox, |tx| Message::Heartbeat(message, tx)).await?;
                Envelope::new(Kind::Heartbeat, term, &HeartbeatReply { known })
            }
            Kind::TaskReports => {
                let message: TaskReports = envelope.open()?;
                if !ask(&inbox, |tx| Message::Reports(message, tx)).await? {
                    return Err(unknown());
                }
                Envelope::ack(term)
            }
            Kind::Submit => {
                let message: Submit = envelope.open()?;
                let traceparent = envelope.traceparent.clone();
                let prepared = read(&self.host, &self.args, message, traceparent)
                    .await
                    .map_err(|e| {
                        Status::invalid_argument(
                            e.to_string().chars().take(MAX_ERROR).collect::<String>(),
                        )
                    })?;
                let query = ask(&inbox, |tx| Message::Submit(Box::new(prepared), tx)).await?;
                Envelope::new(Kind::Submit, term, &Submitted { query })
            }
            other => {
                return Err(Status::unimplemented(format!(
                    "a leader does not take {other:?}"
                )));
            }
        };
        Ok(Response::new(reply.answering(envelope.protocol)))
    }
}

/// The results that clients have not begun to read, by the client's key.
#[derive(Default)]
struct Results(Mutex<HashMap<String, mpsc::Receiver<RowMessage>>>);

/// One message of a result.
type RowMessage = std::result::Result<arrow_flight::FlightData, Status>;

impl RowSource for Results {
    fn get(&self, ticket: RowTicket, tx: RowSender) -> BoxFuture<'static, ()> {
        let rows = lock(&self.0).remove(&ticket.result_key);
        Box::pin(async move {
            let Some(mut rows) = rows else {
                let text = format!("no unread result of {:?}", ticket.result_key);
                let _ = tx.send(Err(Status::not_found(text))).await;
                return;
            };
            // Dropping `rows` early tells the leader that the client went away.
            while let Some(message) = rows.recv().await {
                if tx.send(message).await.is_err() {
                    return;
                }
            }
        })
    }
}

/// A query that runs.
struct Query {
    prepared: Prepared,
    started: Instant,
    /// Committed outputs, by exchange.
    outputs: BTreeMap<u64, Locations>,
    /// Where in its entry of `outputs` a stage's partition is.
    places: HashMap<(u32, u32), usize>,
    /// The filter partials of each stage's finished partitions.
    partials: BTreeMap<u32, BTreeMap<u32, Partials>>,
    /// The merged filters, for the stages to come.
    filters: TaskSpec,
    rows: RowSender,
    /// Set while the last stage runs.
    root: Option<RootGuard>,
    error: Option<String>,
    tasks: u64,
    bytes_read: u64,
    /// The stages and partitions whose reads are in `bytes_read`: one that runs again does not count twice.
    counted: HashSet<(u32, u32)>,
    /// The encoded partials and bytes read that a task reported, for the record of its output.
    raw: HashMap<(u32, u32), (Vec<u8>, u64)>,
    /// When the client last sent the query.
    heard: Instant,
}

/// Cancels the last stage when its query, or the whole leader, goes.
struct RootGuard(Arc<QueryContext>);

impl Drop for RootGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl Query {
    fn new(prepared: Prepared, rows: RowSender) -> Self {
        Self {
            prepared,
            started: Instant::now(),
            outputs: BTreeMap::new(),
            places: HashMap::new(),
            partials: BTreeMap::new(),
            filters: TaskSpec::whole(),
            rows,
            root: None,
            error: None,
            tasks: 0,
            bytes_read: 0,
            counted: HashSet::new(),
            raw: HashMap::new(),
            heard: Instant::now(),
        }
    }

    /// Notes where a partition's output is. One that was made again takes the place of the lost one.
    fn place(&mut self, stage: u32, location: MapLocation) {
        let Some(map) = self.prepared.maps.get(stage as usize) else {
            return;
        };
        self.tasks += 1;
        let output = self.outputs.entry(map.exchange).or_default();
        output.exchange = map.exchange;
        let end = output.maps.len();
        let place = *self.places.entry((stage, location.map)).or_insert(end);
        match output.maps.get_mut(place) {
            Some(old) => *old = location,
            None => output.maps.push(location),
        }
    }

    /// The first report of a partition counts: every attempt computes the same partials and reads the same files.
    fn count(&mut self, stage: u32, partition: u32, partials: Partials, bytes_read: u64) {
        if self.counted.insert((stage, partition)) {
            self.bytes_read = self.bytes_read.saturating_add(bytes_read);
            self.partials
                .entry(stage)
                .or_default()
                .insert(partition, partials);
        }
    }

    /// The stage that writes an exchange.
    fn stage_of(&self, exchange: u64) -> Option<u32> {
        stage_of(&self.prepared.maps, exchange)
    }

    fn locations(&self, inputs: &[u64]) -> Vec<Locations> {
        // An exchange without a finished map task has an entry too: the stage before it always ran at least one.
        inputs
            .iter()
            .filter_map(|exchange| self.outputs.get(exchange).cloned())
            .collect()
    }
}

/// The stage that writes an exchange.
fn stage_of(maps: &[MapStage], exchange: u64) -> Option<u32> {
    let stage = maps.iter().position(|m| m.exchange == exchange)?;
    u32::try_from(stage).ok()
}

/// The stages of a query in the scheduler's terms, and those the last stage reads.
fn stage_specs(prepared: &Prepared) -> (Vec<StageSpec>, Vec<u32>) {
    let writers = |inputs: &[u64]| -> Vec<u32> {
        inputs
            .iter()
            .filter_map(|exchange| stage_of(&prepared.maps, *exchange))
            .collect()
    };
    let stages = prepared
        .maps
        .iter()
        .map(|s| StageSpec {
            tasks: u32::try_from(s.tasks.len()).unwrap_or(u32::MAX),
            inputs: writers(&s.inputs),
            piped: Vec::new(),
        })
        .collect();
    (stages, writers(&prepared.root.inputs))
}

/// Lets the stages of `query` stream where the rules allow it on `slots` task slots.
fn pipeline(query: u64, term: u64, prepared: &mut Prepared, stages: &mut [StageSpec], slots: u64) {
    let Some((cut, tasks)) = prepared.cut.take() else {
        return;
    };
    let limits = Limits {
        slots,
        buffer_total: PIPE_TOTAL,
        pair_most: PIPE_MOST,
        pair_least: PIPE_LEAST,
        last_reads_streams: false,
    };
    let found = edges(&cut, &tasks, limits);
    for edge in found.iter().filter(|e| e.pipelined()) {
        let (Ok(from), Ok(to)) = (u32::try_from(edge.producer), u32::try_from(edge.reader)) else {
            continue;
        };
        if let Some(stage) = stages.get_mut(edge.reader) {
            stage.piped.push(from);
            prepared.pairs.extend([(from, edge.pair), (to, edge.pair)]);
        }
    }
    let line = |e: &Edge| {
        json!({
            "exchange": e.exchange.0, "producer": e.producer, "reader": e.reader, "tasks": [e.tasks.0, e.tasks.1],
            "late_rows": e.late_rows, "pipelined": e.pipelined(), "pair": e.pair,
            "reasons": e.blocking.iter().map(|r| format!("{r:?}")).collect::<Vec<_>>(),
        })
    };
    let lines: Vec<_> = found.iter().map(line).collect();
    emit(
        "query_exchanges",
        json!({ "query": query, "slots": slots, "edges": lines, "term": term }),
    );
}

/// A worker of an earlier leader that has registered and has yet to say what it holds.
struct Arriving {
    incarnation: u64,
    slots: u32,
    address: String,
    version: u32,
}

/// Something others can see. It happens once all records before it are in the log.
type Effect = Box<dyn FnOnce(&mut Leader) + Send>;

/// The state of the leader.
struct Leader {
    args: Arc<LeaderArgs>,
    lease: Lease,
    /// The way to the log; none without a store.
    journal: Option<mpsc::UnboundedSender<(u64, Vec<Entry>)>>,
    /// The last step given to the log, and the last one that is saved.
    seq: u64,
    saved: u64,
    /// Records and effects since the last step.
    records: Vec<Entry>,
    fresh: Vec<Effect>,
    /// Effects with the step they wait for.
    waiting: VecDeque<(u64, Effect)>,
    /// The records of the kind to pause at so far, and the step to pause at once known.
    pause_seen: u32,
    pause_step: Option<u64>,
    /// Workers of earlier leaders, by id.
    arriving: HashMap<u64, Arriving>,
    host: Arc<Host>,
    term: u64,
    start: Instant,
    sched: Sched,
    /// The outgoing calls of each live worker.
    workers: HashMap<u64, mpsc::UnboundedSender<Order>>,
    /// The address of every worker that ever registered.
    addresses: HashMap<u64, String>,
    /// The incarnation of each live worker. A worker makes a new one each time it registers.
    incarnations: HashMap<u64, u64>,
    queries: HashMap<u64, Query>,
    /// The writes with a saved intent; they are no longer in `queries`.
    writes: HashMap<u64, write::Write>,
    /// The commits of ended writes, by the client's key.
    commits: HashMap<String, Committed>,
    /// Every key that was submitted, with its query.
    keys: HashMap<String, u64>,
    results: Arc<Results>,
    /// The keys of ended queries, whose results are dropped after [`RESULT_KEPT`].
    ended: VecDeque<(Instant, String)>,
    peers: Arc<Peers>,
    inbox: mpsc::UnboundedSender<Message>,
    ids: u64,
}

impl Leader {
    fn new(
        office: &Office,
        term: u64,
        lease: Lease,
        journal: Option<mpsc::UnboundedSender<(u64, Vec<Entry>)>>,
        inbox: mpsc::UnboundedSender<Message>,
    ) -> Self {
        Self {
            args: Arc::clone(&office.args),
            lease,
            journal,
            seq: 0,
            saved: 0,
            records: Vec::new(),
            fresh: Vec::new(),
            waiting: VecDeque::new(),
            pause_seen: 0,
            pause_step: None,
            arriving: HashMap::new(),
            host: Arc::clone(&office.host),
            term,
            start: Instant::now(),
            sched: Sched::default().with_slow(office.slow.clone()),
            workers: HashMap::new(),
            addresses: HashMap::new(),
            incarnations: HashMap::new(),
            queries: HashMap::new(),
            writes: HashMap::new(),
            commits: HashMap::new(),
            keys: HashMap::new(),
            results: Arc::clone(&office.results),
            ended: VecDeque::new(),
            peers: Arc::clone(&office.peers),
            inbox,
            ids: 0,
        }
    }

    async fn run(mut self, mut messages: mpsc::UnboundedReceiver<Message>) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if self.settle() {
                let at = self.args.pause_at.as_ref();
                emit(
                    "paused",
                    json!({ "at": at.map(|p| format!("{}:{}", p.kind, p.nth)), "term": self.term }),
                );
                std::future::pending::<()>().await;
            }
            tokio::select! {
                message = messages.recv() => match message {
                    Some(message) => self.take(message),
                    None => return,
                },
                _ = tick.tick() => self.tick(),
            }
        }
    }

    /// Does something once every record made so far is in the log.
    fn after(&mut self, effect: impl FnOnce(&mut Self) + Send + 'static) {
        self.fresh.push(Box::new(effect));
    }

    fn write(&mut self, record: journal::Record) {
        self.records.push(record.into());
    }

    /// Gives new records to the log and does what waited for saved ones. True once the leader is to pause.
    fn settle(&mut self) -> bool {
        loop {
            if !self.records.is_empty() {
                self.seq += 1;
                let records = std::mem::take(&mut self.records);
                if let Some(pause) = &self.args.pause_at {
                    for _ in records.iter().filter(|r| pause.is(r)) {
                        self.pause_seen += 1;
                        if self.pause_seen == pause.nth {
                            self.pause_step = Some(self.seq);
                        }
                    }
                }
                match &self.journal {
                    // A closed log ends this leader's term; nothing more is saved, so nothing more is done.
                    Some(journal) => {
                        let _ = journal.send((self.seq, records));
                    }
                    None => self.saved = self.seq,
                }
            }
            let step = self.seq;
            self.waiting
                .extend(self.fresh.drain(..).map(|effect| (step, effect)));
            let (saved, pause) = (self.saved, self.pause_step);
            let ready =
                |(tag, _): &mut (u64, Effect)| *tag <= saved && pause.is_none_or(|p| *tag < p);
            match self.waiting.pop_front_if(ready) {
                Some((_, effect)) => effect(self),
                None if self.records.is_empty() => return pause.is_some_and(|p| p <= saved),
                None => {}
            }
        }
    }

    /// An id that no leader of another term gives.
    fn id(&mut self) -> u64 {
        self.ids += 1;
        (self.term << 32) | self.ids
    }

    /// Answers go out after the state has changed; a caller that went away needs none.
    fn take(&mut self, message: Message) {
        match message {
            Message::Register(register, reply) => {
                let _ = reply.send(self.register(register));
            }
            Message::Heartbeat(
                Heartbeat {
                    worker,
                    incarnation,
                    reads,
                },
                reply,
            ) => {
                let known = self.incarnations.get(&worker) == Some(&incarnation)
                    && self.sched.knows(worker);
                if known {
                    self.step(Event::Heartbeat { worker });
                    if !reads.is_empty() {
                        let reads = reads.iter().map(|r| Read {
                            from: r.worker,
                            bytes: r.bytes,
                            time: Duration::from_nanos(r.nanos),
                        });
                        let reads = reads.collect();
                        self.step(Event::Reads { worker, reads });
                    }
                }
                let _ = reply.send(known);
            }
            Message::Held(held, reply) => {
                let _ = reply.send(self.held(&held));
            }
            Message::Reports(message, reply) => {
                // A lost worker's reports are refused: its tasks run elsewhere.
                let Some(worker) = self.worker_of(message.incarnation) else {
                    let _ = reply.send(false);
                    return;
                };
                let reports = message.reports.into_iter();
                let reports = reports.map(|report| self.report(report)).collect();
                self.step(Event::Reports { worker, reports });
                self.after(move |_| {
                    let _ = reply.send(true);
                });
            }
            Message::Submit(prepared, reply) => {
                let query = self.submit(*prepared);
                self.after(move |_| {
                    let _ = reply.send(query);
                });
            }
            Message::Saved(step) => self.saved = step,
            Message::FirstRow { query, reply } => {
                // Dropping `reply` tells the last stage that the query ended.
                if self.queries.get(&query).is_some_and(|q| q.error.is_none()) {
                    self.write(journal::Record::Released(query));
                    self.after(move |_| {
                        let _ = reply.send(());
                    });
                }
            }
            Message::CallFailed { worker, error } => {
                emit(
                    "call_failed",
                    json!({ "worker": worker, "error": error, "term": self.term }),
                );
                if self.sched.knows(worker) {
                    self.step(Event::WorkerLost { worker });
                }
            }
            Message::Intent { intent, reply } => self.intent(intent, reply),
            Message::Settled { query, outcome } => self.settled(query, outcome),
            Message::RootDone { query, error, lost } => {
                let lost = lost.and_then(|lost| self.lost(query, lost));
                if let Some(q) = self.queries.get_mut(&query) {
                    q.root = None;
                    if let (Some(lost), None) = (lost, &q.error) {
                        self.step(Event::RootLost { query, lost });
                    } else {
                        q.error = q.error.take().or(error);
                        self.step(Event::Finished { query });
                    }
                }
            }
        }
    }

    fn tick(&mut self) {
        let abandoned: Vec<u64> = {
            let unread = lock(&self.results.0);
            self.queries
                .iter()
                .filter(|(_, q)| {
                    // A client that reads its rows is heard through them.
                    q.rows.is_closed()
                        || (unread.contains_key(&q.prepared.key)
                            && q.heard.elapsed() > CLIENT_SILENT)
                })
                .map(|(id, _)| *id)
                .collect()
        };
        for query in abandoned {
            self.fail(query, "the client went away");
        }
        while let Some((at, _)) = self.ended.front() {
            if at.elapsed() < RESULT_KEPT {
                break;
            }
            if let Some((_, key)) = self.ended.pop_front() {
                lock(&self.results.0).remove(&key);
            }
        }
        self.step(Event::Tick);
    }

    /// The live worker of an incarnation.
    fn worker_of(&self, incarnation: u64) -> Option<u64> {
        self.incarnations
            .iter()
            .find(|(_, i)| **i == incarnation)
            .map(|(worker, _)| *worker)
    }

    /// A lost output in the scheduler's terms; none if the query has no such exchange.
    fn lost(&self, query: u64, lost: LostOutput) -> Option<Lost> {
        Some(Lost {
            stage: self.queries.get(&query)?.stage_of(lost.exchange)?,
            worker: lost.worker,
            stage_attempt: lost.stage_attempt,
            partition: lost.map,
        })
    }

    /// Answers with the worker's id and the live queries, whose outputs it is to keep.
    fn register(&mut self, register: Register) -> (u64, Vec<u64>) {
        let live: Vec<u64> = self.queries.keys().copied().collect();
        // The worker did not get the first answer.
        if let Some(worker) = self.worker_of(register.incarnation) {
            return (worker, live);
        }
        let Register {
            address,
            slots,
            incarnation,
            worker,
            version,
        } = register;
        let version = version.max(1);
        if worker != 0 && worker >> 32 < self.term {
            // It has outputs of an earlier leader's queries and says next which.
            let arriving = Arriving {
                incarnation,
                slots,
                address,
                version,
            };
            self.arriving.insert(worker, arriving);
            return (worker, live);
        }
        // A worker process that restarted on its port has none of what the old one held.
        let old: Vec<u64> = self
            .addresses
            .iter()
            .filter(|(id, a)| {
                **a == address && (self.workers.contains_key(id) || self.sched.awaits(**id))
            })
            .map(|(id, _)| *id)
            .collect();
        for worker in old {
            self.step(Event::WorkerLost { worker });
        }
        self.arriving.retain(|_, a| a.address != address);
        let worker = self.id();
        self.welcome(worker, address, incarnation);
        self.step(Event::Speaks { worker, version });
        self.step(Event::WorkerUp { worker, slots });
        (worker, live)
    }

    /// Opens the way to a worker.
    fn welcome(&mut self, worker: u64, address: String, incarnation: u64) {
        let (orders, queue) = mpsc::unbounded_channel();
        tokio::spawn(send_orders(
            worker,
            address.clone(),
            Arc::clone(&self.peers),
            self.lease.clone(),
            queue,
            self.inbox.clone(),
        ));
        self.workers.insert(worker, orders);
        self.addresses.insert(worker, address);
        self.incarnations.insert(worker, incarnation);
    }

    /// Takes over a worker of an earlier leader with all it has. False if it has to register first.
    fn held(&mut self, message: &HeldOutputs) -> bool {
        let worker = message.worker;
        // It did not get the first answer.
        if self.incarnations.get(&worker) == Some(&message.incarnation) {
            return true;
        }
        let arrived = self
            .arriving
            .get(&worker)
            .is_some_and(|a| a.incarnation == message.incarnation);
        let Some(arriving) = self.arriving.remove(&worker).filter(|_| arrived) else {
            return false;
        };
        self.welcome(worker, arriving.address, arriving.incarnation);
        let (mut held, mut running, mut dead) = (Vec::new(), Vec::new(), Vec::new());
        for of in &message.queries {
            if !self.queries.contains_key(&of.query) {
                dead.push(of.query);
                continue;
            }
            let key = |task: &HeldTask| TaskKey {
                query: of.query,
                stage: task.stage,
                stage_attempt: task.stage_attempt,
                partition: task.partition,
                attempt: task.attempt,
            };
            held.extend(of.outputs.iter().map(key));
            running.extend(of.running.iter().map(key));
        }
        emit(
            "worker_adopted",
            json!({
                "worker": worker, "held": held.len(), "running": running.len(), "term": self.term,
            }),
        );
        let version = arriving.version;
        self.step(Event::Speaks { worker, version });
        self.step(Event::Adopt {
            worker,
            slots: arriving.slots,
            held,
            running,
        });
        for query in dead {
            self.order(worker, query, Kind::ReleaseQuery, &ReleaseQuery { query });
        }
        true
    }

    fn submit(&mut self, mut prepared: Prepared) -> u64 {
        if let Some(query) = self.keys.get(&prepared.key) {
            if let Some(q) = self.queries.get_mut(query) {
                q.heard = Instant::now();
            }
            self.answer_again(*query, &prepared);
            return *query;
        }
        let query = self.id();
        self.keys.insert(prepared.key.clone(), query);
        self.write(journal::Record::Query(journal::QueryRecord {
            query,
            submit: Some(prepared.submit.clone()),
            traceparent: prepared.traceparent.clone(),
        }));
        let (mut stages, root_inputs) = stage_specs(&prepared);
        let slots = self.sched.slots();
        pipeline(query, self.term, &mut prepared, &mut stages, slots);
        self.open(query, prepared);
        self.step(Event::Submit {
            query,
            stages,
            root_inputs,
        });
        query
    }

    /// Makes a query live, with a queue for its rows.
    fn open(&mut self, query: u64, prepared: Prepared) {
        let (rows, receiver) = mpsc::channel(RESULT_QUEUE);
        lock(&self.results.0).insert(prepared.key.clone(), receiver);
        self.queries.insert(query, Query::new(prepared, rows));
    }

    /// Goes on with the queries of the leaders before this one.
    async fn resume(&mut self, state: journal::State) {
        self.keys = state.keys;
        self.commits = state.commits;
        for (query, live) in state.live {
            let k = live.k.saturating_add(1);
            self.write(journal::Record::Takeover(journal::Takeover { query, k }));
            emit(
                "query_resumed",
                json!({ "query": query, "k": k, "outputs": live.outputs.len(), "term": self.term }),
            );
            let Some(submit) = live.record.submit else {
                self.bury(query, String::new(), "its record has no plan");
                continue;
            };
            let (key, into) = (submit.key.clone(), submit.into.clone());
            if let Some(intent) = live.intent {
                self.resume_write(key, &into, intent, live.committed);
                continue;
            }
            if live.released {
                let error =
                    "KRISHIV_RESULT_STREAM_LOST: the coordinator that sent the rows is gone";
                self.bury(query, key, error);
                continue;
            }
            let read = read(&self.host, &self.args, submit, live.record.traceparent).await;
            let prepared = match read {
                Ok(prepared) => prepared,
                Err(e) => {
                    self.drop_files(&key, &into);
                    self.bury(query, key, &e.to_string());
                    continue;
                }
            };
            let (stages, root_inputs) = stage_specs(&prepared);
            self.open(query, prepared);
            let mut outputs = Vec::with_capacity(live.outputs.len());
            for output in live.outputs.into_values() {
                outputs.push(Made {
                    stage: output.stage,
                    stage_attempt: output.stage_attempt,
                    partition: output.map,
                    worker: output.worker,
                });
                self.addresses.insert(output.worker, output.address);
                if let Some(q) = self.queries.get_mut(&query) {
                    let location = MapLocation {
                        map: output.map,
                        attempt: output.attempt,
                        worker: output.worker,
                        stage_attempt: output.stage_attempt,
                    };
                    q.place(output.stage, location);
                    // Without a task's partials the stage's filters are not used, which is correct, only slower.
                    let partials = decode_partials(&output.partials).unwrap_or_default();
                    q.count(output.stage, output.map, partials, output.bytes_read);
                }
            }
            self.step(Event::Resume {
                query,
                stages,
                root_inputs,
                outputs,
                first_attempt: k.saturating_mul(ATTEMPTS),
            });
        }
    }

    /// Ends a query of an earlier leader that cannot go on; its client finds the error.
    fn bury(&mut self, query: u64, key: String, error: &str) {
        let (rows, receiver) = mpsc::channel(1);
        let _ = rows.try_send(Err(failure(error)));
        self.write(journal::Record::Ended(query));
        emit(
            "query_done",
            json!({ "query": query, "key": key, "term": self.term, "error": error }),
        );
        self.after(move |leader| {
            lock(&leader.results.0).insert(key.clone(), receiver);
            leader.ended.push_back((Instant::now(), key));
        });
    }

    /// What a report says, for the scheduler.
    fn report(&mut self, report: TaskReport) -> (TaskKey, std::result::Result<u32, Failure>) {
        let key = TaskKey {
            query: report.query,
            stage: report.stage,
            stage_attempt: report.stage_attempt,
            partition: report.partition,
            attempt: report.attempt,
        };
        let outcome = if report.error.is_empty() {
            decode_partials(&report.partials)
                .map(|partials| {
                    if let Some(q) = self.queries.get_mut(&key.query) {
                        q.count(key.stage, key.partition, partials, report.bytes_read);
                        let raw = (report.partials, report.bytes_read);
                        q.raw.insert((key.stage, key.partition), raw);
                    }
                    report.committed
                })
                .map_err(|e| Failure::Task(e.to_string()))
        } else {
            let lost = report.lost.and_then(|lost| self.lost(key.query, lost));
            Err(match lost {
                Some(lost) => Failure::Lost(lost),
                None if report.last => Failure::Final(report.error),
                None if report.broken => Failure::Pipe(report.error),
                None => Failure::Task(report.error),
            })
        };
        (key, outcome)
    }

    /// Ends a query from outside the scheduler.
    fn fail(&mut self, query: u64, error: &str) {
        if let Some(q) = self.queries.get_mut(&query) {
            q.error.get_or_insert_with(|| error.to_owned());
            self.step(Event::Finished { query });
        }
    }

    /// Gives the scheduler an event and does what it answers.
    fn step(&mut self, event: Event) {
        let mut broken = Vec::new();
        for action in self.sched.handle(self.start.elapsed(), event) {
            let query = match &action {
                Action::RunStage { query, .. }
                | Action::StageDone { query, .. }
                | Action::RootReady { query } => Some(*query),
                _ => None,
            };
            if let Err(e) = self.act(action) {
                broken.extend(query.map(|q| (q, e.to_string())));
            }
        }
        for (query, error) in broken {
            self.fail(query, &error);
        }
    }

    fn act(&mut self, action: Action) -> Result<()> {
        match action {
            Action::RunStage {
                worker,
                query,
                stage,
                stage_attempt,
                pipes,
            } => self.run_stage(worker, query, (stage, stage_attempt), pipes)?,
            Action::RunTasks { worker, tasks } => self.run_tasks(worker, &tasks),
            Action::StageDone { query, stage } => {
                if let Some(q) = self.queries.get_mut(&query)
                    && let Some(map) = q.prepared.maps.get(stage as usize)
                {
                    let partials: Vec<Partials> = q
                        .partials
                        .remove(&stage)
                        .unwrap_or_default()
                        .into_values()
                        .collect();
                    // `Host::cut` splits no nested-loop join, so there are no bitmaps. A plan that had one would fail
                    // here or where it reads it, never lose rows.
                    let values = merge_partials(&map.plan, &partials)?;
                    q.filters.filters.extend(values.filters);
                }
            }
            // The rows wait for the records of the outputs they come from.
            Action::RootReady { query } => self.after(move |leader| {
                if let Err(e) = leader.run_root(query) {
                    leader.fail(query, &e.to_string());
                }
            }),
            Action::Failed { query, error } => {
                if let Some(q) = self.queries.get_mut(&query) {
                    q.error.get_or_insert(error);
                }
            }
            Action::Cancel { worker, query } => {
                self.order(
                    worker,
                    query,
                    Kind::CancelTasks,
                    &CancelTasks { query, task: None },
                );
            }
            Action::CancelTask { worker, key } => {
                emit(
                    "task_cancelled",
                    json!({
                        "query": key.query, "stage": key.stage, "stage_attempt": key.stage_attempt,
                        "partition": key.partition, "attempt": key.attempt, "worker": worker, "term": self.term,
                    }),
                );
                let task = Some(HeldTask {
                    stage: key.stage,
                    stage_attempt: key.stage_attempt,
                    partition: key.partition,
                    attempt: key.attempt,
                });
                let query = key.query;
                self.order(
                    worker,
                    query,
                    Kind::CancelTasks,
                    &CancelTasks { query, task },
                );
            }
            Action::Release { worker, query } => {
                self.order(worker, query, Kind::ReleaseQuery, &ReleaseQuery { query });
            }
            Action::Record(record) => self.record(record),
        }
        Ok(())
    }

    /// Queues a call to a worker, to go out once the records before it are saved; one to a lost worker is dropped.
    fn order(&mut self, worker: u64, query: u64, kind: Kind, body: &impl prost::Message) {
        let mut envelope = Envelope::new(kind, self.term, body);
        if let Some(q) = self.queries.get(&query) {
            envelope.traceparent.clone_from(&q.prepared.traceparent);
        }
        self.queue(worker, Order::Call(envelope));
    }

    fn queue(&mut self, worker: u64, order: Order) {
        self.after(move |leader| {
            if let Some(orders) = leader.workers.get(&worker) {
                let _ = orders.send(order);
            }
        });
    }

    /// The addresses of the workers named in `locations`, and of `readers`.
    fn peers_of(&self, locations: &[Locations], readers: &[u64]) -> Vec<Peer> {
        let mut workers: Vec<u64> = locations
            .iter()
            .flat_map(|l| l.maps.iter().map(|m| m.worker))
            .chain(readers.iter().copied())
            .collect();
        workers.sort_unstable();
        workers.dedup();
        workers
            .into_iter()
            .filter_map(|worker| {
                Some(Peer {
                    worker,
                    address: self.addresses.get(&worker)?.clone(),
                })
            })
            .collect()
    }

    fn run_stage(
        &mut self,
        worker: u64,
        query: u64,
        (stage, stage_attempt): (u32, u32),
        pipes: Option<Pipes>,
    ) -> Result<()> {
        let Some(q) = self.queries.get(&query) else {
            return Ok(());
        };
        let map = q
            .prepared
            .maps
            .get(stage as usize)
            .ok_or_else(|| internal(format!("query {query} has no stage {stage}")))?;
        let locations = q.locations(&map.inputs);
        let pipes = pipes.map(|pipes| StagePipes {
            generation: pipes.generation,
            pair: q.prepared.pairs.get(&stage).copied().unwrap_or(PIPE_LEAST),
            inputs: (pipes.inputs.iter())
                .filter_map(|&i| Some(q.prepared.maps.get(i as usize)?.exchange))
                .collect(),
            targets: pipes.targets,
        });
        let readers = pipes.as_ref().map_or(&[][..], |p| &p.targets);
        let message = RunStage {
            query,
            stage,
            stage_attempt,
            plan: map.encoded.clone(),
            settings: encode_task(&q.filters, &q.prepared.settings)?,
            peers: self.peers_of(&locations, readers),
            locations,
            pipes,
        };
        self.order(worker, query, Kind::RunStage, &message);
        Ok(())
    }

    fn run_tasks(&mut self, worker: u64, keys: &[TaskKey]) {
        let mut messages: BTreeMap<(u64, u32, u32), Vec<Task>> = BTreeMap::new();
        for key in keys {
            let spec = self.queries.get(&key.query).and_then(|q| {
                q.prepared
                    .maps
                    .get(key.stage as usize)?
                    .tasks
                    .get(key.partition as usize)
            });
            if let Some(spec) = spec {
                messages
                    .entry((key.query, key.stage, key.stage_attempt))
                    .or_default()
                    .push(Task {
                        partition: key.partition,
                        attempt: key.attempt,
                        spec: spec.clone(),
                    });
            }
        }
        for ((query, stage, stage_attempt), tasks) in messages {
            let message = RunTasks {
                query,
                stage,
                stage_attempt,
                tasks,
            };
            let traceparent = (self.queries.get(&query))
                .map(|q| q.prepared.traceparent.clone())
                .unwrap_or_default();
            self.queue(
                worker,
                Order::Tasks {
                    term: self.term,
                    traceparent,
                    message,
                },
            );
        }
    }

    /// Starts the last stage on this process.
    fn run_root(&mut self, query: u64) -> Result<()> {
        let Some(q) = self.queries.get(&query) else {
            return Ok(());
        };
        let locations = q.locations(&q.prepared.root.inputs);
        let outputs = Arc::new(Outputs::new(&locations, &self.peers_of(&locations, &[]))?);
        let exchange = Arc::new(TaskExchange::new(
            None,
            query,
            outputs,
            Arc::clone(&self.peers),
            SharedLoss::default(),
        ));
        let worker = self
            .host
            .worker
            .clone()
            .with_exchange(Arc::clone(&exchange) as Arc<dyn Exchange>);
        let mut task = q.prepared.root.task.clone();
        task.filters.clone_from(&q.filters.filters);
        let submit = &q.prepared.submit;
        let write = (!submit.into.is_empty())
            .then(|| write::Committer::new(self, query, &submit.key, &submit.into));
        let node = instantiate_task(&q.prepared.root.plan, &worker, &task)?;
        let context = self
            .host
            .query(&format!("query-{query}-root"), q.prepared.settings.clone());
        let rows = q.rows.clone();
        let (host, inbox, running) = (
            Arc::clone(&self.host),
            self.inbox.clone(),
            Arc::clone(&context),
        );
        tokio::spawn(async move {
            let mut sent = false;
            let mut intent = None;
            let result: Result<()> = async {
                let mut file = write.as_ref().map(write::Committer::file).transpose()?;
                let mut stream = host.runner.execute(node, Arc::clone(&running)).await?;
                while let Some(batch) = stream.next().await {
                    let batch = batch?.into_parts().0;
                    if let (Some(write), Some(file)) = (&write, &mut file) {
                        write.add(file, &batch)?;
                        continue;
                    }
                    let message = rows_message(0, &batch).map_err(|s| internal(status_text(&s)))?;
                    if !sent {
                        sent = true;
                        // From here on another leader must not run the last stage again.
                        ask(&inbox, |reply| Message::FirstRow { query, reply })
                            .await
                            .map_err(|_| internal("the query ended before its first row"))?;
                    }
                    rows.send_timeout(Ok(message), CLIENT_TIMEOUT)
                        .await
                        .map_err(|e| internal(format!("sending the result: {e}")))?;
                }
                running.error().map_or(Ok(()), Err)?;
                if let (Some(write), Some(file)) = (&write, file) {
                    intent = Some(write.intent(file)?);
                }
                Ok(())
            }
            .await;
            if result.is_err() {
                running.cancel();
            }
            running.finished().await;
            if let (Some(write), Some(intent), Ok(())) = (write, intent, &result) {
                write.settle(intent, false).await;
                return;
            }
            // The rows of a second run may come in another order, so it cannot go on after the rows of the first.
            let lost = exchange.lost().filter(|_| result.is_err() && !sent);
            let error = result.err().map(|e| e.to_string());
            // The leader sends the end or the error, so that a client that has it finds the query ended.
            let _ = inbox.send(Message::RootDone { query, error, lost });
        });
        if let Some(q) = self.queries.get_mut(&query) {
            q.root = Some(RootGuard(context));
        }
        Ok(())
    }

    fn record(&mut self, record: Record) {
        let term = self.term;
        match record {
            Record::Submitted {
                query,
                stages,
                root_inputs,
            } => {
                let tasks: Vec<u32> = stages.iter().map(|s| s.tasks).collect();
                let inputs: Vec<&[u32]> = stages.iter().map(|s| s.inputs.as_slice()).collect();
                emit(
                    "query_submitted",
                    json!({
                        "query": query, "tasks": tasks, "inputs": inputs, "root_inputs": root_inputs, "term": term,
                    }),
                );
            }
            Record::WorkerUp { worker } => {
                let address = self.addresses.get(&worker);
                emit(
                    "worker_up",
                    json!({ "worker": worker, "addr": address, "term": term }),
                );
            }
            Record::WorkerLost { worker } => {
                self.workers.remove(&worker);
                self.incarnations.remove(&worker);
                emit("worker_lost", json!({ "worker": worker, "term": term }));
            }
            Record::StageStarted { query, stage } => emit(
                "stage_started",
                json!({ "query": query, "stage": stage, "term": term }),
            ),
            Record::Rerun {
                query,
                stage,
                stage_attempt,
                maps,
            } => emit(
                "stage_rerun",
                json!({
                    "query": query, "stage": stage, "stage_attempt": stage_attempt, "maps": maps, "term": term,
                }),
            ),
            Record::Group {
                query,
                stages,
                generation,
                pipelined,
            } => emit(
                "stage_group",
                json!({
                    "query": query, "stages": stages, "generation": generation, "pipelined": pipelined, "term": term,
                }),
            ),
            Record::Regroup {
                query,
                stages,
                generation,
                error,
            } => emit(
                "stage_regroup",
                json!({
                    "query": query, "stages": stages, "generation": generation, "error": error, "term": term,
                }),
            ),
            Record::WorkerSlow {
                worker,
                percent,
                reason,
                until,
            } => emit(
                "worker_slow",
                json!({
                    "worker": worker, "percent": percent, "reason": reason, "term": term,
                    "for_seconds": until.saturating_sub(self.start.elapsed()).as_secs_f64(),
                }),
            ),
            Record::Pinned { query, version } => emit(
                "query_pinned",
                json!({ "query": query, "version": version, "term": term }),
            ),
            Record::WorkerBack { worker } => {
                emit("worker_back", json!({ "worker": worker, "term": term }));
            }
            Record::Duplicate {
                key,
                worker,
                from,
                reason,
            } => emit(
                "task_duplicate",
                json!({
                    "query": key.query, "stage": key.stage, "stage_attempt": key.stage_attempt,
                    "partition": key.partition, "attempt": key.attempt, "worker": worker, "from": from,
                    "reason": reason, "term": term,
                }),
            ),
            Record::OutputsMoved {
                query,
                worker,
                stages,
            } => emit(
                "outputs_moved",
                json!({ "query": query, "worker": worker, "stages": stages, "term": term }),
            ),
            Record::TaskDone { key, worker } => self.task_done(key, worker),
            Record::QueryDone { query } => self.query_done(query),
        }
    }

    /// Notes a committed output, for the tasks that read it and for the next leader.
    fn task_done(&mut self, key: TaskKey, worker: u64) {
        let address = self.addresses.get(&worker).cloned().unwrap_or_default();
        let Some(q) = self.queries.get_mut(&key.query) else {
            return;
        };
        let location = MapLocation {
            map: key.partition,
            attempt: key.attempt,
            worker,
            stage_attempt: key.stage_attempt,
        };
        q.place(key.stage, location);
        // An output that came with its worker has no report, so the stage's filters are not used.
        q.count(key.stage, key.partition, Partials::default(), 0);
        let (partials, bytes_read) = q
            .raw
            .remove(&(key.stage, key.partition))
            .unwrap_or_default();
        self.write(journal::Record::Output(journal::OutputRecord {
            query: key.query,
            stage: key.stage,
            stage_attempt: key.stage_attempt,
            map: key.partition,
            attempt: key.attempt,
            worker,
            address,
            partials,
            bytes_read,
        }));
    }

    fn query_done(&mut self, query: u64) {
        let Some(q) = self.queries.remove(&query) else {
            return;
        };
        // After an intent the write goes on, and ends in `end_write`.
        if self.writes.contains_key(&query) {
            return;
        }
        self.drop_files(&q.prepared.key, &q.prepared.submit.into);
        self.write(journal::Record::Ended(query));
        let seconds = q.started.elapsed().as_secs_f64();
        #[expect(clippy::cast_precision_loss, reason = "a rate for people to read")]
        let rate = q.tasks as f64 / seconds.max(1e-9);
        emit(
            "query_done",
            json!({
                "query": query, "key": q.prepared.key, "term": self.term, "error": q.error, "tasks": q.tasks,
                "seconds": seconds, "tasks_per_second": rate, "bytes_read": q.bytes_read,
            }),
        );
        self.ended.push_back((Instant::now(), q.prepared.key));
        let (rows, error) = (q.rows, q.error);
        self.after(move |_| {
            // The queue may be full of rows the client has yet to read.
            tokio::spawn(async move {
                let last = error.map_or_else(|| Ok(end_message(0)), |e| Err(failure(&e)));
                let _ = rows.send_timeout(last, CLIENT_TIMEOUT).await;
            });
        });
    }
}

/// A call to a worker that waits for its turn.
enum Order {
    Call(Envelope),
    /// Encoded when it goes out: what queued behind it for the same stage attempt goes with it.
    Tasks {
        term: u64,
        traceparent: String,
        message: RunTasks,
    },
}

impl Order {
    /// Takes the tasks of `next` if one call can carry both; gives it back if not.
    fn join(&mut self, next: Self) -> Option<Self> {
        match (self, next) {
            (Self::Tasks { message, .. }, Self::Tasks { message: more, .. })
                if message.query == more.query
                    && message.stage == more.stage
                    && message.stage_attempt == more.stage_attempt
                    && message.tasks.len() + more.tasks.len() <= MAX_BATCH =>
            {
                message.tasks.extend(more.tasks);
                None
            }
            (_, next) => Some(next),
        }
    }

    fn envelope(self) -> Envelope {
        match self {
            Self::Call(envelope) => envelope,
            Self::Tasks {
                term,
                traceparent,
                message,
            } => {
                let mut envelope = Envelope::new(Kind::RunTasks, term, &message);
                envelope.traceparent = traceparent;
                envelope
            }
        }
    }
}

/// Sends a worker's calls in order. The first one that fails ends the worker: the leader cannot know what it did.
async fn send_orders(
    worker: u64,
    address: String,
    peers: Arc<Peers>,
    lease: Lease,
    mut queue: mpsc::UnboundedReceiver<Order>,
    inbox: mpsc::UnboundedSender<Message>,
) {
    let mut next = None;
    loop {
        let order = match next.take() {
            Some(order) => Some(order),
            None => queue.recv().await,
        };
        let Some(mut order) = order else { return };
        while next.is_none()
            && let Ok(more) = queue.try_recv()
        {
            next = order.join(more);
        }
        let envelope = order.envelope();
        // Another leader may give orders by now.
        if !lease.holds() {
            return;
        }
        let kind = envelope.kind();
        let sent = match peers.channel(&address) {
            Ok(channel) => call(channel, envelope)
                .await
                .map(|_| ())
                .map_err(|s| status_text(&s)),
            Err(e) => Err(e.to_string()),
        };
        if let Err(error) = sent {
            let error = format!("{kind:?}: {error}");
            let _ = inbox.send(Message::CallFailed { worker, error });
            return;
        }
    }
}
