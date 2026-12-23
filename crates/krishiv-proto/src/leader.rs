// SPDX-License-Identifier: Apache-2.0
//! The leader process: takes queries, cuts them into stages, hands their tasks to workers and runs the last stage
//! itself.
//!
//! One task, [`Leader::run`], owns all state and takes [`Message`]s in order. What happens next is decided by
//! [`Sched`]; this module turns its actions into calls and its records into events. Each worker has its own ordered
//! queue of outgoing calls, so a slow worker delays only itself.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_exec::exchange::Exchange;
use krishiv_exec::physical::{
    PhysicalPlan, TaskSpec, exchange_schemas, instantiate_task, planned_exchange_schemas,
};
use krishiv_exec::{ExecConfig, QueryContext};
use krishiv_scheduler::{Partials, fragment, merge_partials, stage_tasks};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use crate::events::emit;
use crate::flight::{
    Outputs, Peers, RowSender, RowSource, RowTicket, TaskExchange, end_message, rows_message,
    serve, status_text,
};
use crate::messages::{
    CancelTasks, Envelope, Heartbeat, HeartbeatReply, Kind, Locations, LostOutput, MapLocation,
    Node, Peer, Register, Registered, ReleaseQuery, RunStage, RunTasks, Submit, Submitted, Task,
    TaskReport, TaskReports, call,
};
use crate::sched::{Action, Event, Failure, Lost, Record, Sched, StageSpec, TaskKey};
use crate::session::{Host, HostArgs};
use crate::task::{decode_partials, decode_task, encode_task};
use crate::{Result, internal};

/// How often the leader looks for workers and clients that went away.
const TICK: Duration = Duration::from_millis(250);

/// How long a client may take to read one batch of its result.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the unread end of a result is kept after its query.
const RESULT_KEPT: Duration = Duration::from_secs(60);

/// Result batches waiting for the client.
const RESULT_QUEUE: usize = 8;

/// The longest error text in a status: it travels in the HTTP/2 trailers.
const MAX_ERROR: usize = 2_000;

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
    /// The leader's term; workers refuse calls of a lower one than they have seen.
    #[arg(long, env = "KRISHIV_PROTO_TERM", default_value_t = 1)]
    pub term: u64,
}

/// Runs a leader until `stop` resolves.
///
/// # Errors
/// The tables, the directory or the address cannot be used.
pub async fn run(args: LeaderArgs, stop: impl Future<Output = ()>) -> Result<()> {
    let host = Arc::new(Host::open(&args.host).await?);
    let listener = TcpListener::bind(args.listen)
        .await
        .map_err(|e| internal(format!("listening on {}: {e}", args.listen)))?;
    let address = listener
        .local_addr()
        .map_err(|e| internal(format!("the listening address: {e}")))?;
    let (inbox, messages) = mpsc::unbounded_channel();
    let results = Arc::new(Results::default());
    let leader = Leader {
        host: Arc::clone(&host),
        term: args.term,
        start: Instant::now(),
        sched: Sched::default(),
        workers: HashMap::new(),
        addresses: HashMap::new(),
        incarnations: HashMap::new(),
        queries: HashMap::new(),
        keys: HashMap::new(),
        results: Arc::clone(&results),
        ended: VecDeque::new(),
        peers: Arc::new(Peers::new(Handle::current())),
        inbox: inbox.clone(),
        ids: 0,
    };
    emit(
        "listening",
        json!({ "addr": address.to_string(), "mode": "coordinator", "term": args.term }),
    );
    let control = Control { host, args, inbox };
    tokio::select! {
        served = serve(listener, control, results, stop) => served,
        () = leader.run(messages) => Ok(()),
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
    Register(Register, oneshot::Sender<u64>),
    Heartbeat(Heartbeat, oneshot::Sender<bool>),
    Reports(TaskReports, oneshot::Sender<()>),
    Submit(Box<Prepared>, oneshot::Sender<u64>),
    /// A call to this worker failed.
    CallFailed {
        worker: u64,
        error: String,
    },
    /// The last stage ended, well or not.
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
    traceparent: String,
    settings: ExecConfig,
    maps: Vec<MapStage>,
    root: RootStage,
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
    let schemas = match planned_exchange_schemas(plan) {
        Some(schemas) => schemas,
        None => exchange_schemas(plan, &host.worker)?,
    };
    let mut stages = fragment(plan, &schemas)?;
    let dealer = host.session.dealer(args.max_partition_bytes);
    let mut tasks = stage_tasks(&stages, args.partitions, Some(&dealer))?;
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
        key: submit.key,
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
    })
}

/// The calls of workers and clients.
struct Control {
    host: Arc<Host>,
    args: LeaderArgs,
    inbox: mpsc::UnboundedSender<Message>,
}

impl Control {
    async fn ask<T>(
        &self,
        message: impl FnOnce(oneshot::Sender<T>) -> Message,
    ) -> std::result::Result<T, Status> {
        let (tx, rx) = oneshot::channel();
        let gone = || Status::unavailable("the leader is stopping");
        self.inbox.send(message(tx)).map_err(|_| gone())?;
        rx.await.map_err(|_| gone())
    }

    /// Reads the plan a client left in the shared directory and prepares it.
    async fn read(&self, submit: Submit, traceparent: String) -> Result<Prepared> {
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
        let path = self.args.shared.join(location);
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
        prepare(&self.host, &self.args, submit, &plan, traceparent)
    }
}

#[tonic::async_trait]
impl Node for Control {
    async fn call(
        &self,
        request: Request<Envelope>,
    ) -> std::result::Result<Response<Envelope>, Status> {
        let envelope = request.into_inner();
        // A worker that starts knows no term yet, so only the protocol and the features count here.
        envelope.check(0)?;
        let term = self.args.term;
        let reply = match envelope.kind() {
            Kind::Register => {
                let message: Register = envelope.open()?;
                let worker = self.ask(|tx| Message::Register(message, tx)).await?;
                Envelope::new(Kind::Register, term, &Registered { worker })
            }
            Kind::Heartbeat => {
                let message: Heartbeat = envelope.open()?;
                let known = self.ask(|tx| Message::Heartbeat(message, tx)).await?;
                Envelope::new(Kind::Heartbeat, term, &HeartbeatReply { known })
            }
            Kind::TaskReports => {
                let message: TaskReports = envelope.open()?;
                self.ask(|tx| Message::Reports(message, tx)).await?;
                Envelope::ack(term)
            }
            Kind::Submit => {
                let message: Submit = envelope.open()?;
                let prepared = self
                    .read(message, envelope.traceparent.clone())
                    .await
                    .map_err(|e| {
                        Status::invalid_argument(
                            e.to_string().chars().take(MAX_ERROR).collect::<String>(),
                        )
                    })?;
                let query = self
                    .ask(|tx| Message::Submit(Box::new(prepared), tx))
                    .await?;
                Envelope::new(Kind::Submit, term, &Submitted { query })
            }
            other => {
                return Err(Status::unimplemented(format!(
                    "a leader does not take {other:?}"
                )));
            }
        };
        Ok(Response::new(reply))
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
    /// The filter partials of each stage's finished partitions.
    partials: BTreeMap<u32, BTreeMap<u32, Partials>>,
    /// The merged filters, for the stages to come.
    filters: TaskSpec,
    rows: RowSender,
    /// Set while the last stage runs.
    root: Option<Arc<QueryContext>>,
    error: Option<String>,
    tasks: u64,
    bytes_read: u64,
    /// The stages and partitions whose reads are in `bytes_read`: one that runs again does not count twice.
    counted: HashSet<(u32, u32)>,
}

impl Query {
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

/// The state of the leader.
struct Leader {
    host: Arc<Host>,
    term: u64,
    start: Instant,
    sched: Sched,
    /// The outgoing calls of each live worker.
    workers: HashMap<u64, mpsc::UnboundedSender<Envelope>>,
    /// The address of every worker that ever registered.
    addresses: HashMap<u64, String>,
    /// The incarnation of each live worker. A worker makes a new one each time it registers.
    incarnations: HashMap<u64, u64>,
    queries: HashMap<u64, Query>,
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
    async fn run(mut self, mut messages: mpsc::UnboundedReceiver<Message>) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                message = messages.recv() => match message {
                    Some(message) => self.take(message),
                    None => return,
                },
                _ = tick.tick() => self.tick(),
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
                },
                reply,
            ) => {
                let known = self.incarnations.get(&worker) == Some(&incarnation)
                    && self.sched.knows(worker);
                if known {
                    self.step(Event::Heartbeat { worker });
                }
                let _ = reply.send(known);
            }
            Message::Reports(message, reply) => {
                // A lost worker's reports are dropped: its tasks run elsewhere.
                if let Some(worker) = self.worker_of(message.incarnation) {
                    for report in message.reports {
                        self.report(worker, report);
                    }
                }
                let _ = reply.send(());
            }
            Message::Submit(prepared, reply) => {
                let _ = reply.send(self.submit(*prepared));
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
        let abandoned: Vec<u64> = self
            .queries
            .iter()
            .filter(|(_, q)| q.rows.is_closed())
            .map(|(id, _)| *id)
            .collect();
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

    fn register(&mut self, register: Register) -> u64 {
        // The worker did not get the first answer.
        if let Some(worker) = self.worker_of(register.incarnation) {
            return worker;
        }
        // A worker process that restarted on its port has none of what the old one held.
        let old: Vec<u64> = self
            .workers
            .keys()
            .copied()
            .filter(|id| self.addresses.get(id) == Some(&register.address))
            .collect();
        for worker in old {
            self.step(Event::WorkerLost { worker });
        }
        let worker = self.id();
        let (orders, queue) = mpsc::unbounded_channel();
        tokio::spawn(send_orders(
            worker,
            register.address.clone(),
            Arc::clone(&self.peers),
            queue,
            self.inbox.clone(),
        ));
        self.workers.insert(worker, orders);
        self.addresses.insert(worker, register.address);
        self.incarnations.insert(worker, register.incarnation);
        self.step(Event::WorkerUp {
            worker,
            slots: register.slots,
        });
        worker
    }

    fn submit(&mut self, prepared: Prepared) -> u64 {
        if let Some(query) = self.keys.get(&prepared.key) {
            return *query;
        }
        let query = self.id();
        self.keys.insert(prepared.key.clone(), query);
        let (rows, receiver) = mpsc::channel(RESULT_QUEUE);
        lock(&self.results.0).insert(prepared.key.clone(), receiver);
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
            })
            .collect();
        let root_inputs = writers(&prepared.root.inputs);
        self.queries.insert(
            query,
            Query {
                prepared,
                started: Instant::now(),
                outputs: BTreeMap::new(),
                partials: BTreeMap::new(),
                filters: TaskSpec::whole(),
                rows,
                root: None,
                error: None,
                tasks: 0,
                bytes_read: 0,
                counted: HashSet::new(),
            },
        );
        self.step(Event::Submit {
            query,
            stages,
            root_inputs,
        });
        query
    }

    fn report(&mut self, worker: u64, report: TaskReport) {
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
                    // Every attempt of a task computes the same partials and reads the same
                    // files, so the first report counts and a late one does not.
                    if let Some(q) = self.queries.get_mut(&key.query)
                        && q.counted.insert((key.stage, key.partition))
                    {
                        q.bytes_read = q.bytes_read.saturating_add(report.bytes_read);
                        q.partials
                            .entry(key.stage)
                            .or_default()
                            .insert(key.partition, partials);
                    }
                    report.committed
                })
                .map_err(|e| Failure::Task(e.to_string()))
        } else {
            let lost = report.lost.and_then(|lost| self.lost(key.query, lost));
            Err(lost.map_or(Failure::Task(report.error), Failure::Lost))
        };
        self.step(Event::Report {
            worker,
            key,
            outcome,
        });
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
            } => self.run_stage(worker, query, stage, stage_attempt)?,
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
                    q.filters
                        .filters
                        .extend(merge_partials(&map.plan, &partials));
                }
            }
            Action::RootReady { query } => self.run_root(query)?,
            Action::Failed { query, error } => {
                if let Some(q) = self.queries.get_mut(&query) {
                    q.error.get_or_insert(error);
                }
            }
            Action::Cancel { worker, query } => {
                self.order(worker, query, Kind::CancelTasks, &CancelTasks { query });
            }
            Action::Release { worker, query } => {
                self.order(worker, query, Kind::ReleaseQuery, &ReleaseQuery { query });
            }
            Action::Record(record) => self.record(record),
        }
        Ok(())
    }

    /// Queues a call to a worker; one to a lost worker is dropped.
    fn order(&self, worker: u64, query: u64, kind: Kind, body: &impl prost::Message) {
        if let Some(orders) = self.workers.get(&worker) {
            let mut envelope = Envelope::new(kind, self.term, body);
            if let Some(q) = self.queries.get(&query) {
                envelope.traceparent.clone_from(&q.prepared.traceparent);
            }
            let _ = orders.send(envelope);
        }
    }

    /// The addresses of the workers named in `locations`.
    fn peers_of(&self, locations: &[Locations]) -> Vec<Peer> {
        let mut workers: Vec<u64> = locations
            .iter()
            .flat_map(|l| l.maps.iter().map(|m| m.worker))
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

    fn run_stage(&self, worker: u64, query: u64, stage: u32, stage_attempt: u32) -> Result<()> {
        let Some(q) = self.queries.get(&query) else {
            return Ok(());
        };
        let map = q
            .prepared
            .maps
            .get(stage as usize)
            .ok_or_else(|| internal(format!("query {query} has no stage {stage}")))?;
        let locations = q.locations(&map.inputs);
        let message = RunStage {
            query,
            stage,
            stage_attempt,
            plan: map.encoded.clone(),
            settings: encode_task(&q.filters, &q.prepared.settings)?,
            peers: self.peers_of(&locations),
            locations,
        };
        self.order(worker, query, Kind::RunStage, &message);
        Ok(())
    }

    fn run_tasks(&self, worker: u64, keys: &[TaskKey]) {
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
            self.order(worker, query, Kind::RunTasks, &message);
        }
    }

    /// Starts the last stage on this process.
    fn run_root(&mut self, query: u64) -> Result<()> {
        let Some(q) = self.queries.get(&query) else {
            return Ok(());
        };
        let locations = q.locations(&q.prepared.root.inputs);
        let outputs = Arc::new(Outputs::new(&locations, &self.peers_of(&locations))?);
        let exchange = Arc::new(TaskExchange::new(
            None,
            query,
            outputs,
            Arc::clone(&self.peers),
        ));
        let worker = self
            .host
            .worker
            .clone()
            .with_exchange(Arc::clone(&exchange) as Arc<dyn Exchange>);
        let mut task = q.prepared.root.task.clone();
        task.filters.clone_from(&q.filters.filters);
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
            let result = async {
                let mut stream = host.runner.execute(node, Arc::clone(&running)).await?;
                while let Some(batch) = stream.next().await {
                    let message = rows_message(0, &batch?.into_parts().0)
                        .map_err(|s| internal(status_text(&s)))?;
                    sent = true;
                    rows.send_timeout(Ok(message), CLIENT_TIMEOUT)
                        .await
                        .map_err(|e| internal(format!("sending the result: {e}")))?;
                }
                running.error().map_or(Ok(()), Err)
            }
            .await;
            if result.is_err() {
                running.cancel();
            }
            running.finished().await;
            // The rows of a second run may come in another order, so it cannot go on after the rows of the first.
            let lost = exchange.lost().filter(|_| result.is_err() && !sent);
            let error = result.err().map(|e| e.to_string());
            // The leader sends the end or the error, so that a client that has it finds the query ended.
            let _ = inbox.send(Message::RootDone { query, error, lost });
        });
        if let Some(q) = self.queries.get_mut(&query) {
            q.root = Some(context);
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
            Record::TaskDone { key, worker } => {
                if let Some(q) = self.queries.get_mut(&key.query)
                    && let Some(map) = q.prepared.maps.get(key.stage as usize)
                {
                    q.tasks += 1;
                    let output = q.outputs.entry(map.exchange).or_default();
                    output.exchange = map.exchange;
                    let location = MapLocation {
                        map: key.partition,
                        attempt: key.attempt,
                        worker,
                        stage_attempt: key.stage_attempt,
                    };
                    // An output that was made again takes the place of the lost one.
                    match output.maps.iter_mut().find(|m| m.map == key.partition) {
                        Some(old) => *old = location,
                        None => output.maps.push(location),
                    }
                }
            }
            Record::QueryDone { query } => self.query_done(query),
        }
    }

    fn query_done(&mut self, query: u64) {
        let Some(q) = self.queries.remove(&query) else {
            return;
        };
        if let Some(root) = &q.root {
            root.cancel();
        }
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
        // The queue may be full of rows the client has yet to read.
        tokio::spawn(async move {
            let last = error.map_or_else(|| Ok(end_message(0)), |e| Err(failure(&e)));
            let _ = rows.send_timeout(last, CLIENT_TIMEOUT).await;
        });
    }
}

/// Sends a worker's calls in order. The first one that fails ends the worker: the leader cannot know what it did.
async fn send_orders(
    worker: u64,
    address: String,
    peers: Arc<Peers>,
    mut queue: mpsc::UnboundedReceiver<Envelope>,
    inbox: mpsc::UnboundedSender<Message>,
) {
    while let Some(envelope) = queue.recv().await {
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
