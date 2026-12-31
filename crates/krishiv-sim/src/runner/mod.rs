// SPDX-License-Identifier: Apache-2.0
//! The simulation runner: one seed, one run, one verdict.
//!
//! A [`Case`] is drawn from a seed. [`run`] first runs its queries in one
//! process and on the cluster without faults, where every row must be right
//! (check `calm`); that run also shows which messages and times faults can
//! hit. Then it runs them again under one to three kinds of fault until the
//! faults end, and once more after them. The checks, by name:
//!
//! - `rows`: a query that returns rows returns the rows of one process.
//! - `error`: a query fails only with an error its faults explain.
//! - `hang`: a query ends within [`QUERY_LIMIT`] of simulated time.
//! - `recovery`: after the faults every query is right again.
//! - `panic`, `simulation`: no host panics, stops, or cannot start.
//!
//! A failure's [`Outcome::files`] hold what is needed to look into it, and
//! `case.json` replays it. The program `krishiv-sim` runs one case per
//! process and `cargo xtask sim` many; both build with `--cfg
//! tokio_unstable`, without which tokio's own random choices do not come
//! from the seed.

mod case;
mod compare;
mod generate;
mod shrink;
mod tables;

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::StreamExt as _;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysNode, PhysicalPlan, WorkerContext};
use krishiv_exec::{
    ExecConfig, QueryContext, QueryId, QueryRunner, Scheduler, TokioClock, TokioExecutor,
    WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use object_store::ObjectStore;
use serde::Serialize;
use turmoil::net::TcpStream;

pub use case::{Case, Draw, Faults, Query, SCENARIOS};
pub use compare::{Compare, Limit, Same};
pub use generate::{Node, NodeKind, Tree};
pub use shrink::shrink;

use crate::messages::{Effect, Kind, MessageRule, Messages};
use crate::store::{FlakyStore, Op};
use crate::{
    ClusterConfig, Coordinator, FaultPlan, HostSetup, SimConfig, WORKER_PORT, What, internal,
    simulate_watched,
};
use case::{Calm, FNV, draw_faults, fnv};
use tables::{Data, Setup, Tables};

type Result<T> = std::result::Result<T, KrishivError>;

/// How long a host waits for another's answer.
const REPLY_LIMIT: Duration = Duration::from_secs(10);

/// The simulated time a query may take, faults included.
pub const QUERY_LIMIT: Duration = Duration::from_secs(120);

/// The simulated time a whole run may take.
const RUN_LIMIT: Duration = Duration::from_secs(3600);

/// The pause between the last fault and the recovery check.
const GRACE: Duration = Duration::from_secs(5);

/// How often the queries run while faults happen, at most.
const ROUNDS: u32 = 3;

/// A check that failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Failure {
    /// The check's name (see the module docs).
    pub check: String,
    /// What it saw.
    pub message: String,
}

/// The verdict on a case, printed as one JSON line.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Report {
    /// The scenario.
    pub scenario: String,
    /// The seed.
    pub seed: u64,
    /// No check failed.
    pub ok: bool,
    /// The first check that failed.
    pub failure: Option<Failure>,
    /// A hash over the traces, message logs, histories and rows of both
    /// runs: the same for every run of the same case and build.
    pub digest: String,
    /// Query executions while faults happened, and how many of them failed
    /// with an error the faults explain.
    pub queries: u64,
    /// See `queries`.
    pub errors: u64,
    /// The queries per way of comparing their rows ([`Compare::class`]).
    pub classes: BTreeMap<String, u64>,
    /// The exchanges in each query's plan.
    pub exchanges: Vec<u64>,
    /// The faults, a line each.
    pub faults: Vec<String>,
    /// Messages and store requests a fault was applied to.
    pub applied: u64,
    /// Requests the workers got, per kind.
    pub messages: BTreeMap<String, u64>,
    /// The simulated milliseconds of both runs.
    pub simulated_ms: u64,
}

/// A case's verdict and what a failure is looked into with.
#[derive(Debug, Clone)]
pub struct Outcome {
    /// The verdict.
    pub report: Report,
    /// The case, with the faults that were drawn.
    pub case: Case,
    /// File names and contents: the case and the report as JSON, the traces
    /// and histories, and the rows expected and found.
    pub files: Vec<(String, String)>,
}

/// Whether tokio takes its own random choices from the seed in this build.
#[must_use]
pub const fn is_repeatable() -> bool {
    cfg!(tokio_unstable)
}

/// Runs `case` and checks it.
///
/// # Errors
/// A case that cannot run at all: its data missing, a query that does not
/// plan. What goes wrong in the cluster is in the [`Outcome`].
pub fn run(mut case: Case) -> Result<Outcome> {
    let odd = (generate::ODD.to_owned(), tables::odd()?);
    let data = futures::executor::block_on(Data::tpch(vec![odd]))?;
    let calm = pass(&case, None, &data, &Arc::default())?;
    let mut passes = vec![("calm", calm)];
    if let Some((_, calm)) = passes.first()
        && calm.seen.failed.is_none()
    {
        let faults = match case.faults.take() {
            Some(faults) => faults,
            None => draw_faults(&case, &calm.calm()),
        };
        let rows = Arc::clone(&calm.seen.expected);
        let faulty = pass(&case, Some(&faults), &data, &rows)?;
        case.faults = Some(faults);
        passes.push(("faults", faulty));
    }
    Ok(verdict(case, &passes))
}

fn verdict(case: Case, passes: &[(&str, Pass)]) -> Outcome {
    let mut report = Report {
        scenario: case.scenario.clone(),
        seed: case.seed,
        faults: case
            .faults
            .as_ref()
            .map(Faults::describe)
            .unwrap_or_default(),
        ..Report::default()
    };
    let (mut digest, mut files) = (FNV, Vec::new());
    for q in &case.queries {
        *report
            .classes
            .entry(q.compare.class().to_owned())
            .or_default() += 1;
    }
    for (name, p) in passes {
        report.exchanges.clone_from(&p.seen.exchanges);
        let parts = [
            ("trace", &p.trace),
            ("messages", &p.log),
            ("store", &p.store_log),
            ("history", &p.seen.history),
        ];
        for (part, lines) in parts {
            let mut text = lines.join("\n");
            text.push('\n');
            digest = fnv(digest, text.as_bytes());
            files.push((format!("{name}-{part}.txt"), text));
        }
        for (kind, n) in &p.requests {
            *report.messages.entry(format!("{kind:?}")).or_default() += n;
        }
        report.simulated_ms += p.seen.end_ms;
        if *name == "faults" {
            (report.queries, report.errors) = (p.seen.queries, p.seen.errors);
            report.applied = p.applied;
        }
        if let Some(failed) = &p.seen.failed {
            report.failure = Some(failed.failure.clone());
            if let Some((want, got)) = &failed.rows {
                files.push(("expected.txt".to_owned(), want.join("\n") + "\n"));
                files.push(("actual.txt".to_owned(), got.join("\n") + "\n"));
            }
        }
    }
    report.ok = report.failure.is_none();
    report.digest = format!("{digest:016x}");
    for (name, json) in [
        ("case.json", serde_json::to_string_pretty(&case)),
        ("result.json", serde_json::to_string_pretty(&report)),
    ] {
        // Neither holds a map with keys JSON cannot have.
        let text = json.unwrap_or_else(|e| format!("not JSON: {e}"));
        files.push((name.to_owned(), text + "\n"));
    }
    Outcome {
        report,
        case,
        files,
    }
}

/// A failed check, and the rows expected and found if it compared some.
#[derive(Debug, Clone)]
struct Failed {
    failure: Failure,
    rows: Option<(Vec<String>, Vec<String>)>,
}

/// What the client saw. It lives outside the simulation, so a run that
/// breaks off leaves it.
#[derive(Debug, Clone, Default)]
struct Seen {
    /// The rows of one process, per query (without its limit).
    expected: Arc<[Vec<String>]>,
    /// A line per query start and end, with the simulated microseconds.
    history: Vec<String>,
    /// The exchanges in each plan.
    exchanges: Vec<u64>,
    queries: u64,
    errors: u64,
    failed: Option<Failed>,
    /// When the first query started and the last one ended.
    from_ms: u64,
    to_ms: u64,
    end_ms: u64,
    /// The store's reads before the first query.
    reads: u64,
}

/// One simulated run of a case.
struct Pass {
    seen: Seen,
    trace: Vec<String>,
    log: Vec<String>,
    store_log: Vec<String>,
    requests: BTreeMap<Kind, u64>,
    applied: u64,
    /// The store's reads.
    reads: u64,
}

impl Pass {
    fn calm(&self) -> Calm {
        Calm {
            requests: self.requests.clone(),
            from_ms: self.seen.from_ms,
            to_ms: self.seen.to_ms,
            reads: (self.seen.reads, self.reads),
        }
    }
}

#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Seen>>);

impl Shared {
    fn with<T>(&self, f: impl FnOnce(&mut Seen) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn note(&self, line: &str) {
        let at = now().as_micros();
        self.with(|s| s.history.push(format!("{at} {line}")));
    }

    /// Records the failure of `check`; the first one counts.
    fn fail(&self, check: &str, message: String, rows: Option<(Vec<String>, Vec<String>)>) {
        self.note(&format!("check {check} failed: {message}"));
        let failure = Failure {
            check: check.to_owned(),
            message,
        };
        self.with(|s| {
            s.failed.get_or_insert(Failed { failure, rows });
        });
    }

    fn failed(&self) -> bool {
        self.with(|s| s.failed.is_some())
    }
}

/// The exchanges in `plan`.
fn exchanges_of(plan: &PhysicalPlan) -> u64 {
    let mut left: Vec<&PhysNode> = plan.roots().collect();
    let mut found = 0;
    while let Some(node) = left.pop() {
        found += u64::from(matches!(node, PhysNode::Exchange(_)));
        left.extend(node.children());
    }
    found
}

/// The simulated time since the run's start (zero after it).
fn now() -> Duration {
    turmoil::sim_elapsed().unwrap_or_default()
}

fn now_ms() -> u64 {
    u64::try_from(now().as_millis()).unwrap_or(u64::MAX)
}

/// Runs `case` on a cluster under `faults` (`None`: the run without any,
/// which also finds the expected rows).
fn pass(
    case: &Case,
    faults: Option<&Faults>,
    data: &Data,
    expected: &Arc<[Vec<String>]>,
) -> Result<Pass> {
    let quiet = Faults::default();
    let f = faults.unwrap_or(&quiet);
    let mut rules = f.messages.clone();
    if let (Some(effect), Some(_)) = (case.broken, faults) {
        let kind = Kind::Fetch;
        let (from, to) = (0, u64::MAX);
        rules.insert(
            0,
            MessageRule {
                kind,
                from,
                to,
                effect,
            },
        );
    }
    let messages = Messages::new(&rules, Duration::from_millis(f.until_ms));
    let store = FlakyStore::new(Arc::clone(&data.store), case.seed, f.store.clone());
    // Hosts open their tables without faults.
    store.switch(false);
    let store = Arc::new(store);
    let setup: Arc<dyn HostSetup> = Arc::new(Setup {
        data: data.through(Arc::clone(&store) as Arc<dyn ObjectStore>),
        conf: case.conf.clone(),
    });
    let config = ClusterConfig {
        sim: SimConfig::with_seed(case.seed),
        workers: case.workers,
        partitions: case.partitions,
        slots: case.slots,
        fault: f.killed,
    };
    let plan = FaultPlan {
        events: f.events.clone(),
        reply_timeout: REPLY_LIMIT,
        run_limit: RUN_LIMIT,
    };
    plan.check(
        &(0..case.workers)
            .map(|i| format!("worker-{i}"))
            .collect::<Vec<_>>(),
        &[crate::COORDINATOR],
    )?;
    let shared = Shared::default();
    shared.with(|s| s.expected = Arc::clone(expected));
    let client = Client {
        case: case.clone(),
        data: data.clone(),
        faults: faults.cloned(),
        store: Arc::clone(&store),
        shared: shared.clone(),
        next: Arc::default(),
    };
    let watched = catch_unwind(AssertUnwindSafe(|| {
        simulate_watched(config, &plan, &setup, &messages, move |coordinator, _| {
            client.run(coordinator)
        })
    }));
    let trace = match watched {
        Err(payload) => {
            shared.fail("panic", text_of(payload.as_ref()), None);
            Vec::new()
        }
        Ok(watched) => {
            let w = watched?;
            if let Err(e) = w.outcome {
                shared.fail("simulation", e.message().to_string(), None);
            } else if !w.missed.is_empty() && !shared.failed() {
                let message = format!("faults that never happened: {:?}", w.missed);
                shared.fail("simulation", message, None);
            }
            w.trace
        }
    };
    let store_log = store.log();
    let kinds = [Kind::Run, Kind::Fetch, Kind::Release, Kind::Other];
    Ok(Pass {
        seen: shared.with(|s| s.clone()),
        trace,
        applied: messages.applied() + store_log.len() as u64,
        log: messages.log(),
        store_log,
        requests: kinds.map(|k| (k, messages.count(k))).into(),
        reads: store.requests(Op::Get),
    })
}

/// A panic's message.
fn text_of(payload: &(dyn std::any::Any + Send)) -> String {
    let text = payload.downcast_ref::<String>().cloned();
    text.or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_else(|| "a panic without a message".to_owned())
}

/// The client that submits a case's queries and checks their answers.
struct Client {
    case: Case,
    data: Data,
    faults: Option<Faults>,
    store: Arc<FlakyStore>,
    shared: Shared,
    /// The last query id given out.
    next: Arc<std::sync::atomic::AtomicU64>,
}

/// How a query ended.
enum End {
    Rows(Vec<String>),
    Error(String),
    Hang,
}

impl Client {
    async fn run(self, coordinator: Coordinator) -> Result<()> {
        let tables = Tables::open(&self.data, &self.case.conf).await?;
        coordinator.deal_scans(tables.dealer(self.case.split_bytes));
        let worker = tables.worker();
        let mut plans = Vec::new();
        for q in &self.case.queries {
            let plan = tables.plan(&q.sql, self.case.seed).await.map_err(|e| {
                internal(format!("query {} does not plan: {}", q.name, e.message()))
            })?;
            plans.push(plan);
        }
        let exchanges = plans.iter().map(exchanges_of).collect();
        self.shared.with(|s| s.exchanges = exchanges);
        if self.faults.is_none() {
            let plain = QueryRunner::new(TokioExecutor::deterministic(self.case.slots)?);
            let mut expected = Vec::new();
            for (q, plan) in self.case.queries.iter().zip(&plans) {
                // A limit that may keep several rows is checked against all.
                let all = match &q.compare.limit {
                    Some(limit) => Some(tables.plan(&limit.all, self.case.seed).await?),
                    None => None,
                };
                let plan = all.as_ref().unwrap_or(plan);
                match self.answer(&plain, plan, &worker).await {
                    End::Rows(rows) => expected.push(rows),
                    End::Error(e) => {
                        return Err(internal(format!("query {} in one process: {e}", q.name)));
                    }
                    End::Hang => {
                        return Err(internal(format!("query {} in one process hangs", q.name)));
                    }
                }
            }
            self.shared.with(|s| s.expected = expected.into());
        }
        self.ready().await?;
        let reads = self.store.requests(Op::Get);
        self.shared
            .with(|s| (s.from_ms, s.reads) = (now_ms(), reads));
        let run = Run {
            client: &self,
            coordinator: &coordinator,
            plans: &plans,
            worker: &worker,
        };
        if let Some(faults) = &self.faults {
            self.store.switch(true);
            for i in 1..=ROUNDS {
                run.round(&format!("round {i}"), Some(faults)).await;
                if self.shared.failed() || now_ms() >= faults.until_ms {
                    break;
                }
            }
            if !self.shared.failed() {
                let left = faults.until_ms.saturating_sub(now_ms());
                tokio::time::sleep(Duration::from_millis(left)).await;
                self.store.switch(false);
                self.shared.note("faults are over");
                tokio::time::sleep(GRACE).await;
                match self.ready().await {
                    Ok(()) => run.round("recovery", None).await,
                    Err(e) => self.shared.fail("recovery", e.message().to_string(), None),
                }
            }
        } else {
            run.round("calm", None).await;
        }
        self.shared.with(|s| s.end_ms = now_ms());
        Ok(())
    }

    /// Waits until every worker takes connections.
    async fn ready(&self) -> Result<()> {
        for i in 0..self.case.workers {
            let host = format!("worker-{i}");
            let connect = async {
                while TcpStream::connect((host.as_str(), WORKER_PORT))
                    .await
                    .is_err()
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(60), connect)
                .await
                .map_err(|_| internal(format!("{host} takes no connection for 60 s")))?;
        }
        Ok(())
    }

    /// Runs `plan` through `scheduler`.
    async fn answer(
        &self,
        scheduler: &dyn Scheduler,
        plan: &PhysicalPlan,
        worker: &WorkerContext,
    ) -> End {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let pool: Arc<dyn MemoryPool> =
            TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
        let config = ExecConfig {
            seed: Some(self.case.seed),
            ..ExecConfig::default()
        };
        let query = QueryContext::new(
            QueryId(id),
            WorkloadClass::Interactive,
            config,
            pool.child(&format!("q{id}"), None),
        );
        let work = async {
            let mut stream = scheduler
                .submit(plan.clone(), worker.clone(), Arc::clone(&query))
                .await?;
            let mut rows = Vec::new();
            while let Some(batch) = stream.next().await {
                let (batch, _) = batch?.into_parts();
                compare::append_rows(&batch, &mut rows)?;
            }
            drop(stream);
            query.finished().await;
            Ok::<_, KrishivError>(rows)
        };
        match tokio::time::timeout(QUERY_LIMIT, Box::pin(work)).await {
            Ok(Ok(rows)) => End::Rows(rows),
            Ok(Err(e)) => End::Error(e.message().to_string()),
            Err(_) => End::Hang,
        }
    }
}

/// The parts of a client that every round uses.
struct Run<'a> {
    client: &'a Client,
    coordinator: &'a Coordinator,
    plans: &'a [PhysicalPlan],
    worker: &'a WorkerContext,
}

impl Run<'_> {
    /// Runs every query once, some at the same time, and checks each.
    /// `faults` are those that may explain an error.
    async fn round(&self, name: &str, faults: Option<&Faults>) {
        let jobs = self.client.case.jobs.max(1);
        futures::stream::iter(0..self.plans.len())
            .for_each_concurrent(jobs, |i| Box::pin(self.one(name, i, faults)))
            .await;
        self.client.shared.with(|s| s.to_ms = now_ms());
    }

    async fn one(&self, round: &str, i: usize, faults: Option<&Faults>) {
        let shared = &self.client.shared;
        let (Some(query), Some(plan)) = (self.client.case.queries.get(i), self.plans.get(i)) else {
            return;
        };
        if shared.failed() {
            return;
        }
        let name = format!("{round} {}", query.name);
        shared.note(&format!("{name}: starts"));
        let end = self
            .client
            .answer(self.coordinator, plan, self.worker)
            .await;
        // Without faults to explain it, everything but right rows is the
        // failure of that phase.
        let check = |own: &'static str| match (faults, round) {
            (Some(_), _) => own,
            (None, "recovery") => "recovery",
            (None, _) => "calm",
        };
        if faults.is_some() {
            shared.with(|s| s.queries += 1);
        }
        match end {
            End::Rows(got) => {
                let hash = got
                    .iter()
                    .fold(FNV, |h, r| fnv(fnv(h, r.as_bytes()), b"\n"));
                shared.note(&format!("{name}: {} rows, hash {hash:016x}", got.len()));
                let expected = shared.with(|s| Arc::clone(&s.expected));
                let want = expected.get(i).cloned().unwrap_or_default();
                if let Some(difference) = query.compare.differ(&want, &got) {
                    let message = format!("{name}: {difference}");
                    shared.fail(check("rows"), message, Some((want, got)));
                }
            }
            End::Error(e) => {
                shared.note(&format!("{name}: error: {e}"));
                if faults.is_some_and(|f| explains(f, &e)) {
                    shared.with(|s| s.errors += 1);
                } else {
                    shared.fail(check("error"), format!("{name}: {e}"), None);
                }
            }
            End::Hang => {
                let message = format!("{name}: no answer within {QUERY_LIMIT:?} simulated");
                shared.fail(check("hang"), message, None);
            }
        }
    }
}

/// Whether `faults` can lead to `error`. A killed map task is rerun, and a
/// second copy of a request is no reason to fail.
fn explains(faults: &Faults, error: &str) -> bool {
    let has = |texts: &[&str]| texts.iter().any(|t| error.contains(t));
    let crash = faults
        .events
        .iter()
        .any(|(_, w)| matches!(w, What::Crash(_)));
    let network = !faults.events.is_empty()
        || faults.messages.iter().any(|m| {
            matches!(
                m.effect,
                Effect::LoseRequest | Effect::LoseAnswer | Effect::Hold(_) | Effect::HoldAnswer(_)
            )
        });
    (network && has(&["simulated network: ", "connect to ", "no answer within "]))
        || (crash && has(&["holds no map output here", "has no committed output"]))
        || (!faults.store.is_empty() && has(&["service unavailable (transient)"]))
}
