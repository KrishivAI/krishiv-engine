// SPDX-License-Identifier: Apache-2.0
//! Deterministic simulation testing (DST, ADR 0029): a cluster of simulated
//! workers on turmoil in one process (design P2-T176 unit 2).
//!
//! [`simulate`] builds a turmoil world from a seed: one host per worker,
//! each with its own deterministic executor, memory pool, exchange and
//! worker context ([`worker::serve`]), and a coordinator client that gets a
//! [`Coordinator`] (a `krishiv_exec::Scheduler`) and its own worker context.
//! Hosts share nothing but what [`HostSetup`] shares (the object store) and
//! simulated TCP: fragments travel as `krishiv.plan.v1` bytes with task
//! descriptors ([`task`]), map outputs as Arrow IPC frames ([`wire`]).
//!
//! Faults (P5-T024): [`simulate_with`] crashes hosts and cuts links by a
//! [`FaultPlan`], [`simulate_leaders`] runs the coordinator on hosts that
//! can crash, [`store::FlakyStore`] fails object-store requests, and
//! [`clock::Skew`] sets a host's clocks off.
#![forbid(unsafe_code)]

pub mod clock;
pub mod cluster;
pub mod exchange;
pub mod faults;
pub mod leaders;
pub mod store;
pub mod stream;
pub mod task;
pub mod wire;
pub mod worker;

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::physical::WorkerContext;
use krishiv_exec::{Executor, TokioExecutor};

pub use cluster::Coordinator;
pub use exchange::{Fault, HostExchange, Workers};
pub use faults::{FaultPlan, What, When};
pub use leaders::{Leader, simulate_leaders};
pub use worker::HostSetup;

/// The port every simulated worker serves on.
pub const WORKER_PORT: u16 = 7070;

/// The name of the client that runs a [`simulate`]d cluster's coordinator.
pub const COORDINATOR: &str = "coordinator";

/// Where the simulated wall clock starts, after the Unix epoch
/// (2026-01-01): turmoil's default is the real now, which no seed
/// reproduces.
const EPOCH: Duration = Duration::from_secs(1_767_225_600);

/// Configuration shared by every simulated run. The seed makes a run reproducible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimConfig {
    /// Seed for all simulated randomness (scheduling, faults, clocks).
    pub seed: u64,
}

impl SimConfig {
    /// A config with the given seed.
    #[must_use]
    pub const fn with_seed(seed: u64) -> Self {
        Self { seed }
    }
}

impl Default for SimConfig {
    fn default() -> Self {
        Self::with_seed(0)
    }
}

/// A deterministic simulation backend (turmoil, ADR 0029).
pub trait Simulation {
    /// Name of the backend, for logs and failure reports.
    fn backend(&self) -> &'static str;

    /// The configuration this simulation was built with.
    fn config(&self) -> SimConfig;
}

/// A simulated cluster's shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterConfig {
    /// The run's seed.
    pub sim: SimConfig,
    /// Worker hosts.
    pub workers: usize,
    /// Reduce partitions per hash exchange.
    pub partitions: u32,
    /// Driver slots per pipeline on each host.
    pub slots: usize,
    /// A map task killed once (design §2.7).
    pub fault: Option<Fault>,
}

impl Simulation for ClusterConfig {
    fn backend(&self) -> &'static str {
        "turmoil"
    }

    fn config(&self) -> SimConfig {
        self.sim
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

type HostResult = Result<(), Box<dyn std::error::Error>>;

/// `run` as turmoil takes a host's or client's software.
async fn boxed(run: impl Future<Output = Result<(), KrishivError>>) -> HostResult {
    run.await
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
}

/// Runs `client` on the coordinator host of a simulated cluster of
/// `config.workers` workers set up by `setup`, and returns the
/// coordinator's trace (see [`Coordinator::trace`]).
///
/// # Errors
/// The client's error, or the simulation's (a host failing, the simulated
/// time running out).
#[expect(
    clippy::needless_pass_by_value,
    reason = "every caller hands over the setup it has just built"
)]
pub fn simulate<F, Fut>(
    config: ClusterConfig,
    setup: Arc<dyn HostSetup>,
    client: F,
) -> Result<Vec<String>, KrishivError>
where
    F: FnOnce(Coordinator, WorkerContext) -> Fut + 'static,
    Fut: Future<Output = Result<(), KrishivError>> + 'static,
{
    simulate_with(config, &FaultPlan::default(), &setup, client)
}

/// [`simulate`] under a fault plan: the hosts `worker-{i}` can crash, and
/// their links to each other and to the client `coordinator` fail. The
/// trace has a `fault: …` line for each fault, where it happened. A query
/// that a fault ends fails in `client`, which decides whether that is the
/// run's error.
///
/// # Errors
/// As [`simulate`]; also a plan that names an unknown host, or an event of
/// it that never happened.
pub fn simulate_with<F, Fut>(
    config: ClusterConfig,
    plan: &FaultPlan,
    setup: &Arc<dyn HostSetup>,
    client: F,
) -> Result<Vec<String>, KrishivError>
where
    F: FnOnce(Coordinator, WorkerContext) -> Fut + 'static,
    Fut: Future<Output = Result<(), KrishivError>> + 'static,
{
    let (mut sim, workers) = world(config, plan, setup);
    let hosts = Arc::clone(&workers.names);
    let trace = Arc::new(Mutex::new(Vec::new()));
    let (setup, out) = (Arc::clone(setup), Arc::clone(&trace));
    sim.client(
        COORDINATOR,
        boxed(async move {
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let coordinator = Coordinator::with_trace(executor, workers, config.partitions, out, 0);
            let worker = setup.worker().await?;
            client(coordinator, worker).await
        }),
    );
    finish(sim, config, plan, &hosts, &[COORDINATOR], &trace)
}

/// A turmoil world with the cluster's worker hosts.
fn world(
    config: ClusterConfig,
    plan: &FaultPlan,
    setup: &Arc<dyn HostSetup>,
) -> (turmoil::Sim<'static>, Workers) {
    let workers = Workers {
        names: (0..config.workers).map(|i| format!("worker-{i}")).collect(),
        port: WORKER_PORT,
        timeout: plan.reply_timeout,
    };
    let mut sim = turmoil::Builder::new()
        .rng_seed(config.sim.seed)
        .epoch(SystemTime::UNIX_EPOCH + EPOCH)
        .simulation_duration(plan.run_limit)
        .build();
    for (index, name) in workers.names.iter().enumerate() {
        let (workers, setup) = (workers.clone(), Arc::clone(setup));
        sim.host(name.as_str(), move || {
            boxed(worker::serve(
                config.sim.seed,
                index,
                workers.clone(),
                config.fault,
                Arc::clone(&setup),
                config.slots,
            ))
        });
    }
    (sim, workers)
}

/// Runs a built world under `plan` and returns its trace.
fn finish(
    mut sim: turmoil::Sim<'_>,
    config: ClusterConfig,
    plan: &FaultPlan,
    hosts: &[String],
    clients: &[&str],
    trace: &Mutex<Vec<String>>,
) -> Result<Vec<String>, KrishivError> {
    plan.check(hosts, clients)?;
    let failed = |e: String| internal(format!("simulation (seed {}): {e}", config.sim.seed));
    let missed = faults::drive(&mut sim, plan, trace).map_err(|e| failed(e.to_string()))?;
    if !missed.is_empty() {
        return Err(failed(format!("faults that never happened: {missed:?}")));
    }
    Ok(trace.lock().unwrap_or_else(PoisonError::into_inner).clone())
}

/// Helpers of the unit tests: small turmoil worlds with a fake worker.
#[cfg(test)]
pub(crate) mod testing {
    use turmoil::net::TcpListener;

    use super::*;
    use crate::wire::{Reply, Request};

    pub(crate) const PORT: u16 = 7071;

    /// A world with a fixed seed.
    pub(crate) fn sim() -> turmoil::Sim<'static> {
        turmoil::Builder::new()
            .rng_seed(1)
            .epoch(SystemTime::UNIX_EPOCH + EPOCH)
            .build()
    }

    /// The workers `names`, all on [`PORT`].
    pub(crate) fn workers(names: &[&str]) -> Workers {
        Workers {
            names: names.iter().map(|n| (*n).to_owned()).collect(),
            port: PORT,
            timeout: Duration::from_secs(600),
        }
    }

    async fn answer_forever(reply: fn() -> Reply) -> HostResult {
        let listener = TcpListener::bind(("0.0.0.0", PORT)).await?;
        loop {
            let (mut stream, _) = listener.accept().await?;
            // A client that gave up must not stop the next one's answer.
            tokio::spawn(async move {
                let _ = Request::read(&mut stream).await;
                let _ = reply().write(&mut stream).await;
            });
        }
    }

    /// A host `name` that answers every request with `reply()`.
    pub(crate) fn answering(sim: &mut turmoil::Sim<'_>, name: &'static str, reply: fn() -> Reply) {
        sim.host(name, move || answer_forever(reply));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seed_round_trips() {
        let config = ClusterConfig {
            sim: SimConfig::with_seed(42),
            workers: 2,
            partitions: 4,
            slots: 2,
            fault: None,
        };
        assert_eq!(config.config().seed, 42);
        assert_eq!(config.backend(), "turmoil");
        assert_eq!(SimConfig::default().seed, 0);
    }

    /// A host whose setup fails after a simulated millisecond, so every
    /// worker and the coordinator get as far as their setup.
    struct Failing;

    impl HostSetup for Failing {
        fn worker(
            &self,
        ) -> futures::future::BoxFuture<'static, Result<WorkerContext, KrishivError>> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(1)).await;
                Err(internal("no tables here".to_owned()))
            })
        }
    }

    /// Worker 1 was built before the feature probe; worker 0 reads only the
    /// semantic features.
    struct Mixed;

    impl HostSetup for Mixed {
        fn worker(
            &self,
        ) -> futures::future::BoxFuture<'static, Result<WorkerContext, KrishivError>> {
            Box::pin(async {
                Ok(WorkerContext::new(Arc::new(
                    krishiv_exec::planner::MemoryTables::new(),
                )))
            })
        }

        fn reader_features(&self, host: usize) -> krishiv_plan_codec::ReaderFeatures {
            use krishiv_plan_codec::{Feature, FeatureKind, ReaderFeatures};
            if host == 0 {
                ReaderFeatures::only(
                    Feature::ALL
                        .iter()
                        .copied()
                        .filter(|f| f.kind() == FeatureKind::Semantic),
                )
            } else {
                ReaderFeatures::all()
            }
        }

        fn answers_feature_probe(&self, host: usize) -> bool {
            host != 1
        }
    }

    #[test]
    fn a_worker_that_predates_the_probe_reads_only_the_frozen_format() {
        use krishiv_exec::Scheduler as _;
        use krishiv_plan_codec::{Feature, FeatureKind, MIN_READER_VERSION};

        let config = ClusterConfig {
            sim: SimConfig::with_seed(3),
            workers: 2,
            partitions: 2,
            slots: 1,
            fault: None,
        };
        let published = Arc::new(std::sync::Mutex::new(None));
        let out = Arc::clone(&published);
        simulate(
            config,
            Arc::new(Mixed),
            move |coordinator: Coordinator, _| async move {
                let reader = coordinator.probe_features().await?;
                *out.lock().unwrap() = Some((reader, coordinator.reader_features()));
                Ok(())
            },
        )
        .unwrap_or_else(|e| panic!("{e}"));
        let (reader, published) = published.lock().unwrap().take().unwrap();
        let want: Vec<&str> = Feature::ALL
            .iter()
            .filter(|f| f.kind() == FeatureKind::Semantic && f.legacy_level() <= MIN_READER_VERSION)
            .map(|f| f.id())
            .collect();
        let got: Vec<&str> = Feature::ALL
            .iter()
            .filter(|f| reader.contains(**f))
            .map(|f| f.id())
            .collect();
        // The probe went on past the old worker: worker 0's set narrowed it.
        assert_eq!(got, want);
        assert_eq!(
            published,
            Some(want.iter().map(|id| (*id).to_owned()).collect())
        );
    }

    #[test]
    fn a_host_that_cannot_set_up_fails_the_simulation() {
        let config = ClusterConfig {
            sim: SimConfig::with_seed(7),
            workers: 2,
            partitions: 2,
            slots: 1,
            fault: None,
        };
        let e = simulate(config, Arc::new(Failing), |_, _| async { Ok(()) }).unwrap_err();
        assert!(
            e.message().contains("simulation (seed 7)"),
            "{}",
            e.message()
        );
        assert!(e.message().contains("no tables here"), "{}", e.message());
    }
}
