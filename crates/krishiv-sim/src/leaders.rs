// SPDX-License-Identifier: Apache-2.0
//! Leader faults (P5-T024): a cluster whose coordinator runs on a host that
//! can crash, with others to take over.
//!
//! [`simulate_leaders`] starts N leader hosts. Each start of one, also a
//! restart, is a [`Leader`] with the next term. Who leads is up to the
//! scenario's closure (the metadata store that will elect leaders is not
//! chosen yet, DIST-ARCH X15): it can probe another leader's host, wait on a
//! simulated store, or let two lead at once. The workers do not check terms;
//! what a term gives them is job ids no other term uses, so a dead leader's
//! map outputs are never read by the next one's query. Nothing releases
//! those outputs: they stay on the workers until the run ends.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::WorkerContext;
use krishiv_exec::{Executor, TokioExecutor};

use crate::cluster::Coordinator;
use crate::faults::FaultPlan;
use crate::{ClusterConfig, HostSetup, boxed, finish, world};

/// One start of a leader host.
#[derive(Debug)]
pub struct Leader {
    /// Which leader host this is: `leader-{index}`.
    pub index: usize,
    /// This start's term, from 1: higher than every earlier start's.
    pub term: u64,
    /// A coordinator of its own over the cluster's workers. Its trace lines
    /// go to the run's trace, with the other leaders'.
    pub coordinator: Coordinator,
    /// The host's own worker context.
    pub worker: WorkerContext,
}

/// The name of leader host `index`.
#[must_use]
pub fn leader_name(index: usize) -> String {
    format!("leader-{index}")
}

/// Runs `lead` on each of `leaders` hosts, over `config.workers` workers and
/// under `plan`, until one of them returns, and returns the run's trace. A
/// restarted leader host runs `lead` again.
///
/// # Errors
/// As [`simulate_with`](crate::simulate_with); a leader's error fails the
/// run.
pub fn simulate_leaders<F, Fut>(
    config: ClusterConfig,
    plan: &FaultPlan,
    setup: &Arc<dyn HostSetup>,
    leaders: usize,
    lead: F,
) -> Result<Vec<String>, KrishivError>
where
    F: Fn(Leader) -> Fut + 'static,
    Fut: Future<Output = Result<(), KrishivError>> + 'static,
{
    let (mut sim, workers) = world(config, plan, setup, None);
    let names: Vec<String> = (0..leaders).map(leader_name).collect();
    let trace = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(AtomicBool::new(false));
    let terms = AtomicU64::new(0);
    let lead = Arc::new(lead);
    let terms = Arc::new(terms);
    for (index, name) in names.iter().enumerate() {
        let (workers, setup) = (workers.clone(), Arc::clone(setup));
        let (trace, done) = (Arc::clone(&trace), Arc::clone(&done));
        let (lead, terms) = (Arc::clone(&lead), Arc::clone(&terms));
        sim.host(name.as_str(), move || {
            let (workers, setup) = (workers.clone(), Arc::clone(&setup));
            let (trace, done) = (Arc::clone(&trace), Arc::clone(&done));
            let lead = Arc::clone(&lead);
            let term = terms.fetch_add(1, Ordering::Relaxed) + 1;
            boxed(async move {
                let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
                let coordinator = Coordinator::with_trace(
                    executor,
                    workers,
                    config.partitions,
                    trace,
                    term << 32,
                );
                let worker = setup.worker().await?;
                lead(Leader {
                    index,
                    term,
                    coordinator,
                    worker,
                })
                .await?;
                done.store(true, Ordering::Relaxed);
                Ok(())
            })
        });
    }
    sim.client("watcher", async move {
        while !done.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    });
    let hosts: Vec<String> = workers.names.iter().cloned().chain(names).collect();
    finish(sim, config, plan, &hosts, &[], &trace)
}
