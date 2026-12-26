// SPDX-License-Identifier: Apache-2.0
//! Faults on a cluster that runs TPC-H (P5-T024): each run ends in simulated
//! time, with the right rows or with an error, and is reproducible.

use std::time::Duration;

use krishiv_sim::store::{FlakyStore, Moment, Op, Pick, Rule};
use krishiv_sim::{
    COORDINATOR, FaultPlan, Leader, What, When, leaders::leader_name, simulate_leaders,
    simulate_with,
};

use super::*;

const SEED: u64 = 11;
/// Two joins, so map tasks on both workers and reads between them.
const QUERY: usize = 3;

/// The outcome of each run of [`QUERY`] on the cluster: whether its rows
/// were right, or its error.
type Outcomes = Vec<Result<bool, String>>;

fn cluster() -> ClusterConfig {
    ClusterConfig {
        sim: SimConfig::with_seed(SEED),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: None,
    }
}

fn plan(events: Vec<(When, What)>) -> FaultPlan {
    FaultPlan {
        events,
        reply_timeout: Duration::from_secs(5),
        run_limit: Duration::from_secs(600),
    }
}

/// Runs [`QUERY`] `times` times under `plan`, `pause` apart, with the
/// workers' files behind `rules`. The rows to match come from one process
/// without faults.
fn outcomes(
    plan: &FaultPlan,
    rules: &[Rule],
    times: u64,
    pause: Duration,
) -> (Outcomes, Vec<String>, Vec<String>) {
    let store = store();
    let flaky = Arc::new(FlakyStore::new(Arc::clone(&store), SEED, rules.to_vec()));
    let setup: Arc<dyn HostSetup> = Arc::new(Setup(Arc::clone(&flaky) as _));
    let results = Arc::new(Mutex::new(Vec::new()));
    let out = Arc::clone(&results);
    let trace = simulate_with(
        cluster(),
        plan,
        &setup,
        move |coordinator: Coordinator, _| async move {
            let tpch = open(Arc::clone(&store)).await?;
            let worker = Setup(store).worker().await?;
            coordinator.deal_scans(dealer(&tpch, 256 << 10));
            let plain = QueryRunner::new(TokioExecutor::deterministic(2)?);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let plan = tpch.plan(QUERY).await?;
            let want = rows(SEED, &plain, &plan, &worker, &pool, 0).await?;
            assert!(!want.is_empty());
            for i in 1..=times {
                let got = rows(SEED, &coordinator, &plan, &worker, &pool, i).await;
                out.lock()
                    .unwrap()
                    .push(got.map(|g| g == want).map_err(|e| e.to_string()));
                tokio::time::sleep(pause).await;
            }
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let results = std::mem::take(&mut *results.lock().unwrap());
    (results, trace, flaky.log())
}

fn worker(i: usize) -> String {
    format!("worker-{i}")
}

/// The first map task of the first query is done: the job is mid-stage.
fn mid_stage() -> When {
    When::Traced(": done".to_owned())
}

#[test]
fn a_worker_crash_ends_the_query_and_a_restart_serves_the_next() {
    let plan = plan(vec![
        (mid_stage(), What::Crash(worker(1))),
        (
            When::After(Duration::from_secs(20)),
            What::Restart(worker(1)),
        ),
    ]);
    let (got, trace, _) = outcomes(&plan, &[], 2, Duration::from_secs(60));
    assert!(got[0].is_err(), "{got:?}");
    assert_eq!(got[1], Ok(true), "{trace:#?}");
    assert!(trace.contains(&"fault: crash worker-1".to_owned()));
    assert!(trace.contains(&"fault: restart worker-1".to_owned()));
}

#[test]
fn a_partition_ends_the_query_and_the_next_one_after_it_heals_is_right() {
    for (a, b) in [(COORDINATOR.to_owned(), worker(1)), (worker(0), worker(1))] {
        let plan = plan(vec![
            (mid_stage(), What::Partition(a.clone(), b.clone())),
            (
                When::After(Duration::from_secs(60)),
                What::Heal(a.clone(), b),
            ),
        ]);
        let (got, trace, _) = outcomes(&plan, &[], 2, Duration::from_secs(120));
        assert!(got[0].is_err(), "{a}: {got:?}");
        assert_eq!(got[1], Ok(true), "{a}: {trace:#?}");
    }
}

#[test]
fn a_held_link_delays_the_query_but_not_its_rows() {
    let (a, b) = (COORDINATOR.to_owned(), worker(1));
    let plan = plan(vec![
        (mid_stage(), What::Hold(a.clone(), b.clone())),
        (When::After(Duration::from_secs(1)), What::Release(a, b)),
    ]);
    let (got, trace, _) = outcomes(&plan, &[], 1, Duration::ZERO);
    assert_eq!(got, [Ok(true)], "{trace:#?}");
}

#[test]
fn store_errors_give_the_right_rows_or_an_error() {
    let rule = |per_mille| Rule {
        op: Op::Get,
        pick: Pick::PerMille(per_mille),
        moment: Moment::Before,
    };
    let (got, _, log) = outcomes(&plan(vec![]), &[rule(20)], 4, Duration::ZERO);
    assert!(!log.is_empty(), "no request failed");
    assert!(got.iter().all(|r| *r != Ok(false)), "wrong rows: {got:?}");
    assert!(got.contains(&Ok(true)), "every query failed: {got:?}");
}

/// The first request of the run is a worker looking up its first file: it is
/// retried like any other read, wherever a seed's faults land. The worker
/// listens only once its tables are open, so the wait before the retry can
/// cost the first query its connection; the next one finds the worker up.
#[test]
fn a_store_error_while_a_worker_opens_its_tables_is_retried() {
    let first = Rule {
        op: Op::Get,
        pick: Pick::Nth(0, 1),
        moment: Moment::Before,
    };
    let (got, _, log) = outcomes(&plan(vec![]), &[first], 2, Duration::from_secs(1));
    assert_eq!(log.len(), 1, "{log:?}");
    assert_eq!(got[1], Ok(true), "{got:?}");
}

#[test]
fn the_same_seed_and_faults_give_the_same_run() {
    let plan = plan(vec![(mid_stage(), What::Crash(worker(1)))]);
    let lost = |pick| Rule {
        op: Op::Get,
        pick,
        moment: Moment::After,
    };
    // One reply is lost whatever the seed; the seed picks the others.
    let rules = [lost(Pick::Nth(10, 11)), lost(Pick::PerMille(5))];
    let run = || outcomes(&plan, &rules, 2, Duration::from_secs(1));
    let first = run();
    assert!(!first.2.is_empty(), "no reply was lost");
    assert_eq!(first, run());
}

/// Leader 0 dies mid-query; leader 1, which starts its own when it is told
/// to, returns the rows, with job ids of its own term.
#[test]
fn a_second_leader_answers_after_the_first_one_crashes() {
    let store = store();
    let setup: Arc<dyn HostSetup> = Arc::new(Setup(Arc::clone(&store)));
    let plan = plan(vec![(mid_stage(), What::Crash(leader_name(0)))]);
    let results = Arc::new(Mutex::new(Vec::new()));
    let out = Arc::clone(&results);
    let trace = simulate_leaders(cluster(), &plan, &setup, 2, move |leader: Leader| {
        let (store, out) = (Arc::clone(&store), Arc::clone(&out));
        async move {
            if leader.index == 1 {
                // Stands in for an election: well after leader 0 is gone.
                tokio::time::sleep(Duration::from_secs(120)).await;
            }
            let tpch = open(store).await?;
            leader.coordinator.deal_scans(dealer(&tpch, 256 << 10));
            let plain = QueryRunner::new(TokioExecutor::deterministic(2)?);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let plan = tpch.plan(QUERY).await?;
            let want = rows(SEED, &plain, &plan, &leader.worker, &pool, 0).await?;
            let got = rows(SEED, &leader.coordinator, &plan, &leader.worker, &pool, 1).await?;
            out.lock().unwrap().push((leader.term, got == want));
            Ok(())
        }
    })
    .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(*results.lock().unwrap(), [(2, true)], "{trace:#?}");
    let job = |term: u64| format!("job {}", term << 32);
    assert!(trace.iter().any(|l| l.contains(&job(1))), "{trace:#?}");
    assert!(trace.iter().any(|l| l.contains(&job(2))), "{trace:#?}");
}
