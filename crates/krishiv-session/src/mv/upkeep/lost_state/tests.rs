// SPDX-License-Identifier: Apache-2.0
//! Which lost state is rebuilt from the sources, and which makes the refresh a full one.

use krishiv_common::error::InternalError;
use krishiv_optimizer::ivm::{IvmOptions, Rewrite, incrementalize};
use krishiv_optimizer::{NoStatistics, Options, optimize_with_udfs_options};

use super::*;
use crate::session::Session;

/// ΔQ of `query` over the Delta tables `t(a, b, f)` and `u(k, v)`.
fn delta(query: &str) -> IvmPlan {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    let run = |text: String| {
        let session = &session;
        async move {
            session.sql(&text).await.unwrap().collect().await.unwrap();
        }
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            for (name, columns) in [("t", "a INT, b INT, f DOUBLE"), ("u", "k INT, v INT")] {
                let at = dir.path().join(name);
                run(format!(
                    "CREATE TABLE {name} ({columns}) USING delta LOCATION '{}'",
                    at.display()
                ))
                .await;
            }
            let frame = session.sql(query).await.unwrap();
            let analysis = frame.analysis().await.unwrap();
            let plan = optimize_with_udfs_options(
                &analysis.analyzed.plan,
                &NoStatistics,
                &session.state.udfs,
                &analysis.env.config,
                &Options::for_incremental(),
            )
            .unwrap();
            match incrementalize(&plan, &IvmOptions::default()).unwrap() {
                Rewrite::Incremental(plan) => plan.delta().clone(),
                Rewrite::Full(reason) => panic!("{query}: {reason:?}"),
            }
        })
}

/// The ids of the operators of `delta` called `name`, from the root down.
fn ids(delta: &IvmPlan, name: &str) -> Vec<u32> {
    let operators = delta.operator_ids().unwrap();
    let named = operators.iter().filter(|(_, n)| n.op().name() == name);
    named.map(|(id, _)| *id).collect()
}

fn stateful(delta: &IvmPlan) -> BTreeSet<u32> {
    let operators = delta.operator_ids().unwrap();
    let with_state = operators.iter().filter(|(_, n)| n.op().is_stateful());
    with_state.map(|(id, _)| *id).collect()
}

fn is_scan_of_u(scan: &LogicalPlan) -> bool {
    let out = scan.resolved_output().unwrap();
    out.iter().any(|c| c.name == "k" || c.name == "v")
}

/// The decision with every source readable, `t` 100 bytes and `u` 10.
fn decide(delta: &IvmPlan, lost: &BTreeSet<u32>, mode: IncrementalMode) -> LostState {
    let listed = stateful(delta);
    let found = FoundState {
        delta,
        listed: &listed,
        lost,
    };
    let bytes = |scan: &LogicalPlan| Ok(if is_scan_of_u(scan) { 10 } else { 100 });
    lost_state(&found, mode, |_| Ok(true), bytes).unwrap()
}

const JOIN: &str =
    "SELECT t.a, x.n FROM t JOIN (SELECT k, count(*) AS n FROM u GROUP BY k) x ON t.a = x.k";

#[test]
fn rebuilds_only_that_operator() {
    let delta = delta(JOIN);
    let lost = BTreeSet::from([ids(&delta, "IncAggregate")[0]]);
    for mode in [IncrementalMode::Auto, IncrementalMode::Always] {
        assert_eq!(
            decide(&delta, &lost, mode),
            LostState::Rebuild(lost.clone())
        );
    }
    let none = BTreeSet::new();
    let decided = decide(&delta, &none, IncrementalMode::Auto);
    assert_eq!(decided, LostState::Rebuild(none));
}

#[test]
fn a_rebuild_that_reads_as_much_as_a_full_refresh_is_one_under_auto() {
    let delta = delta(JOIN);
    let all = stateful(&delta);
    assert_eq!(
        decide(&delta, &all, IncrementalMode::Auto),
        LostState::Recompute
    );
    let always = decide(&delta, &all, IncrementalMode::Always);
    assert_eq!(always, LostState::Rebuild(all));
}

#[test]
fn expired_source_falls_back_to_full() {
    let delta = delta(JOIN);
    let listed = stateful(&delta);
    let lost = BTreeSet::from([ids(&delta, "IncAggregate")[0]]);
    let found = FoundState {
        delta: &delta,
        listed: &listed,
        lost: &lost,
    };
    let decide = |readable: &dyn Fn(&LogicalPlan) -> bool| {
        let mode = IncrementalMode::Always;
        lost_state(&found, mode, |scan| Ok(readable(scan)), |_| Ok(1)).unwrap()
    };
    assert_eq!(decide(&|scan| !is_scan_of_u(scan)), LostState::Recompute);
    // A source the lost operator does not read does not matter.
    assert_eq!(decide(&is_scan_of_u), LostState::Rebuild(lost.clone()));

    let denied = lost_state(
        &found,
        IncrementalMode::Always,
        |_| {
            Err(InternalError {
                message: "storage".to_owned(),
            }
            .into())
        },
        |_| Ok(1),
    );
    assert!(denied.is_err(), "an error is not an expired version");
}

#[test]
fn order_dependent_state_goes_full() {
    let delta = delta("SELECT a, sum(f) AS s FROM t GROUP BY a");
    let lost = stateful(&delta);
    let decided = decide(&delta, &lost, IncrementalMode::Always);
    assert_eq!(decided, LostState::Recompute);
}

#[test]
fn unknown_operator_id_is_a_plan_change() {
    let delta = delta(JOIN);
    let lost = BTreeSet::from([ids(&delta, "IncAggregate")[0]]);
    let mut listed = stateful(&delta);
    listed.insert(9_999);
    let found = FoundState {
        delta: &delta,
        listed: &listed,
        lost: &lost,
    };
    let decided = lost_state(&found, IncrementalMode::Auto, |_| Ok(true), |_| Ok(1));
    assert_eq!(decided.unwrap(), LostState::AnotherPlan);
}
