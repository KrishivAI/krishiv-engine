// SPDX-License-Identifier: Apache-2.0
//! The round-trip ratchet (P2-T173, design P2-T171 section 8.1): every
//! physical plan the planner produces for the TPC-H and TPC-DS queries
//! must encode to `krishiv.plan.v1` and decode to an equal plan, and the
//! decoded TPC-H plans must instantiate on a worker. There is no
//! allowlist of plans that may fail to round-trip: a node, expression or
//! option the codec cannot carry fails this test. CI runs it on every pull
//! request.
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

#[path = "common/suites.rs"]
mod suites;

use krishiv_exec::aggregate::AggregateOutput;
use krishiv_exec::physical::{
    PhysNode, PhysicalPlan, WorkerContext, exchange_schemas, instantiate,
};
use krishiv_plan_codec::{decode, encode};

use suites::{Suite, queries};

/// TPC-DS queries the engine cannot plan yet (not a codec limit: they fail
/// before a physical plan exists). The list may only shrink: the test
/// fails when a query on it plans, so its entry is removed in the change
/// that makes it plan.
const TPCDS_NOT_PLANNED: &[&str] = &[
    "q16", "q30", "q32", "q50", "q62", "q92", "q94", "q95", "q99",
];

fn assert_round_trips(name: &str, plan: &PhysicalPlan) -> Vec<u8> {
    let bytes = encode(plan).unwrap_or_else(|e| panic!("{name}: encode: {e}"));
    let back = decode(&bytes).unwrap_or_else(|e| panic!("{name}: decode: {e}"));
    assert!(back == *plan, "{name}: decode(encode(plan)) != plan");
    assert_eq!(encode(&back).unwrap(), bytes, "{name}: re-encoding differs");
    bytes
}

/// The planner's exchange schemas (plan data, T176 unit 1 review m4) are
/// the instantiated ones: a fragmenter uses them in place of instantiating
/// the plan.
fn assert_planned_schemas(name: &str, plan: &PhysicalPlan, worker: &WorkerContext) {
    let built = exchange_schemas(plan, worker).unwrap_or_else(|e| panic!("{name}: schemas: {e}"));
    let mut stack: Vec<&PhysNode> = plan.roots().collect();
    let mut exchanges = 0;
    while let Some(n) = stack.pop() {
        if let PhysNode::Exchange(e) = n {
            let planned = e
                .schema
                .as_ref()
                .unwrap_or_else(|| panic!("{name}: exchange {} without a schema", e.id.0));
            assert_eq!(
                planned.fields(),
                built[&e.id].fields(),
                "{name}: exchange {}",
                e.id.0
            );
            exchanges += 1;
        }
        stack.extend(n.children());
    }
    assert_eq!(exchanges, built.len(), "{name}");
}

#[test]
fn tpch_plans_round_trip_and_instantiate() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let suite = Suite::tpch(&rt);
    let all = queries("tpch");
    assert_eq!(all.len(), 22);
    for (name, sql) in all {
        let plan = suite
            .plan(&sql)
            .unwrap_or_else(|e| panic!("tpch {name}: {e}"));
        let bytes = assert_round_trips(&format!("tpch {name}"), &plan);
        let back = decode(&bytes).unwrap();
        // The worker side: the decoded plan instantiates against the
        // worker's own tables.
        let worker = WorkerContext::new(suite.tables());
        assert_planned_schemas(&format!("tpch {name}"), &back, &worker);
        instantiate(&back, &worker).unwrap_or_else(|e| panic!("tpch {name}: instantiate: {e}"));
    }
}

#[test]
fn tpcds_plans_round_trip() {
    let suite = Suite::tpcds();
    let all = queries("tpcds");
    assert_eq!(all.len(), 99);
    let worker = WorkerContext::new(suite.tables());
    let mut not_planned = Vec::new();
    for (name, sql) in &all {
        match suite.plan(sql) {
            Ok(plan) => {
                assert_round_trips(&format!("tpcds {name}"), &plan);
                assert_planned_schemas(&format!("tpcds {name}"), &plan, &worker);
            }
            Err(_) => not_planned.push(name.as_str()),
        }
    }
    assert_eq!(
        not_planned, TPCDS_NOT_PLANNED,
        "the TPC-DS queries that do not plan changed: update TPCDS_NOT_PLANNED (it may only shrink)"
    );
}

/// TPC-DS q10 and q35 (`EXISTS (store) AND (EXISTS (web) OR EXISTS
/// (catalog))`): a semi join and two existence joins, which encode and
/// decode (P2-T115 unit 2a).
#[test]
fn q10_and_q35_run_two_existence_joins() {
    let suite = Suite::tpcds();
    let all = queries("tpcds");
    for q in ["q10", "q35"] {
        let sql = &all.iter().find(|(n, _)| n == q).unwrap().1;
        let plan = suite.plan(sql).unwrap_or_else(|e| panic!("{q}: {e}"));
        let text = format!("{plan:?}");
        assert_eq!(text.matches("Existence").count(), 2, "{q}");
        assert_eq!(text.matches("LeftSemi").count(), 1, "{q}");
        assert_round_trips(q, &plan);
    }
}

/// A plan with a security barrier (design `P3-E14-security-barrier.md` §6, §7.4): its guarded
/// scans are coordinator-side, so the codec does not carry them. The decoded plan equals the plan
/// with the set cleared, and differs from the plan itself while the set is not empty, which is
/// why the serialize-through mode (`krishiv-session` `plan_round_trip.rs`) compares with
/// `without_guarded`.
#[test]
fn a_barrier_plan_round_trips_without_its_guarded_scans() {
    use std::sync::Arc;

    use krishiv_common::{Principal, PrincipalKey, PrincipalKind};
    use krishiv_plan::analyzer::{Securable, TableIdent};
    use krishiv_plan::{LogicalPlan, Plan, PlanNode, PolicyRef, ReadSource};

    let rt = tokio::runtime::Runtime::new().unwrap();
    let suite = Suite::tpch(&rt);
    let policy = PolicyRef::new(
        Securable::Table(TableIdent {
            catalog: "spark_catalog".to_owned(),
            namespace: vec!["default".to_owned()],
            name: "lineitem".to_owned(),
        }),
        PrincipalKey::of(&Principal::new("ana", PrincipalKind::User)),
        1,
    );
    let guard = |plan: Plan| {
        let root = Arc::clone(plan.root())
            .transform_up(&mut |p| {
                let lineitem = matches!(&p.node, PlanNode::Scan(s)
                    if matches!(&s.source, ReadSource::Table { name, .. }
                        if name.last().is_some_and(|n| n == "lineitem")));
                Ok::<_, std::convert::Infallible>(if lineitem {
                    Arc::new(LogicalPlan::clone(&p).security_barrier(policy.clone()))
                } else {
                    p
                })
            })
            .unwrap_or_else(|e| match e {});
        Plan::try_new(root).unwrap()
    };
    let sql = "SELECT l_orderkey, o_orderdate FROM lineitem JOIN orders ON l_orderkey = o_orderkey \
               WHERE l_quantity < 10 AND o_orderpriority = '1-URGENT'";
    let plan = suite.plan_with(sql, &guard).unwrap();
    assert!(!plan.guarded().is_empty(), "{plan}");
    let back = decode(&encode(&plan).unwrap()).unwrap();
    assert!(back.guarded().is_empty());
    assert!(
        back == plan.clone().without_guarded(),
        "decode(encode(p)) != p without its set"
    );
    assert!(back != plan, "the guarded set is part of plan equality");
}

/// Whether a partial aggregate's states cross a join before a final aggregate
/// merges them.
fn partial_crosses_a_join(root: &PhysNode) -> bool {
    let mut stack = vec![(root, false)];
    while let Some((node, below)) = stack.pop() {
        let below = match node {
            PhysNode::Aggregate { aggregate, .. } => match aggregate.output {
                AggregateOutput::Partial if below => return true,
                AggregateOutput::Final => false,
                _ => below,
            },
            PhysNode::HashJoin(_) | PhysNode::SortMergeJoin(_) | PhysNode::NestedLoopJoin(_) => {
                true
            }
            _ => below,
        };
        stack.extend(node.children().into_iter().map(|c| (c, below)));
    }
    false
}

/// Rolling upgrades (ADR 0040): while a live worker lacks the optimization
/// features, the planner masks them (`masked_config`). Every TPC-H and
/// TPC-DS plan made for such a reader uses none of them, so the reader
/// decodes it; planned for a full reader, the same queries use each
/// maskable feature somewhere (else this test would prove nothing).
#[test]
fn plans_for_a_reader_without_optimizations_use_none_of_them() {
    use std::collections::BTreeSet;

    use krishiv_plan_codec::{
        Feature, FeatureKind, Limits, ReaderFeatures, decode_with, mask_of, plan_features,
    };

    let old = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| f.kind() == FeatureKind::Semantic),
    );
    let maskable: BTreeSet<Feature> = Feature::ALL
        .iter()
        .copied()
        .filter(|f| mask_of(*f).is_some())
        .collect();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut seen = BTreeSet::new();
    for (suite_name, suite) in [("tpch", Suite::tpch(&rt)), ("tpcds", Suite::tpcds())] {
        for (name, sql) in queries(suite_name) {
            let Ok(full) = suite.plan(&sql) else {
                continue;
            };
            seen.extend(plan_features(&full).intersection(&maskable).copied());
            let plan = suite
                .plan_for(&sql, &old)
                .unwrap_or_else(|e| panic!("{suite_name} {name}: {e}"));
            // The header also declares `partial_aggregate` for a two-phase
            // aggregate under a join, which masking cannot remove: every
            // released reader has the feature, and only a partial whose
            // states cross a join before their merge is eager.
            let used: Vec<_> = plan_features(&plan)
                .into_iter()
                .filter(|f| f.kind() == FeatureKind::Optimization)
                .filter(|f| *f != Feature::PartialAggregate || partial_crosses_a_join(plan.root()))
                .collect();
            assert!(used.is_empty(), "{suite_name} {name} still uses {used:?}");
            let reader = if plan_features(&plan).contains(&Feature::PartialAggregate) {
                ReaderFeatures::only(
                    Feature::ALL
                        .iter()
                        .copied()
                        .filter(|f| f.kind() == FeatureKind::Semantic)
                        .chain([Feature::PartialAggregate]),
                )
            } else {
                old.clone()
            };
            let bytes = encode(&plan).unwrap();
            decode_with(&bytes, &Limits::default(), &reader)
                .unwrap_or_else(|e| panic!("{suite_name} {name}: the older reader refuses: {e}"));
        }
    }
    // The fixture's tables are one scan unit each, so no plan late-fetches
    // (a fetch of one unit is never cheaper); its mask, `maxRows` 0, refuses
    // every top-N before anything else is checked.
    let mut expected = maskable;
    expected.remove(&Feature::LateFetch);
    // The rollup chain finalising per set needs estimates of a parent of at
    // least 100,000 rows that does not reduce (`krishiv-optimizer`
    // `rollup_chain::MIN_PARENT_ROWS`), which these fixtures never give; its
    // switch is checked by the optimizer's `tests/it/rollup_chain.rs`
    // ("finalisation off") and the rows by `krishiv-exec`
    // `tests/planner/rollup_chain.rs`.
    expected.remove(&Feature::FinalizeState);
    assert_eq!(seen, expected, "a maskable feature no suite query uses");
}
