// SPDX-License-Identifier: Apache-2.0
//! `ivm::order_joins`: the join order of an incremental view keeps the least state, and stays when sizes are
//! unknown (design `0.4-ivm-shared-state-cost.md` S2).

use std::collections::BTreeSet;

use krishiv_common::config::Config;
use krishiv_optimizer::ivm::{IvmOptions, Rewrite, incrementalize, order_joins};
use krishiv_optimizer::{NoStatistics, Options, Statistics, optimize_with_udfs_options};
use krishiv_plan::{LogicalPlan, Plan, PlanNode, ReadSource};
use krishiv_udf_sdk::UdfLibrary;

use crate::ivm_classify::Rows;

const CHAIN: &str = "SELECT l_quantity, o_orderdate, c_name, n_name FROM lineitem \
     JOIN orders ON l_orderkey = o_orderkey JOIN customer ON o_custkey = c_custkey \
     JOIN nation ON c_nationkey = n_nationkey";

fn optimized(sql: &str, stats: &dyn Statistics) -> Plan {
    optimize_with_udfs_options(
        &crate::as_of::resolve(sql),
        stats,
        &UdfLibrary::new(),
        &Config::new(),
        &Options::for_incremental(),
    )
    .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

fn tables(p: &LogicalPlan) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut stack = vec![p];
    while let Some(p) = stack.pop() {
        if let PlanNode::Scan(scan) = &p.node
            && let ReadSource::Table { name, .. } = &scan.source
        {
            out.extend(name.last().map(ToString::to_string));
        }
        p.for_each_child(&mut |c| stack.push(c.as_ref()));
    }
    out
}

/// The tables below each join, the smallest set first.
fn joined(plan: &Plan) -> Vec<String> {
    let mut sets = Vec::new();
    let mut stack = vec![plan.root().as_ref()];
    while let Some(p) = stack.pop() {
        if matches!(p.node, PlanNode::Join { .. }) {
            sets.push(tables(p));
        }
        p.for_each_child(&mut |c| stack.push(c.as_ref()));
    }
    sets.sort_by_key(BTreeSet::len);
    sets.iter()
        .map(|s| s.iter().cloned().collect::<Vec<_>>().join(" "))
        .collect()
}

#[test]
fn a_chain_with_the_fact_table_first_is_ordered_from_the_dimensions() {
    // Without statistics the optimizer keeps the order as written.
    let plan = optimized(CHAIN, &NoStatistics);
    assert_eq!(
        joined(&plan),
        [
            "lineitem orders",
            "customer lineitem orders",
            "customer lineitem nation orders"
        ]
    );
    let ordered = order_joins(&plan, &Rows).unwrap();
    assert_eq!(
        joined(&ordered),
        [
            "customer nation",
            "customer nation orders",
            "customer lineitem nation orders"
        ]
    );
    assert_eq!(
        ordered.root().resolved_output(),
        plan.root().resolved_output(),
        "the output columns keep their positions"
    );
    let again = order_joins(&ordered, &Rows).unwrap();
    assert!(
        again.structurally_eq(&ordered),
        "FIRST\n{ordered}\nAGAIN\n{again}"
    );
}

#[test]
fn unknown_sizes_and_outer_joins_keep_the_order() {
    let plan = optimized(CHAIN, &NoStatistics);
    let ordered = order_joins(&plan, &NoStatistics).unwrap();
    assert!(ordered.structurally_eq(&plan), "{ordered}");

    let outer = CHAIN.replace(" JOIN", " LEFT JOIN");
    let plan = optimized(&outer, &Rows);
    let ordered = order_joins(&plan, &Rows).unwrap();
    assert!(ordered.structurally_eq(&plan), "{ordered}");
}

#[test]
fn an_ordered_view_refreshes_incrementally_in_its_order() {
    let ordered = order_joins(&optimized(CHAIN, &Rows), &Rows).unwrap();
    let Rewrite::Incremental(inc) = incrementalize(&ordered, &IvmOptions::default()).unwrap()
    else {
        panic!("{ordered}: full");
    };
    insta::assert_snapshot!("ivm_join_order_chain", inc.delta().to_string());
}
