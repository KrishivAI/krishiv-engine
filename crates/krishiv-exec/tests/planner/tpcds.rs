// SPDX-License-Identifier: Apache-2.0
//! Physical-plan snapshots of the 99 TPC-DS queries, over empty tables with
//! SF10's row counts as their statistics. No data is read.

use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_exec::planner::{
    DefaultPlanner, PhysicalPlanner as _, PlanningContext, ProviderStatistics,
};
use krishiv_plan::SourceId;
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer, ResolutionConf};

/// The text of query `q` as Spark's own TPC-DS files write it: the harness
/// quotes column aliases with double quotes, which Spark reads as strings,
/// and its q30 reads the TPC-DS v2 column `c_last_review_date_sk`.
fn sql(q: usize) -> String {
    let path = super::tpch::root().join(format!("bench/queries/tpcds/q{q:02}.sql"));
    let text = std::fs::read_to_string(path).unwrap().replace('"', "`");
    if q == 30 {
        text.replace("c_last_review_date_sk", "c_last_review_date")
    } else {
        text
    }
}

#[test]
fn tpcds_physical_plans() {
    let (catalog, tables) = super::tpcds_merge::tables();
    let ctx = context(catalog, ResolutionConf::default());
    let stats = ProviderStatistics(Arc::clone(&tables) as _);
    let planning = PlanningContext::new(tables, Arc::new(Config::new()));
    for q in 1..=99 {
        let parsed = krishiv_sql::parse_and_lower(
            &sql(q),
            &krishiv_sql::ParserOptions::default(),
            SourceId(0),
        )
        .unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        let analyzed = block_on(DefaultAnalyzer.analyze(&parsed, &ctx))
            .unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        let optimized = krishiv_optimizer::optimize_with(&analyzed.plan, &stats)
            .unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        let physical = DefaultPlanner
            .plan(&optimized, &planning)
            .unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        super::tpch::assert_no_stream_node(&physical, &format!("q{q:02}"));
        insta::assert_snapshot!(format!("q{q:02}"), physical.to_string());
    }
}
