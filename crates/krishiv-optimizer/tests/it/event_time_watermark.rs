// SPDX-License-Identifier: Apache-2.0
//! Where filters and limits end up around `withWatermark`, against the plans of a real Spark run
//! (`tests/spark-golden/streaming/watermark/columns-*.json`, `filters`). A filter below the watermark hides
//! rows from it, so the place decides which rows are late.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_optimizer::optimize;
use krishiv_plan::analyzer::testing::block_on;
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer};
use krishiv_plan::{
    AttrId, BoundColumn, Expr, LogicalPlan, Plan, PlanNode, ReadSource, SourceId, StreamScan,
};
use krishiv_types::DataType;
use serde_json::Value;

use super::support::{ctx, root};

pub(super) fn stream() -> LogicalPlan {
    let columns = [
        ("k", DataType::String),
        ("ts", DataType::Timestamp),
        ("n", DataType::Long),
    ];
    LogicalPlan::new(PlanNode::StreamScan(StreamScan {
        source: ReadSource::files("rate", Vec::new(), BTreeMap::new()),
        output: (9000..)
            .zip(columns)
            .map(|(id, (name, data_type))| BoundColumn {
                id: AttrId(id),
                name: name.to_owned(),
                data_type,
                nullable: true,
            })
            .collect(),
    }))
}

pub(super) fn marked(input: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan::new(PlanNode::EventTimeWatermark {
        input,
        column: Arc::new(Expr::column(["ts"])),
        delay_ms: 10_000,
    }))
}

/// The golden's query `name`: SQL over `s` (the stream) and `wm` (the stream with its watermark).
fn query(name: &str) -> &'static str {
    match name {
        "other_column" => "SELECT * FROM wm WHERE n > 5",
        "event_time" => "SELECT * FROM wm WHERE ts > TIMESTAMP '2026-01-01 00:00:00'",
        "both" => "SELECT * FROM wm WHERE n > 5 AND ts > TIMESTAMP '2026-01-01 00:00:00'",
        "nondeterministic" => "SELECT * FROM wm WHERE rand(1) > 0.5",
        "projected_alias" => "SELECT * FROM (SELECT n AS m, ts FROM wm) WHERE m > 5",
        "unused_event_time" => "SELECT n FROM wm",
        "limit" => "SELECT * FROM wm LIMIT 3",
        "below" => "SELECT * FROM s WHERE n > 5",
        other => panic!("the golden has a query this test does not build: {other}"),
    }
}

fn optimized(name: &str) -> Arc<LogicalPlan> {
    let sql = query(name);
    let parsed =
        krishiv_sql::parse_and_lower(sql, &krishiv_sql::ParserOptions::default(), SourceId(0))
            .unwrap();
    let bound = Arc::clone(parsed.root())
        .transform_up(&mut |p| {
            Ok::<_, Infallible>(match &p.node {
                PlanNode::Read(ReadSource::Table { name, .. }) if name[0] == "wm" => {
                    marked(Arc::new(stream()))
                }
                PlanNode::Read(ReadSource::Table { name, .. }) if name[0] == "s" => {
                    Arc::new(stream())
                }
                _ => p,
            })
        })
        .unwrap();
    let whole = if name == "below" {
        marked(bound)
    } else {
        bound
    };
    let resolved =
        block_on(DefaultAnalyzer.analyze(&Plan::try_new(whole).unwrap(), &ctx())).unwrap();
    Arc::clone(optimize(&resolved.plan).unwrap().root())
}

/// The operators of `p`, top first, in the golden's names, without projections: Spark narrows a source with
/// one, this engine in the scan.
fn operators(p: &LogicalPlan, out: &mut Vec<&'static str>) {
    match &p.node {
        PlanNode::Project { .. } => {}
        PlanNode::Filter { .. } => out.push("Filter"),
        PlanNode::EventTimeWatermark { .. } => out.push("EventTimeWatermark"),
        PlanNode::Limit { .. } => out.push("Limit"),
        PlanNode::StreamScan(_) => out.push("StreamingRelation"),
        _ => panic!("an operator no golden query has:\n{p}"),
    }
    p.for_each_child(&mut |c| operators(c, out));
}

#[test]
fn filters_and_limits_stop_where_sparks_do() {
    for version in ["4.2.0", "4.3.0"] {
        let path = root().join(format!(
            "tests/spark-golden/streaming/watermark/columns-{version}.json"
        ));
        let golden: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let queries = golden["filters"].as_object().unwrap();
        assert_eq!(queries.len(), 8, "{version}");
        for (name, spark) in queries {
            let spark: Vec<&str> = spark
                .as_array()
                .unwrap()
                .iter()
                .map(|o| o.as_str().unwrap().trim_start_matches('~'))
                // Spark's limit is two operators.
                .filter(|o| *o != "Project" && *o != "LocalLimit")
                .map(|o| if o == "GlobalLimit" { "Limit" } else { o })
                .collect();
            let plan = optimized(name);
            let mut ours = Vec::new();
            operators(&plan, &mut ours);
            assert_eq!(ours, spark, "{version} {name}:\n{plan}");
        }
    }
}

/// The watermark needs its column even when the query does not.
#[test]
fn an_unused_event_time_is_still_read() {
    let plan = optimized("unused_event_time");
    let mut found = false;
    let _ = Arc::clone(&plan)
        .transform_up(&mut |p| {
            if let PlanNode::EventTimeWatermark { input, .. } = &p.node {
                let read = input.resolved_output().unwrap();
                found = read.iter().any(|c| c.name == "ts");
            }
            Ok::<_, Infallible>(p)
        })
        .unwrap();
    assert!(found, "the event time was pruned:\n{plan}");
}
