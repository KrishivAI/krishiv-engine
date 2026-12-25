// SPDX-License-Identifier: Apache-2.0
//! Rows keep the order of the input partitions where Spark's collect and
//! order-dependent aggregates show it: a `mapInArrow` over `range`, a
//! scalar Python call, a map over a map, and `first`/`last`. Repeated:
//! drivers that claim input as they come get a different order by timing.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use krishiv_plan::{LogicalPlan, PlanNode, PythonEvalType};
use krishiv_types::DataType;

use krishiv_memory::{MemoryConfig, MemoryPool as _, SpillConfig, SpillManager, TreePool};

use super::python_relations::{Runtime, alias, bound, col, input, plus1, run_with, udf};
use super::{DETERMINISTIC, Env, Runnable, cell, env};

const ROWS: i64 = 400_000;
const RANGE: &str = "SELECT id FROM range(0, 400000, 1, 100)";

fn longs(batches: &[RecordBatch], column: usize) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(column)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// `input` through the echo `mapInArrow`, its column renamed to attribute `id`.
fn echoed(input: Arc<LogicalPlan>, id: u64) -> LogicalPlan {
    LogicalPlan::new(PlanNode::MapPartitions {
        input,
        udf: udf("echo", PythonEvalType::MapArrowIter),
        output: vec![bound(id, "x", DataType::Long)],
        barrier: false,
    })
}

fn assert_in_order(env: &Env, node: impl Fn() -> LogicalPlan, first: i64) {
    for _ in 0..8 {
        let out = run_with(env, node(), Some(Arc::new(Runtime::default()))).unwrap();
        let got = longs(&out, 0);
        assert_eq!(got.len() as i64, ROWS);
        let at = got.iter().zip(first..).position(|(v, want)| *v != want);
        assert_eq!(at, None, "row {at:?} is out of order");
    }
}

#[test]
fn a_map_keeps_the_order_of_the_input_partitions() {
    let env = env();
    assert_in_order(&env, || echoed(input(&env, RANGE).0, 900), 0);
}

#[test]
fn a_map_over_a_map_keeps_the_order() {
    let env = env();
    let node = || echoed(Arc::new(echoed(input(&env, RANGE).0, 900)), 901);
    assert_in_order(&env, node, 0);
}

#[test]
fn a_scalar_python_call_keeps_the_order_of_the_input_partitions() {
    let env = env();
    let node = || {
        let (input, cols) = input(&env, RANGE);
        LogicalPlan::new(PlanNode::Project {
            input,
            exprs: vec![alias(plus1(col(&cols[0])), 950, "n")],
        })
    };
    assert_in_order(&env, node, 1);
}

#[test]
fn first_and_last_follow_the_order_of_the_input_partitions() {
    let env = env();
    let (_, rows) = env.rows(&format!("SELECT first(id), last(id) FROM ({RANGE})"));
    assert_eq!(rows, ["0|399999"]);
    for _ in 0..8 {
        let (_, rows) = env.rows(&format!("SELECT first(id), last(id) FROM ({RANGE})"));
        assert_eq!(rows, ["0|399999"]);
    }
    for _ in 0..8 {
        let sql = format!(
            "SELECT id % 3 AS k, first(id), last(id) FROM ({RANGE}) GROUP BY id % 3 ORDER BY k"
        );
        let (_, rows) = env.rows(&sql);
        assert_eq!(rows, ["0|0|399999", "1|1|399997", "2|2|399998"]);
    }
}

#[test]
fn collect_list_follows_the_order_of_the_input_partitions() {
    let env = env();
    let sql = "SELECT collect_list(id) = sequence(0, 99999) \
               FROM range(0, 100000, 1, 64)";
    for _ in 0..8 {
        let (_, rows) = env.rows(sql);
        assert_eq!(rows, ["true"]);
    }
}

/// More input partitions than the deterministic mode runs lanes (16): each
/// lane still reads consecutive ones.
#[test]
fn the_order_holds_under_deterministic_order() {
    /// Resets the setting when the test ends, a failed assertion included.
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            DETERMINISTIC.set(false);
        }
    }
    DETERMINISTIC.set(true);
    let _reset = Reset;
    let env = env();
    assert_in_order(&env, || echoed(input(&env, RANGE).0, 900), 0);
    let (_, rows) = env.rows(&format!("SELECT first(id), last(id) FROM ({RANGE})"));
    assert_eq!(rows, ["0|399999"]);
}

/// Four compute threads, for tests that spill under a fixed memory limit.
pub(super) fn four_threads() -> krishiv_exec::ExecutorConfig {
    krishiv_exec::ExecutorConfig {
        compute_threads: 4,
        io_threads: 1,
        blocking_threads: 2,
        io_blocking_threads: 2,
        release_when_idle: true,
    }
}

/// `plan` run under a `limit`-byte pool with a spill directory: its rows
/// (one string per row, in output order) and the spill files written.
pub(super) fn run_spilling(plan: Runnable, limit: usize) -> (Vec<String>, u64) {
    let dir = tempfile::tempdir().unwrap();
    let scope = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap()
    .scope()
    .unwrap();
    let root = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    });
    // Four compute threads, whatever the machine: an order-keeping map or aggregate runs a lane per
    // worker, each holding its own batches, so with the default (every core) a fixed `limit` is
    // split 24 ways on a big host and the arbitrator aborts the query before the first spill.
    // Every test that spills through this helper runs on it. The per-core split is engine
    // behaviour this pin hides, not one the tests accept.
    let (out, query) = super::run_on(&plan.with_spill(scope), &root, &four_threads());
    let out = out.unwrap();
    let files = query
        .metrics()
        .operators
        .values()
        .map(|o| o.metrics.spill_files)
        .sum();
    drop(query);
    assert_eq!(root.reserved(), 0, "the pool is empty at the end");
    let mut rows = Vec::new();
    for b in &out {
        for r in 0..b.num_rows() {
            let cells: Vec<String> = b.columns().iter().map(|c| cell(c.as_ref(), r)).collect();
            rows.push(cells.join("|"));
        }
    }
    (rows, files)
}

/// Grouped `first`/`last` over the 100-slice range, with the tables spilling
/// while more than one lane runs: the answer is the unspilled one.
#[test]
fn grouped_first_and_last_keep_the_order_when_the_tables_spill() {
    let env = env();
    let sql = "SELECT id % 100003 AS k, first(id), last(id) \
               FROM range(0, 400000, 1, 100) GROUP BY id % 100003";
    let (mut rows, files) = run_spilling(env.plan(sql).unwrap(), 16 << 20);
    rows.sort();
    let mut want: Vec<String> = (0..100_003_i64)
        .map(|k| {
            let last = k + 100_003 * ((ROWS - 1 - k) / 100_003);
            format!("{k}|{k}|{last}")
        })
        .collect();
    want.sort();
    assert_eq!(rows, want);
    assert!(files > 0, "the aggregate did not spill");
}

/// `collect_list` of groups of four, spilling: each list is in input order.
#[test]
fn collect_list_keeps_the_order_when_the_tables_spill() {
    let env = env();
    let sql = "SELECT k, collect_list(id) = array(k, k + 100000, k + 200000, k + 300000) \
               FROM (SELECT id, id % 100000 AS k FROM range(0, 400000, 1, 100)) GROUP BY k";
    let (rows, files) = run_spilling(env.plan(sql).unwrap(), 16 << 20);
    assert_eq!(rows.len(), 100_000);
    assert!(
        rows.iter().all(|r| r.ends_with("|true")),
        "a list is out of order"
    );
    assert!(files > 0, "the aggregate did not spill");
}

/// A map whose result store spills (parts through `add_spilled_part`, a list
/// spilled under an ordered reader): read back in order.
#[test]
fn a_map_keeps_the_order_when_its_results_spill() {
    let env = env();
    let sql = "SELECT id FROM range(0, 4000000, 1, 100)";
    let runtime = Arc::new(Runtime::default());
    let plan = krishiv_optimizer::optimize(
        &krishiv_plan::Plan::try_new(echoed(input(&env, sql).0, 900)).unwrap(),
    )
    .unwrap();
    let physical = krishiv_exec::planner::PhysicalPlanner::plan(
        &krishiv_exec::planner::DefaultPlanner,
        &plan,
        &env.cx(),
    )
    .unwrap();
    let runnable = env
        .runnable(physical)
        .with_worker(|w| w.with_python_udfs(runtime));
    let (rows, files) = run_spilling(runnable, 4 << 20);
    assert_eq!(rows.len(), 4_000_000);
    let at = rows
        .iter()
        .zip(0..)
        .position(|(v, want)| *v != want.to_string());
    assert_eq!(at, None, "row {at:?} is out of order");
    assert!(files > 0, "the results did not spill");
}

/// A fan-in: the echo map over two ranges returns the first's rows, then the
/// second's, each in order.
#[test]
fn a_map_over_a_union_all_keeps_the_order_of_each_member() {
    let env = env();
    let sql = "SELECT id FROM range(0, 400000, 1, 100) UNION ALL \
               SELECT id + 400000 FROM range(0, 400000, 1, 100)";
    for _ in 0..8 {
        let out = run_with(
            &env,
            echoed(input(&env, sql).0, 900),
            Some(Arc::new(Runtime::default())),
        )
        .unwrap();
        let got = longs(&out, 0);
        assert_eq!(got.len() as i64, 2 * ROWS);
        let at = got.iter().zip(0..).position(|(v, want)| *v != want);
        assert_eq!(at, None, "row {at:?} is out of order");
    }
}

/// The same with a one-lane member (a one-slice range): both members run in
/// lanes, and the rows still come in order.
#[test]
fn a_map_over_a_union_all_with_a_one_lane_member_keeps_the_order() {
    let env = env();
    let sql = "SELECT id FROM range(0, 400000, 1, 100) UNION ALL \
               SELECT id + 400000 FROM range(0, 1000, 1, 1)";
    for _ in 0..8 {
        let out = run_with(
            &env,
            echoed(input(&env, sql).0, 900),
            Some(Arc::new(Runtime::default())),
        )
        .unwrap();
        let got = longs(&out, 0);
        assert_eq!(got.len() as i64, ROWS + 1000);
        let at = got.iter().zip(0..).position(|(v, want)| *v != want);
        assert_eq!(at, None, "row {at:?} is out of order");
    }
}

/// A group's task yields one running count per frame: the collected counts
/// are in the order it yielded them, whichever driver read which batch of
/// the node's result list.
#[test]
fn a_grouped_map_returns_a_groups_frames_in_the_order_its_task_yielded_them() {
    let env = env();
    for _ in 0..8 {
        let (rel, _) = input(&env, RANGE);
        let node = LogicalPlan::new(PlanNode::GroupMap {
            input: rel,
            keys: vec![],
            udf: udf("running", PythonEvalType::GroupedMapArrow),
            output: vec![bound(900, "n", DataType::Long)],
        });
        let out = run_with(&env, node, Some(Arc::new(Runtime::default()))).unwrap();
        let got = longs(&out, 0);
        assert!(got.len() > 4, "{} frames", got.len());
        assert!(
            got.windows(2).all(|w| w[0] < w[1]),
            "counts out of order: {got:?}"
        );
    }
}
