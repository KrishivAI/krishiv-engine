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

use super::python_relations::{Runtime, alias, bound, col, input, plus1, run_with, udf};
use super::{DETERMINISTIC, Env, env};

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
    DETERMINISTIC.set(true);
    let env = env();
    assert_in_order(&env, || echoed(input(&env, RANGE).0, 900), 0);
    let (_, rows) = env.rows(&format!("SELECT first(id), last(id) FROM ({RANGE})"));
    assert_eq!(rows, ["0|399999"]);
    DETERMINISTIC.set(false);
}
