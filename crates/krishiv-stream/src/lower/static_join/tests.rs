// SPDX-License-Identifier: Apache-2.0
//! A stream-static join lowered and run from a memory source to a memory sink.

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, Int64Array, RecordBatch};
use krishiv_exec::JoinType;
use krishiv_exec::physical::PhysNode;
use krishiv_types::stream::EpochId;

use super::*;
use crate::coordinator::run::EpochOutcome;
use crate::local::tests::{Setup, new_loop, sink_id};
use crate::lower::tests::{lowered, task_run};
use crate::recovery::StateAssignment;
use crate::sinks::memory::{MemorySink, MemoryTables};
use crate::source::StreamSource as _;
use crate::static_join::tests::{Script, join};

fn root(end: i64) -> PhysNode {
    PhysNode::StreamStaticJoin(Box::new(join(JoinType::LeftOuter, end)))
}

/// The rows of two epochs of the values 1 and 3, each through two tasks.
async fn run(query: &LoweredQuery, setup: &Setup) -> Vec<(i64, Option<i64>)> {
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let run = task_run();
    let tasks = query.tasks(&run, 2, &StateAssignment::stateless()).unwrap();
    assert!(tasks.iter().all(|t| t.ctx.key_groups.is_empty()));
    let io = (setup.start_tasks(Arc::new(sink), tasks, run.query, run.executor)).unwrap();
    let mut epochs = new_loop(&io);
    for epoch in 0..2 {
        let column = Arc::new(Int64Array::from(vec![1, 3]));
        let batch = RecordBatch::try_new(setup.source.schema(), vec![column]).unwrap();
        setup.source.add(batch).unwrap();
        let outcome = epochs.run_epoch(10, &[]).await.unwrap();
        assert_eq!(outcome, EpochOutcome::Ran(EpochId(epoch)));
    }
    let mut out = Vec::new();
    for batch in tables.rows("t") {
        assert_eq!(&batch.schema(), query.schema());
        let stream = batch.column(0).as_primitive::<Int64Type>();
        let table = batch.column(1).as_primitive::<Int64Type>();
        out.extend((0..batch.num_rows()).map(|i| {
            let value = table.is_valid(i).then(|| table.value(i));
            (stream.value(i), value)
        }));
    }
    io.end_tasks();
    assert!(epochs.wait_for_close().await);
    out.sort_unstable();
    out
}

/// It is an operator without state: nothing of it is in a checkpoint, and the query may have several tasks.
#[tokio::test]
async fn a_join_with_a_table_runs_in_several_tasks_and_keeps_no_state() {
    let setup = Setup::new();
    let source = Arc::clone(&setup.source);
    let query = lowered(root(2), source, vec![0]).unwrap();
    assert!(query.stateful().is_empty());
    let twice = [(1, Some(1)), (1, Some(1)), (3, None), (3, None)];
    assert_eq!(run(&query, &setup).await, twice);
}

#[tokio::test]
async fn the_join_reads_what_follows_its_table() {
    let setup = Setup::new();
    let source = Arc::clone(&setup.source);
    let mut query = lowered(root(2), source, vec![0]).unwrap();
    let script = Script::new(JoinType::LeftOuter, &[Some(2), Some(4)]);
    let mut joins = Vec::new();
    query
        .follow_static(|at, plan| {
            joins.push((at, plan.join.join_type));
            Ok(Arc::<Script>::clone(&script) as Arc<dyn StaticSide>)
        })
        .unwrap();
    assert_eq!(joins, [(0, JoinType::LeftOuter)]);
    let rows = [(1, Some(1)), (1, Some(1)), (3, None), (3, Some(3))];
    assert_eq!(run(&query, &setup).await, rows);
    assert_eq!(
        script.kept().len(),
        2,
        "one read for both tasks of an epoch"
    );
}
