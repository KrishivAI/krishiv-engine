// SPDX-License-Identifier: Apache-2.0
//! The partition index the tasks of a stage give their functions and samples: ids and random draws do not repeat
//! between tasks or stages, a task of one partition draws what Spark's task of that index draws, and one task alone
//! keeps the numbers of a single process.

use std::collections::BTreeSet;

use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray, StringViewArray};

use super::*;

/// A fixture with one compute thread, so a task runs one driver: one partition, as in Spark.
fn one_driver() -> Fixture {
    let config = ExecutorConfig {
        compute_threads: 1,
        ..ExecutorConfig::default()
    };
    Fixture {
        executor: TokioExecutor::new(&config).unwrap(),
        ..fixture()
    }
}

/// The values of a column as text; a `DOUBLE` by its bits.
fn texts(column: &ArrayRef) -> Vec<String> {
    let any = column.as_any();
    if let Some(a) = any.downcast_ref::<Int64Array>() {
        a.iter().map(|v| v.unwrap().to_string()).collect()
    } else if let Some(a) = any.downcast_ref::<Int32Array>() {
        a.iter().map(|v| v.unwrap().to_string()).collect()
    } else if let Some(a) = any.downcast_ref::<Float64Array>() {
        a.iter().map(|v| v.unwrap().to_bits().to_string()).collect()
    } else if let Some(a) = any.downcast_ref::<StringArray>() {
        a.iter().map(|v| v.unwrap().to_owned()).collect()
    } else if let Some(a) = any.downcast_ref::<StringViewArray>() {
        a.iter().map(|v| v.unwrap().to_owned()).collect()
    } else {
        panic!("no reader for {}", column.data_type())
    }
}

/// Every value of every column of `batches`.
fn values(batches: &[RecordBatch]) -> Vec<String> {
    let columns = batches.iter().flat_map(RecordBatch::columns);
    columns.flat_map(texts).collect()
}

impl Fixture {
    /// `sql` through stages of `tasks` dealt tasks.
    fn staged(&self, sql: &str, tasks: u32) -> Vec<String> {
        let plan = self.plan(sql);
        let runner = StageRunner::new(Arc::clone(&self.executor) as _, tasks)
            .unwrap()
            .with_splits(Arc::new(self.dealer(&plan)));
        values(&self.rows(&runner, &plan))
    }

    /// The specs of `tasks` dealt tasks of `plan`, a plan of one stage.
    fn specs(&self, plan: &PhysicalPlan, tasks: u32) -> Vec<TaskSpec> {
        let dealt = self.dealer(plan).splits(plan, tasks).unwrap().unwrap();
        (0..tasks)
            .zip(dealt)
            .map(|(partition, scans)| TaskSpec {
                partition,
                partitions: tasks,
                scans,
                ..TaskSpec::whole()
            })
            .collect()
    }

    /// What one task of `plan` returns.
    fn one(&self, plan: &PhysicalPlan, spec: &TaskSpec) -> Vec<String> {
        values(&self.task_rows(plan, spec, &self.query()))
    }
}

fn distinct(values: &[String]) -> usize {
    values.iter().collect::<BTreeSet<_>>().len()
}

/// A repeated id would merge two rows into one group.
#[test]
fn ids_and_draws_do_not_repeat_between_tasks() {
    let f = fixture();
    for call in [
        "monotonically_increasing_id()",
        "uuid()",
        "rand()",
        "rand(5)",
        "randn(5)",
    ] {
        for (from, rows) in [
            ("t", 50),
            ("f", 107),
            ("(SELECT id FROM t UNION ALL SELECT id FROM f)", 157),
        ] {
            let sql = format!("SELECT v FROM (SELECT {call} v FROM {from}) GROUP BY v");
            for tasks in [1, 3, 8] {
                let got = f.staged(&sql, tasks);
                assert_eq!(got.len(), rows, "{sql}, {tasks} tasks");
                assert_eq!(distinct(&got), rows, "{sql}, {tasks} tasks");
            }
        }
    }
}

/// The unseeded calls of two stages draw from seeds of their own.
#[test]
fn draws_do_not_repeat_between_stages() {
    let f = one_driver();
    for call in ["rand()", "uuid()"] {
        let sql = format!("SELECT v, {call} w FROM (SELECT {call} v FROM t) GROUP BY v");
        for tasks in [1, 3, 8] {
            let got = f.staged(&sql, tasks);
            assert_eq!(got.len(), 100, "{sql}, {tasks} tasks");
            assert_eq!(distinct(&got), 100, "{sql}, {tasks} tasks");
        }
    }
}

/// Spark: the id is `(partition << 33) + row`, and a seeded draw starts from `seed + partition`.
#[test]
fn a_task_of_one_partition_draws_as_sparks_task_does() {
    let f = one_driver();
    let ids = f.plan("SELECT spark_partition_id(), monotonically_increasing_id() FROM t");
    let mut read = 0;
    for (task, spec) in (0_i64..).zip(f.specs(&ids, 8)) {
        let batches = f.task_rows(&ids, &spec, &f.query());
        let column =
            |i: usize| -> Vec<String> { batches.iter().flat_map(|b| texts(b.column(i))).collect() };
        let rows = column(0).len();
        read += rows;
        assert_eq!(column(0), vec![task.to_string(); rows]);
        let want: Vec<String> = (0_i64..)
            .take(rows)
            .map(|row| ((task << 33) + row).to_string())
            .collect();
        assert_eq!(column(1), want, "task {task}");
    }
    assert_eq!(read, 50);
    for sql in [
        "SELECT rand({seed}) FROM t",
        "SELECT randn({seed}) FROM t",
        "SELECT id FROM t TABLESAMPLE (50 PERCENT) REPEATABLE ({seed})",
    ] {
        let seeded = |seed: usize| f.plan(&sql.replace("{seed}", &seed.to_string()));
        let plan = seeded(7);
        let mut read = 0;
        for (task, spec) in f.specs(&plan, 8).into_iter().enumerate() {
            let got = f.one(&plan, &spec);
            read += got.len();
            // The same rows read by partition 0 with the seed moved by the task's index.
            let moved = seeded(7 + task);
            let alone = TaskSpec {
                partition: 0,
                partitions: 1,
                ..f.specs(&moved, 8).swap_remove(task)
            };
            assert_eq!(got, f.one(&moved, &alone), "{sql}, task {task}");
        }
        assert!(read > 0, "{sql}");
    }
}

/// Dealt files are Spark's partitions whatever task reads them, so the sample does not depend on the tasks.
#[test]
fn a_sample_of_dealt_files_keeps_the_rows_of_one_task() {
    let f = fixture();
    for sql in [
        "SELECT id FROM f TABLESAMPLE (50 PERCENT) REPEATABLE (7)",
        "SELECT id FROM (SELECT id FROM f WHERE id % 5 <> 0) TABLESAMPLE (50 PERCENT) REPEATABLE (7)",
    ] {
        let plan = f.plan(sql);
        let whole = f.one(&plan, &TaskSpec::whole());
        assert!(!whole.is_empty() && whole.len() < 107, "{}", whole.len());
        for tasks in [3, 8] {
            let specs = f.specs(&plan, tasks);
            let rows: Vec<String> = specs.iter().flat_map(|s| f.one(&plan, s)).collect();
            assert_eq!(rows, whole, "{sql}, {tasks} tasks");
        }
    }
}

/// Each task runs the subquery itself; the query still has one value of it.
#[test]
fn a_subquery_has_one_value_in_every_task() {
    let f = fixture();
    for call in ["rand()", "uuid()", "rand(5)"] {
        let plan = f.plan(&format!("SELECT (SELECT {call}) FROM t"));
        let specs = f.specs(&plan, 4);
        let got: Vec<String> = specs.iter().flat_map(|s| f.one(&plan, s)).collect();
        assert_eq!(got.len(), 50, "{call}");
        assert_eq!(distinct(&got), 1, "{call}");
    }
}

/// An attempt run again gives the rows the ids and draws it gave before.
#[test]
fn a_task_run_again_repeats_its_draws() {
    let f = one_driver();
    let plan = f.plan("SELECT id, uuid(), rand(), monotonically_increasing_id() FROM t");
    for spec in f.specs(&plan, 3) {
        let first = f.one(&plan, &spec);
        assert!(!first.is_empty());
        let again = TaskSpec { attempt: 1, ..spec };
        assert_eq!(f.one(&plan, &again), first);
    }
}
