// SPDX-License-Identifier: Apache-2.0
//! Unit tests of `onBadRecord=skip` and `dead_letter` in the stateless operators.

use std::cell::Cell;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::{DivideByZero, ErrorClass, InternalError, KrishivError};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillOwner, TreePool};
use krishiv_plan::GeneratorKind;
use krishiv_types::bad_record::BadRecords;
use krishiv_types::batch::{Batch, Weights};

use super::BadRows;
use crate::metrics::{ExtraMetrics, Metric};
use crate::operator::{Operator, OperatorOutput};
use crate::operators::{Filter, FnPredicate, Generate, Project, ProjectItem, ScalarExpr};
use crate::{
    ExecConfig, ExecutorConfig, OperatorId, QueryContext, QueryId, TaskContext, TokioExecutor,
    WorkloadClass,
};

/// The value every expression here fails on, as a division by zero does.
const BAD: i64 = 0;
/// The value every expression here fails on for a reason that is no row's.
const BUG: i64 = -1;

fn check(batch: &RecordBatch) -> crate::error::Result<&Int64Array> {
    let a = batch.column(0).as_primitive::<Int64Type>();
    for v in a.values() {
        if *v == BAD {
            return Err(KrishivError::from(DivideByZero {
                config: "c".to_owned(),
            }));
        }
        if *v == BUG {
            return Err(KrishivError::from(InternalError {
                message: "a bug".to_owned(),
            }));
        }
    }
    Ok(a)
}

/// The column plus 100.
#[derive(Debug)]
struct Plus100;

impl ScalarExpr for Plus100 {
    fn data_type(&self) -> DataType {
        DataType::Int64
    }

    fn nullable(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> crate::error::Result<ArrayRef> {
        let out: Int64Array = check(batch)?.values().iter().map(|v| v + 100).collect();
        // The declared field is not nullable, so neither is the array.
        Ok(Arc::new(Int64Array::from(out.values().to_vec())))
    }
}

/// A list of the value twice.
#[derive(Debug)]
struct Twice;

impl ScalarExpr for Twice {
    fn data_type(&self) -> DataType {
        DataType::new_list(DataType::Int64, true)
    }

    fn nullable(&self) -> bool {
        true
    }

    fn evaluate(&self, batch: &RecordBatch) -> crate::error::Result<ArrayRef> {
        let mut out = ListBuilder::new(Int64Builder::new());
        for v in check(batch)?.values() {
            out.append_value([Some(*v), Some(*v)]);
        }
        Ok(Arc::new(out.finish()))
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]))
}

/// `a` with the row's position plus one as its weight, read from split 7.
#[expect(clippy::unwrap_used, reason = "test helper")]
fn batch(a: &[i64]) -> Batch {
    let data =
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(a.to_vec()))]).unwrap();
    let weights = (1..).take(a.len()).collect::<Vec<i64>>();
    Batch::with_weights(data, Weights::Column(Int64Array::from(weights)))
        .unwrap()
        .with_split(Some(7))
}

#[expect(clippy::unwrap_used, reason = "test helper")]
fn ctx(batch_size: usize) -> (Arc<TreePool>, TaskContext) {
    let root = TreePool::new(&MemoryConfig::default());
    let config = ExecConfig {
        batch_size,
        ..ExecConfig::default()
    };
    let q = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", None),
    );
    let exec = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let ctx = TaskContext::new(q, exec, SpillOwner::new(), OperatorId(0), "op");
    (root, ctx)
}

/// Every output of `op` for `input`: column `col` and the weights.
fn outputs(
    op: &dyn Operator,
    input: &Batch,
    col: usize,
    batch_size: usize,
) -> crate::error::Result<Vec<(Vec<i64>, Vec<i64>)>> {
    let (_root, ctx) = ctx(batch_size);
    let mut local = op.local_state(&ctx)?;
    let mut out = Vec::new();
    loop {
        let (b, more) = match op.execute(input, &mut local)? {
            OperatorOutput::NeedMoreInput(b) => (b, false),
            OperatorOutput::HaveMoreOutput(b) => (Some(b), true),
            other => unreachable!("unexpected {other:?}"),
        };
        if let Some(b) = b {
            let values = b.data().column(col).as_primitive::<Int64Type>();
            let weights = match b.weights() {
                Weights::Column(w) => w.values().to_vec(),
                Weights::Const(w) => vec![*w; b.num_rows()],
            };
            assert_eq!(b.split(), Some(7));
            out.push((values.values().to_vec(), weights));
        }
        if !more {
            return Ok(out);
        }
    }
}

fn count(metrics: &ExtraMetrics) -> Option<u64> {
    metrics.iter().find_map(|(name, m)| match m {
        Metric::Count(n) if name == "bad_records" => Some(*n),
        _ => None,
    })
}

fn filter() -> Arc<Filter> {
    // `a > 1`.
    Filter::new(
        schema(),
        Arc::new(FnPredicate(|b: &RecordBatch| {
            Ok(check(b)?
                .values()
                .iter()
                .map(|v| Some(*v > 1))
                .collect::<BooleanArray>())
        })),
    )
}

#[expect(clippy::unwrap_used, reason = "test helper")]
fn project() -> Arc<Project> {
    Project::try_new(&schema(), vec![ProjectItem::expr("b", Arc::new(Plus100))]).unwrap()
}

#[expect(clippy::unwrap_used, reason = "test helper")]
fn generate() -> Arc<Generate> {
    Generate::try_new(
        &schema(),
        GeneratorKind::Explode,
        false,
        Arc::new(Twice),
        None,
    )
    .unwrap()
}

#[test]
fn run_leaves_out_the_failing_rows_in_order_and_calls_a_good_batch_once() {
    let calls = Cell::new(0);
    let values = |b: &Batch| {
        calls.set(calls.get() + 1);
        Ok(check(b.data())?.values().to_vec())
    };
    let bad = BadRows::default();
    assert_eq!(
        bad.run(&batch(&[5, 6, 7]), None, values).unwrap(),
        [vec![5, 6, 7]]
    );
    assert_eq!(calls.get(), 1);
    assert_eq!(count(&bad.metrics()), None);
    // First, middle and last row bad.
    let out = bad
        .run(&batch(&[BAD, 2, 3, BAD, 5, 6, BAD]), None, values)
        .unwrap();
    assert_eq!(out.concat(), [2, 3, 5, 6]);
    assert_eq!(count(&bad.metrics()), Some(3));
}

#[test]
fn an_error_that_is_no_rows_fails_and_counts_nothing() {
    let bad = BadRows::default();
    let e = bad
        .run(&batch(&[BAD, 2, 3, BUG]), None, |b| {
            check(b.data()).map(|_| ())
        })
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    assert_eq!(count(&bad.metrics()), None);
}

#[test]
fn filter_skips_failing_rows_only_when_told_to() {
    let input = batch(&[1, BAD, 3, 4, BAD]);
    let e = outputs(&*filter(), &input, 0, 1024).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    let op = filter().skipping(BadRows::default());
    assert_eq!(
        outputs(&*op, &input, 0, 1024).unwrap(),
        [(vec![3, 4], vec![3, 4])]
    );
    assert_eq!(count(&op.extra_metrics()), Some(2));
    // Nothing is left of a batch of bad rows.
    assert_eq!(outputs(&*op, &batch(&[BAD, BAD]), 0, 1024).unwrap(), []);
    assert_eq!(count(&op.extra_metrics()), Some(4));
}

#[test]
fn project_skips_failing_rows_only_when_told_to() {
    let input = batch(&[1, BAD, 3, 4, BAD]);
    let e = outputs(&*project(), &input, 0, 1024).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    let op = project().skipping(BadRows::default());
    assert_eq!(
        outputs(&*op, &input, 0, 1024).unwrap(),
        [(vec![101, 103, 104], vec![1, 3, 4])]
    );
    assert_eq!(count(&op.extra_metrics()), Some(2));
    assert_eq!(outputs(&*op, &batch(&[BAD]), 0, 1024).unwrap(), []);
    assert_eq!(count(&op.extra_metrics()), Some(3));
}

#[test]
fn generate_skips_failing_rows_over_several_output_batches() {
    let input = batch(&[1, BAD, 3, 4]);
    let e = outputs(&*generate(), &input, 1, 1024).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    // Three elements a batch: the kept input is read again by later calls,
    // which must neither evaluate nor count the bad row a second time.
    let op = generate().skipping(BadRows::default());
    let out = outputs(&*op, &input, 1, 3).unwrap();
    assert!(out.len() > 1, "{out:?}");
    let values: Vec<i64> = out.iter().flat_map(|(v, _)| v.clone()).collect();
    let weights: Vec<i64> = out.iter().flat_map(|(_, w)| w.clone()).collect();
    assert_eq!(values, [1, 1, 3, 3, 4, 4]);
    assert_eq!(weights, [1, 1, 3, 3, 4, 4]);
    assert_eq!(count(&op.extra_metrics()), Some(1));
    assert_eq!(outputs(&*op, &batch(&[BAD]), 1, 3).unwrap(), []);
}

#[test]
fn kept_rows_are_json_with_their_error_and_a_failed_batch_keeps_none() {
    let bad = BadRows::keeping("Filter", Some("db.t".to_owned()));
    let kept = BadRecords::default();
    let run = |b: &Batch| check(b.data()).map(|_| ());
    bad.run(&batch(&[1, BAD, 3, BAD]), Some(&kept), run)
        .unwrap();
    let records = kept.take();
    assert_eq!(records.len(), 2);
    for r in &records {
        assert_eq!(r.record, br#"{"a":0}"#);
        assert_eq!(r.error_class, "DIVIDE_BY_ZERO");
        assert_eq!(r.operator.as_deref(), Some("Filter"));
        assert_eq!(r.source.as_deref(), Some("db.t"));
    }
    assert_eq!(count(&bad.metrics()), Some(2));
    assert_eq!(kept.take_count(), 2);
    bad.run(&batch(&[BAD, BUG]), Some(&kept), run).unwrap_err();
    assert!(kept.take().is_empty());
    assert_eq!(kept.take_count(), 0);
    assert_eq!(count(&bad.metrics()), Some(2));
}

#[test]
fn keeping_operators_hand_their_rows_to_the_tasks_collector_or_refuse_to_start() {
    let keep = || BadRows::keeping("op", None);
    let ops: [Arc<dyn Operator>; 3] = [
        filter().skipping(keep()),
        project().skipping(keep()),
        generate().skipping(keep()),
    ];
    for op in ops {
        let (_root, ctx) = ctx(1024);
        let e = op.local_state(&ctx).err().unwrap();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInvalidFormatOptionValue,
            "{}",
            op.name()
        );
        let kept = Arc::new(BadRecords::default());
        let ctx = ctx.with_bad_records(Arc::clone(&kept));
        let mut local = op.local_state(&ctx).unwrap();
        op.execute(&batch(&[2, BAD, 3]), &mut local).unwrap();
        assert_eq!(kept.take().len(), 1, "{}", op.name());
        assert_eq!(kept.take_count(), 1, "{}", op.name());
    }
}

#[test]
fn skipping_operators_count_into_a_tasks_collector_and_keep_nothing() {
    let (_root, ctx) = ctx(1024);
    let counted = Arc::new(BadRecords::counting_only());
    let ctx = ctx.with_bad_records(Arc::clone(&counted));
    let op = filter().skipping(BadRows::default());
    let mut local = op.local_state(&ctx).unwrap();
    op.execute(&batch(&[2, BAD, 3, BAD]), &mut local).unwrap();
    assert_eq!(counted.take_count(), 2);
    assert!(counted.take().is_empty());
}
