// SPDX-License-Identifier: Apache-2.0
//! A connector scan planned by the driver: the connector is asked once, and the tasks read its one
//! answer, each partition once.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray as _;
use arrow_schema::{DataType as Arrow, Field, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;
use krishiv_common::secret::OptionValue;
use krishiv_connector_sdk::{
    BoxFuture, BoxStream, ConnectorError, Filter, FilterSupport, Options, Partition, PlanContext,
    PushdownResult, ReadContext, ReadTask, ScanPlan, ScanRequest, Table,
};
use krishiv_io::{CmpOp, Collation, ColumnPath, PushdownExpr, ScalarValue};

use super::PlanHost;
use crate::error::Result;
use crate::operators::{OfferedConjunct, PushedFilter, ScanPushdown, SourceConjunct};
use crate::physical::{ConnectorSplits, PlannedConnectorScan, assign_connector_splits};
use crate::planner::TableProvider as _;
use crate::{
    ExecConfig, Executor, OperatorId, QueryContext, QueryId, ScanPushdowns, TaskContext,
    TokioExecutor, WorkloadClass,
};

/// Counts what it is asked, and changes its answer: the first `push_filters` takes every filter
/// (state `[1]`), a later one none; the first `plan_scan` has `partitions` partitions, a later one a
/// single partition no task may read. A row is its partition's number, or -1 when the read does not
/// see the first answers.
#[derive(Debug)]
struct Changes {
    partitions: u8,
    pushes: AtomicUsize,
    plans: AtomicUsize,
}

impl Changes {
    fn new(partitions: u8) -> Arc<Self> {
        Arc::new(Self {
            partitions,
            pushes: AtomicUsize::new(0),
            plans: AtomicUsize::new(0),
        })
    }
    fn asked(&self) -> (usize, usize) {
        (
            self.pushes.load(Ordering::Relaxed),
            self.plans.load(Ordering::Relaxed),
        )
    }
}

impl Table for Changes {
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("p", Arrow::Int64, false),
            Field::new("q", Arrow::Int64, false),
        ]))
    }
    fn push_filters(
        &self,
        filters: &[Filter],
    ) -> std::result::Result<PushdownResult, ConnectorError> {
        let first = self.pushes.fetch_add(1, Ordering::Relaxed) == 0;
        Ok(if first {
            PushdownResult::new(vec![FilterSupport::Exact; filters.len()], vec![1])
        } else {
            PushdownResult::unsupported(filters.len())
        })
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, std::result::Result<ScanPlan, ConnectorError>> {
        let first = self.plans.fetch_add(1, Ordering::Relaxed) == 0;
        let parts = if first {
            (0..self.partitions)
                .map(|p| Partition::new(vec![p]))
                .collect()
        } else {
            vec![Partition::new(vec![99])]
        };
        let shared = if first { vec![7] } else { vec![8] };
        Box::pin(async move { Ok(ScanPlan::new(parts, true).with_shared(shared)) })
    }
    fn read<'a>(
        &'a self,
        task: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        std::result::Result<
            BoxStream<'static, std::result::Result<arrow_array::RecordBatch, ConnectorError>>,
            ConnectorError,
        >,
    > {
        let first_answers = task.request.pushdown_state == [1] && task.shared == [7];
        let row = if first_answers {
            i64::from(task.partition.bytes[0])
        } else {
            -1
        };
        let schema = Arc::new(Schema::new(vec![Field::new("p", Arrow::Int64, false)]));
        Box::pin(async move {
            let b = arrow_array::RecordBatch::try_new(
                schema,
                vec![Arc::new(arrow_array::Int64Array::from(vec![row]))],
            )
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(b)]));
            Ok(s)
        })
    }
}

#[derive(Debug)]
struct Never;

impl crate::Predicate for Never {
    fn evaluate(&self, _: &arrow_array::RecordBatch) -> Result<arrow_array::BooleanArray> {
        Err(crate::error::internal(
            "the connector filters this scan".to_owned(),
        ))
    }
}

fn p() -> Vec<ColumnPath> {
    vec![ColumnPath(vec!["p".to_owned()])]
}

/// `p > 0`, as the planner offers it.
fn offered() -> OfferedConjunct {
    let expr = PushdownExpr::Cmp {
        column: ColumnPath(vec!["p".to_owned()]),
        op: CmpOp::Gt,
        value: ScalarValue::Int64(0),
        collation: Collation::default(),
    };
    OfferedConjunct {
        filter: PushedFilter::typed(Arc::new(Never), expr.clone()),
        source: SourceConjunct::Untranslated,
        exact: Some(expr),
    }
}

fn scan(table: &Arc<Changes>) -> Arc<dyn ScanPushdown> {
    super::ConnectorTable::new(
        "changes",
        Options::new(),
        Arc::clone(table) as Arc<dyn Table>,
    )
    .scan()
    .unwrap()
}

fn query() -> Arc<QueryContext> {
    QueryContext::new(
        QueryId(5),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default()),
    )
}

#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one source on its own thread"
)]
fn block_on<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// The driver's side: decide the conjunct, then plan the partitions.
async fn plan(table: &Arc<Changes>) -> PlannedConnectorScan {
    let decision = scan(table).decide(&[offered()], &p()).unwrap();
    assert_eq!(decision.pushed, [true]);
    let factory = decision.bound.read().await.unwrap();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let host = PlanHost::new(&query(), &executor);
    factory.plan_splits(host, &p()).await.unwrap()
}

/// One task's side: a fresh scan of the table given `splits`, read to its end. Rows with their split.
async fn read(
    table: &Arc<Changes>,
    splits: &Arc<ConnectorSplits>,
    projection: Vec<ColumnPath>,
) -> Result<Vec<(i64, Option<u32>)>> {
    let source = scan(table)
        .with_connector_splits(splits)?
        .build(ScanPushdowns {
            projection: Some(projection),
            ..ScanPushdowns::default()
        })?;
    let ctx = TaskContext::new(
        query(),
        TokioExecutor::deterministic(1).unwrap(),
        krishiv_memory::SpillOwner::new(),
        OperatorId(1),
        "scan",
    );
    let global = source.global_state(&ctx)?;
    let mut local = source.local_state(&ctx, &global)?;
    let mut rows = Vec::new();
    while let Some(b) = source.get_data(&mut local, &global).await? {
        let v = b
            .data()
            .column(0)
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0);
        rows.push((v, b.split()));
    }
    Ok(rows)
}

/// Four tasks and a retried one read the driver's one answer: the connector is asked once, though
/// it would answer differently the second time.
#[test]
fn the_tasks_of_a_scan_read_the_connectors_one_answer() {
    block_on(async {
        let table = Changes::new(6);
        let planned = plan(&table).await;
        assert_eq!(table.asked(), (1, 1));
        let tasks = assign_connector_splits(&planned, 4);
        let mut rows = Vec::new();
        for task in &tasks {
            rows.extend(read(&table, task, p()).await.unwrap());
        }
        // Each partition once, numbered by its place in the whole scan.
        let want: Vec<_> = (0..6_u32).map(|i| (i64::from(i), Some(i))).collect();
        assert_eq!(rows, want);
        let again = read(&table, &tasks[1], p()).await.unwrap();
        assert_eq!(again, read(&table, &tasks[1], p()).await.unwrap());
        assert_eq!(table.asked(), (1, 1));
    });
}

/// A task without a partition reads nothing: it neither plans the scan itself nor reads it whole.
#[test]
fn a_task_without_a_partition_reads_nothing() {
    block_on(async {
        for partitions in [0, 2] {
            let table = Changes::new(partitions);
            let planned = plan(&table).await;
            let mut rows = Vec::new();
            for task in &assign_connector_splits(&planned, 5) {
                rows.extend(read(&table, task, p()).await.unwrap());
            }
            let want: Vec<_> = (0..u32::from(partitions))
                .map(|i| (i64::from(i), Some(i)))
                .collect();
            assert_eq!(rows, want, "{partitions} partitions");
            assert_eq!(table.asked(), (1, 1));
        }
    });
}

/// Splits planned for other columns belong to another plan: an internal error, never a read.
#[test]
fn splits_of_another_projection_are_refused() {
    block_on(async {
        let table = Changes::new(2);
        let planned = plan(&table).await;
        let task = &assign_connector_splits(&planned, 1)[0];
        let other = vec![ColumnPath(vec!["q".to_owned()])];
        let e = read(&table, task, other).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::InternalError);
        assert_eq!(table.asked(), (1, 1));
    });
}

/// The driver asks the right to the table's secrets before it plans a scan and again before the
/// partitions go to the tasks: a `REVOKE` in between stops the scan.
#[test]
fn the_planning_of_a_scan_stops_once_its_secret_is_revoked() {
    let options = BTreeMap::from([("token".to_owned(), OptionValue::reference("scope", "key"))]);
    block_on(async {
        for (left, planned) in [(0, 0), (1, 1), (2, 1)] {
            let table = Changes::new(2);
            let factory = super::ConnectorTable::new(
                "changes",
                Options::new(),
                Arc::clone(&table) as Arc<dyn Table>,
            )
            .with_secrets(&options, &super::tests::revoked_after(left))
            .scan()
            .unwrap();
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
            let columns = p();
            let answer = factory
                .plan_splits(PlanHost::new(&query(), &executor), &columns)
                .await;
            assert_eq!(table.asked().1, planned, "{left}");
            match answer {
                Ok(_) => assert_eq!(left, 2),
                Err(e) => assert!(left < 2 && e.sql_state() == Some("42501"), "{left}: {e}"),
            }
        }
    });
}

/// A cancelled query ends the driver's wait for a connector that never answers.
#[test]
fn a_cancel_ends_the_planning_of_a_scan() {
    #[derive(Debug)]
    struct Hangs;
    impl Table for Hangs {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![Field::new("p", Arrow::Int64, false)]))
        }
        fn plan_scan<'a>(
            &'a self,
            _: &'a ScanRequest,
            _: PlanContext,
        ) -> BoxFuture<'a, std::result::Result<ScanPlan, ConnectorError>> {
            Box::pin(std::future::pending())
        }
        fn read<'a>(
            &'a self,
            _: ReadTask<'a>,
            _: ReadContext,
        ) -> BoxFuture<
            'a,
            std::result::Result<
                BoxStream<'static, std::result::Result<arrow_array::RecordBatch, ConnectorError>>,
                ConnectorError,
            >,
        > {
            Box::pin(async { Err(ConnectorError::io("not read")) })
        }
    }
    block_on(async {
        let factory = super::ConnectorTable::new("hangs", Options::new(), Arc::new(Hangs))
            .scan()
            .unwrap();
        let query = query();
        let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
        let columns = p();
        let planning = factory.plan_splits(PlanHost::new(&query, &executor), &columns);
        query.cancel();
        let e = planning.await.unwrap_err();
        assert_eq!(e.error_class(), query.cancellation().error_class());
    });
}
