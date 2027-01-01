// SPDX-License-Identifier: Apache-2.0
//! The join over epochs whose table stays or changes: its rows, how often the table is read, and its memory.

use std::collections::VecDeque;
use std::sync::Mutex as StdMutex;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_common::error::ErrorClass;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::physical::{HashJoinPlan, JoinDistribution, PhysNode, RangeNode};
use krishiv_exec::planner::MemoryTables;
use krishiv_exec::{ExecConfig, Executor, JoinType, OperatorId, QueryContext, WorkloadClass};
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_plan::AttrId;
use krishiv_types::stream::{QueryId, TaskId, WatermarkView};

use super::*;
use crate::local::tests::runtime;
use crate::lower::tests::{ints, leaf, plan};

/// `stream.v` joined with the numbers below `end`.
pub(crate) fn join(join_type: JoinType, end: i64) -> StreamStaticJoinPlan {
    StreamStaticJoinPlan {
        join: HashJoinPlan {
            probe: Box::new(leaf()),
            build: Box::new(PhysNode::Range(RangeNode {
                start: 0,
                end,
                step: 1,
                num_slices: Some(1),
                output: AttrId(1),
            })),
            join_type,
            probe_keys: vec![0],
            build_keys: vec![0],
            null_safe: vec![false],
            residual: None,
            single_match: false,
            distinct_build: false,
            runtime_filters: Vec::new(),
            distribution: JoinDistribution::Broadcast,
            select: None,
        },
    }
}

/// The query of the static side `range(end)`.
pub(crate) fn query(join_type: JoinType, end: i64) -> StaticQuery {
    let join = join(join_type, end);
    StaticQuery {
        plan: Arc::new(plan(PhysNode::StreamStaticJoin(Box::new(join.clone())))),
        join: Arc::new(join),
        worker: WorkerContext::new(Arc::new(MemoryTables::new())),
    }
}

/// A static side that is `range(end)` with the end of each read in turn; `None` is unchanged.
#[derive(Debug)]
pub(crate) struct Script {
    join_type: JoinType,
    ends: StdMutex<VecDeque<Option<i64>>>,
    /// The stamp each read was asked with.
    kept: StdMutex<Vec<Option<StaticStamp>>>,
}

fn stamp(end: i64) -> StaticStamp {
    StaticStamp(Arc::from(end.to_be_bytes()))
}

impl Script {
    pub(crate) fn new(join_type: JoinType, ends: &[Option<i64>]) -> Arc<Self> {
        Arc::new(Self {
            join_type,
            ends: StdMutex::new(ends.iter().copied().collect()),
            kept: StdMutex::default(),
        })
    }

    pub(crate) fn kept(&self) -> Vec<Option<StaticStamp>> {
        self.kept.lock().unwrap().clone()
    }
}

impl StaticSide for Script {
    fn read<'a>(
        &'a self,
        _epoch: &'a EpochContext,
        kept: Option<&'a StaticStamp>,
    ) -> BoxFuture<'a, Result<StaticRead>> {
        self.kept.lock().unwrap().push(kept.cloned());
        let end = self.ends.lock().unwrap().pop_front();
        let read = match end.expect("a read the test expects") {
            None => StaticRead::Unchanged,
            Some(end) => StaticRead::Changed {
                stamp: stamp(end),
                query: Box::new(query(self.join_type, end)),
            },
        };
        Box::pin(async { Ok(read) })
    }
}

/// The operator with some of its tasks.
struct Run {
    op: StreamStaticJoinOp,
    tasks: Vec<LocalState>,
    user: Arc<QueryContext>,
}

impl Run {
    async fn new(script: &Arc<Script>, tasks: u32) -> Self {
        let (user, executor) = runtime();
        Self::within(script, tasks, user, executor).await
    }

    async fn within(
        script: &Arc<Script>,
        tasks: u32,
        user: Arc<QueryContext>,
        executor: Arc<dyn Executor>,
    ) -> Self {
        let input = ints(&["v"]);
        let first = query(script.join_type, 1);
        let ready = stream_static_join(&first.plan, &first.join, &input, &first.worker).unwrap();
        let side = Arc::<Script>::clone(script);
        let op = StreamStaticJoinOp::new(side, input, ready.join.schema());
        let mut locals = Vec::new();
        for partition in 0..tasks {
            let (query, executor) = (Arc::clone(&user), Arc::clone(&executor));
            let exec = TaskContext::for_stream(query, executor, OperatorId(0), "test");
            let ctx = StreamTaskContext {
                query: QueryId(1),
                task: TaskId {
                    fragment: 0,
                    partition,
                },
                generation: 0,
                writer: crate::WriterId([1; 16]),
                conf: Arc::default(),
                key_groups: 0..0,
                released: crate::released::ReleasedThrough::default(),
                exec: Arc::new(exec),
            };
            locals.push(op.local_state(&ctx).await.unwrap());
        }
        Self {
            op,
            tasks: locals,
            user,
        }
    }

    async fn start(&mut self, task: usize, epoch: u64) -> Result<()> {
        let trigger = EmitTrigger::EpochStart(Arc::new(EpochContext {
            epoch: EpochId(epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView::default(),
        }));
        let step = self.op.emit(&trigger, &mut self.tasks[task]).await?;
        assert!(matches!(step, EmitStep::Done(None)));
        Ok(())
    }

    async fn barrier(&mut self, task: usize, epoch: u64) -> Result<()> {
        let trigger = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(epoch),
            kind: BarrierKind::Checkpoint,
        });
        let step = self.op.emit(&trigger, &mut self.tasks[task]).await?;
        assert!(matches!(step, EmitStep::Done(None)), "it has no snapshot");
        Ok(())
    }

    /// The rows `task` returns for `values`: the stream's value and the table's, if the join has it.
    fn push(&mut self, task: usize, values: &[i64]) -> Vec<(i64, Option<i64>)> {
        let column = Arc::new(Int64Array::from(values.to_vec()));
        let batch = Batch::new(RecordBatch::try_new(ints(&["v"]), vec![column]).unwrap());
        let mut rows = Vec::new();
        loop {
            let out = self.op.process(0, &batch, &mut self.tasks[task]).unwrap();
            let (more, out) = match out {
                OperatorOutput::HaveMoreOutput(b) => (true, Some(b)),
                OperatorOutput::NeedMoreInput(b) => (false, b),
                other => panic!("the join gave {other:?}"),
            };
            if let Some(out) = out {
                let data = out.data();
                let stream = data.column(0).as_primitive::<Int64Type>();
                let table = (data.num_columns() > 1).then(|| data.column(1).as_primitive());
                rows.extend((0..out.num_rows()).map(|i| {
                    let table = table.filter(|t: &&arrow_array::PrimitiveArray<Int64Type>| {
                        !arrow_array::Array::is_null(t, i)
                    });
                    (stream.value(i), table.map(|t| t.value(i)))
                }));
            }
            if !more {
                rows.sort_unstable();
                return rows;
            }
        }
    }
}

/// Each epoch's rows meet the table as it is in that epoch, and an unchanged table is not read again.
#[tokio::test]
async fn an_epoch_joins_the_table_of_its_time() {
    let script = Script::new(JoinType::LeftOuter, &[Some(2), None, Some(4)]);
    let mut run = Run::new(&script, 1).await;
    let expected = [
        [(1, Some(1)), (3, None)],
        [(1, Some(1)), (3, None)],
        [(1, Some(1)), (3, Some(3))],
    ];
    for (epoch, expected) in (0..).zip(expected) {
        run.start(0, epoch).await.unwrap();
        assert_eq!(run.push(0, &[3, 1]), expected, "epoch {epoch}");
        assert_eq!(run.push(0, &[]), []);
        run.barrier(0, epoch).await.unwrap();
    }
    assert_eq!(script.kept(), [None, Some(stamp(2)), Some(stamp(2))]);
    let pool = Arc::clone(run.user.pool());
    assert!(pool.reserved() > 0, "the kept table is counted");
    drop(run);
    assert_eq!(pool.reserved(), 0);
}

/// The first task of an epoch reads the table for all of them, also when they start together.
#[tokio::test]
async fn the_tasks_of_an_epoch_share_one_read() {
    let script = Script::new(JoinType::Inner, &[Some(3), None]);
    let mut run = Run::new(&script, 3).await;
    for epoch in 0..2 {
        let trigger = EmitTrigger::EpochStart(Arc::new(EpochContext {
            epoch: EpochId(epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView::default(),
        }));
        let starts = (run.tasks.iter_mut()).map(|task| run.op.emit(&trigger, task));
        futures::future::try_join_all(starts).await.unwrap();
        for task in 0..3 {
            assert_eq!(run.push(task, &[2, 5]), [(2, Some(2))]);
            run.barrier(task, epoch).await.unwrap();
        }
    }
    assert_eq!(script.kept().len(), 2);
}

#[tokio::test]
async fn a_semi_join_and_an_anti_join_return_the_streams_columns() {
    for (join_type, rows) in [
        (JoinType::LeftSemi, [(1, None)]),
        (JoinType::LeftAnti, [(9, None)]),
    ] {
        let mut run = Run::new(&Script::new(join_type, &[Some(2)]), 1).await;
        run.start(0, 0).await.unwrap();
        assert_eq!(run.push(0, &[1, 9]), rows, "{join_type:?}");
    }
}

/// The failed build is an error of its own: the query's memory is back and the query was not aborted by the pool.
#[tokio::test]
async fn a_table_that_does_not_fit_fails_with_the_memory_error() {
    let (_, executor) = runtime();
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(1 << 20),
        ..MemoryConfig::default()
    });
    let class = WorkloadClass::Interactive;
    let config = ExecConfig::default();
    let user = QueryContext::new(krishiv_exec::QueryId(1), class, config, pool);
    let script = Script::new(JoinType::Inner, &[Some(1_000_000)]);
    let mut run = Run::within(&script, 1, user, executor).await;
    let error = run.start(0, 0).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::UnableToAcquireMemory);
    assert!(!run.user.is_cancelled());
    assert_eq!(run.user.pool().reserved(), 0);
}

#[tokio::test]
async fn a_cancelled_query_does_not_read_the_table() {
    let script = Script::new(JoinType::Inner, &[Some(1_000)]);
    let mut run = Run::new(&script, 1).await;
    run.user.cancel();
    let error = run.start(0, 0).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::OperationCanceled);
}

#[tokio::test]
async fn what_the_runtime_never_does_is_an_internal_error() {
    let script = Script::new(JoinType::Inner, &[None, Some(1)]);
    let mut run = Run::new(&script, 1).await;
    let batch = Batch::new(RecordBatch::new_empty(ints(&["v"])));
    let early = run.op.process(0, &batch, &mut run.tasks[0]).unwrap_err();
    assert!(early.to_string().contains("before an epoch"), "{early}");
    let unread = run.start(0, 0).await.unwrap_err().to_string();
    assert!(unread.contains("never read"), "{unread}");
    run.start(0, 1).await.unwrap();
    let other = run.barrier(0, 2).await.unwrap_err().to_string();
    assert!(other.contains("a barrier of epoch 2"), "{other}");
}

/// A table planned again may have another column type; its rows must not reach the operators above.
#[tokio::test]
async fn a_table_with_other_columns_is_refused() {
    let side = Script::new(JoinType::Inner, &[Some(1)]);
    let mut run = Run::new(&side, 1).await;
    run.op.schema = Arc::new(Schema::new(vec![Field::new("v", ArrowType::Utf8, true)]));
    let error = run.start(0, 0).await.unwrap_err().to_string();
    assert!(error.contains("where the query has"), "{error}");
}
