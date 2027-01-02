// SPDX-License-Identifier: Apache-2.0
//! `run_query` with a stream-stream join over two sources: its state after a restart, and restarts with a changed
//! join, as Spark 4.2.0 has them (`tests/spark-golden/streaming/join-restart`).

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, Int64Array, TimestampMicrosecondArray};
use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_common::error::ErrorClass;
use krishiv_exec::physical::PhysNode;
use krishiv_exec::physical::{
    OperatorId, StreamJoinBound, StreamJoinColumn, StreamJoinEnd, StreamJoinKey, StreamJoinRange,
    StreamJoinSide, StreamJoinTime, StreamJoinType, StreamSymmetricJoinPlan,
};
use krishiv_types::DataType;

use super::stateful::Process;
use super::*;
use crate::lower::tests::{lowered_over, watermark};

const S: i64 = 1_000_000;

/// Event time in seconds, key, id.
type Row = (i64, i64, i64);
/// The ids of a returned pair.
type Pair = (Option<i64>, Option<i64>);

/// A join of two sources, kept across the runs of a test.
struct Joined {
    query: Query,
    right: Arc<MemorySource>,
    process: Process,
    pairs: Arc<Mutex<Vec<Pair>>>,
}

fn schema() -> SchemaRef {
    let time = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("t", time, true),
        Field::new("k", ArrowType::Int64, true),
        Field::new("id", ArrowType::Int64, true),
    ]))
}

fn batch(rows: &[Row]) -> RecordBatch {
    let times: TimestampMicrosecondArray = rows.iter().map(|r| Some(r.0 * S)).collect();
    let ints = |of: fn(&Row) -> i64| Arc::new(rows.iter().map(of).collect::<Int64Array>());
    let columns: Vec<Arc<dyn arrow_array::Array>> = vec![
        Arc::new(times.with_timezone("UTC")),
        ints(|r| r.1),
        ints(|r| r.2),
    ];
    RecordBatch::try_new(schema(), columns).unwrap()
}

/// `l JOIN r ON l.k = r.k AND r.t BETWEEN l.t AND l.t + 10 seconds`, each side with a watermark without a delay.
fn interval(join_type: StreamJoinType) -> StreamSymmetricJoinPlan {
    use StreamJoinType::{FullOuter, LeftOuter, RightOuter};
    let side = |id, preserved| StreamJoinSide {
        input: Box::new(watermark(id, leaf(), 0)),
        time: Some(StreamJoinTime {
            column: 0,
            window: false,
            late: true,
            keep_null: preserved,
        }),
        predicate: None,
    };
    let range = |lower: i64, upper: i64| {
        let end = |seconds| {
            Some(StreamJoinEnd {
                offset_us: seconds * S,
                strict: false,
            })
        };
        StreamJoinRange {
            lower: end(lower),
            upper: end(upper),
        }
    };
    StreamSymmetricJoinPlan {
        operator_id: OperatorId(1),
        join_type,
        left: side(0, matches!(join_type, LeftOuter | FullOuter)),
        right: side(1, matches!(join_type, RightOuter | FullOuter)),
        keys: vec![key(1)],
        bound: StreamJoinBound::Time {
            left: range(-10, 0),
            right: range(0, 10),
        },
        residual: None,
    }
}

fn key(column: usize) -> StreamJoinKey {
    let column = StreamJoinColumn {
        column,
        field: None,
    };
    StreamJoinKey {
        left: column,
        right: column,
        data_type: DataType::Long,
        null_safe: false,
    }
}

impl Joined {
    fn new(process: Process) -> Self {
        let source = |id| Arc::new(MemorySource::new(SourceId(id), schema()));
        Self {
            query: Query {
                source: source(0),
                ..Query::new()
            },
            right: source(1),
            process,
            pairs: Arc::default(),
        }
    }

    /// Adds the rows and reads all there is as `plan`. Returns the pairs the sink got, sorted.
    async fn run(
        &self,
        plan: StreamSymmetricJoinPlan,
        left: &[Row],
        right: &[Row],
    ) -> Result<Vec<Pair>, KrishivError> {
        for (source, rows) in [(&self.query.source, left), (&self.right, right)] {
            if !rows.is_empty() {
                source.add(batch(rows)).unwrap();
            }
        }
        let semi = plan.join_type == StreamJoinType::LeftSemi;
        let pairs = Arc::clone(&self.pairs);
        let sink = ForeachBatchSink::new(
            sink_id(),
            Arc::new(move |_: u64, batches: &[RecordBatch]| {
                let mut pairs = pairs.lock().unwrap();
                for batch in batches {
                    let id = |column: usize, row| {
                        let ids = batch.column(column).as_primitive::<Int64Type>();
                        ids.is_valid(row).then(|| ids.value(row))
                    };
                    let right = |row| if semi { None } else { id(5, row) };
                    pairs.extend((0..batch.num_rows()).map(|row| (id(2, row), right(row))));
                }
                Ok(())
            }),
        );
        let mut run = self.query.run(Arc::new(sink), StreamTrigger::AvailableNow);
        let sources: Vec<Arc<dyn StreamSource>> = vec![
            Arc::<MemorySource>::clone(&self.query.source),
            Arc::<MemorySource>::clone(&self.right),
        ];
        let root = PhysNode::StreamSymmetricJoin(Box::new(plan));
        run.lowered = lowered_over(root, sources, vec![0, 1, 2])?;
        run.sources = vec![memory_facts(0), memory_facts(1)];
        run.start.sources = PlanSources::Unnamed(2);
        run.start.state_backends = self.process.state.names();
        run.parallelism = 1;
        run.key_group_ranges = 1;
        let checks = self.process.checks_of(run.lowered.stateful());
        run_query(run, &checks, &Env::default(), |_| {}).await?;
        let mut pairs = std::mem::take(&mut *self.pairs.lock().unwrap());
        pairs.sort_unstable();
        Ok(pairs)
    }
}

async fn goes_on_from_both_sides(process: Process) {
    let joined = Joined::new(process);
    let inner = || interval(StreamJoinType::Inner);
    let first = joined.run(inner(), &[(100, 1, 1)], &[(105, 2, 20)]).await;
    assert_eq!(first.unwrap(), []);
    // Each side's new row meets the other side's old one.
    let second = joined.run(inner(), &[(101, 2, 2)], &[(106, 1, 10)]).await;
    assert_eq!(second.unwrap(), [(Some(1), Some(10)), (Some(2), Some(20))]);
    // No pair again, and no pair of the wrong time.
    let third = joined.run(inner(), &[(107, 1, 3)], &[(130, 2, 21)]).await;
    assert_eq!(third.unwrap(), []);
}

#[tokio::test]
async fn a_restarted_join_goes_on_from_both_sides() {
    goes_on_from_both_sides(Process::new()).await;
}

#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_restarted_join_goes_on_from_both_sides_durable_state() {
    // One instance holds the rows of both sides and the operator's own record.
    goes_on_from_both_sides(Process::durable(1)).await;
}

async fn returns_unmatched_rows_once(process: Process) {
    let joined = Joined::new(process);
    let outer = || interval(StreamJoinType::LeftOuter);
    let left = [(100, 1, 1), (101, 2, 2)];
    let first = joined.run(outer(), &left, &[(102, 1, 10)]).await;
    assert_eq!(first.unwrap(), [(Some(1), Some(10))]);
    // The watermark passes both rows; the match of the first was before the restart.
    let mut later = Vec::new();
    for at in [200, 201, 202] {
        let rows = [(at, 9, at)];
        later.extend(joined.run(outer(), &rows, &[(at, 8, at)]).await.unwrap());
    }
    assert_eq!(later, [(Some(2), None)]);
}

#[tokio::test]
async fn a_restarted_outer_join_returns_each_unmatched_row_once() {
    returns_unmatched_rows_once(Process::new()).await;
}

#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_restarted_outer_join_returns_each_unmatched_row_once_from_durable_state() {
    returns_unmatched_rows_once(Process::durable(1)).await;
}

/// `type-*` of the goldens: Spark stops where a side's rows without a match are needed and were not kept as such.
#[tokio::test]
async fn a_restart_as_another_join_type_stops_or_goes_on_as_in_spark() {
    use StreamJoinType::{FullOuter, Inner, LeftOuter, LeftSemi, RightOuter};
    for (from, to, runs) in [
        (Inner, LeftOuter, false),
        (Inner, RightOuter, false),
        (Inner, FullOuter, false),
        (Inner, LeftSemi, false),
        (LeftOuter, RightOuter, false),
        (LeftOuter, FullOuter, false),
        (LeftSemi, Inner, false),
        (LeftSemi, LeftOuter, false),
        (LeftOuter, Inner, true),
        (FullOuter, Inner, true),
    ] {
        let joined = Joined::new(Process::new());
        let first = joined.run(interval(from), &[(100, 1, 1)], &[]).await;
        assert_eq!(first.unwrap(), [], "{from:?} to {to:?}");
        let second = joined.run(interval(to), &[], &[(105, 1, 10)]).await;
        match second {
            Ok(pairs) => {
                assert!(runs, "{from:?} to {to:?} went on");
                assert_eq!(pairs, [(Some(1), Some(10))], "{from:?} to {to:?}");
            }
            Err(error) => assert!(!runs, "{from:?} to {to:?}: {error}"),
        }
    }
}

/// `cond-*` of the goldens: another interval reads the old rows, other key columns do not fit them.
#[tokio::test]
async fn a_restart_with_another_condition_stops_or_goes_on_as_in_spark() {
    let joined = Joined::new(Process::new());
    let inner = || interval(StreamJoinType::Inner);
    let first = joined.run(inner(), &[(100, 1, 1)], &[]).await;
    assert_eq!(first.unwrap(), []);

    let mut keys = inner();
    keys.keys.push(key(2));
    let error = joined.run(keys, &[], &[]).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::StateStoreKeySchemaNotCompatible,
        "{error}"
    );

    let mut narrow = inner();
    let StreamJoinBound::Time { left, right } = &mut narrow.bound else {
        panic!("an interval join");
    };
    for end in [&mut left.lower, &mut right.upper] {
        let end = end.as_mut().unwrap();
        end.offset_us /= 2;
    }
    let right = [(104, 1, 10), (106, 1, 11)];
    let second = joined.run(narrow, &[], &right).await;
    assert_eq!(second.unwrap(), [(Some(1), Some(10))]);
}
