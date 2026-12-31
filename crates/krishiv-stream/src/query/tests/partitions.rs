// SPDX-License-Identifier: Apache-2.0
//! `run_query` of real stateful plans that restart with another number of state partitions: the rows
//! are the ones a query that never changed its count gives.

use arrow_array::TimestampMicrosecondArray;
use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_exec::aggregate::AggregateExpr;
use krishiv_exec::physical::{
    PhysNode, StreamDedupKey, StreamDedupKind, StreamDedupPlan, StreamDedupTime,
};
use krishiv_types::DataType;

use super::stateful::{Process, newest_manifest};
use super::*;
use crate::lower::tests::{aggregated, lowered_as, watermark};
use crate::plan_check::{Matching, OnDefinitionChange};
use crate::recovery::{StatePlan, StateStart};

const SECOND_US: i64 = 1_000_000;

/// The rows of each epoch, sorted.
type Epochs = Arc<Mutex<Vec<Vec<Vec<i64>>>>>;

/// A `foreachBatch` that keeps the rows of longs or timestamps.
fn keeping(epochs: &Epochs) -> Arc<dyn StreamSink> {
    let epochs = Arc::clone(epochs);
    Arc::new(ForeachBatchSink::new(
        sink_id(),
        Arc::new(move |_: u64, batches: &[RecordBatch]| {
            let mut rows = Vec::new();
            for batch in batches {
                let columns: Vec<Vec<i64>> = (batch.columns().iter())
                    .map(|c| match c.as_primitive_opt::<Int64Type>() {
                        Some(longs) => longs.values().to_vec(),
                        None => {
                            let times = c.as_primitive::<TimestampMicrosecondType>();
                            times.values().iter().map(|t| t / SECOND_US).collect()
                        }
                    })
                    .collect();
                rows.extend((0..batch.num_rows()).map(|r| columns.iter().map(|c| c[r]).collect()));
            }
            rows.sort_unstable();
            epochs.lock().unwrap().push(rows);
            Ok(())
        }),
    ))
}

/// Reads what the source has with `root` in the `repartition` partitions; returns the epochs' rows and
/// the warnings.
async fn run(
    process: &Process,
    query: &Query,
    root: &PhysNode,
    configured: u32,
    repartition: Option<u32>,
) -> (Vec<Vec<Vec<i64>>>, Vec<String>) {
    let epochs = Epochs::default();
    let mut run = query.run(keeping(&epochs), StreamTrigger::AvailableNow);
    let source: Arc<dyn StreamSource> = Arc::<MemorySource>::clone(&query.source);
    run.lowered = lowered_as(root.clone(), source, vec![0], OutputMode::Update).unwrap();
    run.parallelism = 1;
    run.start.state_backends = process.state.names();
    let plan = StatePlan {
        query: QueryId(7),
        operators: run.lowered.stateful(),
        matching: Matching::Ordinal,
        schema_check: true,
        on_definition_change: OnDefinitionChange::Error,
        partitions: configured,
        repartition,
        fall_back: run.lowered.fall_back_facts("memory"),
        sources: Vec::new(),
    };
    let checks = StateStart::new(
        process.state.clone(),
        plan,
        Arc::clone(&process.budget),
        Arc::clone(&process.pool),
        None,
    );
    let env = Env::default();
    let end = run_query(run, &checks, &env, |_| {}).await.unwrap();
    assert_eq!(end, DriveEnd::Terminated);
    let rows = epochs.lock().unwrap().clone();
    (rows, env.warns.into_inner().unwrap())
}

/// Runs `root` once per input, over the partitions `counts` gives, and over one partition throughout:
/// every epoch has the same rows, and each checkpoint has the state of its own partitions only.
async fn gives_the_rows_of_one_partition(
    process: impl Fn() -> Process,
    query: impl Fn() -> Query,
    root: &PhysNode,
    inputs: &[RecordBatch],
    counts: &[u32],
) -> Vec<Vec<Vec<Vec<i64>>>> {
    assert_eq!(inputs.len(), counts.len());
    let (one, many) = ((process(), query()), (process(), query()));
    let mut all = Vec::new();
    for (input, count) in inputs.iter().zip(counts) {
        one.1.source.add(input.clone()).unwrap();
        many.1.source.add(input.clone()).unwrap();
        let (expected, _) = run(&one.0, &one.1, root, 1, None).await;
        let (rows, warns) = run(&many.0, &many.1, root, 1, Some(*count)).await;
        assert_eq!(rows, expected, "in {count} partitions");
        assert!(warns.is_empty(), "{warns:?}");

        let manifest = newest_manifest(&many.1).await;
        assert_eq!(manifest.key_group_ranges, *count);
        for (id, operator) in &manifest.operators {
            let states = operator.descriptor.states.len();
            let partitions = usize::try_from(*count).unwrap();
            assert_eq!(manifest.state[id].len(), states * partitions);
        }
        assert_eq!(many.0.budget.reserved(), 0);
        assert_eq!(many.0.pool.reserved(), 0);
        all.push(rows);
    }
    all
}

/// The counts of the design, a second change after the first among them.
const COUNTS: [u32; 5] = [3, 8, 3, 1, 5];

async fn a_count_per_key(process: impl Fn() -> Process) {
    let inputs: Vec<_> = (0..5)
        .map(|run| rows(&(0..100 + run).chain(0..run * 10).collect::<Vec<_>>()))
        .collect();
    let root = aggregated(vec![AggregateExpr::count_star("c")]);
    let seen = gives_the_rows_of_one_partition(process, Query::new, &root, &inputs, &COUNTS).await;
    // Key 0 came once in each run and once more in every run but the first.
    let last = seen.last().unwrap().iter().flatten();
    let key_0: Vec<_> = last.filter(|row| row[0] == 0).collect();
    assert_eq!(key_0, [&[0, 9]]);
}

#[tokio::test]
async fn an_aggregate_goes_on_in_another_number_of_partitions() {
    a_count_per_key(Process::new).await;
}

#[cfg(feature = "test-store")]
#[tokio::test]
async fn a_durable_aggregate_goes_on_in_another_number_of_partitions() {
    a_count_per_key(|| Process::durable(16)).await;
}

fn seconds(seconds: &[i64]) -> RecordBatch {
    let times: TimestampMicrosecondArray = seconds.iter().map(|s| Some(s * SECOND_US)).collect();
    RecordBatch::try_new(times_schema(), vec![Arc::new(times)]).unwrap()
}

fn times_schema() -> SchemaRef {
    let time = ArrowType::Timestamp(TimeUnit::Microsecond, None);
    Arc::new(Schema::new(vec![Field::new("t", time, true)]))
}

/// Event times are read behind the exchange, and the watermark they give evicts in every partition.
async fn a_deduplication_within_the_watermark(process: impl Fn() -> Process) {
    let root = PhysNode::StreamDedup(StreamDedupPlan {
        operator_id: krishiv_exec::physical::OperatorId(7),
        input: Box::new(watermark(0, leaf(), 10_000)),
        keys: vec![StreamDedupKey {
            column: 0,
            field: None,
            data_type: DataType::Timestamp,
        }],
        time: Some(StreamDedupTime {
            column: 0,
            window: false,
        }),
        kind: StreamDedupKind::WithinWatermark {
            delay_us: 10 * SECOND_US,
        },
    });
    let query = || Query {
        source: Arc::new(MemorySource::new(SourceId(0), times_schema())),
        ..Query::new()
    };
    let first: Vec<i64> = (100..140).collect();
    let inputs = [
        seconds(&first),
        // All seen, but 140; the times before 130 are late.
        seconds(&(100..141).collect::<Vec<_>>()),
        seconds(&[139, 140, 200]),
        // Late behind 190.
        seconds(&[139, 140, 195, 200]),
        seconds(&[195, 201]),
    ];
    let seen = gives_the_rows_of_one_partition(process, query, &root, &inputs, &COUNTS).await;
    let passed: Vec<Vec<i64>> = (seen.iter())
        .map(|epochs| epochs.iter().flatten().map(|row| row[0]).collect())
        .collect();
    assert_eq!(passed, [first, vec![140], vec![200], vec![195], vec![201]]);
}

#[tokio::test]
async fn a_deduplication_goes_on_in_another_number_of_partitions() {
    a_deduplication_within_the_watermark(Process::new).await;
}

#[cfg(feature = "test-store")]
#[tokio::test]
async fn a_durable_deduplication_goes_on_in_another_number_of_partitions() {
    a_deduplication_within_the_watermark(|| Process::durable(16)).await;
}

/// The configured count alone changes nothing: the checkpoint's is kept, with a warning.
#[tokio::test]
async fn another_configured_count_only_warns() {
    let (process, query) = (Process::new(), Query::new());
    let root = aggregated(vec![AggregateExpr::count_star("c")]);
    query.source.add(rows(&[1, 2])).unwrap();
    run(&process, &query, &root, 1, Some(3)).await;
    query.source.add(rows(&[2])).unwrap();
    let (seen, warns) = run(&process, &query, &root, 8, None).await;
    assert_eq!(seen.concat(), [[2, 2]]);
    assert_eq!(newest_manifest(&query).await.key_group_ranges, 3);
    assert!(
        matches!(&warns[..], [w] if w.contains("3 state partitions") && w.contains("configured 8")),
        "{warns:?}"
    );
}
