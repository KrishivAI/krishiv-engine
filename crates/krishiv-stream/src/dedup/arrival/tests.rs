// SPDX-License-Identifier: Apache-2.0
//! The deduplication by arrival time. Spark has no such operator: what is expected here is what the design note
//! `0.4-cloudfiles-parity.md`, section 6, and the module's documentation say.

use std::collections::BTreeMap;
use std::ops::Range;

use arrow_array::{ArrayRef, StringArray, TimestampMicrosecondArray};
use arrow_schema::{Field, Schema};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::{MemoryBackend, StateSnapshot};
use krishiv_types::stream::{QueryId, TaskId};

use super::*;
use crate::state_layout::test_layout;

const HOUR: i64 = 3_600_000_000;

/// A row: two key columns and a value.
type Row<'a> = (Option<&'a str>, Option<&'a str>, &'a str);

fn schema() -> SchemaRef {
    let time = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("a", ArrowType::Utf8, true),
        Field::new("b", ArrowType::Utf8, true),
        Field::new("v", ArrowType::Utf8, true),
        Field::new("_krishiv_arrival", time, false),
    ]))
}

fn batch(arrivals: &[i64], rows: &[Row<'_>]) -> RecordBatch {
    let text = |pick: fn(&Row<'_>) -> Option<String>| {
        Arc::new(rows.iter().map(pick).collect::<StringArray>()) as ArrayRef
    };
    let times = TimestampMicrosecondArray::from(arrivals.to_vec()).with_timezone("UTC");
    let columns = vec![
        text(|r| r.0.map(String::from)),
        text(|r| r.1.map(String::from)),
        text(|r| Some(r.2.to_owned())),
        Arc::new(times),
    ];
    RecordBatch::try_new(schema(), columns).expect("a batch")
}

/// Remembers the first key column, or both, for an hour.
fn spec(backend: &Arc<MemoryBackend>, keys: usize, restore: &[StateSnapshot]) -> ArrivalDedupSpec {
    let key = |ordinal| DedupKeyPart {
        ordinal,
        field: None,
        data_type: DataType::String,
    };
    let keys: Vec<DedupKeyPart> = (0..keys).map(key).collect();
    let names = ArrivalDedup::state_names(&keys, HOUR).expect("the names");
    ArrivalDedupSpec {
        operator: StateOperatorId(3),
        schema: schema(),
        keys,
        window_us: HOUR,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&names),
        restore: RestoreFrom::for_tests(restore),
    }
}

fn context(memory: Option<usize>, key_groups: Range<u32>) -> StreamTaskContext {
    let exec = match memory {
        Some(limit) => limited_task_context(limit),
        None => standalone_task_context(),
    };
    StreamTaskContext {
        query: QueryId(1),
        released: crate::ReleasedThrough::default(),
        writer: crate::WriterId([1; 16]),
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 0,
        conf: Arc::default(),
        key_groups,
        first_epoch: krishiv_types::stream::EpochId(0),
        exec: exec.expect("a task context"),
    }
}

struct Run {
    op: ArrivalDedup,
    local: LocalState,
    epoch: u64,
}

impl Run {
    async fn new(keys: usize) -> Self {
        Self::with(spec(&Arc::default(), keys, &[]), None, 0).await
    }

    async fn with(spec: ArrivalDedupSpec, memory: Option<usize>, epoch: u64) -> Self {
        let op = ArrivalDedup::new(spec).expect("an operator");
        let context = context(memory, 0..KEY_GROUPS);
        let local = op.local_state(&context).await.expect("a task");
        Self { op, local, epoch }
    }

    async fn emit(&mut self, trigger: EmitTrigger) -> Result<EmitStep> {
        self.op.emit(&trigger, &mut self.local).await
    }

    /// Starts the next epoch, with a watermark that must not matter.
    async fn begin(&mut self) {
        self.epoch += 1;
        let epoch = EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: i64::MAX,
                for_eviction_us: i64::MAX,
            },
        };
        let start = EmitTrigger::EpochStart(Arc::new(epoch));
        self.emit(start).await.expect("an epoch");
    }

    async fn end(&mut self) -> Vec<StateSnapshot> {
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(self.epoch),
            kind: BarrierKind::Checkpoint,
        });
        match self.emit(barrier).await.expect("a barrier") {
            EmitStep::Done(Some(snapshots)) => snapshots,
            _ => panic!("no snapshots"),
        }
    }

    async fn try_push(&mut self, data: RecordBatch) -> Result<OperatorOutput> {
        let batch = Batch::new(data);
        let local = &mut self.local;
        self.op.prefetch(0, &batch, 1 << 20, local).await?;
        self.op.process(0, &batch, local)
    }

    /// The values that pass of rows that all arrive at `arrival`, within an epoch.
    async fn push(&mut self, arrival: i64, rows: &[Row<'_>]) -> Vec<String> {
        let data = batch(&vec![arrival; rows.len()], rows);
        match self.try_push(data).await.expect("a processed batch") {
            OperatorOutput::NeedMoreInput(out) => values(out.as_ref()),
            _ => panic!("the operator wants something else"),
        }
    }

    /// An epoch of its own for rows with only the first key column.
    async fn epoch(&mut self, arrival: i64, rows: &[(&str, &str)]) -> Vec<String> {
        self.begin().await;
        let rows: Vec<Row<'_>> = rows.iter().map(|r| (Some(r.0), None, r.1)).collect();
        let passed = self.push(arrival, &rows).await;
        self.end().await;
        passed
    }
}

fn values(out: Option<&Batch>) -> Vec<String> {
    let Some(out) = out else {
        return Vec::new();
    };
    assert_eq!(out.data().num_columns(), 3, "the arrival time is removed");
    let values = out.data().column(2).as_string::<i32>();
    values.iter().flatten().map(String::from).collect()
}

#[tokio::test]
async fn only_the_first_row_of_a_key_passes_within_the_window() {
    let mut run = Run::new(1).await;
    assert_eq!(
        run.epoch(0, &[("x", "1"), ("x", "2"), ("y", "3")]).await,
        ["1", "3"]
    );
    assert_eq!(run.epoch(HOUR / 2, &[("x", "4"), ("z", "5")]).await, ["5"]);
    let counters = run.op.counters(&mut run.local).expect("counters");
    assert_eq!((counters.stored_rows, counters.duplicate_rows), (3, 2));
}

/// A key that comes back at the end of the window or later is new, also when nothing arrived in between.
#[tokio::test]
async fn a_key_is_new_again_at_the_end_of_its_window() {
    let mut run = Run::new(1).await;
    assert_eq!(run.epoch(0, &[("x", "1"), ("y", "2")]).await, ["1", "2"]);
    assert_eq!(run.epoch(HOUR - 1, &[("x", "3")]).await, [""; 0]);
    assert_eq!(run.epoch(HOUR, &[("x", "4"), ("x", "5")]).await, ["4"]);
    assert_eq!(
        run.epoch(5 * HOUR, &[("x", "6"), ("y", "7")]).await,
        ["6", "7"]
    );
}

/// The window starts at the first row, and a row that was dropped does not start it again.
#[tokio::test]
async fn a_dropped_row_does_not_extend_the_window() {
    let mut run = Run::new(1).await;
    assert_eq!(run.epoch(0, &[("x", "1")]).await, ["1"]);
    assert_eq!(run.epoch(HOUR / 2, &[("x", "2")]).await, [""; 0]);
    assert_eq!(run.epoch(HOUR, &[("x", "3")]).await, ["3"]);
}

#[tokio::test]
async fn a_row_with_a_null_in_any_key_column_always_passes() {
    let mut run = Run::new(2).await;
    run.begin().await;
    let rows = [
        (Some("x"), Some("1"), "keyed"),
        (Some("x"), None, "half"),
        (None, None, "none"),
        (Some("x"), Some("1"), "again"),
    ];
    assert_eq!(run.push(0, &rows).await, ["keyed", "half", "none"]);
    // Without any key in the batch.
    assert_eq!(run.push(0, &rows[1..3]).await, ["half", "none"]);
    run.end().await;
    run.begin().await;
    assert_eq!(run.push(1, &rows).await, ["half", "none"]);
}

#[tokio::test]
async fn several_batches_of_an_epoch_and_an_empty_one() {
    let mut run = Run::new(1).await;
    run.begin().await;
    assert_eq!(run.push(0, &[(Some("x"), None, "1")]).await, ["1"]);
    assert_eq!(run.push(0, &[]).await, [""; 0]);
    assert_eq!(run.push(0, &[(Some("x"), None, "2")]).await, [""; 0]);
    run.end().await;
}

/// The first batch after a restart evicts by its own arrival time, so the window is the same as without the restart.
#[tokio::test]
async fn a_restart_keeps_the_keys_and_their_windows() {
    for (arrival, passed) in [(HOUR - 1, vec!["3"]), (HOUR, vec!["2", "3"])] {
        let backend = Arc::default();
        let mut run = Run::with(spec(&backend, 1, &[]), None, 0).await;
        run.begin().await;
        assert_eq!(run.push(0, &[(Some("x"), None, "1")]).await, ["1"]);
        let snapshots = run.end().await;
        let epoch = run.epoch;
        drop(run);
        let mut run = Run::with(spec(&backend, 1, &snapshots), None, epoch).await;
        assert_eq!(run.epoch(arrival, &[("x", "2"), ("y", "3")]).await, passed);
    }
}

/// The driver frees memory and offers the same batch again, without another prefetch.
#[tokio::test]
async fn a_batch_that_does_not_fit_stays_open() {
    let mut run = Run::with(spec(&Arc::default(), 1, &[]), Some(64), 0).await;
    run.begin().await;
    let data = batch(
        &[0; 3],
        &[
            (Some("x"), None, "1"),
            (Some("y"), None, "2"),
            (None, None, "3"),
        ],
    );
    let first = run.try_push(data.clone()).await.expect("an answer");
    assert!(matches!(first, OperatorOutput::NeedMemory { .. }));
    let again = run.op.process(0, &Batch::new(data), &mut run.local);
    assert!(matches!(again, Ok(OperatorOutput::NeedMemory { .. })));
    let barrier = EmitTrigger::Barrier(BarrierFrame {
        epoch: EpochId(1),
        kind: BarrierKind::Checkpoint,
    });
    assert!(run.emit(barrier).await.is_err(), "the batch is still open");
}

#[tokio::test]
async fn input_that_no_file_source_makes_is_refused() {
    let row = (Some("x"), None, "1");
    let mut run = Run::new(1).await;
    assert!(run.try_push(batch(&[0], &[row])).await.is_err(), "no epoch");
    let mut run = Run::new(1).await;
    run.begin().await;
    assert!(
        run.try_push(batch(&[0, 1], &[row, row])).await.is_err(),
        "two times"
    );
    let mut run = Run::new(1).await;
    run.begin().await;
    assert_eq!(run.push(5, &[row]).await, ["1"]);
    assert!(
        run.try_push(batch(&[4], &[row])).await.is_err(),
        "back in time"
    );
    let looked_up = Run::new(1).await;
    let Run { op, mut local, .. } = looked_up;
    assert!(
        op.process(0, &Batch::new(batch(&[0], &[row])), &mut local)
            .is_err()
    );
}

#[test]
fn a_spec_without_window_key_or_arrival_time_is_refused() {
    let good = || spec(&Arc::default(), 1, &[]);
    assert!(ArrivalDedup::new(good()).is_ok());
    let window_us = 0;
    assert!(
        ArrivalDedup::new(ArrivalDedupSpec {
            window_us,
            ..good()
        })
        .is_err()
    );
    let keys = Vec::new();
    assert!(ArrivalDedup::new(ArrivalDedupSpec { keys, ..good() }).is_err());
    // The arrival time itself.
    assert!(ArrivalDedup::new(spec(&Arc::default(), 4, &[])).is_err());
    let schema = Arc::new(schema().project(&[0, 1, 2]).expect("a schema"));
    assert!(ArrivalDedup::new(ArrivalDedupSpec { schema, ..good() }).is_err());
}

/// Against a reference, over arrival times with gaps shorter and longer than the window.
#[tokio::test]
async fn it_agrees_with_a_reference() {
    let mut run = Run::new(1).await;
    let mut first: BTreeMap<String, i64> = BTreeMap::new();
    let (mut arrival, mut seed) = (0, 7_u64);
    for epoch in 0..60 {
        let mut next = |below: u64| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % below
        };
        arrival += i64::try_from(next(5)).expect("small") * HOUR / 4;
        let rows: Vec<(String, String)> = (0..next(6))
            .map(|row| (format!("k{}", next(8)), format!("{epoch}-{row}")))
            .collect();
        let mut expected = Vec::new();
        for (key, value) in &rows {
            if first.get(key).is_none_or(|&at| arrival >= at + HOUR) {
                first.insert(key.clone(), arrival);
                expected.push(value.clone());
            }
        }
        let rows: Vec<(&str, &str)> = rows.iter().map(|(k, v)| (&**k, &**v)).collect();
        assert_eq!(run.epoch(arrival, &rows).await, expected, "epoch {epoch}");
    }
}
