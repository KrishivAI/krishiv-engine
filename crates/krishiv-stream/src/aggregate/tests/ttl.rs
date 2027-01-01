// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY` with a state TTL: a group leaves after the TTL and the next row of its keys starts a fresh one.

use arrow_array::TimestampMicrosecondArray;
use arrow_schema::TimeUnit;
use krishiv_state::StateSlot;

use super::*;
use crate::ttl::StateTtl;
use crate::ttl::buffered::is_ttl_key;

const SECOND: i64 = 1_000_000;

const CLOCKS: [TtlClock; 2] = [TtlClock::Event, TtlClock::Processing];

/// A row: its key, its value and its event time in seconds.
type Timed<'a> = (Option<&'a str>, i32, Option<i64>);

fn timed_schema() -> SchemaRef {
    let time = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Utf8, true),
        Field::new("v", ArrowType::Int32, true),
        Field::new("t", time, true),
    ]))
}

fn timed(rows: &[Timed<'_>]) -> RecordBatch {
    let keys: StringArray = rows.iter().map(|row| row.0).collect();
    let values: Int32Array = rows.iter().map(|row| Some(row.1)).collect();
    let times: TimestampMicrosecondArray = rows.iter().map(|r| r.2.map(|t| t * SECOND)).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(keys),
        Arc::new(values),
        Arc::new(times.with_timezone("UTC")),
    ];
    RecordBatch::try_new(timed_schema(), columns).expect("a batch")
}

/// A TTL of 10 seconds.
fn ten(clock: TtlClock) -> Option<StateTtl> {
    Some(StateTtl {
        duration_us: 10 * SECOND,
        clock,
    })
}

/// `count(*) AS c, sum(v) AS s` by `k` or over all rows, with the TTLs `start`.
fn ttl_spec(backend: &Arc<MemoryBackend>, keyed: bool, start: TtlStart) -> StreamAggregateSpec {
    let plain = spec(backend, keyed, Update);
    let keys: &[usize] = if keyed { &[0] } else { &[] };
    let aggregates = plain.aggregate.aggregates;
    StreamAggregateSpec {
        event_time: Some(2),
        ttl: start,
        ..spec_of(backend, timed_schema(), keys, aggregates, Update)
    }
}

/// The TTL of a query's first start.
fn first(clock: TtlClock) -> TtlStart {
    TtlStart {
        ttl: ten(clock),
        previous: None,
    }
}

/// The result row of a group.
fn group(key: &str, count: i64, sum: i64) -> Value {
    json!({"k": key, "c": count, "s": sum})
}

/// The operator started again from `restore`, whose checkpoint had the TTL `previous`.
async fn restart(
    spec: &StreamAggregateSpec,
    restore: &[StateSnapshot],
    ttl: Option<StateTtl>,
    previous: Option<StateTtl>,
) -> Run {
    let mut run = Run::new(StreamAggregateSpec {
        restore: RestoreFrom::for_tests(restore),
        ttl: TtlStart { ttl, previous },
        ..spec.clone()
    })
    .await;
    run.epoch = restore.iter().map(|s| s.epoch.0).max().unwrap_or(0);
    run
}

impl Run {
    /// Starts the next epoch at `seconds` of both clocks.
    async fn begin_ttl(&mut self, seconds: i64) {
        self.epoch += 1;
        let epoch = EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: seconds * SECOND,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: seconds * SECOND,
            },
        };
        self.emit(EmitTrigger::EpochStart(Arc::new(epoch)))
            .await
            .expect("an epoch");
    }

    /// One epoch at `seconds` with one batch: its result.
    async fn at(&mut self, seconds: i64, input: &[Timed<'_>], kind: BarrierKind) -> Vec<Value> {
        self.begin_ttl(seconds).await;
        self.push(timed(input)).await;
        json_rows(&self.barrier(kind).await.batches)
    }

    /// An epoch without rows and its checkpoint.
    async fn checkpoint_at(&mut self, seconds: i64) -> Vec<StateSnapshot> {
        self.begin_ttl(seconds).await;
        let emitted = self.barrier(BarrierKind::Checkpoint).await;
        emitted.snapshots.expect("snapshots")
    }

    /// The committed groups, and how many keys of the TTL's index there are.
    async fn committed(&mut self) -> (usize, usize) {
        let slot: StateSlot = self.op.place.slot;
        let task = self.task();
        let (mut entries, mut index) = (0, 0);
        for group in task.groups.clone() {
            let group = KeyGroup::new(group).expect("a group");
            let (from, to) = (slot_start(group, slot), slot_end(group, slot));
            let mut found = task
                .handle
                .scan_range(KeyRef(&from), KeyRef(&to), LAST_COMMIT);
            while let Some(entry) = found.next().await {
                if is_ttl_key(&entry.expect("an entry").0) {
                    index += 1;
                } else {
                    entries += 1;
                }
            }
        }
        (entries, index)
    }
}

/// T6.
#[tokio::test]
async fn a_row_after_the_expiry_starts_a_fresh_group() {
    for clock in CLOCKS {
        for kind in [BarrierKind::EpochOnly, BarrierKind::Checkpoint] {
            let backend = Arc::new(MemoryBackend::new());
            let mut run = Run::new(ttl_spec(&backend, true, first(clock))).await;
            let out = run.at(1, &[(Some("a"), 1, Some(1))], kind).await;
            assert_eq!(out, [group("a", 1, 1)]);
            // Another row keeps the group: it now expires at 20.
            let out = run.at(10, &[(Some("a"), 2, Some(10))], kind).await;
            assert_eq!(out, [group("a", 2, 3)]);
            let out = run.at(19, &[(Some("b"), 7, Some(19))], kind).await;
            assert_eq!(out, [group("b", 1, 7)]);
            let out = run.at(20, &[(Some("a"), 4, Some(20))], kind).await;
            assert_eq!(out, [group("a", 1, 4)], "{clock:?} {kind:?}");
            // `a` came back before the sweep and is not removed by it; `b` is.
            run.checkpoint_at(29).await;
            assert_eq!(run.committed().await, (1, 1));
            run.checkpoint_at(30).await;
            assert_eq!(run.committed().await, (0, 0));
            let expired = run.op.expired_groups(&mut run.local).expect("the task");
            assert_eq!(expired, 2, "{clock:?} {kind:?}");
            assert_eq!(run.task().memory.size(), 0);
        }
    }
}

/// The result of an epoch does not depend on how its rows were cut into batches.
#[tokio::test]
async fn rows_that_have_expired_as_they_come_are_one_result_and_are_not_remembered() {
    let input = [
        (Some("a"), 1, Some(5)),
        (Some("a"), 2, Some(7)),
        (Some("a"), 4, Some(6)),
        (Some("b"), 1, Some(5)),
        (Some("b"), 2, Some(25)),
        (Some("b"), 4, Some(6)),
    ];
    for size in 1..=input.len() {
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(ttl_spec(&backend, true, first(TtlClock::Event))).await;
        run.begin_ttl(30).await;
        for batch in input.chunks(size) {
            run.push(timed(batch)).await;
        }
        let emitted = run.barrier(BarrierKind::Checkpoint).await;
        assert_eq!(
            json_rows(&emitted.batches),
            [group("a", 3, 7), group("b", 3, 7)],
            "{size} rows in a batch"
        );
        assert_eq!(run.committed().await, (1, 1), "{size} rows in a batch");
        let next = [(Some("a"), 8, Some(31)), (Some("b"), 8, Some(31))];
        let out = run.at(31, &next, BarrierKind::Checkpoint).await;
        assert_eq!(out, [group("a", 1, 8), group("b", 4, 15)]);
    }
}

/// The groups of an epoch without a checkpoint stay in the overlay; the next epoch must not use the expired ones.
#[tokio::test]
async fn an_expired_group_of_an_earlier_epoch_is_not_used() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(ttl_spec(&backend, true, first(TtlClock::Event))).await;
    let kind = BarrierKind::EpochOnly;
    for value in [1, 2] {
        let out = run.at(30, &[(Some("a"), value, Some(5))], kind).await;
        assert_eq!(out, [group("a", 1, i64::from(value))]);
    }
}

#[tokio::test]
async fn the_newest_event_time_of_a_group_counts() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(ttl_spec(&backend, true, first(TtlClock::Event))).await;
    let kind = BarrierKind::Checkpoint;
    let input = [(Some("a"), 1, Some(9)), (Some("a"), 1, Some(3))];
    run.at(1, &input, kind).await;
    // An older row does not take time away from the group, which expires at 19.
    let out = run.at(2, &[(Some("a"), 1, Some(4))], kind).await;
    assert_eq!(out, [group("a", 3, 3)]);
    assert_eq!(run.committed().await, (1, 1));
    let out = run.at(18, &[(Some("a"), 1, Some(2))], kind).await;
    assert_eq!(out, [group("a", 4, 4)]);
    let out = run.at(19, &[(Some("a"), 1, Some(19))], kind).await;
    assert_eq!(out, [group("a", 1, 1)]);
}

#[tokio::test]
async fn a_row_without_an_event_time_counts_from_the_watermark() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(ttl_spec(&backend, true, first(TtlClock::Event))).await;
    let kind = BarrierKind::Checkpoint;
    run.at(5, &[(Some("a"), 1, None)], kind).await;
    let out = run.at(14, &[(Some("a"), 1, None)], kind).await;
    assert_eq!(out, [group("a", 2, 2)]);
    let out = run.at(24, &[(Some("a"), 1, None)], kind).await;
    assert_eq!(out, [group("a", 1, 1)]);
}

/// T2: a kill after the sweep and before the commit, then the same epochs again.
#[tokio::test]
async fn a_replay_expires_the_same_groups() {
    for clock in CLOCKS {
        let backend = Arc::new(MemoryBackend::new());
        let spec = ttl_spec(&backend, true, first(clock));
        let mut run = Run::new(spec.clone()).await;
        run.begin_ttl(1).await;
        let input = [(Some("a"), 1, Some(1)), (Some("b"), 1, Some(1))];
        run.push(timed(&input)).await;
        let emitted = run.barrier(BarrierKind::Checkpoint).await;
        let restore = emitted.snapshots.expect("snapshots");
        let mut runs = Vec::new();
        for _ in 0..2 {
            let mut run = restart(&spec, &restore, ten(clock), ten(clock)).await;
            let input = [(Some("b"), 2, Some(10))];
            let mut out = run.at(10, &input, BarrierKind::EpochOnly).await;
            run.begin_ttl(11).await;
            let input = [(Some("b"), 4, Some(11)), (Some("c"), 4, Some(11))];
            run.push(timed(&input)).await;
            // The sweep without the commit that follows it.
            let task = run.task();
            let overlay = &mut task.overlay;
            let sweep = (task.ttl).sweep(task.handle.as_mut(), overlay, &task.groups, task.now_us);
            assert_eq!(sweep.await.expect("a sweep"), 1, "{clock:?}");
            out.extend(json_rows(
                &run.barrier(BarrierKind::EpochOnly).await.batches,
            ));
            runs.push(out);
        }
        assert_eq!(
            runs[0],
            [group("b", 2, 3), group("b", 3, 7), group("c", 1, 4)],
            "{clock:?}"
        );
        assert_eq!(runs[0], runs[1], "{clock:?}");
    }
}

/// T3: off, where the groups and complete mode work as without a TTL, and on again.
#[tokio::test]
async fn a_restart_can_turn_the_ttl_off_and_on_again() {
    for clock in CLOCKS {
        for (off, again_clock) in [Update, Complete]
            .into_iter()
            .flat_map(|off| CLOCKS.map(|again| (off, again)))
        {
            let backend = Arc::new(MemoryBackend::new());
            let spec = ttl_spec(&backend, true, first(clock));
            let mut run = Run::new(spec.clone()).await;
            let input = [(Some("a"), 1, Some(1)), (Some("b"), 1, Some(1))];
            run.at(1, &input, BarrierKind::EpochOnly).await;
            let restore = run.checkpoint_at(2).await;
            assert_eq!(run.committed().await, (2, 2));

            let without = StreamAggregateSpec {
                output: off,
                ..spec.clone()
            };
            let mut run = restart(&without, &restore, None, ten(clock)).await;
            let out = run
                .at(50, &[(Some("a"), 2, Some(50))], BarrierKind::EpochOnly)
                .await;
            let mut expected = vec![group("a", 2, 3)];
            if off == Complete {
                expected.push(group("b", 1, 1));
            }
            assert_eq!(out, expected);
            let restore = run.checkpoint_at(51).await;

            // `b` kept its stamp, which only the same clock understands; `a` was written without one.
            let mut run = restart(&spec, &restore, ten(again_clock), None).await;
            let input = [(Some("a"), 4, Some(60)), (Some("b"), 4, Some(60))];
            let out = run.at(60, &input, BarrierKind::Checkpoint).await;
            let b = if again_clock == clock {
                group("b", 1, 4)
            } else {
                group("b", 2, 5)
            };
            assert_eq!(out, [group("a", 3, 7), b], "{clock:?} {again_clock:?}");
            // Both were written under the TTL now.
            assert_eq!(run.committed().await, (2, 2));
            run.checkpoint_at(70).await;
            assert_eq!(run.committed().await, (0, 0));
        }
    }
}

/// T3: the stamps keep the duration they were written with.
#[tokio::test]
async fn another_duration_holds_from_the_next_write() {
    let backend = Arc::new(MemoryBackend::new());
    let clock = TtlClock::Processing;
    let spec = ttl_spec(&backend, true, first(clock));
    let mut run = Run::new(spec.clone()).await;
    let input = [(Some("a"), 1, None), (Some("b"), 1, None)];
    run.at(1, &input, BarrierKind::EpochOnly).await;
    let restore = run.checkpoint_at(1).await;
    let long = Some(StateTtl {
        duration_us: 100 * SECOND,
        clock,
    });
    let mut run = restart(&spec, &restore, long, ten(clock)).await;
    let kind = BarrierKind::Checkpoint;
    let out = run.at(10, &[(Some("a"), 1, None)], kind).await;
    assert_eq!(out, [group("a", 2, 2)]);
    let input = [(Some("a"), 1, None), (Some("b"), 1, None)];
    let out = run.at(50, &input, kind).await;
    assert_eq!(out, [group("a", 3, 3), group("b", 1, 1)]);
}

#[tokio::test]
async fn another_clock_is_refused_at_the_start() {
    let backend = Arc::new(MemoryBackend::new());
    let start = TtlStart {
        ttl: ten(TtlClock::Event),
        previous: ten(TtlClock::Processing),
    };
    let op = StreamAggregate::new(ttl_spec(&backend, true, start)).expect("an operator");
    let started = op.local_state(&context(None, 0..KEY_GROUPS)).await;
    let error = started.err().expect("a refusal");
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STATE_TTL_CLOCK_CHANGED"
    );
}

#[test]
fn a_ttl_that_cannot_work_is_refused() {
    let backend = Arc::new(MemoryBackend::new());
    let refused = |spec| {
        let error = StreamAggregate::new(spec).err().expect("a refusal");
        error.error_class().name().to_owned()
    };
    for clock in CLOCKS {
        let complete = StreamAggregateSpec {
            output: Complete,
            ..ttl_spec(&backend, true, first(clock))
        };
        assert_eq!(refused(complete), "KRISHIV_STATE_TTL_COMPLETE_MODE");
    }
    let timeless = |clock| StreamAggregateSpec {
        event_time: None,
        ..ttl_spec(&backend, true, first(clock))
    };
    assert_eq!(
        refused(timeless(TtlClock::Event)),
        "KRISHIV_STATE_TTL_NEEDS_WATERMARK"
    );
    assert!(StreamAggregate::new(timeless(TtlClock::Processing)).is_ok());
}

/// Its state is one row, whatever comes, and Spark's result of an empty input is that row.
#[tokio::test]
async fn the_group_of_an_aggregate_without_keys_does_not_expire() {
    for clock in CLOCKS {
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(ttl_spec(&backend, false, first(clock))).await;
        assert_eq!(run.op.no_data_epoch(), NoDataEpoch::Never);
        let kind = BarrierKind::Checkpoint;
        run.at(1, &[(None, 1, Some(1))], kind).await;
        let out = run.at(90, &[(None, 1, Some(90))], kind).await;
        assert_eq!(out, [json!({"c": 2, "s": 2})]);
        assert_eq!(run.committed().await, (1, 0));
    }
}

#[test]
fn a_ttl_asks_for_epochs_without_data() {
    let backend = Arc::new(MemoryBackend::new());
    for (start, expected) in [
        (TtlStart::default(), NoDataEpoch::Never),
        (first(TtlClock::Processing), NoDataEpoch::Always),
        (first(TtlClock::Event), NoDataEpoch::OnWatermarkAdvance),
    ] {
        let op = StreamAggregate::new(ttl_spec(&backend, true, start)).expect("an operator");
        assert_eq!(op.no_data_epoch(), expected);
    }
}

#[tokio::test]
async fn a_full_pool_changes_nothing_under_a_ttl() {
    for clock in CLOCKS {
        let backend = Arc::new(MemoryBackend::new());
        let spec = ttl_spec(&backend, true, first(clock));
        let mut run = Run::with(spec, Some(64), 0..KEY_GROUPS).await;
        run.begin_ttl(1).await;
        let input = timed(&[(Some("a"), 5, Some(1)), (Some("b"), 5, Some(1))]);
        let out = run.try_push(input).await;
        assert!(matches!(out, Ok(OperatorOutput::NeedMemory { .. })));
        let task = run.task();
        assert!(task.overlay.is_empty() && task.touched.is_empty());
    }
}

/// An epoch: the seconds since the last one, whether it is a checkpoint, and its batches of keys, values and times.
type Epochs = Vec<(i64, bool, Vec<Vec<(u8, i32, Option<i64>)>>)>;

fn epochs() -> impl Strategy<Value = Epochs> {
    let row = (0u8..5, -9i32..9, prop::option::weighted(0.9, 0i64..80));
    let batch = prop::collection::vec(row, 0..6);
    let batches = prop::collection::vec(batch, 0..4);
    prop::collection::vec((0i64..12, any::<bool>(), batches), 1..12)
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::with_cases(48) })]

    /// T11: any epochs give the results of a map with expiry times, over restarts at every checkpoint.
    #[test]
    fn any_input_gives_the_results_of_a_map_with_expiry_times(
        epochs in epochs(),
        clock in prop::sample::select(CLOCKS.to_vec()),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        runtime.block_on(async {
            let backend = Arc::new(MemoryBackend::new());
            let spec = ttl_spec(&backend, true, first(clock));
            let mut run = Run::new(spec.clone()).await;
            // Count, sum and expiry of each group.
            let mut state: BTreeMap<u8, (i64, i64, i64)> = BTreeMap::new();
            let mut now = 0;
            for (step, checkpoint, batches) in epochs {
                now += step;
                state.retain(|_, group| group.2 > now);
                run.begin_ttl(now).await;
                let mut touched = BTreeSet::new();
                for batch in batches {
                    for &(key, value, time) in &batch {
                        let base = match clock {
                            TtlClock::Event => time.unwrap_or(now),
                            TtlClock::Processing => now,
                        };
                        let group = state.entry(key).or_insert((0, 0, i64::MIN));
                        *group = (group.0 + 1, group.1 + i64::from(value), group.2.max(base + 10));
                        touched.insert(key);
                    }
                    let names: Vec<String> = batch.iter().map(|row| row.0.to_string()).collect();
                    let input: Vec<Timed<'_>> = names
                        .iter()
                        .zip(&batch)
                        .map(|(name, row)| (Some(name.as_str()), row.1, row.2))
                        .collect();
                    run.push(timed(&input)).await;
                }
                let expected = touched
                    .iter()
                    .map(|key| group(&key.to_string(), state[key].0, state[key].1))
                    .collect();
                let kind = if checkpoint {
                    BarrierKind::Checkpoint
                } else {
                    BarrierKind::EpochOnly
                };
                let emitted = run.barrier(kind).await;
                prop_assert_eq!(json_rows(&emitted.batches), normal(expected));
                if let Some(restore) = emitted.snapshots {
                    state.retain(|_, group| group.2 > now);
                    prop_assert_eq!(run.committed().await, (state.len(), state.len()));
                    run = restart(&spec, &restore, ten(clock), ten(clock)).await;
                }
            }
            Ok(())
        })?;
    }
}
