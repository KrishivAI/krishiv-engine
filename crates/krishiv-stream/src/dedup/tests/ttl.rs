// SPDX-License-Identifier: Apache-2.0
//! The deduplication with a state TTL: a key is forgotten after the TTL and its next row passes again.

use super::*;
use crate::ttl::buffered::is_ttl_key;
use crate::ttl::{StateTtl, TtlClock, TtlStart};

/// A TTL of 10 seconds.
fn ten(clock: TtlClock) -> Option<StateTtl> {
    Some(StateTtl {
        duration_us: 10 * SECOND,
        clock,
    })
}

/// `dropDuplicates` on `k` with that TTL.
fn ttl_spec(backend: &Arc<MemoryBackend>, clock: TtlClock) -> StreamDedupSpec {
    StreamDedupSpec {
        ttl: TtlStart {
            ttl: ten(clock),
            previous: None,
        },
        ..keys_spec(backend, false)
    }
}

/// The operator started again from `restore`, whose epoch had the TTL `previous`.
async fn restart(
    spec: &StreamDedupSpec,
    restore: &[StateSnapshot],
    ttl: Option<StateTtl>,
    previous: Option<StateTtl>,
) -> Run {
    let mut run = Run::new(StreamDedupSpec {
        restore: RestoreFrom::for_tests(restore),
        ttl: TtlStart { ttl, previous },
        ..spec.clone()
    })
    .await;
    run.epoch = restore.iter().map(|s| s.epoch.0).max().unwrap_or(0);
    run
}

impl Run {
    /// Starts the next epoch at `seconds` of both clocks. No row is late.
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

    /// The committed keys, and how many of them belong to the TTL's index.
    async fn committed(&mut self) -> (usize, usize) {
        let task = self.task();
        let slot = task.entries.place.slot;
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

#[tokio::test]
async fn a_duplicate_passes_again_once_its_key_has_expired() {
    for clock in [TtlClock::Event, TtlClock::Processing] {
        for commit in [BarrierKind::EpochOnly, BarrierKind::Checkpoint] {
            let mut run = Run::new(ttl_spec(&Arc::new(MemoryBackend::new()), clock)).await;
            run.begin_ttl(1).await;
            assert_eq!(run.push(&[(Some("a"), Some(1), "a1")]).await, ["a1"]);
            run.barrier(commit).await;
            // A dropped duplicate does not extend the entry, which expires at 11.
            run.begin_ttl(10).await;
            assert_eq!(run.push(&[(Some("a"), Some(10), "a2")]).await, [""; 0]);
            run.barrier(commit).await;
            run.begin_ttl(11).await;
            assert_eq!(
                run.push(&[(Some("a"), Some(11), "a3"), (Some("a"), Some(11), "a4")])
                    .await,
                ["a3"],
                "{clock:?} {commit:?}"
            );
            run.checkpoint().await;
            assert_eq!(run.committed().await, (1, 1));
            // Nothing new comes, and the state goes.
            run.begin_ttl(21).await;
            run.checkpoint().await;
            assert_eq!(run.committed().await, (0, 0));
            let counters = run.op.counters(&mut run.local).expect("the task");
            assert_eq!(
                counters,
                DedupCounters {
                    late_rows: 0,
                    duplicate_rows: 2,
                    stored_rows: 2,
                    expired_entries: 1
                }
            );
            assert_eq!(run.task().memory.size(), 0);
        }
    }
}

#[tokio::test]
async fn a_row_that_has_expired_as_it_comes_passes_and_is_not_remembered() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(ttl_spec(&backend, TtlClock::Event)).await;
    run.begin_ttl(30).await;
    let input = [
        (Some("a"), Some(5), "old1"),
        (Some("a"), Some(6), "old2"),
        (Some("a"), Some(25), "new1"),
        (Some("a"), Some(26), "new2"),
        (Some("b"), Some(20), "b1"),
    ];
    assert_eq!(run.push(&input).await, ["old1", "old2", "new1", "b1"]);
    assert_eq!(run.push(&[(Some("b"), Some(7), "b2")]).await, ["b2"]);
    assert_eq!(run.push(&[(Some("a"), Some(7), "old3")]).await, [""; 0]);
    run.checkpoint().await;
    assert_eq!(run.committed().await, (1, 1));
}

#[tokio::test]
async fn an_expired_key_replaced_by_an_expired_row_leaves_the_state() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(ttl_spec(&backend, TtlClock::Event)).await;
    run.begin_ttl(1).await;
    assert_eq!(run.push(&[(Some("a"), Some(1), "a1")]).await, ["a1"]);
    run.checkpoint().await;
    run.begin_ttl(30).await;
    assert_eq!(run.push(&[(Some("a"), Some(2), "a2")]).await, ["a2"]);
    assert_eq!(run.push(&[(Some("a"), Some(3), "a3")]).await, ["a3"]);
    assert_eq!(run.push(&[(Some("a"), Some(25), "a4")]).await, ["a4"]);
    run.checkpoint().await;
    assert_eq!(run.committed().await, (1, 1));
}

#[tokio::test]
async fn a_row_without_an_event_time_counts_from_the_watermark() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(ttl_spec(&backend, TtlClock::Event)).await;
    run.begin_ttl(5).await;
    assert_eq!(run.push(&[(Some("a"), None, "a1")]).await, ["a1"]);
    run.checkpoint().await;
    run.begin_ttl(14).await;
    assert_eq!(run.push(&[(Some("a"), None, "a2")]).await, [""; 0]);
    run.checkpoint().await;
    run.begin_ttl(15).await;
    assert_eq!(run.push(&[(Some("a"), None, "a3")]).await, ["a3"]);
}

/// T2: a kill after the sweep and before the commit, then the same epochs again.
#[tokio::test]
async fn a_replay_expires_the_same_entries() {
    for clock in [TtlClock::Event, TtlClock::Processing] {
        let backend = Arc::new(MemoryBackend::new());
        let spec = ttl_spec(&backend, clock);
        let mut run = Run::new(spec.clone()).await;
        run.begin_ttl(1).await;
        let first = [(Some("a"), Some(1), "a1"), (Some("b"), Some(1), "b1")];
        assert_eq!(run.push(&first).await, ["a1", "b1"]);
        let restore = run.checkpoint().await;
        let second = [(Some("a"), Some(11), "a2"), (Some("b"), Some(3), "b2")];
        let mut passed = Vec::new();
        for _ in 0..2 {
            let mut run = restart(&spec, &restore, ten(clock), ten(clock)).await;
            run.begin_ttl(10).await;
            let mut out = run.push(&second[1..]).await;
            run.barrier(BarrierKind::EpochOnly).await;
            run.begin_ttl(11).await;
            out.extend(run.push(&second).await);
            // The sweep without the commit that follows it.
            let task = run.task();
            let ttl = task.ttl.as_mut().expect("a TTL");
            let overlay = &mut task.entries.overlay;
            let sweep = ttl.sweep(task.handle.as_mut(), overlay, &task.groups, task.now_us);
            let removed = sweep.await.expect("a sweep");
            passed.push((out, removed));
        }
        assert_eq!(passed[0].0, ["a2", "b2"], "{clock:?}");
        assert_eq!(passed[0], passed[1], "{clock:?}");
    }
}

/// T3: off, and on again.
#[tokio::test]
async fn a_restart_can_turn_the_ttl_off_and_on_again() {
    let backend = Arc::new(MemoryBackend::new());
    let on = ten(TtlClock::Processing);
    let spec = ttl_spec(&backend, TtlClock::Processing);
    let mut run = Run::new(spec.clone()).await;
    run.begin_ttl(1).await;
    assert_eq!(run.push(&[(Some("a"), Some(1), "a1")]).await, ["a1"]);
    let restore = run.checkpoint().await;

    let mut run = restart(&spec, &restore, None, on).await;
    run.begin_ttl(50).await;
    let input = [(Some("a"), Some(1), "a2"), (Some("b"), Some(1), "b1")];
    assert_eq!(run.push(&input).await, ["b1"]);
    let restore = run.checkpoint().await;

    let mut run = restart(&spec, &restore, on, None).await;
    run.begin_ttl(60).await;
    let input = [(Some("a"), Some(1), "a3"), (Some("b"), Some(1), "b2")];
    assert_eq!(run.push(&input).await, ["a3"], "b was stored without a TTL");
}

/// T3: a query that never had a TTL gets one.
#[tokio::test]
async fn entries_from_before_the_ttl_never_expire() {
    let backend = Arc::new(MemoryBackend::new());
    let spec = keys_spec(&backend, false);
    let mut run = Run::new(spec.clone()).await;
    run.begin_ttl(1).await;
    assert_eq!(run.push(&[(Some("a"), Some(1), "a1")]).await, ["a1"]);
    let restore = run.checkpoint().await;
    let mut run = restart(&spec, &restore, ten(TtlClock::Event), None).await;
    for seconds in [50, 90] {
        run.begin_ttl(seconds).await;
        assert_eq!(run.push(&[(Some("a"), Some(90), "a2")]).await, [""; 0]);
        run.checkpoint().await;
    }
}

#[tokio::test]
async fn entries_that_a_watermark_removes_have_no_ttl() {
    let backend = Arc::new(MemoryBackend::new());
    for spec in [keys_spec(&backend, true), within_spec(&backend)] {
        let spec = StreamDedupSpec {
            ttl: TtlStart {
                ttl: ten(TtlClock::Processing),
                previous: None,
            },
            ..spec
        };
        let run = &mut Run::new(spec).await;
        assert!(run.task().ttl.is_none());
        // As without a TTL: not at every trigger, which the processing clock would ask for.
        assert_eq!(run.op.no_data_epoch(), NoDataEpoch::OnWatermarkAdvance);
    }
}

#[test]
fn a_ttl_asks_for_epochs_without_data() {
    let backend = Arc::new(MemoryBackend::new());
    for (clock, expected) in [
        (TtlClock::Processing, NoDataEpoch::Always),
        (TtlClock::Event, NoDataEpoch::OnWatermarkAdvance),
    ] {
        let op = StreamDedup::new(ttl_spec(&backend, clock)).expect("an operator");
        assert_eq!(op.no_data_epoch(), expected);
    }
}

#[tokio::test]
async fn a_full_pool_changes_nothing_under_a_ttl() {
    let backend = Arc::new(MemoryBackend::new());
    let spec = ttl_spec(&backend, TtlClock::Processing);
    let mut run = Run::with(spec, Some(64), 0..KEY_GROUPS).await;
    run.begin_ttl(1).await;
    let out = run.try_push(rows(&[(Some("a"), Some(5), "a")])).await;
    assert!(matches!(out, Ok(OperatorOutput::NeedMemory { .. })));
    let task = run.task();
    assert!(task.cursor.is_some() && task.entries.overlay.is_empty());
    assert_eq!(task.counters, DedupCounters::default());
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::with_cases(48) })]

    /// T11: any epochs pass the rows that a map with expiry times passes, over restarts at every checkpoint.
    #[test]
    fn any_input_passes_the_rows_of_a_map_with_expiry_times(
        epochs in epochs(),
        clock in prop::sample::select(vec![TtlClock::Event, TtlClock::Processing]),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        runtime.block_on(async {
            let backend = Arc::new(MemoryBackend::new());
            let spec = ttl_spec(&backend, clock);
            let mut run = Run::new(spec.clone()).await;
            let mut state: BTreeMap<Option<u8>, i64> = BTreeMap::new();
            let mut now = 0;
            for (step, checkpoint, input) in epochs {
                now += step;
                run.begin_ttl(now).await;
                let mut expected = Vec::new();
                for (at, (key, time)) in input.iter().enumerate() {
                    if state.get(key).is_some_and(|&expires| expires > now) {
                        continue;
                    }
                    expected.push(at.to_string());
                    let base = match clock {
                        TtlClock::Event => time.unwrap_or(now),
                        TtlClock::Processing => now,
                    };
                    state.insert(*key, base + 10);
                }
                let texts: Vec<(Option<String>, Option<i64>, String)> = input
                    .iter()
                    .enumerate()
                    .map(|(at, (k, t))| (k.map(|k| k.to_string()), *t, at.to_string()))
                    .collect();
                let batch: Vec<Row<'_>> = texts
                    .iter()
                    .map(|(k, t, v)| (k.as_deref(), *t, v.as_str()))
                    .collect();
                prop_assert_eq!(run.push(&batch).await, expected);
                if checkpoint {
                    let restore = run.checkpoint().await;
                    state.retain(|_, expires| *expires > now);
                    prop_assert_eq!(run.committed().await, (state.len(), state.len()));
                    run = restart(&spec, &restore, ten(clock), ten(clock)).await;
                } else {
                    run.barrier(BarrierKind::EpochOnly).await;
                }
            }
            Ok(())
        })?;
    }
}
