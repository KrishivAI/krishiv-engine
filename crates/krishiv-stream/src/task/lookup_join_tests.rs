// SPDX-License-Identifier: Apache-2.0
//! Tests of `LookupJoinInput` (0.4 S18 part B) over a small local fake source (krishiv-stream cannot use
//! krishiv-testkit's `FakeLookupSource`), on tokio's paused clock so timeouts and delays are exact.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connector_sdk::{ConnectorError, LookupAnswer, LookupSource};
use krishiv_exec::exchange::stream::{AlignmentSpan, BarrierFrame, BarrierKind, StreamFrame};
use krishiv_memory::{Clock, MemoryError, Reservation};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, SourceId, SourceSplit, SplitId};

use super::tests::pool;
use super::{
    FrameInput, LookupCacheConfig, LookupJoinConfig, LookupJoinInput, LookupJoinType,
    LookupOutputMode, SourceCut,
};

#[derive(Debug)]
struct TokioClock;

impl Clock for TokioClock {
    fn now(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }

    fn sleep_until(&self, deadline: Instant) -> Result<BoxFuture<'static, ()>, MemoryError> {
        Ok(Box::pin(tokio::time::sleep_until(deadline.into())))
    }
}

/// `k -> v` rows; a key may have several rows. Each call sleeps the longest delay of its keys.
#[derive(Default)]
struct Fake {
    rows: Vec<(i64, &'static str)>,
    max_batch: usize,
    delay: HashMap<i64, Duration>,
    fail_first: AtomicU32,
    /// Rows found only from the given call (from 0) on.
    late: Vec<(usize, i64, &'static str)>,
    block: bool,
    invalid: bool,
    /// Answers without the source's second column.
    narrow: bool,
    calls: Mutex<Vec<Vec<i64>>>,
    key: Vec<String>,
}

impl Fake {
    fn new(rows: Vec<(i64, &'static str)>) -> Self {
        Self {
            rows,
            max_batch: 100,
            key: vec!["k".to_owned()],
            ..Self::default()
        }
    }

    fn calls(&self) -> Vec<Vec<i64>> {
        self.calls.lock().unwrap().clone()
    }
}

fn right_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]))
}

impl LookupSource for Fake {
    fn schema(&self) -> SchemaRef {
        right_schema()
    }

    fn lookup_key(&self) -> &[String] {
        &self.key
    }

    fn max_batch_keys(&self) -> usize {
        self.max_batch
    }

    fn lookup<'a>(
        &'a self,
        keys: &'a RecordBatch,
    ) -> krishiv_connector_sdk::BoxFuture<'a, Result<LookupAnswer, ConnectorError>> {
        Box::pin(async move {
            let ks: Vec<i64> = keys
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec();
            let call = {
                let mut calls = self.calls.lock().unwrap();
                calls.push(ks.clone());
                calls.len() - 1
            };
            if self.block {
                futures::future::pending::<()>().await;
            }
            let delay = ks
                .iter()
                .filter_map(|k| self.delay.get(k))
                .max()
                .copied()
                .unwrap_or_default();
            tokio::time::sleep(delay).await;
            if self
                .fail_first
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(ConnectorError::other("TEST", "58000", "flaky source"));
            }
            let mut index = Vec::new();
            let mut k = Vec::new();
            let mut v = Vec::new();
            for (i, key) in ks.iter().enumerate() {
                let late = self.late.iter().filter(|(from, ..)| call >= *from);
                for (rk, rv) in self
                    .rows
                    .iter()
                    .copied()
                    .chain(late.map(|(_, k, v)| (*k, *v)))
                {
                    if rk == *key {
                        index.push(u32::try_from(i).unwrap());
                        k.push(rk);
                        v.push(rv);
                    }
                }
            }
            if self.invalid {
                index.push(99);
                k.push(0);
                v.push("bad");
            }
            let rows = RecordBatch::try_new(
                right_schema(),
                vec![
                    Arc::new(Int64Array::from(k)),
                    Arc::new(StringArray::from(v)),
                ],
            )
            .unwrap();
            // Built by field, unchecked, so the fake can return an invalid answer.
            let mut answer = LookupAnswer::empty(right_schema());
            answer.key_index = UInt32Array::from(index);
            answer.rows = if self.narrow {
                rows.project(&[0]).unwrap()
            } else {
                rows
            };
            Ok(answer)
        })
    }
}

/// Frames from a list; counts reads and gives a cut naming the barrier's epoch as an ended split.
struct ListInput {
    frames: VecDeque<StreamFrame>,
    reads: Arc<AtomicUsize>,
    cut: Option<SourceCut>,
    /// Given by `set_clock`; each barrier read then has an alignment of [`ALIGNED`].
    clock: Option<Arc<dyn Clock>>,
    span: Option<AlignmentSpan>,
}

const ALIGNED: Duration = Duration::from_millis(30);

impl ListInput {
    fn new(frames: Vec<StreamFrame>) -> (Self, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let input = Self {
            frames: frames.into(),
            reads: Arc::clone(&reads),
            cut: None,
            clock: None,
            span: None,
        };
        (input, reads)
    }
}

fn cut_for(epoch: u64) -> SourceCut {
    SourceCut {
        positions: Default::default(),
        ended_splits: vec![SourceSplit {
            source: SourceId(1),
            split: SplitId(Arc::from(format!("s{epoch}"))),
        }],
        gaps: Vec::new(),
    }
}

impl FrameInput for ListInput {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let frame = self.frames.pop_front();
        self.cut = match &frame {
            Some(StreamFrame::Barrier(b)) => Some(cut_for(b.epoch.0)),
            Some(StreamFrame::End) => Some(cut_for(u64::MAX)),
            _ => None,
        };
        if let (Some(StreamFrame::Barrier(_)), Some(clock)) = (&frame, &self.clock) {
            let start = clock.now();
            self.span = Some(AlignmentSpan {
                start,
                end: start + ALIGNED,
            });
        }
        Box::pin(async move { Ok(frame.map(|f| (0, f))) })
    }

    fn barrier_cut(&mut self) -> SourceCut {
        self.cut.take().unwrap_or_default()
    }

    fn set_clock(&mut self, clock: &Arc<dyn Clock>) {
        self.clock = Some(Arc::clone(clock));
    }

    fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        self.span.take()
    }
}

fn left_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("key", DataType::Int64, true),
    ]))
}

fn left(ids: &[i64], keys: &[Option<i64>]) -> StreamFrame {
    StreamFrame::Data(Batch::new(
        RecordBatch::try_new(
            left_schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(keys.to_vec())),
            ],
        )
        .unwrap(),
    ))
}

fn barrier(epoch: u64) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(epoch),
        kind: BarrierKind::Checkpoint,
    })
}

fn config(join_type: LookupJoinType, output_mode: LookupOutputMode) -> LookupJoinConfig {
    LookupJoinConfig {
        relation: "dim".to_owned(),
        join_type,
        output_mode,
        left_keys: vec![1],
        capacity: 100,
        timeout: Duration::from_secs(1),
        max_attempts: 1,
        retry_delay: Duration::ZERO,
        retry_on_miss: false,
    }
}

fn join(
    frames: Vec<StreamFrame>,
    source: Arc<Fake>,
    config: LookupJoinConfig,
) -> (LookupJoinInput<ListInput>, Arc<AtomicUsize>) {
    let (input, reads) = ListInput::new(frames);
    let join =
        LookupJoinInput::new(input, &left_schema(), source, config, Arc::new(TokioClock)).unwrap();
    (join, reads)
}

/// A frame in short form: `id:v` per row (`id:-` for a null-extended row), or the control frame's name.
fn show(frame: &StreamFrame) -> String {
    match frame {
        StreamFrame::Data(b) => {
            let ids = b
                .data()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let v = b
                .data()
                .column(3)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..b.num_rows())
                .map(|i| {
                    let v = if v.is_null(i) { "-" } else { v.value(i) };
                    format!("{}:{v}", ids.value(i))
                })
                .collect::<Vec<_>>()
                .join(" ")
        }
        StreamFrame::Barrier(b) => format!("B{}", b.epoch.0),
        StreamFrame::Watermark(_) => "W".to_owned(),
        StreamFrame::EpochStart(_) => "S".to_owned(),
        StreamFrame::End => "E".to_owned(),
    }
}

async fn drain(join: &mut LookupJoinInput<ListInput>) -> Result<Vec<String>, KrishivError> {
    let mut out = Vec::new();
    while let Some((_, frame)) = join.next().await? {
        out.push(show(&frame));
    }
    Ok(out)
}

fn table() -> Vec<(i64, &'static str)> {
    vec![(1, "a"), (2, "b"), (2, "b2"), (3, "c")]
}

#[tokio::test(start_paused = true)]
async fn ordered_inner_join_keeps_input_order_and_multi_matches() {
    let mut fake = Fake::new(table());
    fake.delay.insert(1, Duration::from_millis(500));
    let fake = Arc::new(fake);
    let (mut j, _) = join(
        vec![
            left(&[10, 11], &[Some(1), Some(9)]),
            left(&[12, 13], &[Some(2), None]),
            barrier(1),
            left(&[14], &[Some(3)]),
            StreamFrame::End,
        ],
        Arc::clone(&fake),
        config(LookupJoinType::Inner, LookupOutputMode::Ordered),
    );
    let out = drain(&mut j).await.unwrap();
    assert_eq!(out, ["10:a", "12:b 12:b2", "B1", "14:c", "E"]);
    // A null key makes no call.
    assert_eq!(fake.calls(), [vec![1, 9], vec![2], vec![3]]);
    assert_eq!(j.stats().calls, 3);
    assert_eq!(j.stats().barriers, 2);
}

#[tokio::test(start_paused = true)]
async fn left_outer_null_extends_misses_and_null_keys() {
    let fake = Arc::new(Fake::new(table()));
    let (mut j, _) = join(
        vec![
            left(&[1, 2, 3], &[Some(9), None, Some(3)]),
            StreamFrame::End,
        ],
        Arc::clone(&fake),
        config(LookupJoinType::LeftOuter, LookupOutputMode::Ordered),
    );
    assert!(j.schema().field(2).is_nullable() && j.schema().field(3).is_nullable());
    assert_eq!(j.schema().fields().len(), 4);
    assert_eq!(drain(&mut j).await.unwrap(), ["1:- 2:- 3:c", "E"]);
}

#[tokio::test(start_paused = true)]
async fn unordered_emits_as_calls_complete_but_never_past_a_barrier() {
    let mut fake = Fake::new(table());
    fake.delay.insert(1, Duration::from_millis(500));
    let fake = Arc::new(fake);
    let (mut j, _) = join(
        vec![
            left(&[10], &[Some(1)]),
            left(&[11], &[Some(2)]),
            barrier(1),
            left(&[12], &[Some(3)]),
            StreamFrame::End,
        ],
        Arc::clone(&fake),
        config(LookupJoinType::Inner, LookupOutputMode::Unordered),
    );
    let start = tokio::time::Instant::now();
    let out = drain(&mut j).await.unwrap();
    assert_eq!(out, ["11:b 11:b2", "10:a", "B1", "12:c", "E"]);
    assert_eq!(j.stats().max_barrier_drain, Duration::from_millis(500));
    assert_eq!(start.elapsed(), Duration::from_millis(500));
}

#[tokio::test(start_paused = true)]
async fn barrier_drains_before_reading_on_and_carries_the_inner_cut() {
    let mut fake = Fake::new(table());
    fake.delay.insert(1, Duration::from_millis(200));
    let fake = Arc::new(fake);
    let (mut j, reads) = join(
        vec![left(&[10], &[Some(1)]), barrier(7), left(&[11], &[Some(3)])],
        Arc::clone(&fake),
        config(LookupJoinType::Inner, LookupOutputMode::Ordered),
    );
    let (_, first) = j.next().await.unwrap().unwrap();
    assert_eq!(show(&first), "10:a");
    let (_, b) = j.next().await.unwrap().unwrap();
    assert_eq!(show(&b), "B7");
    // The barrier was the second read; nothing after it was read before it went out.
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    assert_eq!(j.barrier_cut(), cut_for(7));
    assert_eq!(j.barrier_cut(), SourceCut::default());
    let (_, last) = j.next().await.unwrap().unwrap();
    assert_eq!(show(&last), "11:c");
    assert!(j.next().await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn distinct_keys_go_out_in_calls_of_at_most_max_batch_keys() {
    let mut fake = Fake::new(table());
    fake.max_batch = 2;
    let fake = Arc::new(fake);
    let (mut j, _) = join(
        vec![
            left(
                &[1, 2, 3, 4, 5, 6, 7],
                &[
                    Some(1),
                    Some(2),
                    Some(1),
                    Some(3),
                    Some(4),
                    Some(5),
                    Some(2),
                ],
            ),
            StreamFrame::End,
        ],
        Arc::clone(&fake),
        config(LookupJoinType::Inner, LookupOutputMode::Ordered),
    );
    let out = drain(&mut j).await.unwrap();
    assert_eq!(out, ["1:a 2:b 2:b2 3:a 4:c 7:b 7:b2", "E"]);
    assert_eq!(fake.calls(), [vec![1, 2], vec![3, 4], vec![5]]);
    assert_eq!(j.stats().keys, 5);
}

#[tokio::test(start_paused = true)]
async fn capacity_stops_reading_while_keys_are_unanswered() {
    let mut fake = Fake::new(table());
    fake.block = true;
    fake.max_batch = 1;
    let fake = Arc::new(fake);
    let frames = (0..10).map(|i| left(&[i], &[Some(i)])).collect();
    let mut cfg = config(LookupJoinType::Inner, LookupOutputMode::Unordered);
    cfg.capacity = 3;
    // Longer than the test's wait: the blocked calls must not time out.
    cfg.timeout = Duration::from_secs(3600);
    let (mut j, reads) = join(frames, Arc::clone(&fake), cfg);
    let waited = tokio::time::timeout(Duration::from_secs(60), j.next()).await;
    assert!(waited.is_err(), "the blocked source answered");
    assert_eq!(reads.load(Ordering::Relaxed), 3);
    assert_eq!(fake.calls().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn one_batch_over_capacity_keeps_calls_within_capacity() {
    let mut fake = Fake::new(table());
    fake.block = true;
    fake.max_batch = 1;
    let fake = Arc::new(fake);
    let mut cfg = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
    cfg.capacity = 2;
    cfg.timeout = Duration::from_secs(3600);
    let (mut j, reads) = join(
        vec![left(&[1, 2, 3, 4], &[Some(1), Some(2), Some(3), Some(4)])],
        Arc::clone(&fake),
        cfg,
    );
    let waited = tokio::time::timeout(Duration::from_secs(60), j.next()).await;
    assert!(waited.is_err());
    assert_eq!(reads.load(Ordering::Relaxed), 1);
    assert_eq!(fake.calls().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn calls_of_several_keys_stay_within_capacity() {
    // A second call of 2 keys would make 4 of 3; a call of 4 keys would be over a capacity of 2 by itself.
    for (max_batch, capacity) in [(2, 3), (4, 2)] {
        let mut fake = Fake::new(table());
        fake.block = true;
        fake.max_batch = max_batch;
        let fake = Arc::new(fake);
        let mut cfg = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
        cfg.capacity = capacity;
        cfg.timeout = Duration::from_secs(3600);
        let (mut j, _) = join(
            vec![left(&[1, 2, 3, 4], &[Some(1), Some(2), Some(3), Some(4)])],
            Arc::clone(&fake),
            cfg,
        );
        let waited = tokio::time::timeout(Duration::from_secs(60), j.next()).await;
        assert!(waited.is_err());
        assert_eq!(fake.calls(), [vec![1, 2]], "{max_batch} {capacity}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_attempt_is_retried() {
    let fake = Fake::new(table());
    fake.fail_first.store(1, Ordering::Relaxed);
    let fake = Arc::new(fake);
    let mut cfg = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
    cfg.max_attempts = 2;
    let (mut j, _) = join(
        vec![left(&[1], &[Some(3)]), StreamFrame::End],
        Arc::clone(&fake),
        cfg,
    );
    assert_eq!(drain(&mut j).await.unwrap(), ["1:c", "E"]);
    assert_eq!(j.stats().retries, 1);
    assert_eq!(fake.calls().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn the_timeout_covers_every_attempt_and_fails_the_query() {
    let mut fake = Fake::new(table());
    fake.delay.insert(3, Duration::from_secs(5));
    let fake = Arc::new(fake);
    let mut cfg = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
    cfg.max_attempts = 2;
    let (mut j, _) = join(
        vec![left(&[1], &[Some(3)]), StreamFrame::End],
        Arc::clone(&fake),
        cfg,
    );
    let start = tokio::time::Instant::now();
    let err = drain(&mut j).await.unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivLookupFailed);
    assert!(err.to_string().contains("timed out"), "{err}");
    assert!(err.to_string().contains("dim"), "{err}");
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert_eq!(fake.calls().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_timeout_runs_on_through_a_second_attempt() {
    let mut fake = Fake::new(table());
    fake.delay.insert(3, Duration::from_millis(600));
    fake.fail_first.store(1, Ordering::Relaxed);
    let fake = Arc::new(fake);
    let mut cfg = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
    cfg.max_attempts = 2;
    let (mut j, _) = join(
        vec![left(&[1], &[Some(3)]), StreamFrame::End],
        Arc::clone(&fake),
        cfg,
    );
    let start = tokio::time::Instant::now();
    let err = drain(&mut j).await.unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivLookupFailed);
    assert!(err.to_string().contains("timed out"), "{err}");
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert_eq!(fake.calls().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn retries_wait_the_delay_within_the_timeout() {
    for (delay_ms, retries, elapsed_ms) in [(300, 2, 600), (600, 1, 1000)] {
        let fake = Fake::new(table());
        fake.fail_first.store(2, Ordering::Relaxed);
        let fake = Arc::new(fake);
        let mut cfg = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
        cfg.max_attempts = 3;
        cfg.retry_delay = Duration::from_millis(delay_ms);
        let (mut j, _) = join(
            vec![left(&[1], &[Some(3)]), StreamFrame::End],
            Arc::clone(&fake),
            cfg,
        );
        let start = tokio::time::Instant::now();
        let out = drain(&mut j).await;
        assert_eq!(start.elapsed(), Duration::from_millis(elapsed_ms));
        assert_eq!(j.stats().retries, retries);
        if delay_ms == 300 {
            assert_eq!(out.unwrap(), ["1:c", "E"]);
        } else {
            let err = out.unwrap_err();
            assert_eq!(err.error_class(), ErrorClass::KrishivLookupFailed);
            assert!(err.to_string().contains("flaky source"), "{err}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn missed_keys_are_asked_for_again() {
    // (attempts, delay ms) -> output, calls. Key 8 appears in the second call, 9 in the third, 7 never.
    for (attempts, delay_ms, expected, calls) in [
        (
            3,
            100,
            "1:b 1:b2 2:nine 3:eight 4:-",
            vec![vec![2, 9, 8, 7], vec![9, 8, 7], vec![9, 7]],
        ),
        (
            2,
            100,
            "1:b 1:b2 2:- 3:eight 4:-",
            vec![vec![2, 9, 8, 7], vec![9, 8, 7]],
        ),
        // No time for the third attempt: the misses stand.
        (
            3,
            600,
            "1:b 1:b2 2:- 3:eight 4:-",
            vec![vec![2, 9, 8, 7], vec![9, 8, 7]],
        ),
    ] {
        let mut fake = Fake::new(table());
        fake.late = vec![(1, 8, "eight"), (2, 9, "nine")];
        let fake = Arc::new(fake);
        let mut cfg = config(LookupJoinType::LeftOuter, LookupOutputMode::Ordered);
        cfg.max_attempts = attempts;
        cfg.retry_delay = Duration::from_millis(delay_ms);
        cfg.retry_on_miss = true;
        let rows = left(&[1, 2, 3, 4], &[Some(2), Some(9), Some(8), Some(7)]);
        let (j, _) = join(
            vec![rows.clone(), barrier(1), rows, StreamFrame::End],
            Arc::clone(&fake),
            cfg,
        );
        // The last answers, misses included, are what is cached.
        let mut j = cached(j, None, true);
        assert_eq!(
            drain(&mut j).await.unwrap(),
            [expected, "B1", expected, "E"]
        );
        assert_eq!(fake.calls(), calls);
    }
}

fn cached(
    join: LookupJoinInput<ListInput>,
    ttl: Option<Duration>,
    missing_keys: bool,
) -> LookupJoinInput<ListInput> {
    let query = pool(1 << 24).child("q", None);
    let id = query.register("lookup cache", None);
    let config = LookupCacheConfig {
        ttl,
        max_bytes: 1 << 20,
        missing_keys,
    };
    join.with_cache(config, Reservation::new(query, id))
}

#[tokio::test(start_paused = true)]
async fn only_keys_not_cached_go_out() {
    for (missing_keys, calls, hits) in [
        (true, vec![vec![2, 9], vec![1]], 4),
        (false, vec![vec![2, 9], vec![9, 1], vec![9]], 2),
    ] {
        let fake = Arc::new(Fake::new(table()));
        let (j, _) = join(
            vec![
                left(&[1, 2], &[Some(2), Some(9)]),
                barrier(1),
                left(&[3, 4, 5, 6], &[Some(9), Some(1), None, Some(2)]),
                barrier(2),
                left(&[7, 8], &[Some(2), Some(9)]),
                StreamFrame::End,
            ],
            Arc::clone(&fake),
            config(LookupJoinType::LeftOuter, LookupOutputMode::Ordered),
        );
        let mut j = cached(j, None, missing_keys);
        assert_eq!(
            drain(&mut j).await.unwrap(),
            [
                "1:b 1:b2 2:-",
                "B1",
                "3:- 4:a 5:- 6:b 6:b2",
                "B2",
                "7:b 7:b2 8:-",
                "E"
            ]
        );
        assert_eq!(fake.calls(), calls);
        assert_eq!(j.stats().cache_hits, hits);
        assert_eq!(j.stats().cache_misses, 7 - hits);
    }
}

#[tokio::test(start_paused = true)]
async fn a_cached_answer_expires_its_ttl_after_its_call_started() {
    // Key 1's call takes 500 ms: its answer is 500 ms old when it arrives.
    for (ttl_ms, calls) in [(500, 2), (501, 1)] {
        let mut fake = Fake::new(table());
        fake.delay.insert(1, Duration::from_millis(500));
        let fake = Arc::new(fake);
        let (j, _) = join(
            vec![
                left(&[1], &[Some(1)]),
                barrier(1),
                left(&[2], &[Some(1)]),
                StreamFrame::End,
            ],
            Arc::clone(&fake),
            config(LookupJoinType::Inner, LookupOutputMode::Ordered),
        );
        let mut j = cached(j, Some(Duration::from_millis(ttl_ms)), true);
        assert_eq!(drain(&mut j).await.unwrap(), ["1:a", "B1", "2:a", "E"]);
        assert_eq!(fake.calls().len(), calls);
    }
}

#[tokio::test(start_paused = true)]
async fn a_batch_the_cache_answers_waits_its_turn_when_ordered() {
    for (mode, expected) in [
        (LookupOutputMode::Ordered, ["1:c", "B1", "2:a", "3:c", "E"]),
        (
            LookupOutputMode::Unordered,
            ["1:c", "B1", "3:c", "2:a", "E"],
        ),
    ] {
        let mut fake = Fake::new(table());
        fake.delay.insert(1, Duration::from_millis(500));
        let fake = Arc::new(fake);
        let (j, _) = join(
            vec![
                left(&[1], &[Some(3)]),
                barrier(1),
                left(&[2], &[Some(1)]),
                left(&[3], &[Some(3)]),
                StreamFrame::End,
            ],
            Arc::clone(&fake),
            config(LookupJoinType::Inner, mode),
        );
        let mut j = cached(j, None, true);
        assert_eq!(drain(&mut j).await.unwrap(), expected);
        assert_eq!(fake.calls(), [vec![3], vec![1]]);
    }
}

#[tokio::test(start_paused = true)]
async fn an_invalid_answer_fails_without_a_retry() {
    let mut fake = Fake::new(table());
    fake.invalid = true;
    let fake = Arc::new(fake);
    let mut cfg = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
    cfg.max_attempts = 3;
    let (mut j, _) = join(
        vec![left(&[1], &[Some(3)]), StreamFrame::End],
        Arc::clone(&fake),
        cfg,
    );
    let err = drain(&mut j).await.unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivLookupFailed);
    assert!(err.to_string().contains("out of range"), "{err}");
    assert_eq!(fake.calls().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn weights_and_control_frames_pass_through() {
    let fake = Arc::new(Fake::new(table()));
    let data = RecordBatch::try_new(
        left_schema(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![Some(2), Some(9), Some(1)])),
        ],
    )
    .unwrap();
    let weighted =
        Batch::with_weights(data, Weights::Column(Int64Array::from(vec![1, -1, -1]))).unwrap();
    let (mut j, _) = join(
        vec![
            StreamFrame::Data(weighted),
            StreamFrame::Data(Batch::new(RecordBatch::new_empty(left_schema()))),
            StreamFrame::End,
        ],
        Arc::clone(&fake),
        config(LookupJoinType::Inner, LookupOutputMode::Ordered),
    );
    let (_, frame) = j.next().await.unwrap().unwrap();
    let StreamFrame::Data(b) = frame else {
        panic!("not data")
    };
    assert_eq!(show(&StreamFrame::Data(b.clone())), "1:b 1:b2 3:a");
    assert_eq!(
        b.weights(),
        &Weights::Column(Int64Array::from(vec![1, 1, -1]))
    );
    // The empty batch has no output rows: the next frame is the end.
    assert!(matches!(
        j.next().await.unwrap(),
        Some((_, StreamFrame::End))
    ));
    assert!(j.next().await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn the_input_key_is_cast_to_the_source_key_type() {
    let fake = Arc::new(Fake::new(table()));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("key", DataType::Int32, true),
    ]));
    let data = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![5])),
            Arc::new(Int32Array::from(vec![1])),
        ],
    )
    .unwrap();
    let (input, _) = ListInput::new(vec![StreamFrame::Data(Batch::new(data)), StreamFrame::End]);
    let mut j = LookupJoinInput::new(
        input,
        &(schema as SchemaRef),
        fake,
        config(LookupJoinType::Inner, LookupOutputMode::Ordered),
        Arc::new(TokioClock),
    )
    .unwrap();
    assert_eq!(drain(&mut j).await.unwrap(), ["5:a", "E"]);
}

#[test]
fn settings_that_do_not_fit_are_refused() {
    let refused = |config: LookupJoinConfig| {
        let (input, _) = ListInput::new(vec![]);
        LookupJoinInput::new(
            input,
            &left_schema(),
            Arc::new(Fake::new(vec![])),
            config,
            Arc::new(TokioClock),
        )
        .err()
        .map(|e| e.error_class())
    };
    let base = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
    let mut two_keys = base.clone();
    two_keys.left_keys = vec![0, 1];
    let mut past = base.clone();
    past.left_keys = vec![2];
    let mut no_capacity = base.clone();
    no_capacity.capacity = 0;
    let mut no_attempts = base;
    no_attempts.max_attempts = 0;
    for config in [two_keys, past, no_capacity, no_attempts] {
        assert_eq!(refused(config), Some(ErrorClass::InternalError));
    }
}

/// A planned lookup join's settings become the operator's and its cache's, in their units.
#[test]
fn settings_come_from_the_plan_node() {
    use krishiv_exec::physical::{LookupCachePlan, PhysNode, StreamLookupJoinPlan};

    let mut plan = StreamLookupJoinPlan {
        input: Box::new(PhysNode::OneRow),
        relation: "rates".to_owned(),
        join_type: LookupJoinType::LeftOuter,
        output_mode: LookupOutputMode::Unordered,
        left_keys: vec![1, 0],
        capacity: 7,
        timeout_ms: 1_500,
        max_attempts: 3,
        retry_delay_ms: 20,
        retry_on_miss: true,
        cache: Some(LookupCachePlan {
            ttl_ms: Some(60_000),
            max_bytes: 4_096,
            missing_keys: true,
        }),
        source_schema: right_schema(),
    };
    let (config, cache) = LookupJoinConfig::from_plan(&plan);
    assert_eq!(config.relation, "rates");
    assert_eq!(config.join_type, LookupJoinType::LeftOuter);
    assert_eq!(config.output_mode, LookupOutputMode::Unordered);
    assert_eq!(config.left_keys, [1, 0]);
    assert_eq!(config.capacity, 7);
    assert_eq!(config.timeout, Duration::from_millis(1_500));
    assert_eq!(config.max_attempts, 3);
    assert_eq!(config.retry_delay, Duration::from_millis(20));
    assert!(config.retry_on_miss);
    let cache = cache.unwrap();
    assert_eq!(cache.ttl, Some(Duration::from_secs(60)));
    assert_eq!(cache.max_bytes, 4_096);
    assert!(cache.missing_keys);

    plan.cache = Some(LookupCachePlan {
        ttl_ms: None,
        max_bytes: u64::MAX,
        missing_keys: false,
    });
    plan.capacity = u64::MAX;
    let (config, cache) = LookupJoinConfig::from_plan(&plan);
    assert_eq!(config.capacity, usize::MAX);
    let cache = cache.unwrap();
    assert_eq!(
        (cache.ttl, cache.max_bytes, cache.missing_keys),
        (None, usize::MAX, false)
    );
    plan.cache = None;
    assert!(LookupJoinConfig::from_plan(&plan).1.is_none());
}

#[test]
fn a_key_type_that_could_change_value_is_refused() {
    let new = |key: DataType| {
        let input = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("key", key, true),
        ]));
        let source = Arc::new(Fake::new(table()));
        let config = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
        LookupJoinInput::new(
            ListInput::new(Vec::new()).0,
            &input,
            source,
            config,
            Arc::new(TokioClock),
        )
        .map(|_| ())
    };
    for key in [DataType::Int64, DataType::Int32, DataType::UInt32] {
        assert!(new(key.clone()).is_ok(), "{key}");
    }
    for key in [DataType::Float64, DataType::UInt64, DataType::Utf8] {
        let error = new(key.clone()).expect_err("a lossy key type").to_string();
        assert!(error.contains("can change value"), "{key}: {error}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_answer_without_a_column_of_the_source_fails_the_lookup() {
    let mut fake = Fake::new(table());
    fake.narrow = true;
    let (mut j, _) = join(
        vec![left(&[1], &[Some(3)]), StreamFrame::End],
        Arc::new(fake),
        config(LookupJoinType::Inner, LookupOutputMode::Ordered),
    );
    let err = drain(&mut j).await.unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivLookupFailed);
    assert!(err.to_string().contains("do not fit"), "{err}");
}

/// A key with many source rows leaves in batches of at most 8,192 rows, in input order and before the barrier.
#[tokio::test(start_paused = true)]
async fn a_key_with_many_matches_leaves_in_bounded_batches() {
    let fake = Arc::new(Fake::new(vec![(1, "a"); 9_000]));
    let (mut j, _) = join(
        vec![
            left(&[10, 11, 12, 13], &[Some(1), Some(9), Some(1), Some(1)]),
            barrier(1),
        ],
        fake,
        config(LookupJoinType::LeftOuter, LookupOutputMode::Ordered),
    );
    let mut sizes = Vec::new();
    let mut rows = Vec::new();
    while let Some((_, frame)) = j.next().await.unwrap() {
        match &frame {
            StreamFrame::Data(batch) => {
                sizes.push(batch.num_rows());
                rows.extend(show(&frame).split(' ').map(str::to_owned));
            }
            _ => rows.push(show(&frame)),
        }
    }
    assert_eq!(sizes, [8_192, 8_192, 8_192, 2_425]);
    let mut expected = vec!["10:a".to_owned(); 9_000];
    expected.push("11:-".to_owned());
    expected.extend(vec!["12:a".to_owned(); 9_000]);
    expected.extend(vec!["13:a".to_owned(); 9_000]);
    expected.push("B1".to_owned());
    assert_eq!(rows, expected);
}

/// The wrapped input's alignment is the join's: its clock is passed on, and the span of a barrier
/// is there once the barrier is out, after the calls before it.
#[tokio::test(start_paused = true)]
async fn the_alignment_of_the_wrapped_input_is_passed_on() {
    let config = config(LookupJoinType::Inner, LookupOutputMode::Ordered);
    let frames = vec![left(&[10], &[Some(1)]), barrier(0), StreamFrame::End];
    let (mut join, _reads) = join(frames, Arc::new(Fake::new(table())), config);
    let clock: Arc<dyn Clock> = Arc::new(TokioClock);
    join.set_clock(&clock);
    let mut barriers = 0;
    while let Some((_, frame)) = join.next().await.unwrap() {
        if matches!(frame, StreamFrame::Barrier(_)) {
            let span = join.take_alignment().unwrap();
            assert_eq!(span.end - span.start, ALIGNED);
            assert_eq!(join.take_alignment(), None, "taken once");
            barriers += 1;
        }
    }
    assert_eq!(barriers, 1);
}
