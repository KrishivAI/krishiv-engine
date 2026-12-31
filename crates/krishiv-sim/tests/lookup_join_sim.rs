// SPDX-License-Identifier: Apache-2.0
//! The lookup join's properties in simulation (0.4 S18 part B, design note §3 L4), over krishiv-testkit's
//! `FakeLookupSource` while a writer changes its values on a seeded schedule:
//!
//! - every row's right side is a value list the source held between that row's call and its answer (with a cache,
//!   of a call at most the TTL older than the row);
//! - ordered mode keeps the input's order, and in both modes no row passes a barrier;
//! - no call is in flight when a barrier comes out;
//! - cancelling at any await point leaves no call in flight, and dropping a `next` future loses nothing;
//! - a replay from the last barrier emits each row once more, again with values the source held.
//!
//! Lookup joins are not under the batch == stream oracle: a replay may read newer values.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::future::{Future, poll_fn};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{ConnectorError, LookupAnswer, LookupSource};
use krishiv_exec::TokioClock;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind, StreamFrame};
use krishiv_memory::{Clock, MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_stream::task::{
    FrameInput, LookupCacheConfig, LookupJoinConfig, LookupJoinInput, LookupJoinType,
    LookupOutputMode,
};
use krishiv_testkit::file_format::data::Rng;
use krishiv_testkit::lookup_fake::{CallOutcome, CallRecord, FakeLookupSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::EpochId;

const KEYS: u64 = 12;
const EPOCHS: u64 = 6;
/// Row ids are `epoch * EPOCH_IDS + n`.
const EPOCH_IDS: i64 = 10_000;
const CAPACITY: usize = 16;
const MAX_BATCH_KEYS: usize = 3;
const TIMEOUT: Duration = Duration::from_secs(1);

fn now() -> Instant {
    TokioClock.now()
}

fn millis(rng: &mut Rng, below: u64) -> Duration {
    Duration::from_millis(rng.below(below))
}

fn key(rng: &mut Rng) -> i64 {
    i64::try_from(rng.below(KEYS)).unwrap()
}

/// What a call takes beyond the fake's own polls.
enum Latency {
    /// Nothing.
    None,
    /// Two waits, one in the call before the fake reads its values and one after, each drawn below this many milliseconds.
    Seeded(Rng, u64),
    /// One wait in the call before the fake reads its values.
    Fixed(Duration),
}

impl Latency {
    /// The next call's waits before and after the fake reads its values.
    fn next(&mut self) -> (Option<Duration>, Option<Duration>) {
        match self {
            Self::None => (None, None),
            Self::Seeded(rng, below) => (Some(millis(rng, *below)), Some(millis(rng, *below))),
            Self::Fixed(wait) => (Some(*wait), None),
        }
    }
}

/// The source and what the test sees around it.
struct World {
    fake: FakeLookupSource,
    /// When each version was set, oldest first.
    sets: Mutex<Vec<(Instant, u64)>>,
    /// When the join read each row.
    read_at: Mutex<HashMap<i64, Instant>>,
    /// Keys in flight now, and the most so far.
    in_flight: Mutex<(usize, usize)>,
    latency: Mutex<Latency>,
}

impl World {
    fn new(latency: Latency) -> Arc<Self> {
        Arc::new(Self {
            fake: FakeLookupSource::new(MAX_BATCH_KEYS),
            sets: Mutex::default(),
            read_at: Mutex::default(),
            in_flight: Mutex::default(),
            latency: Mutex::new(latency),
        })
    }

    fn set(&self, key: i64, values: &[&str]) {
        let version = self.fake.set(key, values);
        self.sets.lock().unwrap().push((now(), version));
    }

    /// The version the source had just before `at`.
    fn version_before(&self, at: Instant) -> u64 {
        let sets = self.sets.lock().unwrap();
        sets.iter().rev().find(|(t, _)| *t < at).map_or(0, |s| s.1)
    }

    fn keys_in_flight(&self) -> usize {
        self.in_flight.lock().unwrap().0
    }
}

/// The world's fake as the join's source: adds latency and counts the keys in flight, dropped calls included.
struct Timed(Arc<World>);

struct InFlight<'a>(&'a World, usize);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.in_flight.lock().unwrap().0 -= self.1;
    }
}

impl LookupSource for Timed {
    fn schema(&self) -> SchemaRef {
        self.0.fake.schema()
    }

    fn lookup_key(&self) -> &[String] {
        self.0.fake.lookup_key()
    }

    fn max_batch_keys(&self) -> usize {
        self.0.fake.max_batch_keys()
    }

    fn lookup<'a>(
        &'a self,
        keys: &'a RecordBatch,
    ) -> krishiv_connector_sdk::BoxFuture<'a, Result<LookupAnswer, ConnectorError>> {
        Box::pin(async move {
            let world = self.0.as_ref();
            {
                let mut gauge = world.in_flight.lock().unwrap();
                gauge.0 += keys.num_rows();
                gauge.1 = gauge.1.max(gauge.0);
            }
            let _in_flight = InFlight(world, keys.num_rows());
            let (before, after) = world.latency.lock().unwrap().next();
            let mut call = world.fake.lookup(keys);
            let mut answer = Poll::Pending;
            if let Some(wait) = before {
                // The first poll starts the call in the fake's log, so values set during the wait change during it.
                answer = poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await;
                tokio::time::sleep(wait).await;
            }
            let answer = match answer {
                Poll::Ready(answer) => answer,
                Poll::Pending => call.await,
            };
            if let Some(wait) = after {
                tokio::time::sleep(wait).await;
            }
            answer
        })
    }
}

fn left_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("key", DataType::Int64, true),
    ]))
}

/// Frames, each `gap` after the one before; `next` is cancel-safe (the due time is kept, not the wait).
struct Plan {
    frames: VecDeque<(Duration, StreamFrame)>,
    due: Option<Instant>,
    world: Arc<World>,
}

impl FrameInput for Plan {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(async move {
            let Some((gap, _)) = self.frames.front() else {
                return Ok(None);
            };
            let due = *self.due.get_or_insert_with(|| now() + *gap);
            tokio::time::sleep_until(due.into()).await;
            self.due = None;
            let frame = self.frames.pop_front().map(|(_, f)| f);
            if let Some(StreamFrame::Data(b)) = &frame {
                let mut read_at = self.world.read_at.lock().unwrap();
                for id in ints(b, 0).iter().flatten() {
                    read_at.insert(id, now());
                }
            }
            Ok(frame.map(|f| (0, f)))
        })
    }
}

fn ints(batch: &Batch, column: usize) -> Int64Array {
    let column = batch.data().column(column).as_any();
    column.downcast_ref::<Int64Array>().unwrap().clone()
}

/// Epochs `from..EPOCHS` of the seed's input: data frames of 1 to 5 rows, a tenth of the keys null, then `Barrier`;
/// `End` last. The same seed gives the same rows for an epoch whatever `from` is.
fn frames(seed: u64, from: u64) -> VecDeque<(Duration, StreamFrame)> {
    let mut out = VecDeque::new();
    for epoch in from..EPOCHS {
        let mut rng = Rng::new(seed ^ (epoch + 1).wrapping_mul(0x9E37_79B9));
        let mut id = i64::try_from(epoch).unwrap() * EPOCH_IDS;
        for _ in 0..4 + rng.below(8) {
            let rows = 1 + rng.below(5);
            let keys: Int64Array = (0..rows)
                .map(|_| (!rng.next_u64().is_multiple_of(10)).then(|| key(&mut rng)))
                .collect();
            let end = id + i64::try_from(rows).unwrap();
            let ids = Int64Array::from_iter_values(id..end);
            id = end;
            let batch =
                RecordBatch::try_new(left_schema(), vec![Arc::new(ids), Arc::new(keys)]).unwrap();
            out.push_back((millis(&mut rng, 4), StreamFrame::Data(Batch::new(batch))));
        }
        let barrier = BarrierFrame {
            epoch: EpochId(epoch),
            kind: BarrierKind::Checkpoint,
        };
        out.push_back((millis(&mut rng, 4), StreamFrame::Barrier(barrier)));
    }
    out.push_back((Duration::ZERO, StreamFrame::End));
    out
}

/// The ids of the seed's input from epoch `from`, in order.
fn input_ids(seed: u64, from: u64) -> Vec<i64> {
    let mut out = Vec::new();
    for (_, frame) in frames(seed, from) {
        if let StreamFrame::Data(b) = frame {
            out.extend(ints(&b, 0).values());
        }
    }
    out
}

fn join(
    world: &Arc<World>,
    frames: VecDeque<(Duration, StreamFrame)>,
    output_mode: LookupOutputMode,
) -> LookupJoinInput<Plan> {
    let plan = Plan {
        frames,
        due: None,
        world: Arc::clone(world),
    };
    let config = LookupJoinConfig {
        relation: "dim".to_owned(),
        join_type: LookupJoinType::LeftOuter,
        output_mode,
        left_keys: vec![1],
        capacity: CAPACITY,
        timeout: TIMEOUT,
        max_attempts: 5,
        retry_delay: Duration::from_millis(1),
        retry_on_miss: false,
    };
    let source = Arc::new(Timed(Arc::clone(world)));
    LookupJoinInput::new(plan, &left_schema(), source, config, Arc::new(TokioClock)).unwrap()
}

/// One output row, with the source's version and the time when it came out.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    id: i64,
    key: Option<i64>,
    value: Option<String>,
    version: u64,
    at: Instant,
}

#[derive(Debug)]
enum Out {
    Rows(Vec<Row>),
    /// A barrier's epoch and the keys in flight when it came out.
    Barrier(u64, usize),
    End,
}

fn observe(world: &World, frame: &StreamFrame) -> Out {
    match frame {
        StreamFrame::Data(b) => {
            let (ids, keys) = (ints(b, 0), ints(b, 1));
            let values = b.data().column(3).as_any();
            let values = values.downcast_ref::<StringArray>().unwrap();
            let row = |i: usize| Row {
                id: ids.value(i),
                key: keys.is_valid(i).then(|| keys.value(i)),
                value: values.is_valid(i).then(|| values.value(i).to_owned()),
                version: world.fake.version(),
                at: now(),
            };
            Out::Rows((0..b.num_rows()).map(row).collect())
        }
        StreamFrame::Barrier(b) => Out::Barrier(b.epoch.0, world.keys_in_flight()),
        StreamFrame::End => Out::End,
        other => unreachable!("the plan holds no {other:?}"),
    }
}

/// Reads the join to its end, or `frames` output frames.
async fn collect(join: &mut LookupJoinInput<Plan>, world: &World, frames: usize) -> Vec<Out> {
    let mut out = Vec::new();
    while out.len() < frames {
        let Some((_, frame)) = join.next().await.unwrap() else {
            break;
        };
        out.push(observe(world, &frame));
    }
    out
}

fn rows(out: &[Out]) -> Vec<Row> {
    let mut all = Vec::new();
    for o in out {
        if let Out::Rows(rows) = o {
            all.extend_from_slice(rows);
        }
    }
    all
}

/// The ids in output order, each once however many rows it matched.
fn ids(rows: &[Row]) -> Vec<i64> {
    rows.chunk_by(|a, b| a.id == b.id)
        .map(|g| g[0].id)
        .collect()
}

/// The first L4 property: each input row's values are a value list its key held during one answered call that
/// answered before the row came out, its values current no earlier than `max_age` before the row was read. The
/// fake records versions, so a call with no write since that cutoff reads the same as one made at it; the age of
/// the call itself is the cache's unit tests' to check.
fn check_values(world: &World, rows: &[Row], max_age: Duration) -> Result<(), String> {
    let calls = world.fake.calls();
    let read_at = world.read_at.lock().map_err(|e| e.to_string())?;
    for group in rows.chunk_by(|a, b| a.id == b.id) {
        let row = &group[0];
        // Every output row counts, a NULL-extended one too: the join is left outer.
        let values: Vec<Option<String>> = group.iter().map(|r| r.value.clone()).collect();
        let joined = |list: &[String]| match list {
            [] => vec![None],
            list => list.iter().cloned().map(Some).collect(),
        };
        let held = match row.key {
            None => values == [None],
            Some(k) => {
                let from = world.version_before(read_at[&row.id] - max_age);
                let during = |c: &CallRecord| {
                    c.outcome == CallOutcome::Answered
                        && c.keys.contains(&Some(k))
                        && c.start_version >= from
                        && c.end_version.is_some_and(|end| {
                            end <= row.version
                                && world
                                    .fake
                                    .values_between(k, c.start_version, end)
                                    .iter()
                                    .any(|list| joined(list) == values)
                        })
                };
                calls.iter().any(during)
            }
        };
        if !held {
            return Err(format!("row {row:?} joined to {values:?}"));
        }
    }
    Ok(())
}

/// Every call finished, one way or another.
fn check_log(world: &World) {
    assert_eq!(world.keys_in_flight(), 0);
    for call in world.fake.calls() {
        assert_ne!(call.outcome, CallOutcome::InFlight, "{call:?}");
        assert_eq!(
            call.end_version.is_none(),
            call.outcome == CallOutcome::Dropped,
            "{call:?}"
        );
        assert!(!call.keys.contains(&None), "a null key was sent: {call:?}");
    }
}

/// Changes values until dropped: every 1 to 3 ms a burst of 1 to 3 keys, letting calls run between them, and one
/// step in 20 makes the next call fail.
async fn write(world: Arc<World>, mut rng: Rng) {
    for n in 0u64..=u64::MAX {
        for _ in 0..1 + rng.below(3) {
            let k = key(&mut rng);
            let values: Vec<String> = (0..rng.below(3))
                .map(|i| format!("{k}@{n}.{i}.{}", world.fake.version()))
                .collect();
            world.set(k, &values.iter().map(String::as_str).collect::<Vec<_>>());
            tokio::task::yield_now().await;
        }
        if rng.next_u64().is_multiple_of(20) {
            world.fake.fail_next(1);
        }
        tokio::time::sleep(Duration::from_millis(1) + millis(&mut rng, 3)).await;
    }
}

/// Runs `test` as one simulated host.
fn simulate(seed: u64, limit: Duration, test: impl Future<Output = ()> + 'static) {
    let mut sim = turmoil::Builder::new()
        .rng_seed(seed)
        .simulation_duration(limit)
        .build();
    sim.client("join", async move {
        test.await;
        Ok(())
    });
    sim.run().unwrap();
}

/// A world whose values change while `test` runs.
fn with_writer<F: Future<Output = ()>>(seed: u64, test: impl FnOnce(Arc<World>) -> F + 'static) {
    simulate(seed, Duration::from_secs(60), async move {
        let world = World::new(Latency::Seeded(Rng::new(seed ^ 0xCA11), 6));
        world.fake.set_delay_polls(2);
        let writer = tokio::spawn(write(Arc::clone(&world), Rng::new(seed ^ 0x5E7)));
        test(world).await;
        writer.abort();
    });
}

/// A world of fixed values whose calls answer after 3 polls.
fn constant() -> Arc<World> {
    let world = World::new(Latency::None);
    for k in 0..i64::try_from(KEYS).unwrap() {
        let values = [format!("{k}.a"), format!("{k}.b")];
        let n = usize::try_from(k % 3).unwrap();
        world.set(
            k,
            &values[..n].iter().map(String::as_str).collect::<Vec<_>>(),
        );
    }
    world.fake.set_delay_polls(3);
    world
}

/// The order, barrier and value properties of a whole run.
fn check_run(world: &World, seed: u64, out: &[Out], mode: LookupOutputMode, max_age: Duration) {
    assert!(matches!(out.last(), Some(Out::End)));
    let all = rows(out);
    check_values(world, &all, max_age).unwrap();
    let input = input_ids(seed, 0);
    if mode == LookupOutputMode::Ordered {
        assert_eq!(ids(&all), input, "seed {seed}");
    }
    let mut epoch_rows = Vec::new();
    let mut epoch = 0;
    for o in out {
        match o {
            Out::Rows(rows) => epoch_rows.extend_from_slice(rows),
            Out::Barrier(e, in_flight) => {
                assert_eq!((*e, *in_flight), (epoch, 0), "seed {seed}");
                let mut got = ids(&epoch_rows);
                got.sort_unstable();
                let start = i64::try_from(epoch).unwrap() * EPOCH_IDS;
                let expected: Vec<i64> = input
                    .iter()
                    .copied()
                    .filter(|id| (start..start + EPOCH_IDS).contains(id))
                    .collect();
                assert_eq!(got, expected, "seed {seed} epoch {epoch}");
                epoch_rows.clear();
                epoch += 1;
            }
            Out::End => assert_eq!(world.keys_in_flight(), 0),
        }
    }
    assert_eq!((epoch, epoch_rows.len()), (EPOCHS, 0));
    let most = world.in_flight.lock().unwrap().1;
    assert!(most <= CAPACITY, "{most} keys in flight");
}

#[test]
fn rows_join_values_held_during_their_call_and_never_pass_a_barrier() {
    let changed = Arc::new(Mutex::new((0, 0)));
    for seed in 0..12 {
        for mode in [LookupOutputMode::Ordered, LookupOutputMode::Unordered] {
            let changed = Arc::clone(&changed);
            with_writer(seed, move |world| async move {
                let mut join = join(&world, frames(seed, 0), mode);
                let out = collect(&mut join, &world, usize::MAX).await;
                check_run(&world, seed, &out, mode, Duration::ZERO);
                check_log(&world);
                let calls = world.fake.calls();
                let mut changed = changed.lock().unwrap();
                changed.0 += calls
                    .iter()
                    .filter(|c| c.end_version.is_some_and(|end| end > c.start_version))
                    .count();
                changed.1 += join.stats().retries;
            });
        }
    }
    // The schedule must do what the properties are about: values change during calls, and calls fail.
    let (moved, retries) = *changed.lock().unwrap();
    assert!(moved > 0 && retries > 0, "{moved} moved, {retries} retries");
}

#[test]
fn unordered_output_overtakes_within_an_epoch() {
    let overtakes = Arc::new(Mutex::new(0));
    for seed in 0..4 {
        let overtakes = Arc::clone(&overtakes);
        with_writer(seed, move |world| async move {
            let mut join = join(&world, frames(seed, 0), LookupOutputMode::Unordered);
            let out = collect(&mut join, &world, usize::MAX).await;
            *overtakes.lock().unwrap() += usize::from(!ids(&rows(&out)).is_sorted());
        });
    }
    assert!(*overtakes.lock().unwrap() > 0);
}

#[test]
fn cached_rows_join_values_no_older_than_the_ttl() {
    const TTL: Duration = Duration::from_millis(15);
    let hits = Arc::new(Mutex::new(0));
    for seed in 0..12 {
        let hits = Arc::clone(&hits);
        with_writer(seed, move |world| async move {
            let query = TreePool::new(&MemoryConfig {
                limit: Some(1 << 20),
                ..MemoryConfig::default()
            })
            .child("q", None);
            let id = query.register("lookup cache", None);
            let cache = LookupCacheConfig {
                ttl: Some(TTL),
                max_bytes: 1 << 16,
                missing_keys: true,
            };
            let mode = LookupOutputMode::Ordered;
            let mut join =
                join(&world, frames(seed, 0), mode).with_cache(cache, Reservation::new(query, id));
            let out = collect(&mut join, &world, usize::MAX).await;
            check_run(&world, seed, &out, mode, TTL);
            check_log(&world);
            *hits.lock().unwrap() += join.stats().cache_hits;
        });
    }
    assert!(*hits.lock().unwrap() > 0);
}

#[test]
fn a_value_the_source_did_not_hold_is_caught() {
    with_writer(1, |world| async move {
        let mut join = join(&world, frames(1, 0), LookupOutputMode::Ordered);
        let mut all = rows(&collect(&mut join, &world, usize::MAX).await);
        assert!(check_values(&world, &all, Duration::ZERO).is_ok());
        let joined = all.iter_mut().find(|r| r.value.is_some()).unwrap();
        joined.value = Some("never".to_owned());
        assert!(check_values(&world, &all, Duration::ZERO).is_err());
    });
}

#[test]
fn cancelling_at_every_await_point_leaves_no_call_in_flight() {
    simulate(3, Duration::from_secs(600), async {
        let mut dropped = 0;
        for polls in 0usize.. {
            let world = constant();
            world.fake.fail_next(2);
            let mut finished = false;
            {
                let mut join = join(&world, frames(3, EPOCHS - 1), LookupOutputMode::Unordered);
                let mut run = Box::pin(collect(&mut join, &world, usize::MAX));
                let mut left = polls;
                poll_fn(|cx| {
                    if left == 0 {
                        return Poll::Ready(());
                    }
                    left -= 1;
                    run.as_mut().poll(cx).map(|_| finished = true)
                })
                .await;
            }
            check_log(&world);
            let calls = world.fake.calls();
            dropped += calls
                .iter()
                .filter(|c| c.outcome == CallOutcome::Dropped)
                .count();
            if finished {
                assert!(polls > 10, "only {polls} await points");
                break;
            }
        }
        assert!(dropped > 0);
    });
}

#[test]
fn dropping_a_pending_next_loses_and_repeats_nothing() {
    simulate(5, Duration::from_secs(600), async {
        for mode in [LookupOutputMode::Ordered, LookupOutputMode::Unordered] {
            let world = constant();
            let mut join = join(&world, frames(5, 0), mode);
            let (mut out, mut drops) = (Vec::new(), 0);
            loop {
                match futures::poll!(join.next()) {
                    Poll::Ready(next) => match next.unwrap() {
                        Some((_, frame)) => out.push(observe(&world, &frame)),
                        None => break,
                    },
                    Poll::Pending => {
                        drops += 1;
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
            assert!(drops > 0);
            check_run(&world, 5, &out, mode, Duration::ZERO);
            check_log(&world);
            let calls = world.fake.calls();
            assert!(calls.iter().all(|c| c.outcome == CallOutcome::Answered));
            assert_eq!(calls.len() as u64, join.stats().calls);
        }
    });
}

#[test]
fn a_replay_from_the_last_barrier_joins_values_held_again() {
    let replayed = Arc::new(Mutex::new(0));
    for seed in 0..12 {
        let replayed = Arc::clone(&replayed);
        with_writer(seed, move |world| async move {
            let mode = LookupOutputMode::Ordered;
            // A crash after some output frames: what follows the last barrier was not committed.
            let stop = 5 + usize::try_from(Rng::new(seed).below(30)).unwrap();
            let mut first = join(&world, frames(seed, 0), mode);
            let mut committed = collect(&mut first, &world, stop).await;
            drop(first);
            check_log(&world);
            check_values(&world, &rows(&committed), Duration::ZERO).unwrap();
            let barrier = |o: &Out| matches!(o, Out::Barrier(..));
            let keep = committed.iter().rposition(barrier).map_or(0, |at| at + 1);
            let lost: BTreeSet<i64> = ids(&rows(&committed[keep..])).into_iter().collect();
            committed.truncate(keep);
            let from = match committed.last() {
                Some(Out::Barrier(epoch, _)) => epoch + 1,
                _ => 0,
            };

            let mut second = join(&world, frames(seed, from), mode);
            let again = rows(&collect(&mut second, &world, usize::MAX).await);
            check_values(&world, &again, Duration::ZERO).unwrap();
            check_log(&world);
            let mut all = ids(&rows(&committed));
            all.extend(ids(&again));
            assert_eq!(all, input_ids(seed, 0), "seed {seed}");
            assert!(lost.iter().all(|id| again.iter().any(|r| r.id == *id)));
            *replayed.lock().unwrap() += lost.len();
        });
    }
    assert!(*replayed.lock().unwrap() > 0);
}

/// Design note §7 item 3: calls of 5 ms for `time`, a frame of 4 keys every 2 ms; the keys in flight stay within the
/// capacity and the 99th percentile of the added latency within the timeout.
fn steady(time: Duration) {
    simulate(9, time * 4, async move {
        let world = World::new(Latency::Fixed(Duration::from_millis(5)));
        for k in 0..i64::try_from(KEYS).unwrap() {
            world.set(k, &["v"]);
        }
        let mut late = Vec::new();
        let mut base = 0;
        // Epochs of one second, each its own input, so the frames of an hour are never held at once.
        for _ in 0..time.as_secs() {
            let mut frames = VecDeque::new();
            for _ in 0..500 {
                let ids = Int64Array::from_iter_values(base..base + 4);
                let keys = Int64Array::from_iter_values(
                    (base..base + 4).map(|i| i % i64::try_from(KEYS).unwrap()),
                );
                base += 4;
                let batch =
                    RecordBatch::try_new(left_schema(), vec![Arc::new(ids), Arc::new(keys)]);
                let frame = StreamFrame::Data(Batch::new(batch.unwrap()));
                frames.push_back((Duration::from_millis(2), frame));
            }
            frames.push_back((Duration::ZERO, StreamFrame::End));
            let plan = Plan {
                frames,
                due: None,
                world: Arc::clone(&world),
            };
            let config = LookupJoinConfig {
                relation: "dim".to_owned(),
                join_type: LookupJoinType::Inner,
                output_mode: LookupOutputMode::Ordered,
                left_keys: vec![1],
                capacity: CAPACITY,
                timeout: TIMEOUT,
                max_attempts: 1,
                retry_delay: Duration::ZERO,
                retry_on_miss: false,
            };
            let source = Arc::new(Timed(Arc::clone(&world)));
            let mut join =
                LookupJoinInput::new(plan, &left_schema(), source, config, Arc::new(TokioClock))
                    .unwrap();
            let out = rows(&collect(&mut join, &world, usize::MAX).await);
            assert_eq!(out.len(), 2_000);
            let mut read_at = world.read_at.lock().unwrap();
            late.extend(out.iter().map(|r| r.at - read_at[&r.id]));
            read_at.clear();
        }
        let most = world.in_flight.lock().unwrap().1;
        assert!((4..=CAPACITY).contains(&most), "{most} keys in flight");
        late.sort_unstable();
        let p99 = late[late.len() * 99 / 100];
        assert!(p99 >= Duration::from_millis(5) && p99 <= TIMEOUT, "{p99:?}");
    });
}

#[test]
fn steady_calls_stay_within_capacity_and_timeout() {
    steady(Duration::from_secs(5));
}

#[test]
#[ignore = "an hour of simulated time; run by hand"]
fn an_hour_of_steady_calls_stays_within_capacity_and_timeout() {
    steady(Duration::from_secs(3600));
}
