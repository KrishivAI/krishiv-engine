// SPDX-License-Identifier: Apache-2.0
//! The runtime's streaming query registry (P4-T057a, ADR 0035 §4): one [`StreamInfo`] per
//! streaming query, behind `system.streams`, the web console's Streams page and `ListStreams` of the
//! admin API (the MCP surface comes in a later slice).
//!
//! The streaming runtime owns the numbers: it calls [`StreamRegistry::upsert`] with the latest
//! snapshot of a stream whenever its progress changes (an epoch ends, a checkpoint completes).
//! The registry only keeps them, bounded, and shows them; it never reads a stream itself.

mod advisor;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{ArrayRef, Float64Array, TimestampMicrosecondArray};

pub use advisor::StateSample;
use krishiv_common::error::KrishivError;
use krishiv_exec::MetricsRegistry;
use krishiv_plan::analyzer::Principal;

use crate::sessions::owner_key;
use crate::system::{Kind, Sources, long, text};

/// Streams the registry remembers; past it the oldest stopped one goes.
pub(crate) const MAX_STREAMS: usize = 1000;

/// Where a stream is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamState {
    /// Accepted, not yet processing.
    Starting,
    /// Processing.
    Running,
    /// Ended on request or at the end of its input.
    Stopped,
    /// Ended with an error.
    Failed,
}

impl StreamState {
    /// The `state` column value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }

    /// The slot of this state in [`StreamSummary::count`]; a new variant does not compile until it has one.
    fn slot(self) -> usize {
        match self {
            Self::Starting => 0,
            Self::Running => 1,
            Self::Stopped => 2,
            Self::Failed => 3,
        }
    }

    /// Whether the stream still runs (or is about to).
    #[must_use]
    pub fn is_live(self) -> bool {
        matches!(self, Self::Starting | Self::Running)
    }
}

/// What a stream promises about each record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DeliveryGuarantee {
    /// A record may be delivered more than once after a recovery.
    AtLeastOnce,
    /// Each record's effect happens once.
    ExactlyOnce,
    /// A record may be written more than once; the final state per key is right.
    Idempotent,
    /// A record may be lost; none is written twice.
    AtMostOnce,
    /// A record may be lost, and may be written twice.
    None,
}

#[cfg(feature = "streaming")]
impl From<krishiv_stream::guarantee::Guarantee> for DeliveryGuarantee {
    fn from(given: krishiv_stream::guarantee::Guarantee) -> Self {
        use krishiv_stream::guarantee::Guarantee;
        match given {
            Guarantee::ExactlyOnce => Self::ExactlyOnce,
            Guarantee::Idempotent => Self::Idempotent,
            Guarantee::AtLeastOnce => Self::AtLeastOnce,
            Guarantee::AtMostOnce => Self::AtMostOnce,
            // `Guarantee` is non-exhaustive: an unknown one promises nothing.
            _ => Self::None,
        }
    }
}

impl DeliveryGuarantee {
    /// The `delivery_guarantee` column value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AtLeastOnce => "at_least_once",
            Self::ExactlyOnce => "exactly_once",
            Self::Idempotent => "idempotent",
            Self::AtMostOnce => "at_most_once",
            Self::None => "none",
        }
    }
}

/// A streaming query as `system.streams` shows it. A metric the stream has not measured yet is
/// `None`, shown as NULL.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StreamInfo {
    /// The stream id (unique in the runtime).
    pub stream_id: String,
    /// The name the user gave it, if any.
    pub name: Option<String>,
    /// The principal that started it.
    pub principal: String,
    /// Where it is in its life.
    pub state: StreamState,
    /// When it started, in milliseconds since the Unix epoch.
    pub started_ms: i64,
    /// When it last made progress (an epoch ended), in milliseconds since the Unix epoch.
    pub last_progress_ms: Option<i64>,
    /// The delivery guarantee.
    pub delivery_guarantee: DeliveryGuarantee,
    /// Source lag: records (or bytes, per source) behind the head of the source.
    pub source_lag: Option<i64>,
    /// Event-time watermark lag in milliseconds (now minus the watermark).
    pub watermark_lag_ms: Option<i64>,
    /// Rows per second read over the last epoch.
    pub input_rows_per_sec: Option<f64>,
    /// Latency of the last epoch in milliseconds.
    pub epoch_latency_ms: Option<i64>,
    /// When the last checkpoint completed, in milliseconds since the Unix epoch.
    pub last_checkpoint_ms: Option<i64>,
    /// How long the last checkpoint took.
    pub checkpoint_duration_ms: Option<i64>,
    /// How large the last checkpoint was.
    pub checkpoint_size_bytes: Option<i64>,
    /// How long barriers took to align in the last checkpoint.
    pub checkpoint_alignment_ms: Option<i64>,
    /// The share of time the slowest operator was blocked on its output, 0.0 to 1.0.
    pub backpressure_ratio: Option<f64>,
    /// Bytes of operator state held.
    pub state_size_bytes: Option<i64>,
    /// Rows dropped for arriving after the watermark.
    pub late_rows_dropped: i64,
    /// Why it failed, when it did. Never the text of a statement: `system.streams` shows it to a
    /// read-only copy, which may not read the texts of this session's statements.
    pub error: Option<String>,
    /// The error class of `error`, such as `KRISHIV_INTERNAL_ERROR`. It never quotes data, so a view that may not
    /// show `error` shows this.
    pub error_class: Option<String>,
    /// How old the newest committed result was when it was committed, in milliseconds: the commit
    /// time less the event time (or table snapshot time) of the newest input in the last
    /// committed epoch. The runtime measures it, see [`StreamInfo::record_commit`].
    /// `system.streams` and the `krishiv.stream.freshness.max_ms` gauge show the age of that input
    /// now, so a stream that stops committing grows staler.
    pub freshness_ms: Option<i64>,
    /// How much of a backfill (the input that existed when the stream started) is committed, 0.0
    /// to 1.0. `None` for a stream with no backfill, or whose source cannot size it.
    pub backfill_ratio: Option<f64>,
    /// Advice about operator state that will not scale, one line per operator; `None` when no
    /// operator needs any. See [`StreamInfo::record_state`].
    pub state_hint: Option<String>,
    source_time_ms: Option<i64>,
    owner: String,
}

impl StreamInfo {
    /// A stream that has just started, owned by `principal`.
    #[must_use]
    pub fn new(
        stream_id: impl Into<String>,
        principal: &Principal,
        started_ms: i64,
        delivery_guarantee: DeliveryGuarantee,
    ) -> Self {
        Self {
            stream_id: stream_id.into(),
            name: None,
            principal: principal.name.clone(),
            state: StreamState::Starting,
            started_ms,
            last_progress_ms: None,
            delivery_guarantee,
            source_lag: None,
            watermark_lag_ms: None,
            input_rows_per_sec: None,
            epoch_latency_ms: None,
            last_checkpoint_ms: None,
            checkpoint_duration_ms: None,
            checkpoint_size_bytes: None,
            checkpoint_alignment_ms: None,
            backpressure_ratio: None,
            state_size_bytes: None,
            late_rows_dropped: 0,
            error: None,
            error_class: None,
            freshness_ms: None,
            backfill_ratio: None,
            state_hint: None,
            source_time_ms: None,
            owner: owner_key(principal),
        }
    }

    /// Records a committed epoch: `source_time_ms` is the event time (or table snapshot time) of
    /// the newest input it holds and `commit_ms` when it was committed, both in milliseconds
    /// since the Unix epoch. An input stamped after the commit (a producer clock ahead of this
    /// one) counts as fresh, 0, never as a negative age.
    pub fn record_commit(&mut self, source_time_ms: i64, commit_ms: i64) {
        self.freshness_ms = Some(commit_ms.saturating_sub(source_time_ms).max(0));
        self.source_time_ms = Some(source_time_ms);
    }

    /// How old the newest committed input is at `now_ms`: never less than it was at its commit.
    fn freshness_at(&self, now_ms: i64) -> Option<i64> {
        let at_commit = self.freshness_ms?;
        Some(
            self.source_time_ms
                .map_or(at_commit, |t| at_commit.max(now_ms.saturating_sub(t))),
        )
    }

    /// Records backfill progress as `done` of `total` units (files, offsets or snapshots). A
    /// backfill of nothing is complete; `done` past `total` is capped.
    pub fn record_backfill(&mut self, done: u64, total: u64) {
        #[expect(
            clippy::cast_precision_loss,
            reason = "a progress ratio; units past 2^53 do not occur and would only round"
        )]
        let ratio = if total == 0 {
            1.0
        } else {
            done.min(total) as f64 / total as f64
        };
        self.backfill_ratio = Some(ratio);
    }

    /// Records what the stream's stateful operators measured, replacing the earlier advice.
    pub fn record_state(&mut self, samples: &[StateSample]) {
        self.state_hint = advisor::hint(samples);
    }

    /// Whether `principal` owns the stream (the own-rows rule of every `system` table).
    #[must_use]
    pub fn is_owned_by(&self, principal: &Principal) -> bool {
        self.owner == owner_key(principal)
    }

    fn running(&self) -> bool {
        self.state.is_live()
    }
}

/// The streams of one runtime.
#[derive(Debug, Default)]
pub struct StreamRegistry {
    inner: Mutex<BTreeMap<String, StreamInfo>>,
    /// One count of work per live stream, by stream id (locked inside `inner`).
    working: Mutex<HashMap<String, crate::WorkGuard>>,
    clock: Arc<crate::work_clock::WorkClock>,
}

impl StreamRegistry {
    /// No streams yet; each live one counts as work of `clock`.
    pub(crate) fn with_clock(clock: Arc<crate::work_clock::WorkClock>) -> Self {
        Self {
            clock,
            ..Self::default()
        }
    }

    /// The streams that are starting or running.
    #[must_use]
    pub fn live_count(&self) -> usize {
        self.lock().values().filter(|s| s.running()).count()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, StreamInfo>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records the latest snapshot of a stream, replacing its earlier one. Past
    /// `MAX_STREAMS` the stopped or failed stream that started first is forgotten; running ones never are.
    pub fn upsert(&self, info: StreamInfo) {
        let mut g = self.lock();
        let mut working = self.working.lock().unwrap_or_else(PoisonError::into_inner);
        if info.running() {
            working
                .entry(info.stream_id.clone())
                .or_insert_with(|| self.clock.begin());
        } else {
            working.remove(&info.stream_id);
        }
        drop(working);
        g.insert(info.stream_id.clone(), info);
        while g.len() > MAX_STREAMS {
            let oldest = g
                .values()
                .filter(|s| !s.running())
                .min_by_key(|s| s.started_ms)
                .map(|s| s.stream_id.clone());
            match oldest {
                Some(id) => {
                    g.remove(&id);
                }
                None => break,
            }
        }
    }

    /// The aggregates of the `krishiv.stream.*` gauges at `now_ms`. No stream is named: a scrape
    /// is open to every role, while a stream's own row is only its owner's.
    pub(crate) fn summary(&self, now_ms: i64) -> StreamSummary {
        let g = self.lock();
        let mut out = StreamSummary::default();
        for s in g.values() {
            out.count[s.state.slot()] += 1;
            out.late_rows_dropped = out
                .late_rows_dropped
                .saturating_add(unsigned(s.late_rows_dropped));
            if !s.running() {
                continue;
            }
            let max = |slot: &mut Option<u64>, v: Option<i64>| {
                *slot = (*slot).max(v.map(unsigned));
            };
            max(&mut out.source_lag, s.source_lag);
            max(&mut out.watermark_lag_ms, s.watermark_lag_ms);
            max(&mut out.freshness_ms, s.freshness_at(now_ms));
            max(&mut out.epoch_latency_ms, s.epoch_latency_ms);
            max(&mut out.checkpoint_duration_ms, s.checkpoint_duration_ms);
            max(&mut out.checkpoint_alignment_ms, s.checkpoint_alignment_ms);
            max(
                &mut out.checkpoint_age_ms,
                s.last_checkpoint_ms.map(|t| now_ms.saturating_sub(t)),
            );
            max(
                &mut out.backpressure_percent,
                s.backpressure_ratio.and_then(percent),
            );
            if let Some(bytes) = s.state_size_bytes {
                let sum = out.state_size_bytes.unwrap_or(0);
                out.state_size_bytes = Some(sum.saturating_add(unsigned(bytes)));
            }
        }
        out
    }

    /// Every stream, oldest first, whoever owns it.
    #[must_use]
    pub fn snapshot(&self) -> Vec<StreamInfo> {
        let mut rows: Vec<StreamInfo> = self.lock().values().cloned().collect();
        rows.sort_by(|a, b| (a.started_ms, &a.stream_id).cmp(&(b.started_ms, &b.stream_id)));
        rows
    }
}

/// What the runtime's streams add up to, for the `krishiv.stream.*` gauges. A maximum or sum over
/// running streams is `None` while no running stream has measured it, so the scrape has no sample
/// rather than a zero that reads as healthy.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct StreamSummary {
    /// Remembered streams by state, indexed as [`StreamState`].
    count: [u64; 4],
    late_rows_dropped: u64,
    source_lag: Option<u64>,
    watermark_lag_ms: Option<u64>,
    freshness_ms: Option<u64>,
    epoch_latency_ms: Option<u64>,
    checkpoint_age_ms: Option<u64>,
    checkpoint_duration_ms: Option<u64>,
    checkpoint_alignment_ms: Option<u64>,
    backpressure_percent: Option<u64>,
    state_size_bytes: Option<u64>,
}

/// A reported number as a gauge value: a negative one is 0.
fn unsigned(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

/// A ratio as whole percent, rounded, within 0..=100; `None` for NaN.
fn percent(ratio: f64) -> Option<i64> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the value is clamped to 0..=100 first"
    )]
    (!ratio.is_nan()).then(|| (ratio.clamp(0.0, 1.0) * 100.0).round() as i64)
}

/// One gauge read off a summary.
type SummaryRead = fn(&StreamSummary) -> Option<u64>;

/// Registers the `krishiv.stream.*` scrape-time gauges over `streams`.
pub(crate) fn register_gauges(
    metrics: &MetricsRegistry,
    streams: &Arc<StreamRegistry>,
) -> Result<(), KrishivError> {
    let states = [
        StreamState::Starting,
        StreamState::Running,
        StreamState::Stopped,
        StreamState::Failed,
    ];
    for state in states {
        let streams = Arc::clone(streams);
        metrics.add_gauge(
            "krishiv.stream.queries",
            vec![("state".to_owned(), state.as_str().to_owned())],
            move || Some(streams.summary(now_ms()).count[state.slot()]),
        )?;
    }
    let gauges: &[(&str, SummaryRead)] = &[
        ("krishiv.stream.late_rows_dropped", |s| {
            Some(s.late_rows_dropped)
        }),
        ("krishiv.stream.source.lag.max", |s| s.source_lag),
        ("krishiv.stream.watermark.lag.max_ms", |s| {
            s.watermark_lag_ms
        }),
        ("krishiv.stream.freshness.max_ms", |s| s.freshness_ms),
        ("krishiv.stream.epoch.latency.max_ms", |s| {
            s.epoch_latency_ms
        }),
        ("krishiv.stream.checkpoint.age.max_ms", |s| {
            s.checkpoint_age_ms
        }),
        ("krishiv.stream.checkpoint.duration.max_ms", |s| {
            s.checkpoint_duration_ms
        }),
        ("krishiv.stream.checkpoint.alignment.max_ms", |s| {
            s.checkpoint_alignment_ms
        }),
        ("krishiv.stream.backpressure.max_percent", |s| {
            s.backpressure_percent
        }),
        ("krishiv.stream.state.size", |s| s.state_size_bytes),
    ];
    for &(name, read) in gauges {
        let streams = Arc::clone(streams);
        metrics.add_gauge(name, Vec::new(), move || read(&streams.summary(now_ms())))?;
    }
    Ok(())
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// The columns of `system.streams` for the session that asked.
pub(crate) fn columns(sources: &Sources) -> Vec<ArrayRef> {
    let all = sources.monitor.sees_all();
    let me = sources.monitor.owner();
    let rows: Vec<StreamInfo> = sources
        .sessions
        .streams
        .snapshot()
        .into_iter()
        .filter(|r| all || r.owner == me)
        .collect();
    let now = now_ms();
    let time = |f: &dyn Fn(&StreamInfo) -> Option<i64>| -> ArrayRef {
        Arc::new(
            TimestampMicrosecondArray::from_iter(
                rows.iter().map(|r| f(r).map(|m| m.saturating_mul(1000))),
            )
            .with_timezone("UTC"),
        )
    };
    let double = |f: &dyn Fn(&StreamInfo) -> Option<f64>| -> ArrayRef {
        Arc::new(Float64Array::from_iter(rows.iter().map(f)))
    };
    vec![
        text(rows.iter().map(|r| Some(r.stream_id.as_str()))),
        text(rows.iter().map(|r| r.name.as_deref())),
        text(rows.iter().map(|r| Some(r.principal.as_str()))),
        text(rows.iter().map(|r| Some(r.state.as_str()))),
        time(&|r| Some(r.started_ms)),
        time(&|r| r.last_progress_ms),
        text(rows.iter().map(|r| Some(r.delivery_guarantee.as_str()))),
        long(rows.iter().map(|r| r.source_lag)),
        long(rows.iter().map(|r| r.watermark_lag_ms)),
        double(&|r| r.input_rows_per_sec),
        long(rows.iter().map(|r| r.epoch_latency_ms)),
        time(&|r| r.last_checkpoint_ms),
        long(rows.iter().map(|r| r.checkpoint_duration_ms)),
        long(rows.iter().map(|r| r.checkpoint_size_bytes)),
        long(rows.iter().map(|r| r.checkpoint_alignment_ms)),
        double(&|r| r.backpressure_ratio),
        long(rows.iter().map(|r| r.state_size_bytes)),
        long(rows.iter().map(|r| Some(r.late_rows_dropped))),
        text(rows.iter().map(|r| r.error.as_deref())),
        text(rows.iter().map(|r| r.error_class.as_deref())),
        long(rows.iter().map(|r| r.freshness_at(now))),
        double(&|r| r.backfill_ratio),
        text(rows.iter().map(|r| r.state_hint.as_deref())),
    ]
}

/// The columns of `system.streams`: `(name, kind, nullable)`.
pub(crate) fn layout() -> Vec<(&'static str, Kind, bool)> {
    use Kind::{Double, Long, Text, Time};
    vec![
        ("stream_id", Text, false),
        ("name", Text, true),
        ("principal", Text, false),
        ("state", Text, false),
        ("started_at", Time, false),
        ("last_progress_at", Time, true),
        ("delivery_guarantee", Text, false),
        ("source_lag", Long, true),
        ("watermark_lag_ms", Long, true),
        ("input_rows_per_sec", Double, true),
        ("epoch_latency_ms", Long, true),
        ("last_checkpoint_at", Time, true),
        ("checkpoint_duration_ms", Long, true),
        ("checkpoint_size_bytes", Long, true),
        ("checkpoint_alignment_ms", Long, true),
        ("backpressure_ratio", Double, true),
        ("state_size_bytes", Long, true),
        ("late_rows_dropped", Long, false),
        ("error", Text, true),
        ("error_class", Text, true),
        ("freshness_ms", Long, true),
        ("backfill_ratio", Double, true),
        ("state_hint", Text, true),
    ]
}

#[cfg(test)]
mod tests {
    use krishiv_plan::analyzer::PrincipalKind;

    use super::*;

    fn stream(id: &str, who: &str, started: i64) -> StreamInfo {
        StreamInfo::new(
            id,
            &Principal::new(who, PrincipalKind::User),
            started,
            DeliveryGuarantee::ExactlyOnce,
        )
    }

    #[test]
    fn freshness_ages_while_a_stream_commits_nothing() {
        let mut s = stream("a", "ann", 0);
        s.state = StreamState::Running;
        assert_eq!(s.freshness_at(9_000), None);
        s.record_commit(1_000, 1_400);
        let r = StreamRegistry::default();
        r.upsert(s);
        assert_eq!(r.summary(1_400).freshness_ms, Some(400));
        assert_eq!(r.summary(61_000).freshness_ms, Some(60_000));
        // A scrape clock behind the commit never shows less than the age at commit.
        assert_eq!(r.summary(0).freshness_ms, Some(400));
    }

    #[test]
    fn upsert_replaces_and_orders_by_start() {
        let r = StreamRegistry::default();
        r.upsert(stream("b", "ann", 20));
        r.upsert(stream("a", "ann", 10));
        let mut again = stream("b", "ann", 20);
        again.state = StreamState::Running;
        r.upsert(again);
        let rows = r.snapshot();
        assert_eq!(
            rows.iter()
                .map(|s| s.stream_id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        assert_eq!(rows[1].state, StreamState::Running);
    }

    #[test]
    fn the_cap_forgets_stopped_streams_never_running_ones() {
        let r = StreamRegistry::default();
        let mut first = stream("s0", "ann", 0);
        first.state = StreamState::Running;
        r.upsert(first);
        for i in 1..=MAX_STREAMS {
            let mut s = stream(&format!("s{i}"), "ann", i64::try_from(i).unwrap_or(0));
            s.state = StreamState::Stopped;
            r.upsert(s);
        }
        let rows = r.snapshot();
        assert_eq!(rows.len(), MAX_STREAMS);
        assert!(
            rows.iter().any(|s| s.stream_id == "s0"),
            "running stream kept"
        );
        assert!(
            !rows.iter().any(|s| s.stream_id == "s1"),
            "oldest stopped one went"
        );
    }

    fn running(id: &str) -> StreamInfo {
        let mut s = stream(id, "ann", 1);
        s.state = StreamState::Running;
        s
    }

    #[test]
    fn a_commit_measures_freshness_and_clamps_a_clock_ahead() {
        let mut s = running("a");
        s.record_commit(1_000, 1_750);
        assert_eq!(s.freshness_ms, Some(750));
        s.record_commit(2_000, 1_750);
        assert_eq!(s.freshness_ms, Some(0));
        s.record_commit(i64::MIN, i64::MAX);
        assert_eq!(s.freshness_ms, Some(i64::MAX));
    }

    #[test]
    fn backfill_progress_is_a_ratio_capped_at_one() {
        let mut s = running("a");
        assert_eq!(s.backfill_ratio, None);
        for (done, total, want) in [
            (0, 8, 0.0),
            (2, 8, 0.25),
            (8, 8, 1.0),
            (9, 8, 1.0),
            (0, 0, 1.0),
        ] {
            s.record_backfill(done, total);
            assert_eq!(s.backfill_ratio, Some(want), "{done} of {total}");
        }
    }

    #[test]
    fn an_empty_registry_counts_zero_and_measures_nothing() {
        let r = StreamRegistry::default();
        assert_eq!(r.summary(5_000), StreamSummary::default());
    }

    #[test]
    fn the_summary_takes_the_worst_running_stream_and_sums_state() {
        let r = StreamRegistry::default();
        let mut a = running("a");
        a.source_lag = Some(10);
        a.watermark_lag_ms = Some(900);
        a.freshness_ms = Some(40);
        a.epoch_latency_ms = Some(120);
        a.last_checkpoint_ms = Some(4_000);
        a.checkpoint_duration_ms = Some(30);
        a.checkpoint_alignment_ms = Some(5);
        a.backpressure_ratio = Some(0.256);
        a.state_size_bytes = Some(100);
        a.late_rows_dropped = 3;
        r.upsert(a);
        let mut b = running("b");
        b.source_lag = Some(70);
        b.watermark_lag_ms = Some(100);
        b.last_checkpoint_ms = Some(1_500);
        b.backpressure_ratio = Some(0.1);
        b.state_size_bytes = Some(50);
        b.late_rows_dropped = 4;
        r.upsert(b);
        assert_eq!(
            r.summary(5_000),
            StreamSummary {
                count: [0, 2, 0, 0],
                late_rows_dropped: 7,
                source_lag: Some(70),
                watermark_lag_ms: Some(900),
                freshness_ms: Some(40),
                epoch_latency_ms: Some(120),
                checkpoint_age_ms: Some(3_500),
                checkpoint_duration_ms: Some(30),
                checkpoint_alignment_ms: Some(5),
                backpressure_percent: Some(26),
                state_size_bytes: Some(150),
            }
        );
    }

    #[test]
    fn an_ended_stream_counts_but_does_not_hold_a_lag() {
        let r = StreamRegistry::default();
        for (id, state) in [("s", StreamState::Stopped), ("f", StreamState::Failed)] {
            let mut s = stream(id, "ann", 1);
            s.state = state;
            s.source_lag = Some(1_000_000);
            s.state_size_bytes = Some(9);
            s.late_rows_dropped = 2;
            r.upsert(s);
        }
        r.upsert(stream("new", "ann", 2));
        assert_eq!(
            r.summary(0),
            StreamSummary {
                count: [1, 0, 1, 1],
                late_rows_dropped: 4,
                ..StreamSummary::default()
            }
        );
    }

    #[test]
    fn out_of_range_reports_stay_within_the_gauge() {
        let r = StreamRegistry::default();
        let mut s = running("a");
        s.source_lag = Some(-5);
        s.backpressure_ratio = Some(7.5);
        s.last_checkpoint_ms = Some(9_000);
        s.late_rows_dropped = -1;
        r.upsert(s);
        let got = r.summary(5_000);
        assert_eq!(got.source_lag, Some(0));
        assert_eq!(got.backpressure_percent, Some(100));
        assert_eq!(got.checkpoint_age_ms, Some(0));
        assert_eq!(got.late_rows_dropped, 0);
        let mut nan = running("a");
        nan.backpressure_ratio = Some(f64::NAN);
        r.upsert(nan);
        assert_eq!(r.summary(5_000).backpressure_percent, None);
    }

    #[test]
    fn ownership_follows_the_principal() {
        let s = stream("a", "ann", 1);
        assert!(s.is_owned_by(&Principal::new("ann", PrincipalKind::User)));
        assert!(!s.is_owned_by(&Principal::new("bob", PrincipalKind::User)));
    }

    #[test]
    fn the_layout_has_one_entry_per_field_shown() {
        assert_eq!(layout().len(), 23);
    }
}
