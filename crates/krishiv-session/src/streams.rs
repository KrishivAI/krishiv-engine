// SPDX-License-Identifier: Apache-2.0
//! The runtime's streaming query registry (P4-T057a, ADR 0035 §4): one [`StreamInfo`] per
//! streaming query, behind `system.streams`, the web console's Streams page and `ListStreams` of the
//! admin API (the MCP surface comes in a later slice).
//!
//! The streaming runtime owns the numbers: it calls [`StreamRegistry::upsert`] with the latest
//! snapshot of a stream whenever its progress changes (an epoch ends, a checkpoint completes).
//! The registry only keeps them, bounded, and shows them; it never reads a stream itself.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{ArrayRef, Float64Array, TimestampMicrosecondArray};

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
    /// When it last made progress (an epoch ended).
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
    /// When the last checkpoint completed.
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
            owner: owner_key(principal),
        }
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

    /// Every stream, oldest first, whoever owns it.
    #[must_use]
    pub fn snapshot(&self) -> Vec<StreamInfo> {
        let mut rows: Vec<StreamInfo> = self.lock().values().cloned().collect();
        rows.sort_by(|a, b| (a.started_ms, &a.stream_id).cmp(&(b.started_ms, &b.stream_id)));
        rows
    }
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

    #[test]
    fn ownership_follows_the_principal() {
        let s = stream("a", "ann", 1);
        assert!(s.is_owned_by(&Principal::new("ann", PrincipalKind::User)));
        assert!(!s.is_owned_by(&Principal::new("bob", PrincipalKind::User)));
    }

    #[test]
    fn the_layout_has_one_entry_per_field_shown() {
        assert_eq!(layout().len(), 19);
    }
}
