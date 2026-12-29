// SPDX-License-Identifier: Apache-2.0
//! Structured logs (ADR 0035, P2-T116): JSON records that carry the query's ids, and a rate limit
//! per callsite. Behind the feature `telemetry-logs`.
//!
//! The engine writes events inside the `krishiv.query` span (`telemetry.rs`); this module is how
//! a binary turns them into records. [`json_layer`] prints each event as one JSON object with the
//! span list, so a record shows `krishiv.query_id`, `krishiv.session_id`, `krishiv.trace_id` and
//! `krishiv.principal` of the query it was written in, and the sanitized `db.query.text` (every
//! literal replaced by `?`), never the statement's text or values. [`EventRateLimit`] keeps one
//! failing query in a loop from filling the disk: each callsite may write a fixed number of events
//! per second, and the rest are counted ([`EventRateLimit::dropped`]), not written. Spans are never
//! limited.
//!
//! A raised level (`log_levels`, OB8) adds the `DEBUG` events of one session or tenant. They are
//! written by `raised_layer`, which never writes a text field's value unless its name is on a
//! short list of ids and names: a debug event's error text can quote the statement's literals.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use std::io::Write as _;

use tracing::Subscriber;
use tracing::metadata::LevelFilter;
use tracing::span::{Attributes, Id, Record};
use tracing_subscriber::Layer;
use tracing_subscriber::filter::FilterExt as _;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::{FormatTime as _, SystemTime};
use tracing_subscriber::layer::{Context, Filter, SubscriberExt as _};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt as _;

use crate::log_levels::{self, LogLevels};

/// A fixed one-second window per key: the first `limit` calls in a window pass.
#[derive(Debug)]
pub(crate) struct Windows<K> {
    limit: u32,
    seen: Mutex<HashMap<K, (Instant, u32)>>,
}

impl<K: Hash + Eq> Windows<K> {
    pub(crate) fn new(limit: u32) -> Self {
        Self {
            limit,
            seen: Mutex::new(HashMap::new()),
        }
    }

    /// Whether the call for `key` at `now` passes.
    pub(crate) fn admit(&self, key: K, now: Instant) -> bool {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = seen.entry(key).or_insert((now, 0));
        if now.duration_since(slot.0) >= Duration::from_secs(1) {
            *slot = (now, 0);
        }
        slot.1 = slot.1.saturating_add(1);
        slot.1 <= self.limit
    }
}

/// Events every [`EventRateLimit`] in the process has dropped.
static DROPPED_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Events the rate limits of this process have dropped so far, for a binary to report at exit
/// or a metrics endpoint to export (the layer has no handle once it is installed).
#[must_use]
pub fn dropped_events() -> u64 {
    DROPPED_TOTAL.load(Ordering::Relaxed)
}

/// A per-layer filter that lets each event callsite write `per_second` events per second.
#[derive(Debug)]
pub struct EventRateLimit {
    windows: Windows<tracing::callsite::Identifier>,
    dropped: AtomicU64,
}

impl EventRateLimit {
    /// A limit of `per_second` events per callsite per second.
    #[must_use]
    pub fn new(per_second: u32) -> Self {
        Self {
            windows: Windows::new(per_second),
            dropped: AtomicU64::new(0),
        }
    }

    /// Events dropped so far.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

impl<S: Subscriber> Filter<S> for EventRateLimit {
    fn enabled(&self, _meta: &tracing::Metadata<'_>, _cx: &Context<'_, S>) -> bool {
        true
    }

    /// Decided per event: the callsite's interest stays "sometimes".
    fn callsite_enabled(
        &self,
        _meta: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn event_enabled(&self, event: &tracing::Event<'_>, _cx: &Context<'_, S>) -> bool {
        self.admit(event.metadata())
    }
}

impl EventRateLimit {
    /// Takes one of the callsite's slots of this second, and counts the event when none is left.
    fn admit(&self, meta: &tracing::Metadata<'_>) -> bool {
        let pass = self.windows.admit(meta.callsite(), Instant::now());
        if !pass {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            DROPPED_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
        pass
    }
}

/// The target of the planner's warnings, which can quote the statement's literals (a hint's
/// string parameter): the JSON logs never carry it.
pub(crate) const WARNING_TARGET: &str = "krishiv::session::warnings";

/// The JSON layer: one object per event with the fields, the current span and the span list,
/// written to `writer`, at `INFO` and above, at most `per_second` events per callsite per second.
pub fn json_layer<S, W>(per_second: u32, writer: W) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + 'static,
{
    tracing_subscriber::fmt::layer()
        .json()
        .with_current_span(true)
        .with_span_list(true)
        .with_writer(writer)
        .with_filter(EventRateLimit::new(per_second).and(LevelFilter::INFO).and(
            tracing_subscriber::filter::filter_fn(|m| m.target() != WARNING_TARGET),
        ))
}

/// Text fields of a raised event that are ids or names of the engine's own, written as they are.
/// Every other text field is written as `?`. A debug message is a fixed string: values go in
/// fields.
const PLAIN_FIELDS: [&str; 7] = [
    "message",
    "error_id",
    "class",
    "filter",
    "cohort",
    "requester",
    "python",
];

/// The span fields a raised event is written with.
const SPAN_FIELDS: [&str; 4] = [
    "krishiv.session_id",
    "krishiv.query_id",
    "krishiv.tenant",
    "krishiv.trace_id",
];

/// What a span of the engine says about whose it is.
#[derive(Default)]
struct SpanIds(Vec<(&'static str, String)>);

impl SpanIds {
    fn keep(&mut self, name: &'static str, value: String) {
        if SPAN_FIELDS.contains(&name) {
            self.0.retain(|(n, _)| *n != name);
            self.0.push((name, value));
        }
    }
}

impl tracing::field::Visit for SpanIds {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.keep(field.name(), value.to_owned());
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.keep(field.name(), format!("{value:?}"));
    }
}

/// The fields of a raised event, with text masked.
#[derive(Default)]
struct Masked(serde_json::Map<String, serde_json::Value>);

impl Masked {
    fn put(&mut self, field: &tracing::field::Field, value: impl Into<serde_json::Value>) {
        self.0.insert(field.name().to_owned(), value.into());
    }
}

impl tracing::field::Visit for Masked {
    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.put(field, value);
    }

    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.put(field, value);
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.put(field, value);
    }

    fn record_f64(&mut self, field: &tracing::field::Field, value: f64) {
        self.put(field, value);
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        let plain = PLAIN_FIELDS.contains(&field.name());
        self.put(field, if plain { value } else { "?" });
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let plain = PLAIN_FIELDS.contains(&field.name());
        let text = if plain {
            format!("{value:?}")
        } else {
            "?".to_owned()
        };
        self.put(field, text);
    }
}

/// Writes the `DEBUG` events of the sessions and tenants [`LogLevels`] has raised.
struct Raised<W> {
    levels: &'static LogLevels,
    writer: W,
    /// Applied after the scope check: events of sessions that are not raised take no slot.
    limit: EventRateLimit,
}

impl<S, W> Layer<S> for Raised<W>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + 'static,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, cx: Context<'_, S>) {
        let mut ids = SpanIds::default();
        attrs.record(&mut ids);
        if let Some(span) = cx.span(id) {
            span.extensions_mut().insert(ids);
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, cx: Context<'_, S>) {
        if let Some(span) = cx.span(id)
            && let Some(ids) = span.extensions_mut().get_mut::<SpanIds>()
        {
            values.record(ids);
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, cx: Context<'_, S>) {
        let meta = event.metadata();
        // `INFO` and above are the plain layer's.
        if *meta.level() != tracing::Level::DEBUG || !self.levels.any() {
            return;
        }
        let mut ids = SpanIds::default();
        for span in cx
            .event_scope(event)
            .into_iter()
            .flat_map(tracing_subscriber::registry::Scope::from_root)
        {
            if let Some(found) = span.extensions().get::<SpanIds>() {
                for (name, value) in &found.0 {
                    ids.keep(name, value.clone());
                }
            }
        }
        let of = |name| {
            ids.0
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| v.as_str())
        };
        if !self.levels.raised(
            of("krishiv.session_id"),
            of("krishiv.tenant"),
            Instant::now(),
        ) {
            return;
        }
        if !self.limit.admit(meta) {
            return;
        }
        let mut fields = Masked::default();
        event.record(&mut fields);
        let mut time = String::new();
        // Writing into a String does not fail.
        let _ = SystemTime.format_time(&mut Writer::new(&mut time));
        let span: serde_json::Map<String, serde_json::Value> = ids
            .0
            .into_iter()
            .map(|(n, v)| (n.to_owned(), v.into()))
            .collect();
        let line = serde_json::json!({
            "timestamp": time,
            "level": "DEBUG",
            "target": meta.target(),
            "fields": fields.0,
            "span": span,
        });
        let mut out = self.writer.make_writer();
        // A log line that cannot be written has nowhere to be reported.
        let _ = out.write_all(format!("{line}\n").as_bytes());
    }
}

/// The layer of the raised events: only the engine's own targets (a library's debug events can
/// carry request headers), and at most `per_second` events per callsite per second.
fn raised_layer<S, W>(per_second: u32, writer: W, levels: &'static LogLevels) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + 'static,
{
    let ours = tracing_subscriber::filter::filter_fn(|m| {
        m.target().starts_with("krishiv")
            && m.target() != WARNING_TARGET
            && *m.level() <= tracing::Level::DEBUG
    });
    let limit = EventRateLimit::new(per_second);
    Raised {
        levels,
        writer,
        limit,
    }
    .with_filter(ours)
}

/// The layer that writes the `DEBUG` events `PUT /logLevels` raises, for a binary that builds
/// its own subscriber next to [`json_layer`]. Call [`mark_log_levels_read`] once the
/// subscriber is installed.
pub fn raised_json_layer<S, W>(per_second: u32, writer: W) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + 'static,
{
    raised_layer(per_second, writer, log_levels::table())
}

/// Records that the installed subscriber holds [`raised_json_layer`]: a raise writes lines.
pub fn mark_log_levels_read() {
    log_levels::table().mark_read();
}

/// Why [`install_json_logs`] did not install the JSON layer.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LogInstallError {
    /// A global tracing subscriber is already set in this process.
    #[error("a global tracing subscriber is already set")]
    SubscriberAlreadySet,
}

/// Installs [`json_layer`] and the layer of the raised levels on standard error as the process's subscriber.
///
/// # Errors
/// [`LogInstallError::SubscriberAlreadySet`] when a global subscriber is already set.
pub fn install_json_logs(per_second: u32) -> Result<(), LogInstallError> {
    tracing_subscriber::registry()
        .with(json_layer(per_second, std::io::stderr))
        .with(raised_layer(
            per_second,
            std::io::stderr,
            log_levels::table(),
        ))
        .try_init()
        .map_err(|_| LogInstallError::SubscriberAlreadySet)?;
    mark_log_levels_read();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_passes_its_limit_per_second_and_each_key_has_its_own() {
        let w = Windows::new(3);
        let t0 = Instant::now();
        let a: Vec<bool> = (0..5).map(|_| w.admit("a", t0)).collect();
        assert_eq!(a, [true, true, true, false, false]);
        assert!(w.admit("b", t0), "another key has its own window");
        let later = t0 + Duration::from_millis(1000);
        assert!(w.admit("a", later), "a new window passes again");
        assert!(w.admit("a", later) && w.admit("a", later));
        assert!(!w.admit("a", later));
        assert!(!w.admit("a", later + Duration::from_millis(500)));
    }

    #[test]
    fn a_raised_session_writes_its_debug_events_with_text_masked() {
        let sink = Sink(std::sync::Arc::default());
        let levels: &'static LogLevels = Box::leak(Box::default());
        let subscriber = tracing_subscriber::registry().with(raised_layer(
            // One a second: an event of another session must not use it.
            1,
            {
                let sink = sink.clone();
                move || sink.clone()
            },
            levels,
        ));
        // Only the server that installs the layer says that levels are read.
        assert!(!levels.is_read());
        tracing::subscriber::with_default(subscriber, || {
            let emit = |session: &str| {
                let span = tracing::info_span!(
                    "krishiv.query",
                    krishiv.session_id = session,
                    krishiv.tenant = tracing::field::Empty,
                    db.query.text = "select ?",
                );
                span.record("krishiv.tenant", "acme");
                let _in = span.enter();
                tracing::debug!(
                    target: "krishiv::t",
                    rows = 7_u64,
                    class = %"SOME_CLASS",
                    error = %"bad value 'hunter2'",
                    path = "/data/u=ann",
                    "refused"
                );
                tracing::debug!(target: "hyper::proto", "a library's event");
                tracing::trace!(target: "krishiv::t", "too fine");
                tracing::info!(target: "krishiv::t", "the plain layer's");
            };
            emit("s1");
            levels.set(
                crate::log_levels::LogScope::Session("s1".into()),
                Duration::from_secs(60),
                Instant::now(),
            );
            emit("s2");
            emit("s1");
        });
        let out = sink.text();
        assert_eq!(out.lines().count(), 1, "{out}");
        let line: serde_json::Value = serde_json::from_str(out.trim()).expect("one JSON object");
        assert_eq!(line["span"]["krishiv.session_id"], "s1");
        assert_eq!(line["span"]["krishiv.tenant"], "acme");
        assert_eq!(line["fields"]["message"], "refused");
        assert_eq!(line["fields"]["rows"], 7);
        assert_eq!(line["fields"]["class"], "SOME_CLASS");
        assert_eq!(line["fields"]["error"], "?");
        assert_eq!(line["fields"]["path"], "?");
        assert!(!out.contains("hunter2") && !out.contains("ann") && !out.contains("select"));
    }

    #[derive(Clone)]
    struct Sink(std::sync::Arc<Mutex<Vec<u8>>>);

    impl Sink {
        fn text(&self) -> String {
            let written = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            String::from_utf8_lossy(&written).into_owned()
        }
    }

    impl std::io::Write for Sink {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend_from_slice(b);
            Ok(b.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn events_over_the_limit_are_counted_in_the_process_total() {
        let sink = Sink(std::sync::Arc::default());
        let subscriber = tracing_subscriber::registry().with(json_layer(2, {
            let sink = sink.clone();
            move || sink.clone()
        }));
        let before = dropped_events();
        tracing::subscriber::with_default(subscriber, || {
            for _ in 0..5 {
                tracing::info!("one callsite, five events");
            }
        });
        let written = sink
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert_eq!(written.iter().filter(|b| **b == b'\n').count(), 2);
        assert!(dropped_events() - before >= 3);
    }
}
