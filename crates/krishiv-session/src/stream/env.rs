// SPDX-License-Identifier: Apache-2.0
//! What the streaming driver asks of its surroundings, for a query of a session: the clock, the
//! progress reports of the query's handles and the log.

use std::sync::atomic::{AtomicI64, Ordering};

use krishiv_stream::coordinator::run::EpochRows;

use super::{SinkProgress, SourceProgress};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_memory::{Clock, SystemClock};
use krishiv_stream::coordinator::drive::{DriverEnv, OperatorNoData, Progress};
use krishiv_types::stream::SourceId;

use super::registry::Launch;
use super::rights::Rights;

/// The driver's surroundings for one run of a query.
pub(super) struct Env {
    pub(super) launch: Launch,
    pub(super) rights: Rights,
    pub(super) reported: Reported,
}

/// What progress reports say about the query's sources and sink.
pub(super) struct Reported {
    /// Each source's description, in the order of the plan.
    sources: Vec<(SourceId, String)>,
    sink: String,
    /// Spark does not count the rows given to `foreachBatch`.
    sink_counts: bool,
    /// When the last check started, reported or not; `i64::MIN` before the first.
    previous_ms: AtomicI64,
}

impl Reported {
    pub(super) fn new(sources: Vec<(SourceId, String)>, sink: String, sink_counts: bool) -> Self {
        Self {
            sources,
            sink,
            sink_counts,
            previous_ms: AtomicI64::new(i64::MIN),
        }
    }
}

impl Env {
    /// Reports one epoch, or with no duration and no rows, one check that found nothing.
    fn report(
        &self,
        batch_id: u64,
        at_ms: i64,
        duration_ms: Option<i64>,
        rows: Option<&EpochRows>,
    ) {
        let reported = &self.reported;
        let previous = reported.previous_ms.swap(at_ms, Ordering::Relaxed);
        let written = rows
            .filter(|_| reported.sink_counts)
            .map_or(-1, |rows| i64::try_from(rows.rows_out).unwrap_or(i64::MAX));
        let sources = (reported.sources.iter())
            .map(|(id, description)| SourceProgress {
                description: description.clone(),
                num_input_rows: rows
                    .and_then(|rows| rows.by_source.get(id))
                    .map_or(0, |n| *n),
            })
            .collect();
        self.launch.progress(
            batch_id,
            at_ms,
            duration_ms,
            (previous != i64::MIN).then_some(previous),
            sources,
            SinkProgress {
                description: reported.sink.clone(),
                num_output_rows: written,
            },
        );
    }
}

impl DriverEnv for Env {
    fn now_ms(&self) -> i64 {
        crate::system::now_ms()
    }

    fn sleep_until(&self, at_ms: i64) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            // The wall clock may be set while the timer runs, so the time is read again after it.
            loop {
                let left = at_ms.saturating_sub(self.now_ms());
                let Ok(left @ 1..) = u64::try_from(left) else {
                    return;
                };
                // At most a minute at once, so a clock set forward is noticed.
                let wake = Instant::now() + Duration::from_millis(left.min(60_000));
                match SystemClock::default().sleep_until(wake) {
                    Ok(sleep) => sleep.await,
                    Err(e) => {
                        tracing::warn!("a streaming query cannot wait for its next trigger: {e}");
                        return;
                    }
                }
            }
        })
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        // `run_query` asks the query's own operators; nothing else here wants an epoch without data.
        Vec::new()
    }

    fn progress(&self, progress: Progress) {
        match progress {
            Progress::Epoch {
                epoch,
                started_ms,
                ended_ms,
                rows,
            } => self.report(
                epoch.0,
                started_ms,
                Some(ended_ms.saturating_sub(started_ms)),
                Some(&rows),
            ),
            Progress::Idle { pending, at_ms } => self.report(pending.0, at_ms, None, None),
        }
    }

    fn tick(&self) {
        self.launch.tick();
    }

    fn idle(&self, started_ms: i64) {
        // Spark's next progress names this check as the one before it, also when the check itself
        // was too soon after the last report to be reported.
        self.reported
            .previous_ms
            .store(started_ms, Ordering::Relaxed);
        self.launch.idle();
    }

    fn before_epoch(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(self.rights.check())
    }

    fn warn(&self, message: &str) {
        tracing::warn!("{message}");
    }

    fn info(&self, message: &str) {
        tracing::info!("{message}");
    }
}
