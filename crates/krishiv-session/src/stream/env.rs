// SPDX-License-Identifier: Apache-2.0
//! What the streaming driver asks of its surroundings, for a query of a session: the clock, the
//! progress reports of the query's handles and the log.

use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_memory::{Clock, SystemClock};
use krishiv_stream::coordinator::drive::{DriverEnv, OperatorNoData, Progress};

use super::registry::Launch;
use super::rights::Rights;

/// The driver's surroundings for one run of a query.
pub(super) struct Env {
    pub(super) launch: Launch,
    pub(super) rights: Rights,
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
        // Only stateless plans run here, and those have nothing to do without data.
        Vec::new()
    }

    fn progress(&self, progress: Progress) {
        match progress {
            Progress::Epoch {
                epoch,
                started_ms,
                ended_ms,
            } => self.launch.progress(
                epoch.0,
                started_ms,
                Some(ended_ms.saturating_sub(started_ms)),
            ),
            Progress::Idle { pending, at_ms } => self.launch.progress(pending.0, at_ms, None),
        }
    }

    fn tick(&self) {
        self.launch.tick();
    }

    fn idle(&self) {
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
