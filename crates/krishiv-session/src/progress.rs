// SPDX-License-Identifier: Apache-2.0
//! `progress` samples of running queries (EN-B2): what a query's live counters say now, and the
//! one thread a runtime samples them with every `krishiv.events.progressInterval`.

use std::fmt;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use krishiv_exec::{LiveCounters, QueryContext};
use krishiv_io::LocationBytes;

use crate::history::QueryHistory;

/// The counters of one running query, as its `system.queries` row holds them.
pub(crate) struct LiveProbe {
    /// Weak, so a row never keeps an ended query's memory pool.
    pub(crate) query: Weak<QueryContext>,
    pub(crate) io: krishiv_io::IoContext,
    pub(crate) bytes_read: u64,
    pub(crate) bytes_written: u64,
    pub(crate) files_written: u64,
    /// The query's per-location counts at its start.
    pub(crate) locations: Vec<LocationBytes>,
    /// The query's operators are not recorded, so what only they would tell is left out.
    pub(crate) withheld: bool,
}

impl fmt::Debug for LiveProbe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveProbe").finish_non_exhaustive()
    }
}

/// One reading of a [`LiveProbe`].
#[derive(Debug, Clone)]
pub(crate) struct LiveUsage {
    pub(crate) counters: LiveCounters,
    pub(crate) workload_class: Option<&'static str>,
    pub(crate) bytes_read: Option<u64>,
    pub(crate) bytes_written: u64,
    pub(crate) files_written: u64,
    pub(crate) bytes_by_location: Vec<LocationBytes>,
    pub(crate) withheld: bool,
}

impl LiveProbe {
    /// The counters of `query` now.
    pub(crate) fn read(&self, query: &QueryContext) -> LiveUsage {
        use krishiv_io::IoCounters;
        let own = self.io.counters();
        let since = |now: u64, then: u64| now.saturating_sub(then);
        LiveUsage {
            counters: query.live_counters(),
            workload_class: Some(query.class().as_str()),
            bytes_read: (!self.withheld)
                .then(|| since(IoCounters::get(&own.bytes_read), self.bytes_read)),
            bytes_written: since(IoCounters::get(&own.bytes_written), self.bytes_written),
            files_written: since(IoCounters::get(&own.files_written), self.files_written),
            bytes_by_location: by_location(&self.io, &self.locations, self.withheld),
            withheld: self.withheld,
        }
    }
}

/// The sampling thread of a runtime. Dropping it stops the thread and waits for it.
#[derive(Debug)]
pub(crate) struct Sampler {
    stop: Option<mpsc::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Sampler {
    /// A thread that samples `history` every `interval`; `None` when no thread could be started.
    pub(crate) fn start(history: &Arc<QueryHistory>, interval: Duration) -> Option<Self> {
        let (stop, stopped) = mpsc::channel::<()>();
        let history = Arc::downgrade(history);
        let thread = std::thread::Builder::new()
            .name("krishiv-progress".to_owned())
            .spawn(move || {
                while stopped.recv_timeout(interval) == Err(RecvTimeoutError::Timeout) {
                    let Some(history) = history.upgrade() else {
                        break;
                    };
                    history.sample();
                }
            });
        match thread {
            Ok(thread) => Some(Self {
                stop: Some(stop),
                thread: Some(thread),
            }),
            Err(error) => {
                tracing::warn!(%error, "no progress samples: the sampling thread did not start");
                None
            }
        }
    }
}

impl Drop for Sampler {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            // A panicked sampler has nothing left to stop.
            let _ = thread.join();
        }
    }
}

/// What `io` moved per storage location since the snapshot `base`, folded. With reads `withheld`
/// (as `bytes_scanned` then is), read counts are zero and stores only read from are left out.
pub(crate) fn by_location(
    io: &krishiv_io::IoContext,
    base: &[LocationBytes],
    withheld: bool,
) -> Vec<LocationBytes> {
    let mut moved = LocationBytes::since(io.bytes_by_location(), base);
    if withheld {
        for entry in &mut moved {
            entry.bytes_read = 0;
        }
        moved.retain(|e| e.bytes_written > 0);
    }
    LocationBytes::fold(moved)
}
