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
use crate::system::QueryRow;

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

/// Raises the end figures of `row` to those of `sample`, its last `progress` event: consumers
/// keep the latest record of a query, which never goes down. A figure the end leaves out stays
/// out. The end figures are read before the row's lock is taken, so a sample taken in between
/// can be above them; a raise is logged at debug level, as one that is large or repeats means a
/// counter is wrong.
pub(crate) fn not_below(row: &mut QueryRow, sample: &LiveUsage) {
    let signed = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    let nanos = |d: Duration| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
    let id = &row.id;
    let raise = |name: &str, end: &mut Option<i64>, sampled: i64| {
        if let Some(value) = end.filter(|v| *v < sampled) {
            tracing::debug!(query = %id, name, value, sampled, "end figure raised to its sample");
            *end = Some(sampled);
        }
    };
    let counters = sample.counters;
    if let Some(elapsed) = counters.elapsed {
        raise("wall_ns", &mut row.wall_ns, nanos(elapsed));
    }
    raise("cpu_ns", &mut row.cpu_ns, nanos(counters.busy));
    raise(
        "peak_memory_bytes",
        &mut row.peak_memory_bytes,
        signed(counters.peak_memory),
    );
    if let Some(read) = sample.bytes_read {
        raise("bytes_read", &mut row.bytes_read, signed(read));
    }
    raise(
        "bytes_written",
        &mut row.bytes_written,
        signed(sample.bytes_written),
    );
    raise(
        "files_written",
        &mut row.files_written,
        signed(sample.files_written),
    );
    raise(
        "spill_bytes",
        &mut row.spill_bytes,
        signed(counters.spill_bytes),
    );
    raise(
        "spill_files",
        &mut row.spill_files,
        signed(counters.spill_files),
    );
    LocationBytes::raise_to(&mut row.bytes_by_location, &sample.bytes_by_location);
}
