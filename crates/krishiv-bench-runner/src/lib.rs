// SPDX-License-Identifier: Apache-2.0
//! Line-protocol query runner for the bench harness (P2-T142).
//!
//! The process registers every `<table>.parquet` of a data directory as a temporary view, prints
//! `READY <version> <tables>` and then serves one command per stdin line:
//!
//! * `RUN <query.sql>`: plans and executes the query, materialising every result batch. Replies
//!   `OK <rows> <seconds>`; the seconds cover parsing, analysis, planning and execution.
//! * `RUN_CHECKED <query.sql>`: as `RUN`, replying `OK <rows> <seconds> <json>` where `json` is an
//!   order-independent checksum of the full result (`{"kinds":[..],"values":[..],"source":"run"}`, see
//!   `checksum.rs`), computed after the seconds are taken, so it is not part of them. The harness holds each timed
//!   run to the checksum of the verified run of the same binary.
//! * `PROFILE <query.sql>`: as `RUN`, replying `OK <rows> <seconds> <json>` where `json` is one line,
//!   `{"phases":[{"name":"parse_analyze","seconds":..},{"name":"plan_execute","seconds":..}]}`: the wall
//!   time of `Session::sql` (parse and analysis) and of `collect` (planning, execution and materialising).
//!   It adds `"operators":[{"id","name","rows_in","rows_out","compute_seconds","blocked_io_seconds"}]` from the
//!   executor's `QueryMetrics` (`DataFrame::collect_with_metrics`), in operator-id order, each also with
//!   `"peak_reserved_bytes"` (summed over drivers), `"spill_requests"` (arbitrator requests serviced),
//!   `"spill_files"`, `"spill_bytes"` (written, as stored), `"blocked_memory_seconds"` (without the
//!   driver's own spill writes, which are `"spill_seconds"`) and `"extra"`, the
//!   operator's own counters (`OperatorEntry::extra`, e.g. a grace join's depth). The seconds are
//!   summed over the query's drivers, so with several threads they can exceed the wall time. A
//!   `"memory"` object gives `"limit_bytes"`, the query's `"peak_reserved_bytes"` (what the memory pool
//!   granted at once), `"spill_files"`/`"spill_bytes"` (all operators) and, on Linux, `"rss_before_bytes"`
//!   and `"peak_rss_bytes"`: the process's resident set before the query and its peak during it (the
//!   kernel's high-water mark, reset before the query through `/proc/self/clear_refs`), `null` where
//!   unavailable. The peak covers everything the process holds (allocator retention, untracked buffers),
//!   which is what a memory cap enforces; it starts from what the process already held.
//!   `"rss_file_bytes"` is the file-backed part of the resident set (`RssFile`, the mapped code of the
//!   executable and libraries) read after the query: `peak_rss_bytes` minus it is about the peak of
//!   the process's own memory (less any code first mapped after the peak), which the memory-bound
//!   tests compare with `rss_bound`, since the code's share depends on the build.
//!   `"peak_heap_bytes"` is the live heap's peak during the query in a build with the `heap-stats`
//!   feature (`null` otherwise; the resident set above it is what the allocator keeps), and
//!   `"peak_untracked_bytes"` the most the live heap grew beyond what the memory pool reserved,
//!   both counted from the query's start and sampled every millisecond: heap the pool does not see;
//!   `"allocations"` the allocations (and reallocations) the process made during the query, in the
//!   same builds (`null` otherwise).
//!   Each operator also reports `"drivers"`, `"batches_in"`, `"batches_out"`, `"morsels"`,
//!   `"max_driver_compute_seconds"` (the busiest driver: skew) and `"blocked_sink_seconds"`
//!   (backpressure); `"pipelines":[{"id","drivers","threads","started_seconds","ended_seconds",
//!   "max_slice_seconds","stalls"}]` gives each pipeline's drivers, the threads that ran them, when its
//!   first driver started and its last ended, after the query started, its drivers' longest poll and
//!   their polls over the stall threshold (wall time). `"detailed"` says whether the costlier counters
//!   of `PROFILE_DETAILED` were collected.
//! * `PROFILE_DETAILED <query.sql>`: as `PROFILE`, also collecting the counters of a detailed
//!   profile (`EXPLAIN ANALYZE`): hash-table probe lengths of joins and aggregates
//!   (`"probe_lookups"`, `"probe_key_compares"`, `"max_probe_length"` in `"extra"`). Counting
//!   slows the query: time with `PROFILE`, read these counters from a separate run.
//! * `PLAN <query.sql>`: runs the query with the executor's profile (`EXPLAIN ANALYZE`) and replies
//!   `OK <rows> <seconds> <json>`, where `json` is the one-line `krishiv.query-profile` v1 document
//!   (`docs/reference/query-profile-v1.schema.json`): the physical plan tree with node ids and the
//!   per-operator metrics, rows in and out included. Detailed metrics are on, so the seconds are not
//!   a benchmark time (`krishiv-bench explain-diff` reads this).
//! * `DUMP <query.sql> <out-dir>`: as `RUN`, then writes the result as Parquet to `out-dir`
//!   (replacing it). The write is not in the reported seconds.
//! * `LOAD <heavy.sql> <heavies> <short.sql> <rate> <seconds>`: concurrent queries on the one session,
//!   `heavies` closed loops of the heavy query and the short query open-loop at `rate` per second, for
//!   `seconds`; replies `OK <json>` with latencies, driver stalls and the store read latency (P2-T104 §3;
//!   `load.rs` documents the fields).
//! * `QUIT`: exits.
//!
//! `--conf key=value` (repeatable) sets extra session settings, for A/B runs of one binary.
//!
//! A failure replies `ERR <one-line message>`; the process keeps serving.

#![forbid(unsafe_code)]

#[cfg(test)]
mod build_flags;
mod checksum;
mod load;

use std::io::{BufRead, Write};
use std::path::Path;
use std::time::Instant;

use arrow_array::RecordBatch;
use krishiv_common::config::{Config, SESSION_TIME_ZONE};
use krishiv_common::error::KrishivError;
use krishiv_exec::{ExecutorConfig, Metric, QueryMetrics, TokioExecutor};
use krishiv_session::{DataFrame, Session};

/// Why a runner call failed.
#[derive(Debug, thiserror::Error)]
pub enum RunnerError {
    /// Bad arguments, a bad protocol line or an empty data directory.
    #[error("{0}")]
    Config(String),
    /// A file or directory could not be read.
    #[error("{0}")]
    Io(String),
    /// The engine failed; the Spark error class and SQLSTATE stay in the text.
    #[error("{0}")]
    Engine(#[from] KrishivError),
}

/// How this runner was built, as
/// `profile=<cargo profile> target-cpu=<cpu> branch-align=<32B|off> pgo=<use|generate|off>`. `--build-info`
/// prints it followed by ` allocator=<`[`ALLOCATOR`]`> kernel-target=<name>`, the kernel target this run uses
/// (`Target::best`: the CPU's, lowered by `KRISHIV_KERNEL_TARGET`).
pub const BUILD_INFO: &str = concat!(
    "profile=",
    env!("KRISHIV_BUILD_PROFILE"),
    " target-cpu=",
    env!("KRISHIV_BUILD_TARGET_CPU"),
    " branch-align=",
    env!("KRISHIV_BUILD_BRANCH_ALIGN"),
    " pgo=",
    env!("KRISHIV_BUILD_PGO")
);

/// The binary's global allocator, as `--build-info` reports it after
/// [`BUILD_INFO`] (`allocator=<name>`): mimalloc, with blocks of
/// `krishiv_alloc::remap::THRESHOLD` bytes and more as mappings on Linux (the
/// threshold is part of the name), or mimalloc counted under `heap-stats`.
/// Must match the `#[global_allocator]` cfgs in `main.rs`.
#[cfg(all(not(feature = "heap-stats"), target_os = "linux", target_env = "gnu"))]
pub const ALLOCATOR: &str = "mimalloc+remap-8MiB";
/// See the Linux variant.
#[cfg(all(
    not(feature = "heap-stats"),
    not(all(target_os = "linux", target_env = "gnu"))
))]
pub const ALLOCATOR: &str = "mimalloc";
/// See the Linux variant.
#[cfg(feature = "heap-stats")]
pub const ALLOCATOR: &str = "mimalloc+heap-stats";

/// Name of the temporary view a `DUMP` writes from.
const DUMP_VIEW: &str = "__krishiv_bench_dump";

/// The value of `key` (`"VmRSS:"`, ...) in `/proc/self/status`, in bytes; `None` off Linux or if
/// unreadable.
fn status_bytes(key: &str) -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with(key))?;
    let n: u64 = line[key.len()..]
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse()
        .ok()?;
    n.checked_mul(1024)
}

/// The process's resident set and its high-water mark, in bytes (`VmRSS`, `VmHWM` of
/// `/proc/self/status`); `None` off Linux or if unreadable.
#[must_use]
pub fn rss() -> Option<(u64, u64)> {
    Some((status_bytes("VmRSS:")?, status_bytes("VmHWM:")?))
}

/// The file-backed part of the resident set, in bytes (`RssFile`: the executable's and libraries'
/// mapped pages); `None` off Linux or if unreadable. An unoptimized build with debug info maps
/// tens of MiB of code, which the high-water mark counts but no memory limit is about.
#[must_use]
pub fn rss_file() -> Option<u64> {
    status_bytes("RssFile:")
}

/// Fixed part of the resident-set bound: the program, its runtimes and caches.
pub const RSS_FLOOR_BASE: u64 = 48 << 20;
/// Per compute thread: thread stacks and allocator caches, the batches in flight in each pipeline, and
/// one decoder working set a scan takes without a reservation when the pool is full.
pub const RSS_FLOOR_PER_THREAD: u64 = 16 << 20;

/// The most resident memory a runner with memory limit `limit` and `threads` compute threads may use:
/// `1.25 x limit + RSS_FLOOR_BASE + threads x RSS_FLOOR_PER_THREAD`. The 25% covers what the memory pool
/// cannot see exactly (allocator size classes and retention after a purge delay, estimates of decoder
/// pages); the floor what does not scale with the limit. The memory gate checks peak RSS against it
/// and runs the process in a cgroup with `memory.max` at the bound plus room for the spill files'
/// page cache, which the cgroup charges but which is not resident memory (64 MiB in the memory-bound
/// test). The memory-bound tests compare the peak less the mapped code (`rss_file_bytes`): an
/// unoptimized test build with debug info maps 70+ MiB of it, an amount that varies by build, so
/// the floor's share for the program is spare there.
///
/// It holds for a process whose global allocator is configured for it: mimalloc with
/// `krishiv_alloc` (this runner and the CLI, when the limit is known at process start: an argument or
/// `KRISHIV_MEMORY_LIMIT`), for a limit below `krishiv_alloc::GENEROUS_MIN` (4 GiB). A generous
/// limit keeps mimalloc's faster defaults instead, and a process that fills it can hold up to about
/// twice the limit (`krishiv_alloc::is_generous`). On the bounded path the runner also installs
/// the resident-set guard's probe (`krishiv_memory::set_resident_probe`): what the process holds
/// beyond the pools' reservations plus `krishiv_memory::allowance(limit)` is cut from the limit
/// for ordinary reservations, so operators spill it, and the peak usually stays near
/// `limit + allowance(limit)`; the bound keeps its margin for the guard's sampling lag and
/// allocator purge delays. Memory an allocator retains is outside the
/// pools' control, so an embedding host with another allocator, or without a release hook
/// (`krishiv_memory::set_release_hook`), can exceed it by what its allocator keeps.
///
/// A Parquet scan's decode working sets (the row group being decoded, its pages and batch) are
/// reserved through the query's `krishiv_io::ScanGate`. When nothing can be spilled for them they go
/// on without a reservation, which the gate's admission keeps to about a quarter of the limit (or one
/// row group, if larger): part of what the 25% allows for.
#[must_use]
pub fn rss_bound(limit: u64, threads: u64) -> u64 {
    limit
        .saturating_add(limit / 4)
        .saturating_add(RSS_FLOOR_BASE)
        .saturating_add(threads.saturating_mul(RSS_FLOOR_PER_THREAD))
}

/// Resets the resident-set high-water mark to the current resident set (Linux 4.0+:
/// `/proc/self/clear_refs` value 5). Returns whether it was reset.
fn reset_peak_rss() -> bool {
    std::fs::write("/proc/self/clear_refs", "5").is_ok()
}

/// Settings of a runner.
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Directory holding `<table>.parquet` files (a file or a directory of part files each);
    /// empty when every table comes from `--table`.
    pub data: String,
    /// Tables read from URLs (`--table NAME=URL`, repeatable; a repeated name adds a source):
    /// `s3://`, `https://`, `hf://` or local paths, with the `fs.*` settings of `--conf`.
    pub tables: Vec<(String, Vec<String>)>,
    /// Compute threads of the executor.
    pub threads: usize,
    /// I/O runtime threads (`--io-threads`; default: the executor's
    /// default), for A/B runs of the I/O pool size.
    pub io_threads: Option<usize>,
    /// `krishiv.memory.limit` (for example `12g`).
    pub memory_limit: String,
    /// Extra session settings (`--conf key=value`, repeatable), applied after the memory limit so a
    /// repeated key (including `krishiv.memory.limit`) wins.
    pub conf: Vec<(String, String)>,
}

impl RunnerConfig {
    /// The executor sizes: `threads` compute and blocking threads,
    /// `io_threads` I/O threads (the executor's default when unset) and the
    /// executor settings of `--conf` (`krishiv.io.blockingThreads`).
    ///
    /// # Errors
    /// A `--conf` value that is not valid for its key.
    pub fn executor_config(&self) -> Result<ExecutorConfig, RunnerError> {
        let threads = self.threads.max(1);
        let (config, _) = Config::from_pairs(self.conf.iter().map(|(k, v)| (k, v)))?;
        Ok(ExecutorConfig {
            compute_threads: threads,
            io_threads: self
                .io_threads
                .unwrap_or(ExecutorConfig::default().io_threads),
            blocking_threads: threads,
            ..ExecutorConfig::default()
        }
        .with_config(&config))
    }

    /// The configuration from `args` (without the program name).
    ///
    /// # Errors
    /// A missing `--data`, an unknown flag or a bad value.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Self, RunnerError> {
        let mut data = None;
        let mut tables: Vec<(String, Vec<String>)> = Vec::new();
        let mut threads = std::thread::available_parallelism().map_or(1, usize::from);
        let mut memory_limit = "12g".to_owned();
        let mut io_threads = None;
        let mut conf = Vec::new();
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .ok_or_else(|| RunnerError::Config(format!("{flag} needs a value")))
            };
            match flag.as_str() {
                "--data" => data = Some(value()?),
                "--table" => {
                    let spec = value()?;
                    let (name, url) = spec
                        .split_once('=')
                        .filter(|(n, u)| {
                            !u.is_empty()
                                && !n.is_empty()
                                && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                        })
                        .ok_or_else(|| {
                            RunnerError::Config(format!("--table expects NAME=URL, got {spec:?}"))
                        })?;
                    match tables.iter_mut().find(|(n, _)| n == name) {
                        Some((_, urls)) => urls.push(url.to_owned()),
                        None => tables.push((name.to_owned(), vec![url.to_owned()])),
                    }
                }
                "--threads" => {
                    threads = value()?
                        .parse()
                        .map_err(|e| RunnerError::Config(format!("--threads: {e}")))?;
                }
                "--memory-limit" => memory_limit = value()?,
                "--io-threads" => {
                    let n: usize = value()?
                        .parse()
                        .map_err(|e| RunnerError::Config(format!("--io-threads: {e}")))?;
                    io_threads = Some(n.max(1));
                }
                "--conf" => {
                    let kv = value()?;
                    let (k, v) = kv
                        .split_once('=')
                        .filter(|(k, _)| !k.trim().is_empty())
                        .ok_or_else(|| {
                            RunnerError::Config(format!("--conf expects key=value, got {kv:?}"))
                        })?;
                    conf.push((k.to_owned(), v.to_owned()));
                }
                other => return Err(RunnerError::Config(format!("unknown argument {other}"))),
            }
        }
        Ok(Self {
            data: match data {
                Some(data) => data,
                None if !tables.is_empty() => String::new(),
                None => {
                    return Err(RunnerError::Config(
                        "--data DIR is required (or --table NAME=URL)".to_owned(),
                    ));
                }
            },
            tables,
            threads,
            io_threads,
            memory_limit,
            conf,
        })
    }
}

/// A session with the data directory's tables registered.
#[derive(Debug)]
pub struct Runner {
    session: Session,
    tables: Vec<String>,
    /// The root memory pool's limit in bytes: `krishiv.memory.limit`, fitted to the process.
    limit: Option<u64>,
}

/// The limit the root memory pool takes for a configured `krishiv.memory.limit` of `configured` bytes.
fn pool_limit(configured: u64) -> u64 {
    let fitted = krishiv_memory::explicit_limit(usize::try_from(configured).unwrap_or(usize::MAX));
    fitted as u64
}

impl Runner {
    /// Builds the session and registers the tables.
    ///
    /// # Errors
    /// The data directory is unreadable or holds no Parquet tables, or the session cannot start.
    pub fn new(config: &RunnerConfig) -> Result<Self, RunnerError> {
        let executor = TokioExecutor::new(&config.executor_config()?)?;
        // `SessionBuilder::build` drops configuration warnings; an unknown key would leave the A/B sides
        // identical without saying so, so reject it here.
        // `fs.*` keys are the object stores' (Hadoop names, read by the store builders),
        // not registry entries, so they are not checked here. Nor is the folder of the managed tables, which the
        // session reads under Spark's name.
        let pairs = std::iter::once(("krishiv.memory.limit", config.memory_limit.as_str())).chain(
            config
                .conf
                .iter()
                .filter(|(k, _)| {
                    !k.to_ascii_lowercase().starts_with("fs.") && k != "spark.sql.warehouse.dir"
                })
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );
        let (merged, warnings) = Config::from_pairs(pairs)?;
        if let Some(w) = warnings.first() {
            return Err(RunnerError::Config(format!("--conf not applied: {w}")));
        }
        // A fixed zone: results and timings must not depend on the machine's zone.
        let mut builder = Session::builder()
            .executor(executor)
            .config("krishiv.memory.limit", config.memory_limit.as_str())
            .config(SESSION_TIME_ZONE.key, "UTC");
        for (k, v) in &config.conf {
            builder = builder.config(k.as_str(), v.as_str());
        }
        let session = builder.build()?;
        let mut tables = Vec::new();
        let entries = if config.data.is_empty() {
            Vec::new()
        } else {
            std::fs::read_dir(&config.data)
                .map_err(|e| RunnerError::Io(format!("cannot read {}: {e}", config.data)))?
                .collect()
        };
        // A file stem or a `--table` name is the whole view name, dots included.
        use krishiv_common::names::quote_parts;
        for entry in entries {
            let path = entry
                .map_err(|e| RunnerError::Io(format!("cannot list {}: {e}", config.data)))?
                .path();
            let name = table_name(&path);
            let (Some(name), Some(path_str)) = (name, path.to_str()) else {
                continue;
            };
            futures::executor::block_on(
                session
                    .read()
                    .parquet([path_str])
                    .create_or_replace_temp_view(&quote_parts(std::slice::from_ref(&name))),
            )?;
            tables.push(name);
        }
        for (name, urls) in &config.tables {
            futures::executor::block_on(
                session
                    .read()
                    .parquet(urls.iter().map(String::as_str))
                    .create_or_replace_temp_view(&quote_parts(std::slice::from_ref(name))),
            )?;
            tables.push(name.clone());
        }
        tables.sort();
        if tables.is_empty() {
            return Err(RunnerError::Config(format!(
                "no <table>.parquet under {:?} and no --table",
                config.data
            )));
        }
        // As the session's root pool has it: a `--conf` limit wins over `--memory-limit`, and a limit
        // above what the process may use (its cgroup, the machine) is fitted to that.
        let limit = merged
            .get(&krishiv_common::config::MEMORY_LIMIT)
            .and_then(krishiv_common::config::ConfigValue::as_size)
            .map(pool_limit);
        Ok(Self {
            session,
            tables,
            limit,
        })
    }

    /// The registered table names, sorted.
    #[must_use]
    pub fn tables(&self) -> &[String] {
        &self.tables
    }

    /// The session's value of `key` (`--conf` settings included).
    #[must_use]
    pub fn conf(&self, key: &str) -> Option<String> {
        self.session.conf().get(key)
    }

    /// Runs the SQL text to completion; returns the row count and the seconds taken.
    ///
    /// # Errors
    /// Any planning or execution error.
    pub fn run_sql(&self, sql: &str) -> Result<(u64, f64), RunnerError> {
        let (batches, secs, _) = self.execute(sql)?;
        Ok((count_rows(&batches), secs))
    }

    /// Plans and runs `sql`, materialising every batch.
    fn execute(&self, sql: &str) -> Result<(Vec<RecordBatch>, f64, DataFrame), RunnerError> {
        let (batches, timing, df, _) = self.execute_timed(sql, Metered::No)?;
        Ok((batches, timing.total, df))
    }

    /// As [`Self::execute`], also timing the two phases.
    fn execute_timed(&self, sql: &str, metered: Metered) -> Result<Executed, RunnerError> {
        let start = Instant::now();
        let df = futures::executor::block_on(self.session.sql(sql))?;
        let parse_analyze = start.elapsed().as_secs_f64();
        let (batches, metrics) = match metered {
            Metered::No => (futures::executor::block_on(df.collect())?, None),
            Metered::Plain => {
                let (b, m) = futures::executor::block_on(df.collect_with_metrics())?;
                (b, Some(m))
            }
            Metered::Detailed => {
                let (b, p) = futures::executor::block_on(df.collect_with_profile())?;
                (b, Some(p.metrics))
            }
        };
        let total = start.elapsed().as_secs_f64();
        let timing = Timing {
            total,
            parse_analyze,
            plan_execute: total - parse_analyze,
        };
        Ok((batches, timing, df, metrics))
    }

    /// Writes already-collected `batches` as Parquet to `out`, without running the query again.
    fn dump(
        &self,
        df: &DataFrame,
        batches: Vec<RecordBatch>,
        out: &str,
    ) -> Result<(), RunnerError> {
        let schema = futures::executor::block_on(df.schema())?;
        self.session.register_batches(DUMP_VIEW, schema, batches)?;
        let written = futures::executor::block_on(
            self.session
                .table(DUMP_VIEW)
                .write()
                .mode("overwrite")
                .parquet(out),
        );
        let _existed = self.session.drop_temp_view(DUMP_VIEW);
        Ok(written?)
    }

    /// Runs `sql` with the executor's metrics; the metrics are `None` where the query gave none.
    fn metered(&self, sql: &str) -> Result<Option<QueryMetrics>, RunnerError> {
        let (_, _, _, metrics) = self.execute_timed(sql, Metered::Plain)?;
        Ok(metrics)
    }

    /// The runtime's read-latency histogram counts (every query of the process so far).
    fn io_latency(&self) -> [u64; krishiv_io::LATENCY_BUCKETS] {
        self.session.runtime().io_totals().read_latency.counts()
    }

    fn reply(&self, line: &str) -> Result<String, RunnerError> {
        let words: Vec<&str> = line.split_whitespace().collect();
        if let ["LOAD", heavy, heavies, short, rate, seconds] = words.as_slice() {
            let load = load::Load::parse(
                read_sql(&decode_path(heavy)?)?,
                heavies,
                read_sql(&decode_path(short)?)?,
                rate,
                seconds,
            )?;
            return Ok(format!("OK {}", load::run(self, &load)));
        }
        let mut parts = line.split_whitespace();
        match (parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some("RUN"), Some(file), None, _) => {
                let (batches, secs, _) = self.execute(&read_sql(&decode_path(file)?)?)?;
                Ok(format!("OK {} {secs:.6}", count_rows(&batches)))
            }
            (Some("RUN_CHECKED"), Some(file), None, _) => {
                let (batches, secs, df) = self.execute(&read_sql(&decode_path(file)?)?)?;
                // The checksum is taken after the seconds, outside the timed span.
                let schema = futures::executor::block_on(df.schema())?;
                let sum = checksum::of(&batches, &schema)?;
                Ok(format!(
                    "OK {} {secs:.6} {}",
                    count_rows(&batches),
                    sum.to_json()
                ))
            }
            (Some(cmd @ ("PROFILE" | "PROFILE_DETAILED")), Some(file), None, _) => {
                let metered = if cmd == "PROFILE" {
                    Metered::Plain
                } else {
                    Metered::Detailed
                };
                let sql = read_sql(&decode_path(file)?)?;
                let before = rss().map(|(now, _)| now);
                let reset = reset_peak_rss();
                let heap = HeapWatch::start(&self.session);
                let executed = self.execute_timed(&sql, metered);
                let (peak_heap, peak_untracked, allocations) = heap.stop();
                let (batches, t, _, metrics) = executed?;
                let peak = rss().filter(|_| reset).map(|(_, hwm)| hwm);
                let memory = Memory {
                    limit: self.limit,
                    rss_before: before,
                    peak_rss: peak,
                    rss_file: rss_file(),
                    peak_heap,
                    peak_untracked,
                    allocations,
                };
                Ok(format!(
                    "OK {} {:.6} {}",
                    count_rows(&batches),
                    t.total,
                    t.json(metrics.as_ref(), &memory, metered == Metered::Detailed)
                ))
            }
            (Some("PLAN"), Some(file), None, _) => {
                let sql = read_sql(&decode_path(file)?)?;
                let start = Instant::now();
                let df = futures::executor::block_on(self.session.sql(&sql))?;
                let (batches, profile) = futures::executor::block_on(df.collect_with_profile())?;
                let secs = start.elapsed().as_secs_f64();
                Ok(format!(
                    "OK {} {secs:.6} {}",
                    count_rows(&batches),
                    profile.to_json()
                ))
            }
            (Some("DUMP"), Some(file), Some(out), None) => {
                let (batches, secs, df) = self.execute(&read_sql(&decode_path(file)?)?)?;
                let rows = count_rows(&batches);
                self.dump(&df, batches, &decode_path(out)?)?;
                Ok(format!("OK {rows} {secs:.6}"))
            }
            _ => Err(RunnerError::Config(format!("bad command: {line}"))),
        }
    }

    /// Serves one protocol line; `None` means quit.
    pub fn handle_line(&self, line: &str) -> Option<String> {
        match line.split_whitespace().next() {
            None => return Some(String::new()),
            Some("QUIT") => return None,
            Some(_) => {}
        }
        Some(match self.reply(line) {
            Ok(ok) => ok,
            Err(e) => format!("ERR {}", one_line(&e.to_string())),
        })
    }
}

type Executed = (Vec<RecordBatch>, Timing, DataFrame, Option<QueryMetrics>);

/// Which metrics a run collects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Metered {
    /// None (`RUN`, `DUMP`).
    No,
    /// The executor's metrics (`PROFILE`).
    Plain,
    /// Those and a detailed profile's counters (`PROFILE_DETAILED`).
    Detailed,
}

/// What `PROFILE` reports about memory besides the metrics.
#[derive(Debug, Clone, Copy)]
struct Memory {
    limit: Option<u64>,
    rss_before: Option<u64>,
    peak_rss: Option<u64>,
    rss_file: Option<u64>,
    peak_heap: Option<u64>,
    peak_untracked: Option<u64>,
    allocations: Option<u64>,
}

/// Watches the live heap during a query (`heap-stats` builds; nothing otherwise): its peak, the
/// most it grew beyond the memory pool's reservations, sampled every millisecond, and the
/// allocations made.
struct HeapWatch {
    #[cfg(feature = "heap-stats")]
    sampler: Option<(
        std::sync::Arc<std::sync::atomic::AtomicBool>,
        std::thread::JoinHandle<u64>,
    )>,
    #[cfg(feature = "heap-stats")]
    allocations: usize,
}

impl HeapWatch {
    #[cfg(feature = "heap-stats")]
    fn start(session: &Session) -> Self {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        krishiv_alloc::heap::reset_peak();
        let session = session.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let done = Arc::clone(&stop);
        let heap0 = krishiv_alloc::heap::live();
        let pool0 = session.memory_reserved();
        let handle = std::thread::spawn(move || {
            let mut worst = 0usize;
            loop {
                let heap = krishiv_alloc::heap::live().saturating_sub(heap0);
                let pool = session.memory_reserved().saturating_sub(pool0);
                worst = worst.max(heap.saturating_sub(pool));
                if done.load(Ordering::Acquire) {
                    return worst as u64;
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        });
        Self {
            sampler: Some((stop, handle)),
            allocations: krishiv_alloc::heap::allocations(),
        }
    }

    #[cfg(not(feature = "heap-stats"))]
    fn start(_: &Session) -> Self {
        Self {}
    }

    /// `(peak heap, peak untracked, allocations)`, `None` without `heap-stats`.
    #[cfg(feature = "heap-stats")]
    fn stop(mut self) -> (Option<u64>, Option<u64>, Option<u64>) {
        let untracked = self.sampler.take().and_then(|(stop, handle)| {
            stop.store(true, std::sync::atomic::Ordering::Release);
            handle.join().ok()
        });
        let allocations = krishiv_alloc::heap::allocations().saturating_sub(self.allocations);
        (
            Some(krishiv_alloc::heap::peak() as u64),
            untracked,
            Some(allocations as u64),
        )
    }

    #[cfg(not(feature = "heap-stats"))]
    #[expect(
        clippy::unused_self,
        reason = "the heap-stats build consumes the watch"
    )]
    fn stop(self) -> (Option<u64>, Option<u64>, Option<u64>) {
        (None, None, None)
    }
}

/// `v` as JSON (`null` for `None`).
fn json_opt(v: Option<u64>) -> String {
    v.map_or_else(|| "null".to_owned(), |n| n.to_string())
}

/// Wall time of one query, in seconds.
#[derive(Debug, Clone, Copy)]
struct Timing {
    total: f64,
    parse_analyze: f64,
    plan_execute: f64,
}

impl Timing {
    fn json(&self, metrics: Option<&QueryMetrics>, memory: &Memory, detailed: bool) -> String {
        let operators = metrics.map_or_else(String::new, |m| {
            let ops: Vec<String> = m
                .operators
                .iter()
                .map(|(id, e)| {
                    let m = &e.metrics;
                    let extra: Vec<String> = e
                        .extra
                        .iter()
                        .map(|(k, v)| match v {
                            Metric::Count(n) | Metric::Max(n) => {
                                format!("\"{}\":{n}", k.escape_default())
                            }
                            Metric::Text(t) => {
                                format!("\"{}\":\"{}\"", k.escape_default(), t.escape_default())
                            }
                        })
                        .collect();
                    format!(
                        "{{\"id\":{},\"name\":\"{}\",\"rows_in\":{},\"rows_out\":{},\"compute_seconds\":{:.6},\"blocked_io_seconds\":{:.6},\"peak_reserved_bytes\":{},\"spill_requests\":{},\"spill_files\":{},\"spill_bytes\":{},\"blocked_memory_seconds\":{:.6},\"spill_seconds\":{:.6},\"drivers\":{},\"batches_in\":{},\"batches_out\":{},\"morsels\":{},\"max_driver_compute_seconds\":{:.6},\"blocked_sink_seconds\":{:.6},\"extra\":{{{}}}}}",
                        id.0,
                        e.name.escape_default(),
                        m.rows_in,
                        m.rows_out,
                        m.compute_time.as_secs_f64(),
                        m.blocked_on_io.as_secs_f64(),
                        m.peak_reserved,
                        m.spills,
                        m.spill_files,
                        m.spill_write_bytes,
                        m.blocked_on_memory.as_secs_f64(),
                        m.spill_time.as_secs_f64(),
                        m.drivers,
                        m.batches_in,
                        m.batches_out,
                        m.morsels,
                        m.max_driver_compute_time.as_secs_f64(),
                        m.blocked_on_sink.as_secs_f64(),
                        extra.join(",")
                    )
                })
                .collect();
            let pipelines: Vec<String> = m
                .pipelines
                .iter()
                .map(|(id, p)| {
                    format!(
                        "{{\"id\":{id},\"drivers\":{},\"threads\":{},\"started_seconds\":{:.6},\"ended_seconds\":{:.6},\"max_slice_seconds\":{:.6},\"stalls\":{}}}",
                        p.drivers,
                        p.threads,
                        p.started.as_secs_f64(),
                        p.ended.as_secs_f64(),
                        p.max_slice.as_secs_f64(),
                        p.stalls
                    )
                })
                .collect();
            format!(
                ",\"operators\":[{}],\"pipelines\":[{}]",
                ops.join(","),
                pipelines.join(",")
            )
        });
        let ops = metrics.map(|m| m.operators.values().map(|e| &e.metrics));
        let spill_files = ops.clone().map(|o| o.map(|m| m.spill_files).sum::<u64>());
        let spill_bytes = ops.map(|o| o.map(|m| m.spill_write_bytes).sum::<u64>());
        let mem = format!(
            ",\"memory\":{{\"limit_bytes\":{},\"peak_reserved_bytes\":{},\"spill_files\":{},\"spill_bytes\":{},\"rss_before_bytes\":{},\"peak_rss_bytes\":{},\"rss_file_bytes\":{},\"peak_heap_bytes\":{},\"peak_untracked_bytes\":{},\"allocations\":{}}}",
            json_opt(memory.limit),
            json_opt(metrics.map(|m| m.memory.peak_reserved)),
            json_opt(spill_files),
            json_opt(spill_bytes),
            json_opt(memory.rss_before),
            json_opt(memory.peak_rss),
            json_opt(memory.rss_file),
            json_opt(memory.peak_heap),
            json_opt(memory.peak_untracked),
            json_opt(memory.allocations),
        );
        format!(
            "{{\"phases\":[{{\"name\":\"parse_analyze\",\"seconds\":{:.6}}},{{\"name\":\"plan_execute\",\"seconds\":{:.6}}}],\"detailed\":{detailed}{operators}{mem}}}",
            self.parse_analyze, self.plan_execute
        )
    }
}

fn count_rows(batches: &[RecordBatch]) -> u64 {
    batches.iter().map(|b| b.num_rows() as u64).sum()
}

/// Percent-encodes `path` for the protocol: every byte but ASCII alphanumerics and `-_./` becomes `%XX`, so a
/// path never contains whitespace and a line splits on whitespace into its arguments.
#[must_use]
pub fn encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || b"-_./".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The inverse of [`encode_path`].
///
/// # Errors
/// A malformed `%XX` escape or bytes that are not UTF-8.
pub fn decode_path(encoded: &str) -> Result<String, RunnerError> {
    let bad = || RunnerError::Config(format!("bad path encoding: {encoded}"));
    let mut bytes = Vec::with_capacity(encoded.len());
    let mut it = encoded.bytes();
    while let Some(b) = it.next() {
        if b == b'%' {
            let hi = it
                .next()
                .and_then(|c| char::from(c).to_digit(16))
                .ok_or_else(bad)?;
            let lo = it
                .next()
                .and_then(|c| char::from(c).to_digit(16))
                .ok_or_else(bad)?;
            bytes.push(u8::try_from(hi * 16 + lo).map_err(|_| bad())?);
        } else {
            bytes.push(b);
        }
    }
    String::from_utf8(bytes).map_err(|_| bad())
}

/// Serves `input` line by line on `output` until `QUIT` or end of input.
///
/// # Errors
/// An I/O error on the streams.
pub fn serve(runner: &Runner, input: impl BufRead, output: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        output,
        "READY {} {}",
        env!("CARGO_PKG_VERSION"),
        runner.tables().join(",")
    )?;
    output.flush()?;
    for line in input.lines() {
        let Some(reply) = runner.handle_line(&line?) else {
            break;
        };
        writeln!(output, "{reply}")?;
        output.flush()?;
    }
    Ok(())
}

/// The table a path stands for: `lineitem.parquet` or a `lineitem` directory.
fn table_name(path: &Path) -> Option<String> {
    let stem = if path.is_dir() {
        path.file_name()?.to_str()?
    } else {
        path.file_name()?.to_str()?.strip_suffix(".parquet")?
    };
    Some(stem.to_owned())
}

fn read_sql(file: &str) -> Result<String, RunnerError> {
    std::fs::read_to_string(file).map_err(|e| RunnerError::Io(format!("cannot read {file}: {e}")))
}

fn one_line(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::json_opt;

    #[test]
    fn the_recorded_limit_is_the_pool_s() {
        // A limit the process may use stands; one above its memory is the pool's fitted limit.
        assert_eq!(super::pool_limit(1 << 20), 1 << 20);
        let fitted = krishiv_memory::explicit_limit(usize::MAX) as u64;
        assert_eq!(super::pool_limit(u64::MAX), fitted);
        if krishiv_memory::effective_memory_limit().is_some() {
            assert!(fitted < u64::MAX);
        }
    }

    #[test]
    fn json_opt_writes_null_for_none() {
        assert_eq!(json_opt(None), "null");
        assert_eq!(json_opt(Some(7)), "7");
    }
}
