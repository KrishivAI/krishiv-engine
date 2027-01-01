// SPDX-License-Identifier: Apache-2.0
//! A streaming aggregate with a state of a chosen size, killed with `SIGKILL` at random moments and started again nine
//! times in a row on the same checkpoint. Every batch must hold exactly the rows that follow from its number, and every
//! start must deliver its first batch within [`READY`].
//!
//! The test binary runs itself as the killed process ([`child_process`]). By default the state is a few MiB. For the
//! full size (give it a folder on a disk with three times the room, and a quiet machine):
//! `TMPDIR=... STREAM_RECOVERY_MB=10240 STREAM_RECOVERY_PARTITIONS=200 cargo nextest run --release -p krishiv-sim
//! --test stream_recovery_size --success-output final`. `STREAM_RECOVERY_SEED` moves the kills.
//!
//! The files of a killed process stay in the page cache, so a start here reads from memory what fits there.

#![cfg(unix)]
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::process::ExitStatusExt as _;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::functions::expr;
use krishiv_session::{DataFrame, Session};

/// The directory of the query's checkpoint, set for the child only.
const DIR: &str = "STREAM_RECOVERY_DIR";
/// The longest a start may take, from the new process to its first delivered batch.
const READY: Duration = Duration::from_secs(30);
/// The longest wait for one more batch while the state is filled.
const PATIENCE: Duration = Duration::from_secs(300);
/// The bytes of one key's payload in the state.
const PAYLOAD: u64 = 1024;

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |text| {
        text.parse()
            .unwrap_or_else(|e| panic!("bad {name} {text}: {e}"))
    })
}

/// The number of keys, and the rows of one batch: consecutive keys, so each batch has every key at most once.
fn sizes() -> (u64, u64) {
    let keys = number("STREAM_RECOVERY_MB", 8) * 1024 * 1024 / PAYLOAD;
    (keys, (keys / 8).clamp(1, 100_000))
}

/// A text of [`PAYLOAD`] characters that belongs to the key `k` and hardly compresses.
fn payload() -> String {
    let parts = (0..PAYLOAD / 64).map(|n| format!("sha2(concat(k, '-{n}'), 256)"));
    format!("concat({})", parts.collect::<Vec<_>>().join(", "))
}

/// What is wrong with batch `id`, if anything: it must have one row for each of its keys, with the number of times the
/// source has sent the key so far and the key's own payload. The count comes from the state.
fn wrong(batch: &DataFrame, id: u64) -> Result<Option<String>, KrishivError> {
    let (keys, rows) = sizes();
    let right = format!("p = {} AS right", payload());
    let found = block_on(batch.select_expr(["k", "n", &right])?.collect())?;
    let sent = (id + 1) * rows;
    let mut seen = std::collections::HashSet::new();
    for part in &found {
        let [k, n] = [0, 1].map(|c| part.column(c).as_primitive::<Int64Type>());
        let right = part.column(2).as_boolean();
        for row in 0..part.num_rows() {
            let (Ok(key), Ok(count)) = (u64::try_from(k.value(row)), u64::try_from(n.value(row)))
            else {
                let (key, count) = (k.value(row), n.value(row));
                return Ok(Some(format!("key {key} has count {count}")));
            };
            if key >= keys.min(sent) {
                return Ok(Some(format!("key {key} was never sent")));
            }
            let want = (sent - key).div_ceil(keys);
            if count != want || !right.value(row) {
                let right = right.value(row);
                return Ok(Some(format!(
                    "key {key} has count {count}, not {want}; its payload is right: {right}"
                )));
            }
            // The key's latest row lies in this batch.
            if key + (want - 1) * keys < sent - rows || !seen.insert(key) {
                return Ok(Some(format!("key {key} is not of this batch, or twice")));
            }
        }
    }
    let n = seen.len() as u64;
    Ok((n != rows).then(|| format!("{n} keys of {rows}")))
}

/// One process of the query: says `@BATCH <id>` after each batch that is right, `@WRONG <id> <why>` after another.
#[test]
fn child_process() {
    let Ok(dir) = std::env::var(DIR) else { return };
    let (keys, rows) = sizes();
    block_on(async {
        let s = Session::new()?;
        let partitions = number("STREAM_RECOVERY_PARTITIONS", 8);
        s.sql(&format!("SET spark.sql.shuffle.partitions = {partitions}"))
            .await?;
        let query = s
            .read_stream()
            .format("rate-micro-batch")
            .option("rowsPerBatch", &rows.to_string())
            .load()?
            .select_expr([&format!("value % {keys} AS k")])?
            .select_expr(["k", &format!("{} AS payload", payload())])?
            .group_by(["k"])
            .agg([expr("count(1) AS n")?, expr("max(payload) AS p")?])
            .write_stream()
            .output_mode("update")
            .option("checkpointLocation", &dir)
            .foreach_batch(|batch, id| {
                let said = match wrong(&batch, id)? {
                    None => format!("@BATCH {id}"),
                    Some(why) => format!("@WRONG {id} {why}"),
                };
                // Its own line: the harness writes to the same stdout.
                println!("\n{said}");
                std::io::stdout().flush().unwrap();
                Ok(())
            })
            .start()
            .await?;
        query.await_termination().await.map(drop)
    })
    .unwrap_or_else(|e: KrishivError| panic!("{e:?}"));
}

/// A running process of the query, and the batches it has delivered.
struct Process {
    child: Child,
    started: Instant,
    batches: mpsc::Receiver<Result<u64, String>>,
}

impl Process {
    fn start(dir: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child_process", "--nocapture"])
            .env(DIR, dir)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let started = Instant::now();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let (send, batches) = mpsc::channel();
        std::thread::spawn(move || {
            for line in stdout.lines().map_while(Result::ok) {
                let batch = if let Some(id) = line.strip_prefix("@BATCH ") {
                    Ok(id.parse().unwrap())
                } else if line.starts_with("@WRONG ") {
                    Err(line)
                } else {
                    continue;
                };
                if send.send(batch).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            started,
            batches,
        }
    }

    /// The next batch.
    fn next(&mut self, patience: Duration) -> u64 {
        match self.batches.recv_timeout(patience) {
            Ok(Ok(id)) => id,
            Ok(Err(wrong)) => {
                self.child.kill().unwrap();
                panic!("{wrong}");
            }
            Err(e) => {
                let _ = self.child.kill();
                panic!(
                    "no batch in {patience:?}: {e}, {}",
                    self.child.wait().unwrap()
                );
            }
        }
    }

    /// Lets it run for `more`, kills it, and checks what it delivered after `last`; returns its last batch. Its first
    /// one may be `last` again: the batch that was running at a kill comes again with the same number.
    fn kill_after(mut self, more: Duration, mut last: Option<u64>) -> Option<u64> {
        std::thread::sleep(more);
        self.child.kill().unwrap();
        assert_eq!(
            self.child.wait().unwrap().signal(),
            Some(9),
            "it ended by itself"
        );
        // The reader ends with the process's output.
        for (n, batch) in self.batches.iter().enumerate() {
            let id = batch.unwrap_or_else(|wrong| panic!("{wrong}"));
            assert!(
                last.is_none_or(|last| id == last + 1 || (n == 0 && id == last)),
                "batch {id} after {last:?}"
            );
            last = Some(id);
        }
        last
    }
}

/// The bytes of the files under `dir`.
fn bytes_under(dir: &Path) -> u64 {
    let entries = std::fs::read_dir(dir).unwrap().map(Result::unwrap);
    entries
        .map(|entry| {
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                bytes_under(&entry.path())
            } else {
                entry.metadata().unwrap().len()
            }
        })
        .sum()
}

/// A repeatable time below `bound` for kill `n` (SplitMix64).
fn moment(n: u64, bound: Duration) -> Duration {
    let mut z = number("STREAM_RECOVERY_SEED", 1)
        .wrapping_mul(1000)
        .wrapping_add(n)
        .wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    bound.mul_f64(f64::from(u32::try_from((z ^ (z >> 31)) >> 32).unwrap()) / f64::from(u32::MAX))
}

#[test]
fn nine_restarts_in_a_row_are_right_and_ready_in_time() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("checkpoint");
    let (keys, rows) = sizes();

    let mut process = Process::start(&at);
    let fill = Instant::now();
    let full = keys.div_ceil(rows);
    let mut last = None;
    while last != Some(full) {
        let id = process.next(PATIENCE);
        assert_eq!(id, last.map_or(0, |last| last + 1), "the first process");
        last = Some(id);
    }
    let size = bytes_under(&at) >> 20;
    println!(
        "{keys} keys, {size} MiB of files after {:?}",
        fill.elapsed()
    );
    last = process.kill_after(moment(0, Duration::from_secs(1)), last);

    let mut slowest = Duration::ZERO;
    for n in 1..=9 {
        let mut process = Process::start(&at);
        if n % 3 == 0 {
            // Killed while it recovers, or soon after: at a random moment of the slowest start so far.
            last = process.kill_after(moment(n, slowest), last);
            println!("restart {n}: killed early, after batch {last:?}");
            continue;
        }
        // A start over the limit is measured too; the limit is judged at the end.
        let first = process.next(PATIENCE);
        let ready = process.started.elapsed();
        let before = last.unwrap();
        assert!(
            first == before || first == before + 1,
            "batch {first} after {before}"
        );
        println!("restart {n}: batch {first} after {ready:?}");
        slowest = slowest.max(ready);
        last = process.kill_after(moment(n, Duration::from_secs(1)), Some(first));
    }
    println!("slowest start: {slowest:?}");
    assert!(slowest <= READY);
}
