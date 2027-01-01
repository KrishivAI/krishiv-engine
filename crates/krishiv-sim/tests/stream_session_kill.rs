// SPDX-License-Identifier: Apache-2.0
//! A streaming aggregate started through the session API (`readStream` -> `groupBy` -> `writeStream`), killed with
//! `SIGKILL` while it runs and started again on the same checkpoint location. The table of the memory sink must equal
//! the answer computed here from the source's rows alone: nothing lost, nothing counted twice.
//!
//! The test binary runs itself as the killed process ([`child_process`]). The kill comes at any moment after a few
//! committed epochs; `stream_kill.rs` kills at every named step of the commit protocol, below the session.

#![cfg(unix)]
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::process::ExitStatusExt as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::functions::expr;
use krishiv_session::{Session, Trigger};

/// The directory of the query's checkpoint, set for the child only.
const DIR: &str = "STREAM_SESSION_KILL_DIR";
/// The rows the table must cover before the child says so.
const UNTIL: &str = "STREAM_SESSION_KILL_UNTIL";
const PATIENCE: Duration = Duration::from_secs(120);

/// `(value % 3, count, sum(value))` of the source's first `n` rows, whose values are `0..n`.
fn answer(n: i64) -> Vec<(i64, i64, i64)> {
    (0..3)
        .map(|k| {
            let values = (0..n).filter(|v| v % 3 == k);
            (k, values.clone().count().try_into().unwrap(), values.sum())
        })
        .collect()
}

/// The rows the sink's table covers, once they are the answer for that many rows; 0 for an empty table.
async fn covered(s: &Session) -> Result<i64, KrishivError> {
    let table = s
        .sql("SELECT k, n, total FROM counts ORDER BY k")
        .await?
        .collect()
        .await?;
    let mut rows = Vec::new();
    for batch in &table {
        let [k, n, total] = [0, 1, 2].map(|c| batch.column(c).as_primitive::<Int64Type>());
        rows.extend((0..batch.num_rows()).map(|r| (k.value(r), n.value(r), total.value(r))));
    }
    let n = rows.iter().map(|r| r.1).sum();
    if n > 0 {
        assert_eq!(rows, answer(n), "the table after {n} rows");
        assert_eq!(n % 5, 0, "whole epochs only");
    }
    Ok(n)
}

/// One process of the query: says `@AT <query id> <first rows seen> <rows>`, then runs on until it is killed.
#[test]
fn child_process() {
    let Ok(dir) = std::env::var(DIR) else { return };
    let until: i64 = std::env::var(UNTIL).unwrap().parse().unwrap();
    block_on(async {
        let s = Session::new()?;
        let query = s
            .read_stream()
            .format("rate-micro-batch")
            .option("rowsPerBatch", "5")
            .load()?
            .select_expr(["value % 3 AS k", "value"])?
            .group_by(["k"])
            .agg([expr("count(value) AS n")?, expr("sum(value) AS total")?])
            .write_stream()
            .format("memory")
            .query_name("counts")
            .output_mode("complete")
            .option("checkpointLocation", &dir)
            .trigger(Trigger::ProcessingTime { interval_ms: 100 })
            .start()
            .await?;
        let deadline = Instant::now() + PATIENCE;
        let mut first = 0;
        loop {
            let rows = covered(&s).await?;
            if first == 0 {
                first = rows;
            }
            if rows >= until {
                // Its own line: the harness writes to the same stdout.
                println!("\n@AT {} {first} {rows}", query.id());
                std::io::stdout().flush().unwrap();
                std::thread::sleep(PATIENCE);
                return Ok(());
            }
            if let Some(error) = query.exception() {
                panic!("the query ended: {error:?}");
            }
            assert!(Instant::now() < deadline, "{rows} of {until} rows");
            std::thread::sleep(Duration::from_millis(10));
        }
    })
    .unwrap_or_else(|e: KrishivError| panic!("{e:?}"));
}

/// Runs a process until its table covers `until` rows, then kills it: `(query id, first rows seen, rows)`.
fn run_and_kill(dir: &Path, until: i64) -> (String, i64, i64) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_process", "--nocapture"])
        .env(DIR, dir)
        .env(UNTIL, until.to_string())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let said = BufReader::new(child.stdout.take().unwrap())
        .lines()
        .map_while(Result::ok)
        .find(|line| line.starts_with("@AT "));
    let _ = child.kill();
    let status = child.wait().unwrap();
    let said = said.unwrap_or_else(|| panic!("the process ended by itself: {status}"));
    assert_eq!(status.signal(), Some(9));
    let words: Vec<&str> = said.split_whitespace().collect();
    (
        words[1].to_owned(),
        words[2].parse().unwrap(),
        words[3].parse().unwrap(),
    )
}

#[test]
fn an_aggregate_of_the_session_survives_kills() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("checkpoint");
    let (id, _, mut before) = run_and_kill(&at, 30);
    for _ in 0..3 {
        let (again, first, rows) = run_and_kill(&at, before + 30);
        assert_eq!(again, id, "a restart is the same query");
        // It goes on from its state; a query that began again would show its first epochs here.
        assert!(first >= before, "{first} rows after {before}");
        before = rows;
    }
}
