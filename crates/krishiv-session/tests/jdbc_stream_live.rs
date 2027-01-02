// SPDX-License-Identifier: Apache-2.0
//! `df.writeStream.format("postgresql")` into a running PostgreSQL server. Run it against an empty one that is thrown
//! away afterwards:
//!
//! ```text
//! docker run --rm -d --name krishiv-stream-pg-test -e POSTGRES_PASSWORD=krishiv \
//!     -p 127.0.0.1:35432:5432 postgres:16
//! KRISHIV_TEST_POSTGRES_URL='jdbc:postgresql://127.0.0.1:35432/postgres?user=postgres&password=krishiv' \
//! KRISHIV_TEST_PSQL='docker exec -i krishiv-stream-pg-test psql -U postgres' \
//!     cargo nextest run -p krishiv-session --features jdbc,streaming-state --test jdbc_stream_live --run-ignored only
//! ```
//!
//! `KRISHIV_TEST_PSQL` is the `psql` that makes the tables and says what is in them.
#![cfg(test)]

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::stream::StreamingQuery;
use krishiv_session::{DataStreamWriter, Session};

const WAIT: Duration = Duration::from_secs(60);
/// The checkpoint folder of a child process, and the table it writes.
const CHILD: &str = "KRISHIV_TEST_STREAM_CHILD";
const CHILD_TABLE: &str = "KRISHIV_TEST_STREAM_CHILD_TABLE";

fn url() -> String {
    std::env::var("KRISHIV_TEST_POSTGRES_URL").unwrap()
}

/// What the server answers to `sql`.
fn psql(sql: &str) -> String {
    let command = std::env::var("KRISHIV_TEST_PSQL").unwrap();
    let mut words = command.split_whitespace();
    let output = Command::new(words.next().unwrap())
        .args(words)
        .args(["-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql])
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{sql}: {error}");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn rows(table: &str) -> u64 {
    psql(&format!("SELECT count(*) FROM {table}"))
        .parse()
        .unwrap()
}

/// Waits for rows; `query`, when it is of this process, must not fail meanwhile.
fn wait_for(table: &str, at_least: u64, query: Option<&StreamingQuery>) {
    let deadline = Instant::now() + WAIT;
    while rows(table) < at_least {
        if let Some(query) = query {
            let error = query.exception();
            assert!(query.is_active() && error.is_none(), "{table}: {error:?}");
        }
        let said = query.map(|q| (q.status(), q.last_progress()));
        assert!(
            Instant::now() < deadline,
            "{table} never had {at_least} rows: {said:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The values are 0, 1, 2 and so on, so a lost or a doubled row shows.
fn assert_each_value_once(table: &str) {
    let good = psql(&format!(
        "SELECT count(*) = count(DISTINCT value) AND min(value) = 0 AND max(value) = count(*) - 1 FROM {table}"
    ));
    assert_eq!(good, "t", "{table} lost or doubled a row");
}

/// Five rows an epoch into `table`, which has the column `value`.
fn writer(s: &Session, table: &str, checkpoint: &Path) -> DataStreamWriter {
    s.read_stream()
        .format("rate-micro-batch")
        .option("rowsPerBatch", "5")
        .load()
        .and_then(|df| df.select_expr(["value"]))
        .unwrap()
        .write_stream()
        .format("postgresql")
        .option("url", &url())
        .option("dbtable", table)
        .option("checkpointLocation", checkpoint.to_str().unwrap())
}

fn start(writer: DataStreamWriter) -> Result<StreamingQuery, KrishivError> {
    block_on(writer.start())
}

/// The error a query stops with, at its start or later.
fn failure(started: Result<StreamingQuery, KrishivError>) -> String {
    let error = match started {
        Err(error) => error,
        Ok(query) => block_on(query.await_termination()).unwrap_err(),
    };
    format!("{error} {error:?}")
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL, an empty PostgreSQL server"]
fn a_query_goes_on_after_a_stop() {
    psql("CREATE TABLE stopped (value bigint)");
    let folder = tempfile::tempdir().unwrap();
    for at_least in [20, 60] {
        let s = Session::new().unwrap();
        let query = start(writer(&s, "stopped", folder.path())).unwrap();
        wait_for("stopped", at_least, Some(&query));
        block_on(query.stop()).unwrap();
        assert!(query.exception().is_none());
        assert_each_value_once("stopped");
    }
}

/// Not a test of its own: a query in a process of its own, for the tests that kill or replace it.
#[test]
#[ignore = "the child process of other tests"]
fn child_query() {
    let (Ok(folder), Ok(table)) = (std::env::var(CHILD), std::env::var(CHILD_TABLE)) else {
        return;
    };
    let s = Session::new().unwrap();
    let query = start(writer(&s, &table, Path::new(&folder))).unwrap();
    block_on(query.await_termination()).unwrap();
}

fn spawn_child(table: &str, folder: &Path) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "child_query", "--nocapture"])
        .env(CHILD, folder)
        .env(CHILD_TABLE, table)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL, an empty PostgreSQL server"]
fn a_killed_query_loses_and_doubles_nothing() {
    psql("CREATE TABLE killed (value bigint)");
    let folder = tempfile::tempdir().unwrap();
    // Each kill comes at another moment of an epoch.
    for round in 0..12_u64 {
        let before = rows("killed");
        let mut child = spawn_child("killed", folder.path());
        wait_for("killed", before + 10, None);
        std::thread::sleep(Duration::from_millis(round * 7));
        child.kill().unwrap();
        child.wait().unwrap();
        assert_each_value_once("killed");
    }
    let s = Session::new().unwrap();
    let before = rows("killed");
    let query = start(writer(&s, "killed", folder.path())).unwrap();
    wait_for("killed", before + 10, Some(&query));
    block_on(query.stop()).unwrap();
    assert_each_value_once("killed");
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL, an empty PostgreSQL server"]
fn an_upsert_key_that_is_not_proven_needs_the_option() {
    psql("CREATE TABLE keyed (value bigint PRIMARY KEY)");
    let folder = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let keyed =
        |name: &str| writer(&s, "keyed", &folder.path().join(name)).option("upsertKey", "value");
    let told = failure(start(keyed("refused")));
    assert!(told.contains("allowUnprovenKey"), "{told}");
    assert_eq!(rows("keyed"), 0);

    let query = start(keyed("allowed").option("allowUnprovenKey", "true")).unwrap();
    wait_for("keyed", 20, Some(&query));
    block_on(query.stop()).unwrap();
    assert_each_value_once("keyed");
}

/// The plan proves the grouping column, so the key needs no option, and a changed count replaces its row.
#[cfg(feature = "streaming-state")]
#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL, an empty PostgreSQL server"]
fn an_aggregate_in_update_mode_upserts_by_its_grouping_column() {
    psql("CREATE TABLE counted (k bigint PRIMARY KEY, \"count\" bigint)");
    let folder = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let counts = s
        .read_stream()
        .format("rate-micro-batch")
        .option("rowsPerBatch", "6")
        .load()
        .and_then(|df| df.select_expr(["value % 3 AS k"]))
        .unwrap()
        .group_by(["k"])
        .count();
    let writer = counts
        .write_stream()
        .format("postgresql")
        .output_mode("update")
        .option("url", &url())
        .option("dbtable", "counted")
        .option("upsertKey", "k")
        .option("checkpointLocation", folder.path().to_str().unwrap());
    let query = start(writer).unwrap();
    wait_for("counted", 3, Some(&query));
    let deadline = Instant::now() + WAIT;
    while psql("SELECT min(\"count\") >= 6 FROM counted") != "t" {
        assert!(query.is_active(), "{:?}", query.exception());
        assert!(Instant::now() < deadline, "the counts did not grow");
        std::thread::sleep(Duration::from_millis(50));
    }
    block_on(query.stop()).unwrap();
    assert!(query.exception().is_none());
    // Each epoch adds two rows to each of the three groups.
    let whole = psql(
        "SELECT count(*) = 3 AND min(\"count\") = max(\"count\") AND min(\"count\") % 2 = 0 FROM counted",
    );
    assert_eq!(whole, "t");
}

/// Two processes run one query: the older run must fail, and what it staged must not be written twice.
/// (In one process the start of the second run stops the first, as in Spark.)
#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL, an empty PostgreSQL server"]
fn a_replaced_run_stops_and_the_table_stays_whole() {
    psql("CREATE TABLE fenced (value bigint)");
    let folder = tempfile::tempdir().unwrap();
    let mut old = spawn_child("fenced", folder.path());
    wait_for("fenced", 20, None);
    let s = Session::new().unwrap();
    let new = start(writer(&s, "fenced", folder.path())).unwrap();
    let deadline = Instant::now() + WAIT;
    while old.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            old.kill().unwrap();
            panic!("the old run goes on");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let output = old.wait_with_output().unwrap();
    let told = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "the old run ended without an error"
    );
    // The checkpoint's log or the mark row, whichever the old run gets to first. STREAM_FAILED quotes
    // an error of Krishiv's own without its class.
    let refused = [
        "CONCURRENT_STREAM_LOG_UPDATE",
        "Another run of the query commits to the table",
    ];
    assert!(refused.iter().any(|text| told.contains(text)), "{told}");
    // A checkpoint file that the old run wrote during the start stops the new one too. With the old
    // one gone, the next start goes on.
    let before = rows("fenced");
    let deadline = Instant::now() + WAIT;
    while new.is_active() && rows("fenced") < before + 10 {
        assert!(Instant::now() < deadline, "the new run stores nothing");
    }
    let new = match new.exception() {
        None => new,
        Some(error) => {
            let told = error.to_string();
            assert!(told.contains("CONCURRENT_STREAM_LOG_UPDATE"), "{told}");
            start(writer(&s, "fenced", folder.path())).unwrap()
        }
    };
    let before = rows("fenced");
    wait_for("fenced", before + 10, Some(&new));
    block_on(new.stop()).unwrap();
    assert_each_value_once("fenced");
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL, an empty PostgreSQL server"]
fn a_refused_query_does_not_show_the_password() {
    let folder = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let query = writer(&s, "no_such_table", folder.path()).option("password", "hunter2");
    let told = failure(start(query));
    assert!(!told.contains("hunter2"), "{told}");
}

/// A session of deployment `token` of the pipeline `scope`.
fn deployment(scope: &str, token: &str) -> Session {
    let s = Session::new().unwrap();
    s.conf().set("krishiv.stream.writerScope", scope).unwrap();
    s.conf().set("krishiv.stream.writerToken", token).unwrap();
    s
}

/// A full refresh has a new checkpoint and so a new query id. Only the scope's token keeps the old
/// run out of the table.
#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL, an empty PostgreSQL server"]
fn a_newer_deployment_with_its_own_checkpoint_stops_the_older_one() {
    psql("CREATE TABLE deployed (value bigint)");
    let folders = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let (one, two) = (deployment("refresh", "1"), deployment("refresh", "2"));
    let old = start(writer(&one, "deployed", folders[0].path())).unwrap();
    wait_for("deployed", 20, Some(&old));
    let new = start(writer(&two, "deployed", folders[1].path())).unwrap();
    let told = failure(Ok(old));
    assert!(
        told.contains("it has the writer token 1, and the table has already seen 2"),
        "{told}"
    );
    // The older deployment cannot come back under yet another checkpoint.
    let told = failure(start(writer(&one, "deployed", folders[2].path())));
    assert!(
        told.contains("it has the writer token 1, and the table has already seen 2"),
        "{told}"
    );
    let before = rows("deployed");
    wait_for("deployed", before + 10, Some(&new));
    block_on(new.stop()).unwrap();

    // With a higher token it can, but the row that said whether its last group is stored is gone.
    let three = deployment("refresh", "3");
    let back = || writer(&three, "deployed", folders[0].path());
    let stored = rows("deployed");
    for _ in 0..2 {
        let told = failure(start(back()));
        assert!(told.contains("now belongs to query"), "{told}");
    }
    assert_eq!(rows("deployed"), stored);
    let skips = start(back().option("onLostCommitMark", "skip")).unwrap();
    wait_for("deployed", stored + 10, Some(&skips));
    block_on(skips.stop()).unwrap();
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL, an empty PostgreSQL server"]
fn two_flows_of_one_pipeline_write_two_tables() {
    psql("CREATE TABLE flow_a (value bigint)");
    psql("CREATE TABLE flow_b (value bigint)");
    let folders = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let s = deployment("flows", "1");
    let a = start(writer(&s, "flow_a", folders[0].path())).unwrap();
    let b = start(writer(&s, "flow_b", folders[1].path())).unwrap();
    wait_for("flow_a", 30, Some(&a));
    wait_for("flow_b", 30, Some(&b));
    for (query, table) in [(&a, "flow_a"), (&b, "flow_b")] {
        block_on(query.stop()).unwrap();
        assert!(query.exception().is_none());
        assert_each_value_once(table);
    }
}
