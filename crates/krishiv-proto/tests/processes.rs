// SPDX-License-Identifier: Apache-2.0
//! A leader, two workers and a client as real processes: TPC-H answers equal those of one process.

#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::panic,
    reason = "test code"
)]

use std::io::{BufRead as _, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_krishiv-proto");
const WAIT: Duration = Duration::from_secs(60);

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn command(mode: &str, dir: &Path) -> Command {
    std::fs::create_dir_all(dir).unwrap();
    let mut command = Command::new(BINARY);
    command
        .arg(mode)
        .arg("--data")
        .arg(repo().join("crates/krishiv-exec/tests/fixtures/tpch-sf0.01-parquet"))
        .arg("--dir")
        .arg(dir);
    command
}

/// A process that is killed when the test ends, with its event lines.
struct Process {
    child: Child,
    lines: mpsc::Receiver<serde_json::Value>,
    seen: Vec<serde_json::Value>,
}

impl Process {
    fn start(mut command: Command) -> Self {
        let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
        let out = BufReader::new(child.stdout.take().unwrap());
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in out.lines().map_while(Result::ok) {
                let Ok(event) = serde_json::from_str(&line) else {
                    continue;
                };
                if tx.send(event).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            lines,
            seen: Vec::new(),
        }
    }

    /// The next event of this name.
    fn event(&mut self, name: &str) -> serde_json::Value {
        let end = Instant::now() + WAIT;
        loop {
            let left = end.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(left) {
                Ok(event) => {
                    self.seen.push(event.clone());
                    if event["event"] == name {
                        return event;
                    }
                }
                Err(e) => panic!("no {name} event ({e}); seen: {:#?}", self.seen),
            }
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Cluster {
    root: tempfile::TempDir,
    client: Client,
    leader: Process,
    workers: Vec<Process>,
}

/// What a client process needs to know of a cluster.
#[derive(Clone)]
struct Client {
    root: PathBuf,
    /// The addresses of all leaders, with commas.
    leaders: String,
}

/// A leader that serves on a free port, and its address.
fn leader(root: &Path, name: &str, options: &[&str]) -> (Process, String) {
    let shared = root.join("shared");
    std::fs::create_dir_all(&shared).unwrap();
    let mut leader = command("coordinator", &root.join(name));
    // Small splits, so that both workers scan.
    leader
        .arg("--shared")
        .arg(&shared)
        .args(["--max-partition-bytes", "400000"])
        .args(options);
    let mut leader = Process::start(leader);
    let address = leader.event("listening")["addr"]
        .as_str()
        .unwrap()
        .to_owned();
    (leader, address)
}

impl Cluster {
    fn start(workers: usize) -> Self {
        Self::start_with(workers, &[])
    }

    /// The first worker gets the options `first`.
    fn start_with(workers: usize, first: &[&str]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let (leader, address) = leader(root.path(), "leader", &[]);
        Self::with_leader(root, leader, address, workers, first)
    }

    fn with_leader(
        root: tempfile::TempDir,
        leader: Process,
        leaders: String,
        workers: usize,
        first: &[&str],
    ) -> Self {
        let workers = (0..workers)
            .map(|i| {
                let mut worker = command("worker", &root.path().join(format!("worker-{i}")));
                worker.args(["--leader", &leaders]);
                if i == 0 {
                    worker.args(first);
                }
                let mut worker = Process::start(worker);
                worker.event("registered");
                worker
            })
            .collect();
        let client = Client {
            root: root.path().to_owned(),
            leaders,
        };
        Self {
            root,
            client,
            leader,
            workers,
        }
    }

    fn submit(&self, name: &str, sql: &Path, local: bool) -> Result<Vec<String>, String> {
        self.client.submit(name, sql, local)
    }
}

impl Client {
    /// The sorted result lines of a client process, or its error.
    fn submit(&self, name: &str, sql: &Path, local: bool) -> Result<Vec<String>, String> {
        let out = self.root.join(format!("{name}-{local}.tsv"));
        let mut client = command("submit", &self.root.join(format!("client-{name}-{local}")));
        client.arg("--sql").arg(sql).arg("--out").arg(&out);
        if local {
            client.arg("--local");
        } else {
            client
                .args(["--leader", &self.leaders, "--shared"])
                .arg(self.root.join("shared"));
        }
        let output = client.output().unwrap();
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stdout).into_owned());
        }
        let text = std::fs::read_to_string(out).unwrap();
        let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
        lines.sort_unstable();
        Ok(lines)
    }
}

// Two halves of the 22 queries, each with its own cluster, so that they run at the same time.
#[test]
fn tpch_odd_queries_on_two_workers_equal_one_process() {
    two_workers_equal_one_process((1..=22).step_by(2));
}

#[test]
fn tpch_even_queries_on_two_workers_equal_one_process() {
    two_workers_equal_one_process((2..=22).step_by(2));
}

fn two_workers_equal_one_process(queries: impl Iterator<Item = u32>) {
    let mut cluster = Cluster::start(2);
    let mut ran = [0_u32; 2];
    for q in queries {
        let name = format!("q{q:02}");
        let sql = repo().join(format!("bench/queries/tpch/{name}.sql"));
        let one = cluster
            .submit(&name, &sql, true)
            .unwrap_or_else(|e| panic!("{name} in one process: {e}"));
        let two = cluster
            .submit(&name, &sql, false)
            .unwrap_or_else(|e| panic!("{name} on the cluster: {e}"));
        assert_eq!(two, one, "{name}");
        let done = cluster.leader.event("query_done");
        assert!(done["error"].is_null(), "{name}: {done}");
        assert!(done["tasks"].as_u64().unwrap() > 0, "{name}: {done}");
        for (worker, ran) in cluster.workers.iter_mut().zip(&mut ran) {
            worker.event("released");
            *ran +=
                u32::try_from(worker.seen.iter().filter(|e| e["event"] == "task").count()).unwrap();
            worker.seen.clear();
        }
    }
    assert!(
        ran.iter().all(|n| *n > 0),
        "both workers ran tasks: {ran:?}"
    );
}

#[test]
fn a_query_that_fails_on_a_worker_reports_its_error_and_the_next_one_runs() {
    let mut cluster = Cluster::start(1);
    let bad = cluster.root.path().join("bad.sql");
    std::fs::write(
        &bad,
        "select l_returnflag, sum(raise_error(l_comment)) from lineitem group by l_returnflag",
    )
    .unwrap();
    let error = cluster.submit("bad", &bad, false).unwrap_err();
    assert!(error.contains("USER_RAISED_EXCEPTION"), "{error}");
    assert!(!cluster.leader.event("query_done")["error"].is_null());
    let q6 = repo().join("bench/queries/tpch/q06.sql");
    assert_eq!(
        cluster.submit("q06", &q6, false).unwrap(),
        cluster.submit("q06", &q6, true).unwrap()
    );
}

#[test]
fn a_worker_that_dies_with_needed_outputs_does_not_change_the_answer() {
    let mut cluster = Cluster::start_with(3, &["--die-holding-outputs"]);
    let q18 = repo().join("bench/queries/tpch/q18.sql");
    let one = cluster.submit("q18", &q18, true).unwrap();
    assert_eq!(cluster.submit("q18", &q18, false).unwrap(), one);
    let held = cluster.workers[0].event("dying")["held"].as_u64().unwrap();
    let done = cluster.leader.event("query_done");
    assert!(done["error"].is_null(), "{done}");
    let seen = |name| {
        let events = cluster.leader.seen.iter();
        events.filter(|e| e["event"] == name).collect::<Vec<_>>()
    };
    assert_eq!(seen("worker_lost").len(), 1);
    let reruns = seen("stage_rerun");
    assert!(!reruns.is_empty(), "the lost outputs were made again");
    // Every output the stage needed from the dead worker ran again.
    let maps: usize = reruns
        .iter()
        .map(|e| e["maps"].as_array().unwrap().len())
        .sum();
    assert!(maps as u64 >= held, "{reruns:?}");
    // The two workers left run the next query.
    let q03 = repo().join("bench/queries/tpch/q03.sql");
    assert_eq!(
        cluster.submit("q03", &q03, false).unwrap(),
        cluster.submit("q03", &q03, true).unwrap()
    );
}

#[test]
fn a_damaged_output_is_made_again_and_its_worker_stays() {
    let mut cluster = Cluster::start_with(2, &["--damage-output"]);
    let q18 = repo().join("bench/queries/tpch/q18.sql");
    let one = cluster.submit("q18", &q18, true).unwrap();
    assert_eq!(cluster.submit("q18", &q18, false).unwrap(), one);
    let damaged = cluster.workers[0].event("damaged");
    let done = cluster.leader.event("query_done");
    assert!(done["error"].is_null(), "{done}");
    let seen = |name| {
        let events = cluster.leader.seen.iter();
        events.filter(|e| e["event"] == name).collect::<Vec<_>>()
    };
    assert!(seen("worker_lost").is_empty());
    // Only the damaged partition ran again.
    let reruns = seen("stage_rerun");
    assert_eq!(reruns.len(), 1, "{reruns:?}");
    assert_eq!(reruns[0]["stage"], damaged["stage"]);
    assert_eq!(reruns[0]["maps"], serde_json::json!([damaged["map"]]));
}

#[test]
fn a_query_fails_when_no_worker_is_left() {
    let mut cluster = Cluster::start_with(1, &["--die-holding-outputs"]);
    let q18 = repo().join("bench/queries/tpch/q18.sql");
    let error = cluster.submit("q18", &q18, false).unwrap_err();
    assert!(error.contains("KRISHIV_NO_WORKER_AVAILABLE"), "{error}");
    cluster.workers[0].event("dying");
    assert!(!cluster.leader.event("query_done")["error"].is_null());
}

/// A store, a leader that stops for good at a saved record, a standby and two workers.
struct Pair {
    cluster: Cluster,
    standby: Process,
    _store: Process,
}

impl Pair {
    fn start(pause_at: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let mut store = Command::new(BINARY);
        store
            .args(["store", "--listen", "127.0.0.1:0", "--file"])
            .arg(root.path().join("store.log"));
        let mut store = Process::start(store);
        let address = store.event("listening")["addr"]
            .as_str()
            .unwrap()
            .to_owned();
        let options = ["--store", &address, "--pause-at", pause_at];
        let (mut first, one) = leader(root.path(), "leader-1", &options);
        first.event("leading");
        let (standby, two) = leader(root.path(), "leader-2", &["--store", &address]);
        Self {
            cluster: Cluster::with_leader(root, first, format!("{one},{two}"), 2, &[]),
            standby,
            _store: store,
        }
    }

    /// Runs a query whose leader is killed at its record; the answer comes from the standby.
    fn submit_and_kill(&mut self, name: &str) -> Result<Vec<String>, String> {
        let sql = repo().join(format!("bench/queries/tpch/{name}.sql"));
        let client = self.cluster.client.clone();
        let name = name.to_owned();
        let answer = std::thread::spawn(move || client.submit(&name, &sql, false));
        self.cluster.leader.event("paused");
        self.cluster.leader.child.kill().unwrap();
        self.standby.event("leading");
        answer.join().unwrap()
    }

    fn one_process(&self, name: &str) -> Vec<String> {
        let sql = repo().join(format!("bench/queries/tpch/{name}.sql"));
        self.cluster.submit(name, &sql, true).unwrap()
    }
}

#[test]
fn a_standby_takes_over_a_query_and_keeps_its_finished_outputs() {
    let mut pair = Pair::start("output:2");
    let one = pair.one_process("q18");
    assert_eq!(pair.submit_and_kill("q18").unwrap(), one);
    let resumed = pair.standby.event("query_resumed");
    assert!(resumed["outputs"].as_u64().unwrap() > 0, "{resumed}");
    let done = pair.standby.event("query_done");
    assert!(done["error"].is_null(), "{done}");
    // The standby is a full leader: the same workers run the next query for it.
    let one = pair.one_process("q03");
    let q03 = repo().join("bench/queries/tpch/q03.sql");
    assert_eq!(pair.cluster.submit("q03", &q03, false).unwrap(), one);
}

#[test]
fn a_query_is_taken_over_before_its_client_has_an_answer() {
    let mut pair = Pair::start("query:1");
    let one = pair.one_process("q06");
    assert_eq!(pair.submit_and_kill("q06").unwrap(), one);
}

#[test]
fn rows_that_may_have_left_are_not_sent_twice() {
    let mut pair = Pair::start("released:1");
    let error = pair.submit_and_kill("q06").unwrap_err();
    assert!(error.contains("KRISHIV_RESULT_STREAM_LOST"), "{error}");
    // Only that query is lost.
    let one = pair.one_process("q03");
    let q03 = repo().join("bench/queries/tpch/q03.sql");
    assert_eq!(pair.cluster.submit("q03", &q03, false).unwrap(), one);
}
