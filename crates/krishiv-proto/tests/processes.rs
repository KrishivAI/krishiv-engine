// SPDX-License-Identifier: Apache-2.0
//! A leader, two workers and a client as real processes: TPC-H answers equal those of one process.
//!
//! `scale_*` are the runs of PRE-5 step 4 (four workers, larger data) and are ignored by default. The processes take
//! their settings from `KRISHIV_PROTO_*` (`DATA`, `MAX_PARTITION_BYTES`, `SLOTS`, `MEMORY`, `PARTITIONS`); the test
//! itself reads `KRISHIV_PROTO_TEST_WAIT` (seconds to wait for an event) and `KRISHIV_PROTO_TEST_PAUSE_AT` (the saved
//! record at which the leader is killed). Each query prints one JSON line.

#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::panic,
    reason = "test code"
)]

use std::ffi::OsStr;
use std::io::{BufRead as _, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_krishiv-proto");

/// How long to wait for an event of another process.
fn wait() -> Duration {
    let seconds = std::env::var("KRISHIV_PROTO_TEST_WAIT").map_or(60, |s| s.parse().unwrap());
    Duration::from_secs(seconds)
}

/// Adds `flag value`, unless the environment sets this option for the processes.
fn default_option(command: &mut Command, flag: &str, variable: &str, value: impl AsRef<OsStr>) {
    if std::env::var_os(variable).is_none() {
        command.arg(flag).arg(value);
    }
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn command(mode: &str, dir: &Path) -> Command {
    std::fs::create_dir_all(dir).unwrap();
    let mut command = Command::new(BINARY);
    command.arg(mode).arg("--dir").arg(dir);
    let fixture = repo().join("crates/krishiv-exec/tests/fixtures/tpch-sf0.01-parquet");
    default_option(&mut command, "--data", "KRISHIV_PROTO_DATA", fixture);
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
        let end = Instant::now() + wait();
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

impl Process {
    /// The next event of this name of any of the processes.
    fn any_event(processes: &mut [Self], name: &str) -> serde_json::Value {
        let end = Instant::now() + wait();
        while Instant::now() < end {
            for process in &mut *processes {
                while let Ok(event) = process.lines.try_recv() {
                    process.seen.push(event.clone());
                    if event["event"] == name {
                        return event;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("no process had a {name} event");
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

const PIPELINED: [&str; 2] = ["--exchange", "pipelined"];
const MANY_SLOTS: [&str; 2] = ["--slots", "8"];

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
    let variable = "KRISHIV_PROTO_MAX_PARTITION_BYTES";
    default_option(&mut leader, "--max-partition-bytes", variable, "400000");
    leader.arg("--shared").arg(&shared).args(options);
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
        Self::with_leader(root, leader, address, workers, first, &[])
    }

    /// Pipelined exchanges, on workers with enough slots for a group; `all` goes to every worker.
    fn pipelined(workers: usize, all: &[&str]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let (leader, address) = leader(root.path(), "leader", &PIPELINED);
        let all = [&MANY_SLOTS, all].concat();
        Self::with_leader(root, leader, address, workers, &[], &all)
    }

    fn with_leader(
        root: tempfile::TempDir,
        leader: Process,
        leaders: String,
        workers: usize,
        first: &[&str],
        all: &[&str],
    ) -> Self {
        let workers = (0..workers)
            .map(|i| {
                let mut worker = command("worker", &root.path().join(format!("worker-{i}")));
                worker.args(["--leader", &leaders]).args(all);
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
    equal_one_process(&mut Cluster::start(2), (1..=22).step_by(2));
}

#[test]
fn tpch_even_queries_on_two_workers_equal_one_process() {
    equal_one_process(&mut Cluster::start(2), (2..=22).step_by(2));
}

#[test]
fn tpch_odd_queries_with_pipelined_exchanges_equal_one_process() {
    pipelined_equal_one_process((1..=22).step_by(2));
}

#[test]
fn tpch_even_queries_with_pipelined_exchanges_equal_one_process() {
    pipelined_equal_one_process((2..=22).step_by(2));
}

fn pipelined_equal_one_process(queries: impl Iterator<Item = u32>) {
    let mut cluster = Cluster::pipelined(2, &[]);
    equal_one_process(&mut cluster, queries);
    let seen = |name: &str| {
        let events = cluster.leader.seen.iter();
        events.filter(|e| e["event"] == name).collect::<Vec<_>>()
    };
    let groups = seen("stage_group");
    let ran = groups.iter().filter(|g| g["pipelined"] == true).count();
    assert!(ran >= 5, "too few groups ran: {groups:?}");
    // Nothing failed, so no group started twice.
    let again = seen("stage_regroup");
    assert!(again.is_empty(), "{again:?}");
}

fn equal_one_process(cluster: &mut Cluster, queries: impl Iterator<Item = u32>) {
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

fn tpch(name: &str) -> PathBuf {
    repo().join(format!("bench/queries/tpch/{name}.sql"))
}

/// The query of the tests in which a group of stages breaks.
const GROUPED: &str = "q18";

/// A task of the first stage, and one of the last, of a group that `GROUPED` runs on `workers` workers; and the answer.
fn grouped(workers: usize) -> ([String; 2], Vec<String>) {
    let mut cluster = Cluster::pipelined(workers, &[]);
    let answer = cluster.submit(GROUPED, &tpch(GROUPED), true).unwrap();
    assert_eq!(
        cluster.submit(GROUPED, &tpch(GROUPED), false),
        Ok(answer.clone())
    );
    cluster.leader.event("query_done");
    let mut events = cluster.leader.seen.iter();
    let group = events.find(|e| e["event"] == "stage_group" && e["pipelined"] == true);
    let group = group.unwrap_or_else(|| panic!("no group: {:#?}", cluster.leader.seen));
    let stages = group["stages"].as_array().unwrap();
    let ends = [stages.first().unwrap(), stages.last().unwrap()];
    (ends.map(|stage| format!("{stage}.0")), answer)
}

/// Runs `GROUPED` with a fault in one task of a group; the leader's events with this name.
fn with_fault(
    fault: &str,
    workers: usize,
    answer: &[String],
    name: &str,
) -> Vec<serde_json::Value> {
    let mut cluster = Cluster::pipelined(workers, &["--fault", fault]);
    let rows = cluster.submit(GROUPED, &tpch(GROUPED), false);
    assert_eq!(rows.as_deref(), Ok(answer), "{fault}");
    let done = cluster.leader.event("query_done");
    assert!(done["error"].is_null(), "{fault}: {done}");
    let events = cluster.leader.seen.iter();
    events.filter(|e| e["event"] == name).cloned().collect()
}

#[test]
fn a_group_starts_again_when_one_of_its_tasks_fails() {
    let (tasks, answer) = grouped(2);
    for task in tasks {
        let again = with_fault(&format!("fail:{task}:300"), 2, &answer, "stage_regroup");
        assert_eq!(again.len(), 1, "{task}: {again:?}");
        // The reason is the fault itself, not a stream that broke because of it.
        let error = again[0]["error"].as_str().unwrap();
        assert!(error.contains("the fault that was asked for"), "{error}");
    }
}

#[test]
fn a_group_starts_again_when_a_worker_dies() {
    // Two workers have the slots for the group that three ran.
    let (tasks, answer) = grouped(3);
    for task in tasks {
        let events = with_fault(&format!("die:{task}:300"), 3, &answer, "worker_lost");
        assert_eq!(events.len(), 1, "{task}: {events:?}");
    }
}

#[test]
fn a_standby_goes_on_with_a_query_whose_group_was_running() {
    let (tasks, answer) = grouped(2);
    // Far longer than the takeover: the standby's workers have to stop the task.
    let fault = format!("slow:{}:600000", tasks[0]);
    let mut pair = Pair::start_with(
        &PIPELINED,
        2,
        &[&MANY_SLOTS[..], &["--fault", &fault]].concat(),
    );
    let client = pair.cluster.client.clone();
    let rows = std::thread::spawn(move || client.submit(GROUPED, &tpch(GROUPED), false));
    Process::any_event(&mut pair.cluster.workers, "fault");
    pair.cluster.leader.child.kill().unwrap();
    pair.standby.event("leading");
    assert_eq!(rows.join().unwrap(), Ok(answer));
    let done = pair.standby.event("query_done");
    assert!(done["error"].is_null(), "{done}");
    let seen = |name: &str| pair.standby.seen.iter().any(|e| e["event"] == name);
    assert!(seen("query_resumed"));
    assert!(
        !seen("stage_group"),
        "a query that was taken over runs its stages one by one"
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
    fn start(pause_at: &str, workers: usize) -> Self {
        Self::start_with(&["--pause-at", pause_at], workers, &[])
    }

    /// The first leader gets `options`, every worker `all`.
    fn start_with(options: &[&str], workers: usize, all: &[&str]) -> Self {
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
        let options = [&["--store", &address], options].concat();
        let (mut first, one) = leader(root.path(), "leader-1", &options);
        first.event("leading");
        let (standby, two) = leader(root.path(), "leader-2", &["--store", &address]);
        Self {
            cluster: Cluster::with_leader(root, first, format!("{one},{two}"), workers, &[], all),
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
    let mut pair = Pair::start("output:2", 2);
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
    let mut pair = Pair::start("query:1", 2);
    let one = pair.one_process("q06");
    assert_eq!(pair.submit_and_kill("q06").unwrap(), one);
}

#[test]
fn rows_that_may_have_left_are_not_sent_twice() {
    let mut pair = Pair::start("released:1", 2);
    let error = pair.submit_and_kill("q06").unwrap_err();
    assert!(error.contains("KRISHIV_RESULT_STREAM_LOST"), "{error}");
    // Only that query is lost.
    let one = pair.one_process("q03");
    let q03 = repo().join("bench/queries/tpch/q03.sql");
    assert_eq!(pair.cluster.submit("q03", &q03, false).unwrap(), one);
}

/// The workers of the scale runs.
const SCALE_WORKERS: usize = 4;

/// Prints what a run of the scale test did, from the events of the leader that finished the query.
#[expect(clippy::print_stdout, reason = "the report is the output")]
fn report(run: &str, rows: usize, one_process: Duration, leader: &mut Process) {
    let done = leader.event("query_done");
    assert!(done["error"].is_null(), "{run}: {done}");
    let count = |name| leader.seen.iter().filter(|e| e["event"] == name).count();
    let line = serde_json::json!({
        "run": run,
        "rows": rows,
        // The whole client process, with its start.
        "one_process_seconds": one_process.as_secs_f64(),
        "cluster_seconds": done["seconds"],
        "tasks": done["tasks"],
        "bytes_read": done["bytes_read"],
        "stage_reruns": count("stage_rerun"),
        "workers_lost": count("worker_lost"),
    });
    println!("{line}");
    leader.seen.clear();
}

/// The answer of one process, which must have rows: two empty answers would prove nothing.
fn scale_answer(client: &Client, name: &str) -> (Vec<String>, Duration) {
    let sql = repo().join(format!("bench/queries/tpch/{name}.sql"));
    let start = Instant::now();
    let rows = client.submit(name, &sql, true).unwrap();
    assert!(!rows.is_empty(), "{name} has no rows on this data");
    (rows, start.elapsed())
}

/// Not `assert_eq!`: a failure would print every row.
fn assert_same_rows(run: &str, cluster: &[String], one: &[String]) {
    let differs = cluster.iter().zip(one).position(|(a, b)| a != b);
    assert!(
        differs.is_none() && cluster.len() == one.len(),
        "{run}: {} rows on the cluster, {} in one process, first difference at {differs:?}: {:?} and {:?}",
        cluster.len(),
        one.len(),
        differs.map(|i| &cluster[i]),
        differs.map(|i| &one[i]),
    );
}

#[test]
#[ignore = "PRE-5 step 4: run by hand on larger data"]
fn scale_four_workers_equal_one_process() {
    let mut cluster = Cluster::start(SCALE_WORKERS);
    for name in ["q01", "q03", "q18"] {
        let (one, seconds) = scale_answer(&cluster.client, name);
        let sql = repo().join(format!("bench/queries/tpch/{name}.sql"));
        let rows = cluster.submit(name, &sql, false).unwrap();
        assert_same_rows(name, &rows, &one);
        report(name, rows.len(), seconds, &mut cluster.leader);
    }
}

#[test]
#[ignore = "PRE-5 step 4: run by hand on larger data"]
fn scale_a_worker_dies_during_q18() {
    let mut cluster = Cluster::start_with(SCALE_WORKERS, &["--die-holding-outputs"]);
    let (one, seconds) = scale_answer(&cluster.client, "q18");
    let sql = repo().join("bench/queries/tpch/q18.sql");
    let rows = cluster.submit("q18", &sql, false).unwrap();
    assert_same_rows("q18, worker killed", &rows, &one);
    cluster.workers[0].event("dying");
    report(
        "q18, worker killed",
        rows.len(),
        seconds,
        &mut cluster.leader,
    );
}

#[test]
#[ignore = "PRE-5 step 4: run by hand on larger data"]
fn scale_the_leader_dies_during_q18() {
    let pause_at = std::env::var("KRISHIV_PROTO_TEST_PAUSE_AT");
    let mut pair = Pair::start(pause_at.as_deref().unwrap_or("output:2"), SCALE_WORKERS);
    let (one, seconds) = scale_answer(&pair.cluster.client, "q18");
    let rows = pair.submit_and_kill("q18").unwrap();
    assert_same_rows("q18, leader killed", &rows, &one);
    pair.standby.event("query_resumed");
    report("q18, leader killed", rows.len(), seconds, &mut pair.standby);
}
