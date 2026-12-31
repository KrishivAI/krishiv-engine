// SPDX-License-Identifier: Apache-2.0
//! A leader, two workers and a client as real processes: TPC-H answers equal those of one process.
//!
//! The runs on larger data are in `experiments`, ignored by default (`EXPERIMENTS.md`). The processes take
//! their settings from `KRISHIV_PROTO_*` (`DATA`, `MAX_PARTITION_BYTES`, `SLOTS`, `MEMORY`, `PARTITIONS`); the test
//! itself reads `KRISHIV_PROTO_TEST_WAIT` (seconds to wait for an event).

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

mod experiments;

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
    /// Options of the client process.
    options: Vec<String>,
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
            options: Vec::new(),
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
        self.send(name, sql, local, &[])
    }

    /// Commits the rows of a query to `target`: the version and the number of rows, or the error.
    fn write(&self, name: &str, target: &Path) -> Result<(u64, usize), String> {
        let into = ["--into", target.to_str().unwrap()];
        let lines = self.send(name, &tpch(name), false, &into)?;
        let [line] = &lines[..] else {
            panic!("a write has one line: {lines:?}");
        };
        let (version, rows) = line.split_once('\t').unwrap();
        Ok((version.parse().unwrap(), rows.parse().unwrap()))
    }

    fn send(
        &self,
        name: &str,
        sql: &Path,
        local: bool,
        options: &[&str],
    ) -> Result<Vec<String>, String> {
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
        let output = client.args(&self.options).args(options).output().unwrap();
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

/// E14: compressed frames over a limited link give the same rows, and the workers count what they saved.
#[test]
fn compressed_map_outputs_give_the_same_rows() {
    for codec in ["lz4", "zstd:1"] {
        let root = tempfile::tempdir().unwrap();
        let (leader, address) = leader(root.path(), "leader", &[]);
        let all = ["--shuffle-codec", codec, "--link-gbit", "1"];
        let mut cluster = Cluster::with_leader(root, leader, address, 2, &[], &all);
        for name in ["q03", "q18"] {
            let one = cluster.submit(name, &tpch(name), true).unwrap();
            assert_eq!(
                cluster.submit(name, &tpch(name), false),
                Ok(one),
                "{codec} {name}"
            );
            let mut sizes = [0; 2];
            for worker in &mut cluster.workers {
                let released = worker.event("released");
                for (size, field) in sizes.iter_mut().zip(["shuffle_raw", "shuffle_stored"]) {
                    *size += released[field].as_u64().unwrap();
                }
            }
            assert!(sizes[1] < sizes[0], "{codec} {name}: {sizes:?}");
        }
    }
}

/// The events of the leader of four workers after three queries with right rows; the first worker is slow.
fn with_a_slow_worker(answers: &str, slowness: &str) -> Vec<serde_json::Value> {
    let root = tempfile::tempdir().unwrap();
    let (leader, address) = leader(root.path(), "leader", &["--slow-worker", answers]);
    let slow = ["--slow", slowness];
    let mut cluster = Cluster::with_leader(root, leader, address, 4, &slow, &[]);
    for name in ["q03", "q05", "q18"] {
        let one = cluster.submit(name, &tpch(name), true).unwrap();
        assert_eq!(cluster.submit(name, &tpch(name), false), Ok(one), "{name}");
        cluster.leader.event("query_done");
    }
    std::mem::take(&mut cluster.leader.seen)
}

fn named<'a>(events: &'a [serde_json::Value], name: &str) -> Vec<&'a serde_json::Value> {
    events.iter().filter(|e| e["event"] == name).collect()
}

/// X4: worker 1 takes 400 ms more per task. Its tasks get second attempts, and then it gets no more tasks.
#[test]
fn a_slow_worker_costs_time_but_no_rows() {
    let events = with_a_slow_worker("exclude,duplicate", "1:400");
    let [slow] = named(&events, "worker_slow")[..] else {
        panic!("one worker is slow: {events:?}");
    };
    let worker = &slow["worker"];
    let twins = named(&events, "task_duplicate");
    assert!(twins.iter().any(|t| t["from"] == *worker), "{events:?}");
    assert!(twins.iter().all(|t| t["worker"] != *worker), "{events:?}");
    let lost = named(&events, "task_cancelled");
    assert!(lost.iter().any(|t| t["worker"] == *worker), "{events:?}");
}

/// X4: worker 1 serves each message 700 ms late. The outputs it holds are made again on others.
#[test]
fn outputs_of_a_worker_that_serves_slowly_are_made_elsewhere() {
    let events = with_a_slow_worker("exclude,rerun", "1:0:700");
    let [slow] = named(&events, "worker_slow")[..] else {
        panic!("one worker is slow: {events:?}");
    };
    assert_eq!(slow["reason"], "reads", "{events:?}");
    let moved = named(&events, "outputs_moved");
    assert!(
        moved.iter().any(|m| m["worker"] == slow["worker"]),
        "{events:?}"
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

fn version(own: &str) -> [&str; 2] {
    ["--wire-version", own]
}

/// A worker, without waiting for it to register.
fn worker(root: &Path, name: &str, leaders: &str, options: &[&str]) -> Process {
    let mut worker = command("worker", &root.join(name));
    worker.args(["--leader", leaders]).args(options);
    Process::start(worker)
}

/// The exit of a process that has to give up on its own.
fn ends(process: &mut Process) -> std::process::ExitStatus {
    let end = Instant::now() + wait();
    while Instant::now() < end {
        if let Some(status) = process.child.try_wait().unwrap() {
            return status;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("the process goes on; seen: {:#?}", process.seen);
}

/// X14: a cluster in the middle of an upgrade, with the old version still active.
#[test]
fn a_query_runs_on_the_workers_of_one_version() {
    let root = tempfile::tempdir().unwrap();
    let (leader, address) = leader(root.path(), "leader", &["--active-version", "1"]);
    let mut cluster = Cluster::with_leader(root, leader, address, 3, &version("1"), &[]);
    for name in ["q03", "q18"] {
        let one = cluster.submit(name, &tpch(name), true).unwrap();
        assert_eq!(cluster.submit(name, &tpch(name), false), Ok(one), "{name}");
        let pinned = cluster.leader.event("query_pinned")["version"].clone();
        // Two of the three workers are of version 2.
        assert_eq!(pinned, 2, "{name}");
        cluster.leader.event("query_done");
        let ran = cluster.workers.iter_mut().map(|worker| {
            // The old worker gets nothing, not even an order to release.
            while let Ok(event) = worker.lines.recv_timeout(Duration::from_millis(300)) {
                worker.seen.push(event);
            }
            let ran = worker.seen.iter().filter(|e| e["event"] == "task").count();
            worker.seen.clear();
            ran
        });
        let ran: Vec<usize> = ran.collect();
        assert_eq!(ran[0], 0, "{name}: {ran:?}");
        assert!(ran[1..].iter().all(|n| *n > 0), "{name}: {ran:?}");
    }
}

/// X14: planner and leader on different versions, both ways.
#[test]
fn a_client_and_a_leader_of_neighbouring_versions_understand_each_other() {
    for (own, client) in [("1", "2"), ("2", "1")] {
        let root = tempfile::tempdir().unwrap();
        let (leader, address) = leader(root.path(), "leader", &version(own));
        // Workers of the leader's version: only the client differs.
        let mut cluster = Cluster::with_leader(root, leader, address, 2, &[], &version(own));
        let one = cluster.submit("q03", &tpch("q03"), true).unwrap();
        cluster.client.options = version(client).map(str::to_owned).to_vec();
        assert_eq!(
            cluster.submit("q03", &tpch("q03"), false),
            Ok(one),
            "a leader of version {own}, a client of version {client}"
        );
        assert!(cluster.leader.event("query_done")["error"].is_null());
    }
}

/// X14: versions that are too far apart refuse each other with a named error, and nobody waits.
#[test]
fn versions_too_far_apart_are_refused_by_name() {
    let mut cluster = Cluster::start_with(1, &[]);
    let one = cluster.submit("q06", &tpch("q06"), true).unwrap();
    let (root, leaders) = (cluster.root.path(), cluster.client.leaders.clone());
    // The cluster writes version 2.
    let mut old = worker(root, "old", &leaders, &version("1"));
    assert!(!ends(&mut old).success());
    let refused = cluster.leader.event("refused");
    let text = refused.to_string();
    assert!(text.contains("KRISHIV_VERSION_MISMATCH"), "{text}");
    let mut client = cluster.client.clone();
    client.options = version("4").map(str::to_owned).to_vec();
    let error = client.submit("far", &tpch("q06"), false).unwrap_err();
    assert!(error.contains("KRISHIV_VERSION_MISMATCH"), "{error}");
    // The cluster itself took no harm.
    assert_eq!(cluster.submit("q06", &tpch("q06"), false), Ok(one));
}

/// X14: once version 2 is active, a leader of version 1 cannot read the log and gives the lead away.
#[test]
fn an_old_leader_does_not_lead_over_a_newer_log() {
    let mut fleet = Fleet::start("2", &[]);
    let one = fleet.client.submit("q06", &tpch("q06"), true).unwrap();
    let mut old = fleet.coordinator("old", "127.0.0.1:0", &version("1"));
    fleet.leaders[0].child.kill().unwrap();
    assert!(!ends(&mut old).success());
    let address = fleet.addresses[1].clone();
    fleet.leaders[1] = fleet.coordinator("leader-1", &address, &version("2"));
    fleet.leaders[1].event("leading");
    assert_eq!(fleet.client.submit("q06", &tpch("q06"), false), Ok(one));
}

/// X14: a store, two coordinators on fixed addresses and three workers, each of which can be replaced.
struct Fleet {
    leaders: Vec<Process>,
    workers: Vec<Process>,
    addresses: Vec<String>,
    client: Client,
    store: (Process, String),
    root: tempfile::TempDir,
}

impl Fleet {
    /// The second coordinator is only an address if `own` is 2.
    fn start(own: &str, options: &[&str]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let mut store = Command::new(BINARY);
        store
            .args(["store", "--listen", "127.0.0.1:0", "--file"])
            .arg(root.path().join("store.log"));
        let mut store = Process::start(store);
        let at = store.event("listening")["addr"]
            .as_str()
            .unwrap()
            .to_owned();
        let options = [&["--store", &at][..], &version(own), options].concat();
        let (mut first, one) = leader(root.path(), "leader-0", &options);
        first.event("leading");
        let (second, two) = leader(root.path(), "leader-1", &options);
        let mut leaders = vec![first, second];
        if own == "2" {
            leaders[1].child.kill().unwrap();
        }
        let addresses = vec![one, two];
        let client = Client {
            root: root.path().to_owned(),
            leaders: addresses.join(","),
            options: version("1").map(str::to_owned).to_vec(),
        };
        let mut fleet = Self {
            leaders,
            workers: Vec::new(),
            addresses,
            client,
            store: (store, at),
            root,
        };
        for i in 0..3 {
            let mut worker = fleet.worker(i, own);
            worker.event("registered");
            fleet.workers.push(worker);
        }
        fleet
    }

    fn coordinator(&self, name: &str, listen: &str, options: &[&str]) -> Process {
        let options = [&["--store", &self.store.1, "--listen", listen], options].concat();
        leader(self.root.path(), name, &options).0
    }

    fn worker(&self, i: usize, own: &str) -> Process {
        let name = format!("worker-{i}-{own}");
        worker(self.root.path(), &name, &self.client.leaders, &version(own))
    }

    /// Stops the leader, waits until the other coordinator leads, then starts another in its place. Started at once, it
    /// would take back its own lease and the lead would not move.
    fn hand_over(&mut self, i: usize, options: &[&str]) {
        self.leaders[i].child.kill().unwrap();
        self.leaders[i].child.wait().unwrap();
        self.leaders[1 - i].event("leading");
        let address = self.addresses[i].clone();
        self.leaders[i] = self.coordinator(&format!("leader-{i}"), &address, options);
    }

    /// Stops a standby and starts another in its place.
    fn replace_standby(&mut self, i: usize, options: &[&str]) {
        self.leaders[i].child.kill().unwrap();
        self.leaders[i].child.wait().unwrap();
        let address = self.addresses[i].clone();
        self.leaders[i] = self.coordinator(&format!("leader-{i}"), &address, options);
    }
}

/// X14: standby, leader, workers one by one, then the switch to version 2, while queries run. Every answer is right or
/// says by name that its rows were lost with their leader.
#[test]
fn a_cluster_is_upgraded_while_queries_run() {
    let (lost, _) = upgrade(&["q03", "q06", "q18"]);
    // One leader change can lose the rows of one query at most, and there were two.
    assert!(lost <= 2, "{lost} answers were lost");
}

/// The upgrade; how many answers were lost with their leader, and how many queries ended.
fn upgrade(queries: &[&'static str]) -> (usize, usize) {
    let mut fleet = Fleet::start("1", &[]);
    let answers: Vec<(&str, Vec<String>)> = queries
        .iter()
        .copied()
        .map(|q| (q, fleet.client.submit(q, &tpch(q), true).unwrap()))
        .collect();
    let stop = std::sync::atomic::AtomicBool::new(false);
    let done = std::sync::atomic::AtomicUsize::new(0);
    let (client, both) = (
        fleet.client.clone(),
        &["--wire-version", "2", "--active-version", "1"],
    );
    // At least two queries end between two steps, so each step meets running queries.
    let settle = || {
        let from = done.load(std::sync::atomic::Ordering::Relaxed);
        let end = Instant::now() + wait();
        while done.load(std::sync::atomic::Ordering::Relaxed) < from + 2 {
            assert!(Instant::now() < end, "no query ends");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let lost = std::thread::scope(|scope| {
        let queries = scope.spawn(|| {
            let mut lost = 0;
            for (q, answer) in answers.iter().cycle() {
                if stop.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                match client.submit(q, &tpch(q), false) {
                    Ok(rows) => assert_eq!(rows, *answer, "{q}"),
                    Err(e) => {
                        assert!(e.contains("KRISHIV_RESULT_STREAM_LOST"), "{q}: {e}");
                        lost += 1;
                    }
                }
                done.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            lost
        });
        // The thread stops also when a step fails, else the scope would wait for ever.
        let steps = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            settle();
            fleet.replace_standby(1, both);
            settle();
            fleet.hand_over(0, both);
            settle();
            for i in 0..3 {
                fleet.workers[i].child.kill().unwrap();
                fleet.workers[i] = fleet.worker(i, "2");
                fleet.workers[i].event("registered");
                settle();
            }
            // The switch: a standby that writes version 2, then it leads.
            fleet.replace_standby(0, &version("2"));
            fleet.hand_over(1, &version("2"));
            settle();
        }));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let lost = queries.join().unwrap();
        steps.unwrap();
        lost
    });
    (lost, done.into_inner())
}

/// X12b: a target directory for writes.
struct Target(tempfile::TempDir);

impl Target {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    /// The commits by version.
    fn history(&self) -> Vec<(u64, serde_json::Value)> {
        let mut all = Vec::new();
        for entry in std::fs::read_dir(self.path().join("_commits")).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            // A name that is no number is a commit that never landed; the checks want none.
            let version = name
                .parse()
                .unwrap_or_else(|_| panic!("left behind: {name}"));
            let commit = std::fs::read(entry.path()).unwrap();
            all.push((version, serde_json::from_slice(&commit).unwrap()));
        }
        all.sort_unstable_by_key(|(version, _)| *version);
        all
    }

    /// Commits something else as the next version, as a second writer would.
    fn other_writer(&self, version: u64) {
        let dir = self.path().join("_commits");
        std::fs::create_dir_all(&dir).unwrap();
        let commit = serde_json::json!({ "version": version, "write": format!("other-{version}"), "files": [] });
        std::fs::write(dir.join(format!("{version:020}")), commit.to_string()).unwrap();
    }

    /// The write is in the history once, with these rows, and no file is left that no commit names.
    fn holds(&self, run: &str, version: u64, answer: &[String]) {
        let history = self.history();
        let ours: Vec<_> = history
            .iter()
            .filter(|(_, c)| !c["write"].as_str().unwrap().starts_with("other-"))
            .collect();
        let [(at, commit)] = &ours[..] else {
            panic!("{run}: not one commit: {history:?}");
        };
        assert_eq!(*at, version, "{run}");
        let mut names = Vec::new();
        let mut rows = Vec::new();
        for file in commit["files"].as_array().unwrap() {
            let name = file["name"].as_str().unwrap();
            let text = std::fs::read_to_string(self.path().join("data").join(name)).unwrap();
            assert_eq!(file["bytes"], text.len(), "{run}");
            rows.extend(text.lines().map(str::to_owned));
            names.push(name.to_owned());
        }
        rows.sort_unstable();
        assert_same_rows(run, &rows, answer);
        let files = std::fs::read_dir(self.path().join("data")).unwrap();
        let mut found: Vec<String> = files
            .map(|f| f.unwrap().file_name().into_string().unwrap())
            .collect();
        found.sort_unstable();
        names.sort_unstable();
        assert_eq!(found, names, "{run}: files of no commit");
    }
}

/// The query of the write tests.
const WRITTEN: &str = "q03";

#[test]
fn a_write_commits_the_rows_of_its_query() {
    let mut cluster = Cluster::start(2);
    let target = Target::new();
    let one = cluster.submit(WRITTEN, &tpch(WRITTEN), true).unwrap();
    assert!(!one.is_empty());
    let written = cluster.client.write(WRITTEN, target.path());
    assert_eq!(written, Ok((1, one.len())));
    let done = cluster.leader.event("query_done");
    assert!(done["error"].is_null(), "{done}");
    cluster.leader.event("write_cleaned");
    target.holds("no fault", 1, &one);
    // The workers dropped its outputs like those of any query.
    for worker in &mut cluster.workers {
        worker.event("released");
    }
}

/// Kills the leader of a write at `pause_at`; the standby finishes it, and the client hears of the one commit.
fn write_and_kill(pause_at: &str) {
    let mut pair = Pair::start(pause_at, 2);
    let target = Target::new();
    let one = pair.one_process(WRITTEN);
    let (client, into) = (pair.cluster.client.clone(), target.path().to_owned());
    let written = std::thread::spawn(move || client.write(WRITTEN, &into));
    let paused = pair.cluster.leader.event("paused");
    assert_eq!(paused["at"], pause_at, "the fault did not happen");
    pair.cluster.leader.child.kill().unwrap();
    pair.standby.event("leading");
    assert_eq!(written.join().unwrap(), Ok((1, one.len())), "{pause_at}");
    // Its end is in the log already when the leader died after it.
    if !pause_at.starts_with("ended") {
        let done = pair.standby.event("query_done");
        assert!(done["error"].is_null(), "{pause_at}: {done}");
        pair.standby.event("write_cleaned");
        target.holds(pause_at, 1, &one);
    }
    assert_eq!(target.history().len(), 1, "{pause_at}");
}

#[test]
fn a_leader_that_dies_before_the_intent_leaves_one_commit() {
    write_and_kill("output:2");
}

#[test]
fn a_leader_that_dies_after_the_intent_leaves_one_commit() {
    write_and_kill("intent:1");
}

#[test]
fn a_leader_that_dies_after_the_commit_leaves_one_commit() {
    write_and_kill("after-commit:1");
}

#[test]
fn a_leader_that_dies_after_the_commit_record_leaves_one_commit() {
    write_and_kill("committed:1");
}

#[test]
fn a_leader_that_dies_after_the_end_of_a_write_leaves_its_answer() {
    write_and_kill("ended:1");
}

fn signal(process: &Process, signal: &str) {
    let pid = process.child.id().to_string();
    let sent = Command::new("kill").args([signal, &pid]).status().unwrap();
    assert!(sent.success());
}

#[test]
fn a_leader_that_wakes_before_its_commit_does_not_commit_again() {
    let options = ["--pause-at", "before-commit", "--pause-ms", "1000"];
    let mut pair = Pair::start_with(&options, 2, &[]);
    let target = Target::new();
    let one = pair.one_process(WRITTEN);
    let (client, into) = (pair.cluster.client.clone(), target.path().to_owned());
    let written = std::thread::spawn(move || client.write(WRITTEN, &into));
    pair.cluster.leader.event("paused");
    signal(&pair.cluster.leader, "-STOP");
    pair.standby.event("write_in");
    pair.standby.event("write_cleaned");
    signal(&pair.cluster.leader, "-CONT");
    // It tries, finds the write in, and nobody listens to it any more.
    let found = pair.cluster.leader.event("write_in");
    assert_eq!(found["version"], 1);
    // The client is still tied to the old leader's connection until it wakes.
    assert_eq!(written.join().unwrap(), Ok((1, one.len())));
    target.holds("a leader that woke", 1, &one);
}

#[test]
fn a_write_goes_in_after_that_of_another_writer() {
    let options = ["--pause-at", "before-commit", "--pause-ms", "1000"];
    let mut pair = Pair::start_with(&options, 2, &[]);
    let target = Target::new();
    let one = pair.one_process(WRITTEN);
    let (client, into) = (pair.cluster.client.clone(), target.path().to_owned());
    let written = std::thread::spawn(move || client.write(WRITTEN, &into));
    pair.cluster.leader.event("paused");
    target.other_writer(1);
    pair.cluster.leader.event("commit_conflict");
    assert_eq!(written.join().unwrap(), Ok((2, one.len())));
    pair.cluster.leader.event("write_cleaned");
    target.holds("a second writer", 2, &one);
}

#[test]
fn a_write_whose_history_is_gone_ends_with_an_error_and_keeps_its_files() {
    let mut pair = Pair::start("intent:1", 2);
    let target = Target::new();
    let (client, into) = (pair.cluster.client.clone(), target.path().to_owned());
    let written = std::thread::spawn(move || client.write(WRITTEN, &into));
    pair.cluster.leader.event("paused");
    // Version 1 may have been this write, for all the next leader knows.
    target.other_writer(2);
    pair.cluster.leader.child.kill().unwrap();
    pair.standby.event("leading");
    let error = written.join().unwrap().unwrap_err();
    assert!(error.contains("KRISHIV_COMMIT_STATE_UNKNOWN"), "{error}");
    let history = target.history();
    assert_eq!(history.len(), 1, "nothing was committed: {history:?}");
    let files = std::fs::read_dir(target.path().join("data")).unwrap();
    assert_eq!(files.count(), 1);
}

#[test]
fn a_store_that_went_back_to_an_older_state_does_not_commit_again() {
    let options = ["--pause-at", "before-commit", "--pause-ms", "1500"];
    let mut pair = Pair::start_with(&options, 2, &[]);
    let target = Target::new();
    let one = pair.one_process(WRITTEN);
    let (client, into) = (pair.cluster.client.clone(), target.path().to_owned());
    let written = std::thread::spawn(move || client.write(WRITTEN, &into));
    pair.cluster.leader.event("paused");
    // The log with the intent and without the commit.
    let root = pair.cluster.root.path().to_owned();
    std::fs::copy(root.join("store.log"), root.join("older.log")).unwrap();
    assert_eq!(written.join().unwrap(), Ok((1, one.len())));
    pair.cluster.leader.event("write_cleaned");

    let mut store = Command::new(BINARY);
    store
        .args(["store", "--listen", "127.0.0.1:0", "--file"])
        .arg(root.join("older.log"));
    let mut store = Process::start(store);
    let at = store.event("listening")["addr"].clone();
    let options = ["--store", at.as_str().unwrap()];
    let (mut restored, _) = leader(&root, "leader-3", &options);
    let found = restored.event("write_in");
    assert_eq!(found["version"], 1);
    restored.event("write_cleaned");
    target.holds("an older store", 1, &one);
}

/// The workers of the scale runs.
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
