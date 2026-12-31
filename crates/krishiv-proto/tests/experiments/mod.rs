// SPDX-License-Identifier: Apache-2.0

//! The runs on larger data: PRE-5 step 4 and the experiments X4, X8, X12b, X14 and E14. All are ignored by default;
//! `experiment.sh NAME` runs one of them. `EXPERIMENTS.md` has the pass line of each, written before its first run.
//!
//! An experiment writes `<KRISHIV_PROTO_RESULTS>/<name>.json`, one line per check, also when it panics. A run whose
//! fault did not happen is `invalid`, not passed.

use std::io::Write as _;

use super::*;

mod e14;

const WORKERS: usize = 4;

/// Repetitions of each timed arm.
fn repeats() -> usize {
    std::env::var("KRISHIV_PROTO_TEST_REPEATS").map_or(3, |n| n.parse().unwrap())
}

/// The checks and measurements of one experiment.
struct Run {
    name: &'static str,
    checks: Vec<serde_json::Value>,
    measured: Vec<serde_json::Value>,
    failed: bool,
    invalid: bool,
    ended: bool,
}

impl Run {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            checks: Vec::new(),
            measured: Vec::new(),
            failed: false,
            invalid: false,
            ended: false,
        }
    }

    fn check(&mut self, what: &str, pass: bool, detail: impl Into<serde_json::Value>) {
        let detail = detail.into();
        self.failed |= !pass;
        self.checks
            .push(serde_json::json!({ "check": what, "pass": pass, "detail": detail }));
    }

    /// The fault of an arm was seen, else the run proves nothing.
    fn happened(&mut self, what: &str, seen: bool, detail: impl Into<serde_json::Value>) {
        let detail = detail.into();
        self.invalid |= !seen;
        self.checks
            .push(serde_json::json!({ "check": what, "happened": seen, "detail": detail }));
    }

    fn rows(&mut self, what: &str, got: &Result<Vec<String>, String>, want: &[String]) {
        let detail = match got {
            Ok(rows) => serde_json::json!({ "rows": rows.len(), "expected": want.len() }),
            Err(e) => serde_json::json!({ "error": e }),
        };
        self.check(what, got.as_deref() == Ok(want), detail);
    }

    fn measured(&mut self, line: serde_json::Value) {
        self.measured.push(line);
    }

    fn outcome(&self) -> &'static str {
        match (self.failed || !self.ended, self.invalid) {
            (true, _) => "failed",
            (false, true) => "invalid",
            (false, false) => "passed",
        }
    }

    /// Fails the test unless every check passed and every fault happened.
    fn end(mut self) {
        self.ended = true;
        assert_eq!(self.outcome(), "passed", "{:#?}", self.checks);
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        let Some(dir) = std::env::var_os("KRISHIV_PROTO_RESULTS") else {
            return;
        };
        let result = serde_json::json!({
            "experiment": self.name,
            "outcome": self.outcome(),
            "ended": self.ended,
            "checks": self.checks,
            "measured": self.measured,
        });
        let path = PathBuf::from(dir).join(format!("{}.json", self.name));
        // A panic here would hide the one that ended the run.
        if let Err(e) = std::fs::write(&path, format!("{result:#}\n")) {
            let _ = writeln!(std::io::stderr(), "{}: {e}", path.display());
        }
    }
}

fn count(process: &Process, name: &str) -> usize {
    process.seen.iter().filter(|e| e["event"] == name).count()
}

/// The answer of one process, which must have rows: two empty answers would prove nothing.
fn answer(client: &Client, name: &str) -> (Vec<String>, Duration) {
    let start = Instant::now();
    let rows = client.submit(name, &tpch(name), true).unwrap();
    assert!(!rows.is_empty(), "{name} has no rows on this data");
    (rows, start.elapsed())
}

fn median(mut seconds: Vec<f64>) -> f64 {
    seconds.sort_unstable_by(f64::total_cmp);
    seconds[seconds.len() / 2]
}

/// Runs a query, checks its rows and returns the seconds that the leader measured.
fn timed(run: &mut Run, arm: &str, cluster: &mut Cluster, name: &str, want: &[String]) -> f64 {
    let rows = cluster.submit(name, &tpch(name), false);
    run.rows(&format!("{arm}, {name}: rows"), &rows, want);
    let done = cluster.leader.event("query_done");
    let seconds = done["seconds"].as_f64().unwrap_or(f64::INFINITY);
    run.measured(serde_json::json!({
        "arm": arm,
        "query": name,
        "seconds": seconds,
        "tasks": done["tasks"],
        "bytes_read": done["bytes_read"],
        "error": done["error"],
    }));
    seconds
}

/// PRE-5 step 4.
#[test]
#[ignore = "larger data: experiment.sh scale"]
fn exp_scale() {
    let mut run = Run::new("scale");
    let mut cluster = Cluster::start(WORKERS);
    let mut last = Vec::new();
    for name in ["q01", "q03", "q18"] {
        let (one, seconds) = answer(&cluster.client, name);
        run.measured(serde_json::json!({
            "arm": "one process, with its start", "query": name, "seconds": seconds.as_secs_f64(),
        }));
        timed(&mut run, "four workers", &mut cluster, name, &one);
        last = one;
    }
    drop(cluster);

    let mut cluster = Cluster::start_with(WORKERS, &["--die-holding-outputs"]);
    timed(&mut run, "a worker dies", &mut cluster, "q18", &last);
    let lost = count(&cluster.leader, "worker_lost");
    run.happened("a worker was lost", lost == 1, lost);
    drop(cluster);

    let mut pair = Pair::start("output:2", WORKERS);
    let rows = pair.submit_and_kill("q18");
    run.rows("the leader dies, q18: rows", &rows, &last);
    pair.standby.event("query_resumed");
    run.happened("the standby went on", true, serde_json::Value::Null);
    run.end();
}

/// X4: one of four workers is slow in its tasks and in what it serves.
#[test]
#[ignore = "larger data: experiment.sh x4"]
fn exp_x4_slow_worker() {
    let mut run = Run::new("x4");
    let slowness = std::env::var("KRISHIV_PROTO_TEST_SLOW").unwrap_or_else(|_| "4:0:100".into());
    let slow = ["--slow", &slowness];
    let all = ["--slow-worker", "exclude,duplicate,rerun"];
    let arms: [(&str, &[&str], &[&str]); 4] = [
        ("healthy", &[], &[]),
        ("healthy, answers on", &all, &[]),
        ("slow, no answer", &[], &slow),
        ("slow, answers on", &all, &slow),
    ];
    let queries = ["q01", "q03", "q18"];
    let mut answers = Vec::new();
    let mut seconds = vec![[const { Vec::new() }; 4]; queries.len()];
    let mut found = 0;
    for _ in 0..repeats() {
        // The arms take turns, so a change of the machine meets all of them.
        for (a, (arm, leader_options, worker_options)) in arms.iter().enumerate() {
            let root = tempfile::tempdir().unwrap();
            let (leader, address) = leader(root.path(), "leader", leader_options);
            let mut cluster =
                Cluster::with_leader(root, leader, address, WORKERS, worker_options, &[]);
            if answers.is_empty() {
                answers = queries.map(|q| answer(&cluster.client, q).0).to_vec();
            }
            for (q, name) in queries.iter().enumerate() {
                let took = timed(&mut run, arm, &mut cluster, name, &answers[q]);
                seconds[q][a].push(took);
            }
            if a == 3 {
                found += usize::from(count(&cluster.leader, "worker_slow") > 0);
            }
        }
    }
    run.check(
        "the leader found the slow worker in every repetition",
        found == repeats(),
        found,
    );
    let mut hurt = false;
    for (name, seconds) in queries.iter().zip(seconds) {
        let [healthy, on, slow, answered] = seconds.map(median);
        let ratios = serde_json::json!({
            "healthy_seconds": healthy,
            "answers_on": on / healthy,
            "slow_no_answer": slow / healthy,
            "slow_answers_on": answered / healthy,
        });
        hurt |= slow / healthy > 1.2;
        run.check(
            &format!("{name}: at most 1.2 times the healthy time"),
            answered / healthy <= 1.2,
            ratios,
        );
    }
    run.happened(
        "without answers the slow worker costs more than the pass line allows",
        hurt,
        serde_json::Value::Null,
    );
    run.end();
}

/// X8: blocking and pipelined exchanges, without a fault and with a worker that dies in a task of a group.
#[test]
#[ignore = "larger data: experiment.sh x8"]
fn exp_x8_exchange_mode() {
    let mut run = Run::new("x8");
    for name in ["q03", "q18"] {
        let mut want = Vec::new();
        let mut fault = String::new();
        for _ in 0..repeats() {
            for pipelined in [true, false] {
                for dies in [false, true] {
                    let arm = format!(
                        "{}{}",
                        if pipelined { "pipelined" } else { "blocking" },
                        if dies { ", a worker dies" } else { "" }
                    );
                    let mut options = MANY_SLOTS.to_vec();
                    if dies {
                        options.extend(["--fault", &fault]);
                    }
                    let root = tempfile::tempdir().unwrap();
                    let mode: &[&str] = if pipelined { &PIPELINED } else { &[] };
                    let (leader, address) = leader(root.path(), "leader", mode);
                    let mut cluster =
                        Cluster::with_leader(root, leader, address, WORKERS, &[], &options);
                    if want.is_empty() {
                        want = answer(&cluster.client, name).0;
                    }
                    timed(&mut run, &arm, &mut cluster, name, &want);
                    let seen = &cluster.leader.seen;
                    let group = seen
                        .iter()
                        .find(|e| e["event"] == "stage_group" && e["pipelined"] == true);
                    if pipelined && !dies {
                        run.happened(
                            &format!("{name}: a group ran"),
                            group.is_some(),
                            group.into_iter().cloned().collect::<serde_json::Value>(),
                        );
                        // The last stage of the group: all its work is lost with the task.
                        if let Some(stage) = group.and_then(|g| g["stages"].as_array()?.last()) {
                            fault = format!("die:{stage}.0");
                        }
                        assert!(!fault.is_empty(), "{name} has no group to break");
                    }
                    if dies {
                        let again: Vec<_> = seen
                            .iter()
                            .filter(|e| {
                                e["event"] == "stage_regroup" || e["event"] == "worker_lost"
                            })
                            .cloned()
                            .collect();
                        run.happened(&format!("{name}, {arm}: seen"), !again.is_empty(), again);
                    }
                }
            }
        }
    }
    run.end();
}

/// X12b: a write whose leader is killed at each point of its commit, on an idle leader and on a loaded one.
#[test]
#[ignore = "larger data: experiment.sh x12b"]
fn exp_x12b_leader_loss() {
    let mut run = Run::new("x12b");
    let points = [
        "output:2",
        "intent:1",
        "before-commit:1",
        "after-commit:1",
        "committed:1",
    ];
    let mut want = Vec::new();
    for loaded in [false, true] {
        for point in points {
            let arm = format!("{point}{}", if loaded { ", loaded" } else { "" });
            let mut pair = Pair::start(point, WORKERS);
            if want.is_empty() {
                want = answer(&pair.cluster.client, WRITTEN).0;
            }
            let target = Target::new();
            let stop = std::sync::atomic::AtomicBool::new(false);
            let (written, resumed) = std::thread::scope(|scope| {
                for i in 0..if loaded { 4 } else { 0 } {
                    let mut client = pair.cluster.client.clone();
                    client.root = client.root.join(format!("load-{i}"));
                    std::fs::create_dir_all(&client.root).unwrap();
                    // The tables of all clients are shared with the leader's.
                    std::os::unix::fs::symlink(
                        pair.cluster.root.path().join("shared"),
                        client.root.join("shared"),
                    )
                    .unwrap();
                    let stop = &stop;
                    scope.spawn(move || {
                        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                            // An answer may be lost with its leader; the write is what is checked.
                            let _ = client.submit("q06", &tpch("q06"), false);
                        }
                    });
                }
                let (client, into) = (pair.cluster.client.clone(), target.path().to_owned());
                let write = scope.spawn(move || client.write(WRITTEN, &into));
                // The threads of the load must end also when a step fails, else the scope waits for ever.
                let resumed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let paused = pair.cluster.leader.event("paused");
                    pair.cluster.leader.child.kill().unwrap();
                    let killed = Instant::now();
                    pair.standby.event("leading");
                    let leading = killed.elapsed();
                    let next = if point.starts_with("output") {
                        "query_resumed"
                    } else {
                        "write_cleaned"
                    };
                    pair.standby.event(next);
                    (paused["at"] == point, leading, killed.elapsed())
                }));
                let written = write.join().unwrap();
                stop.store(true, std::sync::atomic::Ordering::Relaxed);
                (written, resumed.unwrap())
            });
            let (happened, leading, resumed) = resumed;
            run.happened(&format!("{arm}: killed at its point"), happened, point);
            run.check(
                &format!("{arm}: the client hears of its one commit"),
                written == Ok((1, want.len())),
                format!("{written:?}"),
            );
            if point.starts_with("output") {
                pair.standby.event("write_cleaned");
            }
            // Panics on a double commit, wrong rows or files that were left.
            target.holds(&arm, 1, &want);
            run.check(
                &format!("{arm}: goes on within 10 s of the kill"),
                resumed < Duration::from_secs(10),
                serde_json::json!({
                    "leading_seconds": leading.as_secs_f64(),
                    "resumed_seconds": resumed.as_secs_f64(),
                }),
            );
        }
    }
    run.end();
}

/// X14: an upgrade from version 1 to 2, process by process, while queries run.
#[test]
#[ignore = "larger data: experiment.sh x14"]
fn exp_x14_mixed_versions() {
    let mut run = Run::new("x14");
    // Panics on a wrong row, on an error other than the named one and on a query that does not end in time.
    let (lost, ended) = upgrade(&["q01", "q03", "q18"]);
    run.happened("queries ended between all steps", ended >= 14, ended);
    run.check(
        "at most one answer lost per change of the leader",
        lost <= 2,
        lost,
    );
    run.end();
}
