// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask sim`: runs the simulated cluster (`krishiv-sim`) over many
//! seeds, each in a process of its own, and checks that a seed repeats its
//! run.
//!
//! It builds the program with `--cfg tokio_unstable` (tokio then takes its
//! own random choices from the seed), runs the seeds, runs some of them and
//! every failed one again, and compares the digests. A run that takes longer
//! than two minutes of real time is stopped and counts as failed. Every
//! failure is printed with the command that repeats it and leaves a folder.

#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// The usage line.
const USAGE: &str = "usage: cargo xtask sim [--scenario NAME] [--seeds N] [--from N] [--seed N] \
                     [--case FILE] [--break skip_frame|repeat_frame] [--twice N] [--jobs N] \
                     [--max-errors PCT] [--shrink STEPS] [--debug] [--out DIR]";

/// The real time one run may take.
const REAL_LIMIT: Duration = Duration::from_secs(120);

/// The real time that making one failure smaller may take.
const SHRINK_LIMIT: Duration = Duration::from_secs(3600);

/// The parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimArgs {
    /// `--scenario NAME`.
    pub scenario: String,
    /// `--from N`: the first seed (`--seed N` is `--from N --seeds 1`).
    pub from: u64,
    /// `--seeds N`: how many.
    pub seeds: u64,
    /// `--case FILE`: this case instead of seeds.
    pub case: Option<String>,
    /// `--break KIND`: plants a break the checks must find.
    pub broken: Option<String>,
    /// `--twice N`: how many of the seeds run a second time.
    pub twice: u64,
    /// `--jobs N`: runs at the same time.
    pub jobs: usize,
    /// `--max-errors PCT`: the largest share of queries that may fail.
    pub max_errors: Option<u64>,
    /// `--shrink STEPS`: makes each failure smaller, in at most this many runs.
    pub shrink: Option<u64>,
    /// `--debug`: the unoptimized build.
    pub debug: bool,
    /// `--out DIR`: where failures leave their folders.
    pub out: PathBuf,
}

/// Parses the command line.
///
/// # Errors
/// A usage error.
pub fn parse_args(flags: &[&str]) -> Result<SimArgs, String> {
    let mut args = SimArgs {
        scenario: "tpch".to_owned(),
        from: 1,
        seeds: 20,
        case: None,
        broken: None,
        twice: 3,
        jobs: 1,
        max_errors: None,
        shrink: None,
        debug: false,
        out: PathBuf::from("target/sim"),
    };
    let mut it = flags.iter();
    while let Some(flag) = it.next() {
        if *flag == "--debug" {
            args.debug = true;
            continue;
        }
        let value = *it
            .next()
            .ok_or_else(|| format!("{flag} needs a value; {USAGE}"))?;
        let number = || {
            value
                .parse::<u64>()
                .map_err(|_| format!("{flag} expects a number, got {value:?}"))
        };
        match *flag {
            "--scenario" => args.scenario = value.to_owned(),
            "--seeds" => args.seeds = number()?,
            "--from" => args.from = number()?,
            "--seed" => (args.from, args.seeds) = (number()?, 1),
            "--case" => args.case = Some(value.to_owned()),
            "--break" => args.broken = Some(value.to_owned()),
            "--twice" => args.twice = number()?,
            "--jobs" => args.jobs = usize::try_from(number()?.max(1)).unwrap_or(1),
            "--max-errors" => args.max_errors = Some(number()?),
            "--shrink" => args.shrink = Some(number()?),
            "--out" => args.out = PathBuf::from(value),
            _ => return Err(format!("unknown flag {flag:?}; {USAGE}")),
        }
    }
    if args.seeds == 0 {
        return Err("--seeds expects at least 1".to_owned());
    }
    Ok(args)
}

/// One process to run: a seed, or the case file.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Job {
    seed: Option<u64>,
}

impl SimArgs {
    fn jobs(&self) -> Vec<Job> {
        if self.case.is_some() {
            return vec![Job { seed: None }];
        }
        (self.from..self.from.saturating_add(self.seeds))
            .map(|seed| Job { seed: Some(seed) })
            .collect()
    }

    /// The program's arguments for `job`.
    fn program_args(&self, job: &Job, out: &Path) -> Vec<String> {
        let mut args = match (job.seed, &self.case) {
            (None, Some(file)) => vec!["--case".to_owned(), file.clone()],
            (seed, _) => vec![
                "--scenario".to_owned(),
                self.scenario.clone(),
                "--seed".to_owned(),
                seed.unwrap_or(self.from).to_string(),
            ],
        };
        if let Some(kind) = &self.broken {
            args.extend(["--break".to_owned(), kind.clone()]);
        }
        args.extend(["--out".to_owned(), out.display().to_string()]);
        args
    }

    /// The command that repeats `job`.
    fn repeat_command(&self, job: &Job) -> String {
        let what = match (job.seed, &self.case) {
            (None, Some(file)) => format!("--case {file}"),
            (seed, _) => format!(
                "--scenario {} --seed {}",
                self.scenario,
                seed.unwrap_or(self.from)
            ),
        };
        let broken = self.broken.iter().map(|b| format!(" --break {b}"));
        let debug = if self.debug { " --debug" } else { "" };
        format!(
            "cargo xtask sim {what}{}{debug}",
            broken.collect::<String>()
        )
    }
}

/// What one process said.
#[derive(Debug, Clone, Default)]
struct Verdict {
    /// The check that failed and what it saw.
    failure: Option<(String, String)>,
    digest: String,
    queries: u64,
    errors: u64,
    applied: u64,
    /// The case's queries per way of comparing their rows.
    classes: BTreeMap<String, u64>,
    /// The exchanges of each of them.
    exchanges: Vec<u64>,
    wall: Duration,
}

impl Verdict {
    fn failed(check: &str, message: String) -> Self {
        Self {
            failure: Some((check.to_owned(), message)),
            ..Self::default()
        }
    }
}

/// Reads the program's JSON line.
fn read_verdict(line: &str) -> Result<Verdict, String> {
    let v: serde_json::Value = serde_json::from_str(line).map_err(|e| e.to_string())?;
    let number = |name: &str| {
        v.get(name)
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| format!("no number {name:?} in {line}"))
    };
    let text = |v: &serde_json::Value, name: &str| {
        let text = v.get(name).and_then(serde_json::Value::as_str);
        text.map(str::to_owned)
            .ok_or_else(|| format!("no text {name:?} in {line}"))
    };
    let failure = match v.get("failure") {
        None | Some(serde_json::Value::Null) => None,
        Some(f) => Some((text(f, "check")?, text(f, "message")?)),
    };
    if v.get("ok").and_then(serde_json::Value::as_bool) != Some(failure.is_none()) {
        return Err(format!("\"ok\" and \"failure\" disagree in {line}"));
    }
    Ok(Verdict {
        failure,
        digest: text(&v, "digest")?,
        queries: number("queries")?,
        errors: number("errors")?,
        applied: number("applied")?,
        classes: serde_json::from_value(v["classes"].clone()).unwrap_or_default(),
        exchanges: serde_json::from_value(v["exchanges"].clone()).unwrap_or_default(),
        wall: Duration::ZERO,
    })
}

/// Runs the program once, for at most `limit`. Its standard error is
/// returned too.
fn run_once(program: &Path, args: &[String], limit: Duration) -> (Verdict, String) {
    let started = Instant::now();
    let spawned = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn();
    let mut child = match spawned {
        Ok(child) => child,
        Err(e) => {
            let e = format!("{}: {e}", program.display());
            return (Verdict::failed("program", e), String::new());
        }
    };
    // Both are read while it runs, so a full pipe does not stop it.
    let reader = |pipe: Option<Box<dyn std::io::Read + Send>>| {
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut bytes);
            }
            String::from_utf8_lossy(&bytes).into_owned()
        })
    };
    let out = reader(child.stdout.take().map(|p| Box::new(p) as _));
    let err = reader(child.stderr.take().map(|p| Box::new(p) as _));
    let status = loop {
        match child.try_wait() {
            Ok(None) if started.elapsed() > limit => {
                let _ = child.kill();
                let _ = child.wait();
                break Err(format!("no end after {} s of real time", limit.as_secs()));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Ok(Some(status)) => break Ok(status),
            Err(e) => break Err(e.to_string()),
        }
    };
    let (out, err) = (
        out.join().unwrap_or_default(),
        err.join().unwrap_or_default(),
    );
    let mut verdict = match status {
        Err(e) => Verdict::failed("time", e),
        Ok(status) => match out.lines().last().map(read_verdict) {
            Some(Ok(v)) if status.code() == Some(i32::from(v.failure.is_some())) => v,
            _ => Verdict::failed(
                "program",
                format!("{status}: {}", err.lines().last().unwrap_or("no output")),
            ),
        },
    };
    verdict.wall = started.elapsed();
    (verdict, err)
}

/// Runs `job`, and again when it failed or `twice`: another digest for the
/// same case is a failure of its own.
fn check(program: &Path, args: &SimArgs, job: &Job, twice: bool, out: &Path) -> (Verdict, String) {
    let program_args = args.program_args(job, out);
    let (mut first, err) = run_once(program, &program_args, REAL_LIMIT);
    let ran = first.failure.as_ref().is_none_or(|(c, _)| c != "time");
    if ran && (twice || first.failure.is_some()) {
        let again = args.program_args(job, &out.join("again"));
        let (second, _) = run_once(program, &again, REAL_LIMIT);
        if second.digest != first.digest {
            let was = first.failure.map_or_else(String::new, |(c, m)| {
                format!("; the first run failed {c}: {m}")
            });
            let message = format!("digest {}, then {}{was}", first.digest, second.digest);
            first.failure = Some(("not repeatable".to_owned(), message));
        }
    }
    (first, err)
}

/// The build's cargo arguments.
fn build_args(debug: bool) -> Vec<&'static str> {
    let mut args = vec![
        "build",
        "-p",
        "krishiv-sim",
        "--bin",
        "krishiv-sim",
        "--locked",
    ];
    if !debug {
        args.push("--release");
    }
    args.push("--message-format=json-render-diagnostics");
    args
}

/// The path of the program cargo says it built.
fn built_program(messages: &str) -> Option<PathBuf> {
    messages
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter_map(|v| v.get("executable")?.as_str().map(PathBuf::from))
        .next_back()
}

fn build(root: &Path, debug: bool) -> Result<PathBuf, String> {
    // Flags the caller set stay.
    let mut flags = std::env::var("RUSTFLAGS").unwrap_or_default();
    if !flags.contains("tokio_unstable") {
        flags.push_str(" --cfg tokio_unstable");
    }
    let out = Command::new("cargo")
        .args(build_args(debug))
        .current_dir(root)
        .env("RUSTFLAGS", flags.trim())
        .stderr(Stdio::inherit())
        .output()
        .map_err(|e| format!("cargo: {e}"))?;
    if !out.status.success() {
        return Err(format!("the build failed: {}", out.status));
    }
    built_program(&String::from_utf8_lossy(&out.stdout))
        .ok_or_else(|| "cargo named no program".to_owned())
}

/// `cargo xtask sim`.
///
/// # Errors
/// A usage error, a failed build, failed runs, or a larger share of failed
/// queries than `--max-errors`.
pub fn run_sim(root: &Path, flags: &[&str]) -> Result<(), String> {
    let args = parse_args(flags)?;
    let program = build(root, args.debug)?;
    let out = root.join(&args.out);
    let jobs = args.jobs();
    let build_of = build_info(root, &program)?;
    let (next, done) = (AtomicUsize::new(0), Mutex::new(Vec::new()));
    std::thread::scope(|s| {
        for _ in 0..args.jobs.min(jobs.len()) {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(job) = jobs.get(i) else { break };
                    let twice = (i as u64) < args.twice;
                    let (verdict, err) = check(&program, &args, job, twice, &out);
                    println!("{}", describe(&args, job, &verdict));
                    if verdict.failure.is_some() && !err.trim().is_empty() {
                        println!("  {}", err.trim().replace('\n', "\n  "));
                    }
                    if verdict.failure.is_some()
                        && let Err(e) = keep(&out, &args, job, &verdict, &err, &build_of)
                    {
                        println!("  no failure folder: {e}");
                    }
                    if let (Some(steps), Some(_)) = (args.shrink, &verdict.failure) {
                        println!("  {}", shrink(&program, &args, job, steps, &out));
                    }
                    if let Ok(mut done) = done.lock() {
                        done.push(verdict);
                    }
                }
            });
        }
    });
    let done = done.into_inner().map_err(|e| e.to_string())?;
    let (text, ok) = summary(&done, args.max_errors);
    println!("{text}");
    if !ok {
        println!("failures are in {}", out.display());
    }
    if ok {
        Ok(())
    } else {
        Err("simulation failed".to_owned())
    }
}

/// Makes the failed `job` smaller; what to tell about it.
fn shrink(program: &Path, args: &SimArgs, job: &Job, steps: u64, out: &Path) -> String {
    let dir = failure_dir(out, args, job);
    // A run that was stopped leaves its case under this name.
    let stopped = dir.join("running.json");
    let case = if stopped.exists() {
        stopped
    } else {
        dir.join("case.json")
    };
    let words = [
        "--case".to_owned(),
        case.display().to_string(),
        "--shrink".to_owned(),
        steps.to_string(),
        "--out".to_owned(),
        dir.display().to_string(),
    ];
    let small = dir.join("small.json");
    // One of an earlier run is not this one's.
    let _ = std::fs::remove_file(&small);
    // It prints no verdict, only the file it wrote.
    let (verdict, err) = run_once(program, &words, SHRINK_LIMIT);
    if small.exists() {
        let text = err.trim().replace('\n', "\n  ");
        format!(
            "{text}\n  smaller: cargo xtask sim --case {}",
            small.display()
        )
    } else {
        let (_, why) = verdict.failure.unwrap_or_default();
        format!("not made smaller: {why}")
    }
}

/// The commit and the program's digest, for the failure folders.
fn build_info(root: &Path, program: &Path) -> Result<String, String> {
    let git = |args: &[&str]| {
        let out = Command::new("git").args(args).current_dir(root).output();
        out.map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
            .map_err(|e| format!("git: {e}"))
    };
    let changed = if git(&["status", "--porcelain", "-uno"])?.is_empty() {
        ""
    } else {
        " with uncommitted changes"
    };
    // Only a note, so a machine without the tool still runs seeds.
    let digest = Command::new("sha256sum").arg(program).output();
    let digest = digest.map_or_else(
        |_| "unknown".to_owned(),
        |o| {
            let text = String::from_utf8_lossy(&o.stdout).into_owned();
            text.split_whitespace()
                .next()
                .unwrap_or("unknown")
                .to_owned()
        },
    );
    let commit = git(&["rev-parse", "HEAD"])?;
    Ok(format!(
        "commit: {commit}{changed}\nprogram sha256: {digest}"
    ))
}

/// The folder a failed `job` leaves, as the program names it.
fn failure_dir(out: &Path, args: &SimArgs, job: &Job) -> PathBuf {
    match (job.seed, &args.case) {
        (None, Some(file)) => {
            let case = std::fs::read_to_string(file)
                .ok()
                .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
                .unwrap_or_default();
            let scenario = case["scenario"].as_str().unwrap_or("case");
            out.join(format!("{scenario}-{}", case["seed"]))
        }
        (seed, _) => out.join(format!("{}-{}", args.scenario, seed.unwrap_or(args.from))),
    }
}

/// Adds what only this side knows to the failure folder: what the run
/// wrote to standard error, the build, and the command that repeats it.
fn keep(
    out: &Path,
    args: &SimArgs,
    job: &Job,
    verdict: &Verdict,
    err: &str,
    build: &str,
) -> std::io::Result<()> {
    let dir = failure_dir(out, args, job);
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("stderr.txt"), err)?;
    let (check, message) = verdict.failure.clone().unwrap_or_default();
    let repeat = args.repeat_command(job);
    std::fs::write(
        dir.join("README.txt"),
        format!("{check}: {message}\nrepeat: {repeat}\n{build}\n"),
    )
}

fn describe(args: &SimArgs, job: &Job, v: &Verdict) -> String {
    let name = job
        .seed
        .map_or_else(|| "case".to_owned(), |s| format!("seed {s}"));
    let secs = v.wall.as_secs_f64();
    match &v.failure {
        None => format!(
            "{name}: ok, {} of {} queries failed as allowed, {} messages hit, {secs:.1} s",
            v.errors, v.queries, v.applied
        ),
        Some((check, message)) => format!(
            "{name}: FAILED {check}: {message}\n  repeat: {}",
            args.repeat_command(job)
        ),
    }
}

/// The last line, and whether the whole call is a success.
fn summary(done: &[Verdict], max_errors: Option<u64>) -> (String, bool) {
    let failed = done.iter().filter(|v| v.failure.is_some()).count();
    let queries: u64 = done.iter().map(|v| v.queries).sum();
    let errors: u64 = done.iter().map(|v| v.errors).sum();
    let share = (errors * 100).checked_div(queries).unwrap_or(0);
    let too_many = max_errors.is_some_and(|max| errors * 100 > max * queries);
    let mut text = format!(
        "{} runs, {failed} failed; {errors} of {queries} queries under faults ended with an \
         allowed error ({share} %)",
        done.len()
    );
    let mut classes: BTreeMap<&str, u64> = BTreeMap::new();
    for (class, n) in done.iter().flat_map(|v| &v.classes) {
        *classes.entry(class).or_default() += n;
    }
    let plans: Vec<u64> = done.iter().flat_map(|v| v.exchanges.clone()).collect();
    if !plans.is_empty() {
        let classes: Vec<String> = classes.iter().map(|(c, n)| format!("{n} {c}")).collect();
        let several = plans.iter().filter(|n| **n >= 2).count();
        let _ = write!(
            text,
            "; rows compared as: {}; {several} of {} plans have two or more exchanges",
            classes.join(", "),
            plans.len()
        );
    }
    if too_many {
        text.push_str(": more than --max-errors allows");
    }
    (text, failed == 0 && !too_many)
}

#[cfg(test)]
mod tests {
    use super::*;

    const RIGHT: &str = r#"{"scenario":"tpch","seed":1,"ok":true,"failure":null,"digest":"ab","queries":4,"errors":1,"faults":[],"applied":2,"messages":{},"simulated_ms":9}"#;

    fn script(dir: &Path, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt as _;
        let path = dir.join("program");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[test]
    fn the_command_line() {
        let args = parse_args(&["--seed", "7", "--break", "skip_frame", "--debug"]).unwrap();
        assert_eq!((args.from, args.seeds, args.debug), (7, 1, true));
        let jobs = args.jobs();
        assert_eq!(jobs, [Job { seed: Some(7) }]);
        assert_eq!(
            args.repeat_command(&jobs[0]),
            "cargo xtask sim --scenario tpch --seed 7 --break skip_frame --debug"
        );
        let args = parse_args(&["--case", "x.json"]).unwrap();
        let jobs = args.jobs();
        assert_eq!(
            args.repeat_command(&jobs[0]),
            "cargo xtask sim --case x.json"
        );
        assert_eq!(
            args.program_args(&jobs[0], Path::new("o")),
            ["--case", "x.json", "--out", "o"]
        );
        assert_eq!(
            parse_args(&["--from", "3", "--seeds", "4"])
                .unwrap()
                .jobs()
                .len(),
            4
        );
        for bad in [
            &["--seeds", "0"][..],
            &["--seed"],
            &["--seed", "x"],
            &["--what", "1"],
        ] {
            assert!(parse_args(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn verdicts_are_read_and_added_up() {
        let right = read_verdict(RIGHT).unwrap();
        assert_eq!((right.queries, right.errors, right.applied), (4, 1, 2));
        let wrong = RIGHT.replace(
            r#""ok":true,"failure":null"#,
            r#""ok":false,"failure":{"check":"rows","message":"m"}"#,
        );
        let wrong = read_verdict(&wrong).unwrap();
        assert_eq!(wrong.failure, Some(("rows".to_owned(), "m".to_owned())));
        assert!(read_verdict(&RIGHT.replace("true", "false")).is_err());
        assert!(read_verdict("{}").is_err());
        let (text, ok) = summary(&[right.clone(), wrong], None);
        assert!(!ok && text.contains("2 runs, 1 failed; 2 of 8"), "{text}");
        let counted = RIGHT.replace(
            r#""ok":true"#,
            r#""ok":true,"classes":{"fixed":2,"near":1},"exchanges":[0,2,3]"#,
        );
        let counted = read_verdict(&counted).unwrap();
        let (text, _) = summary(&[counted.clone(), counted], None);
        assert!(text.contains("4 fixed, 2 near; 4 of 6 plans"), "{text}");
        assert!(summary(std::slice::from_ref(&right), Some(25)).1);
        assert!(!summary(&[right], Some(24)).1);
    }

    #[test]
    fn the_program_is_the_one_cargo_names() {
        let messages = "{\"reason\":\"compiler-artifact\",\"executable\":null}\n\
                        {\"reason\":\"compiler-artifact\",\"executable\":\"/t/krishiv-sim\"}\n\
                        {\"reason\":\"build-finished\",\"success\":true}\n";
        assert_eq!(built_program(messages), Some("/t/krishiv-sim".into()));
        assert_eq!(built_program(""), None);
    }

    #[test]
    fn a_failure_folder_names_the_build_and_the_repeat_command() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("x.json");
        std::fs::write(&file, r#"{"scenario":"tpch","seed":7}"#).unwrap();
        let by_case = parse_args(&["--case", file.to_str().unwrap()]).unwrap();
        let by_seed = parse_args(&["--seed", "7"]).unwrap();
        for args in [by_case, by_seed] {
            let job = &args.jobs()[0];
            let verdict = Verdict::failed("rows", "m".to_owned());
            keep(dir.path(), &args, job, &verdict, "log", "commit: c").unwrap();
            let text = std::fs::read_to_string(dir.path().join("tpch-7/README.txt")).unwrap();
            assert_eq!(
                text,
                format!("rows: m\nrepeat: {}\ncommit: c\n", args.repeat_command(job))
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn runs_that_do_not_repeat_or_end_are_failures() {
        let dir = tempfile::tempdir().unwrap();
        let args = parse_args(&["--seed", "1"]).unwrap();
        let job = Job { seed: Some(1) };
        let checked = |body: &str| {
            let program = script(dir.path(), body);
            let (v, _) = check(&program, &args, &job, true, dir.path());
            v.failure.map(|(check, _)| check)
        };
        assert_eq!(checked(&format!("echo '{RIGHT}'")), None);
        // A digest of its own per process.
        let digest = RIGHT.replace("\"ab\"", "\"'$$'\"");
        assert_eq!(
            checked(&format!("echo '{digest}'")).as_deref(),
            Some("not repeatable")
        );
        assert_eq!(
            checked("echo broken >&2; exit 2").as_deref(),
            Some("program")
        );
        // Right by its words, wrong by its exit code.
        assert_eq!(
            checked(&format!("echo '{RIGHT}'; exit 1")).as_deref(),
            Some("program")
        );
        let slow = script(dir.path(), "exec sleep 30");
        let (v, _) = run_once(&slow, &[], Duration::from_millis(100));
        assert_eq!(v.failure.unwrap().0, "time");
    }
}
