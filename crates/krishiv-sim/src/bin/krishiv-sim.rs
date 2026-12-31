// SPDX-License-Identifier: Apache-2.0
//! Runs one simulated case: `krishiv-sim [--scenario NAME] [--seed N]
//! [--case FILE] [--break skip_frame|repeat_frame] [--out DIR]`. Prints its
//! verdict as one JSON line; a failure also leaves a folder in DIR. Exits
//! with 0 (right), 1 (a check failed) or 2 (it could not run).
//!
//! `krishiv-sim --case FILE --shrink STEPS [--out DIR]` instead looks for a
//! smaller case that fails the same check, each try in a process of its own,
//! and writes it to DIR/small.json.
//!
//! `cargo xtask sim` builds this program as it must be built and runs it
//! once per seed.
#![forbid(unsafe_code)]
#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a command-line program"
)]

use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::time::{Duration, Instant};

use krishiv_sim::messages::Effect;
use krishiv_sim::runner::{self, Case};

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            eprintln!("krishiv-sim: {e}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<bool, String> {
    if !runner::is_repeatable() {
        return Err(
            "built without `--cfg tokio_unstable`, so a seed would not repeat its run; \
                    use `cargo xtask sim`"
                .to_owned(),
        );
    }
    let mut args = std::env::args().skip(1);
    let (mut scenario, mut seed, mut file, mut broken) = ("tpch".to_owned(), 0, None, None);
    let mut out = PathBuf::from("target/sim");
    let mut steps = None;
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--scenario" => scenario = value,
            "--seed" => seed = value.parse().map_err(|e| format!("--seed {value}: {e}"))?,
            "--case" => file = Some(value),
            "--break" => {
                broken = Some(match value.as_str() {
                    "skip_frame" => Effect::SkipFrame,
                    "repeat_frame" => Effect::RepeatFrame,
                    _ => return Err(format!("--break {value}: skip_frame or repeat_frame")),
                });
            }
            "--shrink" => {
                let n: usize = value
                    .parse()
                    .map_err(|e| format!("--shrink {value}: {e}"))?;
                steps = Some(n);
            }
            "--out" => out = PathBuf::from(value),
            _ => return Err(format!("unknown flag {flag}")),
        }
    }
    let mut case = match &file {
        None => Case::draw(&scenario, seed).map_err(|e| e.message().to_string())?,
        Some(path) => {
            let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
            serde_json::from_str(&text).map_err(|e| format!("{path}: {e}"))?
        }
    };
    case.broken = broken.or(case.broken);
    if let Some(steps) = steps {
        return shrink(case, steps, &out);
    }
    let dir = out.join(format!("{}-{}", case.scenario, case.seed));
    // A run that is killed leaves this file.
    let running = write_case(&dir, "running.json", &case)?;
    let outcome = match runner::run(case.clone()) {
        Ok(outcome) => outcome,
        Err(e) => {
            write_case(&dir, "case.json", &case)?;
            let _ = std::fs::remove_file(running);
            return Err(e.message().to_string());
        }
    };
    let _ = std::fs::remove_file(running);
    let report = &outcome.report;
    let line = serde_json::to_string(report).map_err(|e| e.to_string())?;
    if !report.ok {
        let write = || {
            std::fs::create_dir_all(&dir)?;
            for (name, text) in &outcome.files {
                std::fs::write(dir.join(name), text)?;
            }
            Ok::<_, std::io::Error>(())
        };
        write().map_err(|e| format!("{}: {e}", dir.display()))?;
        eprintln!("krishiv-sim: what the run did is in {}", dir.display());
    }
    if report.ok {
        // Stays if it holds an earlier failure.
        let _ = std::fs::remove_dir(&dir);
    }
    println!("{line}");
    Ok(report.ok)
}

/// The real time one try may take.
const TRY_LIMIT: Duration = Duration::from_secs(120);

fn write_case(dir: &Path, name: &str, case: &Case) -> Result<PathBuf, String> {
    let path = dir.join(name);
    let text = serde_json::to_string_pretty(case).map_err(|e| e.to_string())?;
    std::fs::create_dir_all(dir)
        .and_then(|()| std::fs::write(&path, text + "\n"))
        .map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(path)
}

/// Writes the smallest case found that fails as `case` does to
/// `out/small.json`. False if `case` does not fail.
fn shrink(case: Case, steps: usize, out: &Path) -> Result<bool, String> {
    let tries = out.join("tries");
    let Some(check) = failed_check(&case, &tries)? else {
        return Err("the case does not fail".to_owned());
    };
    let mut broken = None;
    let (small, n) = runner::shrink(case, steps, &mut |c| match failed_check(c, &tries) {
        Ok(found) => found.as_ref() == Some(&check),
        Err(e) => {
            broken = Some(e);
            false
        }
    });
    if let Some(e) = broken {
        return Err(e);
    }
    let path = write_case(out, "small.json", &small)?;
    eprintln!(
        "krishiv-sim: {} still fails {check} after {n} tries",
        path.display()
    );
    for q in &small.queries {
        eprintln!("krishiv-sim: {}: {}", q.name, q.sql);
    }
    Ok(true)
}

/// Runs `case` in a process of its own; the check that failed, `program`
/// when it could not run and `time` when it did not end.
fn failed_check(case: &Case, dir: &Path) -> Result<Option<String>, String> {
    let file = write_case(dir, "try.json", case)?;
    let program = std::env::current_exe().map_err(|e| e.to_string())?;
    let mut child = Command::new(program)
        .arg("--case")
        .arg(&file)
        .arg("--out")
        .arg(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;
    let started = Instant::now();
    let status = loop {
        match child.try_wait().map_err(|e| e.to_string())? {
            Some(status) => break status,
            None if started.elapsed() > TRY_LIMIT => {
                let _ = child.kill();
                let _ = child.wait();
                return Ok(Some("time".to_owned()));
            }
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    };
    match status.code() {
        Some(0) => Ok(None),
        Some(1) => {
            let result = dir
                .join(format!("{}-{}", case.scenario, case.seed))
                .join("result.json");
            let text = std::fs::read_to_string(&result)
                .map_err(|e| format!("{}: {e}", result.display()))?;
            let report: serde_json::Value =
                serde_json::from_str(&text).map_err(|e| e.to_string())?;
            Ok(report["failure"]["check"].as_str().map(str::to_owned))
        }
        _ => Ok(Some("program".to_owned())),
    }
}
