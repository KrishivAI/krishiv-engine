// SPDX-License-Identifier: Apache-2.0
//! Every recorded function value of each supported Spark version, replayed under its profile (audit SC-07).
//!
//! The nightly `function-matrix-replay` job runs these tests with `--ignored`. A case that differs from Spark
//! and is not on the version's list, `tests/parity/function-matrix/<version>.json`, fails the test; a listed one
//! that now agrees is only reported, because the lists are not refreshed by every PR that improves the engine.
//! Write the lists of a run to a folder with
//! `KRISHIV_FN_REPLAY_OUT=<dir> cargo test --release -p krishiv-testkit --test fn_matrix_replay -- --ignored`
//! and review the difference before copying them over: a new entry needs a reason. Beside each list,
//! `<version>-answers.jsonl` has the statement, Spark's recorded answer and Krishiv's for every difference.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fmt::Write as _;

use krishiv_testkit::expr_diff::{parse_known, ratchet_keys, render_known_keys};
use krishiv_testkit::fn_matrix::FnMatrix;
use krishiv_testkit::fn_replay::{Replay, compare, known_key, known_path};

type R = Result<(), Box<dyn std::error::Error>>;

/// A passing test's output is hidden in CI, so the note goes to the job summary (`$GITHUB_STEP_SUMMARY`, when
/// set) and to stderr for a local run.
#[expect(
    clippy::print_stderr,
    reason = "a local run's note; CI reads the job summary"
)]
fn note(text: &str) {
    use std::io::Write as _;
    eprintln!("{text}");
    if let Ok(path) = std::env::var("GITHUB_STEP_SUMMARY")
        && let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(path)
    {
        let _ = writeln!(f, "{text}");
    }
}

fn first(keys: &[String], n: usize) -> String {
    let mut out = String::new();
    for k in keys.iter().take(n) {
        let _ = write!(out, "\n- `{k}`");
    }
    if keys.len() > n {
        let _ = write!(out, "\n- ... and {} more", keys.len() - n);
    }
    out
}

fn differs_only_as_listed(version: &str) -> R {
    let matrix = FnMatrix::load(
        krishiv_testkit::tests_dir().join(format!("fixtures/spark-{version}/function-matrix")),
    )?;
    let mut replay = Replay::new(version)?;
    let mut found = Vec::new();
    let mut answers = String::new();
    let mut classes: BTreeMap<&str, usize> = BTreeMap::new();
    for case in &matrix.cases {
        let answer = replay
            .answer(case)
            .map_err(|e| format!("{}: {e}", case.id))?;
        if let Some(d) = compare(&case.expected, &answer) {
            *classes.entry(d.key()).or_default() += 1;
            let key = known_key(case, d);
            writeln!(
                answers,
                "{}",
                serde_json::json!({
                    "key": key,
                    "sql": case.sql,
                    "spark": format!("{:?}", case.expected),
                    "krishiv": format!("{answer:?}"),
                })
            )?;
            found.push(key);
        }
    }
    let total = matrix.cases.len();
    note(&format!(
        "Spark {version}: {} of {total} function cases agree; differences: {classes:?}",
        total - found.len()
    ));
    // Written before the comparison, so a failing run leaves its list too.
    if let Some(dir) = std::env::var_os("KRISHIV_FN_REPLAY_OUT") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir)?;
        std::fs::write(
            dir.join(format!("{version}.json")),
            render_known_keys(&found),
        )?;
        std::fs::write(dir.join(format!("{version}-answers.jsonl")), answers)?;
    }
    let path = known_path(version);
    let known = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let ratchet = ratchet_keys(&found, &parse_known(&known)?);
    if !ratchet.fixed.is_empty() {
        note(&format!(
            "Spark {version}: {} listed difference(s) are gone, refresh {}:{}",
            ratchet.fixed.len(),
            path.display(),
            first(&ratchet.fixed, 60)
        ));
    }
    assert!(
        ratchet.new.is_empty(),
        "Spark {version}: {} new difference(s):{}",
        ratchet.new.len(),
        first(&ratchet.new, 200)
    );
    Ok(())
}

#[test]
#[ignore = "minutes long: the nightly function-matrix-replay job runs it with --ignored"]
fn spark_4_3_0_function_values() -> R {
    differs_only_as_listed("4.3.0")
}

#[test]
#[ignore = "minutes long: the nightly function-matrix-replay job runs it with --ignored"]
fn spark_4_2_1_function_values() -> R {
    differs_only_as_listed("4.2.1")
}

#[test]
#[ignore = "minutes long: the nightly function-matrix-replay job runs it with --ignored"]
fn spark_4_1_4_function_values() -> R {
    differs_only_as_listed("4.1.4")
}

#[test]
#[ignore = "minutes long: the nightly function-matrix-replay job runs it with --ignored"]
fn spark_4_0_5_function_values() -> R {
    differs_only_as_listed("4.0.5")
}

#[test]
#[ignore = "minutes long: the nightly function-matrix-replay job runs it with --ignored"]
fn spark_3_5_9_function_values() -> R {
    differs_only_as_listed("3.5.9")
}
