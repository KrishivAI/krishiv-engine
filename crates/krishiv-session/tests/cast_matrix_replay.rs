// SPDX-License-Identifier: Apache-2.0
//! Replays every case of the recorded Spark 4.2.0 cast matrix
//! (`tests/fixtures/spark-4.2.0/cast-matrix.json`, written by
//! `tests/scripts/gen_cast_matrix.py`) through the engine: analysis verdicts, values,
//! and errors (class, SQLSTATE, parameters). The fixture names typed source values by
//! label; `cast-matrix-sources.json` maps those labels to the SQL Spark ran.
//! The queries are built exactly as the generator builds them.
//!
//! `cast-matrix-known-differences.txt` names the cases that still differ. The list only
//! shrinks: a new difference fails, and so does a listed case that agrees again.
//! `KRISHIV_CAST_MATRIX_REPORT=<path>` writes every difference with both results.
#![cfg(test)]

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::{Value, json};

/// Columns per query, as the generator batches them.
const BATCH: usize = 120;

const KNOWN: &str = "cast-matrix-known-differences.txt";

fn fixture_path(name: &str) -> String {
    format!(
        "{}/../../tests/fixtures/spark-4.2.0/{name}",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn fixture(name: &str) -> Value {
    let path = fixture_path(name);
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}"))
}

fn str_of<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or_else(|| panic!("{key}: {v}"))
}

pub(super) fn session(mode: &str, tz: &str, extra: Option<&Value>) -> Result<Session, String> {
    let s = Session::new().unwrap_or_else(|e| panic!("{e}"));
    let ansi = if mode == "ansi_off" { "false" } else { "true" };
    let mut conf = vec![
        ("spark.sql.ansi.enabled".to_owned(), ansi.to_owned()),
        ("spark.sql.session.timeZone".to_owned(), tz.to_owned()),
    ];
    if let Some(extra) = extra.and_then(Value::as_object) {
        for (k, v) in extra {
            conf.push((k.clone(), v.as_str().unwrap_or_default().to_owned()));
        }
    }
    for (k, v) in conf {
        s.conf()
            .set(&k, &v)
            .map_err(|e| format!("conf|{k}={v}|{e}"))?;
    }
    Ok(s)
}

fn cast_of(mode: &str, expr: &str, tgt: &str) -> String {
    let f = if mode == "try_cast" {
        "TRY_CAST"
    } else {
        "CAST"
    };
    format!("{f}({expr} AS {tgt})")
}

pub(super) fn render(mode: &str, expr: &str, src: &str, tgt: &str) -> String {
    let inner = cast_of(mode, expr, tgt);
    if tgt == "binary" {
        format!("hex({inner})")
    } else if format!("{src} {tgt}").contains("binary") {
        format!("hex(CAST(CAST({inner} AS STRING) AS BINARY))")
    } else {
        format!("CAST({inner} AS STRING)")
    }
}

/// The first row's string columns, or the error in the fixture's shape.
pub(super) fn first_row(s: &Session, sql: &str) -> Result<Vec<Value>, Value> {
    let run = || -> Result<Vec<Value>, Value> {
        let error = |e: krishiv_common::error::KrishivError| {
            let params: BTreeMap<_, _> = e.message_parameters().iter().cloned().collect();
            json!({
                "class": e.error_class().name(),
                "sqlstate": e.sql_state(),
                "params": params,
            })
        };
        let df = block_on(s.sql(sql)).map_err(error)?;
        let batches = block_on(df.collect()).map_err(error)?;
        let batch = batches
            .iter()
            .find(|b| b.num_rows() > 0)
            .ok_or_else(|| json!({"class": "no rows"}))?;
        batch
            .columns()
            .iter()
            .map(|c| {
                if c.is_null(0) {
                    Ok(Value::Null)
                } else if let Some(a) = c.as_string_view_opt() {
                    Ok(json!(a.value(0)))
                } else if let Some(a) = c.as_string_opt::<i32>() {
                    Ok(json!(a.value(0)))
                } else {
                    Err(json!({"class": format!("a {} column", c.data_type())}))
                }
            })
            .collect()
    };
    catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|_| Err(json!({"class": "PANIC"})))
}

/// Whether the engine's error is the recorded one: class, SQLSTATE and parameters.
pub(super) fn same_error(want: &Value, got: &Value) -> bool {
    // Spark lets a Java exception with no error class through (a long overflow):
    // any error of the engine's, short of a panic, stands for it.
    if want["class"].is_null() {
        return got["class"].as_str().is_some_and(|c| c != "PANIC");
    }
    want["class"] == got["class"]
        && want["sqlstate"] == got["sqlstate"]
        && (want["params"] == got["params"]
            || want["params"].is_null() && got["params"] == json!({}))
}

/// Runs one (mode, zone, source, target) group, bisecting a batch that raises, and
/// reports each case that differs from its recorded result.
fn check(
    s: &Session,
    mode: &str,
    src: &str,
    tgt: &str,
    cases: &[(&str, String, &Value)],
    report: &mut dyn FnMut(&str, &Value, &Value),
) {
    let columns: Vec<_> = cases
        .iter()
        .enumerate()
        .map(|(i, (_, expr, _))| format!("{} AS c{i}", render(mode, expr, src, tgt)))
        .collect();
    match first_row(s, &format!("SELECT {}", columns.join(", "))) {
        Ok(row) => {
            for ((label, _, want), got) in cases.iter().zip(row) {
                let recorded = want.get("v").or_else(|| want.get("hex"));
                if recorded != Some(&got) {
                    report(label, want, &json!({"v": got}));
                }
            }
        }
        Err(got) if cases.len() == 1 => {
            let (label, _, want) = cases[0];
            if !same_error(&want["error"], &got) {
                report(label, want, &json!({"error": got}));
            }
        }
        Err(_) => {
            let (a, b) = cases.split_at(cases.len() / 2);
            check(s, mode, src, tgt, a, report);
            check(s, mode, src, tgt, b, report);
        }
    }
}

/// One (flag, mode, zone, source, target) group in its own session.
fn run_group(
    flags: &Value,
    [flag, mode, tz, src, tgt]: &[&str; 5],
    cases: &[(&str, String, &Value)],
    wrong: &mut Vec<String>,
) {
    let s = match session(mode, tz, flags.get(*flag)) {
        Ok(s) => s,
        Err(e) => return wrong.push(format!("value{flag}|{mode}|{src}|{tgt}|{tz}|*|{e}")),
    };
    for chunk in cases.chunks(BATCH) {
        check(&s, mode, src, tgt, chunk, &mut |label, want, got| {
            let want = want.get("error").map_or_else(
                || json!({"v": want.get("v").or_else(|| want.get("hex"))}),
                |e| json!({"error": e}),
            );
            wrong.push(format!(
                "value{flag}|{mode}|{src}|{tgt}|{tz}|{label}|want {want}|got {got}"
            ));
        });
    }
}

#[test]
fn every_recorded_cast_agrees() {
    let doc = fixture("cast-matrix.json");
    let exprs = fixture("cast-matrix-sources.json");
    let expr_of = |src: &str, label: &str| exprs[src][label].as_str().unwrap_or(label).to_owned();
    let mut wrong = Vec::new();
    let mut ran = 0_usize;

    // Analysis verdicts: the result type, or the analysis error.
    for (mode, pairs) in doc["analysis"].as_object().expect("analysis") {
        let s = session(mode, "UTC", None).unwrap_or_else(|e| panic!("{e}"));
        for (pair, want) in pairs.as_object().expect("pairs") {
            let (src, tgt) = pair.split_once(" -> ").expect("pair");
            let source = if src == "void" {
                "NULL".to_owned()
            } else {
                format!("CAST(NULL AS {src})")
            };
            let got = first_row(
                &s,
                &format!("SELECT typeof({})", cast_of(mode, &source, tgt)),
            );
            let ok = match &got {
                Ok(row) => want["ok"] == row[0],
                Err(e) => same_error(&want["error"], e),
            };
            ran += 1;
            if !ok {
                wrong.push(format!(
                    "analysis|{mode}|{src}|{tgt}|want {want}|got {got:?}"
                ));
            }
        }
    }

    // Value cases and legacy-flag cases, grouped as the generator ran them.
    let mut groups: BTreeMap<[&str; 5], Vec<(&str, String, &Value)>> = BTreeMap::new();
    for c in doc["cases"].as_array().expect("cases") {
        let (src, tgt) = (str_of(c, "src"), str_of(c, "tgt"));
        let (label, tz) = (str_of(c, "value"), str_of(c, "tz"));
        for mode in ["ansi_on", "ansi_off", "try_cast"] {
            if let Some(want) = c.get(mode) {
                groups.entry(["", mode, tz, src, tgt]).or_default().push((
                    label,
                    expr_of(src, label),
                    want,
                ));
            }
        }
    }
    for c in doc["flag_cases"].as_array().expect("flag cases") {
        let (src, label) = (str_of(c, "src"), str_of(c, "value"));
        let key = [
            str_of(c, "flag"),
            str_of(c, "mode"),
            str_of(c, "tz"),
            src,
            str_of(c, "tgt"),
        ];
        groups
            .entry(key)
            .or_default()
            .push((label, expr_of(src, label), c));
    }
    let groups: Vec<_> = groups.into_iter().collect();
    let next = AtomicUsize::new(0);
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get().min(8));
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut wrong = Vec::new();
                    while let Some((key, cases)) = groups.get(next.fetch_add(1, Relaxed)) {
                        run_group(&doc["flags"], key, cases, &mut wrong);
                    }
                    wrong
                })
            })
            .collect();
        for h in handles {
            wrong.extend(h.join().expect("worker"));
        }
    });
    ran += groups.iter().map(|(_, c)| c.len()).sum::<usize>();
    wrong.sort();

    if let Ok(path) = std::env::var("KRISHIV_CAST_MATRIX_REPORT") {
        std::fs::write(&path, wrong.join("\n")).unwrap_or_else(|e| panic!("{path}: {e}"));
    }
    assert!(ran > 73_000, "only {ran} cases ran");
    let known =
        std::fs::read_to_string(fixture_path(KNOWN)).unwrap_or_else(|e| panic!("{KNOWN}: {e}"));
    let known: BTreeSet<&str> = known.lines().collect();
    let found: BTreeSet<&str> = wrong.iter().map(|l| case_of(l)).collect();
    let new: Vec<_> = wrong
        .iter()
        .filter(|l| !known.contains(case_of(l)))
        .take(40)
        .collect();
    assert!(new.is_empty(), "new differences from Spark: {new:#?}");
    let fixed: Vec<_> = known.difference(&found).collect();
    assert!(
        fixed.is_empty(),
        "these agree with Spark now; delete them from {KNOWN}: {fixed:#?}"
    );
}

/// The case a difference line is about: the line without what was expected and got.
fn case_of(line: &str) -> &str {
    let end = line
        .find("|want ")
        .or_else(|| line.find("|conf|").map(|i| i + "|conf".len()));
    end.map_or(line, |i| &line[..i])
}
