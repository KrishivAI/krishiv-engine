// SPDX-License-Identifier: Apache-2.0
//! `krishiv pipeline`: the specification search, the dry run, the full-refresh question and the lifecycle verbs.
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

const LINEITEM: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/tpch/q1-lineitem.parquet"
);

fn krishiv(folder: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_krishiv"))
        .arg("pipeline")
        .args(args)
        .current_dir(folder)
        .stdin(Stdio::null())
        .output()
        .expect("run krishiv")
}

fn out(o: &Output) -> String {
    String::from_utf8(o.stdout.clone()).expect("utf-8")
}
fn err(o: &Output) -> String {
    String::from_utf8(o.stderr.clone()).expect("utf-8")
}

/// A project of two materialized views over a Parquet file, and its `storage` folder.
fn project(dir: &Path) -> (PathBuf, PathBuf) {
    let (folder, storage) = (dir.join("project"), dir.join("storage"));
    std::fs::create_dir_all(folder.join("transformations")).expect("create the project");
    let spec = format!(
        "name: lines\nstorage: file://{}\nlibraries:\n  - glob:\n      include: transformations/**\n",
        storage.display()
    );
    std::fs::write(folder.join("spark-pipeline.yml"), spec).expect("write the specification");
    let sql = format!(
        "CREATE MATERIALIZED VIEW by_flag AS SELECT l_returnflag, count(*) AS n FROM parquet.`{LINEITEM}` \
         GROUP BY l_returnflag;\n\
         CREATE MATERIALIZED VIEW total AS SELECT sum(n) AS n FROM by_flag;\n"
    );
    std::fs::write(folder.join("transformations/lines.sql"), sql).expect("write the definitions");
    (folder, storage)
}

#[test]
fn a_dry_run_finds_the_specification_above_and_writes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (folder, storage) = project(dir.path());
    let o = krishiv(
        &folder.join("transformations"),
        &["run", "-n", "--refresh", "by_flag", "--json"],
    );
    assert!(o.status.success(), "{}", err(&o));
    let answer: serde_json::Value = serde_json::from_str(&out(&o)).expect("JSON");
    assert!(answer["run"].is_null(), "{answer}");
    let members = answer["plan"]["members"].as_array().expect("members");
    let mut marks: Vec<(&str, bool)> = members
        .iter()
        .map(|m| {
            let name = m["name"].as_str().expect("name");
            let last = name.rsplit('.').next().expect("a part");
            (last, m["downstream"].as_bool().expect("downstream"))
        })
        .collect();
    marks.sort_unstable();
    assert_eq!(marks, [("by_flag", false), ("total", true)]);
    assert!(!storage.exists());

    let text = krishiv(&folder, &["run", "--dry-run"]);
    assert!(text.status.success(), "{}", err(&text));
    assert!(
        out(&text).ends_with("Nothing was written.\n"),
        "{}",
        out(&text)
    );
}

#[test]
fn a_missing_specification_keeps_sparks_class() {
    let dir = tempfile::tempdir().expect("tempdir");
    let o = krishiv(dir.path(), &["run", "--spec", "none.yml"]);
    assert_eq!(o.status.code(), Some(1));
    assert!(
        err(&o).contains("PIPELINE_SPEC_FILE_DOES_NOT_EXIST"),
        "{}",
        err(&o)
    );
}

#[test]
fn a_full_refresh_without_a_terminal_needs_yes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (folder, storage) = project(dir.path());
    for selection in [&["--full-refresh-all"][..], &["--full-refresh", "total"]] {
        let o = krishiv(&folder, &[&["run"], selection].concat());
        assert_eq!(o.status.code(), Some(1));
        assert!(err(&o).contains("pass --yes"), "{}", err(&o));
    }
    assert!(!storage.exists());
    // A dry run writes nothing, so it does not ask.
    let o = krishiv(&folder, &["run", "-n", "--full-refresh-all"]);
    assert!(o.status.success(), "{}", err(&o));
}

#[test]
fn a_run_says_that_no_history_is_kept() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (folder, _) = project(dir.path());
    let o = krishiv(&folder, &["run"]);
    assert_eq!(err(&o).matches("catalog is in memory").count(), 1);
}

#[test]
fn an_unknown_pipeline_is_not_found_by_every_verb() {
    let dir = tempfile::tempdir().expect("tempdir");
    for verb in ["show", "runs", "stop", "pause", "resume"] {
        for key in ["none", "file:///none"] {
            let o = krishiv(dir.path(), &[verb, key]);
            assert_eq!(o.status.code(), Some(1), "{verb} {key}");
            assert!(
                err(&o).contains("KRISHIV_PIPELINE_NOT_FOUND"),
                "{verb} {key}: {}",
                err(&o)
            );
        }
    }
    let o = krishiv(dir.path(), &["list", "--json"]);
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o), "[]\n");
}
