// SPDX-License-Identifier: Apache-2.0
//! B2 (design `0.4-B2-openlineage.md`): the OpenLineage file of a runtime, from real statements.
#![cfg(test)]
#![cfg(feature = "delta")]

use futures::executor::block_on;
use krishiv_session::{EngineRuntime, QueryOptions, Session};
use serde_json::Value;

fn run(s: &Session, sql: &str) {
    block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
}

/// What `statements` leave in the OpenLineage file of a runtime of their own, and the file's text.
fn lineage_of(dir: &std::path::Path, statements: impl FnOnce(&Session)) -> (Vec<Value>, String) {
    let out = dir.join("lineage");
    std::fs::create_dir(&out).unwrap();
    let rt = EngineRuntime::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.join("wh").display().to_string(),
        )
        .config(
            "krishiv.openlineage.file.path",
            out.join("ol").display().to_string(),
        )
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
    statements(&s);
    // The runtime's end drains the sink.
    drop(s);
    let text: String = std::fs::read_dir(&out)
        .unwrap()
        .map(|f| std::fs::read_to_string(f.unwrap().path()).unwrap())
        .collect();
    let events = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    (events, text)
}

/// The names of the datasets of `side`, which must all be local ones.
fn names(event: &Value, side: &str) -> Vec<String> {
    event[side]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            assert_eq!(d["namespace"], "file", "{d}");
            d["name"].as_str().unwrap().to_owned()
        })
        .collect()
}

fn version(event: &Value, side: &str) -> Value {
    event[side][0]["facets"]["version"]["datasetVersion"].clone()
}

#[test]
fn statements_become_runs_that_name_tables_by_their_location() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name).display().to_string();
    let (events, text) = lineage_of(dir.path(), |s| {
        for t in ["src", "dst"] {
            run(
                s,
                &format!(
                    "CREATE TABLE {t} (a STRING) USING delta LOCATION '{}'",
                    at(t)
                ),
            );
        }
        run(s, "INSERT INTO src SELECT 'literal-one'");
        let load = QueryOptions::new().tags(["krishiv.lineage.job=load"]);
        let insert = "INSERT INTO dst SELECT a FROM src WHERE a <> 'literal-two'";
        block_on(block_on(s.sql_with(insert, load)).unwrap().collect()).unwrap();
        // No table: no run.
        run(s, "SELECT 'literal-three'");
        let failing =
            block_on(s.sql("INSERT INTO dst SELECT raise_error(concat('literal-', a)) FROM src"));
        assert!(failing.and_then(|df| block_on(df.collect())).is_err());
    });

    // Every run is a START and one end with the same id, and no id comes twice.
    let mut ids = std::collections::BTreeSet::new();
    for run in events.chunks(2) {
        let [start, end] = run else {
            panic!("a run without an end: {run:#?}");
        };
        assert_eq!(start["eventType"], "START");
        assert_ne!(end["eventType"], "START");
        assert_eq!(start["run"]["runId"], end["run"]["runId"]);
        assert!(ids.insert(end["run"]["runId"].to_string()), "{end:#}");
        assert!(names(start, "outputs").is_empty());
    }

    let (src, dst) = (at("src"), at("dst"));
    let load: Vec<&Value> = events
        .iter()
        .filter(|e| e["job"]["name"] == "load")
        .collect();
    assert_eq!(load.len(), 2, "{events:#?}");
    let end = load[1];
    assert_eq!(end["eventType"], "COMPLETE");
    assert_eq!(names(end, "inputs"), [src.as_str()]);
    assert_eq!(names(end, "outputs"), [dst.as_str()]);
    // The version read, and the version the insert made.
    assert_eq!(version(end, "inputs"), "1");
    assert_eq!(version(end, "outputs"), "1");

    let failed: Vec<&Value> = events.iter().filter(|e| e["eventType"] == "FAIL").collect();
    let [failed] = failed.as_slice() else {
        panic!("one failed run: {events:#?}");
    };
    assert_eq!(names(failed, "inputs"), [src.as_str()]);
    assert!(names(failed, "outputs").is_empty());
    let class = &failed["run"]["facets"]["errorMessage"]["message"];
    assert_eq!(class, "USER_RAISED_EXCEPTION");

    for private in ["literal", "INSERT", "SELECT"] {
        assert!(!text.contains(private), "{private}: {text}");
    }
}

#[test]
fn files_written_to_a_path_are_one_run_sent_after_their_commit() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out").display().to_string();
    let (events, _) = lineage_of(dir.path(), |s| {
        let df = block_on(s.sql("SELECT 1 AS a")).unwrap();
        block_on(df.write().parquet(&out)).unwrap();
        run(s, &format!("SELECT a FROM parquet.`{out}`"));
    });
    let ends: Vec<&Value> = events
        .iter()
        .filter(|e| e["eventType"] == "COMPLETE")
        .collect();
    let [write, read] = ends.as_slice() else {
        panic!("a write and a read: {events:#?}");
    };
    assert_eq!(names(write, "outputs"), [out.as_str()]);
    assert!(names(write, "inputs").is_empty());
    assert_eq!(names(read, "inputs"), [out.as_str()]);
    assert!(names(read, "outputs").is_empty());
}

#[test]
fn a_frame_saved_as_delta_by_path_names_its_output() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out").display().to_string();
    let (events, _) = lineage_of(dir.path(), |s| {
        let df = block_on(s.sql("SELECT 1 AS a")).unwrap();
        block_on(df.write().format("delta").save(&out)).unwrap();
        block_on(df.write().format("delta").mode("append").save(&out)).unwrap();
    });
    let ends: Vec<&Value> = events
        .iter()
        .filter(|e| e["eventType"] == "COMPLETE")
        .collect();
    assert_eq!(ends.len(), 2, "{events:#?}");
    for write in ends {
        assert_eq!(names(write, "outputs"), [out.as_str()]);
    }
}
