// SPDX-License-Identifier: Apache-2.0
//! The files a layout statement considers (`optimize::files`), read from hand-written logs: the
//! cube tags, the clustering provider, typed partition values and what a removed file leaves.

use std::sync::Arc;

use serde_json::{Value, json};

use super::Env;
use crate::optimize::files::candidates;
use crate::optimize::plan::{Candidate, Cube};

/// The `protocol` and `metaData` of a table with `partitions` among its columns `t` and `x`.
fn table(partitions: &[&str]) -> Vec<Value> {
    let field =
        |name: &str, t: &str| json!({"name": name, "type": t, "nullable": true, "metadata": {}});
    let schema =
        json!({"type": "struct", "fields": [field("t", "timestamp"), field("x", "integer")]});
    vec![
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {
            "id": "m", "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(), "partitionColumns": partitions,
            "configuration": {}, "createdTime": 1,
        }}),
    ]
}

/// An `add` of `path`, `extra` merged into it.
fn add(path: &str, extra: &Value) -> Value {
    let mut add = json!({
        "path": path, "partitionValues": {}, "size": 10, "modificationTime": 1,
        "dataChange": true, "stats": "{\"numRecords\":3}",
    });
    for (k, v) in extra.as_object().unwrap() {
        add[k] = v.clone();
    }
    json!({"add": add})
}

/// The candidates of a table whose log is `versions`, or the listing's error.
#[expect(
    clippy::unwrap_in_result,
    reason = "a test helper: a setup failure panics, the listing's own error is returned"
)]
fn list(versions: &[Vec<Value>], clustered: bool) -> Result<Vec<Candidate>, String> {
    let env = Env::new();
    let log = env.dir.join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    for (version, actions) in versions.iter().enumerate() {
        let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
        std::fs::write(log.join(format!("{version:020}.json")), lines.join("\n")).unwrap();
    }
    let table = Arc::new(env.open().unwrap());
    let inner = Arc::clone(table.inner());
    env.rt
        .block_on(table.engine().delta_blocking(move |engine| {
            candidates(
                engine,
                &inner.snapshot,
                &inner.partitions,
                &inner.units,
                clustered,
                |_| true,
            )
        }))
        .unwrap()
        .map(|mut files| {
            // The planner takes them in any order; the test reads them by path.
            files.sort_by_key(|c| table.units()[c.unit].path.clone());
            files
        })
        .map_err(|e| e.to_string())
}

fn cube(id: &str, columns: &[&str]) -> Option<Cube> {
    Some(Cube {
        id: id.to_owned(),
        columns: columns.iter().map(|c| (*c).to_owned()).collect(),
    })
}

#[test]
fn cubes_and_providers_are_read_from_the_log() {
    let tags = |columns: &str| json!({"ZCUBE_ID": "c1", "ZCUBE_ZORDER_BY": columns});
    let mut first = table(&[]);
    first.extend([
        add(
            "a",
            &json!({"tags": tags("[\"x\",\"a,b\"]"), "clusteringProvider": "liquid"}),
        ),
        // Only one of the two tags: no cube.
        add(
            "b",
            &json!({"tags": {"ZCUBE_ID": "c1"}, "clusteringProvider": "liquid"}),
        ),
        add("c", &json!({"clusteringProvider": "other"})),
        // The tags count whoever the provider is.
        add("d%20e", &json!({"tags": tags("[\"x\"]")})),
        add(
            "f",
            &json!({"tags": {"INSERTION_TIME": "1", "OTHER": null}}),
        ),
        add("g", &json!({"tags": tags("[\"x\"]")})),
    ]);
    let second =
        vec![json!({"remove": {"path": "g", "dataChange": false, "deletionTimestamp": 1}})];
    let versions = [first, second];

    let got = list(&versions, true).unwrap();
    let layout: Vec<_> = got
        .iter()
        .map(|c| (c.cube.clone(), c.foreign_provider))
        .collect();
    assert_eq!(
        layout,
        [
            (cube("c1", &["x", "a,b"]), false),
            (None, false),
            (None, true),
            (cube("c1", &["x"]), false),
            (None, false),
        ]
    );
    assert!(
        got.iter()
            .all(|c| (c.size, c.records, c.partition) == (10, Some(3), 0))
    );

    // Another table's plan does not look at cubes.
    let got = list(&versions, false).unwrap();
    assert!(got.iter().all(|c| c.cube.is_none() && !c.foreign_provider));
}

#[test]
fn a_cube_whose_columns_are_not_json_is_an_error() {
    let mut actions = table(&[]);
    actions.push(add(
        "a",
        &json!({"tags": {"ZCUBE_ID": "c", "ZCUBE_ZORDER_BY": "x"}}),
    ));
    let e = list(&[actions], true).unwrap_err();
    assert!(e.contains("ZCUBE_ZORDER_BY"), "{e}");
}

#[test]
fn partitions_are_told_apart_by_typed_value() {
    let at = |path: &str, t: Value| add(path, &json!({"partitionValues": {"t": t}}));
    let mut actions = table(&["t"]);
    actions.extend([
        at("a", json!("2024-01-01 00:00:00")),
        at("b", json!("2024-01-01 00:00:00.000000")),
        at("c", json!("2024-01-02 00:00:00")),
        at("d", Value::Null),
        at("e", Value::Null),
    ]);
    let got = list(&[actions], false).unwrap();
    let p: Vec<usize> = got.iter().map(|c| c.partition).collect();
    assert_eq!(p[0], p[1], "{p:?}");
    assert_eq!(p[3], p[4], "{p:?}");
    assert!(p[0] != p[2] && p[2] != p[3] && p[0] != p[3], "{p:?}");
}
