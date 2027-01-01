// SPDX-License-Identifier: Apache-2.0
//! Views of a declared `sql` catalog written through a session, step by step against what Spark 4.1.0
//! with Iceberg 1.12.0 answered and left in the catalog
//! (`tests/fixtures/iceberg-1.12.0/view-spark-4.1.0.json`): every statement runs in Krishiv, and the
//! documents it wrote are compared with Spark's.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use krishiv_connectors_iceberg::testing::metadata_json;
use serde_json::Value;

use super::view_session_tests::{
    Answer, WAREHOUSE, World, as_a_set, connection, expected, record, same, unused,
};
use super::view_tests::GOLDEN;

/// The golden cases that create, replace, alter or rename a view. `create_temp_function_reference`
/// is left out: its function is a registered Python one.
const CASES: &[&str] = &[
    "create",
    "create_columns_comment_properties",
    "create_in_current_catalog",
    "create_other_namespace_same_catalog",
    "create_twice",
    "create_over_table",
    "create_table_over_view",
    "create_missing_namespace",
    "create_missing_table",
    "create_too_many_columns",
    "create_too_few_columns",
    "create_duplicate_columns",
    "create_reserved_columns_only",
    "create_location_property",
    "create_star",
    "create_schema_binding",
    "create_temp_view_reference",
    "create_global_temp_reference",
    "create_nested_types",
    "dialect_replace_loses",
    "dialect_replace_allowed",
    "dialect_alter_properties",
    "replace",
    "replace_missing",
    "replace_identical",
    "replace_back_to_old_version",
    "replace_keeps_properties",
    "replace_history",
    "replace_self",
    "replace_cycle",
    "alter_properties",
    "alter_reserved",
    "alter_as",
    "alter_missing",
    "alter_table_on_view",
    "rename",
    "rename_unqualified",
    "rename_taken",
    "rename_other_catalog",
    "rename_missing_namespace",
];

/// `answer` with Krishiv's engine version where Spark prints its own.
fn as_spark(answer: Answer) -> Answer {
    let ours = concat!("Krishiv ", env!("CARGO_PKG_VERSION"));
    match answer {
        Answer::Rows(names, rows) => Answer::Rows(
            names,
            rows.into_iter()
                .map(|row| {
                    row.into_iter()
                        .map(|cell| cell.map(|c| c.replace(ours, "Spark 4.1.0")))
                        .collect()
                })
                .collect(),
        ),
        error @ Answer::Error(..) => error,
    }
}

/// `answer` with `file://` dropped before the warehouse, as [`comparable`] does for documents.
fn without_scheme(answer: Answer) -> Answer {
    let ours = format!("file://{WAREHOUSE}");
    match answer {
        Answer::Rows(names, rows) => Answer::Rows(
            names,
            rows.into_iter()
                .map(|row| {
                    row.into_iter()
                        .map(|cell| cell.map(|c| c.replace(&ours, WAREHOUSE)))
                        .collect()
                })
                .collect(),
        ),
        error @ Answer::Error(..) => error,
    }
}

/// Steps of the write cases that differ from Spark: the case, its SQL and why.
/// A listed step that starts to match fails the test, so the list only shrinks.
const WRITE_GAPS: &[(&str, &str, &str)] = &[
    (
        "create_columns_comment_properties",
        "SHOW COLUMNS IN cat.db.v",
        "Spark fails with an internal error; Krishiv refuses the command",
    ),
    (
        "create_over_table",
        "CREATE OR REPLACE VIEW cat.db.t AS SELECT 1 AS x",
        "Krishiv answers with Spark's own class for a view over a table",
    ),
    (
        "create_temp_view_reference",
        "CREATE VIEW cat.db.v AS SELECT * FROM tv",
        "Krishiv answers with Spark's own class for a temporary reference",
    ),
    (
        "create_global_temp_reference",
        "CREATE VIEW cat.db.v AS SELECT * FROM global_temp.gv",
        "Krishiv answers with Spark's own class for a temporary reference",
    ),
    (
        "dialect_replace_allowed",
        "CREATE OR REPLACE VIEW cat.db.v AS SELECT 1 AS x",
        "a replace does not add `create_engine_version`",
    ),
    (
        "replace_self",
        "CREATE OR REPLACE VIEW cat.db.v AS SELECT a, b FROM cat.db.v",
        "Krishiv answers with Spark's own class for a recursive view",
    ),
    (
        "replace_cycle",
        "CREATE OR REPLACE VIEW cat.db.v AS SELECT * FROM cat.db.w",
        "Krishiv answers with Spark's own class for a recursive view",
    ),
    (
        "alter_as",
        "ALTER VIEW cat.db.v AS SELECT 1 AS x",
        "Krishiv gives Iceberg's sentence in its own error class, without the plan",
    ),
    (
        "alter_table_on_view",
        "ALTER TABLE cat.db.v ADD COLUMN c INT",
        "ALTER TABLE is refused before the name is looked up",
    ),
    (
        "alter_table_on_view",
        "ALTER TABLE cat.db.v SET TBLPROPERTIES ('k'='v')",
        "ALTER TABLE is refused before the name is looked up",
    ),
    (
        "rename_missing_namespace",
        "ALTER VIEW cat.db.v RENAME TO cat.nope.w",
        "the golden run records no document of a namespace that was never created",
    ),
];

/// Whether Krishiv answered as Spark. An error Spark gives without a class carries one of Krishiv's
/// own classes and the first line of Spark's message.
fn agrees(want: &Answer, got: &Answer) -> bool {
    match (want, got) {
        (Answer::Error(none, message), Answer::Error(class, got)) if none.is_empty() => {
            let line = message.lines().next().unwrap_or_default();
            class != "INTERNAL_ERROR" && got.contains(line.trim_end_matches(';'))
        }
        _ => same(want, got),
    }
}

/// A view document without what differs between two runs or two engines: the uuid, the times, the
/// version summaries and the engine versions' values.
fn comparable(mut document: Value, warehouse: &str) -> Value {
    fn clean(value: &mut Value, warehouse: &str) {
        match value {
            Value::Object(map) => {
                map.remove("view-uuid");
                map.remove("summary");
                for (key, value) in map.iter_mut() {
                    match key.as_str() {
                        "timestamp-ms" => *value = 0.into(),
                        "create_engine_version" | "engine_version" => *value = "ENGINE".into(),
                        _ => clean(value, warehouse),
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(|v| clean(v, warehouse)),
            Value::String(text) => {
                *text = text
                    .replace(&format!("file://{warehouse}"), WAREHOUSE)
                    .replace(warehouse, WAREHOUSE);
            }
            _ => {}
        }
    }
    clean(&mut document, warehouse);
    document
}

/// The document of every view the catalog file holds, by `namespace.name`.
fn documents(world: &World) -> BTreeMap<String, Value> {
    let here = world.dir.path().to_str().unwrap();
    let db = connection(world.dir.path());
    let mut rows = db
        .prepare(
            "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables \
             WHERE iceberg_type = 'VIEW'",
        )
        .unwrap();
    let views = rows
        .query_map([], |r| {
            Ok((
                format!("{}.{}", r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                r.get::<_, String>(2)?,
            ))
        })
        .unwrap();
    views
        .map(|view| {
            let (name, location) = view.unwrap();
            let path = location.strip_prefix("file://").unwrap_or(&location);
            let bytes = std::fs::read(path).unwrap();
            (name, comparable(metadata_json(&bytes).unwrap(), here))
        })
        .collect()
}

/// Runs the steps of golden case `case` in Krishiv and writes each difference from Spark to `diffs`.
fn replay(case: &Value, diffs: &mut String, seen: &mut BTreeSet<usize>) {
    let id = case["id"].as_str().unwrap();
    let world = World::with_settings(|dir| {
        vec![
            (
                "krishiv.catalog.cat.warehouse",
                format!("file://{}", dir.display()),
            ),
            ("krishiv.catalog.cat.option.write", "true".to_owned()),
        ]
    });
    let here = world.dir.path().to_str().unwrap();
    for step in case["steps"].as_array().unwrap() {
        let Some(sql) = step["sql"].as_str() else {
            // The golden run made this view through Iceberg's Java API, with a dialect of another engine.
            world.install(&step["views"]);
            continue;
        };
        if sql.starts_with("ALTER TABLE cat.db.t ") {
            world.change_table(sql);
            continue;
        }
        let want = expected(step);
        // The catalog's warehouse is declared as a `file://` URI and the golden run's as a path.
        let got = as_spark(without_scheme(world.answer(&sql.replace(WAREHOUSE, here))));
        let (want, got) = (as_a_set(sql, want), as_a_set(sql, got));
        let mut found = String::new();
        if !agrees(&want, &got) {
            writeln!(
                found,
                "{id}: {sql}\n  Spark:   {want:?}\n  Krishiv: {got:?}"
            )
            .unwrap();
        }
        let Some(views) = step.get("views") else {
            record(WRITE_GAPS, id, sql, &found, diffs, seen);
            continue;
        };
        let want: BTreeMap<_, _> = views
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, document)| (name.clone(), comparable(document.clone(), WAREHOUSE)))
            .collect();
        let got = documents(&world);
        if want != got {
            writeln!(
                found,
                "{id}: documents after {sql}\n  Spark:   {}\n  Krishiv: {}",
                serde_json::to_string(&want).unwrap(),
                serde_json::to_string(&got).unwrap()
            )
            .unwrap();
        }
        record(WRITE_GAPS, id, sql, &found, diffs, seen);
    }
}

#[test]
fn a_session_writes_the_views_of_the_golden_run_as_spark_does() {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let cases = golden["cases"].as_array().unwrap();
    let mut diffs = String::new();
    let mut seen = BTreeSet::new();
    for id in CASES {
        let case = cases.iter().find(|c| c["id"] == *id);
        replay(
            case.unwrap_or_else(|| panic!("no case {id}")),
            &mut diffs,
            &mut seen,
        );
    }
    unused(WRITE_GAPS, &seen, &mut diffs);
    assert!(diffs.is_empty(), "differences from Spark:\n{diffs}");
}

#[test]
fn a_catalog_declared_without_write_refuses_every_view_statement() {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let views = golden["cases"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|case| case["steps"].as_array().unwrap())
        .find_map(|step| step.get("views").filter(|v| v.get("db.v").is_some()))
        .unwrap();
    let world = World::with_settings(|dir| {
        vec![(
            "krishiv.catalog.cat.warehouse",
            format!("file://{}", dir.display()),
        )]
    });
    world.install(views);
    let before = documents(&world);
    for sql in [
        "CREATE VIEW cat.db.new AS SELECT a FROM cat.db.t",
        "CREATE OR REPLACE VIEW cat.db.v AS SELECT a FROM cat.db.t",
        "ALTER VIEW cat.db.v SET TBLPROPERTIES ('k' = 'v')",
        "ALTER VIEW cat.db.v UNSET TBLPROPERTIES IF EXISTS ('k')",
        "ALTER VIEW cat.db.v RENAME TO cat.db.w",
        "DROP VIEW cat.db.v",
    ] {
        let Answer::Error(class, text) = world.answer(sql) else {
            panic!("{sql} was accepted");
        };
        assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{sql}: {text}");
    }
    assert_eq!(documents(&world), before);
}
