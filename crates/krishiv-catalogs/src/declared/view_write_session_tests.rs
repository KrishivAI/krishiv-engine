// SPDX-License-Identifier: Apache-2.0
//! Views of a declared `sql` catalog written through a session, step by step against what Spark 4.1.0
//! with Iceberg 1.12.0 answered and left in the catalog
//! (`tests/fixtures/iceberg-1.12.0/view-spark-4.1.0.json`): every statement runs in Krishiv, and the
//! documents it wrote are compared with Spark's.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use krishiv_connectors_iceberg::testing::metadata_json;
use serde_json::Value;

use super::sql_tests::run;
use super::view_session_tests::{Answer, WAREHOUSE, World, connection, expected, same};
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
    "create_schema_binding_widened",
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
    "alter_as_missing",
    "alter_schema_binding",
    "alter_schema_binding_missing",
    "alter_missing",
    "alter_table_on_view",
    "rename",
    "rename_unqualified",
    "rename_taken",
    "rename_other_catalog",
    "rename_missing_namespace",
];

/// Steps answered otherwise than by Spark 4.1.0: the case, its SQL, and Krishiv's error class with a
/// part of its message. All are refusals in Krishiv too: Spark 4.1.0 refuses the statement without an
/// error class (or with another one), and Krishiv names it with the class of Spark's own analyzer.
const DEVIATIONS: &[(&str, &str, &str, &str)] = &[
    (
        "create_columns_comment_properties",
        "SHOW COLUMNS IN cat.db.v",
        "KRISHIV_UNSUPPORTED_FEATURE",
        "this command on a table of the catalog `cat`",
    ),
    (
        "create_over_table",
        "CREATE OR REPLACE VIEW cat.db.t AS SELECT 1 AS x",
        "VIEW_ALREADY_EXISTS",
        "`cat`.`db`.`t`",
    ),
    // The `sql` catalog creates no tables yet.
    (
        "create_table_over_view",
        "CREATE TABLE cat.db.v (a INT) USING iceberg",
        "KRISHIV_UNSUPPORTED_FEATURE",
        "CREATE TABLE in the catalog `cat`",
    ),
    (
        "create_temp_view_reference",
        "CREATE VIEW cat.db.v AS SELECT * FROM tv",
        "INVALID_TEMP_OBJ_REFERENCE",
        "`cat`.`db`.`v`",
    ),
    (
        "create_global_temp_reference",
        "CREATE VIEW cat.db.v AS SELECT * FROM global_temp.gv",
        "INVALID_TEMP_OBJ_REFERENCE",
        "`cat`.`db`.`v`",
    ),
    (
        "replace_self",
        "CREATE OR REPLACE VIEW cat.db.v AS SELECT a, b FROM cat.db.v",
        "RECURSIVE_VIEW",
        "`cat`.`db`.`v`",
    ),
    // Krishiv's path of a cycle through a second view leaves that view out.
    (
        "replace_cycle",
        "CREATE OR REPLACE VIEW cat.db.v AS SELECT * FROM cat.db.w",
        "RECURSIVE_VIEW",
        "`cat`.`db`.`v`",
    ),
    (
        "alter_as",
        "ALTER VIEW cat.db.v AS SELECT 1 AS x",
        "KRISHIV_ICEBERG_VIEW_UNSUPPORTED",
        "Use CREATE OR REPLACE VIEW instead",
    ),
    // Spark has no plan for the statement and fails with an internal error.
    (
        "alter_schema_binding",
        "ALTER VIEW cat.db.v WITH SCHEMA BINDING",
        "KRISHIV_ICEBERG_VIEW_UNSUPPORTED",
        "ALTER VIEW WITH SCHEMA is not supported",
    ),
    (
        "alter_schema_binding",
        "ALTER VIEW cat.db.v WITH SCHEMA COMPENSATION",
        "KRISHIV_ICEBERG_VIEW_UNSUPPORTED",
        "ALTER VIEW WITH SCHEMA is not supported",
    ),
    (
        "alter_schema_binding",
        "ALTER VIEW cat.db.v WITH SCHEMA TYPE EVOLUTION",
        "KRISHIV_ICEBERG_VIEW_UNSUPPORTED",
        "ALTER VIEW WITH SCHEMA is not supported",
    ),
    (
        "alter_schema_binding",
        "ALTER VIEW cat.db.v WITH SCHEMA EVOLUTION",
        "KRISHIV_ICEBERG_VIEW_UNSUPPORTED",
        "ALTER VIEW WITH SCHEMA is not supported",
    ),
];

/// `answer` with Krishiv's engine version where Spark prints its own, and a path under `warehouse`,
/// which this run declares as a `file:` URI, as the golden run's plain path prints.
fn as_spark(answer: Answer, warehouse: &str) -> Answer {
    let ours = concat!("Krishiv ", env!("CARGO_PKG_VERSION"));
    match answer {
        Answer::Rows(names, rows) => Answer::Rows(
            names,
            rows.into_iter()
                .map(|row| {
                    row.into_iter()
                        .map(|cell| {
                            cell.map(|c| {
                                c.replace(ours, "Spark 4.1.0")
                                    .replace(&format!("file://{warehouse}"), warehouse)
                            })
                        })
                        .collect()
                })
                .collect(),
        ),
        error @ Answer::Error(..) => error,
    }
}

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
fn replay(case: &Value, diffs: &mut String) {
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
        let got = as_spark(world.answer(&sql.replace(WAREHOUSE, here)), WAREHOUSE);
        let same_as_listed = match DEVIATIONS.iter().find(|d| d.0 == id && d.1 == sql) {
            Some((.., class, part)) => {
                assert!(!agrees(&want, &got), "{id}: no longer a deviation: {sql}");
                matches!(&got, Answer::Error(c, m) if c == class && m.contains(part))
            }
            None => agrees(&want, &got),
        };
        if !same_as_listed {
            writeln!(
                diffs,
                "{id}: {sql}\n  Spark:   {want:?}\n  Krishiv: {got:?}"
            )
            .unwrap();
        }
        let Some(views) = step.get("views") else {
            continue;
        };
        let want: BTreeMap<_, _> = views
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, document)| (name.clone(), comparable(document.clone(), WAREHOUSE)))
            .collect();
        // The golden run listed the views of `db` and `db2` only.
        let mut got = documents(&world);
        got.retain(|name, _| name.starts_with("db.") || name.starts_with("db2."));
        if want != got {
            writeln!(
                diffs,
                "{id}: documents after {sql}\n  Spark:   {}\n  Krishiv: {}",
                serde_json::to_string(&want).unwrap(),
                serde_json::to_string(&got).unwrap()
            )
            .unwrap();
        }
    }
}

#[test]
fn a_session_writes_the_views_of_the_golden_run_as_spark_does() {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let cases = golden["cases"].as_array().unwrap();
    let mut diffs = String::new();
    for id in CASES {
        let case = cases.iter().find(|c| c["id"] == *id);
        replay(case.unwrap_or_else(|| panic!("no case {id}")), &mut diffs);
    }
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

#[test]
fn a_view_over_an_excel_read_files_call_is_read() {
    let world = World::with_settings(|dir| {
        vec![
            (
                "krishiv.catalog.cat.warehouse",
                format!("file://{}", dir.display()),
            ),
            ("krishiv.catalog.cat.option.write", "true".to_owned()),
        ]
    });
    let book = world.dir.path().join("book");
    let book = book.to_str().unwrap();
    futures::executor::block_on(async {
        let rows = world.session.sql("SELECT id FROM range(5)").await?;
        rows.write()
            .format("excel")
            .option("headerRows", "1")
            .save(book)
            .await
    })
    .unwrap();
    run(
        &world.session,
        &format!(
            "CREATE VIEW cat.db.v AS SELECT * FROM \
             read_files('{book}', format => 'excel', headerRows => 1)"
        ),
    )
    .unwrap();
    let batches = run(&world.session, "SELECT count(*) FROM cat.db.v").unwrap();
    assert_eq!(batches[0].column(0).as_primitive::<Int64Type>().value(0), 5);
}
