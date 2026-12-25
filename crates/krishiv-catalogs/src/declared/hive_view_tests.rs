// SPDX-License-Identifier: Apache-2.0
//! Views of a Hive metastore in a session, against Spark (design `0.4-hive-tables.md`, section 6): each case of
//! `tests/fixtures/spark-4.2.0/hive-views.json` is a view as Spark or Hive stores it and what Spark 4.2.0 read from it.
//! A fake metastore serves the view, over tables this file writes with the rows the fixture's tables have.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::PathBuf;

use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::Session;
use serde_json::Value;
use thrift::protocol::TType;

use super::hive_partition_tests::{Answer, read, session};
use crate::hive::fake_metastore::{FakeMetastore, State};
use crate::hive::value::TValue;

/// Cases that read a table the generator changed and dropped again: the fixture does not say what it was.
const CHANGED_TABLE: [&str; 2] = ["column_added", "table_widened"];

/// Cases with another answer than Spark's, and the class it has.
const DIFFERENT: [(&str, ErrorClass); 8] = [
    // Made under a setting that this session has another value of.
    ("zone", ErrorClass::KrishivUnsupportedFeature),
    // Damaged entries: a catalog failure, the detail in the log.
    ("too_few_names", ErrorClass::KrishivCatalogFailure),
    ("bad_name_count", ErrorClass::KrishivCatalogFailure),
    ("no_expanded_text", ErrorClass::KrishivCatalogFailure),
    // Spark's catalog has one level; here the stored name is one of no catalog.
    ("unknown_catalog", ErrorClass::TableOrViewNotFound),
    // Refused by name.
    (
        "hive_materialized",
        ErrorClass::KrishivCatalogTableUnsupported,
    ),
    ("presto", ErrorClass::KrishivCatalogTableUnsupported),
    // Spark reads the captured `caseSensitive` for the text only and finds two columns `a`.
    ("case_sensitive", ErrorClass::AmbiguousReference),
];

fn cases() -> serde_json::Map<String, Value> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.2.0/hive-views.json");
    let all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut cases = all["cases"].as_object().unwrap().clone();
    // Those whose `CREATE VIEW` failed hold no view.
    cases.retain(|_, c| c.get("metastore").is_some());
    cases
}

fn columns(columns: &[(&str, &str)]) -> TValue {
    let columns = columns
        .iter()
        .map(|(name, ty)| TValue::Struct(vec![(1, TValue::string(name)), (2, TValue::string(ty))]));
    TValue::List(TType::Struct, columns.collect())
}

/// The entry of a view with `text` as its expanded text.
fn view(db: &str, name: &str, metastore: &Value) -> TValue {
    let listed: Vec<(&str, &str)> = metastore["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c[0].as_str().unwrap(), c[1].as_str().unwrap()))
        .collect();
    let parameters = metastore["parameters"].as_object().unwrap().iter();
    let parameters = parameters
        .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
        .collect();
    let mut fields = vec![
        (1, TValue::string(name)),
        (2, TValue::string(db)),
        (7, TValue::Struct(vec![(1, columns(&listed))])),
        (9, TValue::string_map(&parameters)),
    ];
    for (id, key) in [(10, "original_text"), (11, "expanded_text")] {
        if let Some(text) = metastore[key].as_str() {
            fields.push((id, TValue::string(text)));
        }
    }
    let kind = metastore["table_type"].as_str().unwrap();
    fields.push((12, TValue::string(kind)));
    TValue::Struct(fields)
}

/// A database, a table in it, its columns as the metastore lists them, and the query of its rows.
type TestTable<'a> = (&'a str, &'a str, &'a [(&'a str, &'a str)], &'a str);

/// The tables of the fixture, written as Parquet under `dir`.
fn tables(dir: &std::path::Path) -> State {
    let mut state = State::default();
    let writer = Session::builder().build().unwrap();
    let t = [("id", "int"), ("name", "string"), ("amt", "decimal(10,2)")];
    let tables: [TestTable<'_>; 3] = [
        (
            "d1",
            "t",
            &t,
            "SELECT id, name, CAST(amt AS DECIMAL(10,2)) AS amt FROM VALUES \
             (1, 'a', 1.50), (2, 'b', 2.50), (3, NULL, NULL) AS v(id, name, amt)",
        ),
        (
            "d2",
            "t",
            &t,
            "SELECT 20 AS id, 'two' AS name, CAST(9.00 AS DECIMAL(10,2)) AS amt",
        ),
        ("d1", "wide", &[("id", "int")], "SELECT 7 AS id"),
    ];
    for (db, name, listed, rows) in tables {
        let path = dir.join(db).join(name);
        block_on(async {
            let frame = writer.sql(rows).await.unwrap();
            frame.write().parquet(path.to_str().unwrap()).await.unwrap();
        });
        let parquet = "org.apache.hadoop.hive.ql.io.parquet";
        let storage = TValue::Struct(vec![
            (1, columns(listed)),
            (2, TValue::string(&format!("file://{}", path.display()))),
            (
                3,
                TValue::string(&format!("{parquet}.MapredParquetInputFormat")),
            ),
            (
                7,
                TValue::Struct(vec![(
                    2,
                    TValue::string(&format!("{parquet}.serde.ParquetHiveSerDe")),
                )]),
            ),
        ]);
        let entry = TValue::Struct(vec![
            (1, TValue::string(name)),
            (2, TValue::string(db)),
            (7, storage),
            (12, TValue::string("EXTERNAL_TABLE")),
        ]);
        state.tables.insert((db.to_owned(), name.to_owned()), entry);
    }
    state
}

fn with_views(dir: &std::path::Path) -> State {
    let mut state = tables(dir);
    for (name, case) in cases() {
        let metastore = &case["metastore"];
        let db = metastore["database"].as_str().unwrap();
        let entry = view(db, &name, metastore);
        state.tables.insert((db.to_owned(), name), entry);
    }
    state
}

/// Spark's columns and rows of `query`, the rows sorted.
fn spark(query: &Value) -> Answer {
    let text = |v: &Value| v.as_str().unwrap().to_owned();
    let columns = query["schema"].as_array().unwrap().iter();
    let columns = columns.map(|c| (text(&c[0]), text(&c[1]), c[2].as_bool().unwrap()));
    let rows = query["rows"].as_array().unwrap().iter();
    let mut rows: Vec<Vec<Option<String>>> = rows
        .map(|r| {
            let cells = r.as_array().unwrap().iter();
            cells.map(|v| v.as_str().map(str::to_owned)).collect()
        })
        .collect();
    rows.sort();
    (columns.collect(), rows)
}

/// The query with the metastore's name before its databases.
fn here(query: &Value) -> String {
    let sql = query["sql"].as_str().unwrap();
    sql.replace("FROM d1.", "FROM hms.d1.")
        .replace("FROM d2.", "FROM hms.d2.")
}

#[test]
fn views_read_as_spark_reads_them() {
    let dir = tempfile::tempdir().unwrap();
    let server = FakeMetastore::start(with_views(dir.path()));
    let s = session(&server.address, &[]);
    let (mut wrong, mut checked) = (Vec::new(), 0);
    for (name, case) in cases() {
        if CHANGED_TABLE.contains(&name.as_str()) {
            continue;
        }
        let other = DIFFERENT.iter().find(|(n, _)| *n == name).map(|(_, c)| c);
        for query in case["queries"].as_array().unwrap() {
            let got = read(&s, &here(query));
            let right = match (&got, other, query["error"].as_str()) {
                (Err(e), Some(class), _) => e.error_class() == *class,
                (Err(e), None, Some(want)) => e.error_class().name() == want,
                (Ok(got), None, None) => *got == spark(query),
                _ => false,
            };
            if !right {
                wrong.push(format!("{name}: {got:?}\n  Spark {query}"));
            }
            checked += 1;
        }
    }
    assert!(checked > 50, "only {checked} queries ran");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The refusal of a view made under another setting names the setting, and the view reads once it is the same.
#[test]
fn a_view_made_under_another_setting_reads_once_the_setting_is_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let server = FakeMetastore::start(with_views(dir.path()));
    let cases = cases();
    for (name, key, value) in [("zone", "spark.sql.session.timeZone", "Asia/Tokyo")] {
        let query = &cases[name]["queries"][0];
        let s = session(&server.address, &[]);
        let e = read(&s, &here(query)).unwrap_err().to_string();
        assert!(e.contains(key), "{e}");
        s.conf().set(key, value).unwrap();
        assert_eq!(read(&s, &here(query)).unwrap(), spark(query), "{name}");
    }
}

/// The text of a view runs in the ANSI mode stored with it, else by the version that made it, whatever the reader's is; the
/// reader's own expressions over the view keep the reader's. A view of the other mode is refused when it holds an
/// aggregate that has no mode of its own.
#[test]
fn a_text_runs_in_the_ansi_mode_of_its_view() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.2.0/hive-views.json");
    let all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let reads = all["ansi"].as_array().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut state = tables(dir.path());
    for read in reads {
        let name = read["name"].as_str().unwrap();
        state.tables.insert(
            ("d1".to_owned(), name.to_owned()),
            view("d1", name, &read["metastore"]),
        );
    }
    let server = FakeMetastore::start(state);
    let (mut wrong, mut refused) = (Vec::new(), 0);
    for ansi in ["true", "false"] {
        let s = session(&server.address, &[]);
        s.conf().set("spark.sql.ansi.enabled", ansi).unwrap();
        for case in reads {
            let name = case["name"].as_str().unwrap();
            let on = matches!(case["stored"].as_str().unwrap(), "on" | "none_v4");
            let sums = ["sum_", "window_sum"].iter().any(|n| name.contains(n));
            let own = format!("SELECT * FROM hms.d1.{name}");
            let over = format!(
                "SELECT CAST(concat('q', CAST(x AS STRING)) AS INT) AS y FROM hms.d1.{name}"
            );
            for (sql, key) in [(own, ansi.to_owned()), (over, format!("{ansi}_cast"))] {
                let want = &case["reads"][&key];
                let got = read(&s, &sql);
                let right = match (&got, want["error"].as_str()) {
                    (Err(e), _) if sums && on != (ansi == "true") => {
                        refused += 1;
                        e.error_class() == ErrorClass::KrishivUnsupportedFeature
                    }
                    // Spark's error of a subquery reaches Python without its class.
                    (Err(e), Some("Py4JJavaError")) => {
                        e.error_class() == ErrorClass::CastInvalidInput
                    }
                    (Err(e), Some(class)) => e.error_class().name() == class,
                    (Ok(got), None) => *got == spark(want),
                    _ => false,
                };
                if !right {
                    wrong.push(format!("{name}, reader {key}: {got:?}\n  Spark {want}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(refused > 0, "no view with a sum was refused");
}

/// A text is parsed and its `WITH`s resolve under the settings stored with the view, Spark's defaults for those it does
/// not store, never under the reader's.
#[test]
fn a_text_is_parsed_under_the_settings_of_its_view() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = tables(dir.path());
    let nested = "WITH a AS (SELECT 1 AS x), b AS (WITH a AS (SELECT 2 AS x) SELECT x FROM a) SELECT x FROM b";
    let bare = "SELECT typeof(TIMESTAMP'2024-01-02 00:00:00') AS x";
    let quoted = "SELECT \"id\" AS x FROM d1.t LIMIT 1";
    for (name, ty, text, setting) in [
        ("ctes", "int", nested, None),
        (
            "legacy_ctes",
            "int",
            nested,
            Some(("legacy.ctePrecedencePolicy", "LEGACY")),
        ),
        ("ltz", "string", bare, None),
        (
            "ntz",
            "string",
            bare,
            Some(("timestampType", "TIMESTAMP_NTZ")),
        ),
        ("quoted", "string", quoted, None),
    ] {
        let mut parameters = serde_json::Map::new();
        if let Some((key, value)) = setting {
            parameters.insert(format!("view.sqlConfig.spark.sql.{key}"), value.into());
        }
        let entry = serde_json::json!({
            "columns": [["x", ty]], "parameters": parameters, "table_type": "VIRTUAL_VIEW",
            "expanded_text": text,
        });
        state
            .tables
            .insert(("d1".to_owned(), name.to_owned()), view("d1", name, &entry));
    }
    let server = FakeMetastore::start(state);
    let answers = [
        ("ctes", "2"),
        ("legacy_ctes", "1"),
        ("ltz", "timestamp"),
        ("ntz", "timestamp_ntz"),
        ("quoted", "id"),
    ];
    let other = [
        ("spark.sql.legacy.ctePrecedencePolicy", "LEGACY"),
        ("spark.sql.timestampType", "TIMESTAMP_NTZ"),
        ("spark.sql.ansi.doubleQuotedIdentifiers", "true"),
    ];
    for reader in [&[][..], &other[..]] {
        let s = session(&server.address, &[]);
        for (key, value) in reader {
            s.conf().set(key, value).unwrap();
        }
        for (name, want) in answers {
            let (_, rows) = read(&s, &format!("SELECT x FROM hms.d1.{name}")).unwrap();
            assert_eq!(rows, [[Some(want.to_owned())]], "{name} {reader:?}");
        }
    }
}

/// `db.t` in a view is the metastore's, also when this session has a catalog with the database's name.
#[test]
fn a_database_in_a_view_is_never_a_catalog_of_the_session() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = tables(dir.path());
    let entry = serde_json::json!({
        "columns": [["id", "int"]], "parameters": {}, "table_type": "VIRTUAL_VIEW",
        "expanded_text": "SELECT `t`.`id` FROM `hms`.`t`",
    });
    let table = state.tables[&("d2".to_owned(), "t".to_owned())].clone();
    state
        .tables
        .insert(("hms".to_owned(), "t".to_owned()), table);
    state
        .tables
        .insert(("d1".to_owned(), "v".to_owned()), view("d1", "v", &entry));
    let server = FakeMetastore::start(state);
    let s = session(&server.address, &[]);
    let (_, rows) = read(&s, "SELECT id FROM hms.d1.v").unwrap();
    assert_eq!(rows, [[Some("20".to_owned())]]);
}

/// A table is asked for once per query, though it is looked for as a view first.
#[test]
fn a_table_is_loaded_with_one_call() {
    let dir = tempfile::tempdir().unwrap();
    let server = FakeMetastore::start(tables(dir.path()));
    let s = session(&server.address, &[]);
    assert_eq!(read(&s, "SELECT id FROM hms.d1.t").unwrap().1.len(), 3);
    let calls = server.state().calls.clone();
    let loads = calls.iter().filter(|c| c.as_str() == "get_table").count();
    assert_eq!(loads, 1, "{calls:?}");
}

/// Views that read each other without end stop at Spark's depth.
#[test]
fn a_chain_of_views_stops_at_the_depth_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = tables(dir.path());
    for i in 0..120 {
        let entry = serde_json::json!({
            "columns": [["id", "int"]], "parameters": {}, "table_type": "VIRTUAL_VIEW",
            "expanded_text": format!("SELECT `id` FROM `d1`.`v{}`", i + 1),
        });
        let name = format!("v{i}");
        let entry = view("d1", &name, &entry);
        state.tables.insert(("d1".to_owned(), name), entry);
    }
    let server = FakeMetastore::start(state);
    let s = session(&server.address, &[]);
    let e = read(&s, "SELECT id FROM hms.d1.v0").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::ViewExceedMaxNestedDepth, "{e}");
}
