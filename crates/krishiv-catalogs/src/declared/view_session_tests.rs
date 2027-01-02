// SPDX-License-Identifier: Apache-2.0
//! Views of a declared `sql` catalog read through a session, step by step against what Spark 4.1.0
//! with Iceberg 1.12.0 answered (`tests/fixtures/iceberg-1.12.0/view-spark-4.1.0.json`). The view
//! documents Spark wrote are installed in the catalog file as its `CREATE VIEW` left them.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Decimal128Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use krishiv_connectors_iceberg::testing::write_batch;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Securable, Session};
use serde_json::Value;

use super::dml_tests::DeniesTables;
use super::sql_tests::{class, ns, run, session, uri};
use super::view_tests::GOLDEN;
use crate::declared::IcebergSqlFactory;
use crate::iceberg_sql::IcebergSqlCatalog;

/// Where the golden run kept its warehouse.
pub(super) const WAREHOUSE: &str = "/tmp/view-wh";

/// The golden cases a reader of views answers; the others create, replace, alter or rename one.
const CASES: &[&str] = &[
    "create",
    "create_columns_comment_properties",
    "describe_plain",
    "create_in_current_catalog",
    "create_other_namespace_same_catalog",
    "create_star",
    "create_nested_types",
    "names_reader_namespace_ignored",
    "names_two_parts",
    "names_temp_view_in_text_ignored",
    "names_temp_view_wins",
    "names_cte",
    "names_cte_nested",
    "names_outer_cte_ignored",
    "names_subqueries",
    "names_view_in_view",
    "names_join_and_alias",
    "names_iceberg_function",
    "names_iceberg_function_unqualified",
    "names_metadata_table",
    "schema_dropped_column",
    "schema_dropped_table",
    "schema_widened_column",
    "schema_renamed_column",
    "schema_renamed_star",
    "schema_mode_values",
    "schema_case",
    "dialect_trino_only",
    "dialect_first_wins",
    "dialect_spark_wins",
    "dialect_unparsable",
    "dialect_statement",
    "foreign_default_namespace",
    "foreign_default_catalog",
    "foreign_unknown_catalog",
    "foreign_too_few_columns",
    "foreign_too_many_columns",
    "foreign_order_by_position",
    "foreign_not_up_castable",
    "foreign_cast_ok",
    "foreign_up_cast",
    "foreign_required_field",
    "foreign_self_reference",
    "foreign_cycle",
    "show_views",
    "view_as_table",
];

/// Steps answered otherwise than by Spark 4.1.0: the case, its SQL, and Krishiv's error class with a
/// part of its message.
///
/// `foreign_cycle`: for views `v` and `w` that read each other, Spark 4.1.0 names `w` and Spark 4.0.0 names `v`.
/// Krishiv names the view whose second read closes the cycle in every version. Iceberg's SQL functions
/// and metadata tables are not yet readable inside a view. `SHOW VIEWS IN cat.nope` lists, in the golden
/// run, views an earlier case left in a namespace its reset did not clear. Every other step is a refusal
/// in Krishiv, where Spark refuses with another class, fails internally, or (`DELETE` and `UPDATE` of a
/// view) reaches the table the view reads.
const DEVIATIONS: &[(&str, &str, &str, &str)] = &[
    (
        "foreign_cycle",
        "SELECT * FROM cat.db.v",
        "_LEGACY_ERROR_TEMP_1321",
        "Invalid view name: cat.db.v.",
    ),
    (
        "create_columns_comment_properties",
        "SHOW COLUMNS IN cat.db.v",
        "KRISHIV_UNSUPPORTED_FEATURE",
        "this command on a table of the catalog `cat`",
    ),
    (
        "names_iceberg_function",
        "SELECT * FROM cat.db.v",
        "UNRESOLVED_ROUTINE",
        "`cat`.`system`.`bucket`",
    ),
    (
        "names_iceberg_function_unqualified",
        "SELECT * FROM cat.db.v",
        "UNRESOLVED_ROUTINE",
        "`system`.`bucket`",
    ),
    (
        "names_metadata_table",
        "SELECT * FROM cat.db.v",
        "KRISHIV_CATALOG_TABLE_UNSUPPORTED",
        "metadata table `snapshots`",
    ),
    (
        "schema_mode_values",
        "SET `spark.sql.iceberg.view.schema-binding-mode`=nope",
        "INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS",
        "'nope'",
    ),
    (
        "show_views",
        "SHOW VIEWS IN cat",
        "SCHEMA_NOT_FOUND",
        "`cat`",
    ),
    (
        "show_views",
        "SHOW VIEWS IN cat.nope",
        "SCHEMA_NOT_FOUND",
        "`cat`.`nope`",
    ),
    (
        "view_as_table",
        "DELETE FROM cat.db.v WHERE a = 1",
        "TABLE_OR_VIEW_NOT_FOUND",
        "`cat`.`db`.`v`",
    ),
    (
        "view_as_table",
        "UPDATE cat.db.v SET a = 1",
        "TABLE_OR_VIEW_NOT_FOUND",
        "`cat`.`db`.`v`",
    ),
    (
        "view_as_table",
        "SELECT * FROM cat.db.v VERSION AS OF 1",
        "UNSUPPORTED_FEATURE.TIME_TRAVEL",
        "`cat`.`db`.`v`",
    ),
    (
        "view_as_table",
        "REFRESH TABLE cat.db.v",
        "TABLE_OR_VIEW_NOT_FOUND",
        "`cat`.`db`.`v`",
    ),
    (
        "view_as_table",
        "ANALYZE TABLE cat.db.v COMPUTE STATISTICS",
        "KRISHIV_UNSUPPORTED_FEATURE",
        "this command on a table of the catalog `cat`",
    ),
];

fn ints(values: &[i32]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn table(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, c)| (n, c, true)))
        .unwrap()
}

/// The catalog `cat` of the golden run: `cat.db.t`, `cat.db2.t` and the views installed so far.
pub(super) struct World {
    pub(super) dir: tempfile::TempDir,
    pub(super) session: Session,
}

impl World {
    fn new() -> Self {
        Self::with_settings(|_| Vec::new())
    }

    /// The same catalog declared with the further settings `more` gives for its directory.
    pub(super) fn with_settings(more: impl Fn(&Path) -> Vec<(&'static str, String)>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let file = IcebergSqlCatalog::open("cat", "cat", &path.join("catalog.db")).unwrap();
        for (name, a, b) in [
            ("db", &[1, 2][..], &["x", "y"][..]),
            ("db2", &[10][..], &["other"][..]),
        ] {
            let written = write_batch(
                &path.join(name),
                name,
                &table(vec![("a", ints(a)), ("b", strings(b))]),
            )
            .unwrap();
            file.create_namespace(&ns(&[name]), &BTreeMap::new())
                .unwrap();
            file.register_table(&ns(&[name]), "t", &written.metadata_location)
                .unwrap();
        }
        connection(path)
            .execute_batch("ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5)")
            .unwrap();
        let mut settings = vec![
            ("krishiv.catalog.cat.type", "sql".to_owned()),
            ("krishiv.catalog.cat.uri", uri(path)),
        ];
        settings.extend(more(path));
        let settings: Vec<_> = settings.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let session = session(DeclMode::Embedded, &settings, &[]);
        Self { dir, session }
    }

    /// Leaves exactly the views of `views` (`db.v` → document) in the catalog.
    pub(super) fn install(&self, views: &Value) {
        let path = self.dir.path();
        let db = connection(path);
        db.execute("DELETE FROM iceberg_tables WHERE iceberg_type = 'VIEW'", [])
            .unwrap();
        for (i, (name, document)) in views.as_object().unwrap().iter().enumerate() {
            let mut document = document.clone();
            document["view-uuid"] = format!("9c12d441-03fe-4693-9a96-a0705ddf69{i:02}").into();
            let text = document
                .to_string()
                .replace(WAREHOUSE, path.to_str().unwrap());
            let at = path.join(format!("{name}.metadata.json"));
            std::fs::write(&at, text).unwrap();
            let (namespace, view) = name.rsplit_once('.').unwrap();
            db.execute(
                "INSERT INTO iceberg_tables VALUES ('cat', ?1, ?2, ?3, null, 'VIEW')",
                [namespace, view, &format!("file://{}", at.display())],
            )
            .unwrap();
        }
    }

    /// Does to `cat.db.t` what the golden run's DDL step did, as another writer would.
    pub(super) fn change_table(&self, sql: &str) {
        let (a, b) = (ints(&[1, 2]), strings(&["x", "y"]));
        let db = connection(self.dir.path());
        let batch = match sql {
            "DROP TABLE cat.db.t" => {
                let gone = db
                    .execute(
                        "DELETE FROM iceberg_tables WHERE table_namespace = 'db' AND table_name = 't'",
                        [],
                    )
                    .unwrap();
                assert_eq!(gone, 1);
                return;
            }
            "ALTER TABLE cat.db.t ADD COLUMN z INT" => {
                let z: ArrayRef = Arc::new(Int32Array::from(vec![None, None]));
                table(vec![("a", a), ("b", b), ("z", z)])
            }
            "ALTER TABLE cat.db.t DROP COLUMN b" => table(vec![("a", a)]),
            "ALTER TABLE cat.db.t RENAME COLUMN b TO bb" => table(vec![("a", a), ("bb", b)]),
            "ALTER TABLE cat.db.t ALTER COLUMN a TYPE bigint" => {
                let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
                table(vec![("a", a), ("b", b)])
            }
            other => panic!("no stand-in for {other}"),
        };
        let written = write_batch(&self.dir.path().join("changed"), "db", &batch).unwrap();
        let changed = db
            .execute(
                "UPDATE iceberg_tables SET metadata_location = ?1 \
                 WHERE table_namespace = 'db' AND table_name = 't'",
                [&written.metadata_location],
            )
            .unwrap();
        assert_eq!(changed, 1);
    }

    /// The rows of `sql` as the golden file prints them, with its warehouse path.
    pub(super) fn answer(&self, sql: &str) -> Answer {
        let batches = match run(&self.session, sql) {
            Ok(batches) => batches,
            Err(e) => return Answer::Error(class(&e).to_owned(), e.to_string()),
        };
        let here = self.dir.path().to_str().unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                rows.push(
                    batch
                        .columns()
                        .iter()
                        .map(|c| cell(c, row).map(|v| v.replace(here, WAREHOUSE)))
                        .collect(),
                );
            }
        }
        let names = batches.first().map(|b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        });
        Answer::Rows(names, rows)
    }
}

pub(super) fn connection(dir: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(dir.join("catalog.db")).unwrap()
}

/// One value as Python's `str` prints it.
fn cell(column: &ArrayRef, row: usize) -> Option<String> {
    if column.is_null(row) {
        return None;
    }
    Some(if let Some(v) = column.as_primitive_opt::<Int32Type>() {
        v.value(row).to_string()
    } else if let Some(v) = column.as_primitive_opt::<Int64Type>() {
        v.value(row).to_string()
    } else if let Some(v) = column.as_string_opt::<i32>() {
        v.value(row).to_owned()
    } else if let Some(v) = column.as_string_view_opt() {
        v.value(row).to_owned()
    } else if let Some(v) = column.as_boolean_opt() {
        if v.value(row) { "True" } else { "False" }.to_owned()
    } else {
        nested_cell(column, row)
    })
}

/// One value as Python's `repr` prints it, which is how `str` prints what is inside a nested value.
fn nested_cell(column: &ArrayRef, row: usize) -> String {
    if column.is_null(row) {
        return "None".to_owned();
    }
    if let Some(v) = column.as_struct_opt() {
        let fields: Vec<_> = v
            .column_names()
            .iter()
            .zip(v.columns())
            .map(|(name, c)| format!("{name}={}", nested_cell(c, row)))
            .collect();
        format!("Row({})", fields.join(", "))
    } else if let Some(v) = column.as_list_opt::<i32>() {
        let items = v.value(row);
        let items: Vec<_> = (0..items.len()).map(|i| nested_cell(&items, i)).collect();
        format!("[{}]", items.join(", "))
    } else if let Some(v) = column.as_map_opt() {
        let entries = v.value(row);
        let (keys, values) = (entries.column(0), entries.column(1));
        let entries: Vec<_> = (0..entries.len())
            .map(|i| format!("{}: {}", nested_cell(keys, i), nested_cell(values, i)))
            .collect();
        format!("{{{}}}", entries.join(", "))
    } else if let Some(v) = column.as_primitive_opt::<Decimal128Type>() {
        format!("Decimal('{}')", v.value_as_string(row))
    } else if column.as_string_opt::<i32>().is_some() || column.as_string_view_opt().is_some() {
        format!("'{}'", cell(column, row).unwrap())
    } else if column.as_primitive_opt::<Int32Type>().is_some()
        || column.as_primitive_opt::<Int64Type>().is_some()
        || column.as_boolean_opt().is_some()
    {
        cell(column, row).unwrap()
    } else {
        panic!("no text for {:?}", column.data_type())
    }
}

#[derive(Debug, PartialEq)]
pub(super) enum Answer {
    /// Column names (absent when no batch came back) and rows.
    Rows(Option<Vec<String>>, Vec<Vec<Option<String>>>),
    /// Error class and message.
    Error(String, String),
}

/// What the golden step answered. The class is the empty string where Spark's error had none.
pub(super) fn expected(step: &Value) -> Answer {
    if let Some(error) = step.get("error") {
        let text = |key: &str| error[key].as_str().unwrap_or_default().to_owned();
        return Answer::Error(text("condition"), text("message"));
    }
    let result = &step["result"];
    let names = result["schema"].as_array().unwrap();
    let rows = result["rows"].as_array().unwrap();
    Answer::Rows(
        Some(
            names
                .iter()
                .map(|c| c[0].as_str().unwrap().to_owned())
                .collect(),
        ),
        rows.iter()
            .map(|r| {
                let cells = r.as_array().unwrap().iter();
                cells.map(|v| v.as_str().map(str::to_owned)).collect()
            })
            .collect(),
    )
}

pub(super) fn same(expected: &Answer, got: &Answer) -> bool {
    match (expected, got) {
        (Answer::Rows(names, rows), Answer::Rows(got_names, got_rows)) => {
            rows == got_rows && (got_names.is_none() || names == got_names)
        }
        // The other classes' messages end in Spark's own plan text; this one is only the view's name.
        (Answer::Error(class, message), Answer::Error(got, got_message)) => {
            class == got
                && (class != "_LEGACY_ERROR_TEMP_1321" || got_message.contains(message.as_str()))
        }
        _ => false,
    }
}

/// Runs the steps of golden case `case` and writes each answer that is not Spark's to `diffs`.
fn replay(case: &Value, diffs: &mut String) {
    let id = case["id"].as_str().unwrap();
    let world = World::new();
    for step in case["steps"].as_array().unwrap() {
        let sql = step["sql"].as_str().unwrap_or_default();
        if let Some(views) = step.get("views") {
            world.install(views);
            continue;
        }
        if sql.starts_with("ALTER TABLE cat.db.t ") || sql == "DROP TABLE cat.db.t" {
            world.change_table(sql);
            continue;
        }
        let (want, got) = (expected(step), world.answer(sql));
        let same_as_listed = match DEVIATIONS.iter().find(|d| d.0 == id && d.1 == sql) {
            Some((.., class, part)) => {
                assert!(!same(&want, &got), "{id}: no longer a deviation: {sql}");
                matches!(&got, Answer::Error(c, m) if c == class && m.contains(part))
            }
            // The golden run's `SET` of a value Krishiv refuses, so the mode is still `binding`.
            None if id == "schema_mode_values"
                && matches!(&want, Answer::Error(c, _) if c.is_empty()) =>
            {
                matches!(&got, Answer::Rows(_, rows) if rows.len() == 2)
            }
            None => same(&want, &got),
        };
        if !same_as_listed {
            writeln!(
                diffs,
                "{id}: {sql}\n  Spark:   {want:?}\n  Krishiv: {got:?}"
            )
            .unwrap();
        }
    }
}

#[test]
fn a_session_answers_the_view_reads_of_the_golden_run_as_spark_does() {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let cases = golden["cases"].as_array().unwrap();
    let mut diffs = String::new();
    for id in CASES {
        let case = cases.iter().find(|c| c["id"] == *id);
        replay(case.unwrap_or_else(|| panic!("no case {id}")), &mut diffs);
    }
    assert!(diffs.is_empty(), "answers that differ from Spark:\n{diffs}");
}

#[test]
fn a_view_is_dropped_only_from_a_catalog_declared_with_write() {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let views = golden["cases"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|case| case["steps"].as_array().unwrap())
        .find_map(|step| step.get("views").filter(|v| v.get("db.v").is_some()))
        .unwrap();
    let option_write = |value: Option<&str>| -> Vec<(&'static str, String)> {
        value
            .map(|v| ("krishiv.catalog.cat.option.write", v.to_owned()))
            .into_iter()
            .collect()
    };
    let stored = |world: &World| -> i64 {
        connection(world.dir.path())
            .query_row(
                "SELECT count(*) FROM iceberg_tables WHERE iceberg_type = 'VIEW' AND table_name = 'v'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    for write in [None, Some("false")] {
        let world = World::with_settings(|_| option_write(write));
        world.install(views);
        let Answer::Error(class, text) = world.answer("DROP VIEW cat.db.v") else {
            panic!("dropped with option.write = {write:?}");
        };
        assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{text}");
        assert_eq!(stored(&world), 1);
    }
    let world = World::with_settings(|_| option_write(Some("true")));
    world.install(views);
    if let Answer::Error(class, text) = world.answer("DROP VIEW cat.db.v") {
        panic!("{class}: {text}");
    }
    assert_eq!(stored(&world), 0);
}

/// The first column of `sql`'s rows.
fn first_column(world: &World, sql: &str) -> Vec<Option<String>> {
    match world.answer(sql) {
        Answer::Rows(_, rows) => rows.into_iter().map(|row| row[0].clone()).collect(),
        Answer::Error(class, text) => panic!("{sql}: {class}: {text}"),
    }
}

fn stored_view() -> Value {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    golden["cases"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|case| case["steps"].as_array().unwrap())
        .find_map(|step| step.get("views").filter(|v| v.get("db.v").is_some()))
        .unwrap()
        .clone()
}

/// `DESCRIBE` asks the right on the table of the name before it looks the name up, for a view too,
/// so a principal without it learns nothing of what the name is.
#[test]
fn describe_asks_the_table_named_right_before_it_looks_the_name_up() {
    let mut world = World::new();
    world.install(&stored_view());
    let mut setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(IcebergSqlFactory));
    for (k, v) in [
        ("krishiv.catalog.cat.type", "sql".to_owned()),
        ("krishiv.catalog.cat.uri", uri(world.dir.path())),
    ] {
        setup = setup.setting(k, v);
    }
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let policy = DeniesTables(|on, _| matches!(on, Securable::Table(_)));
    world.session = Session::builder()
        .runtime(runtime)
        .access_policy(Arc::new(policy))
        .build()
        .unwrap();
    for name in ["cat.db.v", "cat.db.t", "cat.db.nope"] {
        let e = run(&world.session, &format!("DESCRIBE {name}")).unwrap_err();
        assert_eq!(class(&e), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{name}: {e}");
    }
}

/// `global_temp.v` and `session.v` are temporary views also when the current catalog is a declared
/// one, with or without a table of the catalog under those names.
#[test]
fn describe_resolves_temporary_views_before_the_current_declared_catalog() {
    let world = World::new();
    for sql in [
        "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 1 AS g",
        "CREATE TEMPORARY VIEW w AS SELECT 1 AS s",
        "USE cat",
    ] {
        run(&world.session, sql).unwrap();
    }
    let check = || {
        for (sql, column) in [
            ("DESCRIBE global_temp.v", "g"),
            ("DESCRIBE EXTENDED global_temp.v", "g"),
            ("DESCRIBE session.w", "s"),
        ] {
            assert_eq!(
                first_column(&world, sql).first(),
                Some(&Some(column.to_owned())),
                "{sql}"
            );
        }
    };
    check();
    let path = world.dir.path();
    let file = IcebergSqlCatalog::open("cat", "cat", &path.join("catalog.db")).unwrap();
    for (namespace, name) in [("global_temp", "v"), ("session", "w")] {
        let written = write_batch(
            &path.join(namespace),
            namespace,
            &table(vec![("a", ints(&[1]))]),
        )
        .unwrap();
        file.create_namespace(&ns(&[namespace]), &BTreeMap::new())
            .unwrap();
        file.register_table(&ns(&[namespace]), name, &written.metadata_location)
            .unwrap();
    }
    check();
}
