// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` columns, properties, comments, partition fields, write order and identifier fields
//! of an Iceberg table through SQL and a declared REST catalog: the committed metadata, Spark's refusals with class and SQLSTATE, the privilege,
//! and rows written before a change read back after it. The metadata of every golden case is
//! compared in krishiv-connectors-iceberg's `alter_tests.rs`.

use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, RecordBatch};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{
    AccessDecision, AccessPolicy, EngineRuntime, Principal, Privilege, Securable, Session,
};

use super::IcebergRestFactory;
use super::write_tests::{Lake, catalog};
use crate::iceberg_rest::test_server::Server;

/// Allows everything but `MODIFY` on tables.
struct ReadOnly;

impl AccessPolicy for ReadOnly {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let denied = matches!(securable, Securable::Table(_)) && privilege == Privilege::Modify;
        Box::pin(async move {
            Ok(if denied {
                AccessDecision::Deny {
                    reason: "read only".to_owned(),
                }
            } else {
                AccessDecision::Allow
            })
        })
    }
}

fn session(server: &Server, policy: Option<Arc<dyn AccessPolicy>>) -> Session {
    lake_session(server, policy, true)
}

/// A session over `server` with `lake` writable (`option.write`) when `write` holds.
fn lake_session(server: &Server, policy: Option<Arc<dyn AccessPolicy>>, write: bool) -> Session {
    let mut setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(IcebergRestFactory))
        .setting("krishiv.catalog.lake.type", "iceberg-rest")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "allowed-prefixes");
    if write {
        setup = setup.setting("krishiv.catalog.lake.option.write", "true");
    }
    let mut b =
        Session::builder().runtime(EngineRuntime::builder().catalogs(setup).build().unwrap());
    if let Some(p) = policy {
        b = b.access_policy(p);
    }
    b.build().unwrap()
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// One value as text; the tests read integers and strings only.
fn cell(c: &ArrayRef, row: usize) -> String {
    if c.is_null(row) {
        return "NULL".to_owned();
    }
    if let Some(v) = c.as_primitive_opt::<Int64Type>() {
        return v.value(row).to_string();
    }
    if let Some(v) = c.as_primitive_opt::<Int32Type>() {
        return v.value(row).to_string();
    }
    if let Some(v) = c.as_string_view_opt() {
        return v.value(row).to_owned();
    }
    match c.as_string_opt::<i32>() {
        Some(v) => v.value(row).to_owned(),
        None => panic!("no text form for {}", c.data_type()),
    }
}

/// The rows of `sql`, every value as text, `NULL` for null, sorted.
fn text(s: &Session, sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    for b in run(s, sql).unwrap() {
        for row in 0..b.num_rows() {
            let cells: Vec<String> = b.columns().iter().map(|c| cell(c, row)).collect();
            out.push(cells.join("|"));
        }
    }
    out.sort();
    out
}

/// The current schema's fields in `lake`.
fn fields(lake: &Mutex<Lake>) -> Vec<serde_json::Value> {
    let m = lake.lock().unwrap().metadata.clone();
    let id = &m["current-schema-id"];
    let schemas = m["schemas"].as_array().unwrap();
    let current = schemas.iter().find(|s| &s["schema-id"] == id).unwrap();
    current["fields"].as_array().unwrap().clone()
}

/// Rows written before each change read back under the new schema by the session that made it:
/// an added column is null, a renamed or widened one keeps its values, and a column dropped and
/// added again under the same name does not show the old values.
#[test]
fn old_rows_read_back_after_each_column_change() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    let all = "SELECT * FROM lake.db.t";
    assert_eq!(text(&s, all), ["1|a", "2|b", "3|c"]);
    run(
        &s,
        "ALTER TABLE lake.db.t ADD COLUMN n INT COMMENT 'a number' FIRST",
    )
    .unwrap();
    assert_eq!(text(&s, all), ["NULL|1|a", "NULL|2|b", "NULL|3|c"]);
    assert_eq!(fields(&lake)[0]["doc"], "a number");
    run(&s, "ALTER TABLE lake.db.t RENAME COLUMN name TO label").unwrap();
    assert_eq!(
        text(&s, "SELECT id, label FROM lake.db.t"),
        ["1|a", "2|b", "3|c"]
    );
    run(&s, "ALTER TABLE lake.db.t ALTER COLUMN n TYPE BIGINT").unwrap();
    assert_eq!(fields(&lake)[0]["type"], "long");
    assert_eq!(text(&s, all), ["NULL|1|a", "NULL|2|b", "NULL|3|c"]);
    run(&s, "ALTER TABLE lake.db.t ALTER COLUMN n AFTER label").unwrap();
    assert_eq!(text(&s, all), ["1|a|NULL", "2|b|NULL", "3|c|NULL"]);
    run(&s, "ALTER TABLE lake.db.t DROP COLUMN label").unwrap();
    assert_eq!(text(&s, all), ["1|NULL", "2|NULL", "3|NULL"]);
    run(&s, "ALTER TABLE lake.db.t ADD COLUMN name STRING").unwrap();
    assert_eq!(text(&s, all), ["1|NULL|NULL", "2|NULL|NULL", "3|NULL|NULL"]);
    let ids: Vec<i64> = fields(&lake)
        .iter()
        .map(|f| f["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [1, 3, 4], "a new name takes a new id");
}

/// Values written as `int` read as `bigint` after the column was widened.
#[test]
fn a_widened_column_keeps_its_values() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = session(&server, None);
    run(&s, "ALTER TABLE lake.db.t ADD COLUMN n INT").unwrap();
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd', 40)").unwrap();
    run(&s, "ALTER TABLE lake.db.t ALTER COLUMN n TYPE BIGINT").unwrap();
    run(&s, "INSERT INTO lake.db.t VALUES (5, 'e', 5000000000)").unwrap();
    assert_eq!(
        text(&s, "SELECT id, n FROM lake.db.t WHERE id > 2"),
        ["3|NULL", "4|40", "5|5000000000"]
    );
    assert_eq!(
        text(&s, "SELECT id FROM lake.db.t WHERE n = 40"),
        ["4"],
        "the old file's 4-byte bounds still prune correctly"
    );
}

#[test]
fn properties_and_comments_are_committed() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    let props = || lake.lock().unwrap().metadata["properties"].clone();
    run(
        &s,
        "ALTER TABLE lake.db.t SET TBLPROPERTIES ('k' = 'v', 'x' = '1')",
    )
    .unwrap();
    assert_eq!(props()["k"], "v");
    run(&s, "ALTER TABLE lake.db.t UNSET TBLPROPERTIES ('k')").unwrap();
    assert!(props().get("k").is_none());
    assert_eq!(props()["x"], "1");
    // Unsetting what is not there changes nothing, so no commit is sent.
    let location = || lake.lock().unwrap().metadata["metadata-log"].clone();
    let before = location();
    run(
        &s,
        "ALTER TABLE lake.db.t UNSET TBLPROPERTIES IF EXISTS ('k')",
    )
    .unwrap();
    assert_eq!(location(), before);
    run(&s, "COMMENT ON TABLE lake.db.t IS 'about t'").unwrap();
    assert_eq!(props()["comment"], "about t");
    run(&s, "ALTER TABLE lake.db.t ALTER COLUMN name COMMENT 'who'").unwrap();
    assert_eq!(fields(&lake)[1]["doc"], "who");
}

/// Spark's refusals through SQL, with class and SQLSTATE; none changes the table.
#[test]
fn refusals_carry_class_and_sqlstate() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    let before = lake.lock().unwrap().metadata.clone();
    for (sql, class, state) in [
        (
            "ALTER TABLE lake.db.t ADD COLUMN name INT",
            "FIELD_ALREADY_EXISTS",
            Some("42710"),
        ),
        (
            "ALTER TABLE lake.db.t ADD COLUMN c INT AFTER nope",
            "FIELD_NOT_FOUND",
            Some("42704"),
        ),
        (
            "ALTER TABLE lake.db.t DROP COLUMN nope",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            Some("42703"),
        ),
        (
            "ALTER TABLE lake.db.t ALTER COLUMN id TYPE INT",
            "NOT_SUPPORTED_CHANGE_COLUMN",
            Some("0A000"),
        ),
        (
            "ALTER TABLE lake.db.t ADD COLUMN c INT NOT NULL",
            "KRISHIV_ICEBERG_ALTER_UNSUPPORTED",
            Some("0A000"),
        ),
        (
            "ALTER TABLE lake.db.t ALTER COLUMN name SET DEFAULT 'x'",
            "KRISHIV_ICEBERG_ALTER_UNSUPPORTED",
            Some("0A000"),
        ),
        (
            "ALTER TABLE lake.db.t SET LOCATION 's3://other/place'",
            "KRISHIV_ICEBERG_ALTER_UNSUPPORTED",
            Some("0A000"),
        ),
        (
            "ALTER TABLE lake.db.t ALTER COLUMN name SET NOT NULL",
            "_LEGACY_ERROR_TEMP_2330",
            None,
        ),
        (
            "ALTER TABLE lake.db.t RENAME TO lake.db.u",
            "UNSUPPORTED_FEATURE.CATALOG_OPERATION",
            Some("0A000"),
        ),
        (
            "ALTER TABLE lake.db.nope ADD COLUMN c INT",
            "TABLE_OR_VIEW_NOT_FOUND",
            Some("42P01"),
        ),
        (
            "ALTER TABLE lake.db.nope ADD PARTITION FIELD id",
            "TABLE_OR_VIEW_NOT_FOUND",
            Some("42P01"),
        ),
        (
            "ALTER TABLE lake.db.t ALTER COLUMN id COMMENT 'a', ID COMMENT 'b'",
            "NOT_SUPPORTED_CHANGE_SAME_COLUMN",
            Some("0A000"),
        ),
        // A default is refused before the repeated name (Spark's order).
        (
            "ALTER TABLE lake.db.t REPLACE COLUMNS (a INT, A INT DEFAULT 4)",
            "UNSUPPORTED_DEFAULT_VALUE.WITHOUT_SUGGESTION",
            Some("0A000"),
        ),
        (
            "ALTER TABLE lake.db.t REPLACE COLUMNS (a INT, A STRING)",
            "COLUMN_ALREADY_EXISTS",
            Some("42711"),
        ),
        (
            "ALTER TABLE lake.db.t ADD PARTITION (id = 1)",
            "INVALID_PARTITION_OPERATION.PARTITION_MANAGEMENT_IS_UNSUPPORTED",
            Some("42601"),
        ),
        (
            "ALTER TABLE lake.db.t DROP PARTITION (id = 1)",
            "INVALID_PARTITION_OPERATION.PARTITION_MANAGEMENT_IS_UNSUPPORTED",
            Some("42601"),
        ),
        (
            "ALTER TABLE lake.db.t ADD PARTITION FIELD days(name)",
            "KRISHIV_ICEBERG_ALTER_UNSUPPORTED",
            Some("0A000"),
        ),
        (
            "ALTER TABLE lake.db.t DROP PARTITION FIELD id",
            "KRISHIV_ICEBERG_ALTER_UNSUPPORTED",
            Some("0A000"),
        ),
        (
            "ALTER TABLE lake.db.t SET IDENTIFIER FIELDS name",
            "KRISHIV_ICEBERG_ALTER_UNSUPPORTED",
            Some("0A000"),
        ),
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(e.error_class().name(), class, "{sql}: {e}");
        assert_eq!(e.sql_state(), state, "{sql}: {e}");
    }
    assert_eq!(lake.lock().unwrap().metadata, before);
}

/// Without `option.write = true` the catalog's tables are read-only: no change is committed, and
/// the error names the option.
#[test]
fn a_read_only_catalog_refuses_every_change() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = lake_session(&server, None, false);
    let before = lake.lock().unwrap().metadata.clone();
    for sql in [
        "ALTER TABLE lake.db.t ADD COLUMN c INT",
        "ALTER TABLE lake.db.t DROP COLUMN name",
        "ALTER TABLE lake.db.t SET TBLPROPERTIES ('k' = 'v')",
        "ALTER TABLE lake.db.t ADD PARTITION FIELD bucket(4, id)",
        "ALTER TABLE lake.db.t WRITE ORDERED BY id",
        "ALTER TABLE lake.db.t SET IDENTIFIER FIELDS id",
        "COMMENT ON TABLE lake.db.t IS 'x'",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{sql}: {e}"
        );
        assert!(e.to_string().contains("option.write = true"), "{sql}: {e}");
    }
    assert_eq!(lake.lock().unwrap().metadata, before);
}

/// `ALTER TABLE` needs `MODIFY` on the table, asked before the catalog is asked for the table;
/// so does the internal procedure behind it, which also checks its argument.
#[test]
fn a_change_needs_the_modify_privilege() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, Some(Arc::new(ReadOnly)));
    let before = lake.lock().unwrap().metadata.clone();
    for sql in [
        "ALTER TABLE lake.db.t ADD COLUMN c INT",
        "ALTER TABLE lake.db.nope ADD COLUMN c INT",
        "ALTER TABLE lake.db.t SET TBLPROPERTIES ('k' = 'v')",
        "ALTER TABLE lake.db.t ADD PARTITION FIELD bucket(4, id)",
        "ALTER TABLE lake.db.t WRITE ORDERED BY id",
        "ALTER TABLE lake.db.t SET IDENTIFIER FIELDS id",
        "COMMENT ON TABLE lake.db.t IS 'x'",
        "CALL lake.system.__alter_table('db.t', '[]')",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInsufficientPermissions,
            "{sql}: {e}"
        );
    }
    let writer = session(&server, None);
    for changes in ["", "{}", "[{\"nope\": 1}]"] {
        let sql = format!("CALL lake.system.__alter_table('db.t', '{changes}')");
        let e = run(&writer, &sql).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivIcebergProcedureArgument,
            "{sql}: {e}"
        );
    }
    assert_eq!(lake.lock().unwrap().metadata, before);
}

/// A namespace with the catalog's name is that namespace, not the catalog again: the statement does not reach `db.t`.
/// A name without a namespace names no table.
#[test]
fn a_namespace_named_as_the_catalog_is_not_dropped_from_the_name() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    let before = lake.lock().unwrap().metadata.clone();
    for sql in [
        "ALTER TABLE lake.lake.db.t ADD COLUMN c INT",
        "ALTER TABLE lake.lake.t ADD COLUMN c INT",
        "ALTER TABLE lake.lake.db.t CREATE BRANCH b",
        "ALTER TABLE lake.lake.t CREATE BRANCH b",
        // Without a current namespace `t` is `lake.t`.
        "USE lake",
        "ALTER TABLE t ADD COLUMN c INT",
        "ALTER TABLE t CREATE BRANCH b",
    ] {
        if sql.starts_with("USE") {
            run(&s, sql).unwrap();
            continue;
        }
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::TableOrViewNotFound,
            "{sql}: {e}"
        );
    }
    assert_eq!(lake.lock().unwrap().metadata, before);
}

/// A cached table shows the change: its cache entry is dropped.
#[test]
fn a_cached_table_is_read_again_after_a_change() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = session(&server, None);
    let all = "SELECT * FROM lake.db.t";
    run(&s, "CACHE TABLE lake.db.t").unwrap();
    assert_eq!(text(&s, all), ["1|a", "2|b", "3|c"]);
    run(&s, "ALTER TABLE lake.db.t ADD COLUMN n INT").unwrap();
    assert_eq!(text(&s, all), ["1|a|NULL", "2|b|NULL", "3|c|NULL"]);
}

/// Escapes in a property's value, dots in its key and in a quoted column name, and `COMMENT ... IS NULL`.
#[test]
fn quoted_names_and_values_arrive_as_written() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    let props = || lake.lock().unwrap().metadata["properties"].clone();
    run(
        &s,
        r"ALTER TABLE lake.db.t SET TBLPROPERTIES (a.b.c = 'it\'s', 'd.e' = 'x\ty')",
    )
    .unwrap();
    assert_eq!(props()["a.b.c"], "it's");
    assert_eq!(props()["d.e"], "x\ty");
    run(&s, "ALTER TABLE lake.db.t ADD COLUMN `x.y` INT").unwrap();
    assert_eq!(fields(&lake)[2]["name"], "x.y");
    run(&s, "COMMENT ON TABLE lake.db.t IS 'c'").unwrap();
    run(&s, "COMMENT ON TABLE lake.db.t IS NULL").unwrap();
    assert_eq!(props()["comment"], "");
}

/// The entry of `list` (`partition-specs`, `sort-orders`) whose `id_key` is the table's `default_key`.
fn default_entry(
    lake: &Mutex<Lake>,
    list: &str,
    id_key: &str,
    default_key: &str,
) -> serde_json::Value {
    let m = lake.lock().unwrap().metadata.clone();
    let entries = m[list].as_array().unwrap();
    let current = entries.iter().find(|e| e[id_key] == m[default_key]);
    current.unwrap().clone()
}

/// The names of the default partition spec's fields.
fn partition_names(lake: &Mutex<Lake>) -> Vec<String> {
    let spec = default_entry(lake, "partition-specs", "spec-id", "default-spec-id");
    let fields = spec["fields"].as_array().unwrap().iter();
    fields
        .map(|f| f["name"].as_str().unwrap().to_owned())
        .collect()
}

/// Partition fields are added, replaced and dropped; rows written under each spec read back
/// together.
#[test]
fn rows_of_every_partition_spec_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    run(
        &s,
        "ALTER TABLE lake.db.t ADD PARTITION FIELD bucket(4, id)",
    )
    .unwrap();
    assert_eq!(partition_names(&lake), ["id_bucket_4"]);
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'dd')").unwrap();
    run(
        &s,
        "ALTER TABLE lake.db.t REPLACE PARTITION FIELD id_bucket_4 WITH truncate(1, name) AS initial",
    )
    .unwrap();
    assert_eq!(partition_names(&lake), ["initial"]);
    run(&s, "INSERT INTO lake.db.t VALUES (5, 'ee')").unwrap();
    run(&s, "ALTER TABLE lake.db.t DROP PARTITION FIELD initial").unwrap();
    assert!(partition_names(&lake).is_empty());
    run(&s, "INSERT INTO lake.db.t VALUES (6, 'ff')").unwrap();
    assert_eq!(
        text(&s, "SELECT * FROM lake.db.t"),
        ["1|a", "2|b", "3|c", "4|dd", "5|ee", "6|ff"]
    );
    assert_eq!(
        text(&s, "SELECT id FROM lake.db.t WHERE id = 4 OR name = 'ee'"),
        ["4", "5"],
        "pruning reads each file under its own spec"
    );
}

/// `WRITE ..` sets the sort order and `write.distribution-mode`; a local order leaves the mode.
#[test]
fn write_order_sets_the_order_and_the_distribution() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    // Each sort field as `source id, direction, null order`, then the distribution mode.
    let state = || {
        let order = default_entry(&lake, "sort-orders", "order-id", "default-sort-order-id");
        let fields: Vec<String> = order["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                let word = |key: &str| f[key].as_str().unwrap().to_owned();
                format!(
                    "{} {} {}",
                    f["source-id"],
                    word("direction"),
                    word("null-order")
                )
            })
            .collect();
        let mode = lake.lock().unwrap().metadata["properties"]["write.distribution-mode"].clone();
        (fields.join(", "), mode.as_str().map(str::to_owned))
    };
    for (write, order, mode) in [
        ("LOCALLY ORDERED BY name", "2 asc nulls-first", None),
        (
            "ORDERED BY name DESC, id ASC NULLS LAST",
            "2 desc nulls-last, 1 asc nulls-last",
            Some("range"),
        ),
        ("LOCALLY ORDERED BY id", "1 asc nulls-first", Some("range")),
        ("DISTRIBUTED BY PARTITION", "", Some("hash")),
        (
            "DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id",
            "1 asc nulls-first",
            Some("hash"),
        ),
        ("UNORDERED", "", Some("none")),
    ] {
        run(&s, &format!("ALTER TABLE lake.db.t WRITE {write}")).unwrap();
        assert_eq!(
            state(),
            (order.to_owned(), mode.map(str::to_owned)),
            "WRITE {write}"
        );
    }
}

/// Identifier fields are set and dropped; a column that is one cannot be replaced away.
#[test]
fn identifier_fields_guard_their_columns() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    let identifiers = || {
        let schema = default_entry(&lake, "schemas", "schema-id", "current-schema-id");
        let ids = schema["identifier-field-ids"].as_array().cloned();
        ids.unwrap_or_default()
    };
    run(&s, "ALTER TABLE lake.db.t SET IDENTIFIER FIELDS id").unwrap();
    assert_eq!(identifiers(), [1]);
    let replace = "ALTER TABLE lake.db.t REPLACE COLUMNS (id BIGINT, extra STRING)";
    let e = run(&s, replace).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergAlterUnsupported,
        "{e}"
    );
    assert!(
        e.to_string().contains("Cannot delete identifier field 1"),
        "{e}"
    );
    run(&s, "ALTER TABLE lake.db.t DROP IDENTIFIER FIELDS id").unwrap();
    assert!(identifiers().is_empty());
    // The new columns take new ids, so the old values are not shown under the old name.
    run(&s, replace).unwrap();
    assert_eq!(
        text(&s, "SELECT * FROM lake.db.t"),
        ["NULL|NULL", "NULL|NULL", "NULL|NULL"]
    );
}

/// Several columns in one `ALTER COLUMN` change in one commit.
#[test]
fn several_columns_change_in_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, None);
    let commits = || {
        let log = lake.lock().unwrap().metadata["metadata-log"].clone();
        log.as_array().map_or(0, Vec::len)
    };
    let before = commits();
    run(
        &s,
        "ALTER TABLE lake.db.t ALTER COLUMN id COMMENT 'key', name COMMENT 'who'",
    )
    .unwrap();
    assert_eq!(commits(), before + 1);
    let docs: Vec<_> = fields(&lake).iter().map(|f| f["doc"].clone()).collect();
    assert_eq!(docs, ["key", "who"]);
}
