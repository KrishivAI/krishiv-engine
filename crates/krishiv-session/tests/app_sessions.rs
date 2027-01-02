// SPDX-License-Identifier: Apache-2.0
//! An app session (DP-E2): a session whose principal has an acting app reads and writes rows under
//! the principal's grants, and changes no catalog object, grant, managed setting or schema, even
//! where the person it acts for owns everything.
#![cfg(test)]
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{AllowAll, EngineRuntime, Principal, PrincipalKind, Session};

const MODE: &str = "KRISHIV_SESSION_MODE_NOT_ALLOWED";

fn run(s: &Session, sql: &str) -> Result<usize, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
        .map(|b| b.iter().map(arrow_array::RecordBatch::num_rows).sum())
}

fn ok(s: &Session, sql: &str) -> usize {
    run(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// `r` is the app mode's refusal.
fn is_refusal<T>(r: Result<T, KrishivError>, what: &str) {
    let e = r.err().unwrap_or_else(|| panic!("{what}: ran"));
    assert_eq!(e.error_class().name(), MODE, "{what}: {e}");
    assert!(e.to_string().contains("app"), "{what}: names the mode: {e}");
}

fn refused(s: &Session, sql: &str) {
    is_refusal(run(s, sql), sql);
}

fn ana() -> Principal {
    Principal::new("ana", PrincipalKind::User)
}

struct Fixture {
    dir: tempfile::TempDir,
    /// The person's own session: may do everything.
    person: Session,
    /// The same person, with an app acting.
    app: Session,
}

impl Fixture {
    fn new() -> Self {
        Self::with(&[])
    }

    fn with(config: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = EngineRuntime::builder().config(
            "spark.sql.warehouse.dir",
            dir.path().join("wh").to_str().unwrap(),
        );
        for (k, v) in config {
            rt = rt.config(*k, *v);
        }
        let base = Session::builder()
            .runtime(rt.build().unwrap())
            .build()
            .unwrap();
        let person = base.new_session_as(ana(), Arc::new(AllowAll));
        let app = base.new_session_as(ana().with_acting_app("sales"), Arc::new(AllowAll));
        ok(&person, "CREATE TABLE t (a INT, b STRING) USING parquet");
        ok(&person, "INSERT INTO t VALUES (1, 'x'), (2, 'y')");
        ok(&person, "CREATE VIEW v AS SELECT a FROM t");
        Self { dir, person, app }
    }

    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).to_str().unwrap().to_owned()
    }
}

#[test]
fn it_reads_and_writes_rows_and_keeps_its_own_state() {
    let f = Fixture::new();
    assert!(f.app.is_app());
    assert!(!f.person.is_app());
    assert_eq!(ok(&f.app, "SELECT * FROM t"), 2);
    assert_eq!(ok(&f.app, "SELECT * FROM v"), 2);
    ok(&f.app, "INSERT INTO t VALUES (3, 'z')");
    ok(&f.app, "INSERT OVERWRITE t VALUES (2, 'y'), (3, 'z')");
    assert_eq!(ok(&f.person, "SELECT * FROM t"), 2);
    ok(&f.app, "SET spark.sql.shuffle.partitions = 3");
    ok(&f.app, "CREATE TEMPORARY VIEW mine AS SELECT 1 AS one");
    assert_eq!(ok(&f.app, "SELECT * FROM mine"), 1);
    // `DROP VIEW` of its own temporary view, not of a stored one.
    ok(&f.app, "DROP VIEW mine");
    refused(&f.app, "DROP VIEW v");
    ok(&f.app, "EXPLAIN SELECT * FROM t");
}

#[test]
fn a_statement_that_changes_the_catalog_is_refused() {
    let f = Fixture::new();
    let before = (ok(&f.person, "SHOW TABLES"), ok(&f.person, "SHOW SCHEMAS"));
    for sql in [
        "CREATE TABLE n (a INT) USING parquet",
        "CREATE TABLE n USING parquet AS SELECT * FROM t",
        "DROP TABLE t",
        "DROP TABLE IF EXISTS absent",
        "ALTER TABLE t ADD COLUMNS (c INT)",
        "ALTER TABLE t RENAME TO t2",
        "CREATE VIEW w AS SELECT 1 AS one",
        "CREATE OR REPLACE VIEW v AS SELECT 1 AS one",
        "CREATE SCHEMA s",
        "DROP SCHEMA default",
        "GRANT SELECT ON TABLE t TO USER:bob",
        "TRUNCATE TABLE t",
        "ANALYZE TABLE t COMPUTE STATISTICS",
        "CLEAR CACHE",
        "REFRESH TABLE t",
        "EXPLAIN ANALYZE TRUNCATE TABLE t",
        "EXECUTE IMMEDIATE 'DROP TABLE t'",
    ] {
        refused(&f.app, sql);
    }
    let after = (ok(&f.person, "SHOW TABLES"), ok(&f.person, "SHOW SCHEMAS"));
    assert_eq!(before, after);
    assert_eq!(ok(&f.person, "SELECT a, b FROM t"), 2);
}

/// The control of the test above: the person's rights do not change.
#[test]
fn the_person_is_not_limited() {
    let f = Fixture::new();
    ok(&f.person, "CREATE TABLE n USING parquet AS SELECT * FROM t");
    ok(&f.person, "TRUNCATE TABLE n");
    ok(&f.person, "ALTER TABLE n ADD COLUMNS (c INT)");
    ok(&f.person, "DROP TABLE n");
    ok(&f.person, "DROP VIEW v");
    block_on(f.person.table("t").create_global_temp_view("g")).unwrap();
}

#[test]
fn a_dataframe_write_changes_rows_only() {
    let f = Fixture::new();
    let df = || f.app.table("t");
    block_on(df().write().insert_into("t")).unwrap();
    assert_eq!(ok(&f.person, "SELECT * FROM t"), 4);
    block_on(df().write_to_table("t").append()).unwrap();
    assert_eq!(ok(&f.person, "SELECT * FROM t"), 8);

    // `saveAsTable` may create the table, whatever its mode.
    for mode in ["append", "overwrite", "ignore", "error"] {
        for table in ["t", "n"] {
            is_refusal(
                block_on(df().write().mode(mode).save_as_table(table)),
                &format!("saveAsTable {table} {mode}"),
            );
        }
    }
    is_refusal(block_on(df().write_to_table("n").create()), "V2 create");

    let out = f.path("out");
    is_refusal(block_on(df().write().save(&out)), "save to a path");
    assert!(!std::path::Path::new(&out).exists());
}

#[test]
fn a_write_that_changes_the_schema_is_refused() {
    let f = Fixture::new();
    for key in ["mergeSchema", "MERGESCHEMA", "overwriteSchema"] {
        for value in ["true", "TRUE", "yes"] {
            let what = format!("{key}={value}");
            let w = || f.app.table("t").write().option(key, value);
            is_refusal(block_on(w().insert_into("t")), &what);
            let w = f.app.table("t").write_to_table("t").option(key, value);
            is_refusal(block_on(w.append()), &what);
            let w = f.app.table("t").write_to_table("t").option(key, value);
            is_refusal(block_on(w.overwrite("true")), &format!("{what}, overwrite"));
        }
    }
    let w = f.app.table("t").write().option("mergeSchema", "False");
    block_on(w.insert_into("t")).unwrap();
}

#[test]
fn schema_evolution_cannot_be_switched_on() {
    let f = Fixture::new();
    let key = "spark.databricks.delta.schema.autoMerge.enabled";
    is_refusal(f.app.conf().set(key, "true"), "conf().set");
    refused(&f.app, &format!("SET {key} = true"));
}

#[test]
fn views_and_checkpoints_stay_in_the_session() {
    let f = Fixture::new();
    let df = f.app.table("t");
    block_on(df.create_or_replace_temp_view("mine")).unwrap();
    is_refusal(block_on(df.create_global_temp_view("g")), "global view");
    is_refusal(
        block_on(df.create_or_replace_global_temp_view("g")),
        "global view, replaced",
    );
    block_on(df.local_checkpoint(true, None)).unwrap();
}

#[test]
fn a_checkpoint_to_a_directory_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    // Not there yet: the engine makes it private, which `tempdir` is not under umask 002.
    let to = dir.path().join("checkpoints");
    let f = Fixture::with(&[("spark.checkpoint.dir", to.to_str().unwrap())]);
    is_refusal(block_on(f.app.table("t").checkpoint(true)), "checkpoint");
    assert!(!to.exists());
    let _held = block_on(f.person.table("t").checkpoint(true)).unwrap();
    assert!(to.exists());
}

/// A stream keeps its checkpoint in a temporary folder of the engine or not at all: the folder an app
/// names is neither made nor read.
#[cfg(feature = "streaming")]
#[test]
fn a_stream_names_no_checkpoint_folder() {
    let f = Fixture::new();
    let to = f.path("stream-checkpoint");
    let start = |s: &Session, options: &[(&str, &str)]| {
        let rows = s.read_stream().format("rate").load()?;
        let mut writer = rows.write_stream().format("noop");
        for (key, value) in options {
            writer = writer.option(key, value);
        }
        block_on(writer.start())
    };
    is_refusal(start(&f.app, &[("checkpointLocation", &to)]), "checkpoint");
    assert!(!std::path::Path::new(&to).exists());
    is_refusal(start(&f.app, &[("mergeSchema", "true")]), "schema change");
    block_on(start(&f.app, &[]).unwrap().stop()).unwrap();
    block_on(
        start(&f.person, &[("checkpointLocation", &to)])
            .unwrap()
            .stop(),
    )
    .unwrap();
    assert!(std::path::Path::new(&to).exists());
}

/// Nor does a streaming query's: its checkpoint is a write like any other.
#[cfg(feature = "streaming")]
#[test]
fn a_stream_with_a_checkpoint_location_writes_nothing() {
    let f = Fixture::new();
    let to = f.path("stream");
    let start = |s: &Session, name: &str| {
        let ticks = s.read_stream().format("rate-micro-batch");
        let ticks = ticks.option("rowsPerBatch", "5").load().unwrap();
        let writer = ticks.write_stream().format("memory").query_name(name);
        block_on(writer.option("checkpointLocation", &to).start())
    };
    is_refusal(start(&f.app, "app_ticks"), "checkpointLocation");
    assert!(!std::path::Path::new(&to).exists());
    let query = start(&f.person, "ticks").unwrap();
    assert!(std::path::Path::new(&to).exists());
    block_on(query.stop()).unwrap();
}

/// `createTable` reads the files at `path` for their schema: an app is refused before that, so the
/// answer does not tell whether they exist.
#[test]
fn create_table_is_refused_before_its_files_are_read() {
    let f = Fixture::new();
    let missing = f.path("not_there");
    let create = |s: &Session| {
        block_on(
            s.catalog()
                .create_table("n", Some("parquet"), None, None, &[("path", &missing)]),
        )
    };
    is_refusal(create(&f.app), "createTable");
    let e = create(&f.person).expect_err("no such files");
    assert_ne!(e.error_class().name(), MODE);
}

/// Reading files is the person's right; writing them back through a view over them is not the app's.
#[test]
fn a_view_over_files_takes_no_rows() {
    let f = Fixture::new();
    let files = f.path("files");
    block_on(f.person.table("t").write().save(&files)).unwrap();
    ok(
        &f.app,
        &format!("CREATE TEMPORARY VIEW o USING parquet OPTIONS (path '{files}')"),
    );
    assert_eq!(ok(&f.app, "SELECT * FROM o"), 2);
    refused(&f.app, "INSERT INTO o VALUES (9, 'q')");
    assert_eq!(ok(&f.app, "SELECT * FROM o"), 2);
}

#[test]
fn a_new_session_keeps_the_app() {
    let f = Fixture::new();
    let same = f.app.new_session_as(ana(), Arc::new(AllowAll));
    assert!(same.is_app(), "an app's session cannot drop its app");
    refused(&same, "DROP TABLE t");

    let profile = f.app.spark_profile();
    let no_paths = f.app.new_no_paths_session_with_profile(profile);
    assert!(no_paths.is_app() && no_paths.is_no_paths());
    refused(&no_paths, "DROP TABLE t");
    ok(&no_paths, "INSERT INTO t VALUES (7, 'n')");

    let read_only = f.app.new_read_only_session_with_profile(profile);
    assert!(read_only.is_app() && read_only.is_read_only());
    is_refusal_of_either(&read_only, "DROP TABLE t");
    is_refusal_of_either(&read_only, "INSERT INTO t VALUES (8, 'r')");
}

/// Refused by the app rules or the read-only mode, whichever is asked first.
fn is_refusal_of_either(s: &Session, sql: &str) {
    let e = run(s, sql).expect_err(sql);
    let class = e.error_class().name();
    let read_only = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";
    assert!(class == MODE || class == read_only, "{sql}: {e}");
}

#[cfg(feature = "delta")]
mod delta {
    use super::*;

    #[test]
    fn a_delta_path_takes_no_rows() {
        let f = Fixture::new();
        let p = f.path("d");
        ok(
            &f.person,
            &format!("CREATE TABLE delta.`{p}` (a INT, b STRING) USING delta"),
        );
        ok(
            &f.person,
            &format!("INSERT INTO delta.`{p}` VALUES (1, 'x')"),
        );
        assert_eq!(ok(&f.app, &format!("SELECT * FROM delta.`{p}`")), 1);
        for sql in [
            format!("INSERT INTO delta.`{p}` VALUES (2, 'y')"),
            format!("DELETE FROM delta.`{p}`"),
            format!("UPDATE delta.`{p}` SET a = 5"),
            format!("MERGE INTO delta.`{p}` d USING t ON d.a = t.a WHEN MATCHED THEN DELETE"),
        ] {
            refused(&f.app, &sql);
        }
        assert_eq!(
            ok(&f.person, &format!("SELECT * FROM delta.`{p}` WHERE a = 1")),
            1
        );
    }

    #[test]
    fn a_delta_table_takes_row_changes() {
        let f = Fixture::new();
        ok(&f.person, "CREATE TABLE d (a INT, b STRING) USING delta");
        ok(&f.app, "INSERT INTO d VALUES (1, 'x'), (2, 'y')");
        ok(&f.app, "UPDATE d SET b = 'u' WHERE a = 1");
        ok(&f.app, "DELETE FROM d WHERE a = 2");
        ok(
            &f.app,
            "MERGE INTO d USING t ON d.a = t.a WHEN NOT MATCHED THEN INSERT *",
        );
        assert_eq!(ok(&f.person, "SELECT * FROM d"), 2);
        refused(
            &f.app,
            "MERGE WITH SCHEMA EVOLUTION INTO d USING t ON d.a = t.a WHEN NOT MATCHED THEN INSERT *",
        );
    }

    /// A server default of `autoMerge` does not widen a table for an app.
    #[test]
    fn a_server_default_changes_no_schema() {
        let f = Fixture::with(&[("spark.databricks.delta.schema.autoMerge.enabled", "true")]);
        ok(&f.person, "CREATE TABLE d (a INT) USING delta");
        let merge = "MERGE INTO d USING t ON d.a = t.a WHEN NOT MATCHED THEN INSERT *";
        let _ = run(&f.app, merge);
        assert_eq!(ok(&f.person, "DESCRIBE d"), 1, "the table's columns");
        let wider = || f.app.table("t");
        assert!(run(&f.app, "INSERT INTO d SELECT a, b FROM t").is_err());
        assert!(block_on(wider().write().insert_into("d")).is_err());
        assert!(block_on(wider().write_to_table("d").append()).is_err());
        assert_eq!(ok(&f.person, "DESCRIBE d"), 1, "the table's columns");
    }
}
