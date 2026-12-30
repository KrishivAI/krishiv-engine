// SPDX-License-Identifier: Apache-2.0
//! `df.write.format("iceberg").save(path)`: appends and overwrites make the next `v<N>.metadata.json`, two writers
//! both land, and what is refused changes nothing in the directory.

use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::Privilege;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};

use super::IcebergHadoopFactory;
use super::hadoop_commit_tests::{hint, over, set_property, versions};
use super::hadoop_tests::{class, hadoop_table, run, session};
use super::path_tables_tests::{NoPaths, copy_dir, files, repoint, table_dir};
use super::read_tests::{pairs, rows};

const WRITES: &str = "krishiv.iceberg.pathTables.writes";

pub(super) fn writer() -> Session {
    session(DeclMode::Embedded, &[], &[(WRITES, "true")])
}

pub(super) fn save_with(
    s: &Session,
    query: &str,
    path: &str,
    mode: &str,
    options: &[(&str, &str)],
) -> Result<(), KrishivError> {
    block_on(async {
        let df = s.sql(query).await?;
        let mut write = df.write().format("iceberg").mode(mode);
        for (key, value) in options {
            write = write.option(key, value);
        }
        write.save(path).await
    })
}

pub(super) fn save(s: &Session, query: &str, path: &str, mode: &str) -> Result<(), KrishivError> {
    save_with(s, query, path, mode, &[])
}

/// The table's rows as its warehouse's catalog reads them.
fn table(dir: &Path) -> Vec<(i64, String)> {
    rows(&over(dir, false), "SELECT id, name FROM lake.db.t")
}

#[test]
fn an_append_and_an_overwrite_make_one_version_each() {
    let dir = tempfile::tempdir().unwrap();
    let (_, meta) = hadoop_table(dir.path());
    let path = table_dir(dir.path());
    let s = writer();
    // By name, whatever the order.
    save(&s, "SELECT 'x' AS name, 10L AS id", &path, "append").unwrap();
    assert_eq!(table(dir.path()), pairs(&[(1, "a"), (2, "b"), (10, "x")]));
    assert_eq!(hint(&meta), "2");

    let uri = format!("file://{path}/");
    save(&s, "SELECT 11L AS id, 'y' AS name", &uri, "overwrite").unwrap();
    assert_eq!(table(dir.path()), pairs(&[(11, "y")]));
    let (names, leftover) = versions(&meta);
    assert_eq!(
        names,
        ["v1.metadata.json", "v2.metadata.json", "v3.metadata.json"]
    );
    assert!(!leftover, "a staged metadata file was left behind");

    // The writing session itself sees the last commit.
    let read = block_on(async {
        let df = s.read().format("iceberg").load([path.as_str()]);
        df.collect().await
    })
    .unwrap();
    assert_eq!(
        read.iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
}

#[test]
fn a_dynamic_overwrite_of_an_unpartitioned_table_replaces_it() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let dynamic = [("overwrite-mode", "dynamic")];
    save_with(
        &writer(),
        "SELECT 11L AS id, 'y' AS name",
        &table_dir(dir.path()),
        "overwrite",
        &dynamic,
    )
    .unwrap();
    assert_eq!(table(dir.path()), pairs(&[(11, "y")]));
}

#[test]
fn two_writers_on_one_path_both_land() {
    let dir = tempfile::tempdir().unwrap();
    let (_, meta) = hadoop_table(dir.path());
    let path = table_dir(dir.path());
    let sessions = [writer(), writer()];
    std::thread::scope(|scope| {
        for (i, s) in sessions.iter().enumerate() {
            let path = &path;
            scope.spawn(move || {
                let query = format!("SELECT {}L AS id, 'w' AS name", 10 + i);
                save(s, &query, path, "append").unwrap();
            });
        }
    });
    let (names, leftover) = versions(&meta);
    assert_eq!(
        names,
        ["v1.metadata.json", "v2.metadata.json", "v3.metadata.json"]
    );
    assert!(!leftover, "a staged metadata file was left behind");
    assert_eq!(hint(&meta), "3");
    assert_eq!(
        table(dir.path()),
        pairs(&[(1, "a"), (2, "b"), (10, "w"), (11, "w")])
    );
}

/// Fails a save of one good row to `path` and checks that no file came or went below `dir`.
fn refused(s: &Session, dir: &Path, path: &str, mode: &str) -> KrishivError {
    let mut before = files(dir);
    let e = save(s, "SELECT 10L AS id, 'x' AS name", path, mode).unwrap_err();
    let mut after = files(dir);
    before.sort();
    after.sort();
    assert_eq!(before, after, "{e}");
    e
}

#[test]
fn writes_are_off_unless_the_cluster_turns_them_on() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let s = session(DeclMode::Embedded, &[], &[]);
    let e = refused(&s, dir.path(), &table_dir(dir.path()), "append");
    assert!(e.to_string().contains(WRITES), "{e}");
    // A session cannot turn them on for itself.
    run(&s, &format!("SET {WRITES} = true")).unwrap_err();
    refused(&s, dir.path(), &table_dir(dir.path()), "append");
}

#[test]
fn a_save_without_a_table_or_with_another_mode_creates_nothing() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let s = writer();
    let missing = dir.path().join("db").join("u").display().to_string();
    for mode in ["append", "overwrite"] {
        let e = refused(&s, dir.path(), &missing, mode);
        assert_eq!(class(&e), "TABLE_OR_VIEW_NOT_FOUND", "{mode}: {e}");
    }
    assert!(!Path::new(&missing).exists());
    for mode in ["errorifexists", "ignore"] {
        refused(&s, dir.path(), &table_dir(dir.path()), mode);
    }
    // A name is not a path.
    refused(&s, dir.path(), "t", "append");
}

#[test]
fn an_extra_column_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_, meta) = hadoop_table(dir.path());
    let query = "SELECT 10L AS id, 'x' AS name, 1 AS extra";
    let e = save(&writer(), query, &table_dir(dir.path()), "append").unwrap_err();
    assert_eq!(
        class(&e),
        "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
        "{e}"
    );
    assert!(e.to_string().contains("`default_iceberg`"), "{e}");
    assert_eq!(hint(&meta), "1");
}

/// Without the grant, a table and a missing one answer the same, and the directory is not touched.
#[test]
fn a_denied_path_does_not_tell_whether_a_table_is_there() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(IcebergHadoopFactory));
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config(WRITES, "true")
        .build()
        .unwrap();
    let s = Session::builder()
        .runtime(runtime)
        .access_policy(Arc::new(NoPaths(Privilege::Modify)))
        .build()
        .unwrap();
    let there = table_dir(dir.path());
    let missing = dir.path().join("db").join("u").display().to_string();
    let text = |path: &str| {
        let e = refused(&s, dir.path(), path, "append");
        assert_eq!(class(&e), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{e}");
        e.to_string().replace(path, "<path>")
    };
    assert_eq!(text(&there), text(&missing));
}

/// A SQL name would be checked as a table's name, not as a path: it does not reach the table.
#[test]
fn sql_does_not_write_by_the_internal_name() {
    let dir = tempfile::tempdir().unwrap();
    let (_, meta) = hadoop_table(dir.path());
    let path = table_dir(dir.path());
    for name in [format!("file:{path}"), path] {
        for sql in [
            format!("INSERT INTO default_iceberg.`{name}` VALUES (10, 'x')"),
            format!("DELETE FROM default_iceberg.`{name}` WHERE id = 1"),
        ] {
            run(&writer(), &sql).unwrap_err();
        }
    }
    assert_eq!(versions(&meta).0, ["v1.metadata.json"]);
}

#[test]
fn a_table_that_would_write_outside_its_directory_is_refused() {
    for key in [
        "write.data.path",
        "write.folder-storage.path",
        "write.object-storage.path",
        "write.metadata.path",
    ] {
        for place in ["s3://elsewhere/t", "sibling", "dots"] {
            let dir = tempfile::tempdir().unwrap();
            let (_, meta) = hadoop_table(dir.path());
            let path = table_dir(dir.path());
            let value = match place {
                "sibling" => format!("file://{path}-other/data"),
                "dots" => format!("file://{path}/../t-other"),
                other => other.to_owned(),
            };
            set_property(&meta, key, &value);
            let e = refused(&writer(), dir.path(), &path, "append").to_string();
            assert!(
                !e.contains("elsewhere") && !e.contains("t-other"),
                "{key}: {e}"
            );
        }
    }
}

/// The data folder of the table is a link to a directory outside it, there or missing.
#[test]
fn a_data_folder_that_leads_outside_is_not_written() {
    for there in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        hadoop_table(dir.path());
        let path = table_dir(dir.path());
        let data = Path::new(&path).join("data");
        let target = outside.path().join("data");
        if data.exists() {
            std::fs::rename(&data, dir.path().join("old-data")).unwrap();
        }
        if there {
            std::fs::create_dir(&target).unwrap();
        }
        std::os::unix::fs::symlink(&target, &data).unwrap();
        let e = refused(&writer(), dir.path(), &path, "append");
        assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{e}");
        let elsewhere = outside.path().to_str().unwrap();
        assert!(!e.to_string().contains(elsewhere), "{e}");
        assert!(files(outside.path()).is_empty(), "{e}");
        assert_eq!(target.exists(), there, "{e}");
    }
}

/// A copy whose metadata still names the original as its location writes to neither.
#[test]
fn a_copied_table_is_not_written() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let copy = dir.path().join("copy");
    copy_dir(Path::new(&table_dir(dir.path())), &copy);
    let e = refused(&writer(), dir.path(), &copy.display().to_string(), "append");
    assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{e}");
}

/// Spark writes a location without a scheme for a table created by a plain path.
#[test]
fn a_location_without_a_scheme_is_the_same_directory() {
    let dir = tempfile::tempdir().unwrap();
    let (_, meta) = hadoop_table(dir.path());
    let path = table_dir(dir.path());
    repoint(&meta, |json| json["location"] = path.clone().into());
    save(&writer(), "SELECT 10L AS id, 'x' AS name", &path, "append").unwrap();
    assert_eq!(hint(&meta), "2");
}

#[test]
fn metadata_settings_the_commit_does_not_carry_out_are_refused() {
    for (key, value) in [
        ("write.metadata.compression-codec", "gzip"),
        ("write.metadata.delete-after-commit.enabled", "true"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (_, meta) = hadoop_table(dir.path());
        set_property(&meta, key, value);
        let e = refused(&writer(), dir.path(), &table_dir(dir.path()), "append");
        assert!(e.to_string().contains(key), "{e}");
    }
}
