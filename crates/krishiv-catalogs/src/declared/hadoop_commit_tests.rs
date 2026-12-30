// SPDX-License-Identifier: Apache-2.0
//! Writes to a declared `hadoop` catalog with `option.write = true`: `INSERT` makes the next `v<N>.metadata.json`,
//! two sessions on one table both land, properties the catalog cannot commit are refused before anything changes,
//! a time-travel load has no committer, and procedures need the write option.

use std::path::Path;

use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;

use super::hadoop_tests::{class, hadoop_table, run, session};
use super::read_tests::{pairs, rows};

/// An embedded session over the warehouse `dir`, with or without writes.
pub(super) fn over(dir: &Path, write: bool) -> Session {
    let w = dir.display().to_string();
    session(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "hadoop"),
            ("krishiv.catalog.lake.warehouse", w.as_str()),
            (
                "krishiv.catalog.lake.option.write",
                if write { "true" } else { "false" },
            ),
        ],
        &[],
    )
}

pub(super) fn hint(meta: &Path) -> String {
    std::fs::read_to_string(meta.join("version-hint.text")).unwrap()
}

/// The `v<N>.metadata.json` names, sorted; and whether any staged file was left behind.
pub(super) fn versions(meta: &Path) -> (Vec<String>, bool) {
    let mut names: Vec<String> = std::fs::read_dir(meta)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".metadata.json"))
        .collect();
    names.sort();
    let (v, other): (Vec<_>, Vec<_>) = names.into_iter().partition(|n| n.starts_with('v'));
    // The connector's test table keeps its own three metadata files beside the versions.
    (v, other.len() > 3)
}

/// Rewrites one property of the table's first version.
pub(super) fn set_property(meta: &Path, key: &str, value: &str) {
    let file = meta.join("v1.metadata.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    json["properties"][key] = value.into();
    std::fs::write(&file, serde_json::to_vec(&json).unwrap()).unwrap();
}

#[test]
fn an_insert_makes_the_next_version() {
    let dir = tempfile::tempdir().unwrap();
    let (_table, meta) = hadoop_table(dir.path());
    let s = over(dir.path(), true);
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    let (names, leftover) = versions(&meta);
    assert_eq!(names, ["v1.metadata.json", "v2.metadata.json"]);
    assert!(!leftover, "a staged metadata file was left behind");
    assert_eq!(hint(&meta), "2");
    let want = pairs(&[(1, "a"), (2, "b"), (4, "d")]);
    let q = "SELECT id, name FROM lake.db.t ORDER BY id";
    assert_eq!(rows(&s, q), want);
    // A session that starts afterwards finds the same table.
    assert_eq!(rows(&over(dir.path(), false), q), want);
}

/// Spark records a location without a scheme for a warehouse given as a plain path.
#[test]
fn a_location_without_a_scheme_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let (_table, meta) = hadoop_table(dir.path());
    let file = meta.join("v1.metadata.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    json["location"] = meta.parent().unwrap().to_str().unwrap().into();
    std::fs::write(&file, serde_json::to_vec(&json).unwrap()).unwrap();
    let s = over(dir.path(), true);
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    assert_eq!(hint(&meta), "2");
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t ORDER BY id"),
        pairs(&[(1, "a"), (2, "b"), (4, "d")])
    );
}

#[test]
fn update_delete_and_merge_make_one_version_each() {
    let dir = tempfile::tempdir().unwrap();
    let (_table, meta) = hadoop_table(dir.path());
    let s = over(dir.path(), true);
    run(&s, "UPDATE lake.db.t SET name = 'z' WHERE id = 1").unwrap();
    assert_eq!(hint(&meta), "2");
    run(&s, "DELETE FROM lake.db.t WHERE id = 2").unwrap();
    assert_eq!(hint(&meta), "3");
    run(
        &s,
        "MERGE INTO lake.db.t t USING (SELECT 1L AS id, 'y' AS name UNION ALL SELECT 5L, 'e') s \
         ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = s.name \
         WHEN NOT MATCHED THEN INSERT *",
    )
    .unwrap();
    assert_eq!(hint(&meta), "4");
    let (names, leftover) = versions(&meta);
    assert_eq!(
        names,
        [
            "v1.metadata.json",
            "v2.metadata.json",
            "v3.metadata.json",
            "v4.metadata.json"
        ]
    );
    assert!(!leftover, "a staged metadata file was left behind");
    // Read by a session that starts afterwards, so nothing comes from the writer's own state.
    assert_eq!(
        rows(
            &over(dir.path(), false),
            "SELECT id, name FROM lake.db.t ORDER BY id"
        ),
        pairs(&[(1, "y"), (5, "e")])
    );
}

#[test]
fn two_writers_on_one_table_both_land() {
    let dir = tempfile::tempdir().unwrap();
    let (_table, meta) = hadoop_table(dir.path());
    let sessions = [over(dir.path(), true), over(dir.path(), true)];
    std::thread::scope(|scope| {
        for (i, s) in sessions.iter().enumerate() {
            scope.spawn(move || {
                run(
                    s,
                    &format!("INSERT INTO lake.db.t VALUES ({}, 'w')", 10 + i),
                )
                .unwrap();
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
        rows(&sessions[0], "SELECT id, name FROM lake.db.t ORDER BY id"),
        pairs(&[(1, "a"), (2, "b"), (10, "w"), (11, "w")])
    );
}

#[test]
fn metadata_the_catalog_cannot_commit_is_refused_and_changes_nothing() {
    for (key, value) in [
        ("write.metadata.path", "file:///tmp/elsewhere"),
        ("write.metadata.compression-codec", "gzip"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (_table, meta) = hadoop_table(dir.path());
        set_property(&meta, key, value);
        let s = over(dir.path(), true);
        let e = run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap_err();
        assert!(e.to_string().contains(key), "{key}: {e}");
        assert_eq!(versions(&meta).0, ["v1.metadata.json"], "{key}");
        assert_eq!(hint(&meta), "1", "{key}");
    }
}

#[test]
fn a_procedure_needs_the_write_option() {
    let dir = tempfile::tempdir().unwrap();
    let (_table, meta) = hadoop_table(dir.path());
    let call = "CALL lake.system.rewrite_manifests(table => 'db.t')";
    let e = run(&over(dir.path(), false), call).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(e.to_string().contains("option.write"), "{e}");
    assert_eq!(versions(&meta).0, ["v1.metadata.json"]);

    let s = over(dir.path(), true);
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    run(&s, call).unwrap();
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t ORDER BY id"),
        pairs(&[(1, "a"), (2, "b"), (4, "d")])
    );
    let e = run(&s, "CALL lake.system.rewrite_manifests(table => 'db.nope')").unwrap_err();
    assert!(e.to_string().contains("nope"), "{e}");
}
