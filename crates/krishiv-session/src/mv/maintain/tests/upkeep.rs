// SPDX-License-Identifier: Apache-2.0
//! What a refresh does with an error while it runs, and with an epoch that the view's table does not have (design
//! `0.4-ivm-fallbacks.md`, §3 and §5).

use super::*;

/// The changes cannot be evaluated, the source as it is now can: a recompute instead would succeed and hide the error.
#[test]
fn auto_does_not_hide_it() {
    let query = "SELECT k, 100 / v AS share FROM s";
    let w = World::new();
    w.ok(NO_COST_RULE);
    w.create("INCREMENTAL AUTO", query);
    w.ok("INSERT INTO s VALUES (9, 0)");
    w.ok("DELETE FROM s WHERE k = 9");
    w.ok(query);
    let failed = sql(&w.session, "REFRESH MATERIALIZED VIEW v").unwrap_err();
    assert_eq!(failed.error_class().name(), "DIVIDE_BY_ZERO", "{failed}");
    assert_eq!(w.refresh(query), ["missing_operator_state"]);
}

/// The newest commit of the view's table.
fn newest_commit(w: &World) -> std::path::PathBuf {
    std::fs::read_dir(w.dir.path().join("wh/v/_delta_log"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "json"))
        .max()
        .unwrap()
}

/// The process ended after the state's checkpoint and before the table's commit. The changes of that epoch are not in
/// the view yet: they must reach it once.
#[test]
fn uncommitted_newer_manifest_is_ignored() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    let before = w.state();
    let first = newest_commit(&w);
    w.ok("INSERT INTO s VALUES (2, 22), (3, 30)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    let second = newest_commit(&w);
    assert_ne!(first, second);
    // With the checksum file of that version.
    let version = second.file_stem().unwrap().to_str().unwrap();
    for entry in std::fs::read_dir(second.parent().unwrap()).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if name.trim_start_matches('.').starts_with(version) {
            std::fs::remove_file(path).unwrap();
        }
    }
    // The checkpoint notes a table commit only after it, so it does not name this one either.
    let commits = std::path::Path::new(&root(&w.state()).location).join("commits");
    let number = |path: &std::path::PathBuf| -> u64 {
        path.file_stem().unwrap().to_str().unwrap().parse().unwrap()
    };
    let marker = std::fs::read_dir(commits)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .max_by_key(number)
        .unwrap();
    std::fs::remove_file(marker).unwrap();
    w.session.refresh_files();
    w.edit(|entry| entry.state = before);

    w.refresh(GROUPED);
    w.ok("INSERT INTO s VALUES (2, 23)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
}
