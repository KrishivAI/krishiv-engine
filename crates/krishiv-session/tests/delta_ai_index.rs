// SPDX-License-Identifier: Apache-2.0
//! AI indexes on Delta tables (feature `delta`, ai-index-1): `CREATE`, `REFRESH`, `DROP` and
//! `SHOW AI INDEX`, where the index's files go, who may build one, and what a property that is
//! not this table's index does.
#![cfg(test)]

mod file_url;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Session};
use serde_json::Value;

struct World {
    rt: Arc<EngineRuntime>,
    grants: Arc<Grants>,
    dir: tempfile::TempDir,
}

impl World {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let rt = EngineRuntime::builder()
            .config(
                "spark.sql.warehouse.dir",
                dir.path().join("wh").to_str().unwrap(),
            )
            .build()
            .unwrap();
        Self {
            rt,
            grants: Grants::new(Arc::new(MemoryGrantStore::new())),
            dir,
        }
    }

    /// A session without grants.
    fn open(&self) -> Session {
        Session::builder()
            .runtime(Arc::clone(&self.rt))
            .build()
            .unwrap()
    }

    fn session(&self, name: &str, admin: bool) -> Session {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&self.grants),
            Arc::new(AllowAll),
            admin,
        ));
        Session::builder()
            .runtime(Arc::clone(&self.rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    }

    /// The index folders below the test's directory, wherever they are.
    fn folders(&self) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let mut todo = vec![self.dir.path().to_path_buf()];
        while let Some(dir) = todo.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if !path.is_dir() {
                    continue;
                }
                if name_of(&path).starts_with("__ai_index_") {
                    out.push(path);
                } else {
                    todo.push(path);
                }
            }
        }
        out.sort();
        out
    }

    fn folder(&self) -> PathBuf {
        let mut all = self.folders();
        assert_eq!(all.len(), 1, "{all:?}");
        all.remove(0)
    }
}

fn name_of(path: &Path) -> String {
    path.file_name().unwrap().to_string_lossy().into_owned()
}

/// The names in `dir`, sorted.
fn names(dir: &Path) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| name_of(&e.unwrap().path()))
        .collect();
    out.sort();
    out
}

fn builds(folder: &Path) -> Vec<String> {
    let mut all = names(folder);
    all.retain(|n| n.starts_with("build-"));
    all
}

/// Every row of `sql`, its columns joined by `|`.
fn rows(s: &Session, sql: &str) -> Result<Vec<String>, KrishivError> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        let mut out = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows() {
                let row: Vec<String> = b
                    .columns()
                    .iter()
                    .map(|c| arrow_cast::display::array_value_to_string(c, r).unwrap())
                    .collect();
                out.push(row.join("|"));
            }
        }
        Ok(out)
    })
}

#[track_caller]
fn ok(s: &Session, sql: &str) -> Vec<String> {
    rows(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

#[track_caller]
fn refused(s: &Session, sql: &str, class: ErrorClass) -> KrishivError {
    let e = match rows(s, sql) {
        Err(e) => e,
        Ok(r) => panic!("{sql}: expected {class:?}, got {r:?}"),
    };
    assert_eq!(e.error_class(), class, "{sql}: {e}");
    e
}

/// `t(id INT NOT NULL, tag STRING, v ARRAY<FLOAT>)` with `n` rows; `tag` has duplicates.
fn table(s: &Session, name: &str, n: usize) {
    ok(
        s,
        &format!("CREATE TABLE {name} (id INT NOT NULL, tag STRING, v ARRAY<FLOAT>) USING delta"),
    );
    insert(s, name, 0, n);
}

fn insert(s: &Session, name: &str, from: usize, n: usize) {
    let values: Vec<String> = (from..from + n)
        .map(|i| {
            format!(
                "({i}, 'secret{}', array(CAST({} AS FLOAT), CAST({} AS FLOAT)))",
                i % 2,
                i + 1,
                (i * 7) % 11
            )
        })
        .collect();
    ok(
        s,
        &format!("INSERT INTO {name} VALUES {}", values.join(", ")),
    );
}

/// The newest manifest of `folder` and its path.
fn manifest(folder: &Path) -> (PathBuf, Value) {
    let log = folder.join("log");
    let path = log.join(names(&log).last().unwrap());
    let value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    (path, value)
}

const LISTS: &str = "OPTIONS (index_type 'ivf_flat', metric 'l2')";

#[test]
fn an_index_is_created_shown_refreshed_and_dropped() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 20);
    assert!(ok(&s, "SHOW AI INDEXES").is_empty());
    ok(&s, &format!("CREATE AI INDEX i ON t (v) KEY (id) {LISTS}"));

    let folder = w.folder();
    assert!(name_of(&folder).starts_with("__ai_index_i-"));
    assert!(
        !folder.parent().unwrap().join("_delta_log").exists(),
        "the index is inside the table: {folder:?}"
    );
    assert_eq!(names(&folder.join("log")).len(), 1);
    let first = builds(&folder);
    assert_eq!(first.len(), 1);

    let shown = ok(&s, "SHOW AI INDEXES ON t");
    assert_eq!(shown.len(), 1);
    let row: Vec<&str> = shown[0].split('|').collect();
    assert_eq!(row[0], "i");
    assert_eq!(row[1], "`default`.`t`");
    // 20 vectors: ceil(sqrt(20)) lists.
    assert_eq!((row[2], row[3], row[4]), ("v", "ivf_flat", "l2"));
    assert_eq!((row[6], row[7]), ("20", "5"));
    assert_eq!(ok(&s, "SHOW AI INDEXES"), shown);

    insert(&s, "t", 20, 5);
    ok(&s, "REFRESH AI INDEX i ON t");
    assert_eq!(w.folder(), folder, "a refresh keeps the folder");
    assert_eq!(names(&folder.join("log")).len(), 2);
    // The previous build stays for the queries that read it.
    assert_eq!(builds(&folder).len(), 2);
    let again = ok(&s, "SHOW AI INDEXES ON t");
    assert_eq!(again[0].split('|').nth(6), Some("25"));

    ok(&s, "REFRESH AI INDEX i ON t");
    let kept = builds(&folder);
    assert!(
        !kept.contains(&first[0]),
        "the oldest build stays: {kept:?}"
    );

    ok(&s, "DROP AI INDEX i ON t");
    assert!(w.folders().is_empty());
    assert!(ok(&s, "SHOW AI INDEXES").is_empty());
    assert_eq!(ok(&s, "SELECT count(*) FROM t"), ["25"]);
}

#[test]
fn a_refresh_does_not_commit_to_the_table() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 4);
    ok(&s, "CREATE AI INDEX i ON t (v)");
    let log = w.dir.path().join("wh/t/_delta_log");
    let commits = names(&log);
    ok(&s, "REFRESH AI INDEX i ON t");
    assert_eq!(names(&log), commits);
}

#[test]
fn a_small_table_gets_no_lists_and_an_empty_one_an_index() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 4);
    ok(&s, "CREATE AI INDEX i ON t (v)");
    let row = ok(&s, "SHOW AI INDEXES ON t").remove(0);
    assert_eq!(row.split('|').nth(3), Some("none"), "{row}");
    ok(&s, "CREATE TABLE e (id INT, v ARRAY<FLOAT>) USING delta");
    ok(&s, &format!("CREATE AI INDEX i ON e (v) {LISTS}"));
    let row = ok(&s, "SHOW AI INDEXES ON e").remove(0);
    assert_eq!(row.split('|').nth(6), Some("0"), "{row}");
}

#[test]
fn names_are_checked() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 4);
    refused(
        &s,
        "REFRESH AI INDEX i ON t",
        ErrorClass::KrishivAiIndexNotFound,
    );
    refused(
        &s,
        "DROP AI INDEX i ON t",
        ErrorClass::KrishivAiIndexNotFound,
    );
    ok(&s, "DROP AI INDEX IF EXISTS i ON t");
    ok(&s, "CREATE AI INDEX i ON t (v)");
    let folder = w.folder();
    let built = builds(&folder);
    refused(
        &s,
        "CREATE AI INDEX I ON t (v)",
        ErrorClass::KrishivAiIndexAlreadyExists,
    );
    // One index per table.
    refused(
        &s,
        "CREATE AI INDEX other ON t (v)",
        ErrorClass::KrishivAiIndexAlreadyExists,
    );
    ok(&s, "CREATE AI INDEX IF NOT EXISTS i ON t (v)");
    refused(
        &s,
        "DROP AI INDEX other ON t",
        ErrorClass::KrishivAiIndexNotFound,
    );
    assert_eq!(w.folder(), folder);
    assert_eq!(builds(&folder), built);
}

#[test]
fn a_key_is_checked_at_create_and_at_refresh() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 6);
    let e = refused(
        &s,
        "CREATE AI INDEX i ON t (v) KEY (tag)",
        ErrorClass::KrishivAiIndexKeyNotUnique,
    );
    assert!(e.to_string().contains("tag"), "{e}");
    assert!(!e.to_string().contains("secret"), "a value is shown: {e}");
    assert!(w.folders().is_empty(), "a refused CREATE left files");
    assert!(ok(&s, "SHOW AI INDEXES").is_empty());

    ok(&s, "CREATE AI INDEX i ON t (v) KEY (tag, id)");
    let folder = w.folder();
    let before = builds(&folder);
    ok(&s, "INSERT INTO t SELECT * FROM t WHERE id = 1");
    refused(
        &s,
        "REFRESH AI INDEX i ON t",
        ErrorClass::KrishivAiIndexKeyNotUnique,
    );
    ok(&s, "DELETE FROM t WHERE id = 1");
    ok(
        &s,
        "INSERT INTO t VALUES (1, NULL, array(CAST(1 AS FLOAT), CAST(2 AS FLOAT)))",
    );
    refused(
        &s,
        "REFRESH AI INDEX i ON t",
        ErrorClass::KrishivAiIndexKeyNull,
    );
    assert_eq!(builds(&folder), before, "a refused REFRESH left files");

    // Without KEY nothing is asked of the rows.
    ok(&s, "DROP AI INDEX i ON t");
    ok(&s, "INSERT INTO t SELECT * FROM t");
    ok(&s, "CREATE AI INDEX i ON t (v)");
}

#[test]
fn columns_and_tables_an_index_cannot_have_are_refused() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 4);
    for c in ["id", "tag"] {
        refused(
            &s,
            &format!("CREATE AI INDEX i ON t ({c})"),
            ErrorClass::KrishivAiIndexUnsupportedColumn,
        );
    }
    refused(
        &s,
        "CREATE AI INDEX i ON t (v) OPTIONS (keyword 'bm25')",
        ErrorClass::KrishivAiIndexUnsupportedOption,
    );
    ok(&s, "INSERT INTO t VALUES (9, 'x', array(CAST(1 AS FLOAT)))");
    refused(
        &s,
        "CREATE AI INDEX i ON t (v)",
        ErrorClass::KrishivAiIndexDimensionMismatch,
    );
    ok(&s, "CREATE TABLE p (v ARRAY<FLOAT>) USING parquet");
    refused(
        &s,
        "CREATE AI INDEX i ON p (v)",
        ErrorClass::KrishivAiIndexUnsupportedTable,
    );
    let path = w.dir.path().join("by_path");
    ok(
        &s,
        &format!(
            "CREATE TABLE x (v ARRAY<FLOAT>) USING delta LOCATION '{}'",
            path.display()
        ),
    );
    refused(
        &s,
        &format!("CREATE AI INDEX i ON delta.`{}` (v)", path.display()),
        ErrorClass::KrishivAiIndexUnsupportedTable,
    );
    assert!(w.folders().is_empty());
}

/// The files of a Delta table's log that hold commits, oldest first.
fn commits(table: &Path) -> Vec<PathBuf> {
    let log = table.join("_delta_log");
    let mut all = names(&log);
    all.retain(|n| n.strip_suffix(".json").is_some_and(|v| v.len() == 20));
    all.iter().map(|n| log.join(n)).collect()
}

/// The table's newest `metaData` action.
fn metadata(table: &Path) -> Value {
    let mut found = None;
    for commit in commits(table) {
        for line in std::fs::read_to_string(commit).unwrap().lines() {
            let action: Value = serde_json::from_str(line).unwrap();
            if let Some(m) = action.get("metaData") {
                found = Some(m.clone());
            }
        }
    }
    found.unwrap()
}

/// Commits the AI index property of the Delta table at `from` to the one at `to`, as another
/// engine that copies a table's properties does.
fn copy_property(from: &Path, to: &Path) {
    let property = "krishiv.ai-index";
    let pointer = metadata(from)["configuration"][property].clone();
    assert!(pointer.is_string(), "{pointer}");
    let mut copied = metadata(to);
    copied["configuration"][property] = pointer;
    let next = commits(to).len();
    std::fs::write(
        to.join(format!("_delta_log/{next:020}.json")),
        serde_json::json!({ "metaData": copied }).to_string() + "\n",
    )
    .unwrap();
}

#[test]
fn a_property_that_is_not_this_tables_index_never_deletes_another_folder() {
    let w = World::new();
    let s = w.open();
    table(&s, "a", 4);
    table(&s, "b", 4);
    ok(&s, "CREATE AI INDEX i ON a (v)");
    let folder = w.folder();
    copy_property(&w.dir.path().join("wh/a"), &w.dir.path().join("wh/b"));
    refused(
        &s,
        "REFRESH AI INDEX i ON b",
        ErrorClass::KrishivAiIndexNotFound,
    );
    assert_eq!(ok(&s, "SHOW AI INDEXES ON a").len(), 1);

    // b can have its own index, and dropping b leaves a's alone.
    ok(&s, "CREATE AI INDEX i ON b (v)");
    assert_eq!(w.folders().len(), 2);
    ok(&s, "DROP TABLE b");
    assert_eq!(w.folder(), folder);
    ok(&s, "REFRESH AI INDEX i ON a");
}

#[test]
fn dropping_a_managed_table_removes_its_index() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 4);
    ok(&s, "CREATE AI INDEX i ON t (v)");
    ok(&s, "DROP TABLE t");
    assert!(w.folders().is_empty());
}

#[test]
fn a_newer_format_is_shown_and_dropped_but_not_refreshed() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 4);
    ok(&s, "CREATE AI INDEX i ON t (v)");
    let folder = w.folder();
    let (path, mut value) = manifest(&folder);
    value["min_reader"] = 99.into();
    std::fs::write(&path, value.to_string()).unwrap();
    let e = refused(
        &s,
        "REFRESH AI INDEX i ON t",
        ErrorClass::KrishivAiIndexFormatTooNew,
    );
    assert!(e.to_string().contains("99"), "{e}");
    let row = ok(&s, "SHOW AI INDEXES ON t").remove(0);
    assert!(row.contains("99"), "{row}");
    ok(&s, "DROP AI INDEX i ON t");
    assert!(w.folders().is_empty());
}

#[test]
fn two_refreshes_at_once_leave_one_whole_index() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 30);
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    let start = std::sync::Barrier::new(2);
    let results: Vec<_> = std::thread::scope(|scope| {
        let running: Vec<_> = (0..2)
            .map(|_| {
                let (s, start) = (w.open(), &start);
                scope.spawn(move || {
                    start.wait();
                    rows(&s, "REFRESH AI INDEX i ON t")
                })
            })
            .collect();
        running.into_iter().map(|r| r.join().unwrap()).collect()
    });
    let won = results.iter().filter(|r| r.is_ok()).count();
    assert!(won >= 1, "{results:?}");
    for e in results.iter().filter_map(|r| r.as_ref().err()) {
        assert_eq!(e.error_class(), ErrorClass::KrishivAiIndexConflict, "{e}");
    }
    let folder = w.folder();
    assert_eq!(names(&folder.join("log")).len(), 1 + won);
    let text = manifest(&folder).1.to_string();
    let kept = builds(&folder);
    assert!(
        kept.iter().any(|b| text.contains(b.as_str())),
        "the current build is gone: {kept:?}"
    );
    ok(&s, "REFRESH AI INDEX i ON t");
}

#[test]
fn only_the_owner_or_an_admin_builds_an_index() {
    let w = World::new();
    let (root, ana, bob) = (
        w.session("root", true),
        w.session("ana", false),
        w.session("bob", false),
    );
    ok(&root, "GRANT CREATE ON SCHEMA default TO user:ana");
    // Both may write the files, so what bob is refused below is refused as not the owner.
    let files = file_url::file_url(&w.dir.path().join("wh"));
    for user in ["ana", "bob"] {
        ok(
            &root,
            &format!("GRANT ALL PRIVILEGES ON PATH '{files}' TO user:{user}"),
        );
    }
    table(&ana, "t", 4);
    ok(&ana, "GRANT SELECT ON TABLE t TO user:bob");
    let denied = ErrorClass::KrishivInsufficientPermissions;
    refused(&bob, "CREATE AI INDEX i ON t (v)", denied);
    // Every privilege on the table: what is left to refuse him is that he does not own it.
    ok(&root, "GRANT ALL PRIVILEGES ON TABLE t TO user:bob");
    ok(&root, "GRANT CREATE ON SCHEMA default TO user:bob");
    let not_owner = ErrorClass::KrishivAiIndexNotOwner;
    refused(&bob, "CREATE AI INDEX i ON t (v)", not_owner);
    assert!(w.folders().is_empty());

    ok(&ana, "CREATE AI INDEX i ON t (v)");
    let folder = w.folder();
    let built = builds(&folder);
    refused(&bob, "REFRESH AI INDEX i ON t", not_owner);
    refused(&bob, "DROP AI INDEX i ON t", not_owner);
    assert_eq!(w.folder(), folder);
    assert_eq!(builds(&folder), built);
    ok(&root, "REFRESH AI INDEX i ON t");
    ok(&ana, "DROP AI INDEX i ON t");
}

#[test]
fn a_folder_without_a_manifest_is_damaged() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 4);
    ok(&s, "CREATE AI INDEX i ON t (v)");
    let log = w.folder().join("log");
    for name in names(&log) {
        std::fs::remove_file(log.join(name)).unwrap();
    }
    refused(
        &s,
        "REFRESH AI INDEX i ON t",
        ErrorClass::KrishivAiIndexDamaged,
    );
}

/// The files below `dir` as paths relative to it, sorted.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(at) = todo.pop() {
        for entry in std::fs::read_dir(at).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else {
                out.push(path.strip_prefix(dir).unwrap().to_path_buf());
            }
        }
    }
    out.sort();
    out
}

/// Makes `to` hold `wanted` files of `from` and nothing else.
fn restore(from: &Path, to: &Path, wanted: &[PathBuf]) {
    if to.exists() {
        std::fs::remove_dir_all(to).unwrap();
    }
    for file in wanted {
        let at = to.join(file);
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::fs::copy(from.join(file), at).unwrap();
    }
}

#[test]
fn a_refresh_that_stops_after_any_write_leaves_a_usable_index() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 30);
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    insert(&s, "t", 30, 10);
    let folder = w.folder();
    let before = files(&folder);
    ok(&s, "REFRESH AI INDEX i ON t");
    let after = files(&folder);
    let copy = tempfile::tempdir().unwrap();
    restore(&folder, copy.path(), &after);

    // The build's files are written first and the manifest that names them last.
    let (log, build): (Vec<PathBuf>, Vec<PathBuf>) = after
        .iter()
        .filter(|f| !before.contains(f))
        .cloned()
        .partition(|f| f.starts_with("log"));
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(build.len() >= 3, "{build:?}");
    let written: Vec<PathBuf> = build.into_iter().chain(log).collect();

    // Every list is read, so the index must give exactly the rows of the exact search.
    ok(&s, "SET krishiv.aiIndex.nprobe = 1000000");
    let search = |exact: bool| {
        ok(
            &s,
            &format!(
                "SELECT id, score FROM vector_search(TABLE(t), 'v', \
                 array(CAST(35 AS FLOAT), CAST(4 AS FLOAT)), top_k => 5, exact => {exact})"
            ),
        )
    };
    for stopped in 0..=written.len() {
        let mut state = before.clone();
        state.extend_from_slice(&written[..stopped]);
        restore(copy.path(), &folder, &state);
        assert_eq!(search(false), search(true), "after {stopped} writes");
        ok(&s, "REFRESH AI INDEX i ON t");
        let landed = usize::from(stopped == written.len());
        assert_eq!(
            names(&folder.join("log")).len(),
            2 + landed,
            "after {stopped} writes"
        );
        assert_eq!(search(false), search(true), "refreshed after {stopped}");
    }
}
