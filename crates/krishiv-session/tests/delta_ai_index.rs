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
fn an_index_of_codes_is_created_shown_refreshed_and_dropped() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 20);
    ok(
        &s,
        "CREATE AI INDEX i ON t (v) OPTIONS (index_type 'ivf_pq', metric 'l2')",
    );
    let folder = w.folder();
    let files = names(&folder.join(&builds(&folder)[0]));
    for part in ["codebook", "codes-", "lists-"] {
        assert!(
            files.iter().any(|n| n.starts_with(part)),
            "{part}: {files:?}"
        );
    }
    let shown = ok(&s, "SHOW AI INDEXES ON t");
    let row: Vec<&str> = shown[0].split('|').collect();
    assert_eq!((row[3], row[4], row[6]), ("ivf_pq", "l2", "20"));

    insert(&s, "t", 20, 5);
    ok(&s, "REFRESH AI INDEX i ON t");
    let again = ok(&s, "SHOW AI INDEXES ON t");
    let row: Vec<&str> = again[0].split('|').collect();
    assert_eq!((row[3], row[6]), ("ivf_pq", "25"));

    ok(&s, "DROP AI INDEX i ON t");
    assert!(w.folders().is_empty());
}

/// The rows of a file of the newest build of `folder`, sorted by `order`.
fn stored(s: &Session, folder: &Path, columns: &str, name: &str, order: &str) -> Vec<String> {
    let (_, m) = manifest(folder);
    let file = &m["keyword"][name];
    let file = if file.is_array() { &file[0] } else { file };
    let path = folder.join(file["path"].as_str().unwrap());
    ok(
        s,
        &format!(
            "SELECT {columns} FROM parquet.`{}` ORDER BY {order}",
            path.display()
        ),
    )
}

#[test]
fn a_keyword_index_over_text_only_holds_each_word_with_its_texts() {
    let w = World::new();
    let s = w.open();
    ok(&s, "CREATE TABLE d (id INT, body STRING) USING delta");
    ok(
        &s,
        "INSERT INTO d VALUES (1, 'The cat, the CAT!'), (2, NULL), (3, ''), (4, 'a cat')",
    );
    ok(&s, "CREATE AI INDEX i ON d (body) OPTIONS (keyword 'bm25')");
    let folder = w.folder();
    let (_, m) = manifest(&folder);
    let k = &m["keyword"];
    // NULL is no text; the empty text is one without words.
    assert_eq!((&k["documents"], &k["tokens"]), (&3.into(), &6.into()));
    assert_eq!(k["column"], "body");
    assert_eq!(m["min_reader"], 2);
    let mut files = names(&folder.join(&builds(&folder)[0]));
    files.sort();
    assert_eq!(files.len(), 3, "{files:?}");
    for (file, part) in files.iter().zip(["files", "postings-0", "terms"]) {
        assert!(file.starts_with(part), "{files:?}");
    }
    assert_eq!(
        stored(
            &s,
            &folder,
            "term_id, term, df, postings_file, row_group, row",
            "terms",
            "term_id"
        ),
        ["0|a|1|0|0|0", "1|cat|2|0|0|1", "2|the|1|0|0|3"]
    );
    assert_eq!(
        stored(&s, &folder, "term_id, tf, len", "postings", "term_id, tf"),
        ["0|1|2", "1|1|2", "1|2|4", "2|2|4"]
    );
    let shown = ok(&s, "SHOW AI INDEXES ON d");
    let row: Vec<&str> = shown[0].split('|').collect();
    assert_eq!((row[2], row[3], row[6]), ("body", "none", "3"));
    assert_eq!(row[4], "", "an index without vectors has no metric");
    assert_eq!(row[row.len() - 2], "body");

    ok(&s, "INSERT INTO d VALUES (5, 'dog')");
    ok(&s, "REFRESH AI INDEX i ON d");
    let (_, m) = manifest(&folder);
    assert_eq!(m["keyword"]["documents"], 4);
    assert_eq!(m["keyword"]["tokens"], 7);
    ok(&s, "DROP AI INDEX i ON d");
    assert!(w.folders().is_empty());
}

#[test]
fn an_index_has_vectors_and_words_side_by_side() {
    let w = World::new();
    let s = w.open();
    table(&s, "t", 20);
    ok(
        &s,
        "CREATE AI INDEX i ON t (v, TAG) OPTIONS (index_type 'ivf_flat', keyword 'bm25')",
    );
    let folder = w.folder();
    let (_, m) = manifest(&folder);
    assert_eq!((&m["column"], &m["rows"]), (&"v".into(), &20.into()));
    assert_eq!(m["keyword"]["column"], "tag");
    assert_eq!(
        stored(&s, &folder, "term, df", "terms", "term"),
        ["secret0|10", "secret1|10"]
    );
    let shown = ok(&s, "SHOW AI INDEXES ON t");
    let row: Vec<&str> = shown[0].split('|').collect();
    assert_eq!((row[2], row[3], row[4]), ("v", "ivf_flat", "cosine"));
    assert_eq!(row[row.len() - 2], "tag");
    ok(&s, "SET krishiv.aiIndex.nprobe = 1000000");
    let near = "SELECT id FROM vector_search(TABLE(t), 'v', array(1.0, 0.0), top_k => 3)";
    // `v` is (i + 1, 7i mod 11): rows 0 and 11 point along (1, 0), row 19 is the next closest.
    let mut ids = ok(&s, near);
    ids.sort_unstable();
    assert_eq!(ids, ["0", "11", "19"]);
}

#[test]
fn a_keyword_index_of_a_table_without_words_has_no_postings() {
    let w = World::new();
    let s = w.open();
    ok(&s, "CREATE TABLE d (body STRING) USING delta");
    ok(&s, "CREATE AI INDEX i ON d (body) OPTIONS (keyword 'bm25')");
    let folder = w.folder();
    let (_, m) = manifest(&folder);
    assert_eq!(m["keyword"]["postings"], serde_json::json!([]));
    assert_eq!(m["keyword"]["documents"], 0);
    ok(&s, "INSERT INTO d VALUES (' - '), (NULL)");
    ok(&s, "REFRESH AI INDEX i ON d");
    let (_, m) = manifest(&folder);
    assert_eq!(m["keyword"]["postings"], serde_json::json!([]));
    assert_eq!(m["keyword"]["documents"], 1);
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
        "CREATE AI INDEX i ON t (v) OPTIONS (keyword 'tfidf')",
        ErrorClass::KrishivAiIndexUnsupportedOption,
    );
    for c in ["v", "id", "v, id", "tag, v", "tag, tag"] {
        let class = if c == "tag, tag" {
            ErrorClass::KrishivAiIndexUnsupportedOption
        } else {
            ErrorClass::KrishivAiIndexUnsupportedColumn
        };
        refused(
            &s,
            &format!("CREATE AI INDEX i ON t ({c}) OPTIONS (keyword 'bm25')"),
            class,
        );
    }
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

/// Commits `version` of the Delta table at `root`: the newest metadata with its fields changed
/// by `fields`, after the lines `actions`. Krishiv cannot rename a Delta column itself.
fn change_schema(root: &Path, version: u64, actions: &str, fields: impl Fn(&mut Vec<Value>)) {
    let commit = |v: u64| root.join(format!("_delta_log/{v:020}.json"));
    let mut action = (0..version)
        .rev()
        .find_map(|v| {
            std::fs::read_to_string(commit(v))
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str::<Value>(l).unwrap())
                .find(|a| a.get("metaData").is_some())
        })
        .unwrap();
    let metadata = &mut action["metaData"];
    let mut schema: Value =
        serde_json::from_str(metadata["schemaString"].as_str().unwrap()).unwrap();
    let all = schema["fields"].as_array_mut().unwrap();
    fields(all);
    let last = all.len().to_string();
    metadata["schemaString"] = schema.to_string().into();
    metadata["configuration"]["delta.columnMapping.mode"] = "name".into();
    metadata["configuration"]["delta.columnMapping.maxColumnId"] = last.into();
    assert!(!commit(version).exists());
    std::fs::write(commit(version), format!("{actions}{action}\n")).unwrap();
}

fn mapped(name: &str, kind: &str, id: u64, physical: &str) -> Value {
    serde_json::json!({"name": name, "type": kind, "nullable": true, "metadata": {
        "delta.columnMapping.id": id, "delta.columnMapping.physicalName": physical}})
}

/// The folder of the one Delta table below `dir`.
fn delta_root(dir: &Path) -> PathBuf {
    let all = files(dir);
    let log = all
        .iter()
        .find(|f| f.ends_with("_delta_log/00000000000000000000.json"))
        .unwrap();
    dir.join(log.parent().unwrap().parent().unwrap())
}

fn commit_count(root: &Path) -> u64 {
    let mut all = names(&root.join("_delta_log"));
    all.retain(|n| n.len() == 25 && n.ends_with(".json"));
    all.len() as u64
}

const TERMS: &str = "term_id, term, df, postings_file, row_group, row";

#[test]
fn a_refresh_follows_a_renamed_text_column() {
    let w = World::new();
    let s = w.open();
    // External, so that it can be declared again over the log's new schema.
    let create = format!(
        "CREATE TABLE d (id INT, body STRING) USING delta LOCATION '{}'",
        w.dir.path().join("d").display()
    );
    ok(&s, &create);
    ok(
        &s,
        "INSERT INTO d VALUES (1, 'The cat, the CAT!'), (2, NULL), (3, ''), (4, 'a cat')",
    );
    let root = delta_root(w.dir.path());
    change_schema(
        &root,
        commit_count(&root),
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"columnMapping\"],\"writerFeatures\":[\"columnMapping\",\"appendOnly\",\"invariants\"]}}\n",
        |f| {
            *f = vec![
                mapped("id", "integer", 1, "id"),
                mapped("body", "string", 2, "body"),
            ];
        },
    );
    ok(&s, "CREATE AI INDEX i ON d (body) OPTIONS (keyword 'bm25')");
    let folder = w.folder();
    let (_, old) = manifest(&folder);
    assert_eq!(old["keyword"]["column"], "body");
    let terms = stored(&s, &folder, TERMS, "terms", "term_id");
    assert_eq!(terms.len(), 3);

    // Another column takes the old name: only the id tells which one the index is over.
    change_schema(&root, commit_count(&root), "", |f| {
        *f = vec![
            mapped("id", "integer", 1, "id"),
            mapped("text", "string", 2, "body"),
            mapped("body", "string", 3, "col-3"),
        ];
    });
    ok(&s, "DROP TABLE d");
    let location = w.dir.path().join("d");
    ok(
        &s,
        &format!(
            "CREATE TABLE d USING delta LOCATION '{}'",
            location.display()
        ),
    );
    ok(&s, "REFRESH AI INDEX i ON d");
    let (_, new) = manifest(&folder);
    let (k, was) = (&new["keyword"], &old["keyword"]);
    assert_eq!(k["column"], "text");
    assert_eq!(k["column_id"], was["column_id"]);
    assert!(!k["column_id"].is_null());
    assert_eq!((&k["documents"], &k["tokens"]), (&3.into(), &6.into()));
    assert_eq!(stored(&s, &folder, TERMS, "terms", "term_id"), terms);
    let shown = ok(&s, "SHOW AI INDEXES ON d");
    let row: Vec<&str> = shown[0].split('|').collect();
    assert_eq!((row[2], row[row.len() - 2]), ("text", "text"));
}

#[test]
fn a_keyword_refresh_that_stops_after_any_write_leaves_a_usable_index() {
    let w = World::new();
    let s = w.open();
    ok(&s, "CREATE TABLE d (id INT, body STRING) USING delta");
    ok(
        &s,
        "INSERT INTO d VALUES (1, 'The cat, the CAT!'), (2, NULL), (3, ''), (4, 'a cat')",
    );
    ok(&s, "CREATE AI INDEX i ON d (body) OPTIONS (keyword 'bm25')");
    ok(&s, "INSERT INTO d VALUES (5, 'dog')");
    let folder = w.folder();
    let before = files(&folder);
    ok(&s, "REFRESH AI INDEX i ON d");
    let after = files(&folder);
    let copy = tempfile::tempdir().unwrap();
    restore(&folder, copy.path(), &after);
    let (log, build): (Vec<PathBuf>, Vec<PathBuf>) = after
        .iter()
        .filter(|f| !before.contains(f))
        .cloned()
        .partition(|f| f.starts_with("log"));
    assert_eq!(log.len(), 1, "{log:?}");
    assert_eq!(build.len(), 3, "{build:?}");
    let written: Vec<PathBuf> = build.into_iter().chain(log).collect();

    // The words, texts and postings of the build that the newest manifest names.
    let check = |fresh: bool, at: &str| {
        let (_, m) = manifest(&folder);
        let k = &m["keyword"];
        let (documents, tokens) = if fresh { (4, 7) } else { (3, 6) };
        assert_eq!(k["documents"], documents, "{at}");
        assert_eq!(k["tokens"], tokens, "{at}");
        let words = stored(&s, &folder, "term, df", "terms", "term");
        let expected: &[&str] = if fresh {
            &["a|1", "cat|2", "dog|1", "the|1"]
        } else {
            &["a|1", "cat|2", "the|1"]
        };
        assert_eq!(words, expected, "{at}");
        let postings = stored(&s, &folder, "term_id, tf, len", "postings", "term_id, tf");
        let expected: &[&str] = if fresh {
            &["0|1|2", "1|1|2", "1|2|4", "2|1|1", "3|2|4"]
        } else {
            &["0|1|2", "1|1|2", "1|2|4", "2|2|4"]
        };
        assert_eq!(postings, expected, "{at}");
        let shown = ok(&s, "SHOW AI INDEXES ON d");
        assert_eq!(shown.len(), 1, "{at}");
        assert!(shown[0].ends_with("|body|"), "{at}: {shown:?}");
    };
    for stopped in 0..=written.len() {
        let mut state = before.clone();
        state.extend_from_slice(&written[..stopped]);
        restore(copy.path(), &folder, &state);
        let landed = stopped == written.len();
        check(landed, &format!("after {stopped} writes"));
        ok(&s, "REFRESH AI INDEX i ON d");
        assert_eq!(
            names(&folder.join("log")).len(),
            2 + usize::from(landed),
            "after {stopped} writes"
        );
        check(true, &format!("refreshed after {stopped}"));
    }
}

/// What a fixture's JSON files hold in place of the folder it was written in.
const PLACEHOLDER: &str = "/krishiv-fixture";

/// The formats an index was written in, with the statement that wrote each.
const FORMATS: [(u64, &str); 2] = [
    (
        1,
        "CREATE AI INDEX i ON t (v) KEY (id) OPTIONS (index_type 'ivf_flat', metric 'l2')",
    ),
    (
        2,
        "CREATE AI INDEX i ON t (v, tag) KEY (id) \
         OPTIONS (index_type 'ivf_pq', metric 'l2', keyword 'bm25')",
    ),
];

/// Copies the files below `from` to `to`, with `old` replaced by `new` in the JSON files.
fn copy_moved(from: &Path, to: &Path, old: &str, new: &str) {
    for file in files(from) {
        let at = to.join(&file);
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        let bytes = std::fs::read(from.join(&file)).unwrap();
        if file.extension().is_some_and(|e| e == "json") {
            let text = String::from_utf8(bytes).unwrap();
            std::fs::write(at, text.replace(old, new)).unwrap();
        } else {
            assert!(
                !bytes.windows(old.len()).any(|b| b == old.as_bytes()),
                "{file:?} holds the path {old}"
            );
            std::fs::write(at, bytes).unwrap();
        }
    }
}

/// The index lists the search `sql` read.
fn lists_read(s: &Session, sql: &str) -> u64 {
    let (_, profile) = block_on(async { s.sql(sql).await?.collect_with_profile().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let json: Value = serde_json::from_str(&profile.to_json()).unwrap();
    json["operators"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|o| o["extra"].as_array().unwrap())
        .find(|x| x["name"] == "lists_probed")
        .map_or(0, |x| x["value"].as_u64().unwrap())
}

/// `tests/fixtures/ai-index/v<n>` holds a table and its index as an engine wrote them in format
/// `n` (see the README there); `KRISHIV_WRITE_FIXTURES=1` writes the folders that are missing.
#[test]
fn an_index_written_in_each_format_is_still_read() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/ai-index");
    for (format, create) in FORMATS {
        let fixture = fixtures.join(format!("v{format}"));
        if std::env::var_os("KRISHIV_WRITE_FIXTURES").is_some() && !fixture.exists() {
            let w = World::new();
            let s = w.open();
            table(&s, "t", 20);
            ok(&s, create);
            let old = w.dir.path().to_str().unwrap();
            copy_moved(&w.dir.path().join("wh"), &fixture, old, PLACEHOLDER);
        }

        let w = World::new();
        let wh = w.dir.path().join("wh");
        copy_moved(&fixture, &wh, PLACEHOLDER, w.dir.path().to_str().unwrap());
        let s = w.open();
        let root = delta_root(&wh);
        ok(
            &s,
            &format!("CREATE TABLE t USING delta LOCATION '{}'", root.display()),
        );
        let folder = w.folder();
        let (_, m) = manifest(&folder);
        assert_eq!(m["format"], format);
        let shown = ok(&s, "SHOW AI INDEXES ON t");
        assert_eq!(shown.len(), 1, "format {format}");
        assert!(shown[0].ends_with('|'), "format {format}: {shown:?}");
        if format == 2 {
            assert_eq!(
                stored(&s, &folder, "term, df", "terms", "term"),
                ["secret0|10", "secret1|10"]
            );
        }

        let search = |top: usize, exact: bool| {
            ok(
                &s,
                &format!(
                    "SELECT id, score FROM vector_search(TABLE(t), 'v', array(CAST(35 AS FLOAT), \
                     CAST(4 AS FLOAT)), top_k => {top}, exact => {exact})"
                ),
            )
        };
        // Lists are read only when the index's files are matched with the table's. So few rows
        // are then read exactly, so the answer alone would not say.
        ok(&s, "SET krishiv.aiIndex.nprobe = 1");
        assert!(
            lists_read(
                &s,
                "SELECT id FROM vector_search(TABLE(t), 'v', array(CAST(35 AS FLOAT), \
                 CAST(4 AS FLOAT)), top_k => 1)"
            ) > 0,
            "format {format}: not used"
        );
        ok(&s, "SET krishiv.aiIndex.nprobe = 1000000");
        assert_eq!(search(5, false), search(5, true), "format {format}");

        insert(&s, "t", 20, 5);
        ok(&s, "REFRESH AI INDEX i ON t");
        assert_eq!(w.folder(), folder);
        assert_eq!(search(5, false), search(5, true), "format {format}");
        assert_eq!(manifest(&folder).1["rows"], 25);
    }
}
