// SPDX-License-Identifier: Apache-2.0
//! `ai_search(TABLE(t), 'words', mode => 'keyword')` through the words of an AI index on Delta
//! tables (feature `delta`): the same rows and scores as reading every row, while the table and
//! its index change.
#![cfg(test)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_kernels::bm25::{Bm25Params, bm25};
use krishiv_session::{EngineRuntime, Session};
use serde_json::Value;

struct World {
    rt: Arc<EngineRuntime>,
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
        Self { rt, dir }
    }

    fn open(&self) -> Session {
        Session::builder()
            .runtime(Arc::clone(&self.rt))
            .build()
            .unwrap()
    }

    /// The one index folder below the test's directory.
    fn folder(&self) -> PathBuf {
        let mut found = self.folders();
        assert_eq!(found.len(), 1, "{found:?}");
        found.remove(0)
    }

    /// The index folders below the test's directory.
    fn folders(&self) -> Vec<PathBuf> {
        let mut found = Vec::new();
        let mut todo = vec![self.dir.path().to_path_buf()];
        while let Some(dir) = todo.pop() {
            for path in children(&dir) {
                if !path.is_dir() {
                    continue;
                }
                if path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("__ai_index_")
                {
                    found.push(path);
                } else {
                    todo.push(path);
                }
            }
        }
        found
    }
}

fn children(dir: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    out.sort();
    out
}

fn lines(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            let row: Vec<String> = b
                .columns()
                .iter()
                .map(|c| arrow_cast::display::array_value_to_string(c, r).unwrap())
                .collect();
            out.push(row.join("|"));
        }
    }
    out
}

/// Every row of `sql`, its columns joined by `|`.
fn rows(s: &Session, sql: &str) -> Result<Vec<String>, KrishivError> {
    block_on(async { Ok(lines(&s.sql(sql).await?.collect().await?)) })
}

#[track_caller]
fn ok(s: &Session, sql: &str) -> Vec<String> {
    rows(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}
/// The `id` and score of every row a search returned, in order.
type Found = Vec<(i32, f64)>;

/// The rows of a search for `words` in `t`, and the rows its index gave it, `None` when it read
/// every row without an index.
#[track_caller]
fn searched(s: &Session, words: &str, more: &str) -> (Found, Option<u64>) {
    let (found, fetched, _) = searched_counting(s, words, more);
    (found, fetched)
}

/// [`searched`], with the searches that read every row although the table has an index.
#[track_caller]
fn searched_counting(s: &Session, words: &str, more: &str) -> (Found, Option<u64>, Option<u64>) {
    let sql = format!(
        "SELECT id, score FROM ai_search(TABLE(t), '{words}', mode => 'keyword', \
         columns => array('body'){more})"
    );
    let (batches, profile) = block_on(async {
        let df = s.sql(&sql).await?;
        df.collect_with_profile().await
    })
    .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let json: Value = serde_json::from_str(&profile.to_json()).unwrap();
    let count = |name: &str| {
        json["operators"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|o| o["extra"].as_array().unwrap())
            .find(|x| x["name"] == name)
            .map(|x| x["value"].as_u64().unwrap())
    };
    let found = lines(&batches)
        .iter()
        .map(|row| {
            let (id, score) = row.split_once('|').unwrap();
            (id.parse().unwrap(), score.parse().unwrap())
        })
        .collect();
    (found, count("rows_fetched"), count("exact_fallback"))
}

#[track_caller]
fn same(got: &Found, want: &Found, step: &str) {
    let ids = |rows: &Found| rows.iter().map(|r| r.0).collect::<Vec<_>>();
    assert_eq!(ids(got), ids(want), "{step}");
    for (g, w) in got.iter().zip(want) {
        assert!((g.1 - w.1).abs() < 1e-9, "{step}: {g:?}, want {w:?}");
    }
}

const QUERIES: [&str; 5] = [
    "common",
    "third seventh",
    "w42",
    "w7 third nowhere",
    "Common; COMMON w199",
];

/// Every query gives the rows and scores of reading every row, and used the index.
#[track_caller]
fn agree(s: &Session, step: &str) {
    for words in QUERIES {
        for k in [1, 5, 1000] {
            let k = format!(", top_k => {k}");
            let (want, none) = searched(s, words, &format!("{k}, exact => true"));
            assert_eq!(none, None, "{step}: {words}: exact");
            let (got, fetched, fallback) = searched_counting(s, words, &k);
            assert!(fetched.is_some(), "{step}: {words}: no index was used");
            assert_eq!(fallback, Some(0), "{step}: {words}: every row was read");
            same(&got, &want, &format!("{step}: {words}{k}"));
        }
    }
}

/// Row `i`'s text: a word of every row, words of some rows, a word of its own, and a length that
/// changes from row to row. Every 50th row has no text and every 50th an empty one.
fn text(i: usize) -> String {
    match i % 50 {
        20 => return "CAST(NULL AS STRING)".to_owned(),
        21 => return "''".to_owned(),
        _ => {}
    }
    let mut words = vec!["Common".to_owned(), format!("w{i}")];
    if i.is_multiple_of(3) {
        words.push("third".to_owned());
    }
    if i.is_multiple_of(7) {
        words.push("seventh, seventh".to_owned());
    }
    words.extend((0..i % 5).map(|n| format!("filler{n}")));
    format!("'{}'", words.join(" "))
}

fn insert(s: &Session, from: usize, n: usize) {
    let values: Vec<String> = (from..from + n)
        .map(|i| format!("({i}, {})", text(i)))
        .collect();
    ok(s, &format!("INSERT INTO t VALUES {}", values.join(", ")));
}

fn table(s: &Session, n: usize, props: &str) {
    ok(
        s,
        &format!("CREATE TABLE t (id INT, body STRING) USING delta {props}"),
    );
    insert(s, 0, n);
}

fn index(s: &Session) {
    ok(s, "CREATE AI INDEX i ON t (body) OPTIONS (keyword 'bm25')");
}

#[test]
fn the_index_gives_the_rows_of_the_scan() {
    let w = World::new();
    let s = w.open();
    table(&s, 300, "");
    assert_eq!(searched(&s, "w42", "").1, None, "no index yet");
    index(&s);
    agree(&s, "built");
    // A word no text has.
    assert!(searched(&s, "nowhere", "").0.is_empty());
}

#[test]
fn rows_added_after_the_build_are_found_and_counted() {
    let w = World::new();
    let s = w.open();
    table(&s, 200, "");
    index(&s);
    insert(&s, 200, 60);
    agree(&s, "one new file");
    insert(&s, 260, 40);
    agree(&s, "two new files");
    assert_eq!(searched(&s, "w299", "").0[0].0, 299);
    ok(&s, "REFRESH AI INDEX i ON t");
    agree(&s, "refreshed");
}

/// Deleted and rewritten rows are never returned; the scores agree again after a refresh.
#[track_caller]
fn changes(props: &str) {
    let w = World::new();
    let s = w.open();
    table(&s, 200, props);
    index(&s);
    ok(&s, "DELETE FROM t WHERE id % 3 = 0");
    let ids = |words: &str, more: &str| -> Vec<i32> {
        let mut ids: Vec<i32> = searched(&s, words, more).0.iter().map(|r| r.0).collect();
        ids.sort_unstable();
        ids
    };
    for words in QUERIES {
        assert_eq!(
            ids(words, ", top_k => 1000"),
            ids(words, ", top_k => 1000, exact => true"),
            "deleted: {words}"
        );
    }
    assert!(ids("third", "").is_empty());
    ok(&s, "UPDATE t SET body = 'moved text' WHERE id = 100");
    assert_eq!(ids("moved", ""), [100]);
    assert!(ids("w100", "").is_empty(), "the old text of a changed row");
    ok(&s, "REFRESH AI INDEX i ON t");
    agree(&s, "refreshed");
}

#[test]
fn deleted_and_changed_rows_are_not_returned() {
    changes("");
}

#[test]
fn deleted_and_changed_rows_are_not_returned_with_deletion_vectors() {
    changes("TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')");
}

#[test]
fn the_scores_use_the_numbers_of_the_index() {
    let w = World::new();
    let s = w.open();
    table(&s, 100, "");
    index(&s);
    let log = children(&w.folder().join("log")).pop().unwrap();
    let mut value: Value = serde_json::from_str(&std::fs::read_to_string(&log).unwrap()).unwrap();
    assert!(value["keyword"]["k1"].is_number(), "{value}");
    value["keyword"]["k1"] = 0.0.into();
    std::fs::write(&log, value.to_string()).unwrap();
    // With k1 = 0 neither the count of a word in a text nor the text's length matters.
    let (got, fetched) = searched(&w.open(), "seventh", ", top_k => 1000");
    assert!(fetched.is_some());
    // Every match then scores the word's idf, over the 98 texts that are not null.
    let ids: Vec<i32> = (0..100)
        .step_by(7)
        .filter(|i| ![20, 21].contains(&(i % 50)))
        .collect();
    let k1_0 = Bm25Params::new(0.0, 0.75).unwrap();
    let idf = bm25(k1_0, 1, ids.len() as u64, 1, 1.0, 98);
    let mut got = got;
    got.sort_by_key(|r| r.0);
    same(&got, &ids.iter().map(|&i| (i, idf)).collect(), "k1 = 0");
}

#[test]
fn an_index_that_cannot_be_read_leaves_the_scan() {
    let w = World::new();
    let s = w.open();
    table(&s, 200, "");
    index(&s);
    let (want, _) = searched(&s, "third w42", ", exact => true");
    let folder = w.folder();
    let log = children(&folder.join("log")).pop().unwrap();
    let text = std::fs::read_to_string(&log).unwrap();
    let check = |step: &str| same(&searched(&w.open(), "third w42", "").0, &want, step);

    // A manifest that is not one.
    std::fs::write(&log, "{").unwrap();
    check("damaged manifest");
    std::fs::write(&log, &text).unwrap();
    let build = children(&folder)
        .into_iter()
        .find(|p| {
            let name = p.file_name().unwrap().to_string_lossy().into_owned();
            name.starts_with("build-")
        })
        .unwrap();
    // Files that are not Parquet files, then none at all.
    for file in children(&build) {
        std::fs::write(file, "not a file of an index").unwrap();
    }
    check("damaged files");
    std::fs::remove_dir_all(&build).unwrap();
    check("missing files");
}
