// SPDX-License-Identifier: Apache-2.0
//! `vector_search(TABLE(t), 'v', query)` on Delta tables (feature `delta`, ai-index-1): the exact
//! search, the search through an AI index, and that both give the same rows while the table and
//! its index change.
#![cfg(test)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::types::Float32Type;
use arrow_array::{Array as _, ArrayRef, Int32Array, ListArray, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::{EngineRuntime, Session};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use sha2::{Digest as _, Sha256};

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

    /// A session of a runtime of its own with the memory limit `limit`, with the table at `path`
    /// as `t`.
    fn limited(&self, limit: &str, path: &Path) -> Session {
        let s = Session::builder()
            .config(
                "spark.sql.warehouse.dir",
                self.dir.path().join("wh-limited").to_str().unwrap(),
            )
            .config("krishiv.memory.limit", limit)
            .config("krishiv.metrics.enabled", "true")
            .build()
            .unwrap();
        ok(
            &s,
            &format!("CREATE TABLE t USING delta LOCATION '{}'", path.display()),
        );
        s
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

/// The rows of `sql` and the counters of its index search, `None` for a search without an index.
#[track_caller]
fn searched(s: &Session, sql: &str) -> (Vec<String>, Option<Counters>) {
    let (batches, profile) = block_on(async {
        let df = s.sql(sql).await?;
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
    let counters = count("lists_probed").map(|lists| Counters {
        lists,
        fetched: count("rows_fetched").unwrap(),
        exact: count("exact_fallback").unwrap(),
    });
    (lines(&batches), counters)
}

#[derive(Debug)]
struct Counters {
    lists: u64,
    fetched: u64,
    exact: u64,
}

const COLUMNS: &str = "(id INT, v ARRAY<FLOAT>)";
const LISTS: &str = "OPTIONS (index_type 'ivf_flat', metric 'l2')";
const CODES: &str = "OPTIONS (index_type 'ivf_pq', metric 'l2')";

/// Row `i`'s vector: 2 floats, no two rows equally far from [`Q`].
fn vector(i: usize) -> String {
    format!(
        "array(CAST({} AS FLOAT), CAST({} AS FLOAT))",
        i + 1,
        (i * 7) % 11
    )
}

const Q: &str = "array(100.3, 4.1)";

fn insert(s: &Session, name: &str, from: usize, n: usize) {
    let values: Vec<String> = (from..from + n)
        .map(|i| format!("({i}, {})", vector(i)))
        .collect();
    ok(
        s,
        &format!("INSERT INTO {name} VALUES {}", values.join(", ")),
    );
}

/// `t` with `n` rows and `props`.
fn table(s: &Session, n: usize, props: &str) {
    ok(s, &format!("CREATE TABLE t {COLUMNS} USING delta {props}"));
    insert(s, "t", 0, n);
}

/// The search of `input` for the `k` nearest rows to [`Q`].
fn search(input: &str, k: usize, more: &str) -> String {
    format!("SELECT id, score FROM vector_search(TABLE({input}), 'v', {Q}, top_k => {k}{more})")
}

/// The same rows through the index with every list read, through it with the default number of
/// lists for the first round, exactly, and by an ordinary `ORDER BY`.
#[track_caller]
fn same_rows(s: &Session, input: &str, step: &str) {
    // `FROM` takes a query in parentheses; `TABLE(...)` has its own.
    let table = input
        .strip_prefix('(')
        .and_then(|query| query.strip_suffix(')'))
        .unwrap_or(input);
    let exact = ok(s, &search(table, 5, ", exact => true"));
    let sorted = ok(
        s,
        &format!(
            "SELECT id, vector_l2_distance(v, array(CAST(100.3 AS FLOAT), CAST(4.1 AS FLOAT))) \
             FROM {input} ORDER BY 2 NULLS LAST LIMIT 5"
        ),
    );
    let ids = |rows: &[String]| -> Vec<String> {
        rows.iter()
            .map(|r| r.split('|').next().unwrap().to_owned())
            .collect()
    };
    assert_eq!(ids(&exact), ids(&sorted), "{step}: exact");
    ok(s, "SET krishiv.aiIndex.nprobe = 1000000");
    assert_eq!(ok(s, &search(table, 5, "")), exact, "{step}: all lists");
    ok(s, "RESET krishiv.aiIndex.nprobe");
}

#[test]
fn a_search_without_an_index_is_exact() {
    let w = World::new();
    let s = w.open();
    table(&s, 30, "");
    let sql = "SELECT * FROM vector_search(TABLE(t), 'v', array(1, 0), top_k => 3)";
    let got = ok(&s, sql);
    assert_eq!(got.len(), 3);
    // Cosine when there is no index: row 0 points the same way as the query.
    assert_eq!(got[0], "0|[1.0, 0.0]|1.0");
    assert!(searched(&s, sql).1.is_none());
    // Ten rows when `top_k` is not given.
    assert_eq!(
        ok(
            &s,
            "SELECT * FROM vector_search(TABLE(t), 'v', array(1, 0))"
        )
        .len(),
        10
    );
}

#[test]
fn rows_without_a_score_are_not_returned() {
    let w = World::new();
    let s = w.open();
    ok(&s, &format!("CREATE TABLE t {COLUMNS} USING delta"));
    ok(
        &s,
        "INSERT INTO t VALUES (1, array(1f, 1f)), (2, NULL), (3, array(1f, NULL)), \
         (4, array(0f, 0f)), (5, array(CAST('NaN' AS FLOAT), 1f)), (6, array(-1f, -1f))",
    );
    let sql = "SELECT id FROM vector_search(TABLE(t), 'v', array(1, 1))";
    assert_eq!(ok(&s, sql), ["1", "6"]);
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    // A zero vector has a distance.
    assert_eq!(ok(&s, sql), ["1", "4", "6"]);
}

#[test]
fn a_row_of_another_length_fails_the_search() {
    let w = World::new();
    let s = w.open();
    table(&s, 3, "");
    ok(&s, "INSERT INTO t VALUES (9, array(1f, 2f, 3f))");
    let e = rows(&s, &search("t", 2, "")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::VectorDimensionMismatch, "{e}");
    // A filter below the search takes the row away.
    assert_eq!(
        ok(&s, &search("SELECT * FROM t WHERE id < 9", 2, "")).len(),
        2
    );
}

#[test]
fn an_index_answers_with_a_part_of_its_lists() {
    let w = World::new();
    let s = w.open();
    table(&s, 400, "");
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    let sql = search("t", 5, "");
    let plan = ok(&s, &format!("EXPLAIN {sql}")).join("\n");
    assert!(plan.contains("index=i, approximate, top_k=5"), "{plan}");
    let (found, counters) = searched(&s, &sql);
    let c = counters.unwrap();
    // 20 lists, 5 in the first round; the best 20 candidates are fetched.
    assert!(c.lists < 20 && c.exact == 0, "{c:?}");
    assert!((5..=40).contains(&c.fetched), "{c:?}");
    // One dimension decides: the nearest rows are in the nearest lists.
    assert_eq!(found, ok(&s, &search("t", 5, ", exact => true")));

    let sql = search("t", 5, ", exact => true");
    let plan = ok(&s, &format!("EXPLAIN {sql}")).join("\n");
    assert!(!plan.contains("approximate"), "{plan}");
    assert!(searched(&s, &sql).1.is_none());
}

#[test]
fn an_exact_search_keeps_the_metric_of_the_index() {
    let w = World::new();
    let s = w.open();
    table(&s, 30, "");
    let sql = search("t", 1, ", exact => true");
    let cosine = ok(&s, &sql);
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    let l2 = ok(&s, &sql);
    assert_ne!(cosine, l2);
    assert!(l2[0].starts_with("29|"), "{l2:?}");
    ok(&s, "DROP AI INDEX i ON t");
    assert_eq!(ok(&s, &sql), cosine);
}

#[test]
fn views_and_subqueries_search_the_rows_they_show() {
    let w = World::new();
    let s = w.open();
    table(&s, 400, "");
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    ok(
        &s,
        "CREATE VIEW even AS SELECT v, id FROM t WHERE id % 2 = 0",
    );
    same_rows(&s, "even", "a view");
    let got = ok(&s, &search("even", 5, ""));
    assert_eq!(got.len(), 5);
    assert!(
        got.iter()
            .all(|r| r.split('|').next().unwrap().parse::<i32>().unwrap() % 2 == 0),
        "{got:?}"
    );
    // A filter that leaves few rows still fills `top_k`.
    let few = "(SELECT * FROM t WHERE id >= 393)";
    assert_eq!(
        ok(&s, &search(few, 5, "")),
        ok(&s, &search(few, 5, ", exact => true"))
    );
    // A computed column is not the indexed one.
    let made = "(SELECT id, transform(v, x -> x + 1f) AS v FROM t)";
    let plan = ok(&s, &format!("EXPLAIN {}", search(made, 5, ""))).join("\n");
    assert!(!plan.contains("approximate"), "{plan}");
}

/// Every change of the table between two refreshes, with and without deletion vectors.
fn model(index: &str, props: &str) {
    let w = World::new();
    let s = w.open();
    table(&s, 300, props);
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {index}"));
    same_rows(&s, "t", "built");
    let steps = [
        // Beside the best rows, so a missed file or a deleted row shows.
        "INSERT INTO t VALUES (1000, array(100.25f, 4f)), (1001, array(500f, 1f))",
        "DELETE FROM t WHERE id IN (99, 100)",
        "UPDATE t SET v = array(100.5f, 4f) WHERE id = 7",
        "DELETE FROM t WHERE id BETWEEN 95 AND 103",
        "REFRESH AI INDEX i ON t",
        "DELETE FROM t WHERE id = 1000",
        "INSERT INTO t VALUES (99, array(100f, 4f)), (1002, NULL)",
        "UPDATE t SET v = array(0f, 0f) WHERE id = 7",
        "REFRESH AI INDEX i ON t",
        "DELETE FROM t WHERE id % 3 = 0",
    ];
    for step in steps {
        ok(&s, step);
        same_rows(&s, "t", step);
    }
    ok(&s, "DELETE FROM t");
    assert!(ok(&s, &search("t", 5, "")).is_empty());
}

#[test]
fn an_index_and_the_exact_search_agree_after_every_change() {
    model(LISTS, "");
}

#[test]
fn an_index_and_the_exact_search_agree_with_deletion_vectors() {
    model(
        LISTS,
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')",
    );
}

#[test]
fn an_index_of_codes_and_the_exact_search_agree_after_every_change() {
    model(CODES, "");
}

#[test]
fn an_index_of_codes_and_the_exact_search_agree_with_deletion_vectors() {
    model(
        CODES,
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')",
    );
}

#[test]
fn an_index_of_codes_returns_exact_scores() {
    let w = World::new();
    let s = w.open();
    table(&s, 400, "");
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {CODES}"));
    let sql = search("t", 5, "");
    let plan = ok(&s, &format!("EXPLAIN {sql}")).join("\n");
    assert!(plan.contains("index=i, approximate, top_k=5"), "{plan}");
    let (found, counters) = searched(&s, &sql);
    let c = counters.unwrap();
    // The codes choose which rows are read; the scores come from the rows.
    assert!(c.lists < 20 && c.exact == 0, "{c:?}");
    assert!((5..400).contains(&c.fetched), "{c:?}");
    assert_eq!(found, ok(&s, &search("t", 5, ", exact => true")));
}

#[test]
fn an_index_of_codes_searches_with_every_metric() {
    for metric in ["cosine", "inner_product"] {
        let w = World::new();
        let s = w.open();
        table(&s, 300, "");
        // Neither a zero vector nor NULL has a cosine.
        ok(
            &s,
            "INSERT INTO t VALUES (1000, array(0f, 0f)), (1001, NULL)",
        );
        ok(
            &s,
            &format!("CREATE AI INDEX i ON t (v) OPTIONS (index_type 'ivf_pq', metric '{metric}')"),
        );
        ok(&s, "SET krishiv.aiIndex.nprobe = 1000000");
        let (found, counters) = searched(&s, &search("t", 5, ""));
        assert_eq!(counters.unwrap().exact, 0, "{metric}");
        let exact = ok(&s, &search("t", 5, ", exact => true"));
        // Some of the best cosines are the same number, so the ids are not compared.
        let scores = |rows: &[String]| -> Vec<String> {
            rows.iter()
                .map(|r| r.split('|').nth(1).unwrap().to_owned())
                .collect()
        };
        assert_eq!(scores(&found), scores(&exact), "{metric}");
        // A query without a direction is answered as the exact search answers it.
        let zero = "SELECT id, score FROM vector_search(TABLE(t), 'v', array(0, 0), top_k => 5";
        assert_eq!(
            scores(&ok(&s, &format!("{zero})"))),
            scores(&ok(&s, &format!("{zero}, exact => true)"))),
            "{metric}"
        );
    }
}

#[test]
fn an_index_whose_codes_are_gone_leaves_the_exact_search() {
    for damaged in ["codebook", "codes-"] {
        let w = World::new();
        let s = w.open();
        table(&s, 300, "");
        ok(&s, &format!("CREATE AI INDEX i ON t (v) {CODES}"));
        let want = ok(&s, &search("t", 5, ", exact => true"));
        let mut removed = 0;
        for build in children(&w.folder()) {
            if !build.is_dir() || build.ends_with("log") {
                continue;
            }
            for file in children(&build) {
                let name = file.file_name().unwrap().to_string_lossy().into_owned();
                if name.starts_with(damaged) {
                    std::fs::remove_file(file).unwrap();
                    removed += 1;
                }
            }
        }
        assert!(removed > 0, "{damaged}: no such file");
        assert_eq!(ok(&w.open(), &search("t", 5, "")), want, "{damaged}");
    }
}

#[test]
fn an_index_that_cannot_be_read_leaves_the_exact_search() {
    let w = World::new();
    let s = w.open();
    table(&s, 300, "");
    let exact = search("t", 5, ", exact => true");
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    let want = ok(&s, &exact);
    let folder = w.folder();
    let log = children(&folder.join("log")).pop().unwrap();
    let text = std::fs::read_to_string(&log).unwrap();

    // A format this version does not read.
    let mut value: Value = serde_json::from_str(&text).unwrap();
    value["min_reader"] = 99.into();
    std::fs::write(&log, value.to_string()).unwrap();
    assert_eq!(ok(&w.open(), &search("t", 5, "")), want);
    // A manifest that is not one.
    std::fs::write(&log, "{").unwrap();
    assert_eq!(ok(&w.open(), &search("t", 5, "")), want);
    // A build whose files are gone.
    std::fs::write(&log, &text).unwrap();
    for path in children(&folder) {
        if path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("build-")
        {
            std::fs::remove_dir_all(path).unwrap();
        }
    }
    assert_eq!(ok(&w.open(), &search("t", 5, "")), want);
}

#[test]
fn a_query_vector_of_another_length_than_the_index_fails_as_an_exact_search() {
    let w = World::new();
    let s = w.open();
    table(&s, 300, "");
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    let e = rows(
        &s,
        "SELECT * FROM vector_search(TABLE(t), 'v', array(1, 2, 3))",
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::VectorDimensionMismatch, "{e}");
}

/// Numbers of the standard normal distribution from a fixed seed.
struct Normal(u64);

impl Normal {
    fn unit(&mut self) -> f64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        f64::from(u32::try_from((z ^ (z >> 31)) >> 32).unwrap()) / f64::from(u32::MAX)
    }

    fn next(&mut self) -> f32 {
        let r = (-2.0 * self.unit().max(1e-12).ln()).sqrt();
        #[expect(clippy::cast_possible_truncation, reason = "test data")]
        let x = (r * (std::f64::consts::TAU * self.unit()).cos()) as f32;
        x
    }
}

const DIM: usize = 64;

/// The ids of the ten best rows for `q`, computed here.
fn best(data: &[Vec<f32>], q: &[f32], metric: &str) -> Vec<usize> {
    let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>();
    let mut all: Vec<(f32, usize)> = data
        .iter()
        .enumerate()
        .map(|(i, v)| {
            // Smaller is better.
            let score = match metric {
                "l2" => v.iter().zip(q).map(|(x, y)| (x - y) * (x - y)).sum(),
                "cosine" => -dot(v, q) / dot(v, v).sqrt(),
                _ => -dot(v, q),
            };
            (score, i)
        })
        .collect();
    all.select_nth_unstable_by(9, |a, b| a.0.total_cmp(&b.0));
    all[..10].iter().map(|x| x.1).collect()
}

/// `data` as the temporary table `made`, a row's place as its `id`.
fn made(s: &Session, data: &[Vec<f32>]) {
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::List(item), true),
    ]));
    let ids = Int32Array::from_iter_values(0..i32::try_from(data.len()).unwrap());
    let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(
        data.iter().map(|v| Some(v.iter().copied().map(Some))),
    );
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(vectors)]).unwrap();
    s.register_batches("made", schema, vec![batch]).unwrap();
}

/// Recall@10 of at least 0.95 with the default `nprobe` (design §8). A miss changes the default
/// or the training, never the limit.
fn recall(kind: &str, metric: &str) {
    let mut rng = Normal(42);
    let centers: Vec<Vec<f32>> = (0..200)
        .map(|_| (0..DIM).map(|_| rng.next()).collect())
        .collect();
    // As wide as the centers are apart, so that the clusters overlap.
    let mut points = |n: usize| -> Vec<Vec<f32>> {
        (0..n)
            .map(|i| centers[i % 200].iter().map(|c| c + rng.next()).collect())
            .collect()
    };
    let data = points(50_000);
    let queries = points(200);

    let w = World::new();
    let s = w.open();
    made(&s, &data);
    ok(&s, &format!("CREATE TABLE t {COLUMNS} USING delta"));
    ok(&s, "INSERT INTO t SELECT * FROM made");
    ok(
        &s,
        &format!("CREATE AI INDEX i ON t (v) OPTIONS (index_type '{kind}', metric '{metric}')"),
    );
    let mut hits = 0;
    for q in &queries {
        let text: Vec<String> = q.iter().map(|x| format!("{x}f")).collect();
        let (got, counters) = searched(
            &s,
            &format!(
                "SELECT id FROM vector_search(TABLE(t), 'v', array({}))",
                text.join(", ")
            ),
        );
        let c = counters.unwrap();
        assert_eq!(c.exact, 0, "{c:?}");
        let want = best(&data, q, metric);
        hits += got
            .iter()
            .filter(|id| want.contains(&id.parse::<usize>().unwrap()))
            .count();
    }
    // 200 queries of 10 rows: 0.95 is 1,900 rows.
    assert!(hits >= 1_900, "{kind}, {metric}: {hits} of 2000");
}

#[test]
fn recall_with_l2() {
    recall("ivf_flat", "l2");
}

#[test]
fn recall_with_cosine() {
    recall("ivf_flat", "cosine");
}

#[test]
fn recall_with_inner_product() {
    recall("ivf_flat", "inner_product");
}

#[test]
fn recall_of_codes_with_l2() {
    recall("ivf_pq", "l2");
}

#[test]
fn recall_of_codes_with_cosine() {
    recall("ivf_pq", "cosine");
}

#[test]
fn recall_of_codes_with_inner_product() {
    recall("ivf_pq", "inner_product");
}

/// 100,000 rows of [`DIM`] floats in a Delta table, about 25 MB, and a query near one of them.
fn large(w: &World) -> (PathBuf, String) {
    let mut rng = Normal(7);
    let data: Vec<Vec<f32>> = (0..100_000)
        .map(|_| (0..DIM).map(|_| rng.next()).collect())
        .collect();
    let s = w.open();
    made(&s, &data);
    let path = w.dir.path().join("large");
    ok(
        &s,
        &format!(
            "CREATE TABLE t {COLUMNS} USING delta LOCATION '{}'",
            path.display()
        ),
    );
    ok(&s, "INSERT INTO t SELECT * FROM made");
    let q: Vec<String> = data[123].iter().map(|x| format!("{x}f")).collect();
    (path, format!("array({})", q.join(", ")))
}

#[test]
fn an_index_is_built_and_searched_with_little_memory() {
    let w = World::new();
    let (path, q) = large(&w);
    let sql = |more: &str| {
        format!("SELECT id, score FROM vector_search(TABLE(t), 'v', {q}, top_k => 5{more})")
    };
    let s = w.limited("24MB", &path);
    let spilled = || {
        s.metrics()
            .counter("krishiv.query.spill.files", &[])
            .unwrap_or(0.0)
    };
    assert!(spilled() < 1.0, "the runtime is new");
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    assert!(spilled() >= 1.0, "the build did not spill");
    let exact = ok(&s, &sql(", exact => true"));
    assert!(exact[0].starts_with("123|"), "{exact:?}");
    ok(&s, "SET krishiv.aiIndex.nprobe = 1000000");
    let (found, counters) = searched(&s, &sql(""));
    assert!(counters.is_some());
    assert_eq!(found, exact);
}

#[test]
fn a_build_without_enough_memory_leaves_no_index() {
    let w = World::new();
    let (path, _) = large(&w);
    let s = w.limited("16MB", &path);
    let e = rows(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}")).unwrap_err();
    let memory = |c: ErrorClass| {
        matches!(
            c,
            ErrorClass::UnableToAcquireMemory | ErrorClass::KrishivQueryAbortedOutOfMemory
        )
    };
    assert!(
        memory(e.error_class()) || e.causes().any(|c| memory(c.error_class())),
        "{e}"
    );
    assert!(ok(&s, "SHOW AI INDEXES ON t").is_empty());
    // Not a file of the build is left.
    let mut todo = w.folders();
    while let Some(path) = todo.pop() {
        assert!(path.is_dir(), "{path:?} is left");
        todo.extend(children(&path));
    }
}

/// A table `t` and its index `i` as the first version of the file format wrote them.
fn format_1() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/ai-index/v1-deletion-vectors")
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for path in children(from) {
        let target = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_dir(&path, &target);
        } else {
            std::fs::copy(&path, target).unwrap();
        }
    }
}

/// The test's directory with its links resolved, as the table's location names it.
fn root(w: &World) -> PathBuf {
    w.dir.path().canonicalize().unwrap()
}

/// Wrote [`format_1`] once. Never run it again: the fixture shows that files of an older version
/// stay readable, so a later format gets a folder of its own.
#[test]
#[ignore = "wrote the fixture of format 1 once"]
fn write_the_format_1_fixture() {
    let to = format_1();
    assert!(!to.exists(), "{} is never written again", to.display());
    let w = World::new();
    let s = w.open();
    let dir = root(&w);
    table(
        &s,
        200,
        &format!(
            "LOCATION '{}' TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')",
            dir.join("t").display()
        ),
    );
    ok(&s, "DELETE FROM t WHERE id = 99");
    ok(&s, &format!("CREATE AI INDEX i ON t (v) {LISTS}"));
    ok(&s, "INSERT INTO t VALUES (1000, array(100.25f, 4f))");
    same_rows(&s, "t", "written");
    copy_dir(&dir.join("t"), &to.join("t"));
    let index = w.folder();
    copy_dir(&index, &to.join("wh").join(index.file_name().unwrap()));
}

/// The directory the fixture's table was in when it was written, from the table's pointer.
fn written_in(table: &Path) -> String {
    let location = children(&table.join("_delta_log"))
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .flat_map(|p| {
            let text = std::fs::read_to_string(p).unwrap();
            text.lines()
                .map(|l| serde_json::from_str::<Value>(l).unwrap())
                .collect::<Vec<_>>()
        })
        .filter_map(|action| {
            let text = action["metaData"]["configuration"]["krishiv.ai-index"].as_str()?;
            let pointer: Value = serde_json::from_str(text).unwrap();
            Some(pointer["location"].as_str().unwrap().to_owned())
        })
        .next_back()
        .unwrap();
    let path = location.strip_prefix("file://").unwrap_or(&location);
    // The index is in the warehouse, `wh`, below the test's directory.
    let (dir, _) = path.rsplit_once("/wh/").unwrap();
    dir.to_owned()
}

/// Moves the copied fixture from the directory `old` to `new`. An index names its folder by its
/// whole path, so the pointer changes. The fixture's `files.parquet` also holds whole paths, from
/// before an index named its table's files relative to the table (no release wrote them that way):
/// they become the relative names, with the checksum; the centroids and the lists stay as written.
fn moved(old: &str, new: &Path, index: &Path) {
    let new = new.to_str().unwrap();
    for path in children(&Path::new(new).join("t/_delta_log")) {
        if let Ok(text) = std::fs::read_to_string(&path) {
            std::fs::write(&path, text.replace(old, new)).unwrap();
        }
    }
    let log = children(&index.join("log")).pop().unwrap();
    let mut manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(&log).unwrap()).unwrap();
    assert_eq!(manifest["format"], 1);
    let files = index.join(manifest["files"]["path"].as_str().unwrap());
    let batches: Vec<RecordBatch> =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&files).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .map(Result::unwrap)
            .collect();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batches[0].schema(), None).unwrap();
    for batch in &batches {
        let at = batch.schema().index_of("path").unwrap();
        let paths: &StringArray = batch.column(at).as_any().downcast_ref().unwrap();
        // A store's paths have no leading slash.
        let table = format!("{}/t/", old.trim_start_matches('/'));
        let paths = StringArray::from_iter_values(paths.iter().map(|p| {
            let p = p.unwrap();
            p.strip_prefix(&table).unwrap_or(p)
        }));
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        columns[at] = Arc::new(paths);
        writer
            .write(&RecordBatch::try_new(batch.schema(), columns).unwrap())
            .unwrap();
    }
    writer.close().unwrap();
    manifest["files"]["size"] = out.len().into();
    let sum: Vec<String> = Sha256::digest(&out)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    manifest["files"]["sha256"] = sum.concat().into();
    std::fs::write(&files, out).unwrap();
    std::fs::write(&log, manifest.to_string()).unwrap();
}

#[test]
fn an_index_of_format_1_is_searched_and_refreshed() {
    let w = World::new();
    let dir = root(&w);
    copy_dir(&format_1(), &dir);
    let t = dir.join("t");
    moved(&written_in(&t), &dir, &w.folder());

    let s = w.open();
    ok(
        &s,
        &format!("CREATE TABLE t USING delta LOCATION '{}'", t.display()),
    );
    let check = |step: &str| {
        same_rows(&s, "t", step);
        // A round of 16 rows: more than a tenth of the 200 rows would be read exactly instead.
        let (found, counters) = searched(&s, &search("t", 4, ""));
        let c = counters.unwrap();
        // The rows come from the index, not from the exact search it falls back to.
        assert!(
            c.lists > 0 && c.fetched > 0 && c.exact == 0,
            "{step}: {c:?}"
        );
        // The later file's row is the nearest; the deleted one would be among the four.
        assert!(found[0].starts_with("1000|"), "{step}: {found:?}");
        assert!(
            !found.iter().any(|r| r.starts_with("99|")),
            "{step}: {found:?}"
        );
    };
    check("as written");
    ok(&s, "REFRESH AI INDEX i ON t");
    check("refreshed");
}
