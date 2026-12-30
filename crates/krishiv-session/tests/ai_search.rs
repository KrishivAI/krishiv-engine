// SPDX-License-Identifier: Apache-2.0
//! `ai_search(TABLE(t), 'words', mode => 'keyword')` without an index: the rows, their order and
//! their BM25 scores against a plain count of the words in every text.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_kernels::bm25::{Bm25Params, bm25};
use krishiv_session::{DenyAll, Session};

const DOCS: &[(i32, Option<&str>)] = &[
    (1, Some("The red apple and the green apple")),
    (2, Some("the pear")),
    (3, None),
    (4, Some("")),
    (5, Some("The APPLE, the pear; the plum.")),
    (6, Some("the end")),
    (7, Some("an apple")),
];

fn session(docs: &[(i32, Option<&str>)]) -> Session {
    let s = Session::builder().build().unwrap();
    view(&s, "docs", docs);
    s
}

fn view(s: &Session, name: &str, docs: &[(i32, Option<&str>)]) {
    let rows: Vec<String> = docs
        .iter()
        .map(|(id, body)| {
            let body = body.map_or("CAST(NULL AS STRING)".to_owned(), |b| format!("'{b}'"));
            format!("({id}, {body})")
        })
        .collect();
    let sql = format!(
        "CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT * FROM VALUES {} AS v(id, body)",
        rows.join(", ")
    );
    block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
}

/// The `id` and `score` of every row of `SELECT id, score FROM <from>`, in the order returned.
fn scored(s: &Session, from: &str) -> Result<Vec<(i32, f64)>, KrishivError> {
    let sql = format!("SELECT id, score FROM {from}");
    let batches = block_on(async { s.sql(&sql).await?.collect().await })?;
    let mut out = Vec::new();
    for b in &batches {
        let ids = b.column(0).as_primitive::<Int32Type>();
        let scores = b.column(1).as_primitive::<Float64Type>();
        out.extend((0..b.num_rows()).map(|i| (ids.value(i), scores.value(i))));
    }
    Ok(out)
}

#[track_caller]
fn search(s: &Session, table: &str, query: &str, extra: &str) -> Vec<(i32, f64)> {
    let from = format!("ai_search(TABLE({table}), '{query}', mode => 'keyword'{extra})");
    scored(s, &from).unwrap_or_else(|e| panic!("{from}: {e}"))
}

fn cut(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_owned)
        .collect()
}

/// What a search of `docs` for the different words `query` must return: best first, ties by place.
#[expect(clippy::cast_precision_loss, reason = "small counts")]
fn expected(docs: &[(i32, Option<&str>)], query: &[&str]) -> Vec<(i32, f64)> {
    let texts: Vec<(i32, Vec<String>)> = docs
        .iter()
        .filter_map(|(id, body)| Some((*id, cut((*body)?))))
        .collect();
    let all: usize = texts.iter().map(|(_, words)| words.len()).sum();
    let average = all as f64 / texts.len() as f64;
    let mut out = Vec::new();
    for (id, words) in &texts {
        let mut score = 0.0;
        for q in query {
            let tf = words.iter().filter(|w| w == q).count();
            let df = texts
                .iter()
                .filter(|(_, words)| words.iter().any(|w| w == q))
                .count();
            score += bm25(
                Bm25Params::default(),
                u32::try_from(tf).unwrap(),
                df as u64,
                u32::try_from(words.len()).unwrap(),
                average,
                texts.len() as u64,
            );
        }
        if words.iter().any(|w| query.contains(&w.as_str())) {
            out.push((*id, score));
        }
    }
    out.sort_by(|a, b| b.1.total_cmp(&a.1));
    out
}

#[track_caller]
fn same(got: &[(i32, f64)], want: &[(i32, f64)]) {
    let ids = |rows: &[(i32, f64)]| rows.iter().map(|r| r.0).collect::<Vec<_>>();
    assert_eq!(ids(got), ids(want), "got {got:?}, want {want:?}");
    for (g, w) in got.iter().zip(want) {
        assert!((g.1 - w.1).abs() < 1e-12, "got {got:?}, want {want:?}");
    }
}

#[test]
fn scores_are_bm25_over_every_text() {
    let s = session(DOCS);
    for query in [
        vec!["apple"],
        vec!["pear", "apple"],
        vec!["plum", "nowhere"],
    ] {
        let want = expected(DOCS, &query);
        assert!(!want.is_empty());
        same(&search(&s, "docs", &query.join(" "), ""), &want);
        same(
            &search(&s, "docs", &query.join(" "), ", exact => true"),
            &want,
        );
    }
    // Case, punctuation and a repeated word do not count.
    same(
        &search(&s, "docs", "Apple; apple", ""),
        &expected(DOCS, &["apple"]),
    );
}

#[test]
fn a_word_in_every_text_still_scores() {
    let docs = &[
        (1, Some("the a")),
        (2, Some("the")),
        (3, Some("the the b c")),
    ];
    let got = search(&session(docs), "docs", "the", "");
    assert_eq!(got.len(), 3);
    assert!(got.iter().all(|r| r.1 > 0.0));
    same(&got, &expected(docs, &["the"]));
}

#[test]
fn a_very_long_text_is_scored_by_its_length() {
    let long = format!("apple {}", "filler ".repeat(100_000));
    let docs = &[
        (1, Some(long.as_str())),
        (2, Some("apple pie")),
        (3, Some("pie")),
    ];
    let got = search(&session(docs), "docs", "apple", "");
    assert_eq!(got.first().map(|r| r.0), Some(2));
    same(&got, &expected(docs, &["apple"]));
}

#[test]
fn a_search_that_matches_nothing_returns_no_row() {
    let s = session(DOCS);
    for query in ["nowhere", "", " .,- "] {
        assert!(search(&s, "docs", query, "").is_empty(), "{query}");
    }
    view(&s, "blank", &[(1, None), (2, Some(""))]);
    assert!(search(&s, "blank", "apple", "").is_empty());
    assert!(search(&s, "(SELECT * FROM docs WHERE false)", "apple", "").is_empty());
}

#[test]
fn top_k_keeps_the_best_rows() {
    let s = session(DOCS);
    let want = expected(DOCS, &["apple", "pear"]);
    for k in 1..=want.len() {
        let got = search(&s, "docs", "apple pear", &format!(", top_k => {k}"));
        same(&got, &want[..k]);
    }
}

#[test]
fn equal_scores_go_by_the_place_in_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    for sql in [
        "CREATE TABLE same (id INT, body STRING) USING parquet",
        "INSERT INTO same SELECT CAST(id AS INT), 'one apple' FROM range(0, 500, 1, 1)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    }
    let ids: Vec<i32> = search(&s, "same", "apple", ", top_k => 20")
        .iter()
        .map(|r| r.0)
        .collect();
    assert_eq!(ids, (0..20).collect::<Vec<_>>());
}

#[test]
fn a_row_the_view_hides_changes_neither_score_nor_order() {
    let s = session(DOCS);
    let sql = "CREATE TEMPORARY VIEW some AS SELECT * FROM docs WHERE id NOT IN (1, 6)";
    block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    let left: Vec<_> = DOCS
        .iter()
        .copied()
        .filter(|(id, _)| ![1, 6].contains(id))
        .collect();
    let got = search(&s, "some", "apple pear", "");
    same(&got, &expected(&left, &["apple", "pear"]));
    assert_ne!(got, search(&s, "docs", "apple pear", ""));
}

#[test]
fn the_match_is_named_beside_the_tables_columns() {
    let s = session(DOCS);
    let sql =
        "SELECT * FROM ai_search(TABLE(docs), 'plum', mode => 'keyword', columns => array('body'))";
    let batches = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    let b = batches.iter().find(|b| b.num_rows() > 0).unwrap();
    let schema = b.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        ["id", "body", "score", "matched_column", "matched_chunk"]
    );
    let text = |i: usize| arrow_cast::display::array_value_to_string(b.column(i), 0).unwrap();
    assert_eq!(text(3), "body");
    assert_eq!(text(4), "The APPLE, the pear; the plum.");
}

#[test]
fn a_search_joins_and_filters_like_a_table() {
    let s = session(DOCS);
    let from = "ai_search(TABLE(docs), 'apple pear', mode => 'keyword') WHERE id > 2 ORDER BY id";
    // The filter is on the result: the scores stay those of the whole table.
    let mut want = expected(DOCS, &["apple", "pear"]);
    want.retain(|r| r.0 > 2);
    want.sort_by_key(|r| r.0);
    same(&scored(&s, from).unwrap(), &want);
}

#[test]
fn a_table_the_caller_may_not_read_is_not_searched() {
    let s = Session::builder()
        .access_policy(Arc::new(DenyAll))
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("body", DataType::Utf8, true),
    ]));
    s.register_batches("docs", schema, Vec::new()).unwrap();
    let e = scored(&s, "ai_search(TABLE(docs), 'apple', mode => 'keyword')").unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_INSUFFICIENT_PERMISSIONS");
}

#[test]
fn a_null_text_is_no_document_of_any_word() {
    let docs: &[(i32, Option<&str>)] = &[(1, None), (2, None), (3, Some("apple pie"))];
    let s = session(docs);
    same(
        &search(&s, "docs", "apple", ""),
        &expected(docs, &["apple"]),
    );
}

#[test]
fn a_table_that_reads_differently_each_time_is_not_searched() {
    let s = session(DOCS);
    let sql = "CREATE TEMPORARY VIEW r AS SELECT id, body, rand() AS x FROM docs";
    block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    let e = scored(&s, "ai_search(TABLE(r), 'apple', mode => 'keyword')").unwrap_err();
    assert!(e.to_string().contains("nondeterministic"), "{e}");
}
