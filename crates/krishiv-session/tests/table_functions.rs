// SPDX-License-Identifier: Apache-2.0
//! `Session::table_function` (PySpark's `spark.tvf`): each function called with columns gives the
//! rows and the schema of SQL's `SELECT * FROM f(..)`, and `stack` works in a DataFrame's select.
#![cfg(test)]

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_session::functions::expr;
use krishiv_session::{Column, DataFrame, Session};

fn rows(df: &DataFrame) -> Vec<RecordBatch> {
    let batches = block_on(df.collect()).unwrap();
    batches.into_iter().filter(|b| b.num_rows() > 0).collect()
}

fn args(texts: &[&str]) -> Vec<Column> {
    texts.iter().map(|t| expr(t).unwrap()).collect()
}

fn class_of(df: &DataFrame) -> String {
    match block_on(df.collect()) {
        Ok(_) => "OK".to_owned(),
        Err(e) => e.error_class().name().to_owned(),
    }
}

#[test]
fn a_call_gives_the_rows_of_the_sql_call() {
    let session = Session::new().unwrap();
    let cases: &[(&str, &[&str], usize)] = &[
        ("explode", &["array(1, 2)"], 2),
        ("EXPLODE", &["map('a', 1, 'b', 2)"], 2),
        ("explode", &["cast(null as array<int>)"], 0),
        ("explode_outer", &["cast(null as array<int>)"], 1),
        ("posexplode", &["array('x', 'y')"], 2),
        ("posexplode_outer", &["cast(null as map<string, int>)"], 1),
        ("inline", &["array(struct(1, 'a'), struct(2, 'b'))"], 2),
        ("inline_outer", &["cast(null as array<struct<a: int>>)"], 1),
        ("json_tuple", &["'{\"a\": 1, \"b\": 2}'", "'a'", "'b'"], 1),
        ("stack", &["2", "1", "2", "3"], 2),
        ("variant_explode", &["parse_json('[1, 2]')"], 2),
        ("variant_explode_outer", &["parse_json('[]')"], 1),
    ];
    for (name, texts, count) in cases {
        let got = rows(&session.table_function(name, args(texts)));
        let sql = format!("SELECT * FROM {name}({})", texts.join(", "));
        let want = rows(&block_on(session.sql(&sql)).unwrap());
        assert_eq!(got, want, "{sql}");
        let n: usize = got.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(n, *count, "{sql}");
    }
    let keywords = rows(&session.table_function("sql_keywords", args(&[])));
    let want = rows(&block_on(session.sql("SELECT * FROM sql_keywords()")).unwrap());
    assert_eq!(keywords, want);
    assert!(!keywords.is_empty());
}

#[test]
fn stack_in_a_select_gives_its_rows() {
    let session = Session::new().unwrap();
    let one = block_on(session.sql("SELECT 7 AS k")).unwrap();
    let got = rows(&one.select(args(&["k", "stack(2, 1, 2, 3)"])));
    let want =
        rows(&block_on(session.sql("SELECT k, stack(2, 1, 2, 3) FROM (SELECT 7 AS k)")).unwrap());
    assert_eq!(got, want);
    assert_eq!(got.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
}

#[test]
fn a_wrong_call_fails_at_the_action() {
    let session = Session::new().unwrap();
    for (name, texts) in [
        ("explode", &[][..]),
        ("explode", &["array(1)", "array(2)"][..]),
        ("stack", &["2"][..]),
    ] {
        let df = session.table_function(name, args(texts));
        assert_eq!(
            class_of(&df),
            "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
            "{name} {texts:?}"
        );
    }
    let unknown = session.table_function("no_such_function", args(&["1"]));
    assert_eq!(class_of(&unknown), "UNRESOLVABLE_TABLE_VALUED_FUNCTION");
}
