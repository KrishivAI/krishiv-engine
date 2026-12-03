// SPDX-License-Identifier: Apache-2.0
//! `LATERAL VIEW json_tuple(..)` and `LATERAL VIEW stack(..)`, and the select
//! list `json_tuple(..) AS (a, b)` (QA3-5). Expected rows and error classes
//! are from a `spark-shell` run of `apache/spark:4.3.0`.
#![cfg(test)]
#![forbid(unsafe_code)]

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

/// The rows of `sql`, each column as text (`NULL` for nulls), joined by `,`.
fn rows(s: &Session, sql: &str) -> Result<Vec<String>, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let mut out = Vec::new();
    for b in &batches {
        let columns: Vec<_> = b
            .columns()
            .iter()
            .map(|c| arrow_cast::cast(c, &arrow_schema::DataType::Utf8).expect("cast"))
            .collect();
        for r in 0..b.num_rows() {
            let cells: Vec<String> = columns
                .iter()
                .map(|c| {
                    let c = c.as_string::<i32>();
                    if arrow_array::Array::is_null(c, r) {
                        "NULL".to_owned()
                    } else {
                        c.value(r).to_owned()
                    }
                })
                .collect();
            out.push(cells.join(","));
        }
    }
    Ok(out)
}

fn class_of(s: &Session, sql: &str) -> ErrorClass {
    rows(s, sql).expect_err(sql).error_class()
}

const J: &str = "(select '{\"a\":1,\"b\":2}' s)";

#[test]
fn lateral_view_json_tuple_names_its_columns() {
    let s = Session::new().expect("session");
    let q = |sql: String| rows(&s, &sql).expect("rows");
    assert_eq!(
        q(format!(
            "select k, v from {J} t lateral view json_tuple(s, 'a', 'b') j as k, v"
        )),
        ["1,2"]
    );
    // The alias qualifies the columns.
    assert_eq!(
        q(format!(
            "select j.k, j.v from {J} t lateral view json_tuple(s, 'a', 'b') j as k, v"
        )),
        ["1,2"]
    );
    // `*` keeps the input's columns first; without names they are `c0`, `c1`.
    assert_eq!(
        q(format!(
            "select * from {J} t lateral view json_tuple(s, 'a', 'b') j as k, v"
        )),
        ["{\"a\":1,\"b\":2},1,2"]
    );
    assert_eq!(
        q(format!(
            "select c1, c0 from {J} t lateral view json_tuple(s, 'a', 'b') j"
        )),
        ["2,1"]
    );
    // A row without the JSON, or without the field, gives NULLs, `outer` or not.
    for outer in ["", "outer "] {
        assert_eq!(
            q(format!(
                "select * from (select '{{\"a\":1}}' s union all select 'x') t \
                 lateral view {outer}json_tuple(s, 'a', 'b') j as k, v"
            )),
            ["{\"a\":1},1,NULL", "x,NULL,NULL"]
        );
    }
    assert_eq!(
        q("select * from (select '{\"a\":[1],\"b\":null}' s) t \
           lateral view json_tuple(s, 'a', 'b', 'c') j as x, y, z"
            .to_owned()),
        ["{\"a\":[1],\"b\":null},[1],NULL,NULL"]
    );
    assert_eq!(
        q(
            "select * from (select 1 id) t lateral view json_tuple('{\"a\":1}', 'a') j as x"
                .to_owned()
        ),
        ["1,1"]
    );
    // A column holding the field name is read per row.
    assert_eq!(
        q(
            "select * from (select '{\"a\":1}' s) t lateral view json_tuple(s, s) j as x"
                .to_owned()
        ),
        ["{\"a\":1},NULL"]
    );
}

#[test]
fn lateral_view_json_tuple_refuses_what_spark_refuses() {
    let s = Session::new().expect("session");
    for aliases in ["k", "k, v, z"] {
        assert_eq!(
            class_of(
                &s,
                &format!("select * from {J} t lateral view json_tuple(s, 'a', 'b') j as {aliases}")
            ),
            ErrorClass::UdtfAliasNumberMismatch,
            "{aliases}"
        );
    }
    assert_eq!(
        class_of(
            &s,
            "select * from (select 1 id) t lateral view json_tuple() j as x"
        ),
        ErrorClass::WrongNumArgsWithoutSuggestion
    );
    assert_eq!(
        class_of(
            &s,
            "select * from (select '{}' s) t lateral view json_tuple(s) j as x"
        ),
        ErrorClass::WrongNumArgsWithoutSuggestion
    );
    assert_eq!(
        class_of(
            &s,
            "select * from (select '{\"a\":1}' s) t lateral view json_tuple(s, 1) j as x"
        ),
        ErrorClass::DatatypeMismatchNonStringType
    );
}

#[test]
fn lateral_view_stack_generates_its_rows() {
    let s = Session::new().expect("session");
    let q = |sql: &str| rows(&s, sql).expect("rows");
    assert_eq!(
        q("select * from (select 1 id) t lateral view stack(2, 'a', 1, 'b', 2) s as k, v"),
        ["1,a,1", "1,b,2"]
    );
    assert_eq!(
        q("select * from (select 1 id) t lateral view stack(2, 'a', 1, 'b', 2) s"),
        ["1,a,1", "1,b,2"]
    );
    assert_eq!(
        q("select s.k, s.v from (select 1 id) t lateral view stack(2, 'a', 1, 'b', 2) s as k, v"),
        ["a,1", "b,2"]
    );
    assert_eq!(
        q("select * from (select 1 id) t lateral view outer stack(2, 'a', 1, 'b', 2) s as k, v"),
        ["1,a,1", "1,b,2"]
    );
    // A short last row is padded with NULLs.
    assert_eq!(
        q("select * from (select 1 id) t lateral view stack(2, 'a', 1, 'b') s as k, v"),
        ["1,a,1", "1,b,NULL"]
    );
    assert_eq!(
        q("select * from (select 1 id) t lateral view stack(3, 'a', 1, 'b', 2) s as k, v"),
        ["1,a,1", "1,b,2", "1,NULL,NULL"]
    );
    // Several lateral views multiply rows, in order.
    assert_eq!(
        q(
            "select * from (select 1 id) t lateral view stack(2, 'a', 1, 'b', 2) s as k, v \
           lateral view explode(array(1,2)) e as x"
        ),
        ["1,a,1,1", "1,a,1,2", "1,b,2,1", "1,b,2,2"]
    );
}

#[test]
fn lateral_view_stack_refuses_what_spark_refuses() {
    let s = Session::new().expect("session");
    assert_eq!(
        class_of(
            &s,
            "select * from (select 1 id) t lateral view stack(1, 1, 2) s as x, y, z"
        ),
        ErrorClass::UdtfAliasNumberMismatch
    );
    assert_eq!(
        class_of(
            &s,
            "select * from (select 1 id) t lateral view stack(0, 'a') s as k"
        ),
        ErrorClass::DatatypeMismatchValueOutOfRange
    );
    assert_eq!(
        class_of(
            &s,
            "select * from (select 1 id, 2 n) t lateral view stack(n, 'a', 1, 'b', 2) s as k, v"
        ),
        ErrorClass::DatatypeMismatchNonFoldableInput
    );
    for sql in [
        "select * from (select 1 id) t lateral view stack(2, 1, 'x', 2.5d, null) s as k, v",
        "select * from (select 1 id) t lateral view stack(2, 1, 'x') s as k, v",
    ] {
        assert_eq!(
            class_of(&s, sql),
            ErrorClass::DatatypeMismatchStackColumnDiffTypes,
            "{sql}"
        );
    }
}

#[test]
fn a_select_list_json_tuple_takes_a_list_of_names() {
    let s = Session::new().expect("session");
    assert_eq!(
        rows(
            &s,
            "select v, k from (select json_tuple(s, 'a', 'b') as (k, v) from (select '{\"a\":1,\"b\":2}' s))"
        )
        .expect("rows"),
        ["2,1"]
    );
    assert_eq!(
        class_of(
            &s,
            "select json_tuple(s, 'a', 'b') as (k) from (select '{\"a\":1,\"b\":2}' s)"
        ),
        ErrorClass::UdtfAliasNumberMismatch
    );
    // The stack form worked already.
    assert_eq!(
        rows(&s, "select stack(2, 'a', 1, 'b', 2) as (k, v)").expect("rows"),
        ["a,1", "b,2"]
    );
}

#[test]
fn a_json_tuple_nested_in_a_json_tuple_argument_is_a_nested_generator() {
    let s = Session::new().expect("session");
    let err = rows(
        &s,
        "select * from (select '{\"a\":\"x\"}' s) lateral view json_tuple(cast(json_tuple(s, 'a') as string), 'a') jt as a",
    )
    .expect_err("nested generator");
    assert_eq!(
        err.error_class(),
        ErrorClass::UnsupportedGeneratorNestedInExpressions
    );
    // Spark 4.3.0 names the call as written, not the engine's `inline(array(..))` wrapper.
    assert!(
        err.to_string()
            .contains("\"json_tuple(CAST(json_tuple(s, a) AS STRING), a)\""),
        "{err}"
    );
}

#[test]
fn a_stack_count_that_fails_to_fold_raises_the_fold_error() {
    let s = Session::new().expect("session");
    assert_eq!(
        class_of(
            &s,
            "select * from (select 1 x) lateral view stack(cast('bad' as int), 1) t as c"
        ),
        ErrorClass::CastInvalidInput
    );
}
