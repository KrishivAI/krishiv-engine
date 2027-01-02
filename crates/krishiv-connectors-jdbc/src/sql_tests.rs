// SPDX-License-Identifier: Apache-2.0

use super::{Select, Statement};
use crate::options::{Options, Release};

fn options(extra: &[(&str, &str)]) -> Options {
    let url = [("url", "jdbc:postgresql://host/db")];
    Options::parse(url.iter().chain(extra).copied(), Release::V4_2).unwrap()
}

#[test]
fn the_schema_of_a_table_and_of_a_query() {
    let table = Statement::schema(&options(&[("dbtable", "public.t"), ("hint", "/*+ x */")]));
    assert_eq!(table.inner(), "SELECT * FROM public.t\nWHERE 1=0");
    let query = Statement::schema(&options(&[("query", "SELECT 1 AS a --")]));
    assert_eq!(
        query.inner(),
        "SELECT * FROM (\nSELECT 1 AS a --\n) SPARK_GEN_SUBQ_0\nWHERE 1=0"
    );
}

#[test]
fn columns_hint_and_filters() {
    let options = options(&[
        ("dbtable", "t --"),
        ("hint", "/*+ x */"),
        ("prepareQuery", "WITH w AS (SELECT 1)"),
    ]);
    let columns = [
        Select::Column("a\"b"),
        Select::ServerText("c"),
        Select::ArrayText("d"),
    ];
    let statement = Statement::rows(&options, &columns, &["\"a\" < 1", "x --"]);
    assert_eq!(
        statement.inner(),
        "WITH w AS (SELECT 1) SELECT /*+ x */ \"a\"\"b\",\
         CASE WHEN \"c\" IS DISTINCT FROM NULL THEN pg_catalog.format('%s', \"c\") END,\
         \"d\"::text::text[] FROM t --\nWHERE (\n\"a\" < 1\n)\nAND (\nx --\n)"
    );
    assert_eq!(
        statement.source(),
        Some((
            "WITH w AS (SELECT 1) SELECT * FROM t --\nWHERE 1=0",
            &["a\"b".to_owned(), "c".to_owned(), "d".to_owned()][..]
        ))
    );
    let plain = Statement::rows(&options, &[Select::Column("c")], &[]);
    assert_eq!(plain.source(), None);
}

#[test]
fn the_copy_closes_on_its_own_line() {
    let statement = Statement::rows(&options(&[("dbtable", "t --")]), &[], &[]);
    assert_eq!(
        statement.copy(),
        "COPY (\nSELECT 1 FROM t --\n) TO STDOUT (FORMAT binary)"
    );
}

#[test]
fn debug_shows_no_text() {
    let statement = Statement::rows(&options(&[("dbtable", "secret")]), &[], &[]);
    assert_eq!(format!("{statement:?}"), "Statement { .. }");
}
