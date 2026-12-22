// SPDX-License-Identifier: Apache-2.0
//! The hand-written higher-order builders (`functions/lambda.rs`, ADR 0063 IE-1 slice 2b) answer as the SQL
//! lambda they stand for: the same column name, type and values.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::functions::{
    aggregate, aggregate_finish, array_sort, array_sort_by, col, exists, filter, filter_indexed,
    forall, lit, map_filter, map_zip_with, reduce, reduce_finish, transform, transform_indexed,
    transform_keys, transform_values, zip_with,
};
use krishiv_session::{Column, Session};

fn show(df: &krishiv_session::DataFrame) -> String {
    let batches = block_on(df.collect()).unwrap_or_else(|e| panic!("{e}"));
    format!("{batches:?}")
}

/// `builder` over the one-row table of `source` gives what `sql` gives over it, as column `v`.
fn same(source: &str, builder: Column, sql: &str) {
    let s = Session::builder().build().unwrap();
    let base = block_on(s.sql(&format!("SELECT {source}"))).unwrap();
    let got = show(&base.select([builder.alias("v")]));
    let want =
        show(&block_on(s.sql(&format!("SELECT {sql} AS v FROM (SELECT {source})"))).unwrap());
    assert_eq!(got, want, "{sql}");
}

const XS: &str = "array(3, 1, 2) AS xs";
const M: &str = "map('a', 1, 'b', 2) AS m, map('a', 10, 'c', 5) AS n";

#[test]
fn arrays() {
    same(
        XS,
        transform(col("xs"), |x| x + lit(1)),
        "transform(xs, x -> x + 1)",
    );
    same(
        XS,
        transform_indexed(col("xs"), |x, i| x + i),
        "transform(xs, (x, i) -> x + i)",
    );
    same(
        XS,
        filter(col("xs"), |x| x.gt(lit(1))),
        "filter(xs, x -> x > 1)",
    );
    same(
        XS,
        filter_indexed(col("xs"), |_, i| i.gt(lit(0))),
        "filter(xs, (x, i) -> i > 0)",
    );
    same(
        XS,
        exists(col("xs"), |x| x.gt(lit(2))),
        "exists(xs, x -> x > 2)",
    );
    same(
        XS,
        forall(col("xs"), |x| x.gt(lit(2))),
        "forall(xs, x -> x > 2)",
    );
    same(
        XS,
        aggregate(col("xs"), lit(0), |a, x| a + x),
        "aggregate(xs, 0, (a, x) -> a + x)",
    );
    same(
        XS,
        reduce(col("xs"), lit(0), |a, x| a + x),
        "reduce(xs, 0, (a, x) -> a + x)",
    );
    same(
        XS,
        aggregate_finish(col("xs"), lit(0), |a, x| a + x, |a| a * lit(2)),
        "aggregate(xs, 0, (a, x) -> a + x, a -> a * 2)",
    );
    same(
        XS,
        reduce_finish(col("xs"), lit(0), |a, x| a + x, |a| a * lit(2)),
        "reduce(xs, 0, (a, x) -> a + x, a -> a * 2)",
    );
    same(XS, array_sort(col("xs")), "array_sort(xs)");
    same(
        XS,
        array_sort_by(col("xs"), |l, r| r - l),
        "array_sort(xs, (l, r) -> r - l)",
    );
    same(
        "array(1, 2) AS a, array(10, 20) AS b",
        zip_with(col("a"), col("b"), |l, r| l + r),
        "zip_with(a, b, (l, r) -> l + r)",
    );
}

#[test]
fn maps() {
    same(
        M,
        map_filter(col("m"), |_, v| v.gt(lit(1))),
        "map_filter(m, (k, v) -> v > 1)",
    );
    same(
        M,
        transform_values(col("m"), |_, v| v * lit(2)),
        "transform_values(m, (k, v) -> v * 2)",
    );
    same(
        M,
        transform_keys(col("m"), |k, _| k),
        "transform_keys(m, (k, v) -> k)",
    );
    same(
        M,
        map_zip_with(col("m"), col("n"), |_, a, b| a + b),
        "map_zip_with(m, n, (k, a, b) -> a + b)",
    );
}

#[test]
fn a_user_column_named_x_is_not_captured() {
    let s = Session::builder().build().unwrap();
    let base = block_on(s.sql("SELECT array(1, 2) AS xs, 100 AS x")).unwrap();
    let got = show(&base.select([transform(col("xs"), |e| e + col("x")).alias("v")]));
    let want = show(
        &block_on(s.sql(
            "SELECT transform(xs, e -> e + x) AS v FROM (SELECT array(1, 2) AS xs, 100 AS x)",
        ))
        .unwrap(),
    );
    assert_eq!(got, want);
}

/// Without an alias the column is named as the SQL lambda's is, and a lambda inside a lambda that reads its
/// parent's variable gives the SQL form's rows.
#[test]
fn names_and_nesting_equal_sql() {
    let s = Session::builder().build().unwrap();
    let base = block_on(s.sql("SELECT array(array(1, 2), array(3)) AS xss, array(3, 1, 2) AS xs"))
        .unwrap();
    let name =
        |df: &krishiv_session::DataFrame| block_on(df.schema()).unwrap().field(0).name().clone();
    let built = base.select([transform(col("xs"), |x| x + lit(1))]);
    let sql =
        block_on(s.sql("SELECT transform(xs, x -> x + 1) FROM (SELECT array(3, 1, 2) AS xs)"))
            .unwrap();
    assert_eq!(name(&built), name(&sql));
    let nested = base.select([transform(col("xss"), |row| {
        transform(row.clone(), |e| e + aggregate(row, lit(0), |a, y| a + y))
    })
    .alias("v")]);
    let want = block_on(s.sql(
        "SELECT transform(xss, row -> transform(row, e -> e + aggregate(row, 0, (a, y) -> a + y))) AS v \
         FROM (SELECT array(array(1, 2), array(3)) AS xss, array(3, 1, 2) AS xs)",
    ))
    .unwrap();
    assert_eq!(show(&nested), show(&want));
}
