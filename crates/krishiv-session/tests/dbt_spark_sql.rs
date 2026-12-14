// SPDX-License-Identifier: Apache-2.0
//! The SQL dbt-spark's macros send (dbt-spark `spark__create_table_as`, `get_insert_overwrite_sql`,
//! `get_insert_into_sql`, `spark__create_temporary_view`), run through the session on Delta and
//! Parquet tables (DBT-E1, DBT-E2; `ops/release-0.4-plan.md` "DBT-E"). The statements keep the macros'
//! clause order and back-quoted columns. Row expectations are Spark's: a replace swaps the table's
//! contents and schema in place, a dynamic overwrite replaces only the partitions it writes, a static
//! one everything under the values it names.
#![cfg(test)]

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;

fn collect(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

fn run(s: &Session, sql: &str) {
    if let Err(e) = collect(s, sql) {
        panic!("{sql}: {e}");
    }
}

/// Rows as `a|b|...` strings, in the order the query returns them.
fn rows(s: &Session, sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    for b in collect(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        let cols: Vec<_> = b
            .columns()
            .iter()
            .map(|c| arrow_cast::cast(c, &arrow_schema::DataType::Utf8).unwrap())
            .collect();
        for r in 0..b.num_rows() {
            out.push(
                cols.iter()
                    .map(|c| {
                        let c = c.as_string::<i32>();
                        if c.is_null(r) { "NULL" } else { c.value(r) }.to_owned()
                    })
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    out
}

fn seed(s: &Session, format: &str) {
    run(
        s,
        &format!(
            "create table t (`id` bigint, `v` string, `p` string) using {format} partitioned by (p)"
        ),
    );
    run(
        s,
        "insert into t values (1, 'a', 'x'), (2, 'b', 'x'), (3, 'c', 'y'), (4, 'd', 'z')",
    );
}

/// dbt's `table` materialization on a Delta model: `create or replace table ... using delta ...
/// partitioned by (...) as select`, first as a create and then over the table it made, with the same
/// schema and with a changed one.
#[test]
fn table_materialization_creates_and_replaces_a_delta_table() {
    let s = Session::new().unwrap();
    let ctas = |select: &str| {
        format!(
            "create or replace table dbt_t\n      using delta\n      partitioned by (p)\n\n      as\n      {select}"
        )
    };
    run(
        &s,
        &ctas("select cast(1 as bigint) as id, 'a' as v, 'x' as p union all select 2, 'b', 'y'"),
    );
    assert_eq!(
        rows(&s, "select id, v, p from dbt_t order by id"),
        ["1|a|x", "2|b|y"]
    );
    run(
        &s,
        &ctas("select cast(3 as bigint) as id, 'c' as v, 'x' as p"),
    );
    assert_eq!(rows(&s, "select id, v, p from dbt_t"), ["3|c|x"]);
    // A model whose columns changed: the replace carries the new schema.
    run(
        &s,
        &ctas("select cast(4 as bigint) as id, 'd' as v, 'z' as p, true as flag"),
    );
    assert_eq!(rows(&s, "select id, v, p, flag from dbt_t"), ["4|d|z|true"]);
    assert_eq!(
        rows(&s, "select count(*) from dbt_t where p = 'x'"),
        ["0"],
        "the earlier rows are gone"
    );
}

/// The plan text for 0.4 says a replace that changes the partitioning stays refused (DF-14), but
/// #1161 replaces in place whatever the partitioning, as delta-spark does. This pins what is on main:
/// the replace commits, the new rows are the table, and the new partitioning is in the description.
#[test]
fn a_partition_changing_replace_commits_the_new_partitioning() {
    let s = Session::new().unwrap();
    run(
        &s,
        "create or replace table dbt_p using delta partitioned by (p) as select cast(1 as bigint) as id, 'x' as p",
    );
    run(
        &s,
        "create or replace table dbt_p using delta partitioned by (id) as select cast(2 as bigint) as id, 'y' as p",
    );
    assert_eq!(rows(&s, "select id, p from dbt_p"), ["2|y"]);
    let described = rows(&s, "describe table dbt_p");
    let part = described
        .iter()
        .skip_while(|r| !r.starts_with("# Partition Information"))
        .skip(2)
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(part, ["id|bigint|NULL"], "{described:?}");
}

/// dbt-spark's snapshot and incremental first run create their table with the same statement,
/// fed by a `create or replace temporary view` step; a second run replaces both.
#[test]
fn a_temporary_view_feeds_the_replace() {
    let s = Session::new().unwrap();
    run(
        &s,
        "create or replace temporary view dbt_t__dbt_tmp as\n      select cast(7 as bigint) as id, 'q' as v",
    );
    run(
        &s,
        "create or replace table dbt_s using delta as select `id`, `v` from dbt_t__dbt_tmp",
    );
    assert_eq!(rows(&s, "select id, v from dbt_s"), ["7|q"]);
    run(
        &s,
        "create or replace temporary view dbt_t__dbt_tmp as select cast(8 as bigint) as id, 'r' as v",
    );
    run(
        &s,
        "create or replace table dbt_s using delta as select `id`, `v` from dbt_t__dbt_tmp",
    );
    assert_eq!(rows(&s, "select id, v from dbt_s"), ["8|r"]);
}

fn insert_overwrite_cases(format: &str) {
    let s = Session::new().unwrap();
    seed(&s, format);
    run(
        &s,
        "create or replace temporary view t__dbt_tmp as select cast(10 as bigint) as id, 'n' as v, 'x' as p union all select 11, 'm', 'w'",
    );
    // dbt's insert_overwrite strategy with `partition_by`: the incremental materialization sends
    // this SET (spaces around `=`, upper-case value) and then the statement. The partitions the
    // query writes (x, w) are replaced, y and z stay.
    run(&s, "set spark.sql.sources.partitionOverwriteMode = DYNAMIC");
    run(
        &s,
        "insert overwrite table t\n      partition (p)\n    select `id`, `v`, `p` from t__dbt_tmp",
    );
    assert_eq!(
        rows(&s, "select id, v, p from t order by id"),
        ["3|c|y", "4|d|z", "10|n|x", "11|m|w"],
        "{format} dynamic"
    );
    // Engine coverage, not a dbt macro (dbt never sets static mode): a static partition spec
    // replaces only the partition it names.
    run(&s, "set spark.sql.sources.partitionOverwriteMode=static");
    run(
        &s,
        "insert overwrite table t\n      partition (p = 'y')\n    select `id`, `v` from t__dbt_tmp where p = 'x'",
    );
    assert_eq!(
        rows(&s, "select id, v, p from t where p = 'y'"),
        ["10|n|y"],
        "{format} static"
    );
    assert_eq!(
        rows(&s, "select count(*) from t"),
        ["4"],
        "{format} the other partitions are kept"
    );
    // The microbatch strategy: per batch the temp view is replaced, then the same statement runs.
    // The batch carries a new row for partition w; the other partitions are untouched.
    run(&s, "set spark.sql.sources.partitionOverwriteMode = DYNAMIC");
    run(
        &s,
        "create or replace temporary view t__dbt_tmp as select cast(12 as bigint) as id, 'k' as v, 'w' as p",
    );
    run(
        &s,
        "insert overwrite table t\n      partition (p)\n    select `id`, `v`, `p` from t__dbt_tmp",
    );
    assert_eq!(
        rows(&s, "select id, v, p from t order by id, p"),
        ["4|d|z", "10|n|x", "10|n|y", "12|k|w"],
        "{format} microbatch"
    );
}

/// dbt's `insert_overwrite` with no `partition_by`: no SET, no partition clause; the whole table
/// is replaced.
fn insert_overwrite_whole_table(format: &str) {
    let s = Session::new().unwrap();
    seed(&s, format);
    run(
        &s,
        "create or replace temporary view t__dbt_tmp as select cast(10 as bigint) as id, 'n' as v, 'x' as p",
    );
    run(
        &s,
        "insert overwrite table t\n    select `id`, `v`, `p` from t__dbt_tmp",
    );
    assert_eq!(
        rows(&s, "select id, v, p from t order by id"),
        ["10|n|x"],
        "{format} whole table"
    );
}

#[test]
fn insert_overwrite_whole_table_on_delta() {
    insert_overwrite_whole_table("delta");
}

#[test]
fn insert_overwrite_whole_table_on_parquet() {
    insert_overwrite_whole_table("parquet");
}

#[test]
fn insert_overwrite_partition_on_delta() {
    insert_overwrite_cases("delta");
}

#[test]
fn insert_overwrite_partition_on_parquet() {
    insert_overwrite_cases("parquet");
}

/// dbt's `append` strategy and the non-overwrite path of `get_insert_into_sql`.
#[test]
fn insert_into_table_select_appends() {
    for format in ["delta", "parquet"] {
        let s = Session::new().unwrap();
        seed(&s, format);
        run(
            &s,
            "create or replace temporary view t__dbt_tmp as select cast(5 as bigint) as id, 'e' as v, 'x' as p",
        );
        run(
            &s,
            "insert into table t\n    select `id`, `v`, `p` from t__dbt_tmp",
        );
        assert_eq!(
            rows(&s, "select id from t where p = 'x' order by id"),
            ["1", "2", "5"],
            "{format}"
        );
    }
}
