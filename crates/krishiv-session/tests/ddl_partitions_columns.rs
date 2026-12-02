// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE .. RECOVER PARTITIONS`, `TRUNCATE TABLE .. PARTITION`, `ALTER TABLE .. ADD COLUMNS` with `FIRST` /
//! `AFTER` and `ALTER VIEW .. RENAME TO`, as a Spark 4.2.0 run answers them (QA3-11, QA3-15).
#![cfg(test)]
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;

fn session(dir: &std::path::Path) -> Session {
    let s = Session::new().unwrap();
    s.conf()
        .set("spark.sql.warehouse.dir", dir.to_str().unwrap())
        .unwrap();
    s
}

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn err(s: &Session, sql: &str) -> KrishivError {
    match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => panic!("{sql}: no error"),
        Err(e) => e,
    }
}

fn class(s: &Session, sql: &str) -> String {
    err(s, sql).error_class().name().to_owned()
}

fn rows(s: &Session, sql: &str) -> Vec<String> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            let cells: Vec<String> = (0..b.num_columns())
                .map(|c| {
                    let col = b.column(c);
                    if col.is_null(i) {
                        return String::new();
                    }
                    match col.data_type() {
                        ArrowType::Utf8View => col.as_string_view().value(i).to_owned(),
                        ArrowType::Utf8 => col.as_string::<i32>().value(i).to_owned(),
                        _ => arrow_cast::display::array_value_to_string(col, i).unwrap(),
                    }
                })
                .collect();
            out.push(cells.join("\t").trim_end().to_owned());
        }
    }
    out
}

#[test]
fn recover_partitions_registers_the_directories_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table p(a int, k string) using parquet partitioned by (k)",
    );
    run(&s, "insert into p values (1,'a')");
    std::fs::create_dir_all(dir.path().join("p/k=b")).unwrap();
    assert_eq!(rows(&s, "show partitions p"), ["k=a"]);
    run(&s, "alter table p recover partitions");
    assert_eq!(rows(&s, "show partitions p"), ["k=a", "k=b"]);
}

#[test]
fn recover_partitions_of_an_unpartitioned_table_or_a_view_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "create table np(a int) using parquet");
    let e = err(&s, "alter table np recover partitions");
    assert_eq!(e.error_class().name(), "NOT_A_PARTITIONED_TABLE");
    assert!(
        e.to_string().contains("ALTER TABLE RECOVER PARTITIONS"),
        "{e}"
    );
    run(&s, "create view v as select 1 as a");
    assert_eq!(
        class(&s, "alter table v recover partitions"),
        "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE"
    );
}

#[test]
fn truncate_partition_deletes_the_data_and_keeps_the_partition() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
    );
    run(&s, "insert into q values (1,1,1),(2,1,2),(3,2,1)");
    // A partial spec empties every sub-partition; the partitions stay listed.
    run(&s, "truncate table q partition (a=1)");
    assert_eq!(
        rows(&s, "show partitions q"),
        ["a=1/b=1", "a=1/b=2", "a=2/b=1"]
    );
    assert_eq!(rows(&s, "select v from q order by v"), ["3"]);
    // A non-leading column works too.
    run(&s, "truncate table q partition (b=1)");
    assert_eq!(rows(&s, "select count(*) from q"), ["0"]);
    assert_eq!(rows(&s, "show partitions q").len(), 3);
}

#[test]
fn truncate_partition_with_no_match_is_partitions_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
    );
    run(&s, "insert into q values (1,1,1)");
    assert_eq!(
        class(&s, "truncate table q partition (a=9, b=9)"),
        "PARTITIONS_NOT_FOUND"
    );
    assert_eq!(
        class(&s, "truncate table q partition (nope=1)"),
        "PARTITIONS_NOT_FOUND"
    );
    run(&s, "create table np(a int) using parquet");
    assert_eq!(
        class(&s, "truncate table np partition (a=1)"),
        "_LEGACY_ERROR_TEMP_1267"
    );
    assert_eq!(rows(&s, "select v from q"), ["1"]);
}

#[test]
fn add_columns_ignores_the_position_but_checks_after() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table t(a int, b int, k int) using parquet partitioned by (k)",
    );
    run(
        &s,
        "alter table t add columns (n1 int, n2 int first, n3 int after b, n4 int after n1)",
    );
    let columns = rows(&s, "select * from t limit 0");
    assert!(columns.is_empty());
    let described: Vec<String> = rows(&s, "describe t")
        .into_iter()
        .map(|r| r.split('\t').next().unwrap().to_owned())
        .take(7)
        .collect();
    assert_eq!(described, ["a", "b", "n1", "n2", "n3", "n4", "k"]);
    assert_eq!(
        class(&s, "alter table t add columns (z int after missing)"),
        "FIELD_NOT_FOUND"
    );
    assert_eq!(
        class(&s, "alter table t add columns (a int first)"),
        "COLUMN_ALREADY_EXISTS"
    );
    // The partition column is a valid AFTER target, in any case.
    run(&s, "alter table t add column z int after K");
}

#[test]
fn alter_view_rename_to_renames_a_plain_view() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "create view v1 as select 1 as a");
    run(&s, "create view taken as select 2 as a");
    run(&s, "create table tbl(a int) using parquet");
    run(&s, "alter view v1 rename to V2");
    assert_eq!(rows(&s, "select a from v2"), ["1"]);
    assert_eq!(class(&s, "select a from v1"), "TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(
        class(&s, "alter view v2 rename to taken"),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    assert_eq!(
        class(&s, "alter view v2 rename to v2"),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    assert_eq!(
        class(&s, "alter view tbl rename to w"),
        "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE"
    );
    assert_eq!(
        class(&s, "alter view nothing rename to w"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        class(&s, "alter table v2 rename to w"),
        "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW"
    );
}

#[test]
fn truncate_with_a_partial_spec_that_matches_nothing_is_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
    );
    run(&s, "insert into q values (1,1,1)");
    run(&s, "truncate table q partition (a=9)");
    run(&s, "truncate table q partition (b=9)");
    assert_eq!(rows(&s, "select v from q"), ["1"]);
}

#[test]
fn truncate_refuses_a_key_without_a_value_in_the_parser() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
    );
    for sql in [
        "truncate table q partition (a)",
        "truncate table q partition (a=1, b)",
    ] {
        assert_eq!(class(&s, sql), "INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE");
    }
}

#[test]
fn add_columns_after_a_missing_column_names_the_column_being_added() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "create table t(a int, b int) using parquet");
    let e = err(&s, "alter table t add columns (z int after missing)");
    assert_eq!(e.error_class().name(), "FIELD_NOT_FOUND");
    assert!(e.to_string().contains("`z`"), "{e}");
}

#[test]
fn a_temporary_view_is_renamed_and_a_view_is_no_alternative_for_set_location_and_show_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "create temporary view tv as select 1 as a");
    run(&s, "alter view tv rename to tv2");
    assert_eq!(rows(&s, "select * from tv2"), ["1"]);
    assert_eq!(class(&s, "select * from tv"), "TABLE_OR_VIEW_NOT_FOUND");
    run(&s, "create view v as select 1 as a");
    for sql in ["alter table v set location '/tmp/x'", "show partitions v"] {
        assert_eq!(class(&s, sql), "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE");
    }
}
