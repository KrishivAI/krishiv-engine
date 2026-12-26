// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::metadata_column` (`Dataset.metadataColumn`): the hidden `_metadata` of a file source, found by the
//! DataFrame that has it. The rules are `ColumnResolutionHelper` and `LogicalPlan.metadataOutput` of Spark 4.2.1.
#![cfg(test)]

use arrow_array::Array as _;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::functions::{col, lit};
use krishiv_session::{Column, DataFrame, JoinType, Session};

/// A directory of one Parquet file with the rows `(id, name)` = `(0, "n0")`, `(1, "n1")`, read back.
fn files(s: &Session) -> (tempfile::TempDir, DataFrame) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t").to_str().unwrap().to_owned();
    let rows = block_on(s.sql("SELECT * FROM VALUES (0, 'n0'), (1, 'n1') AS t(id, name)")).unwrap();
    block_on(rows.write().parquet(&path)).unwrap();
    let df = s.read().parquet([path]);
    (dir, df)
}

fn file_name(df: &DataFrame) -> Column {
    df.metadata_column("_metadata").get_field("file_name")
}

/// The one string column of `df`.
fn strings(df: &DataFrame) -> Vec<String> {
    let mut out = Vec::new();
    for b in block_on(df.collect()).unwrap() {
        let c = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
        let c = c.as_string::<i32>();
        out.extend((0..c.len()).map(|i| c.value(i).to_owned()));
    }
    out
}

fn assert_file_names(df: &DataFrame, rows: usize) {
    let names = strings(df);
    assert_eq!(names.len(), rows);
    assert!(
        names.iter().all(|n| n.ends_with(".parquet")),
        "not file names: {names:?}"
    );
}

#[test]
fn it_reads_the_file_of_a_row() {
    let s = Session::new().unwrap();
    let (_dir, df) = files(&s);
    assert_file_names(&df.select([file_name(&df)]), 2);
    // The name follows `spark.sql.caseSensitive`, off by default.
    let upper = df.metadata_column("_METADATA").get_field("file_name");
    assert_file_names(&df.select([upper]), 2);
}

#[test]
fn it_is_found_over_steps_that_left_it_out() {
    let s = Session::new().unwrap();
    let (_dir, df) = files(&s);
    let ids = df.select([col("id")]);
    assert_file_names(&ids.select([file_name(&df)]), 2);
    assert_file_names(&ids.select([file_name(&ids)]), 2);
    let one = df.filter(col("id").eq(lit(1)));
    assert_file_names(&one.select([file_name(&df)]), 1);
    let alias = df.alias("x");
    assert_file_names(&alias.select([file_name(&df)]), 2);
    // A filter over the narrowed DataFrame reads it and does not add it to the output.
    let filtered = ids.filter(file_name(&df).is_not_null());
    assert_eq!(block_on(filtered.schema()).unwrap().fields().len(), 1);
    assert_eq!(block_on(filtered.count()).unwrap(), 2);
}

#[test]
fn a_new_column_of_the_name_does_not_hide_it() {
    let s = Session::new().unwrap();
    let (_dir, df) = files(&s);
    let named = df.select([col("id"), lit("data").alias("_metadata")]);
    assert_eq!(strings(&named.select([col("_metadata")])), ["data"; 2]);
    assert_file_names(&named.select([file_name(&df)]), 2);
}

#[test]
fn each_side_of_a_join_has_its_own() {
    let s = Session::new().unwrap();
    let (_a, left) = files(&s);
    let (_b, right) = files(&s);
    let path = |d: &DataFrame| d.metadata_column("_metadata").get_field("file_path");
    let both = left.join(&right, left.col("id").eq(right.col("id")), JoinType::Inner);
    let l = strings(&both.select([path(&left)]));
    let r = strings(&both.select([path(&right)]));
    assert_eq!((l.len(), r.len()), (2, 2));
    assert_ne!(l, r);
}

#[test]
fn what_is_not_a_metadata_column_is_an_error() {
    let s = Session::new().unwrap();
    let (_dir, df) = files(&s);
    let fails = |on: &DataFrame, c: Column| {
        let e = block_on(on.select([c]).schema()).unwrap_err();
        assert!(
            e.to_string().contains("CANNOT_RESOLVE_DATAFRAME_COLUMN"),
            "{e}"
        );
    };
    // A data column, an unknown name, a source without files and an aggregate.
    fails(&df, df.metadata_column("id"));
    fails(&df, df.metadata_column("nope"));
    let range = s.range(0, 2, 1, None);
    fails(&range, range.metadata_column("_metadata"));
    let grouped = df.group_by([col("id")]).count();
    fails(&grouped, grouped.metadata_column("_metadata"));
}

/// `View`, `Union` and the CTE nodes of `basicLogicalOperators.scala` have no metadata output.
#[test]
fn views_unions_and_ctes_have_none() {
    let s = Session::new().unwrap();
    let (dir, df) = files(&s);
    let fails = |on: &DataFrame| {
        let e = block_on(on.select([file_name(on)]).schema()).unwrap_err();
        assert!(
            e.to_string().contains("CANNOT_RESOLVE_DATAFRAME_COLUMN"),
            "{e}"
        );
    };
    block_on(df.create_or_replace_temp_view("mc_view")).unwrap();
    fails(&block_on(s.sql("SELECT * FROM mc_view")).unwrap());
    fails(&df.union(&df));
    let path = dir.path().join("t");
    let cte = format!(
        "WITH c AS (SELECT * FROM parquet.`{}`) SELECT * FROM c",
        path.display()
    );
    fails(&block_on(s.sql(&cte)).unwrap());
}

/// `spark.sql.analyzer.subqueryAliasAlwaysPropagateMetadataColumns` (4.2): before it, an alias passes metadata
/// columns on only from a leaf or another alias.
#[test]
fn an_alias_over_a_projection_passes_it_on_from_4_2() {
    for (profile, found) in [(SparkProfile::V4_1, false), (SparkProfile::V4_2, true)] {
        let s = Session::builder().profile(profile).build().unwrap();
        let (_dir, df) = files(&s);
        let direct = df.alias("x");
        assert_file_names(&direct.select([file_name(&direct)]), 2);
        let over = df.select([col("id")]).alias("x");
        let got = block_on(over.select([file_name(&over)]).schema());
        assert_eq!(got.is_ok(), found, "{profile:?}: {got:?}");
    }
}
