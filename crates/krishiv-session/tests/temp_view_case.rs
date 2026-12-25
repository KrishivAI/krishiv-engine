// SPDX-License-Identifier: Apache-2.0
//! Temporary view names under `spark.sql.caseSensitive`. Spark keys its temporary views by the
//! name as written when case-sensitive and lower-cased otherwise, and the match is exact on that
//! key, so what a name finds depends on the setting at both the create and the lookup. The
//! expectations are a Spark 4.2.0 run.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_session::{IfTableExists, IfTableMissing, IngestTarget, Session};

async fn run(s: &Session, sql: &str) {
    s.sql(sql)
        .await
        .expect(sql)
        .collect()
        .await
        .expect("collect");
}

async fn ints(s: &Session, sql: &str) -> Vec<i32> {
    let batches = s
        .sql(sql)
        .await
        .expect(sql)
        .collect()
        .await
        .expect("collect");
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect()
}

async fn names(s: &Session, sql: &str) -> Vec<String> {
    let batches = s
        .sql(sql)
        .await
        .expect(sql)
        .collect()
        .await
        .expect("collect");
    let mut out = Vec::new();
    for b in &batches {
        let c = arrow_cast::cast(b.column(1), &DataType::Utf8).expect("cast");
        out.extend(
            c.as_string::<i32>()
                .iter()
                .map(|v| v.unwrap_or("").to_owned()),
        );
    }
    out
}

async fn fails(s: &Session, sql: &str) -> String {
    let e = match s.sql(sql).await {
        Ok(df) => df.collect().await.expect_err(sql),
        Err(e) => e,
    };
    e.error_class().name().to_owned()
}

async fn case_sensitive(s: &Session, on: bool) {
    run(s, &format!("SET spark.sql.caseSensitive={on}")).await;
}

/// Local views, then global ones: `modifier` and `q` are `""` or `GLOBAL ` / `global_temp.`.
async fn keyed_as_spark(modifier: &str, q: &str) {
    let s = Session::builder().build().expect("session");
    let show = if q.is_empty() {
        "SHOW VIEWS"
    } else {
        "SHOW VIEWS IN global_temp"
    };
    let create =
        |name: &str, a: i32| format!("CREATE {modifier}TEMPORARY VIEW {name} AS SELECT {a} a");
    let read = |name: &str| format!("SELECT * FROM {q}{name}");

    case_sensitive(&s, true).await;
    run(&s, &create("LOW", 1)).await;
    run(&s, &create("low", 2)).await;
    assert_eq!(ints(&s, &read("LOW")).await, [1]);
    assert_eq!(ints(&s, &read("low")).await, [2]);
    assert_eq!(fails(&s, &read("Low")).await, "TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(names(&s, show).await, ["LOW", "low"]);

    // Insensitive: every spelling is the key `low`; `LOW` is out of reach.
    case_sensitive(&s, false).await;
    assert_eq!(ints(&s, &read("LOW")).await, [2]);
    assert_eq!(
        fails(&s, &create("Low", 3)).await,
        "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    run(
        &s,
        &format!("CREATE OR REPLACE {modifier}TEMPORARY VIEW LOW AS SELECT 4 a"),
    )
    .await;
    assert_eq!(ints(&s, &read("Low")).await, [4]);
    run(&s, &format!("DROP VIEW {q}LOW")).await;
    assert_eq!(fails(&s, &read("low")).await, "TABLE_OR_VIEW_NOT_FOUND");
    case_sensitive(&s, true).await;
    assert_eq!(ints(&s, &read("LOW")).await, [1]);
    run(&s, &format!("DROP VIEW {q}LOW")).await;

    // A name created insensitively is registered, and listed, in lower case.
    case_sensitive(&s, false).await;
    run(&s, &create("MiX", 5)).await;
    assert_eq!(names(&s, show).await, ["mix"]);
    case_sensitive(&s, true).await;
    assert_eq!(fails(&s, &read("MiX")).await, "TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(ints(&s, &read("mix")).await, [5]);

    // A rename takes the new name as written, beside a view that differs in case only.
    run(&s, &format!("ALTER VIEW {q}mix RENAME TO UP")).await;
    run(&s, &create("up", 6)).await;
    assert_eq!(
        fails(&s, &format!("ALTER VIEW {q}up RENAME TO UP")).await,
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    assert_eq!(names(&s, show).await, ["UP", "up"]);
    run(&s, &format!("DROP VIEW {q}UP")).await;
    assert_eq!(ints(&s, &read("up")).await, [6]);
    run(&s, &format!("DROP VIEW {q}up")).await;
}

#[tokio::test]
async fn temporary_views_are_keyed_by_the_name_as_spark_formats_it() {
    keyed_as_spark("", "").await;
}

#[tokio::test]
async fn global_temporary_views_are_keyed_the_same_way() {
    keyed_as_spark("GLOBAL ", "global_temp.").await;
}

#[tokio::test]
async fn an_error_names_a_view_as_created_and_a_listing_by_its_key() {
    let s = Session::builder().build().expect("session");
    run(&s, "CREATE VIEW default.av AS SELECT 1 x").await;
    for (modifier, q, shown, show) in [
        ("", "", "", "SHOW VIEWS"),
        (
            "GLOBAL ",
            "global_temp.",
            "`global_temp`.",
            "SHOW VIEWS IN global_temp",
        ),
    ] {
        let named = async |sql: String| {
            let e = s.sql(&sql).await.map(|_| ()).expect_err("refused");
            e.message_parameters()
                .iter()
                .find(|(k, _)| *k == "tempObjName")
                .map(|(_, v)| v.clone())
        };
        let alter = format!("ALTER VIEW default.av AS SELECT * FROM {q}MYVIEW");
        run(
            &s,
            &format!("CREATE {modifier}TEMPORARY VIEW MyView AS SELECT 1 x"),
        )
        .await;
        assert_eq!(named(alter.clone()).await, Some(format!("{shown}`MyView`")));
        run(
            &s,
            &format!("CREATE OR REPLACE {modifier}TEMPORARY VIEW mYvIEW AS SELECT 2 x"),
        )
        .await;
        assert_eq!(named(alter).await, Some(format!("{shown}`mYvIEW`")));
        // A rename changes the key, not the name the view was created with.
        run(&s, &format!("ALTER VIEW {q}MYVIEW RENAME TO ReNamed")).await;
        let alter = format!("ALTER VIEW default.av AS SELECT * FROM {q}renamed");
        assert_eq!(named(alter).await, Some(format!("{shown}`mYvIEW`")));
        assert!(names(&s, show).await.contains(&"renamed".to_owned()));
        run(&s, &format!("DROP VIEW {q}renamed")).await;
    }
}

#[tokio::test]
async fn a_view_reads_the_temporary_view_and_the_table_that_differ_in_case() {
    let dir = tempfile::tempdir().expect("dir");
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().to_str().expect("path"),
        )
        .build()
        .expect("session");
    case_sensitive(&s, true).await;
    run(&s, "CREATE TABLE low USING parquet AS SELECT 10 a").await;
    run(&s, "CREATE TEMPORARY VIEW LOW AS SELECT 20 a").await;
    run(
        &s,
        "CREATE TEMPORARY VIEW v AS SELECT * FROM LOW UNION ALL SELECT * FROM low",
    )
    .await;
    assert_eq!(ints(&s, "SELECT * FROM v ORDER BY a").await, [10, 20]);
    // A temporary view made later does not take over the name `v` bound to the table.
    run(&s, "CREATE TEMPORARY VIEW low AS SELECT 30 a").await;
    assert_eq!(ints(&s, "SELECT * FROM v ORDER BY a").await, [10, 20]);
    run(
        &s,
        "CREATE OR REPLACE TEMPORARY VIEW LOW AS SELECT * FROM low",
    )
    .await;
    assert_eq!(ints(&s, "SELECT * FROM LOW").await, [30]);
    assert_eq!(
        fails(
            &s,
            "CREATE OR REPLACE TEMPORARY VIEW low AS SELECT * FROM LOW"
        )
        .await,
        "RECURSIVE_VIEW"
    );
}

#[tokio::test]
async fn replacing_or_dropping_a_view_keeps_the_cache_of_one_that_differs_in_case() {
    let s = Session::builder().build().expect("session");
    case_sensitive(&s, true).await;
    run(&s, "CREATE TEMPORARY VIEW LOW AS SELECT 1 a").await;
    run(&s, "CREATE TEMPORARY VIEW low AS SELECT 2 a").await;
    run(&s, "CACHE TABLE LOW").await;
    run(&s, "CACHE TABLE low").await;
    let cached = async |name: &str| s.catalog().is_cached(name).await.expect("isCached");
    assert!(cached("LOW").await && cached("low").await);
    run(&s, "CREATE OR REPLACE TEMPORARY VIEW LOW AS SELECT 3 a").await;
    assert!(!cached("LOW").await);
    assert!(cached("low").await);
    assert_eq!(ints(&s, "SELECT * FROM LOW").await, [3]);
    run(&s, "CACHE TABLE LOW").await;
    run(&s, "DROP VIEW LOW").await;
    assert!(cached("low").await);
    assert_eq!(ints(&s, "SELECT * FROM low").await, [2]);
}

#[tokio::test]
async fn uncaching_a_view_keeps_the_cache_of_one_that_differs_in_case() {
    let s = Session::builder().build().expect("session");
    case_sensitive(&s, true).await;
    run(&s, "CREATE TEMPORARY VIEW LOW AS SELECT 1 a").await;
    run(&s, "CREATE TEMPORARY VIEW low AS SELECT 2 a").await;
    run(&s, "CACHE TABLE LOW").await;
    run(&s, "CACHE TABLE low").await;
    let cached = async |name: &str| s.catalog().is_cached(name).await.expect("isCached");
    run(&s, "UNCACHE TABLE LOW").await;
    assert!(!cached("LOW").await);
    assert!(cached("low").await);
    run(&s, "CACHE LAZY TABLE LOW").await;
    run(&s, "CREATE OR REPLACE TEMPORARY VIEW low AS SELECT 4 a").await;
    assert!(cached("LOW").await);
    assert!(!cached("low").await);
    case_sensitive(&s, false).await;
    run(&s, "UNCACHE TABLE Low").await;
    case_sensitive(&s, true).await;
    assert!(cached("LOW").await);
}

#[tokio::test]
async fn a_persist_not_read_yet_outlives_the_drop_of_a_view_that_differs_in_case() {
    let s = Session::builder().build().expect("session");
    case_sensitive(&s, true).await;
    run(&s, "CREATE TEMPORARY VIEW LOW AS SELECT 1 a").await;
    run(&s, "CREATE TEMPORARY VIEW low AS SELECT 2 a").await;
    let _persisted = s
        .table("low")
        .persist(krishiv_session::StorageLevel::MEMORY_ONLY);
    run(&s, "DROP VIEW LOW").await;
    assert!(s.catalog().is_cached("low").await.expect("isCached"));
}

#[tokio::test]
async fn dropping_or_uncaching_a_global_view_keeps_the_cache_of_one_that_differs_in_case() {
    let cached =
        async |s: &Session, name: &str| s.catalog().is_cached(name).await.expect("isCached");
    for how in ["DROP VIEW", "catalog", "UNCACHE"] {
        let s = Session::builder().build().expect("session");
        case_sensitive(&s, true).await;
        run(&s, "CREATE GLOBAL TEMPORARY VIEW LOW AS SELECT 1 a").await;
        run(&s, "CREATE GLOBAL TEMPORARY VIEW low AS SELECT 2 a").await;
        run(&s, "CACHE TABLE global_temp.LOW").await;
        run(&s, "CACHE TABLE global_temp.low").await;
        match how {
            "DROP VIEW" => run(&s, "DROP VIEW global_temp.LOW").await,
            "catalog" => assert!(
                s.catalog()
                    .drop_global_temp_view("LOW")
                    .await
                    .expect("drop")
            ),
            _ => s.uncache_table("global_temp.LOW"),
        }
        assert!(cached(&s, "global_temp.low").await, "{how}");
        if how == "UNCACHE" {
            assert!(!cached(&s, "global_temp.LOW").await, "{how}");
        }
    }
}

#[tokio::test]
async fn drop_table_of_a_temporary_view_keeps_the_cache_of_one_that_differs_in_case() {
    let s = Session::builder().build().expect("session");
    case_sensitive(&s, true).await;
    run(&s, "CREATE TEMPORARY VIEW LOW AS SELECT 1 a").await;
    run(&s, "CREATE TEMPORARY VIEW low AS SELECT 2 a").await;
    run(&s, "CACHE TABLE LOW").await;
    run(&s, "CACHE TABLE low").await;
    run(&s, "DROP TABLE LOW").await;
    assert!(s.catalog().is_cached("low").await.expect("isCached"));
}

fn one_int(value: i32) -> (arrow_schema::SchemaRef, arrow_array::RecordBatch) {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let column = Arc::new(Int32Array::from(vec![value]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column]).expect("batch");
    (schema, batch)
}

fn register(s: &Session, name: &str, value: i32) {
    let (schema, batch) = one_int(value);
    s.register_batches(name, schema, vec![batch])
        .expect("register");
}

async fn sorted(s: &Session, sql: &str) -> Vec<i32> {
    let mut out = ints(s, sql).await;
    out.sort_unstable();
    out
}

#[tokio::test]
async fn one_query_reads_both_views_that_differ_in_case() {
    let s = Session::builder().build().expect("session");
    case_sensitive(&s, true).await;
    register(&s, "Foo", 1);
    register(&s, "foo", 2);
    assert_eq!(ints(&s, "SELECT * FROM Foo").await, [1]);
    assert_eq!(ints(&s, "SELECT * FROM foo").await, [2]);
    assert_eq!(
        sorted(&s, "SELECT * FROM Foo UNION ALL SELECT * FROM foo").await,
        [1, 2]
    );
    assert_eq!(
        ints(&s, "SELECT a.a + b.a * 10 FROM foo a, Foo b").await,
        [12]
    );
    assert_eq!(
        ints(&s, "SELECT * FROM foo UNION ALL SELECT * FROM foo").await,
        [2, 2]
    );
    // The spelling is kept beyond ASCII.
    register(&s, "\u{c4}", 3);
    register(&s, "\u{e4}", 4);
    assert_eq!(ints(&s, "SELECT * FROM `\u{c4}`").await, [3]);
    assert_eq!(ints(&s, "SELECT * FROM `\u{e4}`").await, [4]);
    // A view over both keeps each.
    run(
        &s,
        "CREATE TEMPORARY VIEW both_views AS SELECT a.a + b.a * 10 AS x FROM foo a, Foo b",
    )
    .await;
    assert_eq!(ints(&s, "SELECT * FROM both_views").await, [12]);
}

#[tokio::test]
async fn one_query_reads_a_table_and_a_temporary_view_that_differ_in_case() {
    let dir = tempfile::tempdir().expect("dir");
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().to_str().expect("utf8"),
        )
        .build()
        .expect("session");
    case_sensitive(&s, true).await;
    run(&s, "CREATE TABLE t(a INT) USING parquet").await;
    run(&s, "INSERT INTO t VALUES (7)").await;
    register(&s, "T", 3);
    for sql in [
        "SELECT * FROM t UNION ALL SELECT * FROM T",
        "SELECT * FROM T UNION ALL SELECT * FROM t",
    ] {
        assert_eq!(sorted(&s, sql).await, [3, 7], "{sql}");
    }
}

#[tokio::test]
async fn replacing_a_cached_view_by_a_file_view_uncaches_it() {
    let s = Session::builder().build().expect("session");
    case_sensitive(&s, true).await;
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("f.csv");
    std::fs::write(&path, "5\n").expect("write");
    run(&s, "CREATE TEMPORARY VIEW low AS SELECT 2 a").await;
    run(&s, "CACHE TABLE low").await;
    run(
        &s,
        &format!(
            "CREATE OR REPLACE TEMPORARY VIEW low (a INT) USING csv OPTIONS (path '{}')",
            path.display()
        ),
    )
    .await;
    assert!(!s.catalog().is_cached("low").await.expect("isCached"));
    assert_eq!(ints(&s, "SELECT * FROM low").await, [5]);
    // A second file view that differs only in case is its own entry.
    let upper = dir.path().join("g.csv");
    std::fs::write(&upper, "6\n").expect("write");
    run(
        &s,
        &format!(
            "CREATE TEMPORARY VIEW LOW (a INT) USING csv OPTIONS (path '{}')",
            upper.display()
        ),
    )
    .await;
    assert_eq!(
        ints(&s, "SELECT a.a + b.a * 10 FROM low a, LOW b").await,
        [65]
    );
}

#[tokio::test]
async fn a_second_bulk_load_appends_to_a_temporary_table_with_capitals() {
    let s = Session::builder().build().expect("session");
    case_sensitive(&s, true).await;
    for value in [1, 2] {
        let (schema, batch) = one_int(value);
        let target = IngestTarget {
            catalog: None,
            schema: None,
            table: "UP".to_owned(),
            temporary: true,
            if_missing: IfTableMissing::Create,
            if_exists: IfTableExists::Append,
        };
        s.ingest(target, schema, futures::stream::iter(vec![Ok(batch)]))
            .await
            .expect("ingest");
    }
    assert_eq!(ints(&s, "SELECT a FROM UP ORDER BY a").await, [1, 2]);
}

#[tokio::test]
async fn replacing_a_file_view_keeps_the_cache_of_one_that_differs_in_case() {
    let s = Session::builder().build().expect("session");
    case_sensitive(&s, true).await;
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("f.csv");
    std::fs::write(&path, "3\n").expect("write");
    run(&s, "CREATE TEMPORARY VIEW low AS SELECT 2 a").await;
    run(&s, "CACHE TABLE low").await;
    let view = format!(
        "CREATE OR REPLACE TEMPORARY VIEW LOW (a INT) USING csv OPTIONS (path '{}')",
        path.display()
    );
    run(&s, &view).await;
    assert!(s.catalog().is_cached("low").await.expect("isCached"));
    assert_eq!(ints(&s, "SELECT * FROM LOW").await, [3]);
}

// Spark 4.2.0: a bare name reads the temporary table, `default.<name>` the table of the database.
#[tokio::test]
async fn a_temporary_table_and_the_default_table_of_its_name_are_two_reads() {
    let dir = tempfile::tempdir().expect("dir");
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.path().display().to_string())
        .build()
        .expect("session");
    let (schema, batch) = one_int(7);
    s.register_batches("t", schema, vec![batch])
        .expect("register");
    run(&s, "CREATE TABLE t (a INT) USING parquet").await;
    run(&s, "INSERT INTO default.t VALUES (8)").await;
    for sql in [
        "SELECT * FROM t UNION ALL SELECT * FROM default.t",
        "SELECT * FROM default.t UNION ALL SELECT * FROM t",
        "WITH c AS (SELECT * FROM t) SELECT * FROM c UNION ALL SELECT * FROM default.t",
    ] {
        let mut got = ints(&s, sql).await;
        got.sort_unstable();
        assert_eq!(got, [7, 8], "{sql}");
    }
    assert_eq!(ints(&s, "SELECT t.a FROM t").await, [7]);
    assert_eq!(ints(&s, "SELECT a FROM default.t").await, [8]);

    // A temporary view over the temporary table, a cached one, and a frame analyzed again.
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT * FROM t").await;
    let both = "SELECT * FROM v UNION ALL SELECT * FROM default.t ORDER BY a";
    assert_eq!(ints(&s, both).await, [7, 8]);
    run(&s, "CACHE TABLE t").await;
    assert_eq!(ints(&s, both).await, [7, 8]);
    let frame = s.sql("SELECT * FROM t").await.expect("t");
    let other = s.sql("SELECT * FROM default.t").await.expect("default.t");
    let batches = frame.union(&other).collect().await.expect("collect");
    let mut got: Vec<i32> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    got.sort_unstable();
    assert_eq!(got, [7, 8]);

    run(&s, "INSERT INTO default.t SELECT * FROM t").await;
    assert_eq!(ints(&s, "SELECT a FROM default.t ORDER BY a").await, [7, 8]);
    assert_eq!(ints(&s, "SELECT * FROM t").await, [7]);
}

#[tokio::test]
async fn a_frame_view_over_the_default_table_keeps_reading_it() {
    let dir = tempfile::tempdir().expect("dir");
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().to_str().expect("utf8"),
        )
        .build()
        .expect("session");
    run(&s, "CREATE TABLE t(a INT) USING parquet").await;
    run(&s, "INSERT INTO t VALUES (8)").await;
    register(&s, "t", 7);
    for (view, sql) in [
        ("one", "SELECT * FROM default.t"),
        ("both", "SELECT * FROM t UNION ALL SELECT * FROM default.t"),
    ] {
        s.sql(sql)
            .await
            .expect(sql)
            .create_or_replace_temp_view(view)
            .await
            .expect(view);
    }
    assert_eq!(ints(&s, "SELECT * FROM one").await, [8]);
    assert_eq!(sorted(&s, "SELECT * FROM both").await, [7, 8]);
}

#[tokio::test]
async fn a_temporary_table_beside_a_stored_table_of_a_mixed_case_name() {
    let dir = tempfile::tempdir().expect("dir");
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().to_str().expect("utf8"),
        )
        .build()
        .expect("session");
    case_sensitive(&s, true).await;
    run(&s, "CREATE TABLE Mixed(a INT) USING parquet").await;
    run(&s, "INSERT INTO Mixed VALUES (8)").await;
    register(&s, "Mixed", 7);
    let union = "SELECT * FROM Mixed UNION ALL SELECT * FROM default.Mixed";
    assert_eq!(sorted(&s, union).await, [7, 8]);
    s.sql("SELECT * FROM default.Mixed")
        .await
        .expect("frame")
        .create_or_replace_temp_view("w")
        .await
        .expect("view");
    assert_eq!(ints(&s, "SELECT * FROM w").await, [8]);
}
