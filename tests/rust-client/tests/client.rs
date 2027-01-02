// SPDX-License-Identifier: Apache-2.0
//! Apache's Rust Spark Connect client (`apache-spark-connect`) against a running Krishiv Connect
//! server (P3-T089, PR-40). The tests are `#[ignore]`d so a plain `cargo test` needs no server;
//! CI starts `krishiv server` and runs them with `--ignored`. `KRISHIV_CONNECT_URL` overrides the
//! default `sc://127.0.0.1:15002`. Expected values are Spark 4.x's.
use spark_connect::functions::{col, count, sum};
use spark_connect::lit;
use spark_connect::plan::JoinType;
use spark_connect::session::SparkSession;

fn session() -> SparkSession {
    let url =
        std::env::var("KRISHIV_CONNECT_URL").unwrap_or_else(|_| "sc://127.0.0.1:15002".into());
    SparkSession::builder()
        .remote(&url)
        .get_or_create()
        .expect("connect to the Krishiv server")
}

#[test]
#[ignore = "needs a running krishiv server"]
fn session_reports_a_spark_version() {
    let version = session().version().expect("version");
    // The server's default session profile is Spark 4.3 (`krishiv-connect-server/tests/rpcs.rs`).
    assert_eq!(version, "4.3.0");
}

#[test]
#[ignore = "needs a running krishiv server"]
fn range_select_filter_count() {
    let spark = session();
    let df = spark
        .range(100)
        .unwrap()
        .filter(col("id").gt(lit(89)))
        .select([col("id")]);
    assert_eq!(df.count().unwrap(), 10);
}

#[test]
#[ignore = "needs a running krishiv server"]
fn sql_group_by_collect() {
    let spark = session();
    let rows = spark
        .sql("SELECT id % 3 AS k, count(*) AS n FROM range(10) GROUP BY id % 3 ORDER BY k")
        .unwrap()
        .collect()
        .unwrap();
    let got: Vec<(i64, i64)> = rows
        .iter()
        .map(|r| {
            (
                r.get(0).unwrap().as_i64().unwrap(),
                r.get(1).unwrap().as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(got, vec![(0, 4), (1, 3), (2, 3)]);
}

#[test]
#[ignore = "needs a running krishiv server"]
fn dataframe_aggregate() {
    let spark = session();
    let rows = spark
        .range(10)
        .unwrap()
        .agg([sum(col("id")), count(col("id"))])
        .collect()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get(0).unwrap().as_i64(), Some(45));
    assert_eq!(rows[0].get(1).unwrap().as_i64(), Some(10));
}

#[test]
#[ignore = "needs a running krishiv server"]
fn record_batches_carry_every_row() {
    let spark = session();
    let batches = spark
        .range(25_000)
        .unwrap()
        .collect_record_batches()
        .unwrap();
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 25_000);
    // `spark.sql.execution.arrow.maxRecordsPerBatch` defaults to 10,000.
    assert!(
        batches.iter().all(|b| b.num_rows() <= 10_000),
        "a batch exceeds the cap"
    );
}

#[test]
#[ignore = "needs a running krishiv server"]
fn to_arrow_returns_an_ipc_stream() {
    let spark = session();
    let bytes = spark.range(5).unwrap().to_arrow().unwrap();
    assert!(!bytes.is_empty());
    // The client has no IPC reader here, so the contents are checked on the same plan's rows.
    let ids: Vec<Option<i64>> = spark
        .range(5)
        .unwrap()
        .collect()
        .unwrap()
        .iter()
        .map(|r| r.get(0).unwrap().as_i64())
        .collect();
    assert_eq!(ids, [Some(0), Some(1), Some(2), Some(3), Some(4)]);
}

#[test]
#[ignore = "needs a running krishiv server"]
fn create_table_as_select_and_read() {
    let spark = session();
    spark
        .sql("DROP TABLE IF EXISTS rust_client_ctas")
        .unwrap()
        .collect()
        .unwrap();
    spark
        .sql("CREATE TABLE rust_client_ctas AS SELECT id FROM range(7)")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(
        spark
            .sql("SELECT * FROM rust_client_ctas")
            .unwrap()
            .count()
            .unwrap(),
        7
    );
    spark
        .sql("DROP TABLE rust_client_ctas")
        .unwrap()
        .collect()
        .unwrap();
}

/// `DataFrameWriter.saveAsTable` sends a `WriteOperation` command, which the coverage table lists
/// as Missing (owner P3-T023). The `blocked_` prefix keeps it out of CI's run until that lands;
/// remove the prefix and the skip in `nightly.yml` then.
#[test]
#[ignore = "needs a running krishiv server"]
fn blocked_t023_save_as_table() {
    let spark = session();
    spark
        .sql("DROP TABLE IF EXISTS rust_client_t")
        .unwrap()
        .collect()
        .unwrap();
    spark
        .range(7)
        .unwrap()
        .write()
        .mode("overwrite")
        .save_as_table("rust_client_t")
        .unwrap();
    assert_eq!(
        spark
            .sql("SELECT * FROM rust_client_t")
            .unwrap()
            .count()
            .unwrap(),
        7
    );
    spark
        .sql("DROP TABLE rust_client_t")
        .unwrap()
        .collect()
        .unwrap();
}

/// Spark analyses `spark.sql(..)` eagerly, so the error may surface at `sql` or at `collect`.
#[test]
#[ignore = "needs a running krishiv server"]
fn a_bad_query_is_an_error_not_a_hang() {
    let spark = session();
    let outcome = spark
        .sql("SELECT * FROM no_such_table_rc")
        .and_then(|df| df.collect());
    let err = outcome.expect_err("an unknown table must fail");
    assert_eq!(err.error_class, "TABLE_OR_VIEW_NOT_FOUND");
}

// DataFrame relation checks (IE-7a): the plans a SQL string never sends. The Go and Scala clients of
// `tests/connect-clients` run the same cases; each must answer as the same query written in SQL.
mod relations {
    use super::session;
    use spark_connect::DataFrame;
    use spark_connect::functions::{col, sum, upper};
    use spark_connect::lit;
    use spark_connect::plan::JoinType;
    use spark_connect::row::{Row, Value};
    use spark_connect::session::SparkSession;
    use spark_connect::types::DataType;

    fn local(spark: &SparkSession, data: &[(i64, &str)], a: &str, b: &str) -> DataFrame {
        let schema = DataType::from_ddl(&format!("{a} bigint, {b} string")).unwrap();
        let names = vec![a.to_string(), b.to_string()];
        let rows = data
            .iter()
            .map(|(i, s)| {
                Row::new(
                    names.clone(),
                    vec![Value::Long(*i), Value::String((*s).to_string())],
                )
            })
            .collect();
        spark.create_dataframe(rows, schema).unwrap()
    }

    fn text(df: &DataFrame) -> Vec<Vec<String>> {
        df.collect()
            .unwrap()
            .iter()
            .map(|r| r.values().iter().map(ToString::to_string).collect())
            .collect()
    }

    fn rows(want: &[&[&str]]) -> Vec<Vec<String>> {
        want.iter()
            .map(|r| r.iter().map(|s| (*s).to_string()).collect())
            .collect()
    }

    const DATA: [(i64, &str); 3] = [(1, "a"), (2, "b"), (3, "a")];

    #[test]
    #[ignore = "needs a running krishiv server"]
    fn local_relation_collect() {
        let df = local(&session(), &DATA, "i", "s");
        assert_eq!(text(&df), rows(&[&["1", "a"], &["2", "b"], &["3", "a"]]));
    }

    #[test]
    #[ignore = "needs a running krishiv server"]
    fn filter_and_select() {
        let df = local(&session(), &DATA, "i", "s")
            .filter(col("i").gt(lit(1)))
            .select([upper(col("s")).alias("u")])
            .order_by([col("u").asc()]);
        assert_eq!(text(&df), rows(&[&["A"], &["B"]]));
    }

    #[test]
    #[ignore = "needs a running krishiv server"]
    fn group_by_aggregate() {
        let df = local(&session(), &DATA, "i", "s")
            .group_by([col("s")])
            .agg([sum(col("i")).alias("t")])
            .order_by([col("s").asc()]);
        assert_eq!(text(&df), rows(&[&["a", "4"], &["b", "2"]]));
    }

    #[test]
    #[ignore = "needs a running krishiv server"]
    fn order_by_and_limit() {
        let df = local(&session(), &DATA, "i", "s")
            .order_by([col("i").desc()])
            .limit(2);
        assert_eq!(text(&df), rows(&[&["3", "a"], &["2", "b"]]));
    }

    #[test]
    #[ignore = "needs a running krishiv server"]
    fn inner_join() {
        let spark = session();
        let right = local(&spark, &[(2, "x"), (3, "y")], "j", "t");
        let df = local(&spark, &DATA, "i", "s")
            .join(&right, Some(col("i").eq(col("j"))), JoinType::Inner)
            .order_by([col("i").asc()]);
        assert_eq!(
            text(&df),
            rows(&[&["2", "b", "2", "x"], &["3", "a", "3", "y"]])
        );
    }

    #[test]
    #[ignore = "needs a running krishiv server"]
    fn union_and_distinct() {
        let spark = session();
        let left = local(&spark, &DATA, "i", "s").select([col("s")]);
        // The right operand shares "a" and adds "c": a union that drops either operand shows.
        let right = local(&spark, &[(9, "a"), (10, "c")], "i", "s").select([col("s")]);
        let df = left.union(&right).distinct().order_by([col("s").asc()]);
        assert_eq!(text(&df), rows(&[&["a"], &["b"], &["c"]]));
    }

    #[test]
    #[ignore = "needs a running krishiv server"]
    fn temp_view_round_trip() {
        let spark = session();
        local(&spark, &DATA, "i", "s")
            .create_or_replace_temp_view("i5_rust_view")
            .unwrap();
        let df = spark.sql("SELECT count(*) FROM i5_rust_view").unwrap();
        assert_eq!(text(&df), rows(&[&["3"]]));
    }

    #[test]
    #[ignore = "needs a running krishiv server"]
    fn config_set_get_unset() {
        let conf = session().conf();
        conf.set("i5.rust", "x").unwrap();
        assert_eq!(conf.get("i5.rust").unwrap().as_deref(), Some("x"));
        conf.unset("i5.rust").unwrap();
        assert_eq!(
            conf.get_with_default("i5.rust", Some("dflt"))
                .unwrap()
                .as_deref(),
            Some("dflt")
        );
    }
}

fn ids(df: &spark_connect::DataFrame) -> Vec<i64> {
    df.collect()
        .unwrap()
        .iter()
        .map(|r| r.get(0).unwrap().as_i64().unwrap())
        .collect()
}

#[test]
#[ignore = "needs a running krishiv server"]
fn inner_and_using_joins() {
    let spark = session();
    let a = spark.range(5).unwrap().with_column("k", col("id") % lit(3));
    let b = spark
        .range(3)
        .unwrap()
        .with_column_renamed("id", "k")
        .with_column("v", col("k") * lit(10));
    let cross = a.clone().join(&b, None, JoinType::Cross);
    assert_eq!(cross.count().unwrap(), 15);
    // Both sides have a `k`, so the name alone is ambiguous (as in Spark 3.5.9 and 4.2.1).
    let on = a
        .clone()
        .join(&b, Some(col("k").eq(col("k"))), JoinType::Cross);
    let err = on.count().expect_err("`k` names a column of both sides");
    assert_eq!(err.error_class, "AMBIGUOUS_REFERENCE");
    let using = a.join_using(&b, ["k"], JoinType::Inner);
    assert_eq!(using.count().unwrap(), 5);
    assert_eq!(using.columns().unwrap(), ["k", "id", "v"]);
}

#[test]
#[ignore = "needs a running krishiv server"]
fn with_column_rename_and_drop() {
    let spark = session();
    let df = spark
        .range(3)
        .unwrap()
        .with_column("twice", col("id") * lit(2))
        .with_column_renamed("id", "n")
        .drop(["twice"]);
    assert_eq!(df.columns().unwrap(), ["n"]);
    assert_eq!(ids(&df), [0, 1, 2]);
}

#[test]
#[ignore = "needs a running krishiv server"]
fn set_operations() {
    let spark = session();
    let a = spark.range(6).unwrap();
    let b = spark.range(3).unwrap();
    assert_eq!(a.union(&b).count().unwrap(), 9);
    assert_eq!(a.union(&b).distinct().count().unwrap(), 6);
    assert_eq!(ids(&a.intersect(&b).sort([col("id")])), [0, 1, 2]);
    assert_eq!(ids(&a.subtract(&b).sort([col("id")])), [3, 4, 5]);
}

#[test]
#[ignore = "needs a running krishiv server"]
fn sort_limit_and_offset() {
    let spark = session();
    let df = spark.range(10).unwrap().sort([col("id").desc()]);
    assert_eq!(ids(&df.limit(3)), [9, 8, 7]);
    assert_eq!(ids(&df.offset(8)), [1, 0]);
}

#[test]
#[ignore = "needs a running krishiv server"]
fn group_by_agg_with_alias() {
    let spark = session();
    let rows = spark
        .range(10)
        .unwrap()
        .with_column("k", col("id") % lit(2))
        .group_by([col("k")])
        .agg([sum(col("id")).alias("s")])
        .sort([col("k")])
        .collect()
        .unwrap();
    let got: Vec<(i64, i64)> = rows
        .iter()
        .map(|r| {
            (
                r.get(0).unwrap().as_i64().unwrap(),
                r.get(1).unwrap().as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(got, [(0, 20), (1, 25)]);
}

#[test]
#[ignore = "needs a running krishiv server"]
fn drop_duplicates_and_to_df() {
    let spark = session();
    let df = spark
        .range(6)
        .unwrap()
        .with_column("k", col("id") % lit(2))
        .drop_duplicates(Some(vec!["k"]))
        .to_df(["a", "b"]);
    assert_eq!(df.columns().unwrap(), ["a", "b"]);
    assert_eq!(df.count().unwrap(), 2);
}
