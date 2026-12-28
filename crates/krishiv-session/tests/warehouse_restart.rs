// SPDX-License-Identifier: Apache-2.0
//! What a restart on the same warehouse keeps (UAT-EM-2): the files of a managed table, not its catalog entry, as
//! Spark 4.2.0's Connect server and a plain `SparkSession.builder` do (executed). The ways back that
//! `docs/concepts/known-differences.md` names.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;

/// A session of a runtime of its own: a new one is what a restarted process has.
fn start(warehouse: &std::path::Path) -> Session {
    Session::builder()
        .config("spark.sql.warehouse.dir", warehouse.to_str().unwrap())
        .build()
        .unwrap()
}

fn run(s: &Session, sql: &str) -> Result<usize, KrishivError> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
    })
}

fn rows(s: &Session, sql: &str) -> usize {
    run(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn refused(s: &Session, sql: &str, class: &str) {
    let e = run(s, sql).unwrap_err();
    assert_eq!(e.error_class().name(), class, "{sql}: {e}");
}

#[test]
fn a_restart_keeps_the_files_and_loses_the_tables_and_views() {
    let dir = tempfile::tempdir().unwrap();
    let data = "SELECT * FROM VALUES (0, 0), (1, 1), (2, 0) AS v(id, p)";
    let create = format!("CREATE TABLE t USING parquet AS {data}");
    {
        let s = start(dir.path());
        rows(&s, &create);
        rows(
            &s,
            &format!("CREATE TABLE pt USING parquet PARTITIONED BY (p) AS {data}"),
        );
        rows(&s, "CREATE VIEW v AS SELECT * FROM t");
        assert_eq!(rows(&s, "SHOW TABLES"), 3);
        rows(&s, "CREATE DATABASE d");
        rows(&s, &format!("CREATE TABLE d.t USING parquet AS {data}"));
    }

    let s = start(dir.path());
    assert_eq!(rows(&s, "SHOW TABLES"), 0);
    refused(&s, "SELECT * FROM t", "TABLE_OR_VIEW_NOT_FOUND");
    refused(&s, "SELECT * FROM v", "TABLE_OR_VIEW_NOT_FOUND");
    refused(&s, &create, "LOCATION_ALREADY_EXISTS");

    let at = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    rows(
        &s,
        &format!("CREATE TABLE t USING parquet LOCATION '{}'", at("t")),
    );
    assert_eq!(rows(&s, "SELECT * FROM t"), 3);
    // A database other than `default` has a folder of its own, and the database has to be created again.
    rows(&s, "CREATE DATABASE d");
    rows(
        &s,
        &format!("CREATE TABLE d.t USING parquet LOCATION '{}'", at("d.db/t")),
    );
    assert_eq!(rows(&s, "SELECT * FROM d.t"), 3);
    // A partitioned table has no partitions until they are recovered.
    rows(
        &s,
        &format!("CREATE TABLE pt USING parquet LOCATION '{}'", at("pt")),
    );
    assert_eq!(rows(&s, "SELECT * FROM pt"), 0);
    rows(&s, "MSCK REPAIR TABLE pt");
    assert_eq!(rows(&s, "SELECT * FROM pt"), 3);
    // The table is external now: dropping it leaves the files.
    rows(&s, "DROP TABLE t");
    assert_eq!(rows(&s, &format!("SELECT * FROM parquet.`{}`", at("t"))), 3);
}
