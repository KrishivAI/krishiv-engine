// SPDX-License-Identifier: Apache-2.0
//! `spark.read.option(..).table(name)` on tables and views (SC-13), as Spark 4.2.0 answers it:
//! options that do not concern the relation are ignored, time travel is refused by name, and a
//! user schema is refused.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::{DataFrame, Session};

const RELATIONS: [(&str, &str); 5] = [
    ("pq", "`spark_catalog`.`default`.`pq`"),
    ("cs", "`spark_catalog`.`default`.`cs`"),
    ("pv", "`spark_catalog`.`default`.`pv`"),
    ("tv", "`tv`"),
    ("global_temp.gv", "`global_temp`.`gv`"),
];

fn session(dir: &std::path::Path) -> Session {
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.to_str().unwrap())
        .build()
        .unwrap();
    for sql in [
        "CREATE TABLE pq USING parquet AS SELECT CAST(id AS INT) AS x FROM range(1, 3)",
        "CREATE TABLE cs USING csv AS SELECT CAST(id AS INT) AS x FROM range(1, 3, 1, 1)",
        "CREATE VIEW pv AS SELECT * FROM pq",
        "CREATE TEMPORARY VIEW tv AS SELECT * FROM pq",
        "CREATE GLOBAL TEMPORARY VIEW gv AS SELECT * FROM pq",
    ] {
        block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    }
    s
}

fn rows(frame: &DataFrame) -> Result<usize, KrishivError> {
    let batches = block_on(frame.collect())?;
    Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
}

#[test]
fn options_that_do_not_concern_the_relation_are_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    for (name, _) in RELATIONS {
        for (key, value) in [
            ("header", "true"),
            ("noSuchKey", "1"),
            ("snapshot-id", "1"),
            ("pathGlobFilter", "*.nope"),
            ("PATHGLOBFILTER", "*.nope"),
            ("recursiveFileLookup", "true"),
            ("modifiedBefore", "1990-01-01T00:00:00"),
            ("modifiedAfter", "2999-01-01T00:00:00"),
            ("readChangeFeed", "true"),
        ] {
            // `header` is the CSV table's own decoder option: its first row is then the header.
            let expected = if name == "cs" && key == "header" {
                1
            } else {
                2
            };
            let got = rows(&s.read().option(key, value).table(name));
            let got = got.unwrap_or_else(|e| panic!("{name} {key}={value}: {e}"));
            assert_eq!(got, expected, "{name} {key}={value}");
        }
    }
}

#[test]
fn time_travel_options_are_refused_by_the_relations_name() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    for (name, relation) in RELATIONS {
        for (key, value) in [
            ("versionAsOf", "1"),
            ("VERSIONASOF", "1"),
            ("timestampAsOf", "2020-01-01"),
        ] {
            let e = rows(&s.read().option(key, value).table(name)).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::UnsupportedFeatureTimeTravel,
                "{name} {key}: {e}"
            );
            assert!(e.to_string().contains(relation), "{name} {key}: {e}");
        }
        let both = s
            .read()
            .option("versionAsOf", "1")
            .option("timestampAsOf", "2020-01-01")
            .table(name);
        let e = rows(&both).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "INVALID_TIME_TRAVEL_SPEC",
            "{name}: {e}"
        );
        let e = rows(&s.read().option("timestampAsOf", "zzz").table(name)).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.OPTION",
            "{name}: {e}"
        );
    }
}

#[test]
fn a_with_definition_drops_the_time_travel_options() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    for option in ["'versionAsOf' = '1'", "'timestampAsOf' = '2020-01-01'"] {
        let q = format!("WITH c AS (SELECT * FROM pq) SELECT * FROM c WITH ({option})");
        let got = rows(&block_on(s.sql(&q)).unwrap()).unwrap_or_else(|e| panic!("{option}: {e}"));
        assert_eq!(got, 2, "{option}");
    }
}

#[test]
fn a_user_schema_with_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    for (name, _) in RELATIONS {
        let frame = s.read().schema_ddl("x INT").unwrap().table(name);
        let e = rows(&frame).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "_LEGACY_ERROR_TEMP_1189",
            "{name}: {e}"
        );
    }
}

#[test]
fn change_feed_option_without_a_range_on_a_temporary_source_table() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    let path = dir.path().join("pq");
    let sql = format!(
        "CREATE TEMPORARY VIEW tf USING parquet OPTIONS (path '{}')",
        path.display()
    );
    block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
    let got = rows(&s.read().option("readChangeFeed", "true").table("tf")).unwrap();
    assert_eq!(got, 2);
}
