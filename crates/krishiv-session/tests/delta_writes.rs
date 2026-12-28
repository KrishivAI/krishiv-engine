// SPDX-License-Identifier: Apache-2.0
//! Delta writes through the session (feature `delta`, P3-T021 PR-37a part 2) against Spark
//! 4.2.0 + delta-spark 4.4.1 (`tests/fixtures/delta-4.4.1/WRITES.json`, `gen_delta_fixtures.py
//! /out writes`): every write mode as SQL and as DataFrame writes, replayed on a Krishiv-created
//! table and compared with the oracle's rows and commits (`write_modes_match_oracle`), v1
//! `saveAsTable` overwrite (`delta_v1_save_as_table_overwrite`), the replace refusals
//! (`delta_replace_commits_in_place`), the change-data-feed overwrite refusal, and a round trip.
#![cfg(test)]

use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;
use serde_json::Value;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/delta-4.4.1")
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn oracle() -> Value {
    serde_json::from_slice(&std::fs::read(fixtures().join("WRITES.json")).unwrap()).unwrap()
}

fn cell(column: &dyn Array, row: usize) -> Value {
    if column.is_null(row) {
        return Value::Null;
    }
    match column.data_type() {
        ArrowType::Int64 => Value::from(column.as_primitive::<Int64Type>().value(row)),
        ArrowType::Int32 => Value::from(
            column
                .as_primitive::<arrow_array::types::Int32Type>()
                .value(row),
        ),
        ArrowType::Utf8 => Value::from(column.as_string::<i32>().value(row)),
        ArrowType::Utf8View => Value::from(column.as_string_view().value(row)),
        other => panic!("no oracle form for {other}"),
    }
}

fn rows_of(batches: &[RecordBatch]) -> Value {
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            out.push(Value::Array(
                b.columns().iter().map(|c| cell(c.as_ref(), r)).collect(),
            ));
        }
    }
    Value::Array(out)
}

fn query(s: &Session, sql: &str) -> Value {
    rows_of(&block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap())
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(drop)
}

/// The JSON actions of the latest commit under `dir`.
fn last_commit(dir: &Path) -> Vec<Value> {
    let log = dir.join("_delta_log");
    let last = std::fs::read_dir(&log)
        .unwrap()
        .filter_map(|e| {
            let n = e.unwrap().file_name().into_string().unwrap();
            n.strip_suffix(".json")?.parse::<u64>().ok()
        })
        .max()
        .unwrap();
    std::fs::read_to_string(log.join(format!("{last:020}.json")))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// An error's message parameters, by name.
fn params(e: &KrishivError) -> std::collections::BTreeMap<String, String> {
    e.message_parameters()
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect()
}

fn versions(dir: &Path) -> usize {
    std::fs::read_dir(dir.join("_delta_log"))
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".json")
        })
        .count()
}

fn commit_info(actions: &[Value]) -> Value {
    actions
        .iter()
        .find_map(|a| a.get("commitInfo").cloned())
        .unwrap()
}

fn count(actions: &[Value], kind: &str) -> usize {
    actions.iter().filter(|a| a.get(kind).is_some()).count()
}

/// The commit's operation, parameters and counts against the oracle's (bytes and the
/// kernel-owned fields differ: recorded differences in the connector's `write` module).
fn compare(step: &Value, dir: &Path) {
    let name = step["step"].as_str().unwrap();
    let ours = last_commit(dir);
    let theirs = &step["commits"][0];
    let (oi, ti) = (commit_info(&ours), &theirs["commitInfo"]);
    assert_eq!(oi["operation"], ti["operation"], "{name}");
    let mut want = ti["operationParameters"].clone();
    if let Some(d) = want.get_mut("isDynamicPartitionOverwrite") {
        *d = Value::from("true");
    }
    assert_eq!(oi["operationParameters"], want, "{name}");
    for k in ["numFiles", "numOutputRows", "numRemovedFiles"] {
        assert_eq!(
            oi["operationMetrics"].get(k),
            ti["operationMetrics"].get(k),
            "{name} {k}"
        );
    }
    assert_eq!(
        oi["isBlindAppend"].as_bool().unwrap_or(false),
        ti["isBlindAppend"].as_bool().unwrap_or(false),
        "{name}"
    );
    assert_eq!(oi["readVersion"], ti["readVersion"], "{name}");
    assert_eq!(
        count(&ours, "add"),
        theirs["adds"].as_array().unwrap().len(),
        "{name}"
    );
    assert_eq!(
        count(&ours, "remove"),
        theirs["removes"].as_array().unwrap().len(),
        "{name}"
    );
}

#[test]
fn write_modes_match_oracle() {
    let oracle = oracle();
    let steps = oracle["steps"].as_array().unwrap();
    let step = |n: &str| steps.iter().find(|s| s["step"] == n).unwrap().clone();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    let rows = |name: &str| {
        assert_eq!(
            query(&s, "SELECT id, v, p FROM wm ORDER BY id"),
            step(name)["rows"],
            "{name}"
        );
    };
    let df = |sql: &str| block_on(s.sql(sql)).unwrap();

    run(
        &s,
        &format!(
            "CREATE TABLE wm USING delta PARTITIONED BY (p) LOCATION '{path}' AS \
             SELECT CAST(id AS BIGINT) AS id, v, p FROM VALUES (1, 'a', 'x'), (2, 'b', 'y') AS s(id, v, p)"
        ),
    )
    .unwrap();
    rows("ctas");
    assert_eq!(versions(&dir), 1);

    run(&s, "INSERT INTO wm VALUES (3, 'c', 'x'), (4, 'd', NULL)").unwrap();
    rows("append");
    compare(&step("append"), &dir);

    run(
        &s,
        "INSERT OVERWRITE wm VALUES (5, 'e', 'x'), (6, 'f', 'y')",
    )
    .unwrap();
    rows("overwrite");
    compare(&step("overwrite"), &dir);

    run(&s, "INSERT INTO wm VALUES (7, 'g', 'y'), (8, 'h', 'z')").unwrap();
    rows("append_again");
    compare(&step("append_again"), &dir);

    run(&s, "SET spark.sql.sources.partitionOverwriteMode = dynamic").unwrap();
    run(
        &s,
        "INSERT OVERWRITE wm VALUES (20, 'dyn', 'x'), (21, 'dyn', 'z')",
    )
    .unwrap();
    run(&s, "RESET spark.sql.sources.partitionOverwriteMode").unwrap();
    rows("dynamic_overwrite");
    compare(&step("dynamic_overwrite"), &dir);

    block_on(
        df("SELECT CAST(30 AS BIGINT) AS id, 'rw' AS v, 'y' AS p")
            .write()
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 'y'")
            .save(&path),
    )
    .unwrap();
    rows("replace_where");
    compare(&step("replace_where"), &dir);

    let before = versions(&dir);
    let e = block_on(
        df("SELECT CAST(31 AS BIGINT) AS id, 'rw' AS v, 'x' AS p")
            .write()
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 'y'")
            .save(&path),
    )
    .unwrap_err();
    let theirs = step("replace_where_mismatch")["error"].clone();
    assert_eq!(
        e.error_class().name(),
        theirs["condition"].as_str().unwrap()
    );
    assert_eq!(versions(&dir), before);
    rows("replace_where_mismatch");

    run(
        &s,
        "INSERT OVERWRITE wm PARTITION (p = 'z') VALUES (40, 'st')",
    )
    .unwrap();
    rows("static_partition_overwrite");
    compare(&step("static_partition_overwrite"), &dir);

    block_on(
        df("SELECT CAST(50 AS BIGINT) AS id, 'df' AS v, 'x' AS p")
            .write()
            .format("delta")
            .mode("overwrite")
            .save(&path),
    )
    .unwrap();
    rows("insert_overwrite_dataframe_mode");
    compare(&step("insert_overwrite_dataframe_mode"), &dir);

    block_on(
        df("SELECT CAST(51 AS BIGINT) AS id, 'df' AS v, 'w' AS p")
            .write()
            .format("delta")
            .mode("append")
            .save(&path),
    )
    .unwrap();
    rows("append_dataframe");
    compare(&step("append_dataframe"), &dir);

    let e = block_on(
        df("SELECT CAST(52 AS BIGINT) AS id, 'df' AS v, 'w' AS p")
            .write()
            .format("delta")
            .save(&path),
    )
    .unwrap_err();
    let theirs = step("save_errorifexists")["error"].clone();
    assert_eq!(
        e.error_class().name(),
        theirs["condition"].as_str().unwrap()
    );
    assert_eq!(
        e.to_string(),
        format!(
            "[DELTA_PATH_EXISTS] {} SQLSTATE: 42K04",
            theirs["message"]
                .as_str()
                .unwrap()
                .trim_start_matches("[DELTA_PATH_EXISTS] ")
                .replace("<path>", &path)
        )
    );
    rows("save_errorifexists");

    let before = versions(&dir);
    block_on(
        df("SELECT CAST(53 AS BIGINT) AS id, 'df' AS v, 'w' AS p")
            .write()
            .format("delta")
            .mode("ignore")
            .save(&path),
    )
    .unwrap();
    assert_eq!(versions(&dir), before, "ignore writes nothing");
    rows("save_ignore");

    run(&s, "INSERT INTO wm SELECT id + 100, v, p FROM wm").unwrap();
    rows("insert_reading_itself");
    compare(&step("insert_reading_itself"), &dir);
}

#[test]
fn delta_save_as_table_append_infers_partitioning_and_overwrite_refuses_bucketing() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    let df = |sql: &str| block_on(s.sql(sql)).unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE inf USING delta PARTITIONED BY (p) LOCATION '{path}' AS \
             SELECT CAST(1 AS BIGINT) AS id, 'a' AS v, 'x' AS p"
        ),
    )
    .unwrap();
    // An append that leaves partitioning unspecified takes the table's own.
    block_on(
        df("SELECT CAST(2 AS BIGINT) AS id, 'b' AS v, 'y' AS p")
            .write()
            .format("delta")
            .mode("append")
            .save_as_table("inf"),
    )
    .unwrap();
    assert_eq!(block_on(s.table("inf").count()).unwrap(), 2);
    // An overwrite that asks for bucketing is refused and leaves the rows.
    let r = block_on(
        df("SELECT CAST(3 AS BIGINT) AS id, 'c' AS v, 'z' AS p")
            .write()
            .format("delta")
            .bucket_by(4, ["id"])
            .mode("overwrite")
            .save_as_table("inf"),
    );
    assert!(r.is_err());
    assert_eq!(block_on(s.table("inf").count()).unwrap(), 2);
}

#[test]
fn delta_v1_save_as_table_overwrite() {
    let oracle = oracle();
    let steps = oracle["save_as_table"].as_array().unwrap();
    let step = |n: &str| steps.iter().find(|s| s["step"] == n).unwrap().clone();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    let df = |sql: &str| block_on(s.sql(sql)).unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE sat USING delta PARTITIONED BY (p) LOCATION '{path}' AS \
             SELECT CAST(1 AS BIGINT) AS id, 'a' AS v, 'x' AS p"
        ),
    )
    .unwrap();
    block_on(
        df("SELECT CAST(2 AS BIGINT) AS id, 'b' AS v, 'y' AS p")
            .write()
            .format("delta")
            .mode("overwrite")
            .partition_by(["p"])
            .save_as_table("sat"),
    )
    .unwrap();
    let same = step("save_as_table_overwrite_same_schema");
    assert_eq!(
        query(&s, "SELECT id, v, p FROM sat ORDER BY id"),
        same["rows"]
    );
    let info = commit_info(&last_commit(&dir));
    // A recorded difference: delta-spark names it `CREATE OR REPLACE TABLE AS SELECT`.
    assert_eq!(info["operation"], "WRITE");
    assert_eq!(count(&last_commit(&dir), "remove"), 1);
    assert_eq!(
        count(&last_commit(&dir), "metaData"),
        0,
        "no metadata change"
    );

    let e = block_on(
        df("SELECT CAST(3 AS BIGINT) AS id, 3 AS other, 'y' AS p")
            .write()
            .format("delta")
            .mode("overwrite")
            .partition_by(["p"])
            .save_as_table("sat"),
    )
    .unwrap_err();
    let theirs = &step("save_as_table_overwrite_other_schema")["error"];
    assert_eq!(
        e.error_class().name(),
        theirs["condition"].as_str().unwrap(),
        "{e}"
    );
    assert_eq!(e.sql_state(), theirs["sqlstate"].as_str());
    assert_eq!(
        e.to_string(),
        format!(
            "{} SQLSTATE: {}",
            theirs["message"].as_str().unwrap(),
            theirs["sqlstate"].as_str().unwrap()
        ),
        "the oracle's text"
    );

    // No partitionBy: the table keeps its partitioning, as delta-spark keeps it.
    block_on(
        df("SELECT CAST(4 AS BIGINT) AS id, 'd' AS v, 'y' AS p")
            .write()
            .format("delta")
            .mode("overwrite")
            .save_as_table("sat"),
    )
    .unwrap();
    let other = step("save_as_table_overwrite_other_partitioning");
    assert_eq!(
        query(&s, "SELECT id, v, p FROM sat ORDER BY id"),
        other["rows"]
    );

    block_on(
        df("SELECT CAST(5 AS BIGINT) AS id, 'e' AS v, 'x' AS p")
            .write()
            .format("delta")
            .mode("append")
            .save_as_table("sat"),
    )
    .unwrap();
    let append = step("save_as_table_append");
    assert_eq!(
        query(&s, "SELECT id, v, p FROM sat ORDER BY id"),
        append["rows"]
    );
    compare(&append, &dir);
}

/// What a `CREATE OR REPLACE` / `REPLACE TABLE ... USING delta` does before any replace, as Spark
/// 4.2.0 with delta-spark 4.4.1 does (probe of 2026-12-03): a missing table is created by `OR REPLACE`
/// and not found by `REPLACE`; a view or a table of another provider is refused by Delta's classes.
#[test]
fn delta_replace_decides_by_what_is_there() {
    let s = Session::new().unwrap();
    run(
        &s,
        "CREATE OR REPLACE TABLE fresh USING delta AS SELECT CAST(1 AS BIGINT) AS id",
    )
    .unwrap();
    assert_eq!(query(&s, "SELECT id FROM fresh"), serde_json::json!([[1]]));
    let e = run(&s, "REPLACE TABLE gone USING delta AS SELECT 1 AS a").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    // delta-spark 4.4.1: the name's catalog and namespace alone are the search path.
    assert_eq!(params(&e)["relationName"], "`default`.`gone`");
    assert_eq!(params(&e)["searchPath"], "[`spark_catalog`.`default`]");
    run(&s, "CREATE NAMESPACE other").unwrap();
    let e = run(&s, "REPLACE TABLE other.gone (a INT) USING delta").unwrap_err();
    assert_eq!(params(&e)["relationName"], "`other`.`gone`");
    assert_eq!(params(&e)["searchPath"], "[`spark_catalog`.`other`]");
    run(&s, "CREATE VIEW v8 AS SELECT 1 AS a").unwrap();
    let e = run(
        &s,
        "CREATE OR REPLACE TABLE v8 USING delta AS SELECT 1 AS a",
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DeltaCannotWriteIntoView, "{e}");
    assert_eq!(params(&e)["table"], "`default`.`v8`");
    run(&s, "CREATE TABLE t4 (a INT) USING parquet").unwrap();
    let e = run(
        &s,
        "CREATE OR REPLACE TABLE t4 USING delta AS SELECT 1 AS a",
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DeltaNotADeltaTable, "{e}");
    assert!(e.to_string().contains("t4 is not a Delta table"), "{e}");
    // The statement's provider decides: another one is refused, missing table or not.
    let e = run(
        &s,
        "CREATE OR REPLACE TABLE t4p USING parquet AS SELECT 1 AS a",
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
}

/// `REPLACE TABLE` / `CREATE OR REPLACE` over an existing Delta catalog table: one commit each at
/// the read version + 1 in the table's own location (another location is
/// `DELTA_TABLE_LOCATION_MISMATCH`); `overwriteSchema` stays refused.
#[test]
fn delta_replace_commits_in_place() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE r USING delta LOCATION '{path}' AS SELECT CAST(1 AS BIGINT) AS id"),
    )
    .unwrap();
    run(
        &s,
        "REPLACE TABLE r USING delta AS SELECT CAST(2 AS BIGINT) AS id",
    )
    .unwrap();
    assert_eq!(query(&s, "SELECT id FROM r"), serde_json::json!([[2]]));
    run(
        &s,
        "CREATE OR REPLACE TABLE r USING delta AS SELECT 'x' AS name, CAST(3 AS BIGINT) AS id",
    )
    .unwrap();
    assert_eq!(
        query(&s, "SELECT name, id FROM r"),
        serde_json::json!([["x", 3]])
    );
    run(&s, "REPLACE TABLE r (id BIGINT, v STRING) USING delta").unwrap();
    assert_eq!(
        query(&s, "SELECT count(*) FROM r"),
        serde_json::json!([[0]])
    );
    assert_eq!(versions(&dir), 4);
    let other = tmp.path().join("elsewhere").to_string_lossy().into_owned();
    let e = run(
        &s,
        &format!("REPLACE TABLE r USING delta LOCATION '{other}' AS SELECT 1 AS id"),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaTableLocationMismatch,
        "{e}"
    );
    assert_eq!(params(&e)["tableName"], "`default`.`r`");
    assert_eq!(
        params(&e)["existingTableLocation"],
        format!("`file:{path}`")
    );
    assert_eq!(params(&e)["tableLocation"], format!("`file:{other}`"));
    // The table's own location, as written, is no mismatch.
    run(
        &s,
        &format!("REPLACE TABLE r USING delta LOCATION '{path}' AS SELECT CAST(5 AS BIGINT) AS id"),
    )
    .unwrap();
    assert_eq!(query(&s, "SELECT id FROM r"), serde_json::json!([[5]]));
    let e = block_on(
        block_on(s.sql("SELECT CAST(2 AS BIGINT) AS id"))
            .unwrap()
            .write()
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(&path),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert_eq!(versions(&dir), 5);
}

/// A managed Delta table is replaced in its warehouse directory, which a failed replace keeps.
#[test]
fn a_managed_delta_table_is_replaced_in_place() {
    let s = Session::new().unwrap();
    run(
        &s,
        "CREATE TABLE m USING delta AS SELECT CAST(1 AS BIGINT) AS id",
    )
    .unwrap();
    run(
        &s,
        "CREATE OR REPLACE TABLE m USING delta AS SELECT CAST(2 AS BIGINT) AS id",
    )
    .unwrap();
    assert_eq!(query(&s, "SELECT id FROM m"), serde_json::json!([[2]]));
    let e = run(&s, "REPLACE TABLE m USING delta AS SELECT 1 / 0 AS id").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DivideByZero, "{e}");
    assert_eq!(query(&s, "SELECT id FROM m"), serde_json::json!([[2]]));
}

#[test]
fn an_overwrite_of_a_change_data_feed_table_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    copy_dir(&fixtures().join("write-features/change-data-feed"), &dir);
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE cdf USING delta LOCATION '{path}'"),
    )
    .unwrap();
    let e = run(&s, "INSERT OVERWRITE cdf VALUES (2)").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(e.to_string().contains("change data feed"), "{e}");
    // An append is allowed (design section 6.2).
    run(&s, "INSERT INTO cdf VALUES (2)").unwrap();
    assert_eq!(
        query(&s, "SELECT id FROM cdf ORDER BY id"),
        serde_json::json!([[1], [2]])
    );
}

#[test]
fn a_ctas_into_an_occupied_location_fails_as_delta_spark() {
    let oracle = oracle();
    let theirs = &oracle["ctas_existing_location"][0]["error"];
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE created (id BIGINT, p STRING) USING delta PARTITIONED BY (p) LOCATION '{path}'"),
    )
    .unwrap();
    let create = &oracle["create_new_location"][0]["commits"][0];
    let ours = last_commit(&dir);
    assert_eq!(
        commit_info(&ours)["operation"],
        create["commitInfo"]["operation"]
    );
    assert_eq!(count(&ours, "add"), 0);
    let e = run(
        &s,
        &format!(
            "CREATE TABLE ctas_x USING delta LOCATION '{path}' AS SELECT CAST(1 AS BIGINT) AS id, 'x' AS p"
        ),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class().name(),
        theirs["condition"].as_str().unwrap(),
        "{e}"
    );
    assert_eq!(e.sql_state(), theirs["sqlstate"].as_str());
    assert!(e.to_string().contains("`default`.`ctas_x`"), "{e}");
}

#[test]
fn a_new_table_round_trips() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE n (id BIGINT, s STRING, p INT) USING delta PARTITIONED BY (p) LOCATION '{path}'"),
    )
    .unwrap();
    assert_eq!(versions(&dir), 1);
    run(&s, "INSERT INTO n VALUES (1, 'a', 1), (2, NULL, NULL)").unwrap();
    assert_eq!(
        query(&s, "SELECT id, s, p FROM n ORDER BY id"),
        serde_json::json!([[1, "a", 1], [2, null, null]])
    );
    // The same table by path.
    assert_eq!(
        query(&s, &format!("SELECT count(*) FROM delta.`{path}`")),
        serde_json::json!([[2]])
    );
}

/// delta-spark runs REPLACE WHERE on a Delta table; the engine does not yet, so it refuses with an
/// engine class (never Spark's `UNSUPPORTED_FEATURE.TABLE_OPERATION`, which would claim Spark refuses).
#[test]
fn replace_where_into_a_delta_table_is_an_engine_refusal() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE rw (id BIGINT, v STRING) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    let e = run(
        &s,
        "INSERT INTO rw REPLACE WHERE id = 1 SELECT CAST(1 AS BIGINT), 'x'",
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
}

/// An `INSERT` whose rows read a file table (a frame analyzed afresh by each action) writes into
/// the Delta table it opened: the target is opened in the analysis that is planned. An append of
/// no rows commits nothing.
#[test]
fn an_insert_from_a_file_table_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("d").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(&s, "CREATE TABLE src (a INT) USING parquet").unwrap();
    run(&s, "INSERT INTO src VALUES (5), (6)").unwrap();
    run(
        &s,
        &format!("CREATE TABLE d (a INT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    run(&s, "INSERT INTO d SELECT a FROM src").unwrap();
    run(&s, "CREATE TABLE m USING delta AS SELECT 1 AS a").unwrap();
    run(&s, "INSERT INTO m SELECT a FROM src").unwrap();
    run(&s, "INSERT OVERWRITE TABLE d SELECT a + 1 FROM src").unwrap();
    // An append of no rows writes no version, as delta-spark 4.4.1 (an empty overwrite commits).
    let dir = tmp.path().join("d");
    let before = versions(&dir);
    run(&s, "INSERT INTO d SELECT a FROM src WHERE a > 100").unwrap();
    assert_eq!(versions(&dir), before);
    assert_eq!(
        query(&s, "SELECT a FROM d ORDER BY a"),
        serde_json::json!([[6], [7]])
    );
    assert_eq!(
        query(&s, "SELECT a FROM m ORDER BY a"),
        serde_json::json!([[1], [5], [6]])
    );
}

/// Writes of no rows, as delta-spark 4.4.1 records them (probe 2026-11-18, krishiv-internal
/// `ops/reports/2026-11-18-o2-empty-append.md`): an append (SQL, reading its own target, or a
/// DataFrame `save`) and a dynamic partition overwrite write no version; a static overwrite and
/// a `replaceWhere` commit one version that removes the files.
#[test]
fn empty_writes_commit_as_delta_spark() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("e");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE e (a INT, p STRING) USING delta PARTITIONED BY (p) LOCATION '{path}'"
        ),
    )
    .unwrap();
    run(&s, "INSERT INTO e VALUES (1, 'x')").unwrap();
    let base = versions(&dir);
    run(&s, "INSERT INTO e SELECT a, p FROM e WHERE a > 100").unwrap();
    assert_eq!(versions(&dir), base, "self-reading append");
    let empty = block_on(s.sql("SELECT 1 AS a, 'x' AS p WHERE false")).unwrap();
    block_on(empty.write().format("delta").mode("append").save(&path)).unwrap();
    assert_eq!(versions(&dir), base, "DataFrame append");
    run(&s, "SET spark.sql.sources.partitionOverwriteMode = dynamic").unwrap();
    run(
        &s,
        "INSERT OVERWRITE TABLE e SELECT a, p FROM e WHERE a > 100",
    )
    .unwrap();
    run(&s, "RESET spark.sql.sources.partitionOverwriteMode").unwrap();
    assert_eq!(versions(&dir), base, "dynamic overwrite");
    assert_eq!(query(&s, "SELECT a FROM e"), serde_json::json!([[1]]));
    block_on(
        empty
            .write()
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", "p = 'x'")
            .save(&path),
    )
    .unwrap();
    assert_eq!(versions(&dir), base + 1, "replaceWhere");
    assert_eq!(count(&last_commit(&dir), "remove"), 1);
    run(&s, "INSERT INTO e VALUES (2, 'y')").unwrap();
    run(
        &s,
        "INSERT OVERWRITE TABLE e SELECT a, p FROM e WHERE a > 100",
    )
    .unwrap();
    assert_eq!(versions(&dir), base + 3, "static overwrite");
    assert_eq!(count(&last_commit(&dir), "remove"), 1);
    assert_eq!(count(&last_commit(&dir), "add"), 0);
    assert_eq!(
        query(&s, "SELECT count(*) FROM e"),
        serde_json::json!([[0]])
    );
}

/// A `replaceWhere` is read under the session's parser options, as delta-spark parses it with
/// the session's parser: under `spark.sql.ansi.doubleQuotedIdentifiers`, `"p" = 'y'` names the
/// partition column (by default it would compare the string `p`).
#[test]
fn a_replace_where_reads_a_double_quoted_name_as_the_column_under_ansi_identifiers() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("q");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE q (a INT, p STRING) USING delta PARTITIONED BY (p) LOCATION '{path}'"
        ),
    )
    .unwrap();
    run(&s, "INSERT INTO q VALUES (1, 'x'), (2, 'y')").unwrap();
    run(&s, "SET spark.sql.ansi.doubleQuotedIdentifiers = true").unwrap();
    let new = block_on(s.sql("SELECT 3 AS a, 'y' AS p")).unwrap();
    block_on(
        new.write()
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", "\"p\" = 'y'")
            .save(&path),
    )
    .unwrap();
    assert_eq!(
        query(&s, "SELECT a, p FROM q ORDER BY a"),
        serde_json::json!([[1, "x"], [3, "y"]])
    );
}

/// A NULL into a `NOT NULL` column of a Delta table, through SQL and the DataFrame writer, at
/// the top level and in a nested struct field, fails as delta-spark does (`WRITE-EDGES.json`
/// `not_null`) and commits nothing.
#[test]
fn a_null_in_a_not_null_column_fails_as_delta_spark() {
    let oracle: Value =
        serde_json::from_slice(&std::fs::read(fixtures().join("WRITE-EDGES.json")).unwrap())
            .unwrap();
    let steps = oracle["not_null"].as_array().unwrap().clone();
    let theirs = |name: &str| {
        steps
            .iter()
            .find(|s| s["step"] == name)
            .unwrap_or_else(|| panic!("{name}"))["error"]
            .clone()
    };
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE nn (id BIGINT, a INT NOT NULL, s STRUCT<x: INT NOT NULL, y: INT>) \
             USING delta LOCATION '{path}'"
        ),
    )
    .unwrap();
    run(
        &s,
        "INSERT INTO nn VALUES (1, 1, named_struct('x', 1, 'y', 1))",
    )
    .unwrap();
    let check = |name: &str, e: KrishivError| {
        let t = theirs(name);
        assert_eq!(
            e.error_class().name(),
            t["condition"].as_str().unwrap(),
            "{name}: {e}"
        );
        assert_eq!(e.sql_state(), t["sqlstate"].as_str(), "{name}");
        assert!(
            e.to_string().contains(t["message"].as_str().unwrap()),
            "{name}: {e}"
        );
        assert_eq!(versions(&dir), 2, "{name}: nothing committed");
    };
    let df = |sql: &str| block_on(s.sql(sql)).unwrap();
    for (name, select) in [
        (
            "dataframe_null_top_level",
            "SELECT CAST(2 AS BIGINT) AS id, CAST(NULL AS INT) AS a, named_struct('x', 2, 'y', 2) AS s",
        ),
        (
            "dataframe_null_nested",
            "SELECT CAST(3 AS BIGINT) AS id, 3 AS a, named_struct('x', CAST(NULL AS INT), 'y', 3) AS s",
        ),
        (
            "dataframe_null_struct",
            "SELECT CAST(4 AS BIGINT) AS id, 4 AS a, CAST(NULL AS STRUCT<x: INT, y: INT>) AS s",
        ),
    ] {
        let e = block_on(
            df(select)
                .write()
                .format("delta")
                .mode("append")
                .save(&path),
        )
        .unwrap_err();
        check(name, e);
    }
    let e = run(
        &s,
        "INSERT INTO nn VALUES (5, NULL, named_struct('x', 5, 'y', 5))",
    )
    .unwrap_err();
    check("sql_null_top_level", e);
    assert_eq!(query(&s, "SELECT id FROM nn"), serde_json::json!([[1]]));
}

/// `maxRecordsPerFile` reaches the Delta writer from `df.write.format("delta")`: the files roll
/// over at it, on a new table and an existing one, `0` is no limit (`WRITE-EDGES.json`
/// `max_records`), and a value that is not a number is refused (delta-spark raises the JVM's
/// unclassed `NumberFormatException`; Krishiv names the option).
#[test]
fn max_records_per_file_reaches_the_writer() {
    let oracle: Value =
        serde_json::from_slice(&std::fs::read(fixtures().join("WRITE-EDGES.json")).unwrap())
            .unwrap();
    let steps = oracle["max_records"].as_array().unwrap().clone();
    let adds = |name: &str| {
        steps
            .iter()
            .find(|s| s["step"] == name)
            .unwrap_or_else(|| panic!("{name}"))["commits"][0]["adds"]
            .as_array()
            .unwrap()
            .len()
    };
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    let save = |value: &str, mode: &str| {
        block_on(
            block_on(s.sql(
                "SELECT CAST(id AS BIGINT) AS id FROM VALUES (0), (1), (2), (3), (4) AS v(id)",
            ))
            .unwrap()
            .write()
            .format("delta")
            .mode(mode)
            .option("maxRecordsPerFile", value)
            .save(&path),
        )
    };
    save("2", "errorifexists").unwrap();
    assert_eq!(count(&last_commit(&dir), "add"), adds("create_two"));
    save("1", "append").unwrap();
    assert_eq!(count(&last_commit(&dir), "add"), adds("append_one"));
    let before = versions(&dir);
    let e = save("abc", "append").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue,
        "{e}"
    );
    assert_eq!(versions(&dir), before);
    save("0", "append").unwrap();
    assert_eq!(count(&last_commit(&dir), "add"), adds("append_zero"));
    // A value below 0 is no limit too: delta-spark reads a long and limits only above 0.
    save("-1", "append").unwrap();
    assert_eq!(count(&last_commit(&dir), "add"), adds("append_negative"));
}

/// A write to an existing Delta catalog table takes `maxRecordsPerFile` from the writer, as
/// the path write does (`WRITE-EDGES.json` `max_records_table`): `insertInto` (append and
/// overwrite), `saveAsTable` append and `writeTo(..).append()`, and a value that is not a
/// number is refused there too.
#[test]
fn max_records_per_file_reaches_a_catalog_append() {
    let oracle: Value =
        serde_json::from_slice(&std::fs::read(fixtures().join("WRITE-EDGES.json")).unwrap())
            .unwrap();
    let steps = oracle["max_records_table"].as_array().unwrap().clone();
    let step = |name: &str| {
        steps
            .iter()
            .find(|s| s["step"] == name)
            .unwrap_or_else(|| panic!("{name}"))
            .clone()
    };
    let adds = |name: &str| step(name)["commits"][0]["adds"].as_array().unwrap().len();
    let rows_after = |name: &str| step(name)["rows"].as_array().unwrap().len();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE mr (id BIGINT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    let writer = |value: &str, mode: &str| {
        block_on(
            s.sql("SELECT CAST(id AS BIGINT) AS id FROM VALUES (0), (1), (2), (3), (4) AS v(id)"),
        )
        .unwrap()
        .write()
        .format("delta")
        .mode(mode)
        .option("maxRecordsPerFile", value)
    };
    let rows =
        || usize::try_from(query(&s, "SELECT count(*) FROM mr")[0][0].as_u64().unwrap()).unwrap();
    block_on(writer("1", "append").insert_into("mr")).unwrap();
    assert_eq!(count(&last_commit(&dir), "add"), adds("insert_into_one"));
    assert_eq!(rows(), rows_after("insert_into_one"));
    block_on(writer("1", "overwrite").insert_into("mr")).unwrap();
    assert_eq!(
        count(&last_commit(&dir), "add"),
        adds("insert_into_overwrite_one")
    );
    assert_eq!(rows(), rows_after("insert_into_overwrite_one"));
    let before = versions(&dir);
    let e = block_on(writer("abc", "append").insert_into("mr")).unwrap_err();
    assert!(step("insert_into_not_a_number")["error"].is_object());
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue,
        "{e}"
    );
    assert_eq!(versions(&dir), before);
    block_on(writer("1", "append").save_as_table("mr")).unwrap();
    assert_eq!(
        count(&last_commit(&dir), "add"),
        adds("save_as_table_append_one")
    );
    assert_eq!(rows(), rows_after("save_as_table_append_one"));
    block_on(
        block_on(
            s.sql("SELECT CAST(id AS BIGINT) AS id FROM VALUES (0), (1), (2), (3), (4) AS v(id)"),
        )
        .unwrap()
        .write_to_table("mr")
        .option("maxRecordsPerFile", "1")
        .append(),
    )
    .unwrap();
    assert_eq!(
        count(&last_commit(&dir), "add"),
        adds("save_as_table_append_one")
    );
    let e = block_on(writer("abc", "append").save_as_table("mr")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue,
        "{e}"
    );
    assert_eq!(rows(), 15);
}

/// `spark.sql.files.maxRecordsPerFile` limits the files of every Delta write
/// (`MAX-RECORDS-CONF.json`): CTAS, `INSERT`, `INSERT OVERWRITE`, `UPDATE`, `DELETE` and
/// `MERGE`; 0 and below are no limit, and a writer's own `maxRecordsPerFile` wins.
#[test]
fn max_records_per_file_setting_limits_every_delta_write() {
    const CONF: &str = "spark.sql.files.maxRecordsPerFile";
    let oracle: Value =
        serde_json::from_slice(&std::fs::read(fixtures().join("MAX-RECORDS-CONF.json")).unwrap())
            .unwrap();
    let added = |dir: &Path| {
        let mut records: Vec<u64> = last_commit(dir)
            .iter()
            .filter_map(|a| a["add"]["stats"].as_str())
            .map(|stats| {
                let stats: Value = serde_json::from_str(stats).unwrap();
                stats["numRecords"].as_u64().unwrap()
            })
            .collect();
        records.sort_unstable();
        Value::from(records)
    };
    let tmp = tempfile::tempdir().unwrap();
    // A session of its own per step, its rows in one partition as the oracle's were.
    let start = |name: &str, rows: Option<u64>| {
        let s = Session::builder()
            .config("spark.sql.shuffle.partitions", "1")
            .build()
            .unwrap();
        run(
            &s,
            "CREATE TEMPORARY VIEW src AS SELECT id FROM range(0, 10, 1, 1)",
        )
        .unwrap();
        let dir = tmp.path().join(name);
        if let Some(rows) = rows {
            let path = dir.to_string_lossy();
            run(
                &s,
                &format!("CREATE TABLE mrc (id BIGINT) USING delta LOCATION '{path}'"),
            )
            .unwrap();
            if rows > 0 {
                run(
                    &s,
                    &format!("INSERT INTO mrc SELECT id FROM src WHERE id < {rows}"),
                )
                .unwrap();
            }
        }
        (s, dir)
    };
    let steps = oracle["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 8);
    for step in steps {
        let name = step["step"].as_str().unwrap();
        let (s, dir) = start(name, step["rows"].as_u64());
        s.conf().set(CONF, step["conf"].as_str().unwrap()).unwrap();
        let sql = step["sql"]
            .as_str()
            .unwrap()
            .replace("{t}", "mrc")
            .replace("{path}", &dir.to_string_lossy());
        run(&s, &sql).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(added(&dir), step["added"], "{name}");
        let ids: Vec<Value> = query(&s, "SELECT id FROM mrc ORDER BY id")
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row[0].clone())
            .collect();
        assert_eq!(Value::from(ids), step["ids"], "{name}");
    }
    for (option, files) in oracle["append_option"].as_object().unwrap() {
        let (s, dir) = start(&format!("option-{option}"), Some(0));
        s.conf().set(CONF, "3").unwrap();
        block_on(
            block_on(s.sql("SELECT id FROM src"))
                .unwrap()
                .write()
                .format("delta")
                .mode("append")
                .option("maxRecordsPerFile", option)
                .save_as_table("mrc"),
        )
        .unwrap();
        assert_eq!(&added(&dir), files, "option {option}");
    }
}

/// E34: a retried `INSERT` under the same `krishiv.write.idempotencyKey` appends once (a `txn`
/// action in the first commit); the next key appends again.
#[test]
fn a_retried_insert_with_the_same_idempotency_key_appends_once() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("k");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE k (a INT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    s.conf()
        .set("krishiv.write.idempotencyKey", "job-1")
        .unwrap();
    run(&s, "INSERT INTO k VALUES (1), (2)").unwrap();
    let after_first = versions(&dir);
    run(&s, "INSERT INTO k VALUES (1), (2)").unwrap();
    assert_eq!(versions(&dir), after_first, "the retry committed nothing");
    assert_eq!(
        query(&s, "SELECT a FROM k ORDER BY a"),
        serde_json::json!([[1], [2]])
    );
    assert!(
        last_commit(&dir)
            .iter()
            .any(|a| a["txn"]["appId"] == "krishiv.idempotency:job-1")
    );
    s.conf()
        .set("krishiv.write.idempotencyKey", "job-2")
        .unwrap();
    run(&s, "INSERT INTO k VALUES (3)").unwrap();
    assert_eq!(
        query(&s, "SELECT a FROM k ORDER BY a"),
        serde_json::json!([[1], [2], [3]])
    );
}

/// E34: a retried `UPDATE` or `DELETE` under the same `krishiv.write.idempotencyKey` changes the
/// table once, even when the statement is not idempotent (`a = a + 1`); a new key applies again.
#[test]
fn a_retried_update_and_delete_with_the_same_idempotency_key_apply_once() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("k");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE k (a INT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    run(&s, "INSERT INTO k VALUES (1), (2), (3)").unwrap();
    s.conf()
        .set("krishiv.write.idempotencyKey", "upd-1")
        .unwrap();
    run(&s, "UPDATE k SET a = a + 10").unwrap();
    let after_first = versions(&dir);
    run(&s, "UPDATE k SET a = a + 10").unwrap();
    assert_eq!(versions(&dir), after_first, "the retry committed nothing");
    assert_eq!(
        query(&s, "SELECT a FROM k ORDER BY a"),
        serde_json::json!([[11], [12], [13]])
    );
    assert!(
        last_commit(&dir)
            .iter()
            .any(|a| a["txn"]["appId"] == "krishiv.idempotency:upd-1")
    );
    s.conf()
        .set("krishiv.write.idempotencyKey", "del-1")
        .unwrap();
    assert_eq!(
        query(&s, "DELETE FROM k WHERE a = 11"),
        serde_json::json!([[1]])
    );
    let after_delete = versions(&dir);
    // The retry changed nothing: its result row claims no rows (not the scan's count of 1).
    assert_eq!(
        query(&s, "DELETE FROM k WHERE a = 12"),
        serde_json::json!([[0]])
    );
    assert_eq!(versions(&dir), after_delete, "the retried key is a no-op");
    assert_eq!(
        query(&s, "SELECT a FROM k ORDER BY a"),
        serde_json::json!([[12], [13]])
    );
}

/// E34: a retried `MERGE` under the same key commits once and reports zero rows. The source has two
/// rows for key 2, both inserted by the first run: run again without the key, both match one
/// another's rows and the statement fails, so the retry must stop before it joins.
#[test]
fn a_retried_merge_with_the_same_idempotency_key_applies_once() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("k");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE k (id INT, v INT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    run(&s, "INSERT INTO k VALUES (1, 10)").unwrap();
    let merge = "MERGE INTO k t \
                 USING (SELECT * FROM VALUES (1, 1), (2, 5), (2, 6) AS s(id, v)) src ON t.id = src.id \
                 WHEN MATCHED THEN UPDATE SET v = t.v + src.v \
                 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)";
    let all = "SELECT id, v FROM k ORDER BY id, v";
    s.conf()
        .set("krishiv.write.idempotencyKey", "merge-1")
        .unwrap();
    // num_affected_rows, num_updated_rows, num_deleted_rows, num_inserted_rows
    assert_eq!(query(&s, merge), serde_json::json!([[3, 1, 0, 2]]));
    assert!(
        last_commit(&dir)
            .iter()
            .any(|a| a["txn"]["appId"] == "krishiv.idempotency:merge-1")
    );
    let after_first = versions(&dir);
    let merged = serde_json::json!([[1, 11], [2, 5], [2, 6]]);
    assert_eq!(query(&s, all), merged);

    assert_eq!(query(&s, merge), serde_json::json!([[0, 0, 0, 0]]));
    assert_eq!(versions(&dir), after_first, "the retry committed nothing");
    assert_eq!(query(&s, all), merged);

    // Without the key the same statement fails: the lookup is what makes the retry succeed.
    s.conf().unset("krishiv.write.idempotencyKey").unwrap();
    let e = run(&s, merge).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE",
        "{e}"
    );

    // A new key applies again.
    s.conf()
        .set("krishiv.write.idempotencyKey", "merge-2")
        .unwrap();
    run(
        &s,
        "MERGE INTO k t USING (SELECT * FROM VALUES (1, 1) AS s(id, v)) src ON t.id = src.id \
         WHEN MATCHED THEN UPDATE SET v = t.v + src.v",
    )
    .unwrap();
    assert_eq!(query(&s, all), serde_json::json!([[1, 12], [2, 5], [2, 6]]));
}

/// E34: a keyed `save` whose key the table records succeeds under `errorifexists` and `overwrite`
/// and writes nothing (as a directory write does); without the key the path still exists.
#[test]
fn a_keyed_save_retry_succeeds_under_errorifexists_and_overwrite() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("k");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    let mut after_first = 0;
    for mode in ["errorifexists", "errorifexists", "overwrite"] {
        block_on(
            block_on(s.sql("SELECT CAST(1 AS INT) AS a UNION ALL SELECT 2"))
                .unwrap()
                .write()
                .format("delta")
                .mode(mode)
                .option("krishiv.write.idempotencyKey", "job-1")
                .save(&path),
        )
        .unwrap();
        if after_first == 0 {
            after_first = versions(&dir);
        }
        assert_eq!(versions(&dir), after_first, "{mode} committed again");
    }
    let e = block_on(
        block_on(s.sql("SELECT 1 AS a"))
            .unwrap()
            .write()
            .format("delta")
            .mode("errorifexists")
            .save(&path),
    )
    .unwrap_err();
    assert!(
        e.message().contains(&path) || e.message().contains("exists"),
        "{e}"
    );
}

/// E34: `saveAsTable` that creates a Delta table records its explicit key in version 0, so the same
/// append retried writes nothing; the key is not kept in the table's options.
#[test]
fn a_keyed_save_as_table_creation_is_retried_once() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    for _ in 0..2 {
        block_on(
            block_on(s.sql("SELECT CAST(1 AS INT) AS a"))
                .unwrap()
                .write()
                .format("delta")
                .mode("append")
                .option("krishiv.write.idempotencyKey", "job-1")
                .option("path", tmp.path().join("t").to_string_lossy().as_ref())
                .save_as_table("keyed_t"),
        )
        .unwrap();
    }
    assert_eq!(query(&s, "SELECT a FROM keyed_t"), serde_json::json!([[1]]));
    // The key is not kept in the table's options: a later append without a key writes.
    block_on(
        block_on(s.sql("SELECT CAST(2 AS INT) AS a"))
            .unwrap()
            .write()
            .format("delta")
            .mode("append")
            .save_as_table("keyed_t"),
    )
    .unwrap();
    assert_eq!(
        query(&s, "SELECT a FROM keyed_t ORDER BY a"),
        serde_json::json!([[1], [2]])
    );
}

/// The `path` a table was created with names it again; another `path` is another table's.
#[test]
fn a_second_save_as_table_with_the_same_path_appends() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let append = |value: i32, dir: &str| {
        block_on(
            block_on(s.sql(&format!("SELECT CAST({value} AS INT) AS a")))
                .unwrap()
                .write()
                .format("delta")
                .mode("append")
                .option("path", tmp.path().join(dir).to_string_lossy().as_ref())
                .save_as_table("pathed_t"),
        )
    };
    append(1, "t").unwrap();
    append(2, "t").unwrap();
    let rows = || query(&s, "SELECT a FROM pathed_t ORDER BY a");
    assert_eq!(rows(), serde_json::json!([[1], [2]]));
    let e = append(3, "other").unwrap_err();
    assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_1160");
    assert_eq!(rows(), serde_json::json!([[1], [2]]));
}

#[test]
fn a_bucketed_save_as_table_of_delta_is_refused_before_the_table_exists() {
    let s = Session::new().unwrap();
    let e = block_on(
        block_on(s.sql("SELECT CAST(1 AS BIGINT) AS id"))
            .unwrap()
            .write()
            .format("delta")
            .bucket_by(4, ["id"])
            .save_as_table("bt"),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(
        block_on(s.sql("SELECT * FROM bt")).is_err(),
        "no table was registered"
    );
}

/// `insertInto` overwrite of a partitioned Delta catalog table ignores a
/// `partitionOverwriteMode` writer option: the session configuration alone makes it dynamic,
/// as in delta-spark (`WRITE-EDGES.json` `insert_into_overwrite_mode`).
#[test]
fn insert_into_overwrite_mode_follows_the_session_config_only() {
    let oracle: Value =
        serde_json::from_slice(&std::fs::read(fixtures().join("WRITE-EDGES.json")).unwrap())
            .unwrap();
    let steps = oracle["insert_into_overwrite_mode"]
        .as_array()
        .unwrap()
        .clone();
    let rows_after = |name: &str| {
        let step = steps
            .iter()
            .find(|s| s["step"] == name)
            .unwrap_or_else(|| panic!("{name}"));
        assert!(step["error"].is_null(), "{name}");
        step["rows"].clone()
    };
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE iom (id BIGINT, p STRING) USING delta PARTITIONED BY (p) \
             LOCATION '{path}'"
        ),
    )
    .unwrap();
    run(&s, "INSERT INTO iom VALUES (1, 'a'), (2, 'b')").unwrap();
    let overwrite = |id: i64, option: &str| {
        let df = block_on(s.sql(&format!("SELECT CAST({id} AS BIGINT) AS id, 'a' AS p"))).unwrap();
        block_on(
            df.write()
                .mode("overwrite")
                .option("partitionOverwriteMode", option)
                .insert_into("iom"),
        )
        .unwrap();
    };
    let rows = || query(&s, "SELECT id, p FROM iom ORDER BY id");
    overwrite(3, "dynamic");
    assert_eq!(rows(), rows_after("option_dynamic_conf_unset"));
    run(&s, "INSERT INTO iom VALUES (4, 'b')").unwrap();
    assert_eq!(rows(), rows_after("insert_b"));
    run(&s, "SET spark.sql.sources.partitionOverwriteMode = dynamic").unwrap();
    overwrite(5, "static");
    run(&s, "RESET spark.sql.sources.partitionOverwriteMode").unwrap();
    assert_eq!(rows(), rows_after("option_static_conf_dynamic"));
}

/// A table root reached through a symlinked directory (macOS `/var` -> `/private/var`) writes and
/// reads: every location is compared in one form.
#[cfg(unix)]
#[test]
fn a_new_table_under_a_symlinked_directory_round_trips() {
    let tmp = tempfile::tempdir().unwrap();
    let real = tmp.path().join("real");
    std::fs::create_dir(&real).unwrap();
    let link = tmp.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let path = link.join("delta-table").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE n (id BIGINT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    run(&s, "INSERT INTO n VALUES (1), (2)").unwrap();
    assert_eq!(
        query(&s, &format!("SELECT count(*) FROM delta.`{path}`")),
        serde_json::json!([[2]])
    );
    run(&s, "INSERT INTO n VALUES (3)").unwrap();
    assert_eq!(
        query(&s, "SELECT count(*) FROM n"),
        serde_json::json!([[3]])
    );
}

/// A Parquet directory written and read through a symlinked directory.
#[cfg(unix)]
#[test]
fn a_parquet_write_under_a_symlinked_directory_round_trips() {
    let tmp = tempfile::tempdir().unwrap();
    let real = tmp.path().join("real");
    std::fs::create_dir(&real).unwrap();
    let link = tmp.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let path = link.join("out").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{path}' USING parquet SELECT 1 AS id UNION ALL SELECT 2"
        ),
    )
    .unwrap();
    assert_eq!(
        query(&s, &format!("SELECT count(*) FROM parquet.`{path}`")),
        serde_json::json!([[2]])
    );
}

/// `writeTo(..).replace()` and `createOrReplace()` replace a Delta table in place as `REPLACE TABLE
/// AS SELECT` does (one commit each, the location kept); a missing table is `TABLE_OR_VIEW_NOT_FOUND`
/// for `replace` and created by `createOrReplace`; any other provider stays refused.
#[test]
fn write_to_replaces_a_delta_table_in_place() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("w");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE w USING delta LOCATION '{path}' AS SELECT CAST(1 AS BIGINT) AS id"),
    )
    .unwrap();
    let frame = |sql: &str| block_on(s.sql(sql)).unwrap();
    block_on(
        frame("SELECT CAST(2 AS BIGINT) AS id")
            .write_to_table("w")
            .using("delta")
            .replace(),
    )
    .unwrap();
    assert_eq!(query(&s, "SELECT id FROM w"), serde_json::json!([[2]]));
    let info = commit_info(&last_commit(&dir));
    assert_eq!(info["operation"], "REPLACE TABLE AS SELECT");
    assert_eq!(info["readVersion"], 0);
    // delta-spark writes `isBlindAppend: false`; the kernel leaves it out when false (a recorded difference).
    assert_ne!(info["isBlindAppend"], true);
    block_on(
        frame("SELECT 'y' AS name")
            .write_to_table("w")
            .using("delta")
            .create_or_replace(),
    )
    .unwrap();
    assert_eq!(query(&s, "SELECT name FROM w"), serde_json::json!([["y"]]));
    assert_eq!(versions(&dir), 3);
    let info = commit_info(&last_commit(&dir));
    assert_eq!(info["operation"], "CREATE OR REPLACE TABLE AS SELECT");
    assert_eq!(info["readVersion"], 1);
    // The table's own location as a `path` option is no mismatch.
    block_on(
        frame("SELECT 'z' AS name")
            .write_to_table("w")
            .using("delta")
            .option("path", &path)
            .replace(),
    )
    .unwrap();
    assert_eq!(versions(&dir), 4);
    let other = tmp.path().join("elsewhere").to_string_lossy().into_owned();
    let e = block_on(
        frame("SELECT 1 AS id")
            .write_to_table("w")
            .using("delta")
            .option("path", &other)
            .replace(),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaTableLocationMismatch,
        "{e}"
    );
    assert_eq!(
        params(&e)["existingTableLocation"],
        format!("`file:{path}`")
    );
    assert_eq!(params(&e)["tableLocation"], format!("`file:{other}`"));
    assert_eq!(versions(&dir), 4);
    let e = block_on(
        frame("SELECT 1 AS id")
            .write_to_table("missing")
            .using("delta")
            .replace(),
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    assert_eq!(params(&e)["relationName"], "`default`.`missing`");
    assert_eq!(params(&e)["searchPath"], "[`spark_catalog`.`default`]");
    block_on(
        frame("SELECT CAST(7 AS BIGINT) AS id")
            .write_to_table("fresh")
            .using("delta")
            .create_or_replace(),
    )
    .unwrap();
    assert_eq!(query(&s, "SELECT id FROM fresh"), serde_json::json!([[7]]));
    let e = block_on(
        frame("SELECT 1 AS id")
            .write_to_table("w")
            .using("parquet")
            .replace(),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
}

/// `CLUSTER BY` in `CREATE TABLE` and CTAS: Spark's analyzer matches the names, case-sensitively
/// whatever `spark.sql.caseSensitive` says (probed on Spark 4.2.0 + delta-spark 4.4.1).
#[test]
fn create_cluster_by_checks_its_columns() {
    let s = Session::new().unwrap();
    for sql in [
        "CREATE TABLE c (x INT, y INT) USING delta CLUSTER BY (x, x)",
        "CREATE TABLE c USING delta CLUSTER BY (x, x) AS SELECT 1 AS x",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "DELTA_DUPLICATE_COLUMNS_FOUND.CLUSTER_BY",
            "{sql}: {e}"
        );
        assert!(e.to_string().contains("`x`"), "{sql}: {e}");
    }
    for (sql, column) in [
        (
            "CREATE TABLE c (x INT, y INT) USING delta CLUSTER BY (X)",
            "`X`",
        ),
        (
            "CREATE TABLE c (Xy INT) USING delta CLUSTER BY (xy)",
            "`xy`",
        ),
        (
            "CREATE TABLE c USING delta CLUSTER BY (ID) AS SELECT 1 AS id",
            "`ID`",
        ),
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "UNSUPPORTED_FEATURE.PARTITION_WITH_NESTED_COLUMN_IS_UNSUPPORTED",
            "{sql}: {e}"
        );
        assert_eq!(params(&e)["cols"], column, "{sql}");
    }
    run(&s, "CREATE TABLE c (Xy INT) USING delta CLUSTER BY (Xy)").unwrap();
}

/// The clustering columns the last commit under `dir` stores.
fn clustering_domain(dir: &Path) -> Value {
    let actions = last_commit(dir);
    let domain = actions
        .iter()
        .find_map(|a| a.get("domainMetadata"))
        .unwrap();
    assert_eq!(domain["domain"], "delta.clustering");
    serde_json::from_str::<Value>(domain["configuration"].as_str().unwrap()).unwrap()
        ["clusteringColumns"]
        .clone()
}

/// `ALTER TABLE .. CLUSTER BY` resolves its names with the session's case rule and stores the
/// schema's spelling.
#[test]
fn alter_cluster_by_stores_the_schema_spelling() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE c (x INT, y INT) USING delta CLUSTER BY (x) LOCATION '{path}'"),
    )
    .unwrap();
    assert_eq!(clustering_domain(&dir), serde_json::json!([["x"]]));
    run(&s, "ALTER TABLE c CLUSTER BY (Y)").unwrap();
    assert_eq!(clustering_domain(&dir), serde_json::json!([["y"]]));
    let e = run(&s, "ALTER TABLE c CLUSTER BY (y, Y)").unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "DELTA_DUPLICATE_COLUMNS_FOUND.CLUSTER_BY",
        "{e}"
    );
    assert_eq!(versions(&dir), 2);
}

/// `CREATE TABLE .. LOCATION` over a clustered table: with a schema the clustering must match.
#[test]
fn create_over_a_clustered_table_compares_the_clustering() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    let create = |name: &str, middle: &str| {
        run(
            &s,
            &format!("CREATE TABLE {name} {middle} LOCATION '{path}'"),
        )
    };
    create("first", "(x INT, y INT) USING delta CLUSTER BY (x)").unwrap();
    create("same", "(x INT, y INT) USING delta CLUSTER BY (x)").unwrap();
    create("bare", "USING delta").unwrap();
    for (name, middle, specified) in [
        ("other", "(x INT, y INT) USING delta CLUSTER BY (y)", "y"),
        ("none", "(x INT, y INT) USING delta", ""),
    ] {
        let e = create(name, middle).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "DELTA_CREATE_TABLE_WITH_DIFFERENT_CLUSTERING",
            "{middle}: {e}"
        );
        assert_eq!(params(&e)["specifiedColumns"], specified, "{middle}");
        assert_eq!(params(&e)["existingColumns"], "x", "{middle}");
    }
    // Krishiv's own refusal: not probed against delta-spark.
    let e = create("late", "USING delta CLUSTER BY (x)").unwrap_err();
    assert!(e.to_string().contains("CLUSTER BY without columns"), "{e}");
    assert_eq!(versions(&dir), 1);
}

/// `CREATE TABLE delta.`path`` keeps its clustering too.
#[test]
fn a_path_table_is_created_clustered() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE delta.`{}` (x INT, y INT) USING delta CLUSTER BY (y, x)",
            dir.display()
        ),
    )
    .unwrap();
    assert_eq!(clustering_domain(&dir), serde_json::json!([["y"], ["x"]]));
}

/// `writeTo(..).clusterBy(..)` on Delta is refused, as delta-spark refuses it.
#[test]
fn writer_v2_cluster_by_is_refused_on_delta() {
    let s = Session::new().unwrap();
    let frame = || block_on(s.sql("SELECT 1 AS id, 2 AS p")).unwrap();
    let e = block_on(
        frame()
            .write_to_table("u")
            .using("delta")
            .cluster_by(["id"])
            .create(),
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DeltaOperationNotAllowed, "{e}");
    run(&s, "CREATE TABLE u (id INT, p INT) USING delta").unwrap();
    let e = block_on(
        frame()
            .write_to_table("u")
            .partitioned_by(["p"])
            .cluster_by(["id"])
            .append(),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::SpecifyClusterByWithPartitionedByIsNotAllowed,
        "{e}"
    );
}

/// Makes a Delta table of one row at `dir`, whose only commit is version 0.
fn made_at(s: &Session, dir: &Path, value: i64) {
    run(
        s,
        &format!(
            "CREATE TABLE made USING delta LOCATION '{}' AS SELECT CAST({value} AS BIGINT) AS id",
            dir.display()
        ),
    )
    .unwrap();
    run(s, "DROP TABLE made").unwrap();
    assert_eq!(versions(dir), 1, "the CTAS is one commit");
}

/// A table dropped, deleted and created again under the same name at the same path holds other
/// rows: the result cache does not answer with the old table's. (A Delta table and a path read
/// are never cached, so the table here is a permanent Parquet one.)
#[test]
fn a_recreated_table_is_not_answered_from_the_result_cache() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("again");
    let s = Session::new().unwrap();
    s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
    let create = |value: i64| {
        run(
            &s,
            &format!(
                "CREATE TABLE again USING parquet LOCATION '{}' AS \
                 SELECT CAST({value} AS BIGINT) AS id",
                dir.display()
            ),
        )
        .unwrap();
    };
    let sql = "SELECT id FROM again";
    create(1);
    assert_eq!(query(&s, sql), serde_json::json!([[1]]));
    // The first run filled the cache: without a hit here the test would prove nothing.
    let explain = query(&s, &format!("EXPLAIN {sql}")).to_string();
    let verdict = explain.split("== Result Cache ==").nth(1).unwrap_or("");
    let verdict = verdict.split("\\n").nth(1).unwrap_or("").trim();
    assert!(verdict.starts_with("hit"), "{explain}");
    run(&s, "DROP TABLE again").unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    create(2);
    assert_eq!(query(&s, sql), serde_json::json!([[2]]));
}

/// As above for a cached frame's rows: a query of the new table does not read them.
#[test]
fn a_recreated_table_at_the_same_version_is_not_answered_from_a_cached_frame() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("again");
    let s = Session::new().unwrap();
    s.conf()
        .set("krishiv.resultCache.enabled", "false")
        .unwrap();
    let sql = format!("SELECT id FROM delta.`{}`", dir.display());
    made_at(&s, &dir, 1);
    let cached = block_on(s.sql(&sql)).unwrap().cache();
    assert_eq!(
        rows_of(&block_on(cached.collect()).unwrap()),
        serde_json::json!([[1]])
    );
    std::fs::remove_dir_all(&dir).unwrap();
    made_at(&s, &dir, 2);
    assert_eq!(query(&s, &sql), serde_json::json!([[2]]));
}

/// The version and identity one scan carries.
#[cfg(feature = "unstable-ir")]
type ScanState = (
    Option<krishiv_plan::TableVersion>,
    Option<std::sync::Arc<krishiv_plan::TableIdentity>>,
);

/// The state of every scan of `sql`, as analyzed.
#[cfg(feature = "unstable-ir")]
fn scan_states(s: &Session, sql: &str) -> Vec<ScanState> {
    let analyzed = block_on(block_on(s.sql(sql)).unwrap().analyzed()).unwrap();
    let mut out = Vec::new();
    let mut left = vec![analyzed.plan.root()];
    while let Some(plan) = left.pop() {
        if let krishiv_plan::PlanNode::Scan(scan) = &plan.node {
            out.push((scan.version, scan.identity.clone()));
        }
        plan.for_each_child(&mut |child| left.push(child));
    }
    out
}

/// The `metaData.id` the table's first commit wrote.
#[cfg(feature = "unstable-ir")]
fn metadata_id(dir: &Path) -> String {
    std::fs::read_to_string(dir.join("_delta_log/00000000000000000000.json"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find_map(|a| Some(a.get("metaData")?["id"].as_str()?.to_owned()))
        .unwrap()
}

/// A read by path carries the version it reads and the table's own id, on both sides of a
/// self-join; a new commit moves the version and keeps the id.
#[cfg(feature = "unstable-ir")]
#[test]
fn a_path_read_names_the_version_and_the_table_it_reads() {
    use krishiv_plan::{TableFormatIdentity, TableStorage, TableVersion};

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = Session::new().unwrap();
    made_at(&s, &dir, 1);
    let table = format!("delta.`{}`", dir.display());
    let join = format!("SELECT a.id FROM {table} a JOIN {table} b ON a.id = b.id");
    let states = scan_states(&s, &join);
    assert_eq!(states.len(), 2);
    assert_eq!(states[0], states[1], "both sides read one state");
    assert_eq!(states[0].0, Some(TableVersion(0)));
    let identity = states[0].1.as_ref().unwrap();
    assert_eq!(identity.storage, TableStorage::Node);
    let TableFormatIdentity::Delta {
        metadata_id: id, ..
    } = &identity.format
    else {
        panic!("not a Delta identity: {identity:?}");
    };
    assert_eq!(*id, metadata_id(&dir));

    run(&s, &format!("INSERT INTO {table} VALUES (2)")).unwrap();
    let after = scan_states(&s, &format!("SELECT id FROM {table}"));
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].0, Some(TableVersion(1)));
    assert_eq!(
        after[0].1, states[0].1,
        "a commit does not make another table"
    );
}

/// Appends to an existing table plan with its version and identity, and that plan survives the
/// wire format.
#[test]
fn an_append_to_an_existing_table_runs_through_the_wire_format() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = Session::new().unwrap();
    made_at(&s, &dir, 1);
    s.conf()
        .set("krishiv.exec.debug.planRoundTrip", "true")
        .unwrap();
    let table = format!("delta.`{}`", dir.display());
    let path = dir.display().to_string();
    let frame = block_on(s.sql(&format!("SELECT id + 1 AS id FROM {table}"))).unwrap();
    block_on(frame.write().format("delta").mode("append").save(&path)).unwrap();
    assert_eq!(versions(&dir), 2);
    assert_eq!(
        query(&s, &format!("SELECT id FROM {table} ORDER BY id")),
        serde_json::json!([[1], [2]])
    );
}

/// `writeTo(..).overwritePartitions()` against `OVERWRITE-PARTITIONS.json`
/// (`gen_overwrite_partitions.py`).
#[test]
fn overwrite_partitions_matches_oracle() {
    let oracle: Value = serde_json::from_slice(
        &std::fs::read(fixtures().join("OVERWRITE-PARTITIONS.json")).unwrap(),
    )
    .unwrap();
    let sorted = |rows: &Value| {
        let mut r: Vec<String> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(Value::to_string)
            .collect();
        r.sort();
        r
    };
    let s = Session::new().unwrap();
    let cases = [
        ("partitioned", true, "SELECT 10 AS id, 'a' AS p"),
        (
            "partitioned_null_partition",
            true,
            "SELECT 30 AS id, CAST(NULL AS STRING) AS p",
        ),
        (
            "partitioned_new_partition",
            true,
            "SELECT 40 AS id, 'z' AS p",
        ),
        (
            "partitioned_empty",
            true,
            "SELECT 10 AS id, 'a' AS p WHERE false",
        ),
        ("unpartitioned", false, "SELECT 10 AS id, 'a' AS p"),
        (
            "unpartitioned_empty",
            false,
            "SELECT 10 AS id, 'a' AS p WHERE false",
        ),
        ("reordered_columns", true, "SELECT 'a' AS p, 10 AS id"),
        ("conf_static", true, "SELECT 10 AS id, 'a' AS p"),
        ("extra_column", true, "SELECT 10 AS id, 'a' AS p, 1 AS x"),
        ("missing_column", true, "SELECT 'a' AS p"),
        ("no_partition_column", true, "SELECT 10 AS id"),
    ];
    for (name, partitioned, frame) in cases {
        let layout = if partitioned {
            "PARTITIONED BY (p)"
        } else {
            ""
        };
        run(&s, "DROP TABLE IF EXISTS t").unwrap();
        run(
            &s,
            &format!("CREATE TABLE t (id INT, p STRING) USING delta {layout}"),
        )
        .unwrap();
        run(&s, "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, NULL)").unwrap();
        let mode = if name == "conf_static" {
            "STATIC"
        } else {
            "DYNAMIC"
        };
        run(
            &s,
            &format!("SET spark.sql.sources.partitionOverwriteMode = {mode}"),
        )
        .unwrap();
        let df = block_on(s.sql(frame)).unwrap();
        let got = block_on(df.write_to_table("t").overwrite_partitions());
        let want = &oracle[format!("delta.{name}")];
        match want["error"]["condition"].as_str() {
            Some(condition) => {
                let e = got.expect_err(name);
                assert_eq!(e.error_class().name(), condition, "{name}: {e}");
            }
            None => got.unwrap_or_else(|e| panic!("{name}: {e}")),
        }
        assert_eq!(
            sorted(&query(&s, "SELECT id, p FROM t")),
            sorted(&want["rows"]),
            "{name}"
        );
    }
    // A data column the frame lacks is written as NULL, and the writer option does not turn the
    // dynamic overwrite into a static one.
    let df = block_on(s.sql("SELECT 10 AS id, 'a' AS p")).unwrap();
    run(&s, "DROP TABLE IF EXISTS t").unwrap();
    run(
        &s,
        "CREATE TABLE t (id INT, x INT, p STRING) USING delta PARTITIONED BY (p)",
    )
    .unwrap();
    block_on(df.write_to_table("t").overwrite_partitions()).unwrap();
    assert_eq!(
        sorted(&query(&s, "SELECT id, x, p FROM t")),
        sorted(&oracle["delta.missing_data_column"]["rows"])
    );
    run(&s, "DROP TABLE IF EXISTS t").unwrap();
    run(
        &s,
        "CREATE TABLE t (id INT, p STRING) USING delta PARTITIONED BY (p)",
    )
    .unwrap();
    run(&s, "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, NULL)").unwrap();
    block_on(
        df.write_to_table("t")
            .option("partitionOverwriteMode", "static")
            .overwrite_partitions(),
    )
    .unwrap();
    assert_eq!(
        sorted(&query(&s, "SELECT id, p FROM t")),
        sorted(&oracle["delta.option_static"]["rows"])
    );
    run(
        &s,
        "CREATE OR REPLACE TEMP VIEW tv AS SELECT 1 AS id, 'a' AS p",
    )
    .unwrap();
    // Both v2 writes refuse a temporary view alike (4.2.0).
    for e in [
        block_on(df.write_to_table("tv").overwrite_partitions()).unwrap_err(),
        block_on(df.write_to_table("tv").append()).unwrap_err(),
    ] {
        assert_eq!(
            e.error_class().name(),
            oracle["temp_view"]["error"]["condition"].as_str().unwrap(),
            "{e}"
        );
        assert_eq!(
            e.to_string(),
            oracle["temp_view"]["error"]["message"].as_str().unwrap()
        );
    }
    run(
        &s,
        "CREATE OR REPLACE GLOBAL TEMP VIEW gv AS SELECT 1 AS id, 'a' AS p",
    )
    .unwrap();
    let e = block_on(df.write_to_table("global_temp.gv").overwrite_partitions()).unwrap_err();
    assert_eq!(
        e.to_string(),
        "[VIEW_WRITE_NOT_ALLOWED] Cannot write into view global_temp.gv, please write into a table \
         instead. SQLSTATE: 42809"
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bypath").display().to_string();
    run(
        &s,
        &format!("CREATE TABLE bypath (id INT, p STRING) USING delta PARTITIONED BY (p) LOCATION '{path}'"),
    )
    .unwrap();
    run(&s, "INSERT INTO bypath VALUES (1, 'a'), (2, 'b')").unwrap();
    block_on(
        df.write_to_table(&format!("delta.`{path}`"))
            .overwrite_partitions(),
    )
    .unwrap();
    assert_eq!(
        sorted(&query(&s, "SELECT id, p FROM bypath")),
        sorted(&oracle["delta.by_path"]["rows"])
    );
    let e = block_on(df.write_to_table("nope").overwrite_partitions()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    run(
        &s,
        "CREATE TABLE plain (id INT, p STRING) USING parquet PARTITIONED BY (p)",
    )
    .unwrap();
    let e = block_on(df.write_to_table("plain").overwrite_partitions()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp1012, "{e}");
}
