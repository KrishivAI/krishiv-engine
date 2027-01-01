// SPDX-License-Identifier: Apache-2.0
//! Hudi tables through the session (feature `hudi`), against Spark 4.1.0 with Hudi 1.2.1
//! (`tests/fixtures/hudi-1.2.1/`, see its README): the merge rules of merge-on-read tables, and snapshot,
//! read-optimized, time travel and incremental reads of tables with every key generator.
#![cfg(test)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::functions::expr;
use krishiv_session::{DataFrame, Session};
use serde_json::Value;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/hudi-1.2.1")
}

fn json(name: &str) -> BTreeMap<String, Value> {
    serde_json::from_slice(&std::fs::read(fixtures().join(name)).unwrap()).unwrap()
}

/// The tables of an archive, unpacked.
fn unpack(name: &str) -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    let file = std::fs::File::open(fixtures().join(name)).unwrap();
    zip::ZipArchive::new(file)
        .unwrap()
        .extract(tmp.path())
        .unwrap();
    tmp
}

fn session() -> Session {
    let s = Session::builder().build().unwrap();
    block_on(async {
        s.sql("SET spark.sql.session.timeZone=UTC")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
    });
    s
}

/// The rows of `path` as `DataFrame.toJSON` gives them, sorted, or those of `columns` as one array each.
fn read(
    s: &Session,
    path: &Path,
    options: &[(&str, &str)],
    columns: Option<&str>,
) -> Result<Vec<String>, KrishivError> {
    let mut reader = s.read().format("hudi");
    for (k, v) in options {
        reader = reader.option(k, v);
    }
    rows(&reader.load([path.to_string_lossy()]), columns)
}

/// The rows of `df`, as [`read`] gives them.
#[expect(
    clippy::unwrap_in_result,
    reason = "a test helper: a failed cast is a test failure"
)]
fn rows(df: &DataFrame, columns: Option<&str>) -> Result<Vec<String>, KrishivError> {
    let row = match columns {
        None => "to_json(struct(*))".to_owned(),
        Some(c) => format!("to_json(struct({c}), map('ignoreNullFields', 'false'))"),
    };
    let batches = block_on(df.select_expr([row.as_str()])?.collect())?;
    let mut rows = Vec::new();
    for b in &batches {
        let column = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
        rows.extend(
            column
                .as_string::<i32>()
                .iter()
                .map(|v| v.unwrap().to_owned()),
        );
    }
    rows.sort();
    Ok(rows)
}

/// Every table of the merge rules (ADR 0079, decision 7): the rows Spark returns, and an error where Spark
/// fails.
#[test]
fn merge_on_read_tables_give_the_rows_spark_gives() {
    let tables = unpack("rules.zip");
    let s = session();
    let mut wrong = Vec::new();
    let expected = json("RULES.json");
    assert_eq!(expected.len(), 119);
    for (name, spark) in &expected {
        let got = read(&s, &tables.path().join(name), &[], Some("id, val, ts"));
        match (spark.as_array(), got) {
            (Some(rows), Ok(got)) => {
                let mut want: Vec<String> = rows
                    .iter()
                    .map(|r| format!(r#"{{"id":{},"val":{},"ts":{}}}"#, r[0], r[1], r[2]))
                    .collect();
                want.sort();
                if want != got {
                    wrong.push(format!("{name}: Spark {want:?}, here {got:?}"));
                }
            }
            (None, Err(e)) if e.error_class() == ErrorClass::KrishivUnsupportedFeature => {}
            (Some(_), Err(e)) => wrong.push(format!("{name}: {e}")),
            (None, got) => wrong.push(format!("{name}: Spark fails, here {got:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

/// What Spark reads and this build refuses by name, by table.
fn refused(table: &str) -> bool {
    ["schema_on_read_rename", "metadata_only_bootstrap"]
        .iter()
        .any(|t| table.contains(t))
}

/// Whether `got` is the answer we give, knowingly, where Spark's differs (`docs/connectors/hudi.md`).
fn differs(table: &str, q: &Value, got: &Result<Vec<String>, KrishivError>) -> bool {
    // Spark fails with a ClassCastException for the HFile log block.
    if table != "table_hfile_log_block"
        || !q["error"]
            .as_str()
            .is_some_and(|e| e.contains("ClassCastException"))
    {
        return false;
    }
    // The rows written: two inserts, then an update of k1 and k2. An incremental read that begins after
    // the inserts returns only the update.
    let updated = [("k1", "v1_upd", 11), ("k2", "v1_upd", 11)];
    let inserted = [("k3", "v3", 3), ("k4", "v4", 4)];
    // Sorted as `read` sorts the rows: by commit time, the inserts first.
    let mut want = Vec::new();
    if q["options"]["hoodie.datasource.read.begin.instanttime"] != "20260607061247605" {
        want.extend(inserted);
    }
    want.extend(updated);
    got.as_ref().is_ok_and(|rows| {
        let rows: Vec<Value> = rows
            .iter()
            .map(|r| serde_json::from_str(r).unwrap())
            .collect();
        rows.iter()
            .map(|r| {
                (
                    r["key"].as_str().unwrap(),
                    r["value"].as_str().unwrap(),
                    r["num"].as_i64().unwrap(),
                )
            })
            .collect::<Vec<_>>()
            == want
            && rows.iter().all(|r| r["ts"] == 100)
    })
}

/// The other reads: every recorded query of every table.
#[test]
fn queries_of_every_table_give_the_rows_spark_gives() {
    let tables = unpack("reads.zip");
    let s = session();
    let mut wrong = Vec::new();
    let (mut same, mut known, mut unanswered) = (0, 0, 0);
    for (name, queries) in &json("READS.json") {
        let path = tables.path().join(name);
        for q in queries.as_array().unwrap() {
            let options: Vec<(&str, &str)> = q["options"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str().unwrap()))
                .collect();
            let got = read(&s, &path, &options, None);
            // Spark's process died in this read: there is nothing to compare with.
            if q["no_answer"].as_bool() == Some(true) {
                unanswered += 1;
                continue;
            }
            if differs(name, q, &got) {
                known += 1;
                continue;
            }
            match (q["rows"].as_array(), got) {
                (Some(rows), Ok(got)) => {
                    let want: Vec<&str> = rows.iter().map(|r| r.as_str().unwrap()).collect();
                    if want == got {
                        same += 1;
                    } else {
                        let missing = want.iter().find(|r| !got.iter().any(|g| g == *r));
                        let extra = got.iter().find(|g| !want.contains(&g.as_str()));
                        wrong.push(format!(
                            "{name} {options:?}: Spark {} rows, here {}\n  only Spark {missing:?}\n  only here {extra:?}",
                            want.len(),
                            got.len()
                        ));
                    }
                }
                (_, Err(e))
                    if refused(name)
                        && matches!(
                            e.error_class(),
                            ErrorClass::KrishivUnsupportedFeature
                                | ErrorClass::UnsupportedFeatureTableOperation
                        ) => {}
                (Some(_), Err(e)) => wrong.push(format!("{name} {options:?}: {e}")),
                (None, Err(e))
                    if e.error_class() == ErrorClass::UnsupportedFeatureTableOperation =>
                {
                    same += 1;
                }
                (None, got) => {
                    wrong.push(format!(
                        "{name} {options:?}: Spark {}, here {got:?}",
                        q["error"]
                    ));
                }
            }
        }
    }
    println!(
        "{same} reads as Spark, {known} known to differ, {unanswered} that Spark did not answer"
    );
    assert!(same > 0, "no read was compared");
    assert!(
        wrong.is_empty(),
        "{} of {}\n{}",
        wrong.len(),
        wrong.len() + same,
        wrong.join("\n")
    );
}

/// Tables whose column changed its type: old base files hold numbers that Spark reads as text, `float` or
/// `double`, with filters that the old files' statistics must not answer.
#[test]
fn a_column_that_changed_its_type_reads_as_spark_reads_it() {
    let tables = unpack("changed.zip");
    let s = session();
    let mut wrong = Vec::new();
    let mut same = 0;
    for (name, table) in &json("CHANGED.json") {
        let path = tables.path().join(name);
        for q in table["queries"].as_array().unwrap() {
            let mut reader = s.read().format("hudi");
            for (k, v) in q["options"].as_object().unwrap() {
                reader = reader.option(k.as_str(), v.as_str().unwrap());
            }
            let mut df = reader.load([path.to_string_lossy()]);
            if let Some(condition) = q["where"].as_str() {
                df = df.filter(expr(condition).unwrap());
            }
            let want: Vec<&str> = q["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r.as_str().unwrap())
                .collect();
            match rows(&df, Some("id, c")) {
                Ok(got) if got == want => same += 1,
                got => wrong.push(format!(
                    "{name} {} {}: Spark {want:?}, here {got:?}",
                    q["options"], q["where"]
                )),
            }
        }
    }
    assert!(same > 0, "no read was compared");
    assert!(wrong.is_empty(), "{same} equal\n{}", wrong.join("\n"));
}

/// A table with log files under the operators around a scan: a filter, an aggregate, a join with itself and
/// a limit see merged rows only.
#[test]
fn queries_over_a_merge_see_merged_rows() {
    let tables = unpack("rules.zip");
    let s = session();
    let path = tables.path().join("core_event_long");
    let table = format!("hudi.`{}`", path.display());
    let whole = read(&s, &path, &[], Some("id, val, ts")).unwrap();
    let one = |sql: &str| {
        let batches = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
        let column =
            arrow_cast::cast(batches[0].column(0), &arrow_schema::DataType::Int64).unwrap();
        column
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0)
    };
    let n = i64::try_from(whole.len()).unwrap();
    assert_eq!(one(&format!("SELECT count(*) FROM {table}")), n);
    assert_eq!(
        one(&format!(
            "SELECT count(*) FROM {table} a JOIN {table} b ON a.id = b.id"
        )),
        n
    );
    let base = whole
        .iter()
        .filter(|r| r.contains(r#""val":"base""#))
        .count();
    assert_eq!(
        one(&format!("SELECT count(*) FROM {table} WHERE val = 'base'")),
        i64::try_from(base).unwrap()
    );
    assert_eq!(
        one(&format!(
            "SELECT count(*) FROM (SELECT id FROM {table} LIMIT 2)"
        )),
        2
    );
}

/// Filters on the partition columns of tables with log files: with paths of values, of `name=value`, URL
/// encoded, and with the default partition, which holds NULL and the empty string. The schema has the two
/// columns in the other order than the paths. Spark's rows, and the unfiltered read filtered by hand.
#[test]
fn filters_on_partition_columns_keep_the_rows_spark_keeps() {
    let tables = unpack("partitions.zip");
    let s = session();
    let mut wrong = Vec::new();
    for (name, queries) in &json("PARTITIONS.json") {
        let path = tables.path().join(name);
        let read = |options: &Value, condition: Option<&str>| {
            let mut reader = s.read().format("hudi");
            for (k, v) in options.as_object().unwrap() {
                reader = reader.option(k.as_str(), v.as_str().unwrap());
            }
            let mut df = reader.load([path.to_string_lossy()]);
            if let Some(condition) = condition {
                df = df.filter(expr(condition).unwrap());
            }
            rows(&df, Some("id, n, s, val")).unwrap()
        };
        for q in queries.as_array().unwrap() {
            let condition = q["where"].as_str();
            let want = q["rows"].as_array().unwrap().iter();
            // Known difference: Spark's incremental read shows this value as its path has it, though its own
            // filter `s = 'x/y z'` keeps the row. Krishiv shows the value that was written.
            let want: Vec<String> = want
                .map(|r| r.as_str().unwrap().replace("x%2Fy z", "x/y z"))
                .collect();
            let got = read(&q["options"], condition);
            if got != want {
                wrong.push(format!(
                    "{name} {} {condition:?}: Spark {want:?}, here {got:?}",
                    q["options"]
                ));
            }
        }
        let snapshot = |condition| read(&serde_json::json!({}), condition);
        let all: Vec<Value> = snapshot(None)
            .iter()
            .map(|r| serde_json::from_str(r).unwrap())
            .collect();
        let by_hand = |keep: &dyn Fn(&Value) -> bool| all.iter().filter(|r| keep(r)).count();
        assert_eq!(snapshot(Some("n = 1")).len(), by_hand(&|r| r["n"] == 1));
        assert_eq!(
            snapshot(Some("n IS NULL")).len(),
            by_hand(&|r| r["n"].is_null())
        );
        assert_eq!(snapshot(Some("s = 'a'")).len(), by_hand(&|r| r["s"] == "a"));
        assert_eq!(
            snapshot(Some("s IS NULL")).len(),
            by_hand(&|r| r["s"].is_null())
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Incremental reads from around the end of the archive of a table that adds row `i` in commit `i`. Krishiv does
/// not read archived commits: a window with one is refused, every other has Spark's rows.
#[test]
fn an_incremental_read_is_refused_when_its_window_has_archived_commits() {
    let tables = unpack("archived.zip");
    let path = tables.path().join("archived");
    let s = session();
    let recorded = json("ARCHIVED.json");
    let archived = recorded["archived"].as_i64().unwrap();
    let (mut refused, mut read_as_spark) = (0, 0);
    for q in recorded["reads"].as_array().unwrap() {
        let options: Vec<(&str, &str)> = q["options"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str().unwrap()))
            .collect();
        let ids = q["ids"].as_array().unwrap().iter();
        let ids: Vec<i64> = ids.map(|i| i.as_i64().unwrap()).collect();
        let got = read(&s, &path, &options, Some("id"));
        if ids.iter().any(|i| *i < archived) {
            let e = got.expect_err(&format!("{options:?}: Spark reads {ids:?}"));
            assert_eq!(
                e.error_class(),
                ErrorClass::UnsupportedFeatureTableOperation
            );
            refused += 1;
        } else {
            let want: Vec<String> = ids.iter().map(|i| format!("{{\"id\":{i}}}")).collect();
            assert_eq!(got.unwrap(), want, "{options:?}");
            read_as_spark += 1;
        }
    }
    assert!(refused > 0 && read_as_spark > 0);
    // A window that starts after every commit has nothing to miss.
    let later = [
        ("hoodie.datasource.query.type", "incremental"),
        (
            "hoodie.datasource.read.begin.instanttime",
            "29991231000000000",
        ),
    ];
    assert_eq!(read(&s, &path, &later, Some("id")).unwrap(), [""; 0]);
}

#[test]
fn what_a_hudi_read_refuses() {
    let tables = unpack("rules.zip");
    let s = session();
    let path = tables.path().join("core_event_long");
    let class = |e: KrishivError| e.error_class();
    let e = read(&s, &path, &[("hoodie.schema.on.read.enable", "true")], None).unwrap_err();
    assert_eq!(class(e), ErrorClass::KrishivUnsupportedFeature);
    let df = s
        .read()
        .format("hudi")
        .schema_ddl("id string")
        .unwrap()
        .load([path.to_string_lossy()]);
    assert_eq!(
        class(block_on(df.collect()).unwrap_err()),
        ErrorClass::KrishivUnsupportedFeature
    );
    // A folder that is not a table.
    let none = tempfile::tempdir().unwrap();
    assert_eq!(
        class(read(&s, none.path(), &[], None).unwrap_err()),
        ErrorClass::FailedReadFileFileNotExist
    );
}

/// Spark could not write to these tables again after the library wrote a file of them.
#[test]
fn a_table_of_spark_with_short_decimals_is_read_only() {
    let tmp = unpack("reads.zip");
    let s = session();
    for (name, column, key) in [
        ("cow__v8_nonpartitioned", "decimalField", "id"),
        ("mor__v9_nonpartitioned_rollback", "amount", "txn_id"),
    ] {
        let path = tmp.path().join(name);
        let t = format!("hudi.`{}`", path.display());
        let before = read(&s, &path, &[], None).unwrap();
        assert!(!before.is_empty(), "{name}");
        for sql in [
            format!(
                "INSERT INTO {t} SELECT * EXCEPT (_hoodie_commit_time, _hoodie_commit_seqno, \
                 _hoodie_record_key, _hoodie_partition_path, _hoodie_file_name) FROM {t}"
            ),
            format!("UPDATE {t} SET {column} = 1"),
            format!("DELETE FROM {t} WHERE {key} IS NOT NULL"),
        ] {
            let e = block_on(async { s.sql(&sql).await?.collect().await }).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::UnsupportedFeatureTableOperation,
                "{sql}: {e}"
            );
            assert!(e.to_string().contains("fewer than 19 digits"), "{sql}: {e}");
        }
        assert_eq!(read(&s, &path, &[], None).unwrap(), before, "{name}");
    }
}
