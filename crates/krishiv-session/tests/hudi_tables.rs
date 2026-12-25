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
        reader = reader.option(*k, *v);
    }
    rows(&reader.load([path.to_string_lossy()]), columns)
}

/// The rows of `df`, as [`read`] gives them.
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
            (None, Err(e)) if e.error_class() != ErrorClass::InternalError => {}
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
fn differs(table: &str, options: &[(&str, &str)], got: &Result<Vec<String>, KrishivError>) -> bool {
    let to = |instant: &str| {
        let ends = ["as.of.instant", "hoodie.datasource.read.end.instanttime"];
        options
            .iter()
            .any(|(k, v)| ends.contains(k) && *v == instant)
    };
    match got {
        // Spark fails with a ClassCastException for the HFile log block.
        Ok(rows) if table == "table_hfile_log_block" => !rows.is_empty(),
        // Spark leaves out the update of the very instant asked for; it shows it for the next one.
        Ok(rows) if table == "table_pending_compaction_v6" => {
            to("20261107230652758") && rows.iter().any(|r| r.contains("20261107230652758"))
        }
        _ => false,
    }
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
            if differs(name, &options, &got) {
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
                (None, Err(e)) if e.error_class() != ErrorClass::InternalError => same += 1,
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
    assert!(read(&s, none.path(), &[], None).is_err());
}
