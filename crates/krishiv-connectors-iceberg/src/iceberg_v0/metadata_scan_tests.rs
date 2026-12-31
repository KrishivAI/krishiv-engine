// SPDX-License-Identifier: Apache-2.0
//! Metadata tables read through the executor, and the version a read of one resolves to, against the answers of Spark
//! 3.5, 4.0 and 4.1 with Iceberg 1.12.0 (`tests/scripts/gen_iceberg_metadata_table_goldens.py`).

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{Canonical, TableVersionSpec};
use serde_json::{Value, json};

use super::metadata_scan::MetadataTableProvider;
use super::metadata_tables::MetadataTableKind;
use super::metadata_tables_tests::{difference, goldens, open, root, rows};
use super::oracle_tests::Oracle;
use super::provider_tests::{Session, session};
use super::table::IcebergMetadata;
use crate::plan::version::{ReadDialect, ReadRequest, Selector};

fn metadata(oracle: &Oracle) -> IcebergMetadata {
    let document = serde_json::to_value(oracle.table.table.metadata()).unwrap();
    IcebergMetadata::from_json(document).unwrap()
}

/// A session whose table `t` is the metadata table `kind` as `request` reads it.
fn reading(
    oracle: &Oracle,
    kind: MetadataTableKind,
    dialect: ReadDialect,
    request: &ReadRequest,
) -> Result<Session, KrishivError> {
    let read = metadata(oracle)
        .read_metadata_table(kind, dialect, request, None)?
        .expect("the name is a table");
    let table = Arc::clone(&oracle.table);
    let provider = oracle
        .rt
        .block_on(MetadataTableProvider::open(table, kind, read.snapshot))?;
    Ok(session(vec![("t", read.columns, Arc::new(provider))]))
}

/// The rows of `sql`, sorted, in the form of the goldens.
fn answer(session: &Session, sql: &str) -> Result<Value, KrishivError> {
    let mut out: Vec<Value> = session.run(sql)?.iter().flat_map(rows).collect();
    out.sort_by_key(ToString::to_string);
    Ok(json!(out))
}

fn sorted(rows: &Value) -> Value {
    let mut rows = rows.as_array().unwrap().clone();
    rows.sort_by_key(ToString::to_string);
    json!(rows)
}

fn assert_none(wrong: &[String]) {
    assert!(
        wrong.is_empty(),
        "{} differences:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn a_scan_of_every_metadata_table_is_what_spark_reads() {
    let goldens = goldens();
    let mut wrong = Vec::new();
    let mut compared = 0;
    for (name, golden) in goldens["tables"].as_object().unwrap() {
        let oracle = open(name);
        for kind in MetadataTableKind::ALL {
            let at = format!("{name}.{}", kind.name());
            let spark = sorted(&golden["metadata_tables"][kind.name()]["rows"]);
            let ours = reading(&oracle, kind, ReadDialect::Current, &ReadRequest::default())
                .and_then(|s| answer(&s, "SELECT * FROM t"));
            compared += 1;
            match ours {
                Ok(ours) => wrong.extend(difference(&at, &ours, &spark)),
                Err(e) => wrong.push(format!("{at}: {e}")),
            }
        }
    }
    assert_none(&wrong);
    assert_eq!(compared, 6 * 16);
}

/// The request a golden's `AS OF` clause makes. The recorded sessions run in UTC.
fn request(sql: &str) -> ReadRequest {
    let clause = if let Some((_, version)) = sql.split_once(" VERSION AS OF ") {
        TableVersionSpec::Version(version.trim_matches('\'').to_owned())
    } else {
        let (_, time) = sql.split_once(" TIMESTAMP AS OF ").unwrap();
        let time = time.trim_matches('\'');
        let utc = krishiv_kernels::cast::FixedOffset(0);
        let micros = krishiv_kernels::text::spark_string_to_timestamp(time, &utc, 0)
            .unwrap()
            .unwrap();
        TableVersionSpec::TimestampMicros(micros)
    };
    ReadRequest {
        clause: Some(clause),
        ..ReadRequest::default()
    }
}

/// Every version of every metadata table, with each Spark version's rows or Iceberg's message. Where Spark 4.1 fails
/// an internal check, the answer is Spark 4.0's.
#[test]
fn a_version_of_a_metadata_table_is_what_each_spark_reads() {
    let mut wrong = Vec::new();
    for (spark, dialect, internal) in [
        ("3.5.9", ReadDialect::Legacy, 0),
        ("4.0.0", ReadDialect::Legacy, 0),
        ("4.1.0", ReadDialect::Current, 18),
    ] {
        let cases = |of: &str| -> Vec<Value> {
            let path = root().join(format!("../metadata-tables-spark-{of}.json"));
            let file: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            file["cases"].as_array().unwrap().clone()
        };
        let before = cases("4.0.0");
        let (mut compared, mut failed_checks) = (0, 0);
        for case in cases(spark) {
            let id = case["id"].as_str().unwrap();
            let sql = case["sql"].as_str().unwrap();
            let kind = id.split('.').next().unwrap();
            let Some(kind) = MetadataTableKind::ALL
                .into_iter()
                .find(|k| k.name() == kind)
            else {
                continue;
            };
            if !sql.contains(" AS OF ") {
                continue;
            }
            compared += 1;
            let mut result = case["result"].clone();
            let message = result["error"]["message"].as_str().unwrap_or_default();
            if message.starts_with("Failed to enforce scan consistency")
                || message.starts_with("[INTERNAL_ERROR]")
            {
                failed_checks += 1;
                let same = before.iter().find(|c| c["id"] == case["id"]).unwrap();
                result = same["result"].clone();
            }
            let at = format!("{spark} {id}");
            let oracle = open(sql.split('.').nth(2).unwrap());
            let ours = reading(&oracle, kind, dialect, &request(sql))
                .and_then(|s| answer(&s, "SELECT * FROM t"));
            match (ours, result["error"]["message"].as_str()) {
                (Ok(ours), None) => {
                    wrong.extend(difference(&at, &ours, &sorted(&result["rows"])));
                }
                (Err(e), Some(message)) if e.to_string().contains(message) => {}
                (Ok(ours), Some(message)) => wrong.push(format!("{at}: {ours} for {message}")),
                (Err(e), message) => wrong.push(format!("{at}: {e} for {message:?}")),
            }
        }
        assert_eq!((compared, failed_checks), (16 * 6, internal), "{spark}");
    }
    assert_none(&wrong);
}

/// The projections of the goldens, and a count, which reads no column.
#[test]
fn a_projection_reads_nested_fields_as_spark_does() {
    let path = root().join("../metadata-tables-spark-4.1.0.json");
    let file: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut wrong = Vec::new();
    let mut compared = 0;
    for case in file["cases"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        let sql = case["sql"].as_str().unwrap();
        if !id.starts_with("project.") && !id.ends_with(".count") {
            continue;
        }
        let (_, name) = sql.split_once("cat.md.").unwrap();
        let name = name.split(' ').next().unwrap();
        let (table, kind) = name.split_once('.').unwrap();
        let kind = MetadataTableKind::parse(kind).unwrap();
        let sql = sql.replace(&format!("cat.md.{name}"), "t");
        let oracle = open(table);
        let s = reading(&oracle, kind, ReadDialect::Current, &ReadRequest::default()).unwrap();
        compared += 1;
        match answer(&s, &sql) {
            Ok(ours) => wrong.extend(difference(id, &ours, &sorted(&case["result"]["rows"]))),
            Err(e) => wrong.push(format!("{id}: {e}")),
        }
    }
    assert_none(&wrong);
    assert_eq!(compared, 4 + 16);
}

/// What a query pins: a version of the base table, the same for each way to name it, and none for an id no snapshot has.
#[test]
fn a_read_of_a_metadata_table_holds_the_version_of_its_table() {
    let oracle = open("types");
    let table = metadata(&oracle);
    let document = oracle.table.table.metadata();
    let dev = document.snapshot_for_ref("dev").unwrap().snapshot_id();
    let kind = MetadataTableKind::Files;
    let read = |request: &ReadRequest, pin| {
        table
            .read_metadata_table(kind, ReadDialect::Current, request, pin)
            .unwrap()
            .unwrap()
    };
    let clause = |version: &str| request(&format!("t VERSION AS OF {version}"));
    let by_id = read(&clause(&dev.to_string()), None);
    assert_eq!(by_id.snapshot, Some(dev));
    assert_eq!(by_id.canonical.metadata_table(), Some("files"));
    let selector = ReadRequest {
        selector: Some(Selector::Branch("dev".to_owned())),
        ..ReadRequest::default()
    };
    for request in [clause("'dev'"), selector] {
        assert_eq!(read(&request, None).snapshot, Some(dev));
    }
    // A pin says it all: the request it came from is not resolved again.
    let pinned = read(&clause("'dev'"), by_id.pin);
    assert_eq!(pinned.snapshot, Some(dev));

    let missing = read(&clause("1"), None);
    assert_eq!((missing.snapshot, missing.pin), (Some(1), None));
    assert_eq!(
        missing.canonical,
        Canonical::Metadata {
            table: "files".to_owned(),
            of: Box::new(Canonical::Snapshot(1)),
        }
    );
    // A tag no table has makes the name no table before Spark 4.1.
    let request = ReadRequest {
        selector: Some(Selector::Tag("none".to_owned())),
        ..ReadRequest::default()
    };
    let none = table
        .read_metadata_table(kind, ReadDialect::Legacy, &request, None)
        .unwrap();
    assert!(none.is_none());
}
