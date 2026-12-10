// SPDX-License-Identifier: Apache-2.0
//! The change feed against delta-spark 4.4.1's answers (`tests/fixtures/delta-4.4.1/cdf/CDF.json`,
//! Spark 4.2.0): every `table_changes('{t}', start[, end])` query with version arguments, read
//! through [`ChangeFeed`] at the connector (the session's argument handling is tested there).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::DataType as ArrowType;
use krishiv_common::error::KrishivError;
use serde_json::{Map, Value};

use super::{ChangeFeed, ChangeRange};
use crate::table::oracle_tests::{Env, fixtures};

fn golden() -> Value {
    serde_json::from_slice(&std::fs::read(fixtures().join("cdf/CDF.json")).unwrap()).unwrap()
}

/// `start[, end]` of `SELECT * FROM table_changes('{t}', start[, end])` when both are
/// non-negative integer literals.
fn version_args(sql: &str) -> Option<ChangeRange> {
    let args = sql
        .strip_prefix("SELECT * FROM table_changes('{t}', ")?
        .strip_suffix(')')?;
    let mut parts = args.split(", ").map(str::parse::<u64>);
    let start = parts.next()?.ok()?;
    let end = match parts.next() {
        Some(v) => Some(v.ok()?),
        None => None,
    };
    parts.next().is_none().then_some(ChangeRange { start, end })
}

fn read(env: &Env, range: ChangeRange) -> Result<(Vec<String>, Vec<RecordBatch>), KrishivError> {
    env.block_on(async {
        let feed = ChangeFeed::open(env.engine.clone(), range, None).await?;
        let names = feed
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let mut batches = feed.batches().await?;
        let mut out = Vec::new();
        while let Some(b) = batches.next().await? {
            out.push(b);
        }
        Ok((names, out))
    })
}

/// Rows as JSON values of `fields`, sorted (Spark's row order is not part of the answer).
fn rows(batches: &[RecordBatch], fields: &[Value]) -> Vec<Vec<Value>> {
    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
    for b in batches {
        // Only the compared columns: arrow-json cannot write `UTC` without chrono-tz.
        let keep: Vec<usize> = fields
            .iter()
            .map(|f| b.schema().index_of(f.as_str().unwrap()).unwrap())
            .collect();
        let b = b.project(&keep).unwrap();
        // Timestamps without their zone label (the instants are UTC; Spark's are shown in UTC).
        let columns: Vec<ArrayRef> = b
            .columns()
            .iter()
            .map(|c| match c.data_type() {
                ArrowType::Timestamp(_, Some(_)) => Arc::new(
                    c.as_primitive::<TimestampMicrosecondType>()
                        .clone()
                        .with_timezone_opt(None::<String>),
                ) as ArrayRef,
                _ => Arc::clone(c),
            })
            .collect();
        let b = RecordBatch::try_from_iter(
            b.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .zip(columns),
        )
        .unwrap();
        writer.write(&b).unwrap();
    }
    writer.finish().unwrap();
    let buf = writer.into_inner();
    let objects: Vec<Map<String, Value>> = if buf.is_empty() {
        Vec::new()
    } else {
        serde_json::from_slice(&buf).unwrap()
    };
    let mut out: Vec<Vec<Value>> = objects
        .iter()
        .map(|o| {
            fields
                .iter()
                .map(|f| normal(o.get(f.as_str().unwrap()).cloned().unwrap_or(Value::Null)))
                .collect()
        })
        .collect();
    out.sort_by_key(|r| serde_json::to_string(r).unwrap());
    out
}

/// A timestamp as the same text on both sides: the golden's `{"timestamp": ..}` unwrapped and
/// trailing fractional zeros cut.
fn normal(v: Value) -> Value {
    let text = match &v {
        Value::Object(o) => o.get("timestamp").and_then(Value::as_str),
        Value::String(s) if s.len() >= 19 && s.as_bytes()[10] == b'T' => Some(s.as_str()),
        _ => None,
    };
    match text {
        Some(t) if t.contains('.') => {
            Value::String(t.trim_end_matches('0').trim_end_matches('.').to_owned())
        }
        Some(t) => Value::String(t.to_owned()),
        None => v,
    }
}

fn sorted(rows: &Value) -> Vec<Vec<Value>> {
    let mut out: Vec<Vec<Value>> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_array().unwrap().iter().cloned().map(normal).collect())
        .collect();
    out.sort_by_key(|r| serde_json::to_string(r).unwrap());
    out
}

#[test]
fn cdf_version_ranges_match_delta_spark() {
    let golden = golden();
    let mut checked = 0;
    for (id, q) in golden["queries"].as_object().unwrap() {
        if q["kind"] != "sql" {
            continue;
        }
        let Some(range) = version_args(q["sql"].as_str().unwrap()) else {
            continue;
        };
        let env = Env::fixture(&format!("cdf/{}", q["table"].as_str().unwrap()));
        let got = read(&env, range);
        match (&q["error"], got) {
            (Value::Null, Ok((names, batches))) => {
                let fields = q["fields"].as_array().unwrap();
                let schema: Vec<&str> = q["schema"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|c| c[0].as_str().unwrap())
                    .collect();
                assert_eq!(names, schema, "{id}: columns");
                assert_eq!(rows(&batches, fields), sorted(&q["rows"]), "{id}: rows");
                for b in &batches {
                    let ts = b.column_by_name("_commit_timestamp").unwrap();
                    assert_eq!(ts.null_count(), 0, "{id}: _commit_timestamp");
                }
            }
            (Value::Null, Err(e)) => panic!("{id}: expected rows, got {e}"),
            (want, Ok(_)) => panic!("{id}: expected {}, got rows", want["condition"]),
            (want, Err(e)) => {
                assert_eq!(
                    e.error_class().name(),
                    want["condition"].as_str().unwrap(),
                    "{id}: {e}"
                );
                for (k, v) in want["parameters"].as_object().unwrap() {
                    let got = e
                        .message_parameters()
                        .iter()
                        .find(|(name, _)| name == k)
                        .map(|(_, value)| value.as_str());
                    assert_eq!(got, v.as_str(), "{id}: parameter {k} of {e}");
                }
            }
        }
        checked += 1;
    }
    // all, dv-all, end-before-start, end-past-latest, ict-all, later-* (5), one-version,
    // partitioned-all, range, start-past-latest.
    assert_eq!(checked, 14);
}
