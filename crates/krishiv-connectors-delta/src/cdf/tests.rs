// SPDX-License-Identifier: Apache-2.0
//! The change feed against delta-spark 4.4.1's answers (`tests/fixtures/delta-4.4.1/cdf/CDF.json`,
//! Spark 4.2.0): every `table_changes('{t}', start[, end])` query with literal arguments and
//! every `readChangeFeed` read, read through [`ChangeFeed`] at the connector (the session's
//! argument handling, NULLs and arity are tested there). The generator ran in UTC.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::DataType as ArrowType;
use chrono::{DateTime, Duration};
use krishiv_common::error::KrishivError;
use krishiv_exec::ScanPushdowns;
use krishiv_io::ColumnPath;
use krishiv_kernels::datetime::{FixedOffset, ZoneRef};
use serde_json::{Map, Value, json};

use super::{ChangeBound, ChangeFeed, ChangeRange};
use crate::table::oracle_tests::{Env, fixtures};

fn golden_in(root: &std::path::Path) -> Value {
    serde_json::from_slice(&std::fs::read(root.join("cdf/CDF.json")).unwrap()).unwrap()
}

const UTC: ZoneRef = ZoneRef::Fixed(FixedOffset(0));

/// `text` with `{ts:N}` / `{ts:N+1ms}` replaced by `table`'s commit timestamps, as the
/// generator wrote them.
fn expand(text: &str, table: &Value) -> String {
    let mut text = text.to_owned();
    if let Some(stamps) = table["commit_timestamps"].as_object() {
        for (v, iso) in stamps {
            let at = DateTime::parse_from_rfc3339(iso.as_str().unwrap()).unwrap();
            let fmt = "%Y-%m-%d %H:%M:%S%.6f";
            text = text.replace(&format!("{{ts:{v}}}"), &at.format(fmt).to_string());
            let later = at + Duration::milliseconds(1);
            text = text.replace(&format!("{{ts:{v}+1ms}}"), &later.format(fmt).to_string());
        }
    }
    text
}

/// `table_changes('{t}', start[, end])` with integer, string or `TIMESTAMP` literal arguments,
/// as the session hands them over; `None` for other forms.
fn sql_range(sql: &str) -> Option<Result<ChangeRange, KrishivError>> {
    let args = sql
        .strip_prefix("SELECT * FROM table_changes('{t}', ")?
        .strip_suffix(')')?;
    let bound = |arg: &str| -> Option<Result<ChangeBound, KrishivError>> {
        if let Ok(v) = arg.parse::<i64>() {
            return Some(Ok(ChangeBound::Version(v)));
        }
        let text = arg.strip_prefix("TIMESTAMP").unwrap_or(arg);
        let text = text.strip_prefix('\'')?.strip_suffix('\'')?;
        Some(ChangeBound::parse_timestamp(text, &UTC, 0))
    };
    let mut parts = args.split(", ");
    let start = bound(parts.next()?)?;
    let end = parts.next().map(bound);
    if parts.next().is_some() {
        return None;
    }
    let end = match end {
        None => None,
        Some(None) => return None,
        Some(Some(e)) => Some(e),
    };
    Some((|| {
        Ok(ChangeRange {
            start: start?,
            end: end.transpose()?,
            zone: UTC,
        })
    })())
}

/// A `readChangeFeed` read's options.
fn option_range(options: &Map<String, Value>) -> Result<ChangeRange, KrishivError> {
    ChangeRange::from_options(
        |key| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .and_then(|(_, v)| v.as_str())
        },
        UTC,
        0,
    )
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

/// Runs the golden set under `root` (`checked` queries at the connector); the ids in
/// `differing` must NOT match it: they are the cases where this release of delta-spark answers
/// unlike the one Krishiv follows (an expected exception per profile, never a silent skip).
fn run_golden(root: &std::path::Path, checked_count: usize, differing: &[&str], skip_table: &str) {
    let golden = golden_in(root);
    let mut checked = 0;
    let mut unmatched = Vec::new();
    for (id, q) in golden["queries"].as_object().unwrap() {
        let table_name = q["table"].as_str().unwrap();
        if table_name == skip_table {
            continue;
        }
        let table = &golden["tables"][table_name];
        let range = match q["kind"].as_str().unwrap() {
            "sql" => {
                let sql = expand(q["sql"].as_str().unwrap(), table);
                let Some(range) = sql_range(&sql) else {
                    continue;
                };
                range
            }
            "read" => {
                let options: Map<String, Value> = q["options"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(expand(v.as_str().unwrap(), table))))
                    .collect();
                option_range(&options)
            }
            other => panic!("{id}: kind {other}"),
        };
        let env = Env::fixture_in(root, &format!("cdf/{table_name}"));
        let got = range.and_then(|range| read(&env, range));
        let dir = env.dir.display().to_string();
        // A differing answer is still an answer or a user error, never a broken read.
        if let Err(e) = &got {
            assert_ne!(e.error_class().name(), "INTERNAL_ERROR", "{id}: {e}");
        }
        let matched =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check(id, q, got, &dir)))
                .is_ok();
        if differing.contains(&id.as_str()) {
            assert!(
                !matched,
                "{id} now matches: drop it from the differing list"
            );
            unmatched.push(id.clone());
        } else {
            assert!(matched, "{id} does not match {}", root.display());
        }
        checked += 1;
    }
    assert_eq!(unmatched.len(), differing.len(), "differing: {unmatched:?}");
    assert_eq!(checked, checked_count);
}

/// Every query but by-path, missing-table, no-args, null-start and projection (the
/// session's): 18 `table_changes` and 13 `readChangeFeed`.
#[test]
fn cdf_reads_match_delta_spark() {
    run_golden(&fixtures(), 31, &[], "");
}

/// The Spark 3.5 profile's goldens (delta-spark 3.2.0): the cases below answer differently there
/// (an error without a class, another class or other parameters) and Krishiv gives the 4.x
/// answer under every profile (`docs/concepts/known-differences.md`); everything else matches.
#[test]
fn cdf_reads_match_delta_spark_3_2_0() {
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/delta-3.2.0");
    run_golden(
        &root,
        22,
        &[
            "read-latest",
            "read-start-past-latest",
            "start-past-latest",
            "negative-start",
        ],
        // delta-spark 3.2.0 spells the in-commit timestamp key `...-preview`, which Krishiv does not
        // read: the `ict` table's commit times are its files' times there.
        "ict",
    );
}

/// `got` against query `id`'s answer; `dir`, the table's directory, is `<path>` in the answer's
/// parameters.
fn check(
    id: &str,
    q: &Value,
    got: Result<(Vec<String>, Vec<RecordBatch>), KrishivError>,
    dir: &str,
) {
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
                for (f, c) in b
                    .schema()
                    .fields()
                    .iter()
                    .zip(q["schema"].as_array().unwrap())
                {
                    assert_eq!(f.is_nullable(), c[2].as_bool().unwrap(), "{id}: {f:?}");
                    let ty = match f.data_type() {
                        arrow_schema::DataType::Int64 => "bigint",
                        arrow_schema::DataType::Int32 => "int",
                        arrow_schema::DataType::Utf8 | arrow_schema::DataType::Utf8View => "string",
                        arrow_schema::DataType::Timestamp(..) => "timestamp",
                        _ => continue,
                    };
                    assert_eq!(ty, c[1].as_str().unwrap(), "{id}: {f:?}");
                }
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
                    .map(|(_, value)| value.replace(dir, "<path>"));
                assert_eq!(got.as_deref(), v.as_str(), "{id}: parameter {k} of {e}");
            }
        }
    }
}

#[test]
fn cdf_instants_print_as_delta_spark() {
    use super::bounds::{java_timestamp, seconds_string};
    let at = 1_796_851_189_328_000; // 2026-12-09 21:19:49.328 UTC
    assert_eq!(java_timestamp(at, &UTC), "2026-12-09 21:19:49.328");
    assert_eq!(seconds_string(at, &UTC), "2026-12-09 21:19:49");
    assert_eq!(java_timestamp(0, &UTC), "1970-01-01 00:00:00.0");
    assert_eq!(
        java_timestamp(1_000_001, &UTC),
        "1970-01-01 00:00:01.000001"
    );
    let plus_two = ZoneRef::Fixed(FixedOffset(7_200));
    assert_eq!(java_timestamp(0, &plus_two), "1970-01-01 02:00:00.0");
}

#[test]
fn cdf_option_precedence() {
    let opts = |pairs: &[(&str, &str)]| -> Map<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), Value::String((*v).to_owned())))
            .collect()
    };
    let class =
        |r: Result<ChangeRange, KrishivError>| r.unwrap_err().error_class().name().to_owned();
    // A version key wins over its timestamp key, without reading the timestamp.
    let r = option_range(&opts(&[
        ("STARTINGVERSION", "2"),
        ("startingTimestamp", "junk"),
    ]))
    .unwrap();
    assert_eq!(r.start, ChangeBound::Version(2));
    assert_eq!(r.end, None);
    // The start's error comes before the end's.
    let both = opts(&[("startingVersion", "x"), ("endingTimestamp", "junk")]);
    assert_eq!(class(option_range(&both)), "DELTA_VERSION_INVALID");
    let end_only = opts(&[("endingVersion", "3")]);
    assert_eq!(
        class(option_range(&end_only)),
        "DELTA_NO_START_FOR_CDC_READ"
    );
    let bad_end = opts(&[("startingVersion", "1"), ("endingTimestamp", "a\\b's")]);
    let err = option_range(&bad_end).unwrap_err();
    assert_eq!(err.error_class().name(), "DELTA_TIMESTAMP_INVALID");
    assert_eq!(err.message_parameters()[0].1, r"'a\\b\'s'");
    // Java's `Long.parseLong`: a sign, no spaces.
    assert_eq!(
        option_range(&opts(&[("startingVersion", "-1")]))
            .unwrap()
            .start,
        ChangeBound::Version(-1)
    );
    assert_eq!(
        class(option_range(&opts(&[("startingVersion", " 1")]))),
        "DELTA_VERSION_INVALID"
    );
}

/// Instant cases `CDF.json` does not hold, on its `ict` table, with the answers of a Spark 4.2.0 +
/// delta-spark 4.4.1 run (UTC session, 2026-12-10): `readChangeFeed` with these options.
#[test]
fn cdf_instant_edges_match_delta_spark() {
    let run = |pairs: &[(&str, &str)]| {
        let options: Map<String, Value> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), Value::String((*v).to_owned())))
            .collect();
        let env = Env::fixture("cdf/ict");
        option_range(&options).and_then(|range| read(&env, range))
    };
    // Every instant below is written against this fixture's commit times (versions 0, 1 and 2 at
    // 21:18:31.755, 21:18:33.652 and 21:19:13.256 on 2026-12-09). The fixture is committed, so they
    // are fixed; regenerating it (`gen_delta_cdf_fixtures.py`) moves them, and this check then
    // names what to update before any of the cases below fails on a retention error.
    let (_, history) = run(&[("startingVersion", "0")]).unwrap();
    let mut commit_times = std::collections::BTreeMap::new();
    for b in &history {
        let versions = b
            .column_by_name("_commit_version")
            .unwrap()
            .as_primitive::<Int64Type>();
        let times = b
            .column_by_name("_commit_timestamp")
            .unwrap()
            .as_primitive::<TimestampMicrosecondType>();
        for i in 0..b.num_rows() {
            commit_times.insert(versions.value(i), times.value(i));
        }
    }
    for (version, text) in [(1, "21:18:33.652"), (2, "21:19:13.256")] {
        assert_eq!(
            DateTime::from_timestamp_micros(commit_times[&version])
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S%.3f")
                .to_string(),
            format!("2026-12-09 {text}"),
            "the ict fixture was regenerated: update the instants of this test"
        );
    }
    let start_end = |s, e| [("startingTimestamp", s), ("endingTimestamp", e)];
    // Both between versions 1 (21:18:33.652) and 2 (21:19:13.256): nothing to read, the
    // latest schema.
    let (names, batches) = run(&start_end("2026-12-09 21:18:40", "2026-12-09 21:18:50")).unwrap();
    assert_eq!(
        names,
        [
            "id",
            "name",
            "v",
            "_change_type",
            "_commit_version",
            "_commit_timestamp"
        ]
    );
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    let invalid = |r: Result<_, KrishivError>| {
        let e = r.unwrap_err();
        assert_eq!(e.error_class().name(), "DELTA_INVALID_CDC_RANGE", "{e}");
        e.message_parameters().to_vec()
    };
    let params = |pairs: &[(&'static str, &str)]| -> Vec<(&'static str, String)> {
        pairs.iter().map(|(k, v)| (*k, (*v).to_owned())).collect()
    };
    let want = params(&[("start", "2"), ("end", "1")]);
    let got = invalid(run(&start_end(
        "2026-12-09 21:18:50",
        "2026-12-09 21:18:40",
    )));
    assert!(want.iter().all(|w| got.contains(w)), "{got:?}");
    let got = invalid(run(&start_end(
        "2026-12-09 21:19:13.256",
        "2026-12-09 21:19:13.255",
    )));
    assert!(want.iter().all(|w| got.contains(w)), "{got:?}");
    let e = run(&[("startingVersion", "0"), ("endingTimestamp", "2000-01-01")]).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION"
    );
    let got = e.message_parameters().to_vec();
    for w in params(&[
        ("userTimestamp", "2000-01-01 00:00:00.0"),
        ("commitTs", "2026-12-09 21:18:31.755"),
        ("timestampString", "2026-12-09 21:18:31"),
    ]) {
        assert!(got.contains(&w), "{w:?} in {got:?}");
    }
}

/// Every row and column of each table's whole feed, read through the executor as a
/// [`ChangeFeedTable`] scan: the rows [`ChangeFeed::batches`] gives, in the feed's schema.
#[test]
fn the_table_scans_what_the_feed_reads() {
    // `enabled-later` has the feed off on some versions: the oracle test covers its errors.
    for name in ["basic", "dv", "partitioned", "ict"] {
        let env = Env::fixture(&format!("cdf/{name}"));
        let range = || ChangeRange::versions(0, None);
        let (names, direct) = read(&env, range()).unwrap();
        let feed = env
            .block_on(ChangeFeed::open(env.engine.clone(), range(), None))
            .unwrap();
        let table = super::ChangeFeedTable::new(feed);
        let scan = krishiv_exec::planner::TableProvider::scan(&table).unwrap();
        let scanned = env.run(scan.build(ScanPushdowns::default()).unwrap());
        let fields: Vec<Value> = names.iter().cloned().map(Value::String).collect();
        assert_eq!(scanned[0].schema(), table.feed().schema(), "{name}");
        assert_eq!(rows(&scanned, &fields), rows(&direct, &fields), "{name}");
    }
}

/// A projection of data and change columns, in its own order; filters stay above the scan.
#[test]
fn the_table_scan_takes_a_projection() {
    let env = Env::fixture("cdf/basic");
    let feed = env
        .block_on(ChangeFeed::open(
            env.engine.clone(),
            ChangeRange::versions(1, None),
            None,
        ))
        .unwrap();
    let table = super::ChangeFeedTable::new(feed);
    let scan = krishiv_exec::planner::TableProvider::scan(&table).unwrap();
    let pushdowns = ScanPushdowns {
        projection: Some(vec![ColumnPath::new("_change_type"), ColumnPath::new("id")]),
        ..ScanPushdowns::default()
    };
    let batches = env.run(scan.build(pushdowns).unwrap());
    let schema = batches[0].schema();
    let got: Vec<&String> = schema.fields().iter().map(|f| f.name()).collect();
    assert_eq!(got, ["_change_type", "id"]);
    let fields = [json!("_change_type"), json!("id")];
    let (_, direct) = read(&env, ChangeRange::versions(1, None)).unwrap();
    assert_eq!(rows(&batches, &fields), rows(&direct, &fields));
}

mod subscriptions {
    use std::time::Duration;

    use krishiv_common::error::{ErrorClass, KrishivError};

    use super::super::{Position, Since, Subscription};
    use super::{golden_in, rows, sorted};
    use crate::table::oracle_tests::{Env, fixtures};

    const FOREVER: Duration = Duration::from_secs(u32::MAX as u64);

    fn class(e: &KrishivError) -> ErrorClass {
        e.error_class()
    }

    #[test]
    fn a_position_round_trips_and_other_text_is_refused() {
        let p: Position = "ks1:7:0b5c".parse().unwrap();
        assert_eq!((p.version(), p.to_string()), (7, "ks1:7:0b5c".to_owned()));
        for bad in ["", "ks1:7", "ks1:x:id", "ks2:7:id", "ks1:7:"] {
            let e = bad.parse::<Position>().unwrap_err();
            assert_eq!(class(&e), ErrorClass::KrishivSubscriptionExpired, "{bad}");
        }
    }

    #[test]
    fn commits_come_in_order_and_resume_from_a_position() {
        let env = Env::fixture("cdf/basic");
        let at = |since| env.block_on(Subscription::open(env.engine.clone(), since, FOREVER));
        // Only new commits: nothing yet on a table nobody writes.
        let mut latest = at(Since::Latest).unwrap();
        assert!(env.block_on(latest.next()).unwrap().is_none());
        let id = latest.position().to_string();
        let id = id.splitn(3, ':').nth(2).unwrap();

        let from = |v: u64| Since::Position(format!("ks1:{v}:{id}").parse().unwrap());
        let mut all = at(from(0)).unwrap();
        // The oracle: delta-spark's `table_changes` over every version of this table.
        let golden = golden_in(&fixtures());
        let all_changes = &golden["queries"]["all"];
        let fields = all_changes["fields"].as_array().unwrap();
        let version_field = fields.iter().position(|f| f == "_commit_version").unwrap();
        let expected = sorted(&all_changes["rows"]);
        let mut seen = Vec::new();
        while let Some(mut commit) = env.block_on(all.next()).unwrap() {
            let mut batches = Vec::new();
            while let Some(batch) = env.block_on(commit.next_batch(&mut all)).unwrap() {
                batches.push(batch);
            }
            let version = commit.position().version();
            let of_version: Vec<_> = expected
                .iter()
                .filter(|r| r[version_field].as_u64() == Some(version))
                .cloned()
                .collect();
            assert_eq!(rows(&batches, fields), of_version, "version {version}");
            seen.push(commit.position().clone());
        }
        let versions: Vec<u64> = seen.iter().map(Position::version).collect();
        assert_eq!(versions, [1, 2, 3, 4, 5, 6]);
        let mut resumed = at(Since::Position(seen[0].clone())).unwrap();
        // A commit dropped before its end is not acknowledged.
        let unread = env.block_on(resumed.next()).unwrap().unwrap();
        assert_eq!(unread.position(), &seen[1]);
        drop(unread);
        assert_eq!(resumed.position(), &seen[0]);
        let mut next = env.block_on(resumed.next()).unwrap().unwrap();
        assert_eq!(next.position(), &seen[1]);
        // Another cursor cannot read it, so it cannot be moved by it.
        assert!(env.block_on(next.next_batch(&mut all)).is_err());
        assert_eq!(all.position(), &seen[5]);
        while env
            .block_on(next.next_batch(&mut resumed))
            .unwrap()
            .is_some()
        {}
        assert_eq!(resumed.position(), &seen[1]);
        // A handle the cursor has replaced cannot move it back.
        let mut older = env.block_on(resumed.next()).unwrap().unwrap();
        let mut newer = env.block_on(resumed.next()).unwrap().unwrap();
        while env
            .block_on(newer.next_batch(&mut resumed))
            .unwrap()
            .is_some()
        {}
        assert!(env.block_on(older.next_batch(&mut resumed)).is_err());
        assert_eq!(resumed.position(), &seen[2]);
    }

    #[test]
    fn a_position_that_cannot_be_resumed_is_refused() {
        let env = Env::fixture("cdf/basic");
        let open = |since, retention| {
            env.block_on(Subscription::open(env.engine.clone(), since, retention))
        };
        let latest = open(Since::Latest, FOREVER).unwrap();
        let head = latest.position().clone();
        let id = head.to_string().splitn(3, ':').nth(2).unwrap().to_owned();
        let other: Position = "ks1:0:other".parse().unwrap();
        let ahead: Position = format!("ks1:{}:{id}", head.version() + 1).parse().unwrap();
        for p in [other, ahead] {
            let e = open(Since::Position(p), FOREVER).unwrap_err();
            assert_eq!(class(&e), ErrorClass::KrishivSubscriptionExpired);
        }
        // The copy gave the commit files today's modification time: date them back.
        super::commit_times(&env, [0; 7]);
        let first: Position = format!("ks1:0:{id}").parse().unwrap();
        let mut old = open(Since::Position(first), Duration::from_secs(1)).unwrap();
        let e = env.block_on(old.next()).unwrap_err();
        assert_eq!(class(&e), ErrorClass::KrishivSubscriptionExpired);
    }

    #[test]
    fn a_position_whose_commit_left_the_log_expires() {
        let env = Env::fixture("cdf/basic");
        let open = |since| env.block_on(Subscription::open(env.engine.clone(), since, FOREVER));
        let head = open(Since::Latest).unwrap().position().to_string();
        let id = head.splitn(3, ':').nth(2).unwrap();
        let first: Position = format!("ks1:0:{id}").parse().unwrap();
        let mut old = open(Since::Position(first)).unwrap();
        let root = env.engine.table_root().to_string();
        env.block_on(env.engine.delta_blocking(move |e| {
            let snapshot = delta_kernel::Snapshot::builder_for(&root)
                .at_version(6)
                .build(e)
                .unwrap();
            snapshot.checkpoint(e, None).unwrap();
        }))
        .unwrap();
        let log = env.engine.table_root().join("_delta_log/").unwrap();
        for version in 0..4 {
            let file = log.join(&format!("{version:020}.json")).unwrap();
            std::fs::remove_file(file.to_file_path().unwrap()).unwrap();
        }
        let e = env.block_on(old.next()).map(|_| ()).unwrap_err();
        assert_eq!(class(&e), ErrorClass::KrishivSubscriptionExpired, "{e}");
    }
}

/// Sets the modification time of `cdf/basic`'s commit `i` to `seconds[i]` past 2026-01-01.
fn commit_times(env: &Env, seconds: [i64; 7]) {
    let base = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap();
    for (v, after) in seconds.into_iter().enumerate() {
        std::fs::File::options()
            .write(true)
            .open(env.dir.join(format!("_delta_log/{v:020}.json")))
            .unwrap()
            .set_modified((base + Duration::seconds(after)).into())
            .unwrap();
    }
}

/// Without in-commit timestamps a commit's time is its file's modification time, which the
/// kernel makes increasing: of two commits at one instant the later one reads as 1 ms after.
/// (The kernel does this over the whole visible history; delta-spark's
/// `monotonizeCommitTimestamps` over the listed range only, so after log cleanup they can
/// differ.)
#[test]
fn delta_cdf_commits_at_one_modification_time() {
    let env = Env::fixture("cdf/basic");
    commit_times(&env, [0, 10, 10, 20, 30, 40, 50]);
    let versions = |start: &str, end: &str| {
        let bound = |ms: &str| {
            ChangeBound::parse_timestamp(&format!("2026-01-01 00:00:{ms}"), &UTC, 0).unwrap()
        };
        let range = ChangeRange {
            start: bound(start),
            end: Some(bound(end)),
            zone: UTC,
        };
        let (_, batches) = read(&env, range).unwrap();
        let mut seen = std::collections::BTreeSet::new();
        for b in &batches {
            let column = b.column_by_name("_commit_version").unwrap();
            seen.extend(column.as_primitive::<Int64Type>().values().iter().copied());
        }
        seen.into_iter().collect::<Vec<_>>()
    };
    assert_eq!(versions("10.000", "10.000"), [1]);
    assert_eq!(versions("10.001", "10.001"), [2]);
    assert_eq!(versions("10.000", "10.001"), [1, 2]);
}
