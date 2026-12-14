// SPDX-License-Identifier: Apache-2.0
//! `spark.read.format("delta").option("readChangeFeed", "true")` through the session (feature
//! `delta`, P4-T026) against delta-spark 4.4.1's answers (`tests/fixtures/delta-4.4.1/cdf/CDF.json`,
//! Spark 4.2.0, generated in UTC): every `readChangeFeed` read of the oracle, a projection with a
//! filter above the feed, and a query reading a table and its feed together.
#![cfg(test)]

use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{DataFrame, Session};
use serde_json::{Map, Value};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/delta-4.4.1")
}

fn golden() -> Value {
    serde_json::from_slice(&std::fs::read(fixtures().join("cdf/CDF.json")).unwrap()).unwrap()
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

/// An oracle table copied to a temporary directory.
struct Table {
    _tmp: tempfile::TempDir,
    dir: PathBuf,
}

impl Table {
    fn copy(name: &str) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        copy_dir(&fixtures().join("cdf").join(name), &dir);
        Self { _tmp: tmp, dir }
    }

    fn path(&self) -> String {
        self.dir.to_string_lossy().into_owned()
    }
}

/// A session in the zone the oracle ran in.
fn session() -> Session {
    let s = Session::new().unwrap();
    s.conf().set("spark.sql.session.timeZone", "UTC").unwrap();
    s
}

/// `text` with `{ts:N}` / `{ts:N+1ms}` replaced by `table`'s commit timestamps
/// (`2026-12-09T21:18:31.755000+00:00` → `2026-12-09 21:18:31.755000`).
fn expand(text: &str, table: &Value) -> String {
    let mut text = text.to_owned();
    let Some(stamps) = table["commit_timestamps"].as_object() else {
        return text;
    };
    for (v, iso) in stamps {
        let iso = iso.as_str().unwrap().strip_suffix("+00:00").unwrap();
        let (date, time) = iso.split_once('T').unwrap();
        let (secs, frac) = time.split_once('.').unwrap();
        let micros: u32 = frac.parse().unwrap();
        assert!(micros < 999_000, "{iso}: a +1ms carry");
        text = text.replace(
            &format!("{{ts:{v}+1ms}}"),
            &format!("{date} {secs}.{:06}", micros + 1_000),
        );
        text = text.replace(&format!("{{ts:{v}}}"), &format!("{date} {secs}.{frac}"));
    }
    text
}

fn feed(s: &Session, path: &str, options: &Map<String, Value>, table: &Value) -> DataFrame {
    let mut reader = s.read().format("delta").option("readChangeFeed", "true");
    for (k, v) in options {
        reader = reader.option(k, &expand(v.as_str().unwrap(), table));
    }
    reader.load([path])
}

fn cell(a: &dyn Array, r: usize) -> Value {
    if a.is_null(r) {
        return Value::Null;
    }
    match a.data_type() {
        ArrowType::Int64 => a.as_primitive::<Int64Type>().value(r).into(),
        ArrowType::Int32 => a.as_primitive::<Int32Type>().value(r).into(),
        ArrowType::Utf8 => a.as_string::<i32>().value(r).into(),
        ArrowType::Utf8View => a.as_string_view().value(r).into(),
        ArrowType::Timestamp(_, _) => {
            let micros = a.as_primitive::<TimestampMicrosecondType>().value(r);
            serde_json::json!({ "timestamp": iso_micros(micros) })
        }
        other => panic!("no oracle form for {other}"),
    }
}

/// `2026-12-09T21:19:13.256000` for UTC microseconds (the oracle's naive ISO form).
fn iso_micros(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Civil from days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{frac:06}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// The rows of `fields`, sorted (Spark's row order is not part of the answer).
fn rows(batches: &[RecordBatch], fields: &[Value]) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    for b in batches {
        let cols: Vec<_> = fields
            .iter()
            .map(|f| b.column_by_name(f.as_str().unwrap()).unwrap())
            .collect();
        for r in 0..b.num_rows() {
            out.push(cols.iter().map(|c| cell(c.as_ref(), r)).collect());
        }
    }
    out.sort_by_key(|r| serde_json::to_string(r).unwrap());
    out
}

fn sorted(rows: &Value) -> Vec<Vec<Value>> {
    let mut out: Vec<Vec<Value>> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_array().unwrap().clone())
        .collect();
    out.sort_by_key(|r| serde_json::to_string(r).unwrap());
    out
}

fn check(
    id: &str,
    q: &Value,
    got: Result<Vec<RecordBatch>, KrishivError>,
    schema: &[String],
    dir: &str,
) {
    match (&q["error"], got) {
        (Value::Null, Ok(batches)) => {
            let want: Vec<&str> = q["schema"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c[0].as_str().unwrap())
                .collect();
            assert_eq!(schema, want, "{id}: columns");
            let fields = q["fields"].as_array().unwrap();
            assert_eq!(rows(&batches, fields), sorted(&q["rows"]), "{id}: rows");
            for b in &batches {
                // A projection may leave it out.
                if let Some(ts) = b.column_by_name("_commit_timestamp") {
                    assert_eq!(ts.null_count(), 0, "{id}: _commit_timestamp");
                }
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
fn delta_cdf_reads_match_delta_spark() {
    let golden = golden();
    let mut checked = 0;
    for (id, q) in golden["queries"].as_object().unwrap() {
        if q["kind"] != "read" {
            continue;
        }
        let name = q["table"].as_str().unwrap();
        let t = Table::copy(name);
        let s = session();
        let df = feed(
            &s,
            &t.path(),
            q["options"].as_object().unwrap(),
            &golden["tables"][name],
        );
        let got = block_on(async {
            let schema = df.schema().await?;
            let batches = df.collect().await?;
            Ok::<_, KrishivError>((schema, batches))
        });
        let (schema, got) = match got {
            Ok((schema, batches)) => (
                schema.fields().iter().map(|f| f.name().clone()).collect(),
                Ok(batches),
            ),
            Err(e) => (Vec::new(), Err(e)),
        };
        check(id, q, got, &schema, &format!("file:{}", t.path()));
        checked += 1;
    }
    assert_eq!(checked, 13);
}

/// The oracle's `projection` query (`SELECT id, _change_type FROM table_changes('{t}', 1) WHERE
/// v > 20`) as a DataFrame over the read.
#[test]
fn delta_cdf_read_projected_and_filtered() {
    let golden = golden();
    let q = &golden["queries"]["projection"];
    let t = Table::copy("basic");
    let s = session();
    let mut options = Map::new();
    options.insert("startingVersion".to_owned(), "1".into());
    let df = feed(&s, &t.path(), &options, &Value::Null)
        .filter_expr("v > 20")
        .unwrap()
        .select_expr(["id", "_change_type"])
        .unwrap();
    let batches = block_on(df.collect()).unwrap();
    assert_eq!(batches[0].num_columns(), 2);
    let fields = q["fields"].as_array().unwrap();
    assert_eq!(rows(&batches, fields), sorted(&q["rows"]));
}

/// A table and its feed in one query: two reads of one root, one snapshot and one feed.
#[test]
fn delta_cdf_read_beside_the_table() {
    let t = Table::copy("partitioned");
    let s = session();
    block_on(
        s.read()
            .format("delta")
            .load([t.path()])
            .create_temp_view("cur"),
    )
    .unwrap();
    let mut options = Map::new();
    options.insert("startingVersion".to_owned(), "0".into());
    block_on(feed(&s, &t.path(), &options, &Value::Null).create_temp_view("changes")).unwrap();
    let got = block_on(async {
        s.sql("SELECT count(*) FROM cur JOIN changes USING (id) WHERE _change_type = 'insert'")
            .await?
            .collect()
            .await
    })
    .unwrap();
    let n = got[0].column(0).as_primitive::<Int64Type>().value(0);
    // The one live row (id 2) and its one insert (version 1).
    assert_eq!(n, 1);
}

/// Without `readChangeFeed` the range options are refused by name, never ignored; a value
/// other than `true`/`false` too.
#[test]
fn delta_cdf_options_without_the_feed_are_refused() {
    let t = Table::copy("basic");
    let s = session();
    let e = block_on(
        s.read()
            .format("delta")
            .option("startingVersion", "1")
            .load([t.path()])
            .collect(),
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    let e = block_on(
        s.read()
            .format("delta")
            .option("readChangeFeed", "yes")
            .option("startingVersion", "1")
            .load([t.path()])
            .collect(),
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
}

/// Every SQL query of the oracle (`table_changes`, `table_changes_by_path`): `{t}` is a catalog
/// table `USING delta LOCATION` over the copied table, `{p}` its path.
#[test]
fn delta_cdf_sql_matches_delta_spark() {
    let golden = golden();
    let mut checked = 0;
    for (id, q) in golden["queries"].as_object().unwrap() {
        if q["kind"] != "sql" {
            continue;
        }
        let name = q["table"].as_str().unwrap();
        let t = Table::copy(name);
        let s = session();
        block_on(async {
            s.sql(&format!(
                "CREATE TABLE t USING delta LOCATION '{}'",
                t.path()
            ))
            .await?
            .collect()
            .await
        })
        .unwrap();
        let text = expand(q["sql"].as_str().unwrap(), &golden["tables"][name])
            .replace("{t}", "t")
            .replace("{p}", &t.path());
        let got = block_on(async {
            let df = s.sql(&text).await?;
            let schema = df.schema().await?;
            let batches = df.collect().await?;
            Ok::<_, KrishivError>((schema, batches))
        });
        let (schema, got) = match got {
            Ok((schema, batches)) => (
                schema.fields().iter().map(|f| f.name().clone()).collect(),
                Ok(batches),
            ),
            Err(e) => (Vec::new(), Err(e)),
        };
        check(id, q, got, &schema, &t.path());
        checked += 1;
    }
    assert_eq!(checked, 23);
}

/// A catalog table read as a feed by options (`FROM t WITH ('readChangeFeed' = ..)`) has the
/// feed's columns too; one query reading the same table as a feed and as a table is refused by
/// name.
#[test]
fn delta_cdf_catalog_table_reads() {
    let t = Table::copy("basic");
    let s = session();
    block_on(async {
        s.sql(&format!(
            "CREATE TABLE t USING delta LOCATION '{}'",
            t.path()
        ))
        .await?
        .collect()
        .await
    })
    .unwrap();
    let schema = block_on(async {
        s.sql("SELECT * FROM t WITH ('readChangeFeed' = 'true', 'startingVersion' = '0')")
            .await?
            .schema()
            .await
    })
    .unwrap();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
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
    let e = block_on(async {
        s.sql("SELECT * FROM t JOIN table_changes('t', 0) USING (id)")
            .await?
            .collect()
            .await
    })
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
}

/// A session with the oracle table `basic` registered as `t`.
fn session_with_table(t: &Table) -> Session {
    let s = session();
    block_on(async {
        s.sql(&format!(
            "CREATE TABLE t USING delta LOCATION '{}'",
            t.path()
        ))
        .await?
        .collect()
        .await
    })
    .unwrap();
    s
}

fn sql_error(s: &Session, text: &str) -> KrishivError {
    block_on(async { s.sql(text).await?.collect().await }).unwrap_err()
}

/// delta-spark refuses both starting keys (or both ending keys) on a table read; a read by
/// path lets the version win.
#[test]
fn delta_cdf_both_range_keys_on_a_table_read() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    for options in [
        "'startingVersion' = '0', 'startingTimestamp' = '2020-01-01'",
        "'startingVersion' = '0', 'endingVersion' = '1', 'endingTimestamp' = '2030-01-01'",
    ] {
        let e = sql_error(
            &s,
            &format!("SELECT * FROM t WITH ('readChangeFeed' = 'true', {options})"),
        );
        assert_eq!(e.error_class().name(), "DELTA_MULTIPLE_CDC_BOUNDARY", "{e}");
    }
}

/// A `table_changes` bound of a type delta-spark does not take (`BOOLEAN`) is
/// `DELTA_UNSUPPORTED_EXPRESSION`; a non-literal bound is refused by name.
#[test]
fn delta_cdf_refused_bound_types() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    let e = sql_error(&s, "SELECT * FROM table_changes('t', true)");
    assert_eq!(
        e.error_class().name(),
        "DELTA_UNSUPPORTED_EXPRESSION",
        "{e}"
    );
    let e = sql_error(&s, "SELECT * FROM table_changes('t', rand())");
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
}
