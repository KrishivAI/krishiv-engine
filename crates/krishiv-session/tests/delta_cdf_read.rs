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

/// delta-spark refuses both starting keys (or both ending keys) on a table read, a catalog
/// table or ``delta.`path` `` (a V2 relation); `format("delta").load(path)` lets the version win.
/// The error names which pair it was, so swapping `starting` and `ending` fails.
#[test]
fn delta_cdf_both_range_keys_on_a_table_read() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    let path = t.path();
    for (options, which) in [
        (
            "'startingVersion' = '0', 'startingTimestamp' = '2020-01-01'",
            "starting",
        ),
        (
            "'startingVersion' = '0', 'endingVersion' = '1', 'endingTimestamp' = '2030-01-01'",
            "ending",
        ),
    ] {
        for from in ["t".to_owned(), format!("delta.`{path}`")] {
            let e = sql_error(
                &s,
                &format!("SELECT * FROM {from} WITH ('readChangeFeed' = 'true', {options})"),
            );
            assert_eq!(e.error_class().name(), "DELTA_MULTIPLE_CDC_BOUNDARY", "{e}");
            assert!(
                e.message_parameters().iter().any(|(_, v)| v == which),
                "{which}: {e} {:?}",
                e.message_parameters()
            );
        }
    }
    // A DataFrame read of the path carries a plan id but no SQL span: the version wins.
    let both = s
        .read()
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", "0")
        .option("startingTimestamp", "2999-01-01")
        .load([path.as_str()]);
    let version_only = s
        .read()
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", "0")
        .load([path.as_str()]);
    let count = |df: &DataFrame| -> usize {
        let batches = block_on(df.clone().collect()).unwrap();
        batches.iter().map(RecordBatch::num_rows).sum()
    };
    assert!(count(&version_only) > 0);
    assert_eq!(count(&both), count(&version_only));
    // An option set again under another case replaces the earlier one.
    let replaced = s
        .read()
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", "999")
        .option("startingversion", "0")
        .load([path.as_str()]);
    assert_eq!(count(&replaced), count(&version_only));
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

/// The function answers to its built-in qualified names and to no other qualifier.
#[test]
fn delta_cdf_builtin_qualified_names() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    let feed = count(&s, "SELECT count(*) FROM table_changes('t', 0)");
    assert!(feed > 0);
    for name in ["builtin.table_changes", "system.builtin.table_changes"] {
        let text = format!("SELECT count(*) FROM {name}('t', 0)");
        assert_eq!(count(&s, &text), feed, "{text}");
    }
    let e = sql_error(&s, "SELECT * FROM other.table_changes('t', 0)");
    assert_eq!(
        e.error_class().name(),
        "UNRESOLVABLE_TABLE_VALUED_FUNCTION",
        "{e}"
    );
}

/// Arguments `table_changes` does not take: a literal of a refused type names it, anything else
/// is refused by name.
#[test]
fn delta_cdf_refused_arguments() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    for (bound, shown) in [
        ("1Y", "ByteType"),
        ("1S", "ShortType"),
        ("1.5F", "FloatType"),
        ("1.5D", "DoubleType"),
        ("1.5BD", "DecimalType(2,1)"),
        ("X'01'", "BinaryType"),
        ("DATE'2020-01-01'", "DateType"),
        ("TIMESTAMP_NTZ'2020-01-01 00:00:00'", "TimestampNTZType"),
    ] {
        let e = sql_error(&s, &format!("SELECT * FROM table_changes('t', {bound})"));
        assert_eq!(
            e.error_class().name(),
            "DELTA_UNSUPPORTED_EXPRESSION",
            "{bound}: {e}"
        );
        assert!(e.to_string().contains(shown), "{bound}: {e}");
    }
    for function in ["table_changes", "table_changes_by_path"] {
        let e = sql_error(&s, &format!("SELECT * FROM {function}(1, 0)"));
        assert_eq!(
            e.error_class().name(),
            "DELTA_UNSUPPORTED_EXPRESSION",
            "{e}"
        );
        assert!(e.to_string().contains("IntegerType"), "{e}");
        let e = sql_error(&s, &format!("SELECT * FROM {function}(NULL, 0)"));
        assert!(e.to_string().contains("a NULL table"), "{e}");
        let e = sql_error(&s, &format!("SELECT * FROM {function}(upper('t'), 0)"));
        assert!(e.to_string().contains("not a string literal"), "{e}");
    }
    let e = sql_error(&s, "SELECT * FROM table_changes('t', TIMESTAMP'now')");
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(e.to_string().contains("TIMESTAMP 'now'"), "{e}");
}

fn register(s: &Session, name: &str, t: &Table) {
    block_on(async {
        s.sql(&format!(
            "CREATE TABLE {name} USING delta LOCATION '{}'",
            t.path()
        ))
        .await?
        .collect()
        .await
    })
    .unwrap();
}

fn run(s: &Session, text: &str) -> Vec<RecordBatch> {
    block_on(async { s.sql(text).await?.collect().await }).unwrap_or_else(|e| panic!("{text}: {e}"))
}

fn count(s: &Session, text: &str) -> i64 {
    run(s, text)[0]
        .column(0)
        .as_primitive::<Int64Type>()
        .value(0)
}

/// A view over the functions is read as any other: the calls in its text are rewritten before
/// they are qualified (a permanent view, a temporary one, one over another).
#[test]
fn delta_cdf_views_over_table_changes() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    let direct = count(&s, "SELECT count(*) FROM table_changes('t', 0)");
    assert!(direct > 0);
    run(&s, "CREATE VIEW pv AS SELECT * FROM table_changes('t', 0)");
    run(
        &s,
        "CREATE TEMPORARY VIEW tv AS SELECT * FROM table_changes('t', 0)",
    );
    run(&s, "CREATE VIEW nested AS SELECT * FROM pv");
    run(
        &s,
        "CREATE TEMPORARY VIEW sv AS SELECT * FROM t WITH ('readChangeFeed' = 'true', 'startingVersion' = '0')",
    );
    for view in ["pv", "tv", "nested", "sv"] {
        assert_eq!(
            count(&s, &format!("SELECT count(*) FROM {view}")),
            direct,
            "{view}"
        );
    }
}

/// A feed read with a range over a view or a `WITH` definition is refused, never answered with
/// the view's own rows; without a range a view drops the option, as Spark does.
#[test]
fn delta_cdf_over_a_view_is_refused() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    run(&s, "CREATE VIEW pv AS SELECT * FROM t");
    run(&s, "CREATE TEMPORARY VIEW tv AS SELECT * FROM t");
    run(&s, "CREATE GLOBAL TEMPORARY VIEW gv AS SELECT * FROM t");
    for text in [
        "SELECT * FROM table_changes('pv', 0)",
        "SELECT * FROM table_changes('tv', 0)",
        "SELECT * FROM table_changes('global_temp.gv', 0)",
        "SELECT * FROM tv WITH ('readChangeFeed' = 'true', 'startingVersion' = '0')",
        "WITH c AS (SELECT * FROM t) SELECT * FROM table_changes('c', 0)",
    ] {
        let error = sql_error(&s, text).to_string();
        assert!(
            error.contains("a change data feed read of a view"),
            "{text}: {error}"
        );
    }
    assert_eq!(
        count(
            &s,
            "SELECT count(*) FROM tv WITH ('readChangeFeed' = 'true')"
        ),
        count(&s, "SELECT count(*) FROM t")
    );
}

/// A call or a feed read inside a subquery expression (`IN`, `EXISTS`, scalar) is the read it
/// stands for; a table read both ways across the query is the documented refusal.
#[test]
fn delta_cdf_in_subqueries() {
    let (a, b) = (Table::copy("basic"), Table::copy("basic"));
    let s = session_with_table(&a);
    register(&s, "u", &b);
    let all = count(&s, "SELECT count(*) FROM u");
    let feed = count(&s, "SELECT count(*) FROM table_changes('t', 0)");
    assert_eq!(
        count(
            &s,
            "SELECT count(*) FROM u WHERE id IN (SELECT id FROM table_changes('t', 0))"
        ),
        all
    );
    assert_eq!(
        count(
            &s,
            "SELECT count(*) FROM u WHERE EXISTS (SELECT 1 FROM table_changes('t', 0))"
        ),
        all
    );
    assert_eq!(
        count(&s, "SELECT (SELECT count(*) FROM table_changes('t', 0))"),
        feed
    );
    assert_eq!(
        count(
            &s,
            "SELECT (SELECT count(*) FROM t WITH ('readChangeFeed' = 'true', 'startingVersion' = '0'))"
        ),
        feed
    );
    // The same table as a feed and as a table: refused by name, not as a changed schema.
    for text in [
        "SELECT id FROM table_changes('t', 0) WHERE id IN (SELECT id FROM t)",
        "SELECT id FROM t WHERE id IN (SELECT id FROM table_changes('t', 0))",
    ] {
        let e = sql_error(&s, text);
        assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
        assert!(e.to_string().contains("as a change feed and again"), "{e}");
    }
    // A SQL function's body is expanded at Bind, after the feed reads are recorded: its plain
    // read of the fed table is the same conflict, and gets the same refusal.
    block_on(s.sql("CREATE TEMPORARY FUNCTION rows_of_t() RETURN (SELECT count(*) FROM t)"))
        .unwrap();
    let e = sql_error(&s, "SELECT rows_of_t() FROM table_changes('t', 0)");
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(e.to_string().contains("as a change feed and again"), "{e}");
}

/// A name a `WITH` defines is no table read: a CTE named as the table it reads the feed of.
#[test]
fn delta_cdf_cte_named_as_the_table() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    let feed = count(&s, "SELECT count(*) FROM table_changes('t', 0)");
    for name in ["t", "default.t"] {
        let text =
            format!("WITH t AS (SELECT * FROM table_changes('{name}', 0)) SELECT count(*) FROM t");
        assert_eq!(count(&s, &text), feed, "{text}");
    }
}

/// `table_changes('default.t', ..)` beside another namespace's `t` are two tables.
#[test]
fn delta_cdf_two_namespaces() {
    let (a, b) = (Table::copy("basic"), Table::copy("basic"));
    let s = session_with_table(&a);
    run(&s, "CREATE DATABASE db2");
    register(&s, "db2.t", &b);
    // The fixture's last commit deletes every row, so only `db2.t` has one after this insert.
    run(&s, "INSERT INTO db2.t VALUES (1, 'z', 0)");
    let n = count(
        &s,
        "SELECT count(*) FROM table_changes('default.t', 0) a JOIN db2.t b USING (id)",
    );
    let changes_of_1 = count(
        &s,
        "SELECT count(*) FROM table_changes('default.t', 0) WHERE id = 1",
    );
    assert!(changes_of_1 > 0);
    assert_eq!(n, changes_of_1);
}

/// `TIMESTAMP` bounds: the no-zone type under `spark.sql.timestampType`, the special words, and
/// the millisecond cut (`providedTimestamp` of the error shows the cut value).
#[test]
fn delta_cdf_timestamp_bounds() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    let e = sql_error(
        &s,
        "SELECT * FROM table_changes('t', 0, TIMESTAMP'2030-01-01 00:00:00.123456')",
    );
    // An end timestamp after the latest commit.
    let shown: Vec<&String> = e.message_parameters().iter().map(|(_, v)| v).collect();
    assert!(
        shown
            .iter()
            .any(|v| v.contains("2030-01-01 00:00:00.123") && !v.contains("123456")),
        "{e} {shown:?}"
    );
    for word in ["now", "today", "yesterday", "tomorrow", "epoch"] {
        let e = sql_error(
            &s,
            &format!("SELECT * FROM table_changes('t', 0, TIMESTAMP'{word}')"),
        );
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{word}: {e}"
        );
    }
    s.conf()
        .set("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .unwrap();
    let e = sql_error(
        &s,
        "SELECT * FROM table_changes('t', TIMESTAMP'2020-01-01 00:00:00')",
    );
    assert_eq!(
        e.error_class().name(),
        "DELTA_UNSUPPORTED_EXPRESSION",
        "{e}"
    );
    assert!(
        e.message_parameters()
            .iter()
            .any(|(_, v)| v == "TimestampNTZType"),
        "{e}"
    );
}

/// Each type delta-spark refuses, with the parameters it prints.
#[test]
fn delta_cdf_refused_bound_types_by_type() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    for (literal, scala) in [
        ("DATE'2020-01-01'", "DateType"),
        ("TIMESTAMP_NTZ'2020-01-01 00:00:00'", "TimestampNTZType"),
        ("1Y", "ByteType"),
        ("1S", "ShortType"),
    ] {
        let e = sql_error(&s, &format!("SELECT * FROM table_changes('t', {literal})"));
        assert_eq!(
            e.error_class().name(),
            "DELTA_UNSUPPORTED_EXPRESSION",
            "{literal}: {e}"
        );
        let shown: Vec<&str> = e
            .message_parameters()
            .iter()
            .map(|(_, v)| v.as_str())
            .collect();
        assert!(shown.contains(&scala), "{literal}: {shown:?}");
        assert!(shown.contains(&"starting option"), "{literal}: {shown:?}");
        assert!(
            shown.contains(&"IntegerType,LongType,StringType,TimestampType"),
            "{literal}: {shown:?}"
        );
    }
}

/// One permanent table read as the same feed under two spellings of its name.
#[test]
fn delta_cdf_table_name_in_two_cases() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    let one = count(&s, "SELECT count(*) FROM table_changes('t', 0)");
    let both = count(
        &s,
        "SELECT count(*) FROM (SELECT * FROM table_changes('t', 0) \
         UNION ALL SELECT * FROM table_changes('T', 0))",
    );
    assert_eq!(both, 2 * one);
}

/// Under case-sensitive analysis a `WITH` named `T` does not hide the table `t`, so its feed is
/// recorded and the plain read beside it is the conflict.
#[test]
fn delta_cdf_cte_shadowing_follows_case_sensitivity() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    s.conf().set("spark.sql.caseSensitive", "true").unwrap();
    let e = sql_error(
        &s,
        "WITH T AS (SELECT 1) SELECT * FROM table_changes('t', 0), t",
    );
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(e.to_string().contains("as a change feed and again"), "{e}");
}

/// `spark.read.option(..).table(name)` reads a catalog table with the option, as `load(path)`
/// reads the same log with it: none is dropped (SC-13).
#[test]
fn delta_reader_options_reach_a_table_read_by_name() {
    let t = Table::copy("basic");
    let s = session_with_table(&t);
    let rows = |frame: DataFrame| {
        let batches = block_on(frame.collect())?;
        Ok::<_, KrishivError>(batches.iter().map(RecordBatch::num_rows).sum::<usize>())
    };
    let latest = rows(s.read().table("t")).unwrap();
    // Time travel is refused both ways, whether or not the version exists; the change feed reads.
    for (key, value, refused) in [
        ("versionAsOf", "1", true),
        ("VERSIONASOF", "1", true),
        ("timestampAsOf", "2020-01-01 00:00:00", true),
        ("versionAsOf", "99", true),
        ("readChangeFeed", "true", false),
    ] {
        let feed = key == "readChangeFeed";
        let both = |r: krishiv_session::DataFrameReader| {
            let r = r.option(key, value);
            if feed {
                r.option("startingVersion", "0")
            } else {
                r
            }
        };
        let by_name = rows(both(s.read()).table("t"));
        let by_path = rows(both(s.read().format("delta")).load([t.path()]));
        match (by_name, by_path) {
            (Ok(name), Ok(path)) if !refused => {
                assert_eq!(name, path, "{key}={value}");
                assert_ne!(name, latest, "{key}={value} must not read the latest rows");
            }
            (Err(name), Err(path)) if refused => {
                // By name the catalog table is refused as the SQL clause on it is; by path the
                // Delta reader says it does not travel yet.
                assert_eq!(
                    name.error_class().name(),
                    "UNSUPPORTED_FEATURE.TIME_TRAVEL",
                    "{key}={value}: {name}"
                );
                assert_eq!(
                    path.error_class().name(),
                    "KRISHIV_UNSUPPORTED_FEATURE",
                    "{key}={value}: {path}"
                );
            }
            (name, path) => panic!("{key}={value}: by name {name:?}, by path {path:?}"),
        }
    }
}

/// The feed of a table Krishiv wrote with decimals of every carrier, also inside an array and a struct: reading
/// it failed with "Expected Decimal128(15, 2), got Decimal64(15, 2)", for a removed file as for an added one.
#[test]
fn delta_cdf_reads_decimals_of_every_precision() {
    let s = session();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t").to_string_lossy().into_owned();
    run(
        &s,
        &format!(
            "CREATE TABLE dec_feed USING delta PARTITIONED BY (p) LOCATION '{path}' \
             TBLPROPERTIES (delta.enableChangeDataFeed = true) AS \
             SELECT CAST(d AS DECIMAL(5, 2)) AS a, CAST(d AS DECIMAL(15, 2)) AS b, \
             CAST(d AS DECIMAL(30, 2)) AS c, array(CAST(d AS DECIMAL(15, 2)), NULL) AS l, \
             named_struct('x', CAST(d AS DECIMAL(5, 2))) AS n, p \
             FROM VALUES (1.25, 1), (-7.50, 2), (NULL, 2) AS v(d, p)"
        ),
    );
    run(&s, "DELETE FROM dec_feed WHERE p = 2");
    let got: Vec<String> = run(
        &s,
        "SELECT concat_ws('|', _commit_version, _change_type, coalesce(CAST(a AS STRING), 'null'), \
         coalesce(CAST(b AS STRING), 'null'), coalesce(CAST(c AS STRING), 'null'), CAST(l AS STRING), \
         CAST(n AS STRING)) AS r FROM table_changes('dec_feed', 0) ORDER BY r",
    )
    .iter()
    .flat_map(|b| {
        (0..b.num_rows())
            .map(|r| cell(b.column(0), r).as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    })
    .collect();
    assert_eq!(
        got,
        [
            "0|insert|-7.50|-7.50|-7.50|[-7.50, null]|{-7.50}",
            "0|insert|1.25|1.25|1.25|[1.25, null]|{1.25}",
            "0|insert|null|null|null|[null, null]|{null}",
            "1|delete|-7.50|-7.50|-7.50|[-7.50, null]|{-7.50}",
            "1|delete|null|null|null|[null, null]|{null}",
        ]
    );
}
