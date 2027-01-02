// SPDX-License-Identifier: Apache-2.0
//! SQL `USING name` replayed against Spark 4.2.0 with a PySpark data source
//! (`tests/fixtures/spark-4.2.0/sdk-using.json`, `tests/scripts/gen_sdk_using_goldens.py`), with
//! the deliberate differences of `design/0.4-sdk-using.md`; and the access policy asked before a
//! connector is opened.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{
    BoxFuture, BoxStream, CommitError, CommitMessage, CommitSemantics, Connector, ConnectorError,
    ConnectorVersion, OpenRequest, Partition, PlanContext, ReadContext, ReadTask, ScanPlan,
    ScanRequest, Table, TaskWriter, Write, WriteCapabilities, WriteContext, WriteHandle, WriteMode,
    WriteRequest,
};
use krishiv_session::{DenyAll, Principal, PrincipalKind, Session};
use serde_json::Value;

const KEY: &str = "krishiv.experimental.connectorSdk";

/// What reached the connector.
#[derive(Debug, Default)]
struct Journal {
    opens: AtomicUsize,
    /// One `[overwrite, rows]` per commit.
    commits: std::sync::Mutex<Vec<(bool, Vec<Value>)>>,
    pending: std::sync::Mutex<(bool, Vec<Value>)>,
}

/// The fixture's provider: `id BIGINT, opts STRING`, `n` rows (default 2), `opts` the options the
/// connector was opened with, as Python's `json.dumps(.., sort_keys=True)` prints them.
struct KRange(Arc<Journal>);

#[derive(Debug)]
struct KTable(Arc<Journal>, String, i64);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("opts", DataType::Utf8, true),
    ]))
}

impl Connector for KRange {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("krange")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        self.0.opens.fetch_add(1, Ordering::SeqCst);
        let seen: BTreeMap<&str, &str> = ["n", "extra", "password", "url", "path"]
            .into_iter()
            .filter_map(|k| match req.options.get(k)? {
                krishiv_connector_sdk::OptionValue::Plain(v) => Some((k, v.as_str())),
                _ => None,
            })
            .collect();
        let fields: Vec<String> = seen
            .iter()
            .map(|(k, v)| format!("{}: {}", Value::from(*k), Value::from(*v)))
            .collect();
        let n = seen.get("n").and_then(|n| n.parse().ok()).unwrap_or(2);
        let table = KTable(Arc::clone(&self.0), format!("{{{}}}", fields.join(", ")), n);
        Box::pin(async move { Ok(Arc::new(table) as Arc<dyn Table>) })
    }
}

impl Table for KTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        Box::pin(async { Ok(ScanPlan::new(vec![Partition::new(Vec::new())], true)) })
    }
    fn read<'a>(
        &'a self,
        _: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from((0..self.2).collect::<Vec<_>>())),
                Arc::new(StringArray::from_iter_values((0..self.2).map(|_| &self.1))),
            ],
        )
        .map_err(|e| ConnectorError::io(e.to_string()));
        Box::pin(async move {
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![batch]));
            Ok(s)
        })
    }
    fn capabilities(&self) -> WriteCapabilities {
        let mut c = WriteCapabilities::NONE;
        c.append = true;
        c.overwrite = true;
        c
    }
    fn begin_write<'a>(
        &'a self,
        req: &'a WriteRequest,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<(Box<dyn Write>, WriteHandle), ConnectorError>> {
        *self.0.pending.lock().unwrap() = (req.mode == WriteMode::Overwrite, Vec::new());
        let j = Arc::clone(&self.0);
        Box::pin(async move { Ok((Box::new(Job(j)) as Box<dyn Write>, WriteHandle::default())) })
    }
    fn task_writer<'a>(
        &'a self,
        _: &'a WriteHandle,
        _: u32,
        _: u32,
        _: WriteContext,
    ) -> BoxFuture<'a, Result<Box<dyn TaskWriter>, ConnectorError>> {
        let j = Arc::clone(&self.0);
        Box::pin(async move { Ok(Box::new(Task(j)) as Box<dyn TaskWriter>) })
    }
}

struct Job(Arc<Journal>);

impl Write for Job {
    fn commit_semantics(&self) -> CommitSemantics {
        CommitSemantics::Atomic
    }
    fn commit<'a>(
        &'a self,
        _: &'a str,
        _: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), CommitError>> {
        let done = std::mem::take(&mut *self.0.pending.lock().unwrap());
        self.0.commits.lock().unwrap().push(done);
        Box::pin(async { Ok(()) })
    }
    fn abort<'a>(
        &'a self,
        _: &'a str,
        _: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
    fn abort_task<'a>(&'a self, _: CommitMessage) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
}

struct Task(Arc<Journal>);

impl TaskWriter for Task {
    fn write<'a>(&'a mut self, b: RecordBatch) -> BoxFuture<'a, Result<(), ConnectorError>> {
        let rows = rows_of(&b);
        self.0.pending.lock().unwrap().1.extend(rows);
        Box::pin(async { Ok(()) })
    }
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<CommitMessage, ConnectorError>> {
        Box::pin(async { Ok(CommitMessage::default()) })
    }
    fn abort(self: Box<Self>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
}

/// The rows of an `(id)` or `(id, opts)` batch as the fixture writes them.
fn rows_of(b: &RecordBatch) -> Vec<Value> {
    (0..b.num_rows())
        .map(|i| {
            let cells = b.columns().iter().map(|c| {
                if c.is_null(i) {
                    Value::Null
                } else if let Some(a) = c.as_primitive_opt::<Int64Type>() {
                    Value::from(a.value(i))
                } else {
                    Value::from(match c.as_string_view_opt() {
                        Some(view) => view.value(i),
                        None => c.as_string::<i32>().value(i),
                    })
                }
            });
            Value::Array(cells.collect())
        })
        .collect()
}

fn session(j: &Arc<Journal>) -> Session {
    let s = Session::new().unwrap();
    s.with_connector(KRange(Arc::clone(j))).unwrap();
    s.conf().set(KEY, "true").unwrap();
    s
}

/// The rows of `sql`, sorted as the fixture sorts them.
fn run(s: &Session, sql: &str) -> Result<Vec<Value>, KrishivError> {
    let df = block_on(s.sql(sql))?;
    let batches = block_on(df.collect())?;
    let mut rows = Vec::new();
    if sql.starts_with("SELECT") {
        rows.extend(batches.iter().flat_map(rows_of));
        rows.sort_by_key(Value::to_string);
    }
    Ok(rows)
}

/// What a step must do here where it is not what Spark did.
enum Here {
    /// Fails with this error condition.
    Fails(&'static str),
    /// Succeeds; a `SELECT` returns `(id, opts)` with this `opts` in every row.
    Passes(&'static str),
    /// Not run here; the arm that returns it says why.
    Skipped,
}

const OPERATION: &str = "UNSUPPORTED_FEATURE.TABLE_OPERATION";

/// The deliberate differences (design, "Spark 4.2.0 results"), by case and step.
fn difference(case: &str, step: &str) -> Option<Here> {
    let select = step.starts_with("SELECT");
    Some(match (case, step) {
        // A column list must be the connector's schema; Spark accepts any and may fail on read.
        (c, _) if c.starts_with("view_columns_") || c.starts_with("table_columns_") => {
            match c.rsplit_once("columns_")?.1 {
                "match" | "other_case" if select => Here::Passes("{}"),
                "match" | "other_case" => return None,
                // The CREATE is refused.
                _ if select => Here::Skipped,
                "other_type" => Here::Fails("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"),
                _ => Here::Fails("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA"),
            }
        }
        // A stored table's options reach the connector; Spark does not pass them.
        ("table_infer", "SELECT * FROM t") => Here::Passes(r#"{"extra": "x", "n": "2"}"#),
        // Secrets are not stored.
        ("table_password_option", _) if step.starts_with("CREATE") => {
            Here::Fails("KRISHIV_UNSUPPORTED_FEATURE")
        }
        // A location, partitioning and buckets are refused.
        ("table_location" | "partitioned_by" | "clustered_by", _) if step.starts_with("CREATE") => {
            Here::Fails(OPERATION)
        }
        // Not run: the CREATE was refused; `spark.sql.sources.default` is not honoured for a
        // connector, so the default source stays parquet.
        (
            "table_password_option" | "table_location" | "partitioned_by" | "default_source_conf",
            _,
        ) => Here::Skipped,
        // A temporary view takes no insert.
        ("view_infer", _) if step.starts_with("INSERT") => {
            Here::Fails("UNSUPPORTED_INSERT.RDD_BASED")
        }
        // Spark's class for an unknown provider differs from the engine's.
        (c, _) if c.starts_with("unknown_") => Here::Fails("DATA_SOURCE_NOT_FOUND"),
        // The connector creates and changes its own tables.
        ("unsupported", s)
            if s.starts_with("CREATE TABLE c")
                || s.contains("REPLACE TABLE")
                || s.starts_with("CREATE TABLE l")
                || s.starts_with("ALTER TABLE t ADD") =>
        {
            Here::Fails(OPERATION)
        }
        _ => return None,
    })
}

fn condition(e: &KrishivError) -> &'static str {
    e.error_class().name()
}

#[test]
fn using_a_connector_does_what_spark_does_except_where_the_design_says() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.2.0/sdk-using.json");
    let golden: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut wrong = Vec::new();
    for (case, steps) in golden["cases"].as_object().unwrap() {
        // The DataFrame calls and registrations are in `connector_sdk.rs`.
        if case == "dataframe" || case.starts_with("register_") {
            continue;
        }
        let tmp = tempfile::tempdir().unwrap();
        let tmp = tmp.path().to_str().unwrap();
        let j = Arc::new(Journal::default());
        let s = session(&j);
        for step in steps.as_array().unwrap() {
            let written = step["step"].as_str().unwrap();
            let here = match difference(case, written) {
                // The same `SELECT` after a `DROP` fails in Spark, and here.
                Some(Here::Passes(_)) if step.get("rows").is_none() => None,
                here => here,
            };
            if let Some(Here::Skipped) = here {
                continue;
            }
            let got = run(&s, &written.replace("<tmp>", tmp));
            let commits = std::mem::take(&mut *j.commits.lock().unwrap());
            let fails = match &here {
                Some(Here::Fails(c)) => Some(*c),
                Some(_) => None,
                None => step.get("error").and_then(|e| e["condition"].as_str()),
            };
            match (got, fails) {
                (Err(e), Some(want)) if condition(&e) == want => {}
                (Err(e), want) => wrong.push(format!(
                    "{case}: {written}: want {want:?}, got {}: {e}",
                    condition(&e)
                )),
                (Ok(_), Some(want)) => wrong.push(format!("{case}: {written}: want {want}, ran")),
                (Ok(rows), None) => {
                    // The fixture writes the case's directory as `<tmp>`.
                    let rows: Vec<Value> = rows
                        .iter()
                        .filter_map(|r| {
                            serde_json::from_str(&r.to_string().replace(tmp, "<tmp>")).ok()
                        })
                        .collect();
                    if written.starts_with("SELECT") {
                        let mut want = step["rows"].as_array().unwrap().clone();
                        if let Some(Here::Passes(opts)) = here {
                            for row in &mut want {
                                row[1] = Value::from(opts);
                            }
                        }
                        if rows != want {
                            wrong.push(format!("{case}: {written}: want {want:?}, got {rows:?}"));
                        }
                    }
                    if written.starts_with("INSERT") {
                        let want = &step["writes"][0];
                        let want = (
                            want["overwrite"].as_bool().unwrap(),
                            want["rows"].as_array().unwrap().clone(),
                        );
                        if commits != [want.clone()] {
                            wrong.push(format!(
                                "{case}: {written}: wrote {commits:?}, want {want:?}"
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_denying_policy_is_asked_before_the_connector_is_opened() {
    let j = Arc::new(Journal::default());
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(DenyAll))
        .build()
        .unwrap();
    s.with_connector(KRange(Arc::clone(&j))).unwrap();
    s.conf().set(KEY, "true").unwrap();
    for sql in [
        "CREATE TABLE t USING krange",
        "CREATE TABLE IF NOT EXISTS t (id BIGINT, opts STRING) USING krange",
    ] {
        let error = run(&s, sql).unwrap_err();
        assert_eq!(
            condition(&error),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{sql}: {error}"
        );
    }
    assert_eq!(j.opens.load(Ordering::SeqCst), 0);
}
