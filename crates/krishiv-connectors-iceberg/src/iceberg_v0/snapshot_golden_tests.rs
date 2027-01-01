// SPDX-License-Identifier: Apache-2.0
//! The Spark + Iceberg 1.12.0 goldens of `snapshot` (`tests/fixtures/iceberg-1.12.0/snapshot-migrate/`) replayed
//! through Krishiv's procedure: each scenario's source folder copied to a temporary warehouse, every `CALL` run in
//! order against a catalog that stages the new table, and the result, the errors and the table compared with Java's.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64};
use std::sync::{Arc, Mutex};

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, TableColumn};
use krishiv_plan::procedure::{
    AbsentSource, ProcedureContext, ProcedureSource, ProcedureValue as V,
};
use krishiv_types::DataType;
use serde_json::{Map, Value, json};

use super::add_files_golden_tests::{
    SOURCE, arguments, files, fixtures, metadata, now_ms, parens, result_rows,
};
use super::commit::{CommitClock, CommitTable};
use super::commit_tests::TestClock;
use super::maintenance::snapshot::NewTable;
use super::maintenance::{ProcedureTables, SiblingLocations, procedure};
use super::procedure_golden_tests::{Hadoop, copy_dir, real, serve, split_top, unquote};
use super::provider_tests::{Env, provider_session, render};
use super::table::IcebergTable;
use crate::plan::VersionSpec;

/// A catalog without tables that stages one: it exists once its first snapshot is committed.
pub(super) struct Staging {
    pub(super) env: Arc<Env>,
    pub(super) root: PathBuf,
    clock: Arc<TestClock>,
    staged: Mutex<Option<Arc<Hadoop>>>,
}

impl std::fmt::Debug for Staging {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Staging").finish_non_exhaustive()
    }
}

impl Staging {
    pub(super) fn new() -> Arc<Self> {
        // Any table: only its warehouse is used.
        let (env, served, _) = serve(
            &metadata("(id bigint, v string) USING iceberg", None),
            now_ms(),
        );
        Arc::new(Self {
            env,
            root: served.root().to_owned(),
            clock: Arc::new(TestClock {
                now: AtomicI64::new(now_ms()),
                waits: Mutex::new(Vec::new()),
                max_jitter: AtomicBool::new(false),
            }),
            staged: Mutex::new(None),
        })
    }

    /// The table a call staged last, committed or not.
    pub(super) fn staged(&self) -> Option<Arc<Hadoop>> {
        self.staged.lock().unwrap().clone()
    }

    /// The table, when a commit made it.
    pub(super) fn created(&self) -> Option<Arc<Hadoop>> {
        self.staged()
            .filter(|t| t.metadata().current_snapshot().is_some())
    }

    async fn load(&self, catalog: &Arc<Hadoop>) -> Result<IcebergTable, KrishivError> {
        Ok(
            IcebergTable::load(&self.env.reg, &catalog.location(), "ns", "t")
                .await?
                .with_committer(Arc::clone(catalog) as Arc<dyn CommitTable>)
                .with_clock(Arc::clone(&self.clock) as Arc<dyn CommitClock>),
        )
    }
}

impl ProcedureTables for Staging {
    fn open<'a>(&'a self, _name: &'a str) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        Box::pin(async {
            let catalog = self.created().expect("a table that was made");
            self.load(&catalog).await
        })
    }

    fn sibling_locations<'a>(
        &'a self,
        _name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SiblingLocations>, KrishivError>> {
        Box::pin(async { Ok(Some(Vec::new())) })
    }

    fn stage_table<'a>(
        &'a self,
        _name: &'a str,
        table: NewTable,
    ) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        Box::pin(async move {
            let location = match &table.location {
                Some(l) if l.starts_with('/') => format!("file:{l}"),
                Some(l) => l.trim_end_matches('/').to_owned(),
                None => "file:/wh/db/dst".to_owned(),
            };
            let dir = real(&self.root, &location).join("metadata");
            std::fs::create_dir_all(&dir).unwrap();
            let meta = serde_json::to_vec(&table_metadata(&table, &location)).unwrap();
            std::fs::write(dir.join("v1.metadata.json"), meta).unwrap();
            std::fs::write(dir.join("version-hint.text"), "1").unwrap();
            let catalog = Hadoop::open(&self.root, &location);
            *self.staged.lock().unwrap() = Some(Arc::clone(&catalog));
            self.load(&catalog).await
        })
    }
}

/// The first metadata of `table`, as Java's `TableMetadata.newTableMetadata` makes it.
fn table_metadata(table: &NewTable, location: &str) -> Value {
    let mut properties = table.properties.clone();
    let version: i64 = properties
        .remove("format-version")
        .unwrap()
        .parse()
        .unwrap();
    properties
        .entry("write.parquet.compression-codec".to_owned())
        .or_insert_with(|| "zstd".to_owned());
    let fields: Vec<Value> = (1..)
        .zip(&table.columns)
        .map(|(id, c): (i32, _)| {
            let data_type = match c.data_type {
                DataType::Long => "long",
                DataType::Integer => "int",
                DataType::String => "string",
                ref other => panic!("no column of {other:?}"),
            };
            let mut field =
                json!({"id": id, "name": c.name, "required": !c.nullable, "type": data_type});
            if let Some(doc) = table.column_comments.get(&c.name) {
                field["doc"] = json!(doc);
            }
            field
        })
        .collect();
    let spec: Vec<Value> = (1000..)
        .zip(&table.partition_columns)
        .map(|(id, p): (i32, _)| {
            let at = table
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(p));
            json!({"field-id": id, "name": p, "source-id": at.unwrap() + 1, "transform": "identity"})
        })
        .collect();
    let schema = json!({"type": "struct", "schema-id": 0, "fields": fields});
    let mut meta = json!({
        "format-version": version,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-updated-ms": now_ms() - 1000,
        "last-column-id": table.columns.len(),
        "schemas": [schema],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": spec}],
        "default-spec-id": 0,
        "last-partition-id": 999 + table.partition_columns.len(),
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "properties": properties,
        "snapshots": [],
    });
    if version == 1 {
        meta["schema"] = schema;
        meta["partition-spec"] = json!(spec);
    } else {
        meta["last-sequence-number"] = json!(0);
    }
    if version == 3 {
        meta["next-row-id"] = json!(0);
    }
    meta
}

/// The text between quotes after `key` in `sql`.
fn quoted_after<'a>(sql: &'a str, key: &str) -> Option<&'a str> {
    let rest = &sql[sql.find(key)? + key.len()..];
    let rest = &rest[rest.find('\'')? + 1..];
    rest.split('\'').next()
}

/// `%XX` decoded, as Hive reads a partition folder's name.
fn unescape(text: &str) -> String {
    let mut out = Vec::new();
    let mut bytes = text.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let hex = [bytes.next().unwrap(), bytes.next().unwrap()];
            let hex = std::str::from_utf8(&hex).unwrap();
            out.push(u8::from_str_radix(hex, 16).unwrap());
        } else {
            out.push(b);
        }
    }
    String::from_utf8(out).unwrap()
}

/// The partition folders under `dir`, `depth` levels down: the values and the folder.
fn partitions(dir: &std::path::Path, depth: usize) -> Vec<(Vec<(String, String)>, String)> {
    if depth == 0 {
        return vec![(Vec::new(), String::new())];
    }
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let folder = entry.unwrap().file_name().into_string().unwrap();
        let Some((key, value)) = folder.split_once('=') else {
            continue;
        };
        for (values, below) in partitions(&dir.join(&folder), depth - 1) {
            let mut all = vec![(key.to_owned(), unescape(value))];
            all.extend(values);
            out.push((all, format!("/{folder}{below}")));
        }
    }
    out.sort();
    out
}

/// The source table that the scenario's setup made, its files copied under `root`.
#[expect(
    clippy::unwrap_in_result,
    reason = "test helper: `None` is a scenario without a source, any error a test failure"
)]
pub(super) fn source(setup: &[Value], ns: &str, root: &std::path::Path) -> Option<ProcedureSource> {
    let mut made: Option<ProcedureSource> = None;
    for line in setup.iter().map(|l| l.as_str().unwrap()) {
        if line.starts_with("CREATE VIEW spark_catalog.$n.src ") {
            made = Some(ProcedureSource::new(String::new(), None).with_definition(
                format!("{ns}.src"),
                Vec::new(),
                BTreeMap::new(),
                BTreeMap::new(),
            ));
        } else if line.starts_with("CREATE TABLE spark_catalog.$n.src ") {
            made = Some(created_source(line, ns, root));
        } else if line.ends_with(" RECOVER PARTITIONS") {
            let table = made.take().unwrap();
            let names = table.partition_columns.clone();
            let found = partitions(&real(root, &table.location), names.len())
                .into_iter()
                .map(|(values, folder)| (values, format!("{}{folder}", table.location)))
                .collect();
            made = Some(table.with_partitions(names, found));
        } else if let Some(folder) = line.strip_prefix("rm $s") {
            std::fs::remove_dir_all(real(root, &format!("{SOURCE}{folder}"))).unwrap();
        } else {
            // `snapshot_names` makes Iceberg tables whose names its calls give.
            assert!(line.contains("USING iceberg"), "unknown setup: {line}");
        }
    }
    made
}

fn created_source(line: &str, ns: &str, root: &std::path::Path) -> ProcedureSource {
    let (columns, rest) = parens(line);
    let mut comments = BTreeMap::new();
    let columns: Vec<TableColumn> = split_top(columns)
        .iter()
        .map(|c| {
            let mut words = c.split_whitespace();
            let (name, data_type) = (words.next().unwrap(), words.next().unwrap());
            if let Some(comment) = quoted_after(c, "COMMENT") {
                comments.insert(name.to_owned(), comment.to_owned());
            }
            let data_type = krishiv_types::parse_data_type(data_type).unwrap();
            TableColumn::new(name, data_type, !c.contains("NOT NULL"))
        })
        .collect();
    let provider = match rest.split_once("USING ") {
        Some((_, r)) => r.split_whitespace().next().unwrap(),
        None => "parquet",
    };
    let properties = rest.split_once("TBLPROPERTIES").map(|(_, r)| parens(r).0);
    let properties = properties
        .map(split_top)
        .unwrap_or_default()
        .iter()
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap();
            (unquote(k), unquote(v).replace("$w", "/wh"))
        })
        .collect();
    let location = if let Some(l) = quoted_after(rest, "LOCATION") {
        let folder = l.strip_prefix("$s/").unwrap();
        let location = format!("{SOURCE}/{folder}");
        let fixture = folder.rsplit_once('_').unwrap().0;
        copy_dir(
            &fixtures().join("source").join(fixture),
            &real(root, &location),
        );
        location
    } else {
        let location = "file:/wh/spark/src".to_owned();
        std::fs::create_dir_all(real(root, &location)).unwrap();
        location
    };
    let table = ProcedureSource::new(location, Some(provider.to_owned())).with_definition(
        format!("{ns}.src"),
        columns,
        comments,
        properties,
    );
    let table = match rest.split_once("PARTITIONED BY") {
        Some((_, r)) => table.with_partitions(
            split_top(parens(r).0)
                .iter()
                .map(|c| c.trim().to_owned())
                .collect(),
            Vec::new(),
        ),
        None => table,
    };
    let bucketed = rest.contains("CLUSTERED BY (id) INTO 2 BUCKETS");
    table.with_bucketing(bucketed.then(|| "2 buckets, bucket columns: [id]".to_owned()))
}

/// Where Krishiv answers another way than Spark on purpose: the text of its refusal.
fn divergence(name: &str, call: usize) -> Option<&'static str> {
    match (name, call) {
        // Spark fails with `None.get` or an internal text.
        ("snapshot_view", _) => Some("it is a view, not a table"),
        // Spark makes the table in the session's current catalog, not in the procedure's.
        ("snapshot_default_catalog", _) => Some("the name is a table of the current catalog"),
        // A procedure writes only the catalog it is called on.
        ("snapshot_hadoop_location", _) => Some("Invalid table identifier: cat."),
        // Spark compares the texts, so a path without its scheme mixes the files.
        ("snapshot_same_location", _) => Some("would overlap with source table location"),
        // Spark finds the source as the table to write and calls it no Iceberg table.
        ("snapshot_names", 1) => Some("the same name as the source of the snapshot"),
        _ => None,
    }
}

/// Calls whose answer is not the procedure's: the table exists, the namespace does not, an argument is missing.
fn not_the_procedures(name: &str, call: usize) -> bool {
    name == "snapshot_names" && matches!(call, 2 | 3 | 8)
}

/// The error text of a golden in this test's folders.
pub(super) fn expected_error(message: &str, ns: &str) -> String {
    let message = match message.strip_prefix("task failed: ") {
        Some(rest) => rest.split_once(": ").unwrap().1,
        None => message,
    };
    message
        .replace("$s", "/wh/src")
        .replace("$w", "/wh")
        .replace("$n", ns)
        .trim_end()
        .to_owned()
}

pub(super) fn context(
    sql: &str,
    args: &[V],
    made: Option<&ProcedureSource>,
    ns: &str,
) -> ProcedureContext {
    let catalog = sql
        .strip_prefix("CALL ")
        .unwrap()
        .split('.')
        .next()
        .unwrap();
    let ctx = ProcedureContext::new(catalog.to_owned(), None)
        .with_current_catalog("spark_catalog".to_owned());
    match &args[0] {
        V::String(s) if s.starts_with("cat.") => {
            ctx.with_absent_source(AbsentSource::OtherCatalog("cat".to_owned()))
        }
        V::String(s) if !s.is_empty() => match made {
            Some(table) => ctx.with_source(Some(table.clone())),
            None => ctx.with_absent_source(AbsentSource::Missing(format!("{ns}.src"))),
        },
        _ => ctx,
    }
}

fn scenario(name: &str, golden: &Value, report: &mut Vec<String>) {
    let ns = golden["namespace"].as_str().unwrap();
    let tables = Staging::new();
    let made = source(golden["setup"].as_array().unwrap(), ns, &tables.root);
    let p = procedure("snapshot", Arc::clone(&tables) as Arc<dyn ProcedureTables>).unwrap();
    let mut diverged = false;
    for (i, call) in golden["calls"].as_array().unwrap().iter().enumerate() {
        let sql = call["sql"].as_str().unwrap();
        let error = call["error"]["message"].as_str();
        if !sql.contains(".system.snapshot(") || not_the_procedures(name, i) {
            continue;
        }
        // Spark 3.5's parser refuses a `NULL` argument; this test calls the procedure itself.
        if call["error"]["java_class"]
            .as_str()
            .is_some_and(|c| c.ends_with("IcebergParseException"))
        {
            continue;
        }
        // Spark 3.5 has no call with both.
        if error.is_some_and(|e| e.contains("Named and positional arguments cannot be mixed")) {
            return;
        }
        let at = format!("{name} call {i}");
        let sql = sql
            .replace("$s", "/wh/src")
            .replace("$w", "/wh")
            .replace("$n", ns);
        let args = arguments(&sql, p.as_ref());
        let ctx = context(&sql, &args, made.as_ref(), ns);
        let want = match divergence(name, i) {
            Some(text) => {
                diverged = true;
                Err(text.to_owned())
            }
            None => match error {
                Some(e) => Err(expected_error(e, ns)),
                None => Ok(&call["rows"]),
            },
        };
        match (tables.env.rt.block_on(p.call(&ctx, args)), want) {
            (Ok(batch), Ok(want)) => {
                let got = result_rows(&batch);
                if got != *want {
                    report.push(format!("{at}: rows {got} (Java {want})"));
                }
            }
            (Ok(batch), Err(want)) => {
                report.push(format!(
                    "{at}: rows {} (error `{want}`)",
                    result_rows(&batch)
                ));
            }
            (Err(e), Ok(want)) => report.push(format!("{at}: error `{e}` (Java {want})")),
            (Err(e), Err(want)) => {
                if !e.to_string().contains(&want) {
                    report.push(format!("{at}: error `{e}` (expected `{want}`)"));
                }
            }
        }
    }
    match name {
        // The tables of the setup, and the rows of a later `INSERT`.
        "snapshot_names" | "snapshot_then_write" => return,
        _ => {}
    }
    let after = ["spark_catalog.$n.dst", "cat.$n.dst"]
        .iter()
        .map(|k| &golden["after"][*k])
        .find(|t| !t.is_null());
    match (tables.created(), after.filter(|_| !diverged)) {
        (None, None) => {}
        (Some(_), None) => report.push(format!("{name}: a table was made")),
        (None, Some(_)) => report.push(format!("{name}: no table was made")),
        (Some(table), Some(after)) => compare_table(name, after, &tables, &table, report),
    }
}

pub(super) fn compare_table(
    name: &str,
    after: &Value,
    tables: &Staging,
    table: &Arc<Hadoop>,
    report: &mut Vec<String>,
) {
    let meta = table.metadata();
    let mut differs = |what: &str, got: Value, want: Value| {
        if got != want {
            report.push(format!("{name}: {what} {got} (Java {want})"));
        }
    };
    let columns = meta.current_schema().as_struct().fields();
    let schema: Vec<Value> = columns
        .iter()
        .map(|c| {
            let data_type = match c.field_type.to_string().as_str() {
                "long" => "bigint".to_owned(),
                other => other.to_owned(),
            };
            let comment = match &c.doc {
                Some(doc) => json!({"comment": doc}),
                None => json!({}),
            };
            json!([c.name, data_type, !c.required, comment])
        })
        .collect();
    differs("schema", json!(schema), after["schema"].clone());

    let mut properties = after["properties"].as_object().unwrap().clone();
    properties.remove("format");
    let version = properties.remove("format-version").unwrap();
    differs(
        "format version",
        json!((meta.format_version() as u8).to_string()),
        version,
    );
    let got: BTreeMap<_, _> = meta.properties().iter().collect();
    differs("properties", json!(got), Value::Object(properties));

    let snapshots: Vec<Value> = meta
        .snapshots()
        .map(|s| {
            let summary: Map<String, Value> = [
                "added-data-files",
                "added-records",
                "changed-partition-count",
                "total-data-files",
                "total-records",
            ]
            .iter()
            .filter_map(|k| {
                let v = s.summary().additional_properties.get(*k)?;
                Some(((*k).to_owned(), json!(v)))
            })
            .collect();
            json!([s.summary().operation.as_str(), summary])
        })
        .collect();
    differs("snapshots", json!(snapshots), after["snapshots"].clone());

    let sorted = |mut rows: Vec<Value>| {
        rows.sort_by_key(ToString::to_string);
        json!(rows)
    };
    let listed = files(&tables.env, table);
    let got = listed
        .iter()
        .map(|f| {
            let path = format!("file:{}", f[0].as_str().unwrap());
            json!([path, f[1], f[3], f[6]["partition"]])
        })
        .collect();
    differs(
        "files",
        sorted(got),
        sorted(after["files"].as_array().unwrap().clone()),
    );
    if !listed.is_empty() {
        let specs: Vec<Value> = meta
            .partition_specs_iter()
            .map(|s| json!([s.spec_id()]))
            .collect();
        differs("specs", sorted(specs), after["specs"].clone());
    }

    let mut want: Vec<String> = after["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let cells = r.as_array().unwrap().iter().map(|v| match v.as_str() {
                Some("None") | None => "NULL",
                Some(v) => v,
            });
            cells.collect::<Vec<_>>().join("|")
        })
        .collect();
    want.sort();
    let cells: Vec<String> = columns
        .iter()
        .map(|c| format!("CAST({} AS STRING)", c.name))
        .collect();
    let sql = format!("SELECT {} FROM t", cells.join(", "));
    let read = tables
        .env
        .rt
        .block_on(tables.open("ns.t"))
        .and_then(|t| tables.env.provider(&t, &VersionSpec::Current))
        .and_then(|p| provider_session(p).run(&sql));
    match read {
        Ok(batches) => {
            let mut got = render(&batches);
            got.sort();
            differs("data", json!(got), json!(want));
        }
        Err(e) => differs("reading fails", json!(e.to_string()), json!(want)),
    }
}

fn check(version: &str) {
    let path = fixtures().join(format!(
        "../snapshot-migrate/snapshot-migrate-spark-{version}.json"
    ));
    let goldens: Map<String, Value> =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut report = Vec::new();
    let mut replayed = 0;
    for (name, golden) in &goldens {
        if name.starts_with("snapshot_") {
            scenario(name, golden, &mut report);
            replayed += 1;
        }
    }
    assert!(replayed > 25, "only {replayed} scenarios");
    assert!(
        report.is_empty(),
        "{} differences:\n{}",
        report.len(),
        report.join("\n")
    );
}

#[test]
fn snapshot_matches_spark_3_5() {
    check("3.5.9");
}

#[test]
fn snapshot_matches_spark_4_0() {
    check("4.0.0");
}

#[test]
fn snapshot_matches_spark_4_1() {
    check("4.1.0");
}
