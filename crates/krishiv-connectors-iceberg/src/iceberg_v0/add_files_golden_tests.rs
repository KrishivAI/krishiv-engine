// SPDX-License-Identifier: Apache-2.0
//! `add_files` against the recorded runs of Spark 3.5.9, 4.0.0 and 4.1.0 with Iceberg 1.12.0
//! (`tests/fixtures/iceberg-1.12.0/add-files`): results, errors, snapshots, files and rows.
//!
//! Not compared here: errors the argument binder raises (they carry an error class), the target
//! table's own absence (the catalog's error), and, for the runs whose source files are not the
//! committed ones (3.5.9, 4.0.0), file and column sizes.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use iceberg::spec::{DataFile, Datum, Literal, Manifest, PrimitiveLiteral, PrimitiveType, Type};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::BoxFuture;
use krishiv_plan::procedure::{
    Procedure, ProcedureContext, ProcedureSource, ProcedureType, ProcedureValue as V,
};
use serde_json::{Map, Value, json};

use super::commit::CommitTable;
use super::maintenance::add_files::SourceTable;
use super::maintenance::{ProcedureTables, SiblingLocations, procedure};
use super::procedure_golden_tests::{Hadoop, copy_dir, real, serve, split_top, unquote};
use super::provider_tests::{Env, provider_session};
use super::scan::read_manifest_files;
use crate::plan::VersionSpec;

/// The clock of a scenario: the wall clock, which the `iceberg` crate stamps a commit without a snapshot (the name
/// mapping's) with. It refuses a snapshot more than a minute away from that.
pub(super) fn now_ms() -> i64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(since.as_millis()).unwrap()
}

/// Where the copy of the recorded source files is.
pub(super) const SOURCE: &str = "file:/wh/src";

pub(super) fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-1.12.0/add-files")
}

/// The served table, and the session catalog's tables of the recorded run.
struct Sources(Arc<dyn ProcedureTables>);

impl std::fmt::Debug for Sources {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sources").finish_non_exhaustive()
    }
}

impl ProcedureTables for Sources {
    fn open<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<super::table::IcebergTable, KrishivError>> {
        self.0.open(name)
    }

    fn sibling_locations<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SiblingLocations>, KrishivError>> {
        self.0.sibling_locations(name)
    }

    fn source_table<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SourceTable>, KrishivError>> {
        let table = |dir: &str, provider: Option<&str>, by: &[&str]| SourceTable {
            location: format!("{SOURCE}/{dir}"),
            serde: None,
            provider: provider.map(str::to_owned),
            partition_columns: by.iter().map(|&c| c.to_owned()).collect(),
            partitions: None,
        };
        let found = match name.rsplit('.').next() {
            Some("src_flat") => Some(table("flat", Some("parquet"), &[])),
            Some("src_one") => Some(table("one", Some("parquet"), &["p"])),
            Some("src_view") => Some(table("", None, &[])),
            _ => None,
        };
        Box::pin(async move { Ok(found) })
    }
}

/// The text between the parenthesis at `s[open]` and its partner, and what follows it.
pub(super) fn parens(s: &str) -> (&str, &str) {
    let open = s.find('(').unwrap();
    let mut depth = 0;
    for (i, c) in s.char_indices().skip_while(|(i, _)| *i < open) {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            _ => {}
        }
        if depth == 0 {
            return (&s[open + 1..i], &s[i + 1..]);
        }
    }
    panic!("unbalanced: {s}");
}

/// The metadata of a table Spark creates with `CREATE TABLE t <ddl>`, then the scenario's
/// `ALTER TABLE … PARTITION FIELD`.
pub(super) fn metadata(ddl: &str, alter: Option<&str>) -> Value {
    let (columns, rest) = parens(ddl);
    let names: Vec<(String, String)> = split_top(columns)
        .iter()
        .map(|c| {
            let (n, t) = c.trim().split_once(' ').unwrap();
            (n.to_owned(), t.trim().to_owned())
        })
        .collect();
    let id = |name: &str| names.iter().position(|(n, _)| n == name).unwrap() + 1;
    let fields: Vec<Value> = names
        .iter()
        .enumerate()
        .map(|(i, (n, t))| {
            let t = match t.as_str() {
                "bigint" => "long",
                other => other,
            };
            json!({"id": i + 1, "name": n, "required": false, "type": t})
        })
        .collect();
    let mut spec: Vec<Value> = Vec::new();
    if let Some((_, by)) = rest.split_once("PARTITIONED BY") {
        for (i, part) in split_top(parens(by).0).iter().enumerate() {
            let part = part.trim();
            let (name, source, transform) = match part.strip_prefix("truncate(") {
                Some(args) => {
                    let (width, column) = args.trim_end_matches(')').split_once(',').unwrap();
                    let column = column.trim();
                    (
                        format!("{column}_trunc"),
                        column,
                        format!("truncate[{width}]"),
                    )
                }
                None => (part.to_owned(), part, "identity".to_owned()),
            };
            spec.push(
                json!({"field-id": 1000 + i, "name": name, "source-id": id(source),
                "transform": transform}),
            );
        }
    }
    let mut last_partition = 999 + spec.len();
    let mut specs = vec![json!({"spec-id": 0, "fields": spec})];
    match alter {
        None => {}
        Some(sql) if sql.ends_with("DROP PARTITION FIELD p") => {
            specs.push(json!({"spec-id": 1, "fields": []}));
        }
        Some(sql) => {
            assert!(sql.ends_with("ADD PARTITION FIELD bucket(2, id)"), "{sql}");
            last_partition += 1;
            spec.push(
                json!({"field-id": last_partition, "name": "id_bucket", "source-id": 1,
                "transform": "bucket[2]"}),
            );
            specs.push(json!({"spec-id": 1, "fields": spec}));
        }
    }
    let mut properties = Map::new();
    let mut version = 2;
    if let Some((_, p)) = rest.split_once("TBLPROPERTIES") {
        for pair in split_top(parens(p).0) {
            // The keys hold no `=`; an own mapping's value may.
            let (k, v) = pair.split_once('=').unwrap();
            let (k, v) = (unquote(k), unquote(v));
            if k == "format-version" {
                version = v.parse().unwrap();
            } else {
                properties.insert(k, Value::String(v));
            }
        }
    }
    let schema = json!({"type": "struct", "schema-id": 0, "fields": fields});
    let mut meta = json!({
        "format-version": version,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": "file:/wh/db/t",
        "last-updated-ms": now_ms() - 1000,
        "last-column-id": names.len(),
        "schemas": [schema],
        "current-schema-id": 0,
        "partition-specs": specs,
        "default-spec-id": specs.len() - 1,
        "last-partition-id": last_partition,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "properties": properties,
        "snapshots": [],
    });
    if version == 1 {
        meta["schema"] = schema;
        meta["partition-spec"] = specs[specs.len() - 1]["fields"].clone();
    } else {
        meta["last-sequence-number"] = json!(0);
    }
    if version == 3 {
        meta["next-row-id"] = json!(0);
    }
    meta
}

/// The arguments of `CALL cat.system.add_files(…)`.
pub(super) fn arguments(sql: &str, p: &dyn Procedure) -> Vec<V> {
    let params = p.parameters();
    let mut args = vec![V::Null; params.len()];
    let body = &sql[sql.find('(').unwrap() + 1..sql.len() - 1];
    for (i, part) in split_top(body).iter().enumerate() {
        let (at, value) = match part.split_once("=>") {
            Some((n, v)) => (
                params.iter().position(|q| q.name == n.trim()).unwrap(),
                v.trim(),
            ),
            None => (i, part.trim()),
        };
        if value.eq_ignore_ascii_case("null") {
            continue;
        }
        args[at] = match params[at].data_type {
            ProcedureType::String => V::String(unquote(value)),
            ProcedureType::Boolean => V::Boolean(value.eq_ignore_ascii_case("true")),
            ProcedureType::Long | ProcedureType::Int => V::Long(value.parse().unwrap()),
            ProcedureType::StringMap => {
                let items: Vec<String> = split_top(parens(value).0)
                    .iter()
                    .map(|s| unquote(s))
                    .collect();
                V::StringMap(
                    items
                        .chunks(2)
                        .map(|kv| (kv[0].clone(), kv[1].clone()))
                        .collect(),
                )
            }
            other => panic!("{sql}: no value of {other:?}"),
        };
    }
    args
}

pub(super) fn result_rows(batch: &RecordBatch) -> Value {
    let columns: Vec<&Int64Array> = batch
        .columns()
        .iter()
        .map(|c| c.as_any().downcast_ref().unwrap())
        .collect();
    (0..batch.num_rows())
        .map(|r| {
            columns
                .iter()
                .map(|c| (!c.is_null(r)).then(|| c.value(r)))
                .collect::<Vec<Option<i64>>>()
        })
        .map(|r| json!(r))
        .collect()
}

/// A value as the metadata tables print it in the goldens.
fn printed(v: &PrimitiveLiteral, date: bool) -> Value {
    match v {
        PrimitiveLiteral::Int(d) if date => json!(Datum::date(*d).to_string()),
        PrimitiveLiteral::Int(n) => json!(n),
        PrimitiveLiteral::Long(n) => json!(n),
        PrimitiveLiteral::String(s) => json!(s),
        other => json!(format!("{other:?}")),
    }
}

/// One file as a row of the golden's `files`.
fn file_row(meta: &iceberg::spec::TableMetadata, spec_id: i32, f: &DataFile) -> Value {
    let schema = meta.current_schema();
    let is_date = |id: i32| {
        schema
            .field_by_id(id)
            .is_some_and(|c| *c.field_type == Type::Primitive(PrimitiveType::Date))
    };
    let spec = meta.partition_spec_by_id(spec_id).unwrap();
    let partition = if spec.fields().is_empty() {
        Value::Null
    } else {
        let mut values = Map::new();
        for (field, value) in spec.fields().iter().zip(f.partition().iter()) {
            if let Some(Literal::Primitive(v)) = value {
                values.insert(field.name.clone(), printed(v, is_date(field.source_id)));
            }
        }
        Value::Object(values)
    };
    let mut readable = Map::new();
    for column in schema.as_struct().fields() {
        let mut m = Map::new();
        for (name, counts) in [
            ("column_size", f.column_sizes()),
            ("value_count", f.value_counts()),
            ("null_value_count", f.null_value_counts()),
            ("nan_value_count", f.nan_value_counts()),
        ] {
            if let Some(n) = counts.get(&column.id) {
                m.insert(name.to_owned(), json!(n));
            }
        }
        for (name, bounds) in [
            ("lower_bound", f.lower_bounds()),
            ("upper_bound", f.upper_bounds()),
        ] {
            if let Some(d) = bounds.get(&column.id) {
                m.insert(name.to_owned(), printed(d.literal(), is_date(column.id)));
            }
        }
        readable.insert(column.name.clone(), Value::Object(m));
    }
    json!([
        f.file_path().replace(SOURCE, "$s"),
        f.file_format().to_string().to_uppercase(),
        spec_id,
        f.record_count(),
        f.file_size_in_bytes(),
        f.sort_order_id(),
        {
            "partition": partition,
            "readable_metrics": readable,
            "split_offsets": f.split_offsets(),
        }
    ])
}

/// The live data files of the current snapshot, sorted.
pub(super) fn files(env: &Env, catalog: &Hadoop) -> Vec<Value> {
    let meta = catalog.metadata();
    let Some(s) = meta.current_snapshot() else {
        return Vec::new();
    };
    let manifests = env
        .rt
        .block_on(read_manifest_files(
            &env.reg.file_io(),
            s.manifest_list(),
            meta.format_version() as u8,
            u64::MAX,
        ))
        .unwrap();
    let mut out = Vec::new();
    for m in manifests {
        let bytes = std::fs::read(real(catalog.root(), &m.manifest_path)).unwrap();
        for e in Manifest::parse_avro(&bytes).unwrap().entries() {
            if e.is_alive() {
                out.push(file_row(&meta, m.partition_spec_id, e.data_file()));
            }
        }
    }
    out.sort_by_key(ToString::to_string);
    out
}

/// Takes the sizes out of a golden's or a table's file rows.
fn without_sizes(rows: &mut [Value]) {
    for row in rows {
        row[4] = Value::Null;
        if let Some(columns) = row[6]["readable_metrics"].as_object_mut() {
            for m in columns.values_mut() {
                if let Some(m) = m.as_object_mut() {
                    m.remove("column_size");
                }
            }
        }
    }
}

/// Stands for the recorded `DELETE FROM t`: the branch without a snapshot. The delete's own
/// snapshot is not made, so the comparison leaves it out.
fn empty_table(env: &Env, catalog: &Hadoop) {
    let uuid = catalog.metadata().uuid();
    let outcome = env.rt.block_on(catalog.commit(
        vec![TableRequirement::UuidMatch { uuid }],
        vec![TableUpdate::RemoveSnapshotRef {
            ref_name: "main".to_owned(),
        }],
    ));
    drop(outcome);
    assert!(catalog.metadata().current_snapshot().is_none());
}

/// A recorded error as this run words it: the table's name, the source's place, and no Java class
/// before the message.
fn expected_error(message: &str, table: &str) -> String {
    let mut m = message
        .replace(&format!("cat.ns.{table}"), "cat.ns.t")
        .replace("$s", SOURCE);
    if let Some(at) = m.find("task failed: ") {
        let rest = &m[at + "task failed: ".len()..];
        m = match rest.split_once(": ") {
            Some((class, text)) if class.starts_with("java.") => text.to_owned(),
            _ => rest.to_owned(),
        };
    }
    m
}

/// A known gap: Krishiv does not read Avro or ORC data files of an Iceberg table. The scenarios
/// that add them compare the metadata, and the read must be this refusal.
pub(super) fn refuses_the_format(name: &str, error: &str) -> bool {
    [("_avro", "Avro"), ("_orc", "Orc")]
        .iter()
        .any(|(suffix, format)| {
            name.ends_with(suffix)
                && error.contains(&format!("reading Iceberg {format} data files"))
        })
}

fn replay(name: &str, golden: &Value, sizes: bool, report: &mut Vec<String>) {
    let calls = golden["calls"].as_array().unwrap();
    let alter = calls
        .iter()
        .map(|c| c["sql"].as_str().unwrap())
        .find(|s| s.starts_with("ALTER"));
    let meta = metadata(golden["table"].as_str().unwrap(), alter);
    let (env, catalog, tables) = serve(&meta, now_ms());
    copy_dir(
        &fixtures().join("source"),
        &real(catalog.root(), &format!("{SOURCE}/")),
    );
    let tables: Arc<dyn ProcedureTables> = Arc::new(Sources(tables));
    let p = procedure("add_files", Arc::clone(&tables)).unwrap();
    let ctx = ProcedureContext::new("cat".to_owned(), None);
    for call in calls {
        let sql = call["sql"].as_str().unwrap();
        if sql.starts_with("ALTER") {
            continue;
        }
        if sql.starts_with("DELETE") {
            empty_table(&env, &catalog);
            continue;
        }
        let error = call.get("error");
        // Spark 3.5 refuses more arguments than the signature has in its parser, with no class.
        let binder = |e: &Value| {
            !e["class"].is_null()
                || e["java_class"]
                    .as_str()
                    .is_some_and(|c| c.ends_with("IcebergParseException"))
                // Spark 3.5 words some of the binder's refusals with no class.
                || e["message"].as_str().is_some_and(|m| {
                    m.starts_with("Could not build name to arg map")
                        || m.starts_with("Named and positional arguments cannot be mixed")
                        || m.starts_with("Missing required parameters")
                })
        };
        if error.is_some_and(binder) || sql.contains("'ns.nothing'") {
            continue;
        }
        let args = arguments(&sql.replace("$s", SOURCE), p.as_ref());
        let got = env.rt.block_on(p.call(&ctx, args));
        let at = format!("{name} `{sql}`");
        match (got, error) {
            (Ok(batch), None) => {
                let got = result_rows(&batch);
                if got != call["rows"] {
                    report.push(format!("{at}: rows {got} (Java {})", call["rows"]));
                }
            }
            (Ok(batch), Some(e)) => report.push(format!(
                "{at}: rows {} where Java fails: {}",
                result_rows(&batch),
                e["message"]
            )),
            (Err(err), None) => {
                report.push(format!("{at}: fails `{err}` (Java rows {})", call["rows"]));
            }
            (Err(err), Some(e)) => {
                let want = expected_error(e["message"].as_str().unwrap(), name);
                if !err.to_string().contains(want.trim_end()) {
                    report.push(format!("{at}: error `{err}` (Java `{want}`)"));
                }
            }
        }
    }
    compare_after(name, &golden["after"], sizes, (&env, &catalog), report);
    if golden["after"].get("data_error").is_none() && !golden["after"]["snapshots"][0].is_null() {
        let table = env.rt.block_on(tables.open("ns.t")).unwrap();
        let mut want: Vec<String> = golden["after"]["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                r.as_array()
                    .unwrap()
                    .iter()
                    .map(|v| match v.as_str().unwrap() {
                        "None" => "NULL",
                        v => v,
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect();
        want.sort();
        let columns: Vec<String> = catalog
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|f| format!("CAST({} AS STRING)", f.name))
            .collect();
        let sql = format!("SELECT {} FROM t", columns.join(", "));
        let got = env
            .provider(&table, &VersionSpec::Current)
            .and_then(|p| provider_session(p).run(&sql));
        match got {
            Ok(batches) => {
                let mut got = super::provider_tests::render(&batches);
                got.sort();
                if got != want {
                    report.push(format!("{name}: data {got:?} (Java {want:?})"));
                }
            }
            Err(e) if refuses_the_format(name, &e.to_string()) => {}
            Err(e) => report.push(format!("{name}: reading fails `{e}` (Java {want:?})")),
        }
    }
}

/// Holds the table's snapshots, name mapping and files to the golden's `after`.
fn compare_after(
    name: &str,
    after: &Value,
    sizes: bool,
    (env, catalog): (&Env, &Hadoop),
    report: &mut Vec<String>,
) {
    let meta = catalog.metadata();
    let mut snapshots: Vec<_> = meta.snapshots().collect();
    snapshots.sort_by_key(|s| (s.sequence_number(), s.timestamp_ms()));
    let want: Vec<&Value> = after["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s[0] != "delete")
        .collect();
    if snapshots.len() != want.len() {
        report.push(format!(
            "{name}: {} snapshots (Java {})",
            snapshots.len(),
            want.len()
        ));
    }
    for (got, want) in snapshots.iter().zip(want) {
        let summary = got.summary();
        let mut kept = Map::new();
        for key in [
            "added-data-files",
            "added-records",
            "changed-partition-count",
            "total-data-files",
            "total-records",
        ] {
            if let Some(v) = summary.additional_properties.get(key) {
                kept.insert(key.to_owned(), json!(v));
            }
        }
        let got = json!([summary.operation.as_str(), kept]);
        if got != *want {
            report.push(format!("{name}: snapshot {got} (Java {want})"));
        }
    }
    let properties: Map<String, Value> = meta
        .properties()
        .iter()
        .filter(|(k, _)| k.starts_with("schema."))
        .map(|(k, v)| (k.clone(), json!(v)))
        .collect();
    if Value::Object(properties.clone()) != after["properties"] {
        report.push(format!(
            "{name}: properties {} (Java {})",
            Value::Object(properties),
            after["properties"]
        ));
    }
    let mut got = files(env, catalog);
    let mut want = after["files"].as_array().unwrap().clone();
    if after.get("metrics_error").is_some() {
        // Spark cannot read these bounds back, so the golden has neither column.
        for row in &mut got {
            row[6]["partition"] = Value::Null;
            row[6]["readable_metrics"] = Value::Null;
        }
    }
    if !sizes {
        without_sizes(&mut got);
        without_sizes(&mut want);
    }
    want.sort_by_key(ToString::to_string);
    got.sort_by_key(ToString::to_string);
    if got != want {
        report.push(format!(
            "{name}: files {} (Java {})",
            Value::Array(got),
            Value::Array(want)
        ));
    }
}

fn check(version: &str, sizes: bool) {
    let path = fixtures().join(format!("add-files-spark-{version}.json"));
    let goldens: Map<String, Value> =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert!(goldens.len() > 40, "{} scenarios", goldens.len());
    let mut report = Vec::new();
    for (name, golden) in &goldens {
        replay(name, golden, sizes, &mut report);
    }
    assert!(
        report.is_empty(),
        "{} differences from Spark {version}:\n{}",
        report.len(),
        report.join("\n")
    );
}

#[test]
fn add_files_matches_spark_4_1() {
    check("4.1.0", true);
}

#[test]
fn add_files_matches_spark_4_0() {
    check("4.0.0", false);
}

#[test]
fn add_files_matches_spark_3_5() {
    check("3.5.9", false);
}

/// `add_files` into an empty table partitioned by `p`, from a table of the session catalog; the result's rows and
/// the table's `[path, partition value]` rows, a NULL value as `null`.
fn from_session(
    source: ProcedureSource,
    filter: Option<&str>,
) -> Result<(Value, Vec<(String, String)>), String> {
    let ddl = "(id bigint, v string, p string) USING iceberg PARTITIONED BY (p)";
    from_session_into(ddl, source, filter)
}

/// [`from_session`] into an empty table of the DDL `ddl`.
fn from_session_into(
    ddl: &str,
    source: ProcedureSource,
    filter: Option<&str>,
) -> Result<(Value, Vec<(String, String)>), String> {
    let (env, catalog, tables) = serve(&metadata(ddl, None), now_ms());
    copy_dir(
        &fixtures().join("source"),
        &real(catalog.root(), &format!("{SOURCE}/")),
    );
    let tables: Arc<dyn ProcedureTables> = Arc::new(Sources(tables));
    let p = procedure("add_files", tables).unwrap();
    let ctx = ProcedureContext::new("cat".to_owned(), None).with_source(Some(source));
    let filter = filter.map_or(String::new(), |v| format!(", map('p', '{v}')"));
    let sql = format!("CALL cat.system.add_files('ns.t', 'default.tracked'{filter})");
    let args = arguments(&sql, p.as_ref());
    match env.rt.block_on(p.call(&ctx, args)) {
        Ok(batch) => {
            let files = files(&env, &catalog)
                .iter()
                .map(|f| {
                    let value = &f[6]["partition"]["p"];
                    let value = value
                        .as_str()
                        .map_or_else(|| value.to_string(), str::to_owned);
                    (f[0].as_str().unwrap().to_owned(), value)
                })
                .collect();
            Ok((result_rows(&batch), files))
        }
        Err(e) => {
            assert!(
                files(&env, &catalog).is_empty(),
                "a failed call adds nothing"
            );
            Err(e.to_string())
        }
    }
}

/// A Parquet table at `$s/one` that tracks each `p` at its folder below the source files.
fn tracked(partitions: &[(&str, &str)]) -> ProcedureSource {
    let partitions = partitions
        .iter()
        .map(|(value, folder)| {
            (
                vec![("p".to_owned(), (*value).to_owned())],
                format!("{SOURCE}/{folder}"),
            )
        })
        .collect();
    ProcedureSource::new(format!("{SOURCE}/one"), Some("parquet".to_owned()))
        .with_partitions(vec!["p".to_owned()], partitions)
}

/// The catalog's partitions decide, not the folders: a partition elsewhere is read there, with the value the catalog
/// has for it, and a folder no partition tracks (`one/p=y`) is not.
#[test]
fn tracked_partitions_are_read_at_their_own_locations() {
    let (rows, files) =
        from_session(tracked(&[("x", "one/p=x"), ("far", "two/p=y/q=1")]), None).unwrap();
    assert_eq!(rows, json!([[2, null]]));
    assert_eq!(files.len(), 2, "{files:?}");
    for (folder, value) in [("$s/one/p=x/", "x"), ("$s/two/p=y/q=1/", "far")] {
        assert!(
            files
                .iter()
                .any(|(path, p)| path.starts_with(folder) && p == value),
            "{folder}: {files:?}"
        );
    }
}

/// The catalog keeps a NULL partition value as Hive's marker; the files get a NULL, not the marker's text.
#[test]
fn a_tracked_null_partition_adds_its_files_with_null() {
    let source = tracked(&[("__HIVE_DEFAULT_PARTITION__", "one/p=x")]);
    let (rows, files) = from_session(source, None).unwrap();
    assert_eq!(rows, json!([[1, null]]));
    assert_eq!(files.len(), 1, "{files:?}");
    assert_eq!(files[0].1, "null", "{files:?}");
}

/// The filter picks partitions before their folders are listed, so one that is gone fails only a call that needs it.
#[test]
fn a_missing_tracked_folder_fails_only_when_it_is_needed() {
    let source = || tracked(&[("x", "one/p=x"), ("gone", "one/p=gone")]);
    let (rows, files) = from_session(source(), Some("x")).unwrap();
    assert_eq!(rows, json!([[1, null]]));
    assert_eq!(files.len(), 1, "{files:?}");
    let e = from_session(source(), None).unwrap_err();
    let want = format!("Unable to list files in partition: {SOURCE}/one/p=gone");
    assert!(e.contains(&want), "{e}");
}

/// Its files would be added twice, with two partition values.
#[test]
fn two_tracked_partitions_at_one_location_are_refused() {
    let e = from_session(tracked(&[("x", "one/p=x"), ("y", "one/p=x/")]), None).unwrap_err();
    assert!(
        e.contains("Two partitions of the source table have the location"),
        "{e}"
    );
}

#[test]
fn a_view_of_the_session_catalog_is_refused() {
    let source = ProcedureSource::new(String::new(), None);
    let golden: Map<String, Value> = serde_json::from_slice(
        &std::fs::read(fixtures().join("add-files-spark-4.1.0.json")).unwrap(),
    )
    .unwrap();
    let recorded = &golden["catalog_view"];
    let java = recorded["calls"][0]["error"]["message"].as_str().unwrap();
    let e = from_session_into(recorded["table"].as_str().unwrap(), source, None).unwrap_err();
    assert!(e.contains(java.trim_end()), "{e} (Java `{java}`)");
}

/// `migrate` in an Iceberg catalog of its own: Spark's two refusals, without a look at the table.
#[test]
fn migrate_is_refused_outside_the_session_catalog() {
    let (env, _catalog, tables) = serve(&metadata("(id bigint) USING iceberg", None), now_ms());
    let p = procedure("migrate", tables).unwrap();
    let ctx = ProcedureContext::new("cat".to_owned(), None);
    for version in ["3.5.9", "4.0.0", "4.1.0"] {
        let file = format!("../snapshot-migrate/snapshot-migrate-spark-{version}.json");
        let golden: Value =
            serde_json::from_slice(&std::fs::read(fixtures().join(file)).unwrap()).unwrap();
        let calls = golden["migrate_names"]["calls"].as_array().unwrap();
        for sql in [
            "CALL spark_catalog.system.migrate('')",
            "CALL cat.system.migrate('cat.n_migrate_names.i')",
        ] {
            let call = calls.iter().find(|c| c["sql"] == sql).unwrap();
            let java = call["error"]["message"].as_str().unwrap();
            let args = arguments(sql, p.as_ref());
            let e = env.rt.block_on(p.call(&ctx, args)).unwrap_err();
            assert!(
                e.to_string().contains(java),
                "{version}: {e} (Java `{java}`)"
            );
        }
    }
}
