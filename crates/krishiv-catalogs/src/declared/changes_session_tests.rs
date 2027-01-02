// SPDX-License-Identifier: Apache-2.0
//! `t.changes` and `CALL system.create_changelog_view` through a session, against what Spark 3.5.9, 4.0.0 and 4.1.0
//! with Iceberg 1.12.0 answered (`tests/scripts/gen_iceberg_changelog_view_goldens.py`): the script's statements run
//! here on a fake REST catalog, so the tables, their commits and every read are Krishiv's own.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::apply_commit;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, PolicyVersion, Principal, Privilege, Securable, SparkProfile,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};
use krishiv_types::DataType;
use serde_json::{Value, json};

use super::IcebergRestFactory;
use super::tests::path;
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

const NAMESPACES: &str = "/v1/namespaces/";

/// A table of the fake catalog: its metadata, that file's location, and how many files were written.
struct Kept {
    metadata: Value,
    location: String,
    version: usize,
}

impl Kept {
    fn answer(&self) -> Reply {
        let body = json!({
            "metadata-location": self.location, "metadata": self.metadata, "config": {},
        });
        Reply::Json(200, body.to_string())
    }
}

fn refusal(status: u16, kind: &str) -> Reply {
    let error = json!({"error": {"message": "no", "type": kind, "code": status}});
    Reply::Json(status, error.to_string())
}

/// The highest field id anywhere in `schema`.
fn last_id(schema: &Value) -> i64 {
    let ids = ["id", "element-id", "key-id", "value-id"];
    match schema {
        Value::Object(o) => o
            .iter()
            .map(|(k, v)| match v.as_i64() {
                Some(id) if ids.contains(&k.as_str()) => id,
                _ => last_id(v),
            })
            .max()
            .unwrap_or(0),
        Value::Array(a) => a.iter().map(last_id).max().unwrap_or(0),
        _ => 0,
    }
}

/// The first metadata of the table a `createTable` request asks for, under `root`.
fn created(root: &Path, request: &Value, number: usize) -> Kept {
    let name = request["name"].as_str().unwrap();
    let dir = root.join(name);
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let location = krishiv_exec::files::file_url(&dir);
    let location = location.trim_end_matches('/');
    let mut schema = request["schema"].clone();
    schema["schema-id"] = json!(0);
    let metadata = json!({
        "format-version": 2,
        "table-uuid": format!("00000000-0000-4000-8000-{number:012}"),
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 0,
        "last-column-id": last_id(&schema),
        "current-schema-id": 0,
        "schemas": [schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "refs": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
    });
    std::fs::write(
        dir.join("metadata/v0.metadata.json"),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();
    Kept {
        metadata,
        location: format!("{location}/metadata/v0.metadata.json"),
        version: 0,
    }
}

/// A REST catalog that creates tables in `db` and applies their commits.
pub(super) fn catalog(root: &Path) -> Server {
    let root = root.to_owned();
    let tables: Mutex<BTreeMap<String, Kept>> = Mutex::default();
    serve(move |r: &Seen| {
        let at = path(r);
        if at == "/v1/config" {
            return Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into());
        }
        let mut tables = tables.lock().unwrap();
        let in_namespace = at.strip_prefix(NAMESPACES);
        if let Some(namespace) = in_namespace.and_then(|n| n.strip_suffix("/tables"))
            && r.method == "POST"
        {
            let request: Value = serde_json::from_str(&r.body).unwrap();
            let made = created(&root, &request, tables.len());
            let answer = made.answer();
            let name = request["name"].as_str().unwrap();
            tables.insert(format!("{namespace}/tables/{name}"), made);
            return answer;
        }
        let Some(table) = in_namespace.and_then(|n| tables.get_mut(n)) else {
            return refusal(404, "NoSuchTableException");
        };
        if r.method != "POST" {
            return table.answer();
        }
        table.version += 1;
        let root = table.metadata["location"].as_str().unwrap();
        let next = format!("{root}/metadata/v{}.metadata.json", table.version);
        match apply_commit(&table.metadata, &table.location, r.body.as_bytes(), &next) {
            Ok(metadata) => {
                table.metadata = metadata;
                table.location = next;
                table.answer()
            }
            Err(e) => Reply::Json(e.status, e.body()),
        }
    })
}

/// A session of `profile` with the writable catalog `o` on `server`.
fn session(
    server: &Server,
    profile: SparkProfile,
    policy: Option<Arc<dyn AccessPolicy>>,
) -> Session {
    session_with(server, profile, policy, "true")
}

/// As [`session`], with `write` as the catalog's `option.write`.
fn session_with(
    server: &Server,
    profile: SparkProfile,
    policy: Option<Arc<dyn AccessPolicy>>,
    write: &str,
) -> Session {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(IcebergRestFactory))
        .setting("krishiv.catalog.o.type", "iceberg-rest")
        .setting("krishiv.catalog.o.uri", server.base.as_str())
        .setting("krishiv.catalog.o.storage", "allowed-prefixes")
        .setting("krishiv.catalog.o.option.write", write);
    let mut session = Session::builder()
        .profile(profile)
        .runtime(EngineRuntime::builder().catalogs(setup).build().unwrap());
    if let Some(policy) = policy {
        session = session.access_policy(policy);
    }
    session.build().unwrap()
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// One value as the generator writes it: binary as hex, a double as Python prints it, a struct as its values.
fn cell(a: &dyn Array, i: usize) -> Value {
    if a.is_null(i) {
        return Value::Null;
    }
    let all = |a: &dyn Array| (0..a.len()).map(|i| cell(a, i)).collect::<Vec<_>>();
    match a.data_type() {
        ArrowType::Int32 => json!(a.as_primitive::<Int32Type>().value(i)),
        ArrowType::Int64 => json!(a.as_primitive::<Int64Type>().value(i)),
        ArrowType::Float64 => {
            let v = a.as_primitive::<Float64Type>().value(i);
            json!(if v.is_nan() {
                "nan".to_owned()
            } else {
                format!("{v:?}")
            })
        }
        ArrowType::Utf8 => json!(a.as_string::<i32>().value(i)),
        ArrowType::Utf8View => json!(a.as_string_view().value(i)),
        ArrowType::Binary => json!(hex(a.as_binary::<i32>().value(i))),
        ArrowType::BinaryView => json!(hex(a.as_binary_view().value(i))),
        ArrowType::List(_) => json!(all(a.as_list::<i32>().value(i).as_ref())),
        ArrowType::Struct(_) => {
            let columns = a.as_struct().columns();
            json!(
                columns
                    .iter()
                    .map(|c| cell(c.as_ref(), i))
                    .collect::<Vec<_>>()
            )
        }
        ArrowType::Map(..) => {
            let entries = a.as_map().value(i);
            let (keys, values) = (all(entries.column(0)), all(entries.column(1)));
            let entries = keys.iter().zip(values);
            entries
                .map(|(k, v)| (k.as_str().unwrap().to_owned(), v))
                .collect::<serde_json::Map<_, _>>()
                .into()
        }
        other => panic!("a column of {other}"),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn cells(batches: &[RecordBatch]) -> Vec<Vec<Value>> {
    let row = |b: &RecordBatch, i| b.columns().iter().map(|c| cell(c.as_ref(), i)).collect();
    batches
        .iter()
        .flat_map(|b| (0..b.num_rows()).map(move |i| row(b, i)))
        .collect()
}

fn sorted(mut rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    rows.sort_by_key(|r| json!(r).to_string());
    rows
}

/// The generator's tables, and the snapshots it noted of each: id and commit time in milliseconds.
struct Lake {
    _dir: tempfile::TempDir,
    server: Server,
    snapshots: BTreeMap<String, Vec<(i64, i64)>>,
}

impl Lake {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let server = catalog(dir.path());
        Self {
            _dir: dir,
            server,
            snapshots: BTreeMap::new(),
        }
    }

    /// The generator's `table`: creates it, runs `statements` (`$t` is its name), notes its snapshots.
    fn table(&mut self, s: &Session, name: &str, columns: &str, statements: &[&str]) {
        must(
            s,
            &format!("CREATE TABLE o.db.{name} ({columns}) USING iceberg"),
        );
        self.more(s, name, statements);
    }

    fn more(&mut self, s: &Session, name: &str, statements: &[&str]) {
        for sql in statements {
            must(s, &sql.replace("$t", &format!("o.db.{name}")));
            // The cases read one millisecond before and after a commit.
            std::thread::sleep(Duration::from_millis(3));
        }
        let sql = format!(
            "SELECT snapshot_id, unix_millis(committed_at) FROM o.db.{name}.snapshots \
             ORDER BY committed_at"
        );
        let noted = cells(&run(s, &sql).unwrap());
        let noted = noted
            .iter()
            .map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap()));
        self.snapshots.insert(name.to_owned(), noted.collect());
    }

    /// `text` with the ids and times its placeholders name.
    fn fill(&self, text: &str, table: &str) -> String {
        let mut text = text.to_owned();
        for (i, (id, ms)) in self.snapshots[table].iter().enumerate() {
            text = text
                .replace(&format!("{{s{i}}}"), &id.to_string())
                .replace(&format!("{{t{i}}}"), &ms.to_string())
                .replace(&format!("{{t{i}-1}}"), &(ms - 1).to_string());
        }
        text
    }

    /// The rows of `sql` in the generator's order, a snapshot id as its index.
    fn rows(&self, table: &str, batches: &[RecordBatch]) -> Vec<Vec<Value>> {
        let ids = &self.snapshots[table];
        let at = batches
            .first()
            .and_then(|b| b.schema().index_of("_commit_snapshot_id").ok());
        let mut rows = cells(batches);
        for row in &mut rows {
            if let Some(v) = at.and_then(|at| row.get_mut(at)) {
                let index = ids.iter().position(|(id, _)| v.as_i64() == Some(*id));
                *v = index.map_or(json!("unknown"), |i| json!(i));
            }
        }
        sorted(rows)
    }
}

fn must(s: &Session, sql: &str) {
    run(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The tables of the changelog view script.
fn lake() -> Lake {
    let mut lake = Lake::new();
    let s = &session(&lake.server, SparkProfile::V4_1, None);
    lake.table(
        s,
        "t",
        "id BIGINT, name STRING",
        &[
            "INSERT INTO $t SELECT * FROM VALUES (1L,'a'),(2L,'b'),(3L,'c') AS v(id,name)",
            "UPDATE $t SET name='B' WHERE id=2",
            "INSERT INTO $t VALUES (4,'d')",
            "UPDATE $t SET name='b' WHERE id=2",
            "DELETE FROM $t WHERE id=1",
        ],
    );
    lake.table(s, "empty", "id BIGINT", &[]);
    lake.table(
        s,
        "dup",
        "id BIGINT, name STRING",
        &[
            "INSERT INTO $t SELECT * FROM VALUES (1L,'a'),(1L,'b'),(2L,'x') AS v(id,name)",
            "UPDATE $t SET name=concat(name,'1') WHERE id=1",
        ],
    );
    lake.table(
        s,
        "dupins",
        "id BIGINT, name STRING",
        &[
            "INSERT INTO $t VALUES (1,'a')",
            "INSERT OVERWRITE $t SELECT * FROM VALUES (1L,'b'),(1L,'c') AS v(id,name)",
            "INSERT INTO $t SELECT * FROM VALUES (7L,NULL),(NULL,'n'),(NULL,'n') AS v(id,name)",
            "UPDATE $t SET name='q' WHERE id=7 OR name='zz'",
        ],
    );
    for (column, sql_type, a, b) in [
        ("bin", "BINARY", "X'01'", "X'02'"),
        ("arr", "ARRAY<INT>", "array(1,2)", "array(3)"),
        (
            "stb",
            "STRUCT<x:BINARY>",
            "named_struct('x',X'01')",
            "named_struct('x',X'02')",
        ),
        ("arb", "ARRAY<BINARY>", "array(X'01')", "array(X'02')"),
        ("map", "MAP<STRING,INT>", "map('k',1,'l',2)", "map('k',2)"),
        ("nan", "DOUBLE", "double('NaN')", "double('-0.0')"),
        ("nub", "BINARY", "X'01'", "CAST(NULL AS BINARY)"),
        (
            "arn",
            "ARRAY<DOUBLE>",
            "array(double('NaN'))",
            "array(double('1'), NULL)",
        ),
        (
            "stn",
            "STRUCT<x:DOUBLE>",
            "named_struct('x',double('NaN'))",
            "named_struct('x',double('1'))",
        ),
        (
            "sta",
            "STRUCT<x:ARRAY<BINARY>>",
            "named_struct('x',array(X'01'))",
            "named_struct('x',array())",
        ),
        (
            "ars",
            "ARRAY<STRUCT<x:BINARY>>",
            "array(named_struct('x',X'01'))",
            "array()",
        ),
        (
            "mpn",
            "MAP<STRING,DOUBLE>",
            "map('k',double('NaN'))",
            "map('k',double('-0.0'))",
        ),
        (
            "mpb",
            "MAP<STRING,BINARY>",
            "map('k',X'01')",
            "map('k',CAST(NULL AS BINARY))",
        ),
    ] {
        let insert =
            format!("INSERT INTO $t SELECT * FROM VALUES (1L,{a}),(2L,{b}),(3L,{b}) AS w(id,v)");
        lake.table(
            s,
            &format!("ty_{column}"),
            &format!("id BIGINT, v {sql_type}"),
            &[&insert, "DELETE FROM $t WHERE id=3"],
        );
    }
    lake.table(
        s,
        "zero",
        "id BIGINT, v DOUBLE",
        &[
            "INSERT INTO $t SELECT * FROM VALUES (1L,double('0.0')),(2L,double('5')) AS w(id,v)",
            "INSERT OVERWRITE $t SELECT * FROM VALUES (1L,double('-0.0')),(2L,double('5')) AS w(id,v)",
        ],
    );
    for (column, sql_type, before, after) in [
        ("arr", "ARRAY<DOUBLE>", "array(double('", "'))"),
        (
            "stb",
            "STRUCT<x:DOUBLE>",
            "named_struct('x',double('",
            "'))",
        ),
        ("map", "MAP<STRING,DOUBLE>", "map('k',double('", "'))"),
    ] {
        lake.table(
            s,
            &format!("zero_{column}"),
            &format!("id BIGINT, v {sql_type}"),
            &[
                &format!("INSERT INTO $t VALUES (1L,{before}0.0{after})"),
                &format!("INSERT OVERWRITE $t VALUES (1L,{before}-0.0{after})"),
            ],
        );
    }
    lake.table(
        s,
        "idf",
        "id BIGINT NOT NULL, name STRING",
        &[
            "ALTER TABLE $t SET IDENTIFIER FIELDS id",
            "INSERT INTO $t VALUES (1,'a')",
            "UPDATE $t SET name='b'",
        ],
    );
    let inserts = ["1", "2", "3", "4"].map(|v| format!("INSERT INTO $t VALUES ({v})"));
    let inserts = inserts.each_ref().map(String::as_str);
    lake.table(s, "expired", "id BIGINT", &inserts);
    let cut = lake.fill("{t2}", "expired");
    let cut = cells(
        &run(
            s,
            &format!("SELECT CAST(timestamp_millis({cut}) AS STRING)"),
        )
        .unwrap(),
    );
    let cut = cut[0][0].as_str().unwrap();
    must(
        s,
        &format!(
            "CALL o.system.expire_snapshots(table => 'db.expired', older_than => \
             TIMESTAMP '{cut}', retain_last => 1)"
        ),
    );
    lake.table(
        s,
        "mor",
        "id BIGINT",
        &[
            "INSERT INTO $t SELECT * FROM VALUES (1L),(2L) AS v(id)",
            "INSERT INTO $t VALUES (3)",
            "ALTER TABLE $t SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
            "DELETE FROM $t WHERE id=1",
            "INSERT INTO $t VALUES (4)",
        ],
    );
    lake.table(
        s,
        "br",
        "id BIGINT",
        &[
            "INSERT INTO $t VALUES (1)",
            "ALTER TABLE $t CREATE BRANCH b",
            "INSERT INTO $t.branch_b VALUES (2)",
            "INSERT INTO $t VALUES (3)",
        ],
    );
    lake
}

/// The table of the script a case reads.
fn table_of(case: &str) -> String {
    let mut words = case.split('_');
    match (words.next().unwrap_or_default(), words.next()) {
        ("type", Some(column)) => format!("ty_{column}"),
        ("zero", Some(column @ ("arr" | "stb" | "map"))) => format!("zero_{column}"),
        ("zero", _) => "zero".to_owned(),
        ("dup", _) => "dup".to_owned(),
        ("identifier", _) => "idf".to_owned(),
        ("branch", _) => "br".to_owned(),
        ("empty", None) => "empty".to_owned(),
        (table @ ("dupins" | "expired" | "mor"), _) => table.to_owned(),
        _ => "t".to_owned(),
    }
}

/// The arguments of a case whose `CALL` Spark refused (the script keeps them only for the others).
fn refused_args(case: &str) -> &'static str {
    match case {
        "net_ids" => "net_changes => true, identifier_columns => array('id')",
        "updates_ids_missing" => "identifier_columns => array('nope')",
        "updates_ids_empty" => "identifier_columns => array()",
        "updates_true_no_ids" => "compute_updates => true",
        "options_null" => "options => NULL",
        "view_two_parts" => "changelog_view => 'a.b'",
        "view_empty" => "changelog_view => ''",
        "view_unquoted_space" => "changelog_view => 'v 1'",
        _ if case.ends_with("_ids_no_updates") => {
            "compute_updates => false, identifier_columns => array('id')"
        }
        _ if case.ends_with("_net") => "net_changes => true",
        "type_map" | "type_mpb" | "type_mpn" => "",
        _ => panic!("the arguments of {case} are not written here"),
    }
}

/// The statement of a case that is not a `CALL` with a view read after it.
fn statement(case: &str) -> Option<&'static str> {
    Some(match case {
        "no_table" => "CALL o.system.create_changelog_view(table => 'db.nope')",
        "empty_table_name" => "CALL o.system.create_changelog_view(table => '')",
        "branch_procedure" => "CALL o.system.create_changelog_view(table => 'db.br.branch_b')",
        "changelog" => "SELECT * FROM o.db.t.changelog",
        "branch_changes" => "SELECT * FROM o.db.br.branch_b.changes",
        "changes_version" => "SELECT * FROM o.db.t.changes VERSION AS OF {s1}",
        "changes_with" => "SELECT * FROM o.db.t.changes WITH (`start-snapshot-id` = '{s3}')",
        "changes_metadata_columns" => {
            "SELECT id, _change_type, _pos, _spec_id, _deleted FROM o.db.t.changes"
        }
        "changes_projection" => {
            "SELECT _change_type, id FROM o.db.t.changes WHERE id = 2 AND _change_ordinal > 0"
        }
        "insert_changes" => "INSERT INTO o.db.t.changes SELECT * FROM o.db.t.changes",
        _ => return None,
    })
}

/// What a case gives: the rows and columns, or an error and whether it came from the read after the `CALL`.
enum Outcome {
    Rows {
        returned: Value,
        schema: Value,
        rows: Vec<Vec<Value>>,
    },
    Refused(bool, KrishivError),
}

fn read(
    lake: &Lake,
    s: &Session,
    table: &str,
    sql: &str,
) -> Result<(Value, Vec<Vec<Value>>), KrishivError> {
    let (schema, batches) = block_on(async {
        let df = s.sql(sql).await?;
        Ok::<_, KrishivError>((df.schema().await?, df.collect().await?))
    })?;
    let schema = schema.fields().iter().map(|f| {
        let t = DataType::from_arrow_field(f).unwrap();
        json!([f.name(), t.simple_string(), f.is_nullable()])
    });
    Ok((schema.collect(), lake.rows(table, &batches)))
}

fn outcome(lake: &Lake, s: &Session, case: &str, want: &Value) -> Outcome {
    let table = table_of(case);
    let sql = want["sql"].as_str().or_else(|| statement(case));
    if let Some(sql) = sql {
        return match read(lake, s, &table, &lake.fill(sql, &table)) {
            Ok((schema, rows)) => Outcome::Rows {
                returned: Value::Null,
                schema,
                rows,
            },
            Err(e) => Outcome::Refused(false, e),
        };
    }
    let args = want["args"].as_str().unwrap_or_else(|| refused_args(case));
    let comma = if args.is_empty() { "" } else { ", " };
    let call = format!(
        "CALL o.system.create_changelog_view(table => 'db.{table}'{comma}{})",
        lake.fill(args, &table)
    );
    let returned = match run(s, &call) {
        Ok(batches) => json!(cells(&batches)),
        Err(e) => return Outcome::Refused(false, e),
    };
    let view = returned[0][0].as_str().unwrap();
    match read(lake, s, &table, &format!("SELECT * FROM {view}")) {
        Ok((schema, rows)) => Outcome::Rows {
            returned,
            schema,
            rows,
        },
        Err(e) => Outcome::Refused(true, e),
    }
}

/// Cases of the script that other tests here run.
fn elsewhere(case: &str) -> bool {
    case == "_oracle"
        || case.starts_with("ancestors_")
        || case.starts_with("view_after_commit_")
        || ["changes_reader", "describe_changes"].contains(&case)
}

/// What Krishiv answers where Spark fails, each for a fault of Spark or of Iceberg's Spark 3.5 parser: what Spark
/// answers to the same question asked in a way it takes.
fn answer_where_spark_fails(case: &str, spark: &str) -> Option<Value> {
    match case {
        // The column is resolved ignoring case or quotes, then looked up as written.
        "updates_ids_case" | "updates_ids_quoted" => Some(golden("updates_ids")),
        // Iceberg pushes the filter on `_change_ordinal` into the table's own files.
        "changes_projection" => {
            // Of `id`, `name`, `_change_type`, `_change_ordinal` and the snapshot.
            let all = golden("changes");
            let rows = all["rows"].as_array().into_iter().flatten();
            let rows = rows.filter(|r| r[0] == 2 && r[3].as_i64().unwrap() > 0);
            let rows: Vec<Value> = rows.map(|r| json!([r[2], r[0]])).collect();
            assert_eq!(rows.len(), 6);
            Some(json!({ "schema": [all["schema"][2], all["schema"][0]], "rows": rows }))
        }
        // `options_null`: Iceberg's own `CALL` grammar takes no NULL.
        // `changes_with`: Krishiv reads options on a table name in every profile.
        "options_null" | "changes_with" if spark == "3.5.9" => Some(golden(case)),
        _ => None,
    }
}

/// How `e` differs from the error of the golden run, if it does.
fn error_differs(lake: &Lake, case: &str, want: &Value, e: &KrishivError) -> Option<String> {
    let class = e.error_class().name();
    // `_pos`, `_spec_id` and `_deleted` are no columns of `t.changes` here; Spark's read of them fails in its executor.
    if case == "changes_metadata_columns" {
        return (!class.starts_with("UNRESOLVED_COLUMN")).then(|| format!("{class}: {e}"));
    }
    // Spark 3.5's class for this has no name of its own; here it is the class 4.0 gave it.
    if want["class"] == "_LEGACY_ERROR_TEMP_1113" {
        return (class != "UNSUPPORTED_FEATURE.TABLE_OPERATION").then(|| format!("{class}: {e}"));
    }
    if let Some(want) = want["class"].as_str() {
        return (class != want).then(|| format!("want {want}, got {class}: {e}"));
    }
    // A golden without a message leaves this empty, which is a difference below.
    let message = lake.fill(
        want["message"].as_str().unwrap_or_default(),
        &table_of(case),
    );
    // A failed task's text follows the name of the exception it wraps; a time is not compared.
    let message = match message.split_once("IllegalStateException: ") {
        Some((_, cause)) => cause.lines().next().unwrap_or_default().to_owned(),
        None => message,
    };
    let message = message.split("{time}").next().unwrap_or_default();
    (message.is_empty() || !e.to_string().contains(message))
        .then(|| format!("want {message:?}, got {class}: {e}"))
}

const GOLDENS: [(SparkProfile, &str, &str); 3] = [
    (
        SparkProfile::V3_5,
        "3.5.9",
        include_str!("../../../../tests/fixtures/iceberg-1.12.0/changelog-view-spark-3.5.9.json"),
    ),
    (
        SparkProfile::V4_0,
        "4.0.0",
        include_str!("../../../../tests/fixtures/iceberg-1.12.0/changelog-view-spark-4.0.0.json"),
    ),
    (
        SparkProfile::V4_1,
        "4.1.0",
        include_str!("../../../../tests/fixtures/iceberg-1.12.0/changelog-view-spark-4.1.0.json"),
    ),
];

/// Every case of the script: the name the procedure returns, the view's columns and rows, or the error and the
/// statement it comes from.
#[test]
fn changes_and_their_view_are_sparks() {
    let lake = lake();
    let mut diffs = Vec::new();
    for (profile, spark, golden) in GOLDENS {
        let s = session(&lake.server, profile, None);
        let golden: BTreeMap<String, Value> = serde_json::from_str(golden).unwrap();
        for (case, want) in golden.iter().filter(|(case, _)| !elsewhere(case)) {
            let mut differs = |what: String| diffs.push(format!("{spark} {case}: {what}"));
            let read_error = &want["read_error"];
            let call_error = &want["error"];
            let refused = !read_error.is_null() || !call_error.is_null();
            match outcome(&lake, &s, case, want) {
                Outcome::Refused(at_read, e) => {
                    let want = if at_read { read_error } else { call_error };
                    if want.is_null() {
                        differs(format!("read {at_read}: {}: {e}", e.error_class().name()));
                    } else if case == "updates_ids_empty" && spark == "3.5.9" {
                        // The Iceberg grammar of 3.5 takes no empty array; here it is 4.0's refusal.
                        if !e.to_string().contains("identifier columns are not set") {
                            differs(e.to_string());
                        }
                    } else if let Some(d) = error_differs(&lake, case, want, &e) {
                        differs(d);
                    }
                }
                Outcome::Rows {
                    returned,
                    schema,
                    rows,
                } => {
                    let instead = refused.then(|| answer_where_spark_fails(case, spark));
                    let want = match &instead {
                        Some(None) => {
                            differs(format!("answered, want {read_error} {call_error}"));
                            continue;
                        }
                        Some(Some(answer)) => answer,
                        None => want,
                    };
                    if returned != want["returned"] {
                        differs(format!("returned {returned}"));
                    }
                    if schema != want["schema"] {
                        differs(format!("columns {schema}, want {}", want["schema"]));
                    }
                    let want: Vec<Vec<Value>> =
                        serde_json::from_value(want["rows"].clone()).unwrap();
                    let want = sorted(want);
                    if rows != want {
                        differs(format!("rows {}\n    want {}", json!(rows), json!(want)));
                    }
                }
            }
        }
    }
    assert!(
        diffs.is_empty(),
        "{} cases:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

/// The golden of 4.1 named `case`.
fn golden(case: &str) -> Value {
    let all: BTreeMap<String, Value> = serde_json::from_str(GOLDENS[2].2).unwrap();
    all[case].clone()
}

/// The read options through the DataFrame reader, `DESCRIBE`, and the view after a later commit: its text is kept,
/// not its rows.
#[test]
fn the_reader_describe_and_a_later_commit() {
    let mut lake = Lake::new();
    let s = session(&lake.server, SparkProfile::V4_1, None);
    lake.table(
        &s,
        "t",
        "id BIGINT, name STRING",
        &[
            "INSERT INTO $t SELECT * FROM VALUES (1L,'a'),(2L,'b'),(3L,'c') AS v(id,name)",
            "UPDATE $t SET name='B' WHERE id=2",
            "INSERT INTO $t VALUES (4,'d')",
            "UPDATE $t SET name='b' WHERE id=2",
            "DELETE FROM $t WHERE id=1",
        ],
    );
    let start = lake.fill("{s3}", "t");
    let df = s
        .read()
        .option("start-snapshot-id", &start)
        .table("o.db.t.changes");
    let rows = lake.rows("t", &block_on(df.collect()).unwrap());
    // The file's carried-over row 4 is in another file here, or not: compare what a changelog keeps.
    let want: Vec<Vec<Value>> = serde_json::from_value(golden("changes_reader")).unwrap();
    assert_eq!(net(&rows), net(&want));

    // `DESCRIBE` reaches no table of a declared catalog yet: the names and types it would list are the reader's.
    let schema = block_on(df.schema()).unwrap();
    let columns = schema.fields().iter().map(|f| {
        let t = DataType::from_arrow_field(f).unwrap();
        json!([f.name(), t.simple_string()])
    });
    let described = golden("describe_changes");
    let described = described.as_array().unwrap().iter();
    let described = described.map(|row| json!([row[0], row[1]]));
    assert_eq!(columns.collect::<Value>(), described.collect::<Value>());
    for name in ["o.db.t", "o.db.t.changes"] {
        let e = run(&s, &format!("DESCRIBE {name}")).unwrap_err();
        let class = e.error_class();
        assert_eq!(class, ErrorClass::KrishivUnsupportedFeature, "{name}: {e}");
    }

    lake.table(&s, "later", "id BIGINT", &["INSERT INTO $t VALUES (1)"]);
    must(
        &s,
        "CALL o.system.create_changelog_view(table => 'db.later', changelog_view => 'later')",
    );
    lake.more(&s, "later", &["INSERT INTO $t VALUES (2)"]);
    let rows = lake.rows("later", &run(&s, "SELECT * FROM later").unwrap());
    assert_eq!(json!(rows), golden("view_after_commit_o")["rows"]);
}

/// `CALL system.ancestors_of` of every profile: the chain of snapshots with their times, or its error.
#[test]
fn the_ancestors_are_sparks() {
    let mut lake = Lake::new();
    let s = session(&lake.server, SparkProfile::V4_1, None);
    let inserts = [0, 1, 2, 3, 4].map(|v| format!("INSERT INTO $t VALUES ({v})"));
    let inserts = inserts.each_ref().map(String::as_str);
    lake.table(&s, "t", "id BIGINT", &inserts);
    let snapshots = &lake.snapshots["t"];
    for (profile, spark, golden) in GOLDENS {
        let s = session(&lake.server, profile, None);
        let golden: BTreeMap<String, Value> = serde_json::from_str(golden).unwrap();
        for (case, want) in golden.iter().filter(|(c, _)| c.starts_with("ancestors_")) {
            // Iceberg's own `CALL` grammar of 3.5 takes no NULL; here it is an absent argument, as in 4.0.
            if case == "ancestors_null_id" && want["args"].is_null() {
                continue;
            }
            let args = want["args"]
                .as_str()
                .unwrap_or_else(|| match case.as_str() {
                    "ancestors_empty_table" => "table => ''",
                    "ancestors_missing_table" => "table => 'db.nope'",
                    "ancestors_unknown_id" => "table => 'db.t', snapshot_id => 42",
                    other => panic!("the arguments of {other} are not written here"),
                });
            let sql = format!("CALL o.system.ancestors_of({})", lake.fill(args, "t"));
            match run(&s, &sql) {
                Ok(batches) => {
                    let rows = cells(&batches).into_iter().map(|r| {
                        let id = snapshots.iter().position(|(id, _)| json!(id) == r[0]);
                        let time = snapshots.iter().position(|(_, ms)| json!(ms) == r[1]);
                        json!([id, time])
                    });
                    assert_eq!(rows.collect::<Value>(), want["rows"], "{spark} {case}");
                }
                Err(e) => {
                    assert!(want["rows"].is_null(), "{spark} {case}: {e}");
                    let differs = error_differs(&lake, case, &want["error"], &e);
                    assert_eq!(differs, None, "{spark} {case}");
                }
            }
        }
    }
}

/// A struct inside a struct, read whole from the table, its changes and their view.
#[test]
fn a_nested_struct_of_the_changes_is_read() {
    let mut lake = Lake::new();
    let s = session(&lake.server, SparkProfile::V4_1, None);
    lake.table(
        &s,
        "n",
        "s STRUCT<i:STRUCT<x:INT,y:STRING>>",
        &["INSERT INTO $t VALUES (named_struct('i', named_struct('x', 1, 'y', 'a')))"],
    );
    must(
        &s,
        "CALL o.system.create_changelog_view(table => 'db.n', changelog_view => 'nested')",
    );
    for from in ["o.db.n", "o.db.n.changes", "nested"] {
        let rows = run(&s, &format!("SELECT s.i, s.i.x FROM {from}"));
        let rows = rows.unwrap_or_else(|e| panic!("{from}: {e}"));
        assert_eq!(json!(cells(&rows)), json!([[[1, "a"], 1]]), "{from}");
    }
}

/// `rows` without the pairs that only carry a row over to another file.
fn net(rows: &[Vec<Value>]) -> BTreeSet<String> {
    let of = |r: &[Value], kind: &str| {
        let mut r = r.to_vec();
        r[2] = json!(kind);
        r
    };
    let carried = |r: &[Value]| {
        let other = if r[2] == "INSERT" { "DELETE" } else { "INSERT" };
        rows.contains(&of(r, other))
    };
    rows.iter()
        .filter(|r| !carried(r))
        .map(|r| json!(r).to_string())
        .collect()
}

/// Answers `SELECT` on `db.t` with its decision; anything else is allowed.
struct SelectOnT(AccessDecision);

impl AccessPolicy for SelectOnT {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let asked = privilege == Privilege::Select
            && matches!(securable, Securable::Table(t) if t.name == "t");
        let decision = if asked {
            self.0.clone()
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// The changes are the table's rows: they need `SELECT` on the table, by name and through the procedure, and are
/// refused under a row filter or masks, which would not reach the rows a commit deleted.
#[test]
fn the_changes_need_an_unguarded_select_on_the_table() {
    let mut lake = Lake::new();
    let owner = session(&lake.server, SparkProfile::V4_1, None);
    lake.table(&owner, "t", "id BIGINT", &["INSERT INTO $t VALUES (1)"]);
    let denied = AccessDecision::Deny {
        reason: "closed".to_owned(),
    };
    // A procedure reads no table through the analyzer's guard, so `CALL` names the policy it cannot apply.
    let guarded = AccessDecision::AllowWith(krishiv_plan::analyzer::RowColumnPolicy {
        row_filter: None,
        column_masks: BTreeMap::new(),
    });
    for decision in [denied, guarded] {
        let what = format!("{decision:?}");
        let call = match &decision {
            AccessDecision::AllowWith(_) => ErrorClass::KrishivUnsupportedFeature,
            _ => ErrorClass::KrishivInsufficientPermissions,
        };
        let policy = Arc::new(SelectOnT(decision));
        let s = session(&lake.server, SparkProfile::V4_1, Some(policy));
        for sql in [
            "SELECT * FROM o.db.t.changes",
            "SELECT * FROM o.db.t.CHANGES",
            "SELECT * FROM o.db.t.files",
            "CALL o.system.create_changelog_view(table => 'db.t')",
        ] {
            let e = run(&s, sql).unwrap_err();
            let want = if sql.starts_with("CALL") {
                call
            } else {
                ErrorClass::KrishivInsufficientPermissions
            };
            assert_eq!(e.error_class(), want, "{what}: {sql}: {e}");
        }
    }
}

/// The view writes nothing to the catalog, so a read-only one has it too, the table's identifier fields included.
#[test]
fn a_read_only_catalog_has_the_changelog_view() {
    let lake = lake();
    let s = session_with(&lake.server, SparkProfile::V4_1, None, "false");
    must(
        &s,
        "CALL o.system.create_changelog_view(table => 'db.idf', compute_updates => true, changelog_view => 'v')",
    );
    let kinds = cells(&run(&s, "SELECT _change_type FROM v ORDER BY _change_type").unwrap());
    let kinds: Vec<&str> = kinds.iter().filter_map(|r| r[0].as_str()).collect();
    assert_eq!(kinds, ["INSERT", "UPDATE_AFTER", "UPDATE_BEFORE"]);
    assert!(run(&s, "INSERT INTO o.db.idf VALUES (2, 'c')").is_err());
}
