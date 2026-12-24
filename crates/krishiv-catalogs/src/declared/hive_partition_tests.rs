// SPDX-License-Identifier: Apache-2.0
//! Partitioned Hive tables against Spark (design `0.4-hive-tables.md`): every case of
//! `tests/fixtures/spark-4.2.0/hive-partitions` (written by `tests/scripts/gen_hive_partition_goldens.py`) is a table
//! real Spark wrote, its metastore entry and what Spark read back. A fake metastore serves the entry, and a session
//! reads the same files through a declared `hive` catalog.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array as _, RecordBatch};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};
use serde_json::Value;
use thrift::protocol::TType;

use super::HiveFactory;
use crate::hive::fake_metastore::{FakeMetastore, State};
use crate::hive::value::TValue;

/// Cases Krishiv does not answer as Spark does yet: the error it gives instead, and why.
const PENDING: [(&str, &str, &str); 0] = [];

/// The Hive table of `type_timestamp_ntz_hive` could not be created in Spark, so there is nothing to read.
const NOT_CREATED: &str = "type_timestamp_ntz_hive";

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.2.0/hive-partitions")
        .canonicalize()
        .unwrap()
}

fn cases() -> serde_json::Map<String, Value> {
    let text = std::fs::read_to_string(fixture().join("goldens.json")).unwrap();
    let all: Value = serde_json::from_str(&text).unwrap();
    all["cases"].as_object().unwrap().clone()
}

/// A JSON object of strings.
fn strings(v: &Value) -> BTreeMap<String, String> {
    let entries = v.as_object().into_iter().flatten();
    entries
        .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
        .collect()
}

/// `[[name, type], ..]` as thrift `FieldSchema`s.
fn field_schemas(columns: &Value) -> TValue {
    let columns = columns.as_array().unwrap().iter().map(|c| {
        TValue::Struct(vec![
            (1, TValue::string(c[0].as_str().unwrap())),
            (2, TValue::string(c[1].as_str().unwrap())),
        ])
    });
    TValue::List(TType::Struct, columns.collect())
}

/// A thrift `StorageDescriptor`, its location under the fixture's data folder.
fn storage(s: &Value, data: &str) -> TValue {
    let mut parameters = strings(&s["serde_parameters"]);
    for v in parameters.values_mut() {
        *v = v.replace("{WH}", data);
    }
    let text = |v: &Value| TValue::string(&v.as_str().unwrap().replace("{WH}", data));
    TValue::Struct(vec![
        (1, field_schemas(&s["columns"])),
        (2, text(&s["location"])),
        (3, text(&s["input_format"])),
        (
            7,
            TValue::Struct(vec![
                (2, text(&s["serde"])),
                (3, TValue::string_map(&parameters)),
            ]),
        ),
    ])
}

/// Adds the table `db`.`name` and its partitions to the metastore's state.
pub(super) fn add(state: &mut State, name: &str, metastore: &Value, data: &str) {
    let key = ("db".to_owned(), name.to_owned());
    let table = TValue::Struct(vec![
        (1, TValue::string(name)),
        (2, TValue::string("db")),
        (7, storage(&metastore["storage"], data)),
        (8, field_schemas(&metastore["partition_keys"])),
        (9, TValue::string_map(&strings(&metastore["parameters"]))),
        (
            12,
            TValue::string(metastore["table_type"].as_str().unwrap()),
        ),
    ]);
    state.tables.insert(key.clone(), table);
    let partitions = metastore["partitions"].as_array().unwrap();
    let partitions = partitions.iter().enumerate().map(|(i, p)| {
        let values = p["values"].as_array().unwrap().iter();
        let values = values.map(|v| TValue::string(v.as_str().unwrap()));
        let partition = TValue::Struct(vec![
            (1, TValue::List(TType::String, values.collect())),
            (2, TValue::string("db")),
            (3, TValue::string(name)),
            (6, storage(&p["storage"], data)),
            (7, TValue::string_map(&strings(&p["parameters"]))),
        ]);
        // The client treats a name as opaque.
        (format!("p={i}"), partition)
    });
    state.partitions.insert(key, partitions.collect());
}

pub(super) fn session(address: &str, settings: &[(&str, &str)]) -> Session {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(HiveFactory))
        .setting("krishiv.catalog.hms.type", "hive")
        .setting("krishiv.catalog.hms.uri", format!("thrift://{address}"));
    let mut runtime = EngineRuntime::builder().catalogs(setup);
    for (k, v) in settings {
        runtime = runtime.config(*k, *v);
    }
    let runtime = runtime.build().unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    s.conf().set("spark.sql.session.timeZone", "UTC").unwrap();
    s
}

/// A column's name, `simpleString` type and nullability.
pub(super) type Column = (String, String, bool);

/// The columns of an answer, and its rows with every value as a string.
pub(super) type Answer = (Vec<Column>, Vec<Vec<Option<String>>>);

/// The columns of `sql`, and its rows cast to strings as the generator casts them, sorted.
pub(super) fn read(s: &Session, sql: &str) -> Result<Answer, KrishivError> {
    let schema = block_on(async { s.sql(sql).await?.schema().await })?;
    let columns: Vec<Column> = schema
        .fields()
        .iter()
        .map(|f| {
            let ty = krishiv_types::DataType::from_arrow(f.data_type()).unwrap();
            (f.name().clone(), ty.simple_string(), f.is_nullable())
        })
        .collect();
    let casts: Vec<String> = columns
        .iter()
        .map(|(name, ..)| format!("CAST(`{name}` AS STRING) AS `{name}`"))
        .collect();
    let text = format!("SELECT {} FROM ({sql})", casts.join(", "));
    let batches: Vec<RecordBatch> = block_on(async { s.sql(&text).await?.collect().await })?;
    let mut rows = Vec::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            let cell = |c: &arrow_array::ArrayRef| {
                (!c.is_null(i)).then(|| match c.as_string_view_opt() {
                    Some(v) => v.value(i).to_owned(),
                    None => c.as_string::<i32>().value(i).to_owned(),
                })
            };
            rows.push(b.columns().iter().map(cell).collect());
        }
    }
    rows.sort();
    Ok((columns, rows))
}

/// How the answer to `sql`, Krishiv's spelling of one query, differs from Spark's (empty when it does not).
pub(super) fn compare(s: &Session, sql: &str, name: &str, query: &Value) -> String {
    let mut out = String::new();
    assert!(
        sql.contains("hms.db."),
        "{name}: the table's name is not in the query"
    );
    let got = read(s, sql);
    if let Some((_, class, _)) = PENDING.iter().find(|(case, ..)| *case == name) {
        match got {
            Err(e) if e.error_class().name() == *class => {}
            other => {
                let _ = writeln!(out, "{name}: pending case changed: {other:?}");
            }
        }
        return out;
    }
    match (query["error"].as_str(), got) {
        (None, Ok((columns, rows))) => {
            let want_columns: Vec<Column> = query["schema"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| {
                    let text = |i: usize| c[i].as_str().unwrap().to_owned();
                    (text(0), text(1), c[2].as_bool().unwrap())
                })
                .collect();
            let mut want: Vec<Vec<Option<String>>> = query["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| {
                    let cells = r.as_array().unwrap().iter();
                    cells.map(|v| v.as_str().map(str::to_owned)).collect()
                })
                .collect();
            want.sort();
            if columns != want_columns {
                let _ = writeln!(out, "{sql}: columns {columns:?}\n  Spark {want_columns:?}");
            }
            if rows != want {
                let _ = writeln!(out, "{sql}: rows {rows:?}\n  Spark {want:?}");
            }
        }
        // Spark's JVM error, a `SchemaColumnConvertNotSupportedException`, is this class of Spark 4.2.
        (Some("Py4JJavaError"), Err(e))
            if e.error_class() == ErrorClass::FailedReadFileParquetColumnDataTypeMismatch => {}
        (Some(want), Err(e)) if e.error_class().name() == want => {
            if let Some(message) = query["message"].as_str()
                && e.to_string() != message
            {
                let _ = writeln!(out, "{sql}: {e}\n  Spark {message}");
            }
        }
        (want, got) => {
            let _ = writeln!(out, "{sql}: {got:?}\n  Spark {want:?} {}", query["rows"]);
        }
    }
    out
}

#[test]
fn partitioned_tables_read_as_spark_reads_them() {
    let data = format!("file://{}", fixture().join("data").display());
    let cases = cases();
    let mut state = State::default();
    for (name, case) in cases.iter().filter(|(name, _)| *name != NOT_CREATED) {
        add(&mut state, name, &case["metastore"], &data);
    }
    let server = FakeMetastore::start(state);
    let s = session(&server.address, &[]);
    let (mut wrong, mut checked) = (String::new(), 0);
    for (name, case) in cases.iter().filter(|(name, _)| *name != NOT_CREATED) {
        for query in case["queries"].as_array().unwrap() {
            let sql = query["sql"].as_str().unwrap();
            let sql = sql.replace(&format!("FROM {name}"), &format!("FROM hms.db.{name}"));
            wrong.push_str(&compare(&s, &sql, name, query));
            checked += 1;
        }
    }
    assert!(checked > cases.len(), "only {checked} queries ran");
    assert!(wrong.is_empty(), "{wrong}");
}

#[test]
fn a_table_over_the_partition_limit_is_refused_and_not_cut_short() {
    let data = format!("file://{}", fixture().join("data").display());
    let cases = cases();
    let name = "orc_ds_escaped";
    let mut state = State::default();
    add(&mut state, name, &cases[name]["metastore"], &data);
    let server = FakeMetastore::start(state);
    let sql = format!("SELECT * FROM hms.db.{name}");
    let count = cases[name]["metastore"]["partitions"]
        .as_array()
        .unwrap()
        .len();

    let at_limit = count.to_string();
    let s = session(
        &server.address,
        &[("krishiv.catalog.maxPartitions", at_limit.as_str())],
    );
    assert_eq!(read(&s, &sql).unwrap().1.len(), count);

    let below = (count - 1).to_string();
    let s = session(
        &server.address,
        &[("krishiv.catalog.maxPartitions", below.as_str())],
    );
    let e = read(&s, &sql).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
    let text = e.to_string();
    assert!(text.contains("krishiv.catalog.maxPartitions"), "{text}");
    assert!(text.contains(name), "{text}");
}

/// A partitioned table with no partition in the metastore has its columns and no rows, whatever is on disk.
#[test]
fn a_table_without_partitions_has_no_rows() {
    let data = format!("file://{}", fixture().join("data").display());
    let cases = cases();
    for name in ["parquet_two_keys", "orc_two_keys"] {
        let mut metastore = cases[name]["metastore"].clone();
        metastore["partitions"] = Value::Array(Vec::new());
        let mut state = State::default();
        add(&mut state, name, &metastore, &data);
        let server = FakeMetastore::start(state);
        let s = session(&server.address, &[]);
        let (columns, rows) = read(&s, &format!("SELECT * FROM hms.db.{name}")).unwrap();
        assert_eq!((columns.len(), rows.len()), (3, 0), "{name}: {columns:?}");
        let count = read(&s, &format!("SELECT count(*) AS n FROM hms.db.{name}"));
        assert_eq!(count.unwrap().1, [vec![Some("0".to_owned())]], "{name}");
    }
}

/// Where the row data of a Parquet or ORC file ends and its footer begins. The rows start after the magic bytes.
fn data_end(name: &str, bytes: &[u8]) -> usize {
    let len = bytes.len();
    if name.starts_with("parquet") {
        let footer: [u8; 4] = bytes[len - 8..len - 4].try_into().unwrap();
        return len - 8 - usize::try_from(u32::from_le_bytes(footer)).unwrap();
    }
    // ORC: the last byte is the length of the postscript, a protobuf message whose field 1 is the
    // footer's length and field 5 the length of the metadata before it. The varints before them are skipped.
    let postscript = &bytes[len - 1 - usize::from(bytes[len - 1])..len - 1];
    let mut at = 0;
    let mut varint = || {
        let (mut value, mut shift) = (0_usize, 0);
        loop {
            let byte = postscript[at];
            at += 1;
            value |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                return value;
            }
        }
    };
    let mut before = postscript.len() + 1;
    loop {
        match varint() {
            0x08 => before += varint(),
            0x28 => return len - before - varint(),
            // Field 4, the version, is a packed list.
            0x22 => (0..varint()).for_each(|_| {
                varint();
            }),
            _ => {
                varint();
            }
        }
    }
}

/// The rows of one partition's files are overwritten, their footers kept (a table reads every footer when it opens):
/// a query that leaves the partition out answers, so it did not read those rows, and a query that needs them fails.
#[test]
fn a_filter_on_the_partition_columns_reads_only_the_matching_partitions() {
    let cases = cases();
    for name in ["parquet_two_keys", "orc_two_keys"] {
        let copy = tempfile::tempdir().unwrap();
        let mut broken = 0;
        for partition in cases[name]["metastore"]["partitions"].as_array().unwrap() {
            let location = partition["storage"]["location"].as_str().unwrap();
            let folder = location.strip_prefix("{WH}/").unwrap();
            let to = copy.path().join(folder);
            std::fs::create_dir_all(&to).unwrap();
            for file in std::fs::read_dir(fixture().join("data").join(folder)).unwrap() {
                let file = file.unwrap();
                let to = to.join(file.file_name());
                if folder.contains("Year=2024") {
                    let mut bytes = std::fs::read(file.path()).unwrap();
                    let end = data_end(name, &bytes);
                    let start = if name.starts_with("orc") { 3 } else { 4 };
                    assert!(start < end, "{name}: no rows found");
                    bytes[start..end].fill(0xff);
                    std::fs::write(to, bytes).unwrap();
                    broken += 1;
                } else {
                    std::fs::copy(file.path(), to).unwrap();
                }
            }
        }
        assert!(broken > 0, "{name}: no file of 2024 found");
        let data = format!("file://{}", copy.path().display());
        let mut state = State::default();
        add(&mut state, name, &cases[name]["metastore"], &data);
        let server = FakeMetastore::start(state);
        let s = session(&server.address, &[]);

        let sql = format!("SELECT id, region FROM hms.db.{name} WHERE year = 2023");
        let rows = read(&s, &sql).unwrap().1;
        let cell = |v: &str| Some(v.to_owned());
        assert_eq!(
            rows,
            [vec![cell("2"), cell("us")], vec![cell("3"), None]],
            "{name}"
        );
        let all = read(&s, &format!("SELECT * FROM hms.db.{name}"));
        assert!(all.is_err(), "{name}: {all:?}");
    }
}
