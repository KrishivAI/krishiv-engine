// SPDX-License-Identifier: Apache-2.0
//! Declared `hive` catalogs (design `0.4-hms-glue.md` §2): the factory's startup refusals, and tables
//! a fake thrift metastore names read through a session: an Iceberg table the connector wrote (by its
//! `metadata_location`), Parquet files, and the refusals of a schema that differs and a CSV table.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::catalog_decl::{CatalogDecl, CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CatalogFactory, CatalogSetup};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::PrivateAddresses;
use thrift::protocol::{TListIdentifier, TOutputProtocol, TStructIdentifier, TType};

use super::HiveFactory;
use super::metastore_test_tables::{
    EVOLVED_QUERY, delta_table, evolved_iceberg, evolved_result, evolved_rows,
};
use super::read_tests::{FEW_THREADS, every_open_ends, pairs, rows};
use super::tests::deps;
use crate::hive::test_server::fake::{
    field, map_field, reply_with, serve_connections, string_field, struct_field,
};

/// A Hive table as the fake metastore sends it.
struct Table {
    cols: Vec<(&'static str, &'static str)>,
    location: String,
    input_format: &'static str,
    serde: &'static str,
    /// The serde's parameters (Spark's `path` of a data source table).
    serde_params: Vec<(&'static str, String)>,
    params: Vec<(&'static str, String)>,
}

fn write(o: &mut dyn TOutputProtocol, t: &Table) -> thrift::Result<()> {
    string_field(o, 1, "t")?;
    string_field(o, 2, "db")?;
    struct_field(o, 7, |o| {
        field(o, TType::List, 1)?;
        o.write_list_begin(&TListIdentifier::new(
            TType::Struct,
            i32::try_from(t.cols.len()).unwrap(),
        ))?;
        for (name, ty) in &t.cols {
            o.write_struct_begin(&TStructIdentifier::new("FieldSchema"))?;
            string_field(o, 1, name)?;
            string_field(o, 2, ty)?;
            o.write_field_stop()?;
            o.write_struct_end()?;
        }
        o.write_list_end()?;
        o.write_field_end()?;
        string_field(o, 2, &t.location)?;
        string_field(o, 3, t.input_format)?;
        struct_field(o, 7, |o| {
            string_field(o, 2, t.serde)?;
            let serde_params: Vec<(&str, &str)> = t
                .serde_params
                .iter()
                .map(|(k, v)| (*k, v.as_str()))
                .collect();
            map_field(o, 3, &serde_params)
        })
    })?;
    let params: Vec<(&str, &str)> = t.params.iter().map(|(k, v)| (*k, v.as_str())).collect();
    map_field(o, 9, &params)?;
    string_field(o, 12, "EXTERNAL_TABLE")
}

/// A metastore answering `calls` `get_table` calls on one connection with `t`.
/// A metastore that answers `calls` calls with `t`. A table that cannot be read takes two: one asks whether the name
/// is a view, and one why the table cannot be read.
fn metastore(calls: usize, t: Table) -> (String, std::thread::JoinHandle<()>) {
    serve_connections(1, calls, move |method, seq, o| {
        reply_with(o, method, seq, |o| struct_field(o, 0, |o| write(o, &t)))
    })
}

fn iceberg(dir: &Path, cols: Vec<(&'static str, &'static str)>) -> Table {
    let written = write_table(dir).unwrap();
    Table {
        cols,
        location: written.location,
        input_format: "org.apache.hadoop.mapred.FileInputFormat",
        serde: "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
        serde_params: Vec::new(),
        params: vec![
            ("table_type", "ICEBERG".to_owned()),
            ("metadata_location", written.metadata_location),
        ],
    }
}

fn declaration(pairs: &[(&str, &str)]) -> Result<CatalogDecl, KrishivError> {
    let mut d = CatalogDeclarations::parse(
        pairs.iter().copied(),
        DeclMode::Embedded,
        &[CatalogType::Hive],
        None,
    )?;
    Ok(d.catalogs.remove(0))
}

fn session(address: &str) -> Session {
    session_at(&format!("thrift://{address}"))
}

fn session_at(uri: &str) -> Session {
    session_with(uri, "8")
}

/// A session with `threads` `krishiv.io.blockingThreads`.
fn session_on(address: &str, threads: &str) -> Session {
    session_with(&format!("thrift://{address}"), threads)
}

fn session_with(uri: &str, threads: &str) -> Session {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(HiveFactory))
        .setting("krishiv.catalog.hms.type", "hive")
        .setting("krishiv.catalog.hms.uri", uri);
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("krishiv.io.blockingThreads", threads)
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

#[test]
fn a_table_reads_past_a_metastore_that_is_down() {
    // Whichever is tried first: nothing listens on port 1.
    let dir = tempfile::tempdir().unwrap();
    let (address, server) = metastore(
        1,
        iceberg(dir.path(), vec![("id", "bigint"), ("name", "string")]),
    );
    let s = session_at(&format!(
        "thrift://127.0.0.1:1,thrift://{address},thrift://127.0.0.1:1,"
    ));
    assert_eq!(
        rows(&s, "SELECT id, name FROM hms.db.t"),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );
    server.join().unwrap();
}

/// Against a real metastore (nightly; skipped unless `KRISHIV_HMS_INTEROP_URI` is set): tables Spark made
/// (`tests/scripts/metastore_interop.sh`, which checks Spark's rows against the same list), each read by
/// sessions of their own so that the dead address is the first one tried in some of them.
#[test]
fn a_real_metastore_gives_sparks_rows_past_a_dead_uri() {
    let Ok(uri) = std::env::var("KRISHIV_HMS_INTEROP_URI") else {
        return;
    };
    for table in ["r", "p", "s"] {
        for _ in 0..8 {
            let s = session_at(&format!("thrift://127.0.0.1:1,{uri}"));
            assert_eq!(
                rows(
                    &s,
                    &format!("SELECT id, name FROM hms.interop.{table} ORDER BY id")
                ),
                pairs(&[(1, "a"), (2, "b"), (3, "Zoë")]),
                "{table}"
            );
        }
    }
}

#[test]
fn every_uri_of_the_list_is_checked() {
    for (uri, ok) in [
        ("thrift://a:9083,thrift://b:9083", true),
        // Spark ignores a trailing comma, and refuses a space or an empty entry.
        ("thrift://a:9083,", true),
        ("thrift://a:9083,,", true),
        ("thrift://a:9083, thrift://b:9083", false),
        ("thrift://a:9083 ,thrift://b:9083", false),
        ("thrift://a:9083,,thrift://b:9083", false),
        ("thrift://a:9083,b:9083", false),
        ("thrift://a:9083,http://b:9083", false),
        ("thrift://a:9083,thrift://b", false),
    ] {
        let decl = declaration(&[
            ("krishiv.catalog.hms.type", "hive"),
            ("krishiv.catalog.hms.uri", uri),
        ])
        .unwrap();
        let checked =
            HiveFactory.validate(&decl, &deps(DeclMode::Embedded, PrivateAddresses::Allow));
        assert_eq!(checked.is_ok(), ok, "{uri}: {checked:?}");
    }
}

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

#[test]
fn an_iceberg_table_reads_through_its_metadata_location_and_its_answer_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    // One call only: the second query is answered from the table cache.
    let (address, server) = metastore(
        1,
        iceberg(dir.path(), vec![("id", "bigint"), ("name", "string")]),
    );
    let s = session(&address);
    assert_eq!(
        rows(&s, "SELECT id, name FROM hms.db.t"),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM hms.db.t WHERE id > 2"),
        pairs(&[(3, "c")])
    );
    drop(s);
    server.join().unwrap();
}

#[test]
fn refresh_table_asks_the_metastore_again() {
    let dir = tempfile::tempdir().unwrap();
    let (address, server) = metastore(
        2,
        iceberg(dir.path(), vec![("id", "bigint"), ("name", "string")]),
    );
    let s = session(&address);
    assert_eq!(rows(&s, "SELECT id, name FROM hms.db.t").len(), 3);
    run(&s, "REFRESH TABLE hms.db.t").unwrap();
    assert_eq!(rows(&s, "SELECT id, name FROM hms.db.t").len(), 3);
    drop(s);
    server.join().unwrap();
}

/// The metastore mirrors an Iceberg table's columns lower-cased in Hive type strings, which lose
/// `timestamp` (no zone) and a struct field's `NOT NULL`. Spark reads the metadata file's schema,
/// and so does the load.
#[test]
fn an_iceberg_table_reads_with_the_schema_of_its_metadata_file() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = iceberg(
        dir.path(),
        vec![
            ("id", "bigint"),
            ("username", "string"),
            ("seenat", "timestamp"),
            ("point", "struct<x:int>"),
        ],
    );
    t.params = vec![
        ("table_type", "ICEBERG".to_owned()),
        ("metadata_location", evolved_iceberg(dir.path())),
    ];
    let (address, server) = metastore(1, t);
    let s = session(&address);
    let (names, rows) = evolved_result(&s, &format!("{EVOLVED_QUERY}hms.db.t"));
    assert_eq!(names[..2], ["id".to_owned(), "userName".to_owned()]);
    assert_eq!(rows, evolved_rows());
    drop(s);
    server.join().unwrap();
}

/// A Delta table under `dir` as Spark registers it: no usable columns, its directory as the serde
/// `path` and a placeholder location.
fn spark_delta(dir: &Path) -> Table {
    let data = dir.join("t");
    delta_table(&data);
    Table {
        cols: vec![("col", "array<string>")],
        location: krishiv_exec::files::file_url(&dir.join("t-__PLACEHOLDER__")),
        input_format: "org.apache.hadoop.mapred.SequenceFileInputFormat",
        serde: "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
        serde_params: vec![("path", krishiv_exec::files::file_url(&data))],
        params: vec![("spark.sql.sources.provider", "delta".to_owned())],
    }
}

#[test]
fn opens_end_on_few_blocking_threads() {
    for (threads, at_once) in FEW_THREADS {
        let dir = tempfile::tempdir().unwrap();
        let cols = vec![("id", "bigint"), ("name", "string")];
        let (address, _server) = metastore(1, iceberg(dir.path(), cols));
        every_open_ends(
            session_on(&address, threads),
            "SELECT id, name FROM hms.db.t",
            at_once,
            pairs(&[(1, "a"), (2, "b"), (3, "c")]),
        );
    }
}

#[test]
fn delta_opens_end_on_few_blocking_threads() {
    for (threads, at_once) in FEW_THREADS {
        let dir = tempfile::tempdir().unwrap();
        let (address, _server) = metastore(1, spark_delta(dir.path()));
        every_open_ends(
            session_on(&address, threads),
            "SELECT id, name FROM hms.db.t",
            at_once,
            pairs(&[(1, "a"), (2, "b")]),
        );
    }
}

/// Spark registers a Delta table with no usable columns and its directory as the serde `path`;
/// the location is a placeholder. The load reads the columns from the log.
#[test]
fn a_spark_delta_table_reads_its_log_at_the_serde_path() {
    let dir = tempfile::tempdir().unwrap();
    let (address, _server) = metastore(1, spark_delta(dir.path()));
    assert_eq!(
        rows(&session(&address), "SELECT id, name FROM hms.db.t"),
        pairs(&[(1, "a"), (2, "b")])
    );
}

#[test]
fn an_iceberg_table_without_a_metadata_location_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = iceberg(dir.path(), vec![("id", "bigint"), ("name", "string")]);
    t.params.retain(|(k, _)| *k != "metadata_location");
    let (address, _server) = metastore(2, t);
    let e = run(&session(&address), "SELECT * FROM hms.db.t").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
}

/// Two rows of Parquet under `dir`.
fn write_rows(dir: &Path) {
    let s = Session::builder().build().unwrap();
    block_on(async {
        s.sql("SELECT * FROM VALUES (CAST(1 AS BIGINT), 'a'), (CAST(2 AS BIGINT), 'b') AS v(id, name)")
            .await?
            .write()
            .mode("overwrite")
            .parquet(dir.to_str().unwrap())
            .await
    })
    .unwrap();
}

fn hive_table(dir: &Path, serde: &'static str) -> Table {
    Table {
        cols: vec![("id", "bigint"), ("name", "string")],
        location: krishiv_exec::files::file_url(dir),
        input_format: "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
        serde,
        serde_params: Vec::new(),
        params: vec![("EXTERNAL", "TRUE".to_owned())],
    }
}

#[test]
fn a_hive_parquet_table_reads_its_files() {
    let dir = tempfile::tempdir().unwrap();
    write_rows(dir.path());
    let (address, _server) = metastore(
        1,
        hive_table(
            dir.path(),
            "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
        ),
    );
    assert_eq!(
        rows(&session(&address), "SELECT id, name FROM hms.db.t"),
        pairs(&[(1, "a"), (2, "b")])
    );
}

fn text_table(dir: &Path, serde: &'static str) -> Table {
    Table {
        input_format: "org.apache.hadoop.mapred.TextInputFormat",
        ..hive_table(dir, serde)
    }
}

#[test]
fn a_hive_text_table_reads_with_its_delimiters_null_text_and_char_columns() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("f"), "1|ab\n2|abcd\n3|none\n").unwrap();
    let mut t = text_table(
        dir.path(),
        "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
    );
    t.cols = vec![("id", "bigint"), ("name", "char(3)")];
    t.serde_params = vec![("field.delim", "|".to_owned())];
    t.params
        .push(("serialization.null.format", "none".to_owned()));
    let (address, _server) = metastore(1, t);
    assert_eq!(
        rows(
            &session(&address),
            "SELECT id, coalesce(concat('[', name, ']'), 'NULL') FROM hms.db.t"
        ),
        pairs(&[(1, "[ab ]"), (2, "[abc]"), (3, "NULL")])
    );
}

#[test]
fn an_opencsv_table_has_string_columns_whatever_it_declares() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("f"), "\"1\",\"a,b\"\n2,c\n").unwrap();
    let t = text_table(dir.path(), "org.apache.hadoop.hive.serde2.OpenCSVSerde");
    let (address, _server) = metastore(1, t);
    assert_eq!(
        rows(
            &session(&address),
            "SELECT CAST(id AS BIGINT), concat(typeof(id), ' ', name) FROM hms.db.t"
        ),
        pairs(&[(1, "string a,b"), (2, "string c")])
    );
}

#[test]
fn a_text_table_with_a_nested_char_or_another_input_format_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe";
    let mut nested = text_table(dir.path(), lazy);
    nested.cols = vec![("a", "array<char(3)>")];
    let mut sequence = text_table(dir.path(), lazy);
    sequence.input_format = "org.apache.hadoop.mapred.SequenceFileInputFormat";
    for (t, want) in [
        (nested, "CHAR or VARCHAR inside"),
        (sequence, "whose format Krishiv does not read"),
    ] {
        let (address, _server) = metastore(2, t);
        let e = run(&session(&address), "SELECT * FROM hms.db.t").unwrap_err();
        assert!(e.to_string().contains(want), "{e}");
    }
}

#[test]
fn a_csv_table_and_an_unknown_format_are_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let mut csv = text_table(dir.path(), "org.apache.hadoop.hive.serde2.OpenCSVSerde");
    // Spark's own CSV source, whatever the storage says.
    csv.params
        .push(("spark.sql.sources.provider", "csv".to_owned()));
    let (address, _server) = metastore(1, csv);
    let e = run(&session(&address), "SELECT * FROM hms.db.t").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(
        e.to_string().contains("CSV table of the Hive metastore"),
        "{e}"
    );

    let mut avro = hive_table(dir.path(), "org.apache.hadoop.hive.serde2.avro.AvroSerDe");
    avro.input_format = "org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat";
    let (address, _server) = metastore(2, avro);
    let e = run(&session(&address), "SELECT * FROM hms.db.t").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
    assert!(
        e.to_string().contains("whose format Krishiv does not read"),
        "{e}"
    );
}

#[test]
fn a_write_and_dml_are_refused_by_the_capability_check() {
    let dir = tempfile::tempdir().unwrap();
    let (address, _server) = metastore(
        1,
        iceberg(dir.path(), vec![("id", "bigint"), ("name", "string")]),
    );
    let e = run(&session(&address), "INSERT INTO hms.db.t VALUES (4, 'd')").unwrap_err();
    assert!(
        matches!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureCatalogOperation
                | ErrorClass::UnsupportedFeatureTableOperation
                | ErrorClass::KrishivUnsupportedFeature
        ),
        "{e}"
    );
}

#[test]
fn the_factory_refuses_what_it_cannot_serve() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let base = [
        ("krishiv.catalog.hms.type", "hive"),
        ("krishiv.catalog.hms.uri", "thrift://hms.example.com:9083"),
    ];
    HiveFactory
        .validate(&declaration(&base).unwrap(), &deps)
        .unwrap();
    let with = |extra: (&'static str, &'static str)| {
        let mut pairs = base.to_vec();
        pairs.push(extra);
        declaration(&pairs).and_then(|d| HiveFactory.validate(&d, &deps))
    };
    // Writes are built (IF-2 PR 3): option.write is accepted either way.
    with(("krishiv.catalog.hms.option.write", "true")).unwrap();
    with(("krishiv.catalog.hms.option.write", "false")).unwrap();
    let e = with(("krishiv.catalog.hms.option.write", "yes")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
    with(("krishiv.catalog.hms.option.requestTimeout", "5s")).unwrap();
    let e = with(("krishiv.catalog.hms.option.requestTimeout", "soon")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
    let e = with(("krishiv.catalog.hms.auth", "token"))
        .or_else(|_| {
            declaration(&[
                ("krishiv.catalog.hms.type", "hive"),
                ("krishiv.catalog.hms.uri", "thrift://hms.example.com:9083"),
                ("krishiv.catalog.hms.auth", "token"),
                ("krishiv.catalog.hms.token", "env:HMS_TOKEN"),
            ])
            .and_then(|d| HiveFactory.validate(&d, &deps))
        })
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    let e = declaration(&[
        ("krishiv.catalog.hms.type", "hive"),
        ("krishiv.catalog.hms.uri", "thrift://hms.example.com"),
    ])
    .and_then(|d| HiveFactory.validate(&d, &deps))
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
}

/// A declared Delta table is written with its own log's defaults, never NULL and never those of a
/// session catalog table of the same name.
#[test]
fn a_session_write_takes_the_declared_tables_defaults() {
    use super::delta_test_tables::{write_log, write_rows};

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("t");
    let file = write_rows(&data);
    let protocol =
        r#"{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["allowColumnDefaults"]}"#;
    write_log(&data, &file, protocol, "{}");
    let log = data.join("_delta_log/00000000000000000000.json");
    let bare = r#"name\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}"#;
    let defaulted = r#"name\",\"type\":\"string\",\"nullable\":true,\"metadata\":{\"CURRENT_DEFAULT\":\"'z'\"}"#;
    let commit = std::fs::read_to_string(&log).unwrap();
    assert!(commit.contains(bare));
    std::fs::write(&log, commit.replace(bare, defaulted)).unwrap();
    let t = Table {
        cols: vec![("col", "array<string>")],
        location: krishiv_exec::files::file_url(&dir.path().join("t-__PLACEHOLDER__")),
        input_format: "org.apache.hadoop.mapred.SequenceFileInputFormat",
        serde: "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
        serde_params: vec![("path", krishiv_exec::files::file_url(&data))],
        params: vec![("spark.sql.sources.provider", "delta".to_owned())],
    };
    let (address, _server) = metastore(1000, t);
    let s = session(&address);
    let sql = |q: &str| run(&s, q).unwrap();
    sql("CREATE DATABASE db");
    sql("CREATE TABLE db.t (id BIGINT, name STRING DEFAULT 'wrong') USING parquet");

    sql("INSERT INTO hms.db.t (id) VALUES (3)");
    sql("INSERT INTO hms.db.t VALUES (4, DEFAULT)");
    block_on(async {
        let added = s.sql("SELECT CAST(5 AS BIGINT) AS id").await?;
        added.write_to_table("hms.db.t").append().await
    })
    .unwrap();
    sql("UPDATE hms.db.t SET name = DEFAULT WHERE id = 1");
    sql(
        "MERGE INTO hms.db.t t USING (SELECT CAST(6 AS BIGINT) AS id) s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM hms.db.t"),
        pairs(&[(1, "z"), (2, "b"), (3, "z"), (4, "z"), (5, "z"), (6, "z")])
    );
}

const KERBEROS: [(&str, &str); 6] = [
    ("krishiv.catalog.hms.type", "hive"),
    ("krishiv.catalog.hms.uri", "thrift://hms.example.com:9083"),
    (
        "krishiv.catalog.hms.option.kerberos.principal",
        "krishiv@EXAMPLE.COM",
    ),
    (
        "krishiv.catalog.hms.option.kerberos.keytab",
        "/etc/krishiv/krishiv.keytab",
    ),
    (
        "krishiv.catalog.hms.option.kerberos.servicePrincipal",
        "hive/_HOST@EXAMPLE.COM",
    ),
    (
        "krishiv.catalog.hms.option.kerberos.kdc",
        "kdc1.example.com,kdc2.example.com:750",
    ),
];

#[cfg(feature = "kerberos")]
#[test]
fn a_kerberos_login_needs_all_its_options() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let decl = declaration(&KERBEROS).unwrap();
    HiveFactory.validate(&decl, &deps).unwrap();
    // The KDCs are declared hosts, so the egress rule lets them be private addresses.
    let hosts = decl.declared_hosts();
    for host in ["hms.example.com", "kdc1.example.com", "kdc2.example.com"] {
        assert!(hosts.iter().any(|h| h == host), "{hosts:?}");
    }
    for left_out in 2..KERBEROS.len() {
        let mut pairs = KERBEROS.to_vec();
        let (key, _) = pairs.remove(left_out);
        let e = HiveFactory
            .validate(&declaration(&pairs).unwrap(), &deps)
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivInvalidConfigValue);
        assert!(e.to_string().contains(key), "{e}");
    }
    let mut pairs = KERBEROS.to_vec();
    pairs.push(("krishiv.catalog.hms.option.kerberos.protection", "none"));
    let e = HiveFactory
        .validate(&declaration(&pairs).unwrap(), &deps)
        .unwrap_err();
    assert!(e.to_string().contains("integrity or privacy"), "{e}");
}

#[cfg(not(feature = "kerberos"))]
#[test]
fn a_build_without_kerberos_refuses_its_options() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let e = HiveFactory
        .validate(&declaration(&KERBEROS).unwrap(), &deps)
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(e.to_string().contains("feature `kerberos`"), "{e}");
}
