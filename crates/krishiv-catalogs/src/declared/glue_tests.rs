// SPDX-License-Identifier: Apache-2.0
//! Declared `glue` catalogs (design `0.4-hms-glue.md` §2): the factory's startup refusals, and an
//! Iceberg table a fake Glue server names read through a session, every request signed with the
//! declared keys.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::Arc;

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::catalog_decl::{CatalogDecl, CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CatalogFactory, CatalogSetup};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::PrivateAddresses;

use super::GlueFactory;
use super::metastore_test_tables::{EVOLVED_QUERY, evolved_iceberg, evolved_result, evolved_rows};
use super::read_tests::{FEW_THREADS, every_open_ends, pairs, rows, run};
use super::tests::deps;
use crate::http_test_server::{Reply, Seen, Server, serve};

const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";

fn action(seen: &Seen) -> &str {
    seen.header("x-amz-target")
        .and_then(|t| t.strip_prefix("AWSGlue."))
        .unwrap_or("")
}

/// A file holding the secret key, readable by its owner only.
fn secret_file(dir: &Path) -> String {
    let path = dir.join("glue-secret");
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(SECRET.as_bytes()).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    format!("file:{}", path.display())
}

/// A Glue server whose `db.t` is the Iceberg table at `metadata_location` with `columns`.
fn glue(metadata_location: &str, columns: &str) -> Server {
    let answer = format!(
        r#"{{"Table": {{"Name": "t", "DatabaseName": "db", "TableType": "EXTERNAL_TABLE",
            "StorageDescriptor": {{"Columns": [{columns}], "Location": "file:///unused"}},
            "Parameters": {{"table_type": "ICEBERG", "metadata_location": "{metadata_location}"}}}}}}"#
    );
    serve(move |r| match action(r) {
        "GetTable" => Reply::Json(200, answer.clone()),
        _ => Reply::Json(
            400,
            r#"{"__type": "com.amazonaws.glue#EntityNotFoundException", "Message": "no"}"#.into(),
        ),
    })
}

const ID_NAME: &str = r#"{"Name": "id", "Type": "bigint"}, {"Name": "name", "Type": "string"}"#;

fn session(server: &Server, secret: &str) -> Session {
    session_at(&server.base, secret)
}

fn session_at(endpoint: &str, secret: &str) -> Session {
    session_with(endpoint, secret, "8")
}

/// A session with `threads` `krishiv.io.blockingThreads`.
fn session_on(server: &Server, secret: &str, threads: &str) -> Session {
    session_with(&server.base, secret, threads)
}

fn session_with(endpoint: &str, secret: &str, threads: &str) -> Session {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(GlueFactory))
        .setting("krishiv.catalog.gl.type", "glue")
        .setting("krishiv.catalog.gl.option.region", "eu-west-1")
        .setting("krishiv.catalog.gl.option.endpoint", endpoint)
        .setting("krishiv.catalog.gl.option.accessKeyId", "AKIDEXAMPLE")
        .setting("krishiv.catalog.gl.option.secretAccessKey", secret);
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("krishiv.io.blockingThreads", threads)
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

#[test]
fn opens_end_on_few_blocking_threads() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = glue(&table.metadata_location, ID_NAME);
    let secret = secret_file(dir.path());
    for (threads, at_once) in FEW_THREADS {
        every_open_ends(
            session_on(&server, &secret, threads),
            "SELECT id, name FROM gl.db.t",
            at_once,
            pairs(&[(1, "a"), (2, "b"), (3, "c")]),
        );
    }
}

#[test]
fn an_iceberg_table_reads_through_its_metadata_location_with_signed_requests() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = glue(&table.metadata_location, ID_NAME);
    let s = session(&server, &secret_file(dir.path()));
    assert_eq!(
        rows(&s, "SELECT id, name FROM gl.db.t"),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );
    let seen = server.seen();
    assert!(seen.iter().any(|r| action(r) == "GetTable"));
    for r in &seen {
        let auth = r.header("authorization").unwrap_or("");
        assert!(auth.contains("Credential=AKIDEXAMPLE/"), "{auth}");
        assert!(!auth.contains(SECRET));
    }
}

/// A view Spark made runs its expanded text, in which a bare name is of the database it stores; Glue is asked for
/// the view and for its table once each. A view of Athena's has a text in another dialect and is refused.
#[test]
fn a_view_reads_the_tables_its_text_names() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let entry = |name: &str, kind: &str, more: &str| {
        format!(
            r#"{{"Table": {{"Name": "{name}", "DatabaseName": "db", "TableType": "{kind}",
                "StorageDescriptor": {{"Columns": [{ID_NAME}], "Location": "file:///unused"}}, {more}}}}}"#
        )
    };
    let t = entry(
        "t",
        "EXTERNAL_TABLE",
        &format!(
            r#""Parameters": {{"table_type": "ICEBERG", "metadata_location": "{}"}}"#,
            table.metadata_location
        ),
    );
    let v = entry(
        "v",
        "VIRTUAL_VIEW",
        r#""ViewExpandedText": "SELECT id, name FROM t WHERE id > 1",
           "Parameters": {"view.catalogAndNamespace.numParts": "2",
                          "view.catalogAndNamespace.part.0": "spark_catalog",
                          "view.catalogAndNamespace.part.1": "db"}"#,
    );
    let athena = entry(
        "athena",
        "VIRTUAL_VIEW",
        r#""ViewExpandedText": "/* Presto View */", "Parameters": {"presto_view": "true"}"#,
    );
    let server = serve(move |r| {
        let body: serde_json::Value = serde_json::from_str(&r.body).unwrap();
        match body["Name"].as_str() {
            Some("t") => Reply::Json(200, t.clone()),
            Some("v") => Reply::Json(200, v.clone()),
            Some("athena") => Reply::Json(200, athena.clone()),
            other => panic!("Glue was asked for {other:?}"),
        }
    });
    let s = session(&server, &secret_file(dir.path()));
    assert_eq!(
        rows(&s, "SELECT id, name FROM gl.db.v"),
        pairs(&[(2, "b"), (3, "c")])
    );
    assert_eq!(server.seen().len(), 2);
    let e = run(&s, "SELECT * FROM gl.db.athena").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
    assert!(e.to_string().contains("Athena"), "{e}");
}

/// Against a Glue emulator (nightly; skipped unless `KRISHIV_GLUE_INTEROP_ENDPOINT` is set): the
/// Iceberg table Spark made there (`tests/scripts/metastore_interop.sh`).
#[test]
fn a_glue_emulator_gives_sparks_rows() {
    let Ok(endpoint) = std::env::var("KRISHIV_GLUE_INTEROP_ENDPOINT") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let s = session_at(&endpoint, &secret_file(dir.path()));
    assert_eq!(
        rows(&s, "SELECT id, name FROM gl.interop.r ORDER BY id"),
        pairs(&[(1, "a"), (2, "b"), (3, "Zoë")])
    );
}

/// Glue mirrors an Iceberg table's columns lower-cased, and keeps the columns of earlier schemas
/// marked `iceberg.field.current = false`. Spark reads the metadata file's schema, and so does
/// the load.
#[test]
fn an_iceberg_table_reads_with_the_schema_of_its_metadata_file() {
    let dir = tempfile::tempdir().unwrap();
    let location = evolved_iceberg(dir.path());
    let server = glue(
        &location,
        r#"{"Name": "id", "Type": "bigint"},
           {"Name": "username", "Type": "string"},
           {"Name": "name", "Type": "string", "Parameters": {"iceberg.field.current": "false"}},
           {"Name": "seenat", "Type": "timestamp"},
           {"Name": "point", "Type": "struct<x:int>"}"#,
    );
    let s = session(&server, &secret_file(dir.path()));
    let (names, rows) = evolved_result(&s, &format!("{EVOLVED_QUERY}gl.db.t"));
    assert_eq!(names[..2], ["id".to_owned(), "userName".to_owned()]);
    assert_eq!(rows, evolved_rows());
}

fn declaration(pairs: &[(&str, &str)]) -> Result<CatalogDecl, KrishivError> {
    let mut d = CatalogDeclarations::parse(
        pairs.iter().copied(),
        DeclMode::Embedded,
        &[CatalogType::Glue],
        None,
    )?;
    Ok(d.catalogs.remove(0))
}

#[test]
fn the_factory_refuses_what_it_cannot_serve() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let base = [
        ("krishiv.catalog.gl.type", "glue"),
        ("krishiv.catalog.gl.option.region", "eu-west-1"),
        ("krishiv.catalog.gl.option.accessKeyId", "AKIDEXAMPLE"),
        (
            "krishiv.catalog.gl.option.secretAccessKey",
            "env:GLUE_SECRET",
        ),
    ];
    let validate =
        |pairs: &[(&str, &str)]| declaration(pairs).and_then(|d| GlueFactory.validate(&d, &deps));
    validate(&base).unwrap();
    let with = |extra: (&'static str, &'static str)| {
        let mut pairs: Vec<_> = base
            .iter()
            .filter(|(k, _)| *k != extra.0)
            .copied()
            .collect();
        pairs.push(extra);
        validate(&pairs)
    };
    with((
        "krishiv.catalog.gl.option.sessionToken",
        "file:/run/glue-token",
    ))
    .unwrap();
    with(("krishiv.catalog.gl.option.catalogId", "123456789012")).unwrap();
    with(("krishiv.catalog.gl.option.accessKeyId", "env:GLUE_KEY_ID")).unwrap();
    with(("krishiv.catalog.gl.option.write", "true")).unwrap();
    // A secret written as it is, never as a reference, is refused and not echoed.
    let e = with((
        "krishiv.catalog.gl.option.sessionToken",
        "IQoJb3JpZ2luX2VjE",
    ))
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
    assert!(!e.to_string().contains("IQoJb3JpZ2luX2VjE"), "{e}");
    let e = validate(&[
        ("krishiv.catalog.gl.type", "glue"),
        ("krishiv.catalog.gl.option.region", "eu-west-1"),
        ("krishiv.catalog.gl.option.accessKeyId", "AKIDEXAMPLE"),
        ("krishiv.catalog.gl.option.secretAccessKey", SECRET),
    ])
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
    assert!(!e.to_string().contains(SECRET), "{e}");
    // No keys: the credentials of the process, asked for when the first request is signed.
    let keyless = [
        ("krishiv.catalog.gl.type", "glue"),
        ("krishiv.catalog.gl.option.region", "eu-west-1"),
    ];
    validate(&keyless).unwrap();
    // Some of the keys is a mistake, not a request for the default credentials.
    for part in [
        ("krishiv.catalog.gl.option.accessKeyId", "AKIDEXAMPLE"),
        (
            "krishiv.catalog.gl.option.secretAccessKey",
            "env:GLUE_SECRET",
        ),
        ("krishiv.catalog.gl.option.sessionToken", "env:GLUE_TOKEN"),
    ] {
        let e = validate(&[keyless[0], keyless[1], part]).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInvalidConfigValue,
            "{e}"
        );
        assert!(e.to_string().contains("accessKeyId"), "{e}");
    }
    let e = validate(&[
        ("krishiv.catalog.gl.type", "glue"),
        ("krishiv.catalog.gl.option.accessKeyId", "AKIDEXAMPLE"),
        (
            "krishiv.catalog.gl.option.secretAccessKey",
            "env:GLUE_SECRET",
        ),
    ])
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
    assert!(e.to_string().contains("region"), "{e}");
    let e = with(("krishiv.catalog.gl.option.region", "Not A Region")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
}

/// An `http://` endpoint would send the signed requests and the session token in clear: in server
/// mode the declaration needs `allowInsecure`, and the factory holds the same rule.
#[test]
fn an_http_endpoint_needs_allow_insecure_in_server_mode() {
    let base = [
        ("krishiv.catalog.gl.type", "glue"),
        ("krishiv.catalog.gl.option.region", "eu-west-1"),
        (
            "krishiv.catalog.gl.option.endpoint",
            "http://glue.internal:80",
        ),
        ("krishiv.catalog.gl.option.accessKeyId", "AKIDEXAMPLE"),
        (
            "krishiv.catalog.gl.option.secretAccessKey",
            "env:GLUE_SECRET",
        ),
    ];
    let parse = |pairs: &[(&str, &str)], mode| {
        CatalogDeclarations::parse(pairs.iter().copied(), mode, &[CatalogType::Glue], None)
    };
    let e = parse(&base, DeclMode::Server).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
    assert!(e.to_string().contains("option.endpoint"), "{e}");
    let mut insecure = base.to_vec();
    insecure.push(("krishiv.catalog.gl.allowInsecure", "true"));
    let d = parse(&insecure, DeclMode::Server).unwrap();
    assert!(!d.warnings.is_empty());
    let server = deps(DeclMode::Server, PrivateAddresses::Allow);
    GlueFactory.validate(&d.catalogs[0], &server).unwrap();
    // Embedded use may reach a local endpoint over http without the flag.
    let d = parse(&base, DeclMode::Embedded).unwrap();
    GlueFactory
        .validate(
            &d.catalogs[0],
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap();
    // A declaration that reached the factory some other way is still refused.
    let mut decl = d.catalogs[0].clone();
    decl.allow_insecure = false;
    let e = GlueFactory.validate(&decl, &server).unwrap_err();
    assert!(e.to_string().contains("option.endpoint"), "{e}");
    let e = parse(
        &[
            ("krishiv.catalog.gl.type", "glue"),
            ("krishiv.catalog.gl.option.region", "eu-west-1"),
            ("krishiv.catalog.gl.option.endpoint", "ftp://glue.internal"),
        ],
        DeclMode::Embedded,
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
}
