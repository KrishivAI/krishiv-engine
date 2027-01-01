// SPDX-License-Identifier: Apache-2.0
//! The `unity` factory against a fake Unity Catalog server.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::sync::Arc;

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::{NameForm, TableIdent};
use krishiv_plan::{TableVersion, TableVersionSpec};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogCaller, CatalogFactory};
use krishiv_store::egress::PrivateAddresses;

use super::UnityFactory;
use super::tests::{deps, ident, path};
use crate::http_test_server::{Reply, Server, serve};

const TABLE: &str = r#"{"name": "t", "catalog_name": "lake", "schema_name": "db", "table_type": "EXTERNAL",
    "data_source_format": "DELTA", "storage_location": "s3://bucket/t",
    "columns": [{"name": "x", "type_text": "int", "position": 0, "nullable": true}]}"#;

fn server() -> Server {
    serve(|r| match path(r) {
        "/api/2.1/unity-catalog/tables/lake.db.t" => Reply::Json(200, TABLE.into()),
        "/api/2.1/unity-catalog/schemas" => {
            Reply::Json(200, r#"{"schemas": [{"name": "db"}]}"#.into())
        }
        "/api/2.1/unity-catalog/tables" if r.target.contains("schema_name=db") => {
            Reply::Json(200, r#"{"tables": [{"name": "t"}]}"#.into())
        }
        "/api/2.1/unity-catalog/tables" => Reply::Json(
            404,
            r#"{"error_code": "SCHEMA_NOT_FOUND", "message": "no"}"#.into(),
        ),
        _ => Reply::Json(
            404,
            r#"{"error_code": "TABLE_NOT_FOUND", "message": "no"}"#.into(),
        ),
    })
}

fn decl(uri: &str, extra: &[(&str, &str)]) -> CatalogDecl {
    let mut pairs = vec![
        ("krishiv.catalog.lake.type", "unity"),
        ("krishiv.catalog.lake.uri", uri),
    ];
    pairs.extend_from_slice(extra);
    let mut d = CatalogDeclarations::parse(
        pairs.iter().copied(),
        DeclMode::Embedded,
        &[CatalogType::Unity],
        None,
    )
    .unwrap();
    d.catalogs.remove(0)
}

const PREFIXES: (&str, &str) = ("krishiv.catalog.lake.storage", "allowed-prefixes");

fn built(server: &Server) -> Arc<dyn CallerCatalog> {
    UnityFactory
        .build(
            &decl(&server.base, &[PREFIXES]),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap()
}

fn form(case_sensitive: bool) -> NameForm {
    NameForm {
        case_sensitive,
        qualified: true,
        temporary_only: false,
    }
}

fn caller() -> CatalogCaller {
    CatalogCaller::server("lake")
}

fn class<T: std::fmt::Debug>(r: Result<T, KrishivError>) -> ErrorClass {
    r.unwrap_err().error_class()
}

#[tokio::test]
async fn a_table_loads_under_the_catalog_of_its_declared_name() {
    let server = server();
    let catalog = built(&server);
    let meta = catalog
        .load_table(
            &caller(),
            &ident(&["DB"], "T"),
            krishiv_plan::TableRead::Current,
            form(false),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(meta.columns.len(), 1);
    for (id, case_sensitive) in [
        (ident(&["db"], "absent"), false),
        (ident(&["DB"], "t"), true),
        (ident(&[], "t"), false),
        (ident(&["db", "x"], "t"), false),
    ] {
        let found = catalog
            .load_table(
                &caller(),
                &id,
                krishiv_plan::TableRead::Current,
                form(case_sensitive),
            )
            .await
            .unwrap();
        assert!(found.is_none(), "{id:?}");
    }
}

#[tokio::test]
async fn time_travel_is_refused_by_name() {
    let server = server();
    let id: TableIdent = ident(&["db"], "t");
    let got = built(&server)
        .load_table(
            &caller(),
            &id,
            krishiv_plan::TableRead::Pinned(TableVersion(1).into()),
            form(false),
        )
        .await;
    assert_eq!(class(got), ErrorClass::KrishivUnsupportedFeature);
    // A clause is refused as Spark refuses it, once the table is known to exist.
    let spec = || krishiv_plan::TableRead::Spec(TableVersionSpec::Version("1".to_owned()));
    let catalog = built(&server);
    let who = caller();
    let e = catalog
        .load_table(&who, &id, spec(), form(false))
        .await
        .unwrap_err();
    assert_eq!(e.error_class().name(), "UNSUPPORTED_FEATURE.TIME_TRAVEL");
    let gone = ident(&["db"], "absent");
    let got = catalog.load_table(&who, &gone, spec(), form(false)).await;
    assert!(got.unwrap().is_none());
}

#[tokio::test]
async fn schemas_and_tables_are_listed() {
    let server = server();
    let catalog = built(&server);
    let who = caller();
    let top = catalog.list_namespaces(&who, &[]).await.unwrap().unwrap();
    assert_eq!(top, [vec!["db".to_owned()]]);
    let db = ["db".to_owned()];
    let gone = ["gone".to_owned()];
    assert_eq!(
        catalog.list_namespaces(&who, &db).await.unwrap(),
        Some(Vec::new())
    );
    assert_eq!(catalog.list_namespaces(&who, &gone).await.unwrap(), None);
    assert_eq!(
        catalog.list_tables(&who, &db).await.unwrap(),
        Some(vec!["t".to_owned()])
    );
    // Any letter case: the listing folds the schema as a case-insensitive load does.
    assert_eq!(
        catalog.list_tables(&who, &["DB".to_owned()]).await.unwrap(),
        Some(vec!["t".to_owned()])
    );
    assert_eq!(catalog.list_tables(&who, &gone).await.unwrap(), None);
    assert_eq!(catalog.list_tables(&who, &[]).await.unwrap(), None);
}

#[test]
fn vended_storage_is_accepted_and_a_warehouse_ignored_at_startup() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    // `vended` is the default for Unity (UC-3).
    UnityFactory
        .validate(&decl("http://127.0.0.1:1", &[]), &deps)
        .unwrap();
    let warehouse = decl(
        "http://127.0.0.1:1",
        &[PREFIXES, ("krishiv.catalog.lake.warehouse", "w")],
    );
    UnityFactory.validate(&warehouse, &deps).unwrap();
    UnityFactory
        .validate(&decl("http://127.0.0.1:1", &[PREFIXES]), &deps)
        .unwrap();
    assert_eq!(UnityFactory.kind(), CatalogType::Unity);
}
