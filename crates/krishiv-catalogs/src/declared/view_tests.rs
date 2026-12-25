// SPDX-License-Identifier: Apache-2.0
//! Views of declared `iceberg-rest` and `sql` catalogs through `CallerViews` (P4 ice-views): a view document Spark 4.1
//! wrote is loaded, listed and dropped, and a drop moves the catalog's epoch.

use std::sync::Arc;

use krishiv_plan::analyzer::{NameForm, StoredView};
use krishiv_session::catalog_decl::DeclMode;
#[cfg(all(unix, feature = "sqlite"))]
use krishiv_session::catalog_registry::ScanInputs;
use krishiv_session::catalog_registry::{CallerCatalog, CatalogCaller, CatalogFactory};
use krishiv_store::egress::PrivateAddresses;
use serde_json::Value;

use super::IcebergRestFactory;
use super::tests::{FORM, decl, deps, ident, path};
use crate::iceberg_rest::test_server::{Reply, Server, serve};

pub(super) const GOLDEN: &str =
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/view-spark-4.1.0.json");

/// The document of `db.v` after the first step of golden case `case`, with a real UUID in place of the placeholder.
fn document(case: &str) -> Value {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let case = golden["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == case)
        .unwrap();
    let mut view = case["steps"][0]["views"]["db.v"].clone();
    view["view-uuid"] = "9c12d441-03fe-4693-9a96-a0705ddf69c1".into();
    view
}

/// What both catalogs answer for the golden case `create_columns_comment_properties`.
fn assert_golden_view(view: &StoredView) {
    assert_eq!(view.ident.parts(), ["lake", "db", "v"]);
    let names: Vec<_> = view.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["c", "d"]);
    let text = view.text().unwrap();
    assert_eq!(text.sql, "SELECT a, b FROM cat.db.t");
    assert_eq!(view.default_catalog.as_deref(), Some("spark_catalog"));
    assert_eq!(view.default_namespace, ["default"]);
    assert_eq!(view.properties.get("k").map(String::as_str), Some("v"));
    assert_eq!(view.uuid, "9c12d441-03fe-4693-9a96-a0705ddf69c1");
}

/// A name form that asks for temporary relations only.
fn temporary() -> NameForm {
    NameForm {
        temporary_only: true,
        ..FORM
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn rest(server: &Server) -> Arc<dyn CallerCatalog> {
    let d = decl(
        &[
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "rest"),
            ("spark.sql.catalog.lake.uri", server.base.as_str()),
            ("spark.sql.catalog.lake.token", "static-token"),
        ],
        DeclMode::Embedded,
    );
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    IcebergRestFactory.validate(&d, &deps).unwrap();
    IcebergRestFactory.build(&d, &deps).unwrap()
}

#[test]
fn a_rest_catalog_loads_lists_and_drops_views() {
    let mut metadata = document("create_columns_comment_properties");
    metadata["location"] = "s3://bucket/wh/v".into();
    let body = serde_json::json!({
        "metadata-location": "s3://bucket/wh/v/metadata/v1.json",
        "metadata": metadata,
        "config": {"token": "view-secret"},
    })
    .to_string();
    let server = serve(move |r| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(
            200,
            r#"{"defaults": {}, "overrides": {}, "endpoints": [
                "GET /v1/{prefix}/namespaces/{namespace}/views",
                "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
                "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}"]}"#
                .into(),
        ),
        ("GET", "/v1/namespaces/db/views") => Reply::Json(
            200,
            r#"{"identifiers": [{"namespace": ["db"], "name": "v"}]}"#.into(),
        ),
        ("GET", "/v1/namespaces/db/views/v") => Reply::Json(200, body.clone()),
        ("DELETE", "/v1/namespaces/db/views/v") => Reply::Json(204, String::new()),
        _ => Reply::Json(
            404,
            r#"{"error": {"message": "no", "type": "NoSuchViewException", "code": 404}}"#.into(),
        ),
    });
    let catalog = rest(&server);
    let who = CatalogCaller::server("lake");
    let views = catalog.as_views().unwrap();
    runtime().block_on(async {
        let v = ident(&["db"], "v");
        let loaded = views.load_view(&who, &v, FORM, None).await.unwrap();
        let loaded = loaded.unwrap();
        assert_golden_view(&loaded);
        // The answer's `config` may hold a credential: nothing of it is kept.
        assert!(!format!("{loaded:?}").contains("view-secret"));
        assert_eq!(
            views.list_views(&who, &["db".to_owned()]).await.unwrap(),
            Some(vec!["v".to_owned()])
        );

        // Temporary relations and names without a namespace are never asked for.
        let sent = server.seen().len();
        let none = views.load_view(&who, &v, temporary(), None).await.unwrap();
        assert!(none.is_none());
        let bare = ident(&[], "v");
        let none = views.load_view(&who, &bare, FORM, None).await.unwrap();
        assert!(none.is_none());
        assert_eq!(server.seen().len(), sent);

        let missing = ident(&["db"], "w");
        let none = views.load_view(&who, &missing, FORM, None).await.unwrap();
        assert!(none.is_none());

        let epoch = catalog.epoch();
        assert!(!views.drop_view(&who, &missing).await.unwrap());
        assert_eq!(catalog.epoch(), epoch);
        assert!(views.drop_view(&who, &v).await.unwrap());
        assert!(catalog.epoch() > epoch);
    });
}

#[cfg(all(unix, feature = "sqlite"))]
mod sql {
    use krishiv_common::config::Config;
    use krishiv_connectors_iceberg::testing::LocalIo;
    use krishiv_session::catalog_registry::ScopedStores;

    use super::super::sql_tests::{catalog_file, class, embedded, ns};
    use super::*;

    fn inputs(io: &LocalIo) -> ScanInputs {
        let config = Arc::new(Config::new());
        let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
        ScanInputs::new(io.io(), io.paths(), config, 1, stores)
    }

    #[test]
    fn a_sql_catalog_loads_lists_and_drops_views() {
        let dir = tempfile::tempdir().unwrap();
        let mut metadata = document("create_columns_comment_properties");
        metadata["location"] = dir.path().join("v").display().to_string().into();
        let file = dir.path().join("v1.metadata.json");
        std::fs::write(&file, metadata.to_string()).unwrap();
        let location = format!("file://{}", file.display());

        // The table's metadata is never read here: only its row counts.
        catalog_file(dir.path(), "file:///nowhere/t.metadata.json");
        rusqlite::Connection::open(dir.path().join("catalog.db"))
            .unwrap()
            .execute_batch(&format!(
                "ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5);
                 INSERT INTO iceberg_tables VALUES ('lake','db','v','{location}',null,'VIEW')"
            ))
            .unwrap();

        let io = LocalIo::new(dir.path()).unwrap();
        let catalog = embedded(dir.path());
        let who = CatalogCaller::server("lake");
        let views = catalog.as_views().unwrap();
        io.handle().block_on(async {
            let v = ident(&["db"], "v");
            let loaded = views
                .load_view(&who, &v, FORM, Some(inputs(&io)))
                .await
                .unwrap();
            assert_golden_view(&loaded.unwrap());
            assert_eq!(
                views.list_views(&who, &ns(&["db"])).await.unwrap(),
                Some(ns(&["v"]))
            );
            assert_eq!(views.list_views(&who, &ns(&["nope"])).await.unwrap(), None);

            // The view's file is read with the session's storage settings, so without them it is refused.
            let e = views.load_view(&who, &v, FORM, None).await.unwrap_err();
            assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE");

            // Temporary relations, a name without a namespace, and the table `db.t` are no views of the catalog.
            for (id, form) in [
                (v.clone(), temporary()),
                (ident(&[], "v"), FORM),
                (ident(&["db"], "t"), FORM),
            ] {
                let none = views.load_view(&who, &id, form, None).await.unwrap();
                assert!(none.is_none(), "{id:?}");
            }

            let epoch = catalog.epoch();
            let table = ident(&["db"], "t");
            assert!(!views.drop_view(&who, &table).await.unwrap());
            assert_eq!(catalog.epoch(), epoch);
            assert!(views.drop_view(&who, &v).await.unwrap());
            assert!(catalog.epoch() > epoch);
            assert_eq!(
                views.list_views(&who, &ns(&["db"])).await.unwrap(),
                Some(Vec::new())
            );
        });
    }
}
