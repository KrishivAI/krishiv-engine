// SPDX-License-Identifier: Apache-2.0
//! The metric views of a declared `iceberg-rest` catalog, against a stub of the service that
//! `option.metricViewsUrl` names: what is sent, and what each answer means.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_plan::analyzer::{
    CreateMetricViewOutcome, CreateMetricViewRequest, ExistingKind, MetricField, MetricFieldKind,
    MetricViewContent, ResolvedIn,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, IdentityKey,
};
use krishiv_store::egress::PrivateAddresses;
use krishiv_types::DataType;
use serde_json::{Value, json};

use super::IcebergRestFactory;
use super::tests::{decl, deps, ident, path};
use crate::iceberg_rest::ACT_AS_USER;
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

const YAML: &str = "version: 0.1\nsource: src\nfilter: k > 0\ndimensions:\n  - name: k\n    \
                    expr: k\nmeasures:\n  - name: total\n    expr: sum(v)\n";
const TOKEN: &str = "good-secret-1";
const VIEWS: &str = "/internal/compute/v1/w/ws1/metric-views";
// The error bodies below are the platform's own, `support_id` included.
/// A load or a drop of a view that is missing or hidden.
const NO_VIEW: &str = r#"{"error":{"message":"the view `db.v` does not exist","type":"NoSuchViewException","code":404,"support_id":"0190a7f2-5c1e-7c3a-9d2b-3f1e5a6b7c8d"}}"#;
/// A create over a source that is missing or hidden.
const NO_SOURCE: &str = r#"{"error":{"message":"the table `lake.db.src` does not exist","type":"NoSuchTableException","code":404,"support_id":"0190a7f2-5c1e-7c3a-9d2b-3f1e5a6b7c8d"}}"#;
/// Any of the three in a schema that is missing or hidden.
const NO_SCHEMA: &str = r#"{"error":{"message":"the namespace `db` does not exist","type":"NoSuchNamespaceException","code":404,"support_id":"0190a7f2-5c1e-7c3a-9d2b-3f1e5a6b7c8d"}}"#;
/// `404` answers that say nothing about the view: an empty object, a proxy's page, the platform's answers
/// for an address it does not serve and for a catalog it does not have, and a status without a type.
const FOREIGN_404: [&str; 5] = [
    "{}",
    "<html><body>404 Not Found</body></html>",
    r#"{"error":{"message":"not found","type":"NotFoundException","code":404,"support_id":"0190a7f2-5c1e-7c3a-9d2b-3f1e5a6b7c8d"}}"#,
    r#"{"error":{"message":"the warehouse `lake` does not exist","type":"NoSuchWarehouseException","code":404,"support_id":"0190a7f2-5c1e-7c3a-9d2b-3f1e5a6b7c8d"}}"#,
    r#"{"error":{"message":"the view `db.v` does not exist","code":404}}"#,
];
/// A `400` for a view over the limit that `$limit` names.
macro_rules! too_large {
    ($limit:literal) => {
        concat!(
            r#"{"error":{"message":"the metric view is past the limit on its "#,
            $limit,
            r#"","type":"BadRequestException","code":400,"krishiv_error_class":"KRISHIV_METRIC_VIEW_TOO_LARGE","details":{"limit":""#,
            $limit,
            r#""},"support_id":"0190a7f2-5c1e-7c3a-9d2b-3f1e5a6b7c8d"}}"#
        )
    };
}
/// A `409` for a taken name; `$details` is what follows its code.
macro_rules! taken {
    ($details:literal) => {
        concat!(
            r#"{"error":{"message":"`db.v` already exists","type":"AlreadyExistsException","code":409,"#,
            $details,
            r#""support_id":"0190a7f2-5c1e-7c3a-9d2b-3f1e5a6b7c8d"}}"#
        )
    };
}

/// A catalog whose metric view service answers every request with `answer`.
fn service(answer: impl Fn(&Seen) -> Reply + Send + Sync + 'static) -> Server {
    serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        p if p.starts_with(VIEWS) => answer(r),
        _ => Reply::Json(404, "{}".into()),
    })
}

fn always(status: u16, body: &'static str) -> Server {
    service(move |_| Reply::Json(status, body.into()))
}

/// A file with the catalog's token. It is kept: the catalog reads it again for every request.
fn token_file() -> PathBuf {
    let file = tempfile::tempdir().unwrap().keep().join("token");
    std::fs::write(&file, format!("{TOKEN}\n")).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
    file
}

/// The catalog `lake` over `server`, with `url` as its `option.metricViewsUrl`.
fn build(server: &Server, url: Option<&str>) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
    let token = format!("file:{}", token_file().display());
    let mut pairs = vec![
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.allowInsecure", "true"),
        ("krishiv.catalog.lake.auth", "token"),
        ("krishiv.catalog.lake.token", token.as_str()),
        ("krishiv.catalog.lake.option.actAsUser", "true"),
    ];
    if let Some(url) = url {
        pairs.push(("krishiv.catalog.lake.option.metricViewsUrl", url));
    }
    IcebergRestFactory.build(
        &decl(&pairs, DeclMode::Server),
        &deps(DeclMode::Server, PrivateAddresses::Allow),
    )
}

fn catalog(server: &Server) -> Arc<dyn CallerCatalog> {
    let url = format!(
        "{}/internal/compute/v1/w/ws1",
        server.base.trim_end_matches('/')
    );
    build(server, Some(&url)).unwrap()
}

fn user(name: &str) -> CatalogCaller {
    let principal = Principal::new(name, PrincipalKind::User);
    CatalogCaller::new(IdentityKey::of("lake", &principal), None, None)
}

fn field(name: &str, kind: MetricFieldKind, expr: &str, data_type: DataType) -> MetricField {
    MetricField {
        name: name.to_owned(),
        kind,
        expr: expr.to_owned(),
        data_type,
        nullable: true,
        char_varchar: None,
        comment: None,
    }
}

fn request() -> CreateMetricViewRequest {
    let mut k = field("k", MetricFieldKind::Dimension, "k", DataType::Integer);
    k.comment = Some("the key".to_owned());
    CreateMetricViewRequest {
        ident: ident(&["db"], "v"),
        content: MetricViewContent {
            yaml: YAML.to_owned(),
            options: vec![("spark.sql.ansi.enabled".to_owned(), "true".to_owned())],
            fields: vec![
                k,
                field("total", MetricFieldKind::Measure, "sum(v)", DataType::Long),
            ],
            sources: vec![ident(&["db"], "src")],
            resolved_in: ResolvedIn {
                catalog: "lake".to_owned(),
                namespace: vec!["db".to_owned()],
                path: Vec::new(),
            },
            properties: vec![("team".to_owned(), "a".to_owned())],
            comment: Some("sales".to_owned()),
        },
        or_replace: false,
        if_not_exists: false,
        if_version: None,
        statement_id: "stmt-1".to_owned(),
    }
}

fn create(server: &Server) -> Result<CreateMetricViewOutcome, KrishivError> {
    let catalog = catalog(server);
    let views = catalog.as_views().unwrap();
    block_on(views.create_metric_view(&user("ann"), &request()))
}

/// The requests the metric view service got.
fn view_calls(server: &Server) -> Vec<Seen> {
    let mut seen = server.seen();
    seen.retain(|r| path(r).starts_with(VIEWS));
    seen
}

fn assert_no_token(error: &KrishivError) {
    assert!(!format!("{error} {error:?}").contains(TOKEN), "{error}");
}

#[test]
fn create_sends_the_view_its_parts_and_the_user() {
    let server = always(201, r#"{"created": true}"#);
    assert!(matches!(
        create(&server).unwrap(),
        CreateMetricViewOutcome::Done
    ));
    let calls = view_calls(&server);
    let [call] = calls.as_slice() else {
        panic!("one request, not {}", calls.len());
    };
    assert_eq!(call.method, "PUT");
    assert_eq!(
        call.target,
        format!("{VIEWS}?catalog=lake&schema=db&name=v")
    );
    assert_eq!(
        call.header("authorization"),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    assert_eq!(call.header(ACT_AS_USER), Some("ann"));
    let mut rest: Value = serde_json::from_str(&call.body).unwrap();
    let schema = rest.as_object_mut().unwrap().remove("schema_json").unwrap();
    assert_eq!(
        rest,
        json!({
            "yaml": YAML,
            "spec_version": "0.1",
            "source_type": "asset",
            "source_text": "src",
            "sources": [{"catalog": "lake", "schema": "db", "name": "src"}],
            "resolved_in": {"catalog": "lake", "namespace": ["db"], "path": []},
            "parse_options": {"spark.sql.ansi.enabled": "true"},
            "fields": {
                "filter": "k > 0",
                "dimensions": [{"name": "k", "expr": "k"}],
                "measures": [{"name": "total", "expr": "sum(v)"}],
            },
            "properties": {"team": "a"},
            "comment": "sales",
            "or_replace": false,
            "if_not_exists": false,
            "if_version": null,
            "statement_id": "stmt-1",
        })
    );
    assert_eq!(schema["type"], "struct");
    assert_eq!(schema["fields"][0]["name"], "k");
    assert_eq!(schema["fields"][0]["type"], "integer");
    assert_eq!(schema["fields"][0]["metadata"]["comment"], "the key");
    assert_eq!(schema["fields"][1]["type"], "long");
}

#[test]
fn a_lost_answer_is_asked_again_with_the_same_statement() {
    let first = std::sync::atomic::AtomicBool::new(true);
    let server = service(move |_| {
        if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
            Reply::Json(503, "{}".into())
        } else {
            Reply::Json(200, r#"{"created": true}"#.into())
        }
    });
    assert!(matches!(
        create(&server).unwrap(),
        CreateMetricViewOutcome::Done
    ));
    let calls = view_calls(&server);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].body, calls[1].body);
}

#[test]
fn a_taken_name_says_what_has_it() {
    for (body, kind) in [
        (
            taken!(r#""details":{"existing_kind":"table"},"#),
            Some(ExistingKind::Table),
        ),
        (
            taken!(r#""details":{"existing_kind":"view"},"#),
            Some(ExistingKind::View),
        ),
        (
            taken!(r#""details":{"existing_kind":"metric_view"},"#),
            Some(ExistingKind::MetricView),
        ),
        (taken!(r#""details":{"existing_kind":"stream"},"#), None),
        // The caller may not see what has the name.
        (taken!(""), None),
        ("{}", None),
    ] {
        let CreateMetricViewOutcome::Exists(found) = create(&always(409, body)).unwrap() else {
            panic!("{body}: not taken");
        };
        assert_eq!(found, kind, "{body}");
    }
}

#[test]
fn refused_creates_name_the_reason_and_never_the_token() {
    let error = create(&always(404, NO_SOURCE)).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::TableOrViewNotFound);
    assert!(error.to_string().contains("`src`"), "{error}");
    assert_no_token(&error);
    // The view's schema is missing, so no source is blamed.
    let error = create(&always(404, NO_SCHEMA)).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::SchemaNotFound);
    assert!(error.to_string().contains("`db`"), "{error}");
    assert!(!error.to_string().contains("`src`"), "{error}");
    for body in FOREIGN_404 {
        let error = create(&always(404, body)).unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivCatalogFailure,
            "{body}"
        );
        assert_no_token(&error);
    }

    let error = create(&always(400, too_large!("dimensions and measures"))).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivMetricViewTooLarge);
    assert!(error.to_string().contains("at most 500"), "{error}");
    assert_eq!(error.sql_state(), Some("54000"));
    assert_no_token(&error);

    // The class also covers the sizes of a view's parts, which are not its number of columns.
    let error = create(&always(400, too_large!("yaml"))).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivCatalogFailure);

    // An answer that repeats the credential is not passed on.
    for status in [400, 403, 412, 500] {
        let error = create(&always(
            status,
            r#"{"error": {"message": "bad Bearer good-secret-1"}}"#,
        ))
        .unwrap_err();
        assert_no_token(&error);
    }
}

const STORED: &str = r#"{
    "id": "1", "version": 7, "spec_version": "0.1", "source_type": "asset", "source_text": "src",
    "yaml": "version: 0.1\nsource: src\ndimensions:\n  - name: k\n    expr: k\nmeasures:\n  - name: total\n    expr: sum(v)\n",
    "resolved_in": {"catalog": "lake", "namespace": ["db"], "path": []},
    "parse_options": {"spark.sql.ansi.enabled": "true"},
    "schema_json": {"type": "struct", "fields": [
        {"name": "k", "type": "integer", "nullable": false, "metadata": {"comment": "the key"}},
        {"name": "total", "type": "long", "nullable": true, "metadata": {}}]}}"#;

/// `CREATE VIEW v (key, amount)` renames the columns: the stored schema has the new names, the YAML its own.
#[test]
fn load_takes_the_column_names_of_the_stored_schema() {
    let stored = STORED
        .replace(r#"{"name": "k""#, r#"{"name": "key""#)
        .replace(r#"{"name": "total""#, r#"{"name": "amount""#);
    let server = service(move |_| Reply::Json(200, stored.clone()));
    let catalog = catalog(&server);
    let views = catalog.as_views().unwrap();
    let view = block_on(views.load_metric_view(&user("ann"), &ident(&["db"], "v")))
        .unwrap()
        .unwrap();
    let mut key = field("key", MetricFieldKind::Dimension, "k", DataType::Integer);
    key.nullable = false;
    key.comment = Some("the key".to_owned());
    let amount = field("amount", MetricFieldKind::Measure, "sum(v)", DataType::Long);
    assert_eq!(view.content.unwrap().fields, [key, amount]);
}

#[test]
fn load_reads_back_the_definition() {
    let server = always(200, STORED);
    let catalog = catalog(&server);
    let views = catalog.as_views().unwrap();
    let view = block_on(views.load_metric_view(&user("ann"), &ident(&["db"], "v")))
        .unwrap()
        .unwrap();
    assert_eq!(view.ident, ident(&["db"], "v"));
    assert_eq!(view.version, "7");
    let content = view.content.unwrap();
    assert_eq!(content.resolved_in.namespace, ["db"]);
    assert_eq!(
        content.options,
        [("spark.sql.ansi.enabled".to_owned(), "true".to_owned())]
    );
    let mut k = field("k", MetricFieldKind::Dimension, "k", DataType::Integer);
    k.nullable = false;
    k.comment = Some("the key".to_owned());
    assert_eq!(
        content.fields,
        [
            k,
            field("total", MetricFieldKind::Measure, "sum(v)", DataType::Long)
        ]
    );
    let calls = view_calls(&server);
    assert_eq!(calls[0].method, "GET");
    assert_eq!(
        calls[0].target,
        format!("{VIEWS}:load?catalog=lake&schema=db&name=v")
    );
}

#[test]
fn load_tells_a_missing_view_from_a_hidden_definition() {
    let load = |server: &Server| {
        let catalog = catalog(server);
        block_on(
            catalog
                .as_views()
                .unwrap()
                .load_metric_view(&user("ann"), &ident(&["db"], "v")),
        )
    };
    for body in [NO_VIEW, NO_SCHEMA] {
        assert!(load(&always(404, body)).unwrap().is_none(), "{body}");
    }
    for body in FOREIGN_404 {
        let error = load(&always(404, body)).unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivCatalogFailure,
            "{body}"
        );
        assert_no_token(&error);
    }
    assert!(load(&always(403, "{}")).unwrap().unwrap().content.is_none());
    // A schema of another width than the YAML is the catalog's fault.
    let short = r#"{"version": "1",
        "yaml": "version: 0.1\nsource: src\ndimensions:\n  - name: k\n    expr: k\n",
        "resolved_in": {"catalog": "lake", "namespace": ["db"], "path": []},
        "parse_options": {}, "schema_json": {"type": "struct", "fields": []}}"#;
    assert_no_token(&load(&always(200, short)).unwrap_err());
    let mut wide: Value = serde_json::from_str(STORED).unwrap();
    let columns = wide["schema_json"]["fields"].as_array_mut().unwrap();
    columns.push(columns[0].clone());
    let wide = service(move |_| Reply::Json(200, wide.to_string()));
    assert_no_token(&load(&wide).unwrap_err());
    assert_no_token(&load(&always(200, "{}")).unwrap_err());
    assert_no_token(&load(&always(500, "{}")).unwrap_err());
}

#[test]
fn drop_says_whether_there_was_a_view() {
    for (status, body, dropped) in [
        (204, "{}", true),
        (200, "{}", true),
        (404, NO_VIEW, false),
        (404, NO_SCHEMA, false),
    ] {
        let server = always(status, body);
        let catalog = catalog(&server);
        let views = catalog.as_views().unwrap();
        let found =
            block_on(views.drop_metric_view(&user("ann"), &ident(&["db"], "v"), "stmt-2")).unwrap();
        assert_eq!(found, dropped, "{status}");
        assert_eq!(view_calls(&server)[0].method, "DELETE");
    }
    for body in FOREIGN_404 {
        let catalog = catalog(&always(404, body));
        let views = catalog.as_views().unwrap();
        let error = block_on(views.drop_metric_view(&user("ann"), &ident(&["db"], "v"), "stmt-2"))
            .unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivCatalogFailure,
            "{body}"
        );
        assert_no_token(&error);
    }
}

#[test]
fn a_schema_of_two_levels_has_no_metric_views() {
    let server = always(500, "{}");
    let catalog = catalog(&server);
    let views = catalog.as_views().unwrap();
    let nested = ident(&["a", "b"], "v");
    let loaded = block_on(views.load_metric_view(&user("ann"), &nested)).unwrap();
    assert!(loaded.is_none());
    assert!(!block_on(views.drop_metric_view(&user("ann"), &nested, "stmt-2")).unwrap());
    let mut request = request();
    request.ident = nested;
    let Err(error) = block_on(views.create_metric_view(&user("ann"), &request)) else {
        panic!("created");
    };
    assert_eq!(error.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(error.to_string().contains("`lake`.`a`.`b`.`v`"), "{error}");
    assert!(view_calls(&server).is_empty());
}

#[test]
fn without_the_option_the_catalog_keeps_no_views() {
    let server = always(500, "{}");
    assert!(build(&server, None).unwrap().as_views().is_none());
}

#[test]
fn an_address_the_token_must_not_go_to_is_refused() {
    let server = always(500, "{}");
    for url in [
        "http://views.example.com/w/1",
        "ftp://127.0.0.1/w/1",
        "https://user:hunter2@views.example.com/w/1",
        "https://views.example.com/w/1?key=hunter2",
        "https://views.example.com/w/1#hunter2",
        "not a url",
    ] {
        let Err(error) = build(&server, Some(url)) else {
            panic!("{url} was accepted");
        };
        let text = error.to_string();
        assert!(text.contains("option.metricViewsUrl"), "{url}: {text}");
        assert!(!text.contains(url) && !text.contains("hunter2"), "{text}");
    }
    assert!(build(&server, Some("https://views.example.com/w/1")).is_ok());
}
