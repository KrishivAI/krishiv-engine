// SPDX-License-Identifier: Apache-2.0
//! `x-krishiv-pipeline-run`: what a catalog with `option.actAsUser` is told of the pipeline run that asks, on
//! every kind of request, and that a run and a query of the same user share no answer of it.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_common::secret::SecretString;
use krishiv_plan::TableRead;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, IdentityKey,
};
use krishiv_session::pipeline_graph::{
    NameScope, PipelineGraphBuilder, PipelineStart, RunSelection, register_sql,
};
use krishiv_session::pipelines::{RunRequest, RunStatus, RunTrigger, RunWriter};
use krishiv_store::egress::PrivateAddresses;
use serde_json::json;
use url::Url;

use super::act_as_tests::{build, catalog, user, write_token};
use super::pipeline_tests::{deploy, key, optional_table, sql};
use super::tests::{FORM, decl, deps, ident, path};
use super::{IcebergRestFactory, rest_caller};
use crate::iceberg_rest::test_server::{Reply, Server, serve};
use crate::iceberg_rest::{ACT_AS_USER, PIPELINE_RUN, RestAuth, RestClient, RestConfig};
use crate::location::RemoteLocationPolicy;

/// `name` in the pipeline run `run`.
fn in_run(name: &str, run: &str) -> CatalogCaller {
    let p = Principal::new(name, PrincipalKind::User);
    let identity = IdentityKey::of("lake", &p).with_pipeline_run(Some(run.to_owned()));
    CatalogCaller::new(identity, None, None)
}

/// The run each request from `from` on named.
fn runs(server: &Server, from: usize) -> Vec<Option<String>> {
    server.seen()[from..]
        .iter()
        .map(|r| r.header(PIPELINE_RUN).map(str::to_owned))
        .collect()
}

/// A catalog that offers every endpoint and answers `{}` to all but its configuration.
fn offers_all() -> Server {
    serve(|r| {
        if path(r) != "/v1/config" {
            return Reply::Json(200, "{}".into());
        }
        let table = "/v1/{prefix}/namespaces/{namespace}/tables/{table}";
        let views = "/v1/{prefix}/namespaces/{namespace}/views";
        let endpoints = [
            format!("POST {table}/plan"),
            format!("GET {table}/plan/{{plan-id}}"),
            format!("DELETE {table}/plan/{{plan-id}}"),
            format!("POST {table}/tasks"),
            format!("GET {table}/credentials"),
            format!("GET {views}"),
            format!("POST {views}"),
            format!("GET {views}/{{view}}"),
            format!("POST {views}/{{view}}"),
            format!("DELETE {views}/{{view}}"),
            "POST /v1/{prefix}/views/rename".to_owned(),
        ];
        let body = json!({"defaults": {}, "overrides": {}, "endpoints": endpoints});
        Reply::Json(200, body.to_string())
    })
}

fn client(server: &Server, act_as: bool) -> RestClient {
    let mut config = RestConfig::new(&server.base).unwrap();
    config.allow_http = true;
    config.auth = RestAuth::Token(SecretString::new("tok"));
    config.act_as_user = act_as;
    config.metric_views = Some(Url::parse(&format!("{}/mv", server.base)).unwrap());
    RestClient::new("lake", config, Arc::new(RemoteLocationPolicy::default())).unwrap()
}

/// Sends one request of every kind. An answer of `{}` is an error to some of them, so the results are left out:
/// [`KINDS`] says what must have arrived.
fn ask_everything(c: &RestClient, caller: &CatalogCaller) {
    let who = rest_caller(caller);
    let ns = ["db".to_owned()];
    let (none, body) = (BTreeMap::new(), json!({}));
    drop(c.list_namespaces_as(&who, &[]));
    drop(c.list_tables_as(&who, &ns));
    drop(c.load_table_as(&who, &ns, "t"));
    drop(c.load_credentials_as(&who, &ns, "t"));
    drop(c.commit_table_as(&who, &ns, "t", b"{}"));
    drop(c.register_table_as(&who, &ns, "t", "s3://b/t/m.json"));
    drop(c.create_namespace_as(&who, &ns, &none));
    drop(c.update_namespace_as(&who, &ns, &none, &[]));
    drop(c.drop_namespace_as(&who, &ns));
    drop(c.create_table_as(&who, &ns, "t", &body));
    drop(c.drop_table_as(&who, &ns, "t", false));
    drop(c.plan_scan_as(&who, &mut None, &ns, "t", b"{}"));
    drop(c.plan_status_as(&who, &mut None, &ns, "t", "p"));
    drop(c.scan_tasks_as(&who, &mut None, &ns, "t", b"{}"));
    drop(c.cancel_plan_as(&who, &mut None, &ns, "t", "p"));
    drop(c.list_views_as(&who, &ns));
    drop(c.load_view_as(&who, &ns, "v"));
    drop(c.create_view_as(&who, &ns, "v", &body));
    drop(c.commit_view_as(&who, &ns, "v", &body));
    drop(c.rename_view_as(&who, (&ns, "v"), (&ns, "w")));
    drop(c.drop_view_as(&who, &ns, "v"));
    drop(c.put_metric_view(&who, ("lake", &ns, "m"), &body));
    drop(c.load_metric_view(&who, ("lake", &ns, "m")));
    drop(c.delete_metric_view(&who, ("lake", &ns, "m")));
    let sign = c.signer_url(None, Some("v1/sign")).unwrap();
    drop(c.sign_storage(&who, &mut None, &sign, &[], b"{}"));
}

/// The method and path of every request [`ask_everything`] sends, `/v1/config` left out.
const KINDS: [(&str, &str); 22] = [
    ("GET", "/v1/namespaces"),
    ("POST", "/v1/namespaces"),
    ("DELETE", "/v1/namespaces/db"),
    ("POST", "/v1/namespaces/db/properties"),
    ("POST", "/v1/namespaces/db/register"),
    ("GET", "/v1/namespaces/db/tables"),
    ("POST", "/v1/namespaces/db/tables"),
    ("GET", "/v1/namespaces/db/tables/t"),
    ("POST", "/v1/namespaces/db/tables/t"),
    ("DELETE", "/v1/namespaces/db/tables/t"),
    ("GET", "/v1/namespaces/db/tables/t/credentials"),
    ("POST", "/v1/namespaces/db/tables/t/plan"),
    ("GET", "/v1/namespaces/db/tables/t/plan/p"),
    ("DELETE", "/v1/namespaces/db/tables/t/plan/p"),
    ("POST", "/v1/namespaces/db/tables/t/tasks"),
    ("GET", "/v1/namespaces/db/views"),
    ("POST", "/v1/namespaces/db/views"),
    ("GET", "/v1/namespaces/db/views/v"),
    ("POST", "/v1/namespaces/db/views/v"),
    ("DELETE", "/v1/namespaces/db/views/v"),
    ("POST", "/v1/views/rename"),
    ("POST", "/v1/sign"),
];

fn assert_all_kinds_arrived(server: &Server) {
    let seen = server.seen();
    for (method, at) in KINDS {
        assert!(
            seen.iter().any(|r| r.method == method && path(r) == at),
            "{method} {at} was not sent"
        );
    }
    for method in ["PUT", "GET", "DELETE"] {
        assert!(
            seen.iter()
                .any(|r| r.method == method && path(r).starts_with("/mv")),
            "{method} of a metric view was not sent"
        );
    }
}

#[test]
fn every_request_of_a_run_names_the_run_and_its_user() {
    let server = offers_all();
    ask_everything(&client(&server, true), &in_run("alice", "run-1"));
    assert_all_kinds_arrived(&server);
    for r in server.seen() {
        let at = (&r.method, &r.target);
        assert_eq!(r.header(PIPELINE_RUN), Some("run-1"), "{at:?}");
        assert_eq!(r.header(ACT_AS_USER), Some("alice"), "{at:?}");
    }
}

#[test]
fn a_query_of_the_same_user_names_no_run() {
    let server = offers_all();
    ask_everything(&client(&server, true), &user("alice"));
    assert_all_kinds_arrived(&server);
    for r in server.seen() {
        let at = (&r.method, &r.target);
        assert_eq!(r.header(PIPELINE_RUN), None, "{at:?}");
        assert_eq!(r.header(ACT_AS_USER), Some("alice"), "{at:?}");
    }
}

#[test]
fn a_catalog_that_does_not_act_for_its_users_is_told_of_no_run() {
    let server = offers_all();
    ask_everything(&client(&server, false), &in_run("alice", "run-1"));
    assert_all_kinds_arrived(&server);
    for r in server.seen() {
        let at = (&r.method, &r.target);
        assert_eq!(r.header(PIPELINE_RUN), None, "{at:?}");
        assert_eq!(r.header(ACT_AS_USER), None, "{at:?}");
    }
}

/// An id is sent as it is or not at all: no cut, no escape, and no request without it.
#[test]
fn an_id_that_is_no_header_value_sends_nothing() {
    let server = offers_all();
    let c = client(&server, true);
    let long = "r".repeat(257);
    for id in ["", "planted id", "planted\r\nx: y", "plantéd", &long] {
        let caller = in_run("alice", id);
        let e = c
            .list_namespaces_as(&rest_caller(&caller), &[])
            .unwrap_err()
            .to_string();
        assert!(!e.contains("plant") && !e.contains("rrrr"), "{e}");
        let ns = ["db".to_owned()];
        let f = c
            .commit_table_as(&rest_caller(&caller), &ns, "t", b"{}")
            .unwrap_err();
        assert!(!f.sent, "{}", f.reason);
        assert!(
            !f.reason.contains("plant") && !f.reason.contains("rrrr"),
            "{}",
            f.reason
        );
    }
    assert!(server.seen().is_empty(), "nothing sent");

    for id in ["r".repeat(256), "a%2F:/=~!\"".to_owned()] {
        let from = server.seen().len();
        drop(c.list_namespaces_as(&rest_caller(&in_run("alice", &id)), &[]));
        let named = runs(&server, from);
        assert!(!named.is_empty());
        assert!(named.iter().all(|n| n.as_ref() == Some(&id)), "{named:?}");
    }
}

/// The catalog's configuration is asked for once by each run and once by the user's queries.
#[test]
fn a_run_and_a_query_do_not_share_the_catalogs_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1").unwrap();
    let server = catalog();
    let built = build(&server, &file, true).unwrap();
    for caller in [
        in_run("alice", "run-1"),
        user("alice"),
        in_run("alice", "run-2"),
        in_run("alice", "run-1"),
        user("alice"),
    ] {
        block_on(built.list_namespaces(&caller, &[])).unwrap();
    }
    let asked: Vec<Option<String>> = server
        .seen()
        .iter()
        .filter(|r| path(r) == "/v1/config")
        .map(|r| r.header(PIPELINE_RUN).map(str::to_owned))
        .collect();
    assert_eq!(asked, [Some("run-1".into()), None, Some("run-2".into())]);
}

/// An embedded catalog, so the test table's `file:` locations are read as they are.
fn embedded(server: &Server, token_file: &Path) -> Arc<dyn CallerCatalog> {
    let token = format!("file:{}", token_file.display());
    let pairs = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.allowInsecure", "true"),
        ("krishiv.catalog.lake.auth", "token"),
        ("krishiv.catalog.lake.token", token.as_str()),
        ("krishiv.catalog.lake.option.actAsUser", "true"),
    ];
    IcebergRestFactory
        .build(
            &decl(&pairs, DeclMode::Embedded),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap()
}

/// The catalog gives `db.t` to one side only. The other side's load reaches it and is refused, whichever of the
/// two asked first; the side that got the table gets it from the cache the second time.
#[test]
fn a_run_and_a_query_do_not_share_a_loaded_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = krishiv_connectors_iceberg::testing::write_table(dir.path()).unwrap();
    let load = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {},
    })
    .to_string();
    let file = dir.path().join("token");
    write_token(&file, "good-1").unwrap();
    let t = ident(&["db"], "t");
    let (run, query) = (in_run("alice", "run-1"), user("alice"));
    for (allowed, refused, run_is_allowed) in [(&run, &query, true), (&query, &run, false)] {
        let load = load.clone();
        let server = serve(move |r| match path(r) {
            "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
            "/v1/namespaces/db/tables/t" if r.header(PIPELINE_RUN).is_some() == run_is_allowed => {
                Reply::Json(200, load.clone())
            }
            "/v1/namespaces/db/tables/t" => Reply::Json(
                403,
                r#"{"error": {"message": "no", "type": "ForbiddenException", "code": 403}}"#.into(),
            ),
            _ => Reply::Json(404, "{}".into()),
        });
        let built = embedded(&server, &file);
        let get = |who| block_on(built.load_table(who, &t, TableRead::Current, FORM));
        assert!(get(allowed).unwrap().is_some());
        assert!(get(refused).is_err(), "served from the other's answer");
        assert!(get(allowed).unwrap().is_some());
        let loads = |of_run: bool| {
            server
                .seen()
                .iter()
                .filter(|r| path(r) == "/v1/namespaces/db/tables/t")
                .filter(|r| r.header(PIPELINE_RUN).is_some() == of_run)
                .count()
        };
        assert_eq!(loads(run_is_allowed), 1, "the second load is cached");
        assert_eq!(loads(!run_is_allowed), 1);
    }
}

/// A session over the catalog `lake` at `server`, which is told its users.
fn lake_session(server: &Server, dir: &Path, warehouse: &Path) -> krishiv_session::Session {
    let file = dir.join("token");
    write_token(&file, "good-1").unwrap();
    let token = format!("file:{}", file.display());
    super::read_tests::session_under(
        None,
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.allowInsecure", "true"),
            ("krishiv.catalog.lake.auth", "token"),
            ("krishiv.catalog.lake.token", token.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
            ("krishiv.catalog.lake.option.actAsUser", "true"),
        ],
        &[("spark.sql.warehouse.dir", warehouse.to_str().unwrap())],
    )
}

/// The run each commit from `from` on named.
fn commits(server: &Server, from: usize) -> Vec<Option<String>> {
    server.seen()[from..]
        .iter()
        .filter(|r| r.method == "POST" && r.body.contains("\"add-snapshot\""))
        .map(|r| r.header(PIPELINE_RUN).map(str::to_owned))
        .collect()
}

/// A client may set the request id of a start to any text, also to the id of another run. Neither its queries nor the
/// run it starts name that text to the catalog.
#[test]
fn a_users_setting_does_not_reach_the_header() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = super::write_tests::catalog(&optional_table(dir.path()), &[]);
    let s = lake_session(&server, dir.path(), warehouse.path());
    deploy(&s, "SELECT 1L AS id, 'x' AS name").unwrap();
    let scope = block_on(s.pipelines().status(&key())).unwrap().pipeline_id;
    sql(&s, "SET krishiv.stream.writerToken = 1");
    sql(&s, &format!("SET krishiv.stream.writerScope = {scope}"));
    sql(&s, "SET krishiv.pipelines.requestId = another-run");
    // The deploy left the table in the session's cache.
    sql(&s, "REFRESH TABLE lake.db.t");
    sql(&s, "SELECT * FROM lake.db.t");

    let mut request = RunRequest::new(key(), RunTrigger::Manual);
    request.writer = RunWriter::of_session(&s).unwrap();
    assert_eq!(request.writer.as_ref().unwrap().request_id, "another-run");
    let run = block_on(s.pipelines().run(request, &mut |_| {})).unwrap();
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!(commits(&server, 0), [None]);
    let named = runs(&server, 0);
    assert!(named.iter().all(Option::is_none), "{named:?}");
}

/// A run that someone who may act for the user named writes as that run.
#[test]
fn a_named_run_reaches_the_header() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = super::write_tests::catalog(&optional_table(dir.path()), &[]);
    let s = lake_session(&server, dir.path(), warehouse.path());
    let names = NameScope {
        catalog: s.catalog().current_catalog(),
        database: s.catalog().current_database(),
    };
    let mut graph = PipelineGraphBuilder::new(names, BTreeMap::new());
    let view = "CREATE MATERIALIZED VIEW lake.db.t AS SELECT 1L AS id, 'x' AS name;";
    register_sql(&mut graph, "f.sql", view, &s.parser_options()).unwrap();
    let scope = "0b9f1c52-7d3e-4a86-9c11-5e2f60718293".to_owned();
    let writer = RunWriter::from_parts(Some(1), Some(scope), Some("run-7".to_owned())).unwrap();
    let storage = format!("file://{}/p", warehouse.path().display());
    let start = PipelineStart::new(
        &graph.finish().unwrap(),
        storage,
        RunSelection::Refresh,
        false,
    )
    .unwrap()
    .written_by_named(writer, "run-7")
    .unwrap();
    let (_, run) = block_on(Box::pin(start.run(&s, &mut |_| {}))).unwrap();
    assert_eq!(run.unwrap().status, RunStatus::Succeeded);
    assert_eq!(commits(&server, 0), [Some("run-7".to_owned())]);
    // The deploy is no part of the run.
    let named = runs(&server, 0);
    assert!(named.first().unwrap().is_none(), "{named:?}");
    assert!(named.iter().flatten().all(|n| n == "run-7"), "{named:?}");
}
