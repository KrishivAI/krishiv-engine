// SPDX-License-Identifier: Apache-2.0
//! A catalog that takes the server's own token and decides by the user it acts for (a Krishiv
//! platform's compute-internal Iceberg root, J6-E): `token = file:` read again for every request,
//! and `option.actAsUser` naming the call's end user in `x-krishiv-act-as-user`.

use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, IdentityKey,
};
use krishiv_store::egress::PrivateAddresses;

use super::IcebergRestFactory;
use super::tests::{decl, deps, path};
use crate::iceberg_rest::ACT_AS_USER;
use crate::iceberg_rest::test_server::{Reply, Server, serve};

/// A catalog with one namespace, answering 401 to any token but `good-*`.
fn catalog() -> Server {
    serve(|r| {
        if !r
            .header("authorization")
            .is_some_and(|a| a.starts_with("Bearer good-"))
        {
            return Reply::Json(
                401,
                r#"{"error": {"message": "no", "type": "NotAuthorizedException", "code": 401}}"#
                    .into(),
            );
        }
        match path(r) {
            "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
            "/v1/namespaces" => Reply::Json(200, r#"{"namespaces": [["db"]]}"#.into()),
            _ => Reply::Json(404, "{}".into()),
        }
    })
}

fn write_token(file: &Path, token: &str) {
    std::fs::write(file, format!("{token}\n")).unwrap();
    std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600)).unwrap();
}

fn build(
    server: &Server,
    file: &Path,
    act_as: bool,
) -> Result<std::sync::Arc<dyn CallerCatalog>, KrishivError> {
    let token = format!("file:{}", file.display());
    let mut pairs = vec![
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.allowInsecure", "true"),
        ("krishiv.catalog.lake.auth", "token"),
        ("krishiv.catalog.lake.token", token.as_str()),
    ];
    if act_as {
        pairs.push(("krishiv.catalog.lake.option.actAsUser", "true"));
    }
    IcebergRestFactory.build(
        &decl(&pairs, DeclMode::Server),
        &deps(DeclMode::Server, PrivateAddresses::Allow),
    )
}

fn user(name: &str) -> CatalogCaller {
    let p = Principal::new(name, PrincipalKind::User);
    CatalogCaller::new(IdentityKey::of("lake", &p), None, None)
}

fn tokens(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter_map(|r| r.header("authorization").map(str::to_owned))
        .collect()
}

#[test]
fn a_rotated_token_file_is_used_from_the_next_request() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1");
    let server = catalog();
    let built = build(&server, &file, false).unwrap();
    let caller = CatalogCaller::server("lake");
    block_on(built.list_namespaces(&caller, &[])).unwrap();
    write_token(&file, "good-2");
    block_on(built.list_namespaces(&caller, &[])).unwrap();
    let seen = tokens(&server);
    assert_eq!(seen.first().map(String::as_str), Some("Bearer good-1"));
    assert_eq!(
        seen.last().map(String::as_str),
        Some("Bearer good-2"),
        "{seen:?}"
    );
}

#[test]
fn a_401_reads_the_file_again_once() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1");
    let server = catalog();
    let built = build(&server, &file, false).unwrap();
    let caller = CatalogCaller::server("lake");
    block_on(built.list_namespaces(&caller, &[])).unwrap();
    // An expired token: refused, read again, refused again; one retry, then the catalog's failure.
    write_token(&file, "stale");
    let before = server.seen().len();
    let e = block_on(built.list_namespaces(&caller, &[])).unwrap_err();
    assert_eq!(server.seen().len() - before, 2, "one retry");
    assert!(!e.to_string().contains("stale"), "{e}");
}

#[test]
fn an_unreadable_token_file_stops_the_start_and_later_fails_without_sending() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    let server = catalog();
    assert!(
        build(&server, &file, false).is_err(),
        "no file at the start"
    );
    write_token(&file, "good-1");
    let built = build(&server, &file, false).unwrap();
    std::fs::remove_file(&file).unwrap();
    let caller = CatalogCaller::server("lake");
    let e = block_on(built.list_namespaces(&caller, &[])).unwrap_err();
    assert!(server.seen().is_empty(), "nothing sent");
    assert!(
        !e.to_string().contains(&dir.path().display().to_string()),
        "{e}"
    );
}

#[test]
fn act_as_names_the_end_user_on_every_request() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1");
    let server = catalog();
    let built = build(&server, &file, true).unwrap();
    block_on(built.list_namespaces(&user("alice@example.com"), &[])).unwrap();
    block_on(built.list_namespaces(&user("bob smith"), &[])).unwrap();
    let names: Vec<Option<String>> = server
        .seen()
        .iter()
        .map(|r| r.header(ACT_AS_USER).map(str::to_owned))
        .collect();
    assert!(names.iter().all(Option::is_some), "{names:?}");
    assert!(
        names.contains(&Some("alice%40example.com".to_owned())),
        "{names:?}"
    );
    assert_eq!(
        names.last(),
        Some(&Some("bob%20smith".to_owned())),
        "percent-encoded"
    );
}

#[test]
fn act_as_without_an_end_user_sends_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1");
    let server = catalog();
    let built = build(&server, &file, true).unwrap();
    let e = block_on(built.list_namespaces(&CatalogCaller::server("lake"), &[])).unwrap_err();
    assert!(server.seen().is_empty(), "nothing sent");
    assert!(e.to_string().contains("statement's user"), "{e}");
}

#[test]
fn act_as_needs_the_servers_own_token() {
    let server = catalog();
    let e = IcebergRestFactory
        .build(
            &decl(
                &[
                    ("krishiv.catalog.lake.type", "iceberg-rest"),
                    ("krishiv.catalog.lake.uri", server.base.as_str()),
                    ("krishiv.catalog.lake.allowInsecure", "true"),
                    ("krishiv.catalog.lake.option.actAsUser", "true"),
                ],
                DeclMode::Server,
            ),
            &deps(DeclMode::Server, PrivateAddresses::Allow),
        )
        .err()
        .unwrap();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
    assert!(e.to_string().contains("option.actAsUser"), "{e}");
}
