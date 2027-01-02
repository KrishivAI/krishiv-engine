// SPDX-License-Identifier: Apache-2.0
//! A catalog that takes the server's own token and decides by the user it acts for: `token =
//! file:` read again for every request, and `option.actAsUser` naming the call's end user in
//! `x-krishiv-act-as-user`.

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
use super::tests::{FORM, decl, deps, ident, path};
use crate::iceberg_rest::test_server::{Reply, Server, serve};
use crate::iceberg_rest::{ACT_AS_USER, RestCaller};

/// A catalog with one namespace, answering 401 to any token but `good-*`.
pub(super) fn catalog() -> Server {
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

pub(super) fn write_token(file: &Path, token: &str) -> std::io::Result<()> {
    std::fs::write(file, format!("{token}\n"))?;
    std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600))
}

pub(super) fn build(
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

pub(super) fn user(name: &str) -> CatalogCaller {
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
    write_token(&file, "good-1").unwrap();
    let server = catalog();
    let built = build(&server, &file, false).unwrap();
    let caller = CatalogCaller::server("lake");
    block_on(built.list_namespaces(&caller, &[])).unwrap();
    write_token(&file, "good-2").unwrap();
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
fn a_401_with_the_same_token_still_in_the_file_is_not_sent_again() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1").unwrap();
    let server = catalog();
    let built = build(&server, &file, false).unwrap();
    let caller = CatalogCaller::server("lake");
    block_on(built.list_namespaces(&caller, &[])).unwrap();
    // A wrong token: refused, and the file still holds it, so one request and the catalog's failure.
    write_token(&file, "stale").unwrap();
    let before = server.seen().len();
    let e = block_on(built.list_namespaces(&caller, &[])).unwrap_err();
    assert_eq!(
        server.seen().len() - before,
        1,
        "no retry with the same token"
    );
    assert!(!e.to_string().contains("stale"), "{e}");
}

#[test]
fn a_401_reads_the_file_again_once_when_it_was_rotated_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "stale").unwrap();
    // The catalog refuses the stale token and the issuer rotates the file at that moment.
    let rotated = file.clone();
    let server = serve(move |r| {
        if r.header("authorization") == Some("Bearer good-2") {
            return match path(r) {
                "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
                "/v1/namespaces" => Reply::Json(200, r#"{"namespaces": [["db"]]}"#.into()),
                _ => Reply::Json(404, "{}".into()),
            };
        }
        let _ = write_token(&rotated, "good-2");
        Reply::Json(
            401,
            r#"{"error": {"message": "no", "type": "NotAuthorizedException", "code": 401}}"#.into(),
        )
    });
    let built = build(&server, &file, false).unwrap();
    let caller = CatalogCaller::server("lake");
    block_on(built.list_namespaces(&caller, &[])).unwrap();
    let seen = tokens(&server);
    assert_eq!(seen.first().map(String::as_str), Some("Bearer stale"));
    assert_eq!(
        seen.iter().filter(|t| *t == "Bearer stale").count(),
        1,
        "one refusal, then the rotated token: {seen:?}"
    );
}

#[test]
fn an_emptied_token_file_sends_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1").unwrap();
    let server = catalog();
    let built = build(&server, &file, false).unwrap();
    // A rotation that truncates before it writes.
    std::fs::write(&file, "").unwrap();
    let caller = CatalogCaller::server("lake");
    let e = block_on(built.list_namespaces(&caller, &[])).unwrap_err();
    assert!(
        server.seen().is_empty(),
        "nothing sent: {:?}",
        tokens(&server)
    );
    assert!(e.to_string().contains("token file"), "{e}");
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
    write_token(&file, "good-1").unwrap();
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
    write_token(&file, "good-1").unwrap();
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
    write_token(&file, "good-1").unwrap();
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

/// Review of 3ad9671c4, finding 1: an `actAsUser` catalog keeps a `loadTable` answer per user. The
/// catalog lets only alice load `db.t`; bob's load right after hers reaches the catalog with his
/// own name and fails, never served from her cached answer; her second load is cached.
#[test]
fn act_as_keeps_each_users_table_load_apart() {
    let dir = tempfile::tempdir().unwrap();
    let table = krishiv_connectors_iceberg::testing::write_table(dir.path()).unwrap();
    let load = format!(
        r#"{{"metadata-location": {}, "metadata": {}, "config": {{}}}}"#,
        serde_json::Value::String(table.metadata_location.clone()),
        table.metadata
    );
    let server = serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        "/v1/namespaces/db/tables/t" if r.header(ACT_AS_USER) == Some("alice") => {
            Reply::Json(200, load.clone())
        }
        "/v1/namespaces/db/tables/t" => Reply::Json(
            403,
            r#"{"error": {"message": "no", "type": "ForbiddenException", "code": 403}}"#.into(),
        ),
        _ => Reply::Json(404, "{}".into()),
    });
    let file = dir.path().join("token");
    write_token(&file, "good-1").unwrap();
    let token = format!("file:{}", file.display());
    // Embedded, so the test table's `file:` locations are read as they are.
    let built = IcebergRestFactory
        .build(
            &decl(
                &[
                    ("krishiv.catalog.lake.type", "iceberg-rest"),
                    ("krishiv.catalog.lake.uri", server.base.as_str()),
                    ("krishiv.catalog.lake.allowInsecure", "true"),
                    ("krishiv.catalog.lake.auth", "token"),
                    ("krishiv.catalog.lake.token", token.as_str()),
                    ("krishiv.catalog.lake.option.actAsUser", "true"),
                ],
                DeclMode::Embedded,
            ),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap();
    let t = ident(&["db"], "t");
    let loads_by = |name: &str| {
        server
            .seen()
            .iter()
            .filter(|r| {
                path(r) == "/v1/namespaces/db/tables/t" && r.header(ACT_AS_USER) == Some(name)
            })
            .count()
    };
    assert!(
        block_on(built.load_table(&user("alice"), &t, krishiv_plan::TableRead::Current, FORM))
            .unwrap()
            .is_some()
    );
    assert!(
        block_on(built.load_table(&user("bob"), &t, krishiv_plan::TableRead::Current, FORM))
            .is_err()
    );
    assert_eq!(loads_by("bob"), 1, "bob's load asks the catalog for bob");
    assert!(
        block_on(built.load_table(&user("alice"), &t, krishiv_plan::TableRead::Current, FORM))
            .unwrap()
            .is_some()
    );
    assert_eq!(loads_by("alice"), 1, "alice's second load is cached");
}

/// Review of 3ad9671c4, finding 2: a token file that cannot be read on the commit path fails the
/// commit unsent, and the reason (which reaches the user's error) names no path.
#[test]
fn an_unreadable_token_file_on_a_commit_names_no_path() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1").unwrap();
    let server = catalog();
    let token = format!("file:{}", file.display());
    let d = decl(
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.allowInsecure", "true"),
            ("krishiv.catalog.lake.auth", "token"),
            ("krishiv.catalog.lake.token", token.as_str()),
        ],
        DeclMode::Server,
    );
    let config =
        IcebergRestFactory::config(&d, &deps(DeclMode::Server, PrivateAddresses::Allow), true)
            .unwrap();
    let client = crate::iceberg_rest::RestClient::new(
        "lake",
        config,
        std::sync::Arc::new(crate::location::RemoteLocationPolicy::default()),
    )
    .unwrap();
    // `/v1/config` first, so the commit itself is the request that reads the missing file.
    client.catalog_config().unwrap();
    let before = server.seen().len();
    std::fs::remove_file(&file).unwrap();
    let f = client
        .commit_table_as(&RestCaller::server(), &["db".to_owned()], "t", b"{}")
        .unwrap_err();
    assert!(!f.sent, "nothing sent");
    assert_eq!(server.seen().len(), before, "nothing sent");
    assert!(f.reason.contains("token file"), "{}", f.reason);
    assert!(
        !f.reason.contains(&dir.path().display().to_string()),
        "{}",
        f.reason
    );
}

/// `text` with its `%XX` escapes decoded (the header's percent-encoding).
fn percent_decoded(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(b) = text
                .get(i + 1..i + 3)
                .filter(|h| h.bytes().all(|c| c.is_ascii_hexdigit()))
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(b);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The act-as names of the requests `server` saw from `from` on.
fn act_as_names(server: &Server, from: usize) -> Vec<Option<String>> {
    server.seen()[from..]
        .iter()
        .map(|r| r.header(ACT_AS_USER).map(str::to_owned))
        .collect()
}

/// The registry gives a token catalog with `option.actAsUser` the session principal's identity
/// (E5 found it called as the server, so every call failed closed with no end user): SQL in a
/// server session for `alice` reaches the catalog with her name and the server's token; `bob`'s
/// session on the same runtime is named as bob on every request, `/v1/config` included (no answer
/// fetched for alice serves him); and the server's own base session, which nobody authenticated,
/// is named as the local OS user (`Principal::local_user`, ADR 0046 §6).
#[test]
fn a_server_session_names_its_principal_to_an_act_as_catalog() {
    use krishiv_plan::analyzer::PolicyVersion;
    use krishiv_session::auth::{Role, RolePolicy};

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    write_token(&file, "good-1").unwrap();
    let server = catalog();
    let token = format!("file:{}", file.display());
    let base = super::read_tests::session_with(
        DeclMode::Server,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.allowInsecure", "true"),
            ("krishiv.catalog.lake.auth", "token"),
            ("krishiv.catalog.lake.token", token.as_str()),
            ("krishiv.catalog.lake.option.actAsUser", "true"),
        ],
        &[],
    );
    let as_user = |name: &str| {
        base.new_session_as(
            Principal::new(name, PrincipalKind::User),
            std::sync::Arc::new(RolePolicy::new(
                Some(Role::Admin),
                Role::Admin,
                PolicyVersion(1),
            )),
        )
    };
    let list = |s: &krishiv_session::Session| {
        block_on(async { s.sql("SHOW NAMESPACES IN lake").await?.collect().await }).unwrap();
    };

    list(&as_user("alice@example.com"));
    let seen = server.seen();
    assert!(!seen.is_empty(), "the catalog was asked");
    for r in &seen {
        assert_eq!(
            r.header(ACT_AS_USER),
            Some("alice%40example.com"),
            "{}",
            path(r)
        );
        assert_eq!(r.header("authorization"), Some("Bearer good-1"));
    }

    let before = server.seen().len();
    list(&as_user("bob"));
    let bobs = act_as_names(&server, before);
    assert!(
        server.seen()[before..]
            .iter()
            .any(|r| path(r) == "/v1/config"),
        "bob's configuration is fetched for him"
    );
    assert!(
        !bobs.is_empty() && bobs.iter().all(|n| n.as_deref() == Some("bob")),
        "{bobs:?}"
    );

    let before = server.seen().len();
    list(&base);
    let local = Principal::local_user().name;
    let names = act_as_names(&server, before);
    assert!(
        !names.is_empty()
            && names
                .iter()
                .all(|n| n.as_deref().map(percent_decoded).as_deref() == Some(local.as_str())),
        "{names:?} vs {local}"
    );
}
