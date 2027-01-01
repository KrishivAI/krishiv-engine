// SPDX-License-Identifier: Apache-2.0
//! Declared `postgres` catalogs through a session, against a fake platform: the names, the refusals and the end of
//! a session with a database that cannot be used. `postgres_live_tests.rs` reads a real one.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};
use serde_json::{Value, json};

use super::PostgresFactory;
use crate::http_test_server::{Reply, Seen, Server, serve};
use crate::iceberg_rest::ACT_AS_USER;

pub(super) const PASSWORD: &str = "marker-password";
/// The service credential of the engine at the platform.
pub(super) const TOKEN: &str = "compute-token";
/// What the platform says and no user may see.
const SERVER_TEXT: &str = "marker-server-text";

/// The database a fake platform hands out.
#[derive(Clone)]
pub(super) struct Database {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) name: String,
    pub(super) user: String,
    pub(super) password: String,
    pub(super) max_rows: u64,
    pub(super) timeout: u64,
    pub(super) expires: u64,
}

impl Database {
    pub(super) fn at(host: &str, port: u16) -> Self {
        Self {
            host: host.to_owned(),
            port,
            name: "crm".to_owned(),
            user: "krishiv_ro".to_owned(),
            password: PASSWORD.to_owned(),
            max_rows: 1_000_000,
            timeout: 60,
            expires: 90,
        }
    }
}

pub(super) fn refusal(status: u16, code: &str) -> Reply {
    Reply::Json(
        status,
        json!({"code": code, "message": SERVER_TEXT, "details": {}}).to_string(),
    )
}

/// The grant of `r` on `database`, with the names as asked.
pub(super) fn granted(r: &Seen, database: &Database) -> Reply {
    let asked: Value = serde_json::from_str(&r.body).unwrap();
    Reply::Json(
        200,
        json!({
            "read_id": asked["read_id"], "schema": asked["schema"], "table": asked["table"],
            "target": {"host": database.host, "port": database.port, "database": database.name,
                       "user": database.user, "password": database.password, "tls": "verify-full"},
            "limits": {"statement_timeout_seconds": database.timeout,
                       "max_estimated_rows": database.max_rows},
            "expires_in_seconds": database.expires,
        })
        .to_string(),
    )
}

/// A platform with the schema `public`, whose tables `public.*` are answered by `read`; ends are accepted.
pub(super) fn platform(read: impl Fn(&Seen) -> Reply + Send + 'static) -> Server {
    serve(move |r| {
        let path = r.target.strip_prefix("/foreign/ws/crm/").unwrap_or("?");
        match (r.method.as_str(), path) {
            ("GET", "schemas") => {
                Reply::Json(200, json!({"items": [{"name": "public"}]}).to_string())
            }
            ("GET", "schemas/public/tables") => Reply::Json(
                200,
                json!({"items": [{"name": "orders"}, {"name": "Orders 2"}], "truncated": false})
                    .to_string(),
            ),
            ("POST", "reads") => read(r),
            ("POST", end) if end.ends_with(":finish") => Reply::Json(204, String::new()),
            _ => refusal(404, "not_found"),
        }
    })
}

/// Sessions of `who` with the catalog `crm` on `server`.
pub(super) fn session(
    server: &Server,
    who: &str,
    setup: impl Fn(CatalogSetup) -> CatalogSetup,
) -> Session {
    let runtime = EngineRuntime::builder()
        .catalogs(setup(catalogs(server)))
        .build()
        .unwrap();
    Session::builder()
        .runtime(runtime)
        .principal(Principal::new(who, PrincipalKind::User))
        .build()
        .unwrap()
}

/// A reference to [`TOKEN`]: a declaration takes no literal secret. The file is private and replaced in one
/// step, so tests in other processes may read it meanwhile.
fn token_reference() -> String {
    let path = std::env::temp_dir().join("krishiv-postgres-catalog-test-token");
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(TOKEN.as_bytes()).unwrap();
    file.persist(&path).unwrap();
    format!("file:{}", path.display())
}

/// The declaration of the catalog `crm` on `server`.
pub(super) fn catalogs(server: &Server) -> CatalogSetup {
    let uri = format!("{}/foreign/", server.base);
    let token = token_reference();
    [
        ("type", "postgres"),
        ("uri", uri.as_str()),
        ("warehouse", "ws/crm"),
        ("allowInsecure", "true"),
        ("auth", "token"),
        ("token", token.as_str()),
        ("option.actAsUser", "true"),
    ]
    .iter()
    .fold(
        CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(PostgresFactory)),
        |setup, (key, value)| setup.setting(format!("krishiv.catalog.crm.{key}"), *value),
    )
}

pub(super) fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

fn error(s: &Session, sql: &str) -> KrishivError {
    let error = run(s, sql).unwrap_err();
    let text = format!("{error} {error:?}");
    for hidden in [SERVER_TEXT, PASSWORD, "krishiv_ro", TOKEN] {
        assert!(!text.contains(hidden), "{text}");
    }
    error
}

/// The bodies of the ends told so far, once there are `count`.
pub(super) fn ends(server: &Server, count: usize) -> Vec<Value> {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let ends: Vec<Value> = server
            .seen()
            .iter()
            .filter(|r| r.target.ends_with(":finish"))
            .map(|r| serde_json::from_str(&r.body).unwrap())
            .collect();
        if ends.len() >= count {
            return ends;
        }
        assert!(Instant::now() < until, "only {ends:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The read identifiers asked for, and those ended.
pub(super) fn identifiers(server: &Server) -> (Vec<String>, Vec<String>) {
    let (mut asked, mut ended) = (Vec::new(), Vec::new());
    for r in server.seen() {
        if r.target.ends_with("/reads") {
            let body: Value = serde_json::from_str(&r.body).unwrap();
            asked.push(body["read_id"].as_str().unwrap().to_owned());
        } else if let Some(id) = r.target.strip_suffix(":finish") {
            ended.push(id.rsplit('/').next().unwrap().to_owned());
        }
    }
    (asked, ended)
}

#[test]
fn a_refusal_of_the_platform_is_a_clear_error_for_the_person() {
    let server = platform(|r| {
        assert_eq!(r.header(ACT_AS_USER), Some("alice"));
        assert_eq!(r.header("authorization"), Some("Bearer compute-token"));
        let asked: Value = serde_json::from_str(&r.body).unwrap();
        match asked["table"].as_str().unwrap() {
            "secret" => refusal(403, "permission_denied"),
            "twice" => Reply::Json(
                400,
                json!({"code": "invalid", "message": SERVER_TEXT,
                       "details": {"names": ["Twice", "TWICE"]}})
                .to_string(),
            ),
            "changed" => refusal(409, "conflict"),
            "broken" => refusal(500, "internal"),
            "odd" => Reply::Json(200, json!({"target": {"password": PASSWORD}}).to_string()),
            _ => refusal(404, "not_found"),
        }
    });
    let s = session(&server, "alice", |setup| setup);
    let class = |table: &str| {
        let e = error(&s, &format!("SELECT * FROM crm.public.{table}"));
        (e.error_class(), e.to_string())
    };
    assert_eq!(class("missing").0, ErrorClass::TableOrViewNotFound);
    let (denied, text) = class("secret");
    assert_eq!(denied, ErrorClass::KrishivInsufficientPermissions);
    assert!(
        text.contains("alice")
            && text.contains("SELECT")
            && text.contains("`crm`.`public`.`secret`"),
        "{text}"
    );
    let (ambiguous, text) = class("twice");
    assert_eq!(ambiguous, ErrorClass::KrishivCatalogFailure);
    assert!(
        text.contains("`Twice`") && text.contains("`TWICE`"),
        "{text}"
    );
    for table in ["changed", "broken", "odd"] {
        assert_eq!(class(table).0, ErrorClass::KrishivCatalogFailure, "{table}");
    }
    // Only the answer that could not be read may have left a grant behind.
    assert_eq!(ends(&server, 1).len(), 1);
}

#[test]
fn a_busy_connection_is_asked_again_with_a_new_identifier() {
    let calls = AtomicUsize::new(0);
    let server = platform(move |_| match calls.fetch_add(1, Ordering::SeqCst) {
        0 => refusal(429, "cap_busy"),
        _ => refusal(404, "not_found"),
    });
    let s = session(&server, "alice", |setup| setup);
    let e = error(&s, "SELECT * FROM crm.public.t");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound);
    let (asked, ended) = identifiers(&server);
    assert_eq!(asked.len(), 2);
    assert_ne!(asked[0], asked[1]);
    assert!(ended.is_empty(), "{ended:?}");
}

/// The platform keeps a session for each of these answers, or may: only its end frees it.
#[test]
fn a_grant_that_cannot_be_read_is_ended() {
    let too_large = || {
        let answer = json!({"read_id": "x", "filler": "x".repeat(2 << 20)});
        Reply::Json(200, answer.to_string())
    };
    let nested = || Reply::Json(200, format!("{}{}", "[".repeat(5000), "]".repeat(5000)));
    let by_a_proxy = || Reply::Json(504, String::new());
    let answers: [fn() -> Reply; 3] = [too_large, nested, by_a_proxy];
    for answer in answers {
        let server = platform(move |_| answer());
        let runtime = EngineRuntime::builder()
            .config("krishiv.catalog.maxMetadataBytes", "1m")
            .catalogs(catalogs(&server))
            .build()
            .unwrap();
        let s = Session::builder()
            .runtime(runtime)
            .principal(Principal::new("alice", PrincipalKind::User))
            .build()
            .unwrap();
        error(&s, "SELECT * FROM crm.public.orders");
        assert_eq!(ends(&server, 1), [json!({"outcome": "done"})]);
        let (mut asked, ended) = identifiers(&server);
        // An answer a proxy lost is asked for once more, with the same identifier.
        asked.dedup();
        assert_eq!(asked, ended);
    }
}

/// The first answer is lost after the platform may have opened a session; the second is a refusal.
#[test]
fn a_grant_whose_answer_was_lost_is_ended_after_a_later_refusal() {
    let calls = AtomicUsize::new(0);
    let server = platform(move |_| match calls.fetch_add(1, Ordering::SeqCst) {
        0 => Reply::Json(504, String::new()),
        _ => refusal(500, "internal"),
    });
    let s = session(&server, "alice", |setup| setup);
    error(&s, "SELECT * FROM crm.public.orders");
    assert_eq!(ends(&server, 1), [json!({"outcome": "done"})]);
    let (asked, ended) = identifiers(&server);
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[0], asked[1]);
    assert_eq!(ended, asked[..1]);
}

/// With a path, the next catalog may hold the table and the version.
#[test]
fn a_version_of_a_missing_table_is_not_found() {
    let server = platform(|_| refusal(404, "not_found"));
    let s = session(&server, "alice", |setup| setup);
    let e = error(&s, "SELECT * FROM crm.public.t VERSION AS OF 1");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
}

/// A database that has no TLS: it answers `N` and records what else it is sent.
fn without_tls() -> (u16, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sent = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = [0; 8];
            if stream.read_exact(&mut request).is_ok() && stream.write_all(b"N").is_ok() {
                let mut rest = Vec::new();
                drop(stream.read_to_end(&mut rest));
                sent.lock().unwrap().extend(rest);
            }
        }
    });
    (port, seen)
}

#[test]
fn a_database_without_tls_is_sent_nothing_and_the_platform_hears_why() {
    let (port, sent) = without_tls();
    let server = platform(move |r| granted(r, &Database::at("127.0.0.1", port)));
    let s = session(&server, "alice", |setup| setup);
    let e = error(&s, "SELECT * FROM crm.public.orders");
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    let text = e.to_string();
    assert!(text.contains("TLS"), "{text}");
    assert!(!text.contains("127.0.0.1"), "{text}");
    assert_eq!(
        ends(&server, 1),
        [json!({"outcome": "failed", "reason": "tls_failed"})]
    );
    let (asked, ended) = identifiers(&server);
    assert_eq!(asked, ended);
    assert!(sent.lock().unwrap().is_empty());
}

#[test]
fn the_lists_show_what_the_platform_shows() {
    let server = platform(|_| refusal(404, "not_found"));
    let s = session(&server, "alice", |setup| setup);
    let shown = |sql: &str| format!("{:?}", run(&s, sql).unwrap());
    assert!(shown("SHOW SCHEMAS IN crm").contains("public"));
    let tables = shown("SHOW TABLES IN crm.public");
    assert!(
        tables.contains("orders") && tables.contains("Orders 2"),
        "{tables}"
    );
    assert!(run(&s, "SHOW TABLES IN crm.nothing").is_err());
    // A list asks for no credential.
    assert!(identifiers(&server).0.is_empty());
}

#[test]
fn the_declaration_needs_an_address_and_a_credential_for_the_person() {
    let token = token_reference();
    let all = [
        ("type", "postgres"),
        ("uri", "https://platform.example/foreign/"),
        ("warehouse", "ws/crm"),
        ("auth", "token"),
        ("token", token.as_str()),
        ("option.actAsUser", "true"),
    ];
    let build = |without: &str| {
        let setup = all.iter().filter(|(key, _)| *key != without).fold(
            CatalogSetup::new(DeclMode::Server).factory(Arc::new(PostgresFactory)),
            |setup, (key, value)| setup.setting(format!("krishiv.catalog.crm.{key}"), *value),
        );
        EngineRuntime::builder().catalogs(setup).build()
    };
    build("").unwrap();
    // Without `actAsUser` the platform would not learn who asks.
    for (without, named) in [
        ("uri", "krishiv.catalog.crm.uri"),
        ("warehouse", "krishiv.catalog.crm.warehouse"),
        ("token", "krishiv.catalog.crm.auth"),
        ("option.actAsUser", "krishiv.catalog.crm.auth"),
    ] {
        let e = build(without).unwrap_err().to_string();
        assert!(e.contains(named), "{without}: {e}");
        assert!(!e.contains(TOKEN), "{e}");
    }
}
