// SPDX-License-Identifier: Apache-2.0
//! Unity vended reads end to end (design `0.4-unity.md` §4.2-§4.4, UC-3 step 4): Parquet held at
//! `s3://bucket/uc/t` on the loopback S3 stand-in, declared by a fake Unity Catalog server whose
//! `temporary-table-credentials` vends another key, read by a session with `storage = vended` and no S3 key of its
//! own. The stand-in records the access key id every request was signed with; time moves by the cache's
//! `VendedClock`, never by sleeping.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::{TableFormatIdentity, TableStorage, TableVersion};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogDeps, CatalogFactory, CatalogSetup};
use krishiv_session::{EngineRuntime, Session};

use super::UnityFactory;
use super::delta_test_tables::{PLAIN, write_log, write_rows};
use super::tests::path;
use super::unity_read_tests::loaded_in_a_query;
use super::vended::{VendedCache, VendedClock};
use crate::http_test_server::{Reply, Server, serve};
use crate::s3_test_server::{S3Server, serve_s3};

const VENDED: &str = "AKIAVENDEDKEY";
const LOCATION: &str = "s3://bucket/uc/t";
const CREDENTIALS: &str = "/api/2.1/unity-catalog/temporary-table-credentials";
const DELTA_CREDENTIALS: &str =
    "/api/2.1/unity-catalog/delta/v1/catalogs/lake/schemas/db/tables/t/credentials";
const TABLE: &str = "/api/2.1/unity-catalog/tables/lake.db.t";
const QUERY: &str = "SELECT id FROM lake.db.t";

/// Every file under `dir`, put on `s3` under `bucket/uc/t` (directly: only the reader's requests count).
fn upload(s3: &S3Server, dir: &std::path::Path, under: &str) {
    for e in std::fs::read_dir(dir).unwrap() {
        let e = e.unwrap();
        let name = e.file_name().into_string().unwrap();
        let object = format!("{under}/{name}");
        if e.file_type().unwrap().is_dir() {
            upload(s3, &e.path(), &object);
        } else if !name.starts_with('.') {
            s3.put(&object, std::fs::read(e.path()).unwrap());
        }
    }
}

/// Two rows of Parquet at `s3://bucket/uc/t`, with a Delta log naming them when `delta`.
fn write_s3_table(s3: &S3Server, delta: bool) {
    write_s3_table_at(s3, delta, "bucket/uc/t");
}

/// [`write_s3_table`] under `under` (`bucket/<path>`).
pub(super) fn write_s3_table_at(s3: &S3Server, delta: bool, under: &str) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    if delta {
        write_log(&dir, &file, PLAIN, "{}");
    }
    upload(s3, &dir, under);
    assert!(
        s3.objects().iter().any(|o| o.ends_with(".parquet")),
        "{:?}",
        s3.objects()
    );
}

/// How the fake server answers `temporary-table-credentials`.
#[derive(Clone)]
enum Vend {
    /// An S3 key for the table location, with no `expiration_time` (UC's static per-bucket path).
    NoExpiry,
    /// A `MANAGED` table on a server with `server.managed-table.use-delta-api-only`: `temporary-table-credentials`
    /// answers 400 `INVALID_ARGUMENT`, the Delta REST API's table `credentials` answers an S3 key for the location.
    ManagedDeltaApiOnly,
    /// [`Self::NoExpiry`] with the `external_location_settings` of S3-compatible storage (v0.8.0).
    S3Compatible,
    /// No credential at all (UC's `file:` answer).
    Nothing,
}

/// A UC server whose `lake.db.t` is an `EXTERNAL` table at `location` (`MANAGED` for [`Vend::ManagedDeltaApiOnly`]),
/// with `table_id` when given; `calls` counts the credential calls that answer a credential.
fn uc_server_as(
    format: &str,
    location: &str,
    table_id: Option<&str>,
    vend: Vend,
) -> (Server, Arc<AtomicUsize>) {
    let id = table_id.map_or(String::new(), |id| format!(r#", "table_id": "{id}""#));
    let kind = if matches!(vend, Vend::ManagedDeltaApiOnly) {
        "MANAGED"
    } else {
        "EXTERNAL"
    };
    let table = format!(
        r#"{{"name": "t", "catalog_name": "lake", "schema_name": "db", "table_type": "{kind}",
            "data_source_format": "{format}", "storage_location": "{location}"{id},
            "columns": [{{"name": "id", "type_text": "bigint", "position": 0, "nullable": true}},
                        {{"name": "name", "type_text": "string", "position": 1, "nullable": true}}]}}"#
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let location = location.to_owned();
    let server = serve(move |r| match path(r) {
        TABLE => Reply::Json(200, table.clone()),
        DELTA_CREDENTIALS if matches!(vend, Vend::ManagedDeltaApiOnly) => {
            counted.fetch_add(1, Ordering::SeqCst);
            Reply::Json(
                200,
                format!(
                    r#"{{"storage-credentials": [{{"prefix": "{location}", "operation": "READ",
                        "config": {{"s3.access-key-id": "{VENDED}", "s3.secret-access-key": "vended-secret",
                        "s3.session-token": "vended-session"}}, "expiration-time-ms": null}}]}}"#
                ),
            )
        }
        CREDENTIALS => {
            if !matches!(vend, Vend::ManagedDeltaApiOnly) {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            match vend {
                Vend::NoExpiry => Reply::Json(
                    200,
                    format!(
                        r#"{{"aws_temp_credentials": {{"access_key_id": "{VENDED}", "secret_access_key": "vended-secret",
                            "session_token": "vended-session"}}, "url": "{location}"}}"#
                    ),
                ),
                Vend::S3Compatible => Reply::Json(
                    200,
                    format!(
                        r#"{{"aws_temp_credentials": {{"access_key_id": "{VENDED}", "secret_access_key": "vended-secret",
                            "session_token": "vended-session"}}, "url": "{location}", "external_location_settings":
                            {{"s3_compatible": {{"endpoint": "http://minio.invalid:9000", "region": "us-east-1",
                            "path_style_access": true}}}}}}"#
                    ),
                ),
                Vend::ManagedDeltaApiOnly => Reply::Json(
                    400,
                    r#"{"error_code": "INVALID_ARGUMENT", "message": "use the Delta REST API"}"#
                        .into(),
                ),
                Vend::Nothing => Reply::Json(200, "{}".into()),
            }
        }
        _ => Reply::Json(
            404,
            r#"{"error_code": "TABLE_NOT_FOUND", "message": "no"}"#.into(),
        ),
    });
    (server, calls)
}

/// [`uc_server_as`] for a Parquet table.
fn uc_server(location: &str, table_id: Option<&str>, vend: Vend) -> (Server, Arc<AtomicUsize>) {
    uc_server_as("PARQUET", location, table_id, vend)
}

/// The `unity` factory keeping vended answers in a cache of its own, whose clock the test moves.
#[derive(Debug)]
pub(super) struct ClockedUnity(Arc<VendedCache>);

impl CatalogFactory for ClockedUnity {
    fn kind(&self) -> CatalogType {
        CatalogType::Unity
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        UnityFactory.validate(decl, deps)
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        UnityFactory::build_with(decl, deps, Arc::clone(&self.0))
    }
}

/// An embedded session with the vended Unity catalog `lake` on `server`, `fs.s3a.endpoint` on `s3` (when given) and
/// no S3 key of its own; the cache's clock.
pub(super) fn session(server: &Server, s3: Option<&S3Server>) -> (Session, Arc<VendedClock>) {
    let clock = Arc::new(VendedClock::default());
    let cache = Arc::new(VendedCache::with_clock(Arc::clone(&clock)));
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(ClockedUnity(cache)))
        .setting("krishiv.catalog.lake.type", "unity")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "vended");
    let mut runtime = EngineRuntime::builder().catalogs(setup);
    if let Some(s3) = s3 {
        runtime = runtime
            .config("fs.s3a.endpoint", s3.endpoint.as_str())
            .config("fs.s3a.region", "us-east-1");
    }
    let session = Session::builder()
        .runtime(runtime.build().unwrap())
        .build()
        .unwrap();
    (session, clock)
}

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// The sorted ids of [`QUERY`].
pub(super) fn ids(s: &Session) -> Vec<i64> {
    let mut out: Vec<i64> = run(s, QUERY)
        .unwrap()
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    out.sort_unstable();
    out
}

/// §4.2, §4.4: the scan is signed with the vended key only (never unsigned, nothing ambient); loading the
/// table asks for no credential, the first open does.
#[test]
fn a_vended_unity_read_signs_every_request_with_the_vended_key() {
    let s3 = serve_s3();
    write_s3_table(&s3, false);
    let (server, calls) = uc_server(LOCATION, Some("id-1"), Vend::NoExpiry);
    let (s, _clock) = session(&server, Some(&s3));
    // Analyzing a query loads the table: no credential call until a scan opens.
    let schema = block_on(async { s.sql(QUERY).await?.schema().await }).unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "no credential call at load"
    );
    s3.clear_seen();
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let signed: BTreeSet<Option<String>> = BTreeSet::from([Some(VENDED.to_owned())]);
    assert_eq!(s3.key_ids(), signed);
    let bodies: Vec<serde_json::Value> = server
        .seen()
        .iter()
        .filter(|r| path(r) == CREDENTIALS)
        .map(|r| serde_json::from_str(&r.body).unwrap())
        .collect();
    assert_eq!(bodies[0]["table_id"], "id-1");
    assert_eq!(bodies[0]["operation"], "READ");
}

/// A Delta table: its log and data files are read with the vended key only.
#[test]
fn a_vended_delta_read_signs_every_request_with_the_vended_key() {
    let s3 = serve_s3();
    write_s3_table(&s3, true);
    let (server, calls) = uc_server_as("DELTA", LOCATION, Some("id-1"), Vend::NoExpiry);
    let (s, _clock) = session(&server, Some(&s3));
    s3.clear_seen();
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(s3.seen().iter().any(|r| r.object.contains("_delta_log")));
    let signed: BTreeSet<Option<String>> = BTreeSet::from([Some(VENDED.to_owned())]);
    assert_eq!(s3.key_ids(), signed);
}

/// The `unity` factory, keeping the catalog it built for the test to ask.
#[derive(Debug, Default)]
struct KeptUnity(Mutex<Option<Arc<dyn CallerCatalog>>>);

impl CatalogFactory for KeptUnity {
    fn kind(&self) -> CatalogType {
        CatalogType::Unity
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        UnityFactory.validate(decl, deps)
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let built = UnityFactory.build(decl, deps)?;
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&built));
        Ok(built)
    }
}

/// The identity of a table read with a vended credential says so, and holds neither the key nor
/// its secret: a reader of the plan fetches its own.
#[test]
fn a_vended_delta_table_is_named_without_its_credential() {
    let s3 = serve_s3();
    write_s3_table(&s3, true);
    let (server, _calls) = uc_server_as("DELTA", LOCATION, Some("id-1"), Vend::NoExpiry);
    let factory = Arc::new(KeptUnity::default());
    let kept = Arc::clone(&factory);
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(factory)
        .setting("krishiv.catalog.lake.type", "unity")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "vended");
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("fs.s3a.endpoint", s3.endpoint.as_str())
        .config("fs.s3a.region", "us-east-1")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    assert_eq!(ids(&s), vec![1, 2]);
    let catalog = kept.0.lock().unwrap().clone().unwrap();
    let mut config = Config::new();
    config.set("fs.s3a.endpoint", &s3.endpoint).unwrap();
    config.set("fs.s3a.region", "us-east-1").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let meta = loaded_in_a_query(&catalog, dir.path(), config);
    assert_eq!(meta.version(), Some(TableVersion(0)));
    let identity = meta.identity.unwrap();
    assert_eq!(identity.storage, TableStorage::Vended);
    let TableFormatIdentity::Delta { metadata_id, root } = &identity.format else {
        panic!("not a Delta identity: {identity:?}");
    };
    assert_eq!(metadata_id, "m");
    let plain = root.as_plain().expect("the root holds no secret");
    assert_eq!(plain.trim_end_matches('/'), LOCATION);
    let shown = format!("{identity:?}");
    for secret in [VENDED, "vended-secret", "vended-session"] {
        assert!(!shown.contains(secret), "{shown}");
    }
}

/// §4.3: an answer without `expiration_time` is kept for `vendedDefaultTtl`, then fetched again.
#[test]
fn an_answer_without_expiry_is_refetched_after_the_default_ttl() {
    let s3 = serve_s3();
    write_s3_table(&s3, false);
    let (server, calls) = uc_server(LOCATION, Some("id-1"), Vend::NoExpiry);
    let (s, clock) = session(&server, Some(&s3));
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "kept within the default TTL"
    );
    clock.advance(Duration::from_secs(901));
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 2, "fetched again past it");
}

/// §0.4, §4.3 (review 58e797d8d F2): a `MANAGED` table's credential comes from the Delta REST API's table
/// `credentials` (a `GET` by name with the operation), so a server that refuses managed tables on
/// `temporary-table-credentials` serves the read, signed with the vended key only; the legacy call is never made.
#[test]
fn a_managed_table_reads_with_the_delta_api_credential() {
    let s3 = serve_s3();
    write_s3_table(&s3, false);
    let (server, calls) = uc_server(LOCATION, None, Vend::ManagedDeltaApiOnly);
    let (s, _clock) = session(&server, Some(&s3));
    s3.clear_seen();
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let signed: BTreeSet<Option<String>> = BTreeSet::from([Some(VENDED.to_owned())]);
    assert_eq!(s3.key_ids(), signed);
    let seen = server.seen();
    assert!(
        seen.iter().all(|r| path(r) != CREDENTIALS),
        "no legacy call"
    );
    let delta: Vec<_> = seen
        .iter()
        .filter(|r| path(r) == DELTA_CREDENTIALS)
        .collect();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].method, "GET");
    assert!(
        delta[0].target.ends_with("?operation=READ"),
        "{}",
        delta[0].target
    );
}

/// §4.2: a table without a `table_id` has no vended credential: refused, no credential call; nothing ambient.
#[test]
fn a_table_without_table_id_is_refused_before_any_request() {
    let (server, calls) = uc_server(LOCATION, None, Vend::NoExpiry);
    let (s, _clock) = session(&server, None);
    let e = run(&s, QUERY).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(!e.to_string().contains(LOCATION), "{e}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// §4.2: no credential for an object-store location is refused (no ambient fallback); for `file:` it is the empty
/// answer and the embedded session's own paths read the table.
#[test]
fn no_credential_is_refused_on_s3_and_reads_file_locally() {
    let (server, _calls) = uc_server(LOCATION, Some("id-1"), Vend::Nothing);
    let (s, _clock) = session(&server, None);
    let e = run(&s, QUERY).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write_rows(&dir);
    let local = krishiv_exec::files::file_url(&dir);
    let (server, calls) = uc_server(&local, Some("id-1"), Vend::Nothing);
    let (s, _clock) = session(&server, None);
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// A UC server whose Parquet table `lake.db.t` is whatever `current` says (`table_id`, location), so a test can drop
/// and create it again; the credential answer covers the current location. The second value counts the credential
/// calls.
fn moving_uc_server(
    current: Arc<Mutex<(&'static str, &'static str)>>,
) -> (Server, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let server = serve(move |r| {
        let (id, location) = *current.lock().unwrap();
        match path(r) {
            TABLE => Reply::Json(
                200,
                format!(
                    r#"{{"name": "t", "catalog_name": "lake", "schema_name": "db", "table_type": "EXTERNAL",
                    "data_source_format": "PARQUET", "storage_location": "{location}", "table_id": "{id}",
                    "columns": [{{"name": "id", "type_text": "bigint", "position": 0, "nullable": true}},
                                {{"name": "name", "type_text": "string", "position": 1, "nullable": true}}]}}"#
                ),
            ),
            CREDENTIALS => {
                counted.fetch_add(1, Ordering::SeqCst);
                Reply::Json(
                    200,
                    format!(
                        r#"{{"aws_temp_credentials": {{"access_key_id": "{VENDED}", "secret_access_key": "s",
                        "session_token": "t"}}, "url": "{location}"}}"#
                    ),
                )
            }
            _ => Reply::Json(
                404,
                r#"{"error_code": "TABLE_NOT_FOUND", "message": "no"}"#.into(),
            ),
        }
    });
    (server, calls)
}

/// The `table_id`s of the credential calls `server` saw, in order.
fn credential_table_ids(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter(|r| path(r) == CREDENTIALS)
        .map(|r| {
            let body: serde_json::Value = serde_json::from_str(&r.body).unwrap();
            body["table_id"].as_str().unwrap().to_owned()
        })
        .collect()
}

/// Review f0a0a3e2c F1: an answer serves only the table it was fetched for. A name dropped and created again in UC
/// (new `table_id`, new location) within the default TTL fetches anew instead of reading with the old `url`.
#[test]
fn a_name_created_again_fetches_a_new_answer_within_the_ttl() {
    let s3 = serve_s3();
    write_s3_table_at(&s3, false, "bucket/uc/t");
    write_s3_table_at(&s3, false, "bucket/uc/t2");
    let current = Arc::new(Mutex::new(("id-1", LOCATION)));
    let (server, calls) = moving_uc_server(Arc::clone(&current));
    let (s, _clock) = session(&server, Some(&s3));
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    *current.lock().unwrap() = ("id-2", "s3://bucket/uc/t2");
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 2, "one new credential call");
    assert_eq!(credential_table_ids(&server), vec!["id-1", "id-2"]);
    // The new answer is kept: the next read asks nothing.
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

/// Review f0a0a3e2c F1: `REFRESH TABLE` drops the table's vended answer, so the next read asks again.
#[test]
fn refresh_table_drops_the_vended_answer() {
    let s3 = serve_s3();
    write_s3_table(&s3, false);
    let current = Arc::new(Mutex::new(("id-1", LOCATION)));
    let (server, calls) = moving_uc_server(current);
    let (s, _clock) = session(&server, Some(&s3));
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 1, "kept between reads");
    run(&s, "REFRESH TABLE lake.db.t").unwrap();
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "fetched again after REFRESH TABLE"
    );
    // Another spelling of the name drops it too (the key holds the folded one).
    run(&s, "REFRESH TABLE lake.DB.T").unwrap();
    assert_eq!(ids(&s), vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

/// A UC server for a delegated catalog: its token endpoint exchanges `subject_token=<jwt>` for the bearer `ex-<jwt>`,
/// and the credential routes vend `AKIA<JWT>` (upper case) to the bearer that asks, so a scan's key says whose
/// credential signed it. The second value is the `Authorization` header of every credential call, in order.
fn delegated_uc_server(managed: bool) -> (Server, Arc<Mutex<Vec<String>>>) {
    let kind = if managed { "MANAGED" } else { "EXTERNAL" };
    let table = format!(
        r#"{{"name": "t", "catalog_name": "lake", "schema_name": "db", "table_type": "{kind}",
            "data_source_format": "PARQUET", "storage_location": "{LOCATION}", "table_id": "id-1",
            "columns": [{{"name": "id", "type_text": "bigint", "position": 0, "nullable": true}},
                        {{"name": "name", "type_text": "string", "position": 1, "nullable": true}}]}}"#
    );
    let bearers = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&bearers);
    let server = serve(move |r| {
        let key_of = |r: &crate::http_test_server::Seen| {
            let bearer = r.header("authorization").unwrap_or_default().to_owned();
            let user = bearer.strip_prefix("Bearer ex-").unwrap_or("nobody");
            (
                bearer.clone(),
                format!("AKIA{}", user.trim_end_matches("-jwt").to_ascii_uppercase()),
            )
        };
        match path(r) {
            "/idp/token" => {
                let jwt = r
                    .body
                    .split('&')
                    .find_map(|p| p.strip_prefix("subject_token="))
                    .unwrap_or("none");
                Reply::Json(
                    200,
                    format!(
                        r#"{{"access_token": "ex-{jwt}", "token_type": "Bearer", "expires_in": 3600}}"#
                    ),
                )
            }
            TABLE => Reply::Json(200, table.clone()),
            CREDENTIALS if !managed => {
                let (bearer, key) = key_of(r);
                recorded.lock().unwrap().push(bearer);
                Reply::Json(
                    200,
                    format!(
                        r#"{{"aws_temp_credentials": {{"access_key_id": "{key}", "secret_access_key": "s",
                        "session_token": "t"}}, "url": "{LOCATION}"}}"#
                    ),
                )
            }
            DELTA_CREDENTIALS if managed => {
                let (bearer, key) = key_of(r);
                recorded.lock().unwrap().push(bearer);
                Reply::Json(
                    200,
                    format!(
                        r#"{{"storage-credentials": [{{"prefix": "{LOCATION}", "operation": "READ",
                        "config": {{"s3.access-key-id": "{key}", "s3.secret-access-key": "s",
                        "s3.session-token": "t"}}, "expiration-time-ms": null}}]}}"#
                    ),
                )
            }
            _ => Reply::Json(
                404,
                r#"{"error_code": "TABLE_NOT_FOUND", "message": "no"}"#.into(),
            ),
        }
    });
    (server, bearers)
}

/// Review 18015c6df F1: on a delegated `unity` catalog with `storage = vended`, one caller's vended answer never signs
/// another's scan of the same table, though the cache is process-wide. Alice and Bob (two sessions of one runtime, each
/// with its own subject token) scan one table: the server sees each caller's exchanged bearer, each scan is signed with
/// that caller's key only, and Alice's second scan within the TTL asks for nothing.
fn delegated_users_get_their_own_vended_answers(managed: bool) {
    use krishiv_common::principal::{Principal, PrincipalKind};
    use krishiv_session::auth::{CredentialKind, ExchangeClaims, InboundCredential, Method};

    let s3 = serve_s3();
    write_s3_table(&s3, false);
    let (server, bearers) = delegated_uc_server(managed);
    let cache = Arc::new(VendedCache::with_clock(Arc::new(VendedClock::default())));
    let token_endpoint = format!("{}/idp/token", server.base);
    let setup = [
        ("type", "unity"),
        ("uri", server.base.as_str()),
        ("allowInsecure", "true"),
        ("auth", "delegated"),
        ("audience", "uc"),
        ("actorToken", "none"),
        ("tokenEndpoint", token_endpoint.as_str()),
        ("storage", "vended"),
    ]
    .iter()
    .fold(
        CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(ClockedUnity(cache))),
        |s, (k, v)| s.setting(format!("krishiv.catalog.lake.{k}"), *v),
    );
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("fs.s3a.endpoint", s3.endpoint.as_str())
        .config("fs.s3a.region", "us-east-1")
        .build()
        .unwrap();
    let user = |name: &str| {
        let s = Session::builder()
            .runtime(std::sync::Arc::clone(&runtime))
            .principal(Principal::new(name, PrincipalKind::User))
            .build()
            .unwrap();
        s.set_inbound_credential(
            Method::Oidc,
            Some(InboundCredential::new(
                CredentialKind::Oidc,
                krishiv_common::secret::SecretString::new(format!("{name}-jwt")),
                ExchangeClaims::with_audiences(vec!["krishiv".to_owned()]),
                std::time::SystemTime::now() + Duration::from_secs(3600),
            )),
        );
        s
    };
    let (alice, bob) = (user("alice"), user("bob"));
    for (who, s, key) in [
        ("alice", &alice, "AKIAALICE"),
        ("bob", &bob, "AKIABOB"),
        ("alice", &alice, "AKIAALICE"),
    ] {
        s3.clear_seen();
        assert_eq!(ids(s), vec![1, 2], "{who}");
        let signed: BTreeSet<Option<String>> = BTreeSet::from([Some(key.to_owned())]);
        assert_eq!(
            s3.key_ids(),
            signed,
            "{who}: a scan signed with another caller's key"
        );
    }
    assert_eq!(
        *bearers.lock().unwrap(),
        ["Bearer ex-alice-jwt", "Bearer ex-bob-jwt"],
        "one credential call per caller, each with that caller's exchanged bearer; Alice's second scan asks nothing"
    );
}

#[test]
fn vended_answers_are_not_shared_across_delegated_unity_users() {
    delegated_users_get_their_own_vended_answers(false);
}

#[test]
fn a_managed_tables_vended_answers_are_not_shared_across_delegated_unity_users() {
    delegated_users_get_their_own_vended_answers(true);
}

/// Unity Catalog 0.8.0 marks a key of S3-compatible storage, which must not go to AWS: with no endpoint in the
/// server's settings the read is refused and says what to set; with one, that endpoint is read, never the catalog's.
#[test]
fn a_key_of_s3_compatible_storage_needs_an_endpoint_in_the_settings() {
    if crate::s3_test_server::reran_without_s3_endpoint(
        "declared::unity_vended_read_tests::a_key_of_s3_compatible_storage_needs_an_endpoint_in_the_settings",
    ) {
        return;
    }
    let (server, _) = uc_server(LOCATION, Some("id-1"), Vend::S3Compatible);
    let (s, _) = session(&server, None);
    let e = run(&s, QUERY).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(e.to_string().contains("fs.s3a.endpoint"), "{e}");

    let s3 = serve_s3();
    write_s3_table(&s3, false);
    let (server, _) = uc_server(LOCATION, Some("id-1"), Vend::S3Compatible);
    let (s, _) = session(&server, Some(&s3));
    assert!(!ids(&s).is_empty());
}
