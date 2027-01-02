// SPDX-License-Identifier: Apache-2.0
//! Tests of Unity vended credentials (design `0.4-unity.md` §4.4, UC-3): the mapping of each credential kind onto
//! the vended keys, the refusals, and `UnityRefetch` behind the vended cache against a fake UC server (a READ answer
//! never serves READ_WRITE, refresh by the cache's clock, no secret in an error or `Debug`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::SecretString;
use krishiv_session::catalog_registry::CatalogCaller;

use super::unity_vended::{UnityRefetch, Unusable, vended_answer};
use super::vended::{
    VendedAnswer, VendedCache, VendedClock, VendedOp, VendedTable, cache_identity,
};
use crate::http_test_server::{Reply, Seen, Server, serve};
use crate::unity::{
    RestAuth, RestCaller, UcCredential, UcTemporaryCredentials, UnityClient, UnityConfig,
};

const LOCATION: &str = "s3://bucket/warehouse/marksheet";
const AZURE: &str = "abfss://lake@acct.dfs.core.windows.net/warehouse/marksheet";
const GCS: &str = "gs://bucket/warehouse/marksheet";
const EXPIRY_MS: i64 = 4_102_444_800_000;

fn s(v: &str) -> SecretString {
    SecretString::new(v)
}

fn aws() -> UcCredential {
    UcCredential::Aws {
        access_key_id: s("AKID-v"),
        secret_access_key: s("SAK-v"),
        session_token: Some(s("ST-v")),
    }
}

fn answer_of(
    credential: UcCredential,
    url: Option<&str>,
    expiry: Option<i64>,
) -> UcTemporaryCredentials {
    UcTemporaryCredentials {
        credential,
        expiration_time_ms: expiry,
        url: url.map(str::to_owned),
        store_endpoint: None,
    }
}

fn map(location: &str, answer: UcTemporaryCredentials) -> Result<VendedAnswer, Unusable> {
    vended_answer(answer, location, SystemTime::now())
}

/// The one credential's prefix and its keys with their values.
fn keys(a: &VendedAnswer) -> (String, BTreeMap<String, String>) {
    assert_eq!(a.credentials().len(), 1, "one credential: {a:?}");
    let c = &a.credentials()[0];
    let config = c
        .config
        .iter()
        .map(|(k, v)| (k.clone(), v.expose_secret().to_owned()))
        .collect();
    (c.prefix.clone(), config)
}

fn owned(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn each_kind_maps_to_the_iceberg_keys_with_its_expiry() {
    let e = EXPIRY_MS.to_string();
    let a = map(LOCATION, answer_of(aws(), Some(LOCATION), Some(EXPIRY_MS))).unwrap();
    assert_eq!(
        keys(&a),
        (
            LOCATION.to_owned(),
            owned(&[
                ("s3.access-key-id", "AKID-v"),
                ("s3.secret-access-key", "SAK-v"),
                ("s3.session-token", "ST-v"),
                ("s3.session-token-expires-at-ms", &e),
            ])
        )
    );
    assert_eq!(a.location(), LOCATION);
    let sas = UcCredential::AzureSas {
        sas_token: s("sv=x&sig=y"),
    };
    let a = map(AZURE, answer_of(sas, Some(AZURE), Some(EXPIRY_MS))).unwrap();
    assert_eq!(
        keys(&a).1,
        owned(&[
            ("adls.sas-token.acct.dfs.core.windows.net", "sv=x&sig=y"),
            ("adls.sas-token-expires-at-ms.acct.dfs.core.windows.net", &e),
        ])
    );
    let gcp = UcCredential::GcpOauth {
        oauth_token: s("ya29"),
    };
    let a = map(GCS, answer_of(gcp, Some(GCS), Some(EXPIRY_MS))).unwrap();
    assert_eq!(
        keys(&a).1,
        owned(&[
            ("gcs.oauth2.token", "ya29"),
            ("gcs.oauth2.token-expires-at", &e)
        ])
    );
    // No expiration_time and no session token: no expiry key (the default TTL applies), no token key.
    let plain = UcCredential::Aws {
        access_key_id: s("AKID-v"),
        secret_access_key: s("SAK-v"),
        session_token: None,
    };
    let a = map(LOCATION, answer_of(plain, Some(LOCATION), None)).unwrap();
    assert_eq!(
        keys(&a).1,
        owned(&[
            ("s3.access-key-id", "AKID-v"),
            ("s3.secret-access-key", "SAK-v")
        ])
    );
}

#[test]
fn a_url_must_be_the_table_location_or_a_prefix_of_it() {
    for ok in [
        "s3://bucket/warehouse/marksheet",
        "s3://bucket/warehouse",
        "s3://bucket",
    ] {
        let a = map(LOCATION, answer_of(aws(), Some(ok), Some(EXPIRY_MS))).unwrap();
        assert_eq!(keys(&a).0, ok);
    }
    for outside in [
        "s3://bucket/warehouse/marksheet/part",
        "s3://bucket/warehouse/marks",
        "s3://other/warehouse/marksheet",
        "gs://bucket/warehouse/marksheet",
        "s3",
        "not a url",
    ] {
        let e = map(LOCATION, answer_of(aws(), Some(outside), Some(EXPIRY_MS))).unwrap_err();
        assert_eq!(e, Unusable::Outside, "{outside}");
    }
}

#[test]
fn no_credential_is_refused_on_an_object_store_and_empty_on_file() {
    let e = map(LOCATION, answer_of(UcCredential::None, None, None)).unwrap_err();
    assert_eq!(e, Unusable::NoCredential);
    let a = map("file:/tmp/wh/t", answer_of(UcCredential::None, None, None)).unwrap();
    assert!(a.is_empty());
    assert_eq!(a.location(), "file:/tmp/wh/t");
    // Only `file:` takes the empty answer: a location no object-store parser accepts (an Azure one with an empty
    // host, which the location policy lets through) is refused here, not left to another crate's locator.
    for location in ["abfss://c@/t", "hdfs://nn/wh/t", "FILEX:/tmp/t"] {
        let e = map(location, answer_of(UcCredential::None, None, None)).unwrap_err();
        assert_eq!(e, Unusable::NoCredential, "{location}");
    }
    let a = map("FILE:/tmp/wh/t", answer_of(UcCredential::None, None, None)).unwrap();
    assert!(a.is_empty());
}

#[test]
fn a_credential_krishiv_cannot_use_is_a_fault() {
    let cases = [
        (LOCATION, answer_of(aws(), None, Some(EXPIRY_MS))),
        (LOCATION, answer_of(aws(), Some(LOCATION), Some(-1))),
        (
            LOCATION,
            answer_of(
                UcCredential::GcpOauth {
                    oauth_token: s("ya29"),
                },
                Some(LOCATION),
                None,
            ),
        ),
        ("file:/tmp/wh/t", answer_of(aws(), Some(LOCATION), None)),
    ];
    for (location, answer) in cases {
        assert!(matches!(map(location, answer), Err(Unusable::Fault(_))));
    }
}

fn path(seen: &Seen) -> &str {
    seen.target.split('?').next().unwrap_or("")
}

const CREDENTIALS: &str = "/api/2.1/unity-catalog/temporary-table-credentials";

/// A UC server answering every credential call with a fresh S3 key (`AKID-<n>`) that expires `ttl` after `now`.
fn uc_server(now: SystemTime, ttl: Duration) -> Server {
    let expiry = (now + ttl)
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let mut n = 0;
    serve(move |r| match path(r) {
        CREDENTIALS => {
            n += 1;
            Reply::Json(
                200,
                format!(
                    r#"{{"aws_temp_credentials": {{"access_key_id": "AKID-{n}", "secret_access_key": "SAK-secret",
                    "session_token": "ST-secret"}}, "expiration_time": {expiry}, "url": "{LOCATION}"}}"#
                ),
            )
        }
        _ => Reply::Json(404, "{}".into()),
    })
}

#[expect(
    clippy::unwrap_used,
    reason = "a test helper: a client that cannot be built ends the test"
)]
fn client(server: &Server) -> Arc<UnityClient> {
    let mut config = UnityConfig::new(&server.base, "unity").unwrap();
    config.allow_http = true;
    config.auth = RestAuth::Token(s("tok-1"));
    Arc::new(UnityClient::new("uc", config).unwrap())
}

fn cache() -> Arc<VendedCache> {
    let cache = VendedCache::with_clock(Arc::new(VendedClock::default()));
    cache.register_instance(1);
    Arc::new(cache)
}

fn table(
    cache: &Arc<VendedCache>,
    client: &Arc<UnityClient>,
    op: VendedOp,
    table_id: Option<&str>,
) -> VendedTable {
    VendedTable {
        cache: Arc::clone(cache),
        config: Arc::default(),
        options: crate::declared::store_options::StoreOptions::default(),
        key: (
            1,
            cache_identity(&CatalogCaller::server("uc"), "uc", false),
            vec!["default".to_owned()],
            "marksheet".to_owned(),
            op,
        ),
        max_entries: 100,
        default_ttl: Duration::from_secs(900),
        skew: Duration::from_secs(300),
        refetch: Arc::new(UnityRefetch {
            client: Arc::clone(client),
            caller: RestCaller::server(),
            table_id: table_id.map(str::to_owned),
            op,
            managed: false,
            schema: "default".to_owned(),
            name: "marksheet".to_owned(),
            catalog: "uc".to_owned(),
            relation: "`uc`.`default`.`marksheet`".to_owned(),
            location: LOCATION.to_owned(),
        }),
        staged: false,
    }
}

/// The operations of the credential calls the server saw, in order.
fn operations(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter(|r| path(r) == CREDENTIALS)
        .map(|r| {
            let body: serde_json::Value =
                serde_json::from_str(&r.body).unwrap_or(serde_json::Value::Null);
            assert_eq!(body["table_id"], "id-1");
            assert_eq!(r.header("authorization"), Some("Bearer tok-1"));
            body["operation"].as_str().unwrap_or("not JSON").to_owned()
        })
        .collect()
}

fn current(t: &VendedTable) -> Result<krishiv_store::ScopedCredential, KrishivError> {
    let source = t.source(&format!("{LOCATION}/part-0.parquet"), None)?;
    futures::executor::block_on(source.current())
}

#[test]
fn a_read_answer_is_cached_refreshed_by_the_clock_and_never_serves_a_write() {
    let cache = cache();
    let server = uc_server(cache.now(), Duration::from_secs(3600));
    let client = client(&server);
    let read = table(&cache, &client, VendedOp::Read, Some("id-1"));
    let c = current(&read).unwrap();
    let want = UNIX_EPOCH
        + Duration::from_millis(
            u64::try_from(
                (cache.now() + Duration::from_secs(3600))
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
            )
            .unwrap(),
        );
    assert_eq!(
        c.expires_at(),
        Some(want),
        "expiration_time is the credential's expiry"
    );
    current(&read).unwrap();
    assert_eq!(
        operations(&server),
        ["READ"],
        "the second read is served from the cache"
    );
    // A write of the same table asks for its own answer; the read's stays.
    let write = table(&cache, &client, VendedOp::ReadWrite, Some("id-1"));
    current(&write).unwrap();
    current(&read).unwrap();
    assert_eq!(operations(&server), ["READ", "READ_WRITE"]);
    // Inside the refresh skew (300 s before the hour): a new READ answer.
    cache.clock().advance(Duration::from_secs(3600 - 200));
    current(&read).unwrap();
    assert_eq!(operations(&server), ["READ", "READ_WRITE", "READ"]);
}

/// Review 7ab36697b F1: a live entry for an earlier table of the name, received after this refresh's answer (a
/// credential call of that table that answered late), is never returned to this table: the fresh answer serves it
/// and replaces the entry, so the next read of the table does not fetch again (review 32eba71b4 nit).
#[test]
fn a_refresh_never_returns_a_later_answer_for_an_earlier_table() {
    let cache = cache();
    let server = uc_server(cache.now(), Duration::from_secs(3600));
    let client = client(&server);
    let read = table(&cache, &client, VendedOp::Read, Some("id-1"));
    let earlier = "s3://bucket/warehouse/marksheet-before";
    let stale = map(earlier, answer_of(aws(), Some(earlier), Some(EXPIRY_MS)))
        .unwrap()
        .received_last();
    cache.put(
        read.key.clone(),
        Arc::new(stale),
        Duration::from_secs(900),
        100,
    );
    let c = current(&read).expect("the fresh answer serves the read");
    assert!(c.expires_at().is_some(), "{c:?}");
    assert_eq!(operations(&server), ["READ"]);
    let held = cache.get(&read.key).expect("the fresh answer is kept");
    assert_ne!(
        held.location(),
        earlier,
        "the earlier table's entry is replaced"
    );
    let again = table(&cache, &client, VendedOp::Read, Some("id-1"));
    current(&again).expect("a second read is served from the cache");
    assert_eq!(operations(&server), ["READ"], "no refetch");
}

#[test]
fn no_table_id_sends_nothing_and_a_refusal_names_no_secret_or_server_text() {
    let cache = cache();
    let server = uc_server(cache.now(), Duration::from_secs(3600));
    let client = client(&server);
    let e = current(&table(&cache, &client, VendedOp::Read, None)).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(server.seen().is_empty(), "no request without a table_id");

    let denied = serve(|r| match path(r) {
        CREDENTIALS => Reply::Json(
            403,
            r#"{"error_code": "PERMISSION_DENIED", "message": "user-secret-detail"}"#.into(),
        ),
        _ => Reply::Json(404, "{}".into()),
    });
    let e = current(&table(
        &cache,
        &self::client(&denied),
        VendedOp::Read,
        Some("id-1"),
    ))
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
    assert!(!e.to_string().contains("user-secret-detail"), "{e}");

    let a = map(LOCATION, answer_of(aws(), Some(LOCATION), Some(EXPIRY_MS))).unwrap();
    let shown = format!(
        "{a:?} {:?}",
        table(&cache, &client, VendedOp::Read, Some("id-1"))
    );
    for secret in ["AKID-v", "SAK-v", "ST-v", "tok-1"] {
        assert!(!shown.contains(secret), "{shown}");
    }
}

#[test]
fn an_answer_outside_the_table_is_a_location_refusal() {
    let server = serve(|r| match path(r) {
        CREDENTIALS => Reply::Json(
            200,
            r#"{"aws_temp_credentials": {"access_key_id": "AKID-v", "secret_access_key": "SAK-v"},
                "expiration_time": 4102444800000, "url": "s3://bucket/other"}"#
                .into(),
        ),
        _ => Reply::Json(404, "{}".into()),
    });
    let e = current(&table(
        &cache(),
        &client(&server),
        VendedOp::Read,
        Some("id-1"),
    ))
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(!e.to_string().contains("AKID-v"), "{e}");
}

/// Review f0a0a3e2c F3: the SAS is keyed by the host of the answer's `url` (the scope a read looks it up by), so a
/// table location spelled with the account's `blob` host and a `url` with its `dfs` host still read.
#[test]
fn an_azure_sas_is_keyed_by_the_host_of_its_url() {
    const BLOB: &str = "abfss://lake@acct.blob.core.windows.net/warehouse/marksheet";
    let server = serve(move |r| match path(r) {
        CREDENTIALS => Reply::Json(
            200,
            format!(
                r#"{{"azure_user_delegation_sas": {{"sas_token": "sv=x&sig=y"}}, "expiration_time": {EXPIRY_MS},
                "url": "{AZURE}"}}"#
            ),
        ),
        _ => Reply::Json(404, "{}".into()),
    });
    let cache = cache();
    let client = client(&server);
    let mut t = table(&cache, &client, VendedOp::Read, Some("id-1"));
    t.refetch = Arc::new(UnityRefetch {
        client: Arc::clone(&client),
        caller: RestCaller::server(),
        table_id: Some("id-1".to_owned()),
        op: VendedOp::Read,
        managed: false,
        schema: "default".to_owned(),
        name: "marksheet".to_owned(),
        catalog: "uc".to_owned(),
        relation: "`uc`.`default`.`marksheet`".to_owned(),
        location: BLOB.to_owned(),
    });
    let source = t.source(AZURE, None).unwrap();
    let c = futures::executor::block_on(source.current()).unwrap();
    let expiry = UNIX_EPOCH + Duration::from_millis(u64::try_from(EXPIRY_MS).unwrap());
    assert_eq!(c.expires_at(), Some(expiry), "{c:?}");
    assert_eq!(credential_calls(&server), 1);
    let a = map(
        BLOB,
        answer_of(
            UcCredential::AzureSas {
                sas_token: s("sv=x&sig=y"),
            },
            Some(AZURE),
            None,
        ),
    )
    .unwrap();
    assert_eq!(
        keys(&a).1,
        owned(&[("adls.sas-token.acct.dfs.core.windows.net", "sv=x&sig=y")])
    );
}

/// The credential calls `server` saw.
fn credential_calls(server: &Server) -> usize {
    server
        .seen()
        .iter()
        .filter(|r| path(r) == CREDENTIALS)
        .count()
}
