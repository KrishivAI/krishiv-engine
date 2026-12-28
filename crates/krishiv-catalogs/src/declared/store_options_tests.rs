// SPDX-License-Identifier: Apache-2.0
//! `allowConfigKeys` end to end: a table on a loopback S3 stand-in whose endpoint only the catalog names, read by a
//! session with no `fs.s3a.*` setting of its own.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};

use super::tests::path;
use super::vended::{VendedCache, VendedClock};
use super::vended_read_tests::{ClockedFactory, s3_table, vended};
use crate::iceberg_rest::test_server::{Reply, Server, serve};
use crate::s3_test_server::{S3Server, serve_s3};

const READER: &str = "AKIAREADERKEY";
/// An endpoint nothing listens on, for a setting that must lose.
const NOWHERE: &str = "http://127.0.0.1:1";
const ALL_KEYS: &str = "s3.endpoint, s3.path-style-access, client.region";

/// The three store keys naming `endpoint`, as a JSON object.
fn store_config(endpoint: &str) -> String {
    format!(
        r#"{{"s3.endpoint": "{endpoint}", "s3.path-style-access": "true", "client.region": "us-east-1"}}"#
    )
}

/// A catalog vending [`READER`] for `db.t` on `s3`; `/v1/config` answers `defaults`, `loadTable` answers `config`.
fn catalog(s3: &S3Server, defaults: String, config: &str) -> Server {
    let table = s3_table(s3);
    s3.clear_seen();
    let load = format!(
        r#"{{"metadata-location": {}, "metadata": {}, "config": {config}, "storage-credentials": [{}]}}"#,
        serde_json::Value::String(table.metadata_location.clone()),
        table.metadata,
        vended("s3://bucket/wh", READER, Duration::from_hours(1))
    );
    serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(
            200,
            format!(r#"{{"defaults": {defaults}, "overrides": {{}}}}"#),
        ),
        "/v1/namespaces/db/tables/t" => Reply::Json(200, load.clone()),
        _ => Reply::Json(404, "{}".into()),
    })
}

/// A session with the vended catalog `lake` on `server`, plus `settings`.
fn session(server: &Server, settings: &[(&str, &str)]) -> Result<Session, KrishivError> {
    let cache = VendedCache::with_clock(Arc::new(VendedClock::default()));
    let mut setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(ClockedFactory(Arc::new(cache))))
        .setting("krishiv.catalog.lake.type", "iceberg-rest")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "vended");
    let mut runtime = EngineRuntime::builder();
    for (key, value) in settings {
        if key.starts_with("krishiv.catalog.") {
            setup = setup.setting(*key, *value);
        } else {
            runtime = runtime.config(*key, *value);
        }
    }
    let runtime = runtime.catalogs(setup).build()?;
    Session::builder().runtime(runtime).build()
}

fn allow(keys: &str) -> (&str, &str) {
    ("krishiv.catalog.lake.allowConfigKeys", keys)
}

fn read(session: &Session) -> Result<Vec<i64>, KrishivError> {
    let batches = block_on(async {
        session
            .sql("SELECT id FROM lake.db.t ORDER BY id")
            .await?
            .collect()
            .await
    })?;
    Ok(batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect())
}

fn assert_read_with_the_vended_key(session: &Session, s3: &S3Server) {
    assert_eq!(read(session).unwrap(), [1, 2, 3]);
    let keys: Vec<_> = s3.key_ids().into_iter().collect();
    assert_eq!(keys, [Some(READER.to_owned())]);
}

#[test]
fn an_allowed_endpoint_of_the_table_answer_is_used() {
    let s3 = serve_s3();
    let server = catalog(&s3, "{}".into(), &store_config(&s3.endpoint));
    let session = session(&server, &[allow(ALL_KEYS)]).unwrap();
    assert_read_with_the_vended_key(&session, &s3);
}

#[test]
fn an_allowed_endpoint_of_the_catalog_configuration_is_used() {
    let s3 = serve_s3();
    let server = catalog(&s3, store_config(&s3.endpoint), "{}");
    let session = session(&server, &[allow(ALL_KEYS)]).unwrap();
    assert_read_with_the_vended_key(&session, &s3);
}

/// The table's own answer is over the `/v1/config` defaults and the server's `fs.s3a.endpoint`.
#[test]
fn the_table_answer_wins_over_the_catalog_and_the_server() {
    let s3 = serve_s3();
    let server = catalog(&s3, store_config(NOWHERE), &store_config(&s3.endpoint));
    let settings = [allow(ALL_KEYS), ("fs.s3a.endpoint", NOWHERE)];
    let session = session(&server, &settings).unwrap();
    assert_read_with_the_vended_key(&session, &s3);
}

/// A `/v1/config` default never replaces the endpoint the server sets itself.
#[test]
fn the_servers_own_endpoint_wins_over_a_catalog_default() {
    let s3 = serve_s3();
    let server = catalog(&s3, store_config(NOWHERE), "{}");
    let settings = [allow(ALL_KEYS), ("fs.s3a.endpoint", s3.endpoint.as_str())];
    let session = session(&server, &settings).unwrap();
    assert_read_with_the_vended_key(&session, &s3);
}

/// Without the key in `allowConfigKeys` the catalog's endpoint is not used: the server's is.
#[test]
fn an_endpoint_that_is_not_allowed_is_ignored() {
    for keys in [None, Some("client.region")] {
        let s3 = serve_s3();
        let server = catalog(&s3, store_config(NOWHERE), &store_config(NOWHERE));
        let mut settings = vec![
            ("fs.s3a.endpoint", s3.endpoint.as_str()),
            ("fs.s3a.region", "us-east-1"),
        ];
        settings.extend(keys.map(allow));
        let session = session(&server, &settings).unwrap();
        assert_read_with_the_vended_key(&session, &s3);
    }
}

/// A key that is not a store option (a credential here) is refused at startup, naming the ones that are.
#[test]
fn an_unknown_key_is_refused_at_startup() {
    let server = serve(|_| Reply::Json(404, "{}".into()));
    for key in ["s3.access-key-id", "uri", "S3.ENDPOINT"] {
        let err = session(&server, &[allow(&format!("s3.endpoint, {key}"))]).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivInvalidConfigValue);
        let text = err.to_string();
        assert!(text.contains(&format!("'{key}'")), "{text}");
        assert!(text.contains("s3.path-style-access"), "{text}");
    }
}

/// An allowed endpoint is still under the egress rule: a private address is refused and nothing is sent.
#[test]
fn an_allowed_private_endpoint_is_refused_by_the_egress_rule() {
    let s3 = serve_s3();
    let server = catalog(&s3, "{}".into(), &store_config(&s3.endpoint));
    let settings = [
        allow(ALL_KEYS),
        ("krishiv.io.egress.privateAddresses", "deny"),
    ];
    let session = session(&server, &settings).unwrap();
    let text = read(&session).unwrap_err().to_string();
    assert!(text.contains("egress policy"), "{text}");
    assert!(s3.seen().is_empty(), "{:?}", s3.seen());
}
