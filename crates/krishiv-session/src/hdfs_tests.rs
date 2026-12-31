// SPDX-License-Identifier: Apache-2.0
//! Who may open `hdfs://` (ADR 0080): an embedded session, never a server's, whatever the
//! server's egress settings say. Nothing here connects: a store connects at its first request.

use std::sync::Arc;

use futures::executor::block_on;

use crate::catalog_decl::DeclMode;
use crate::catalog_registry::CatalogSetup;
use crate::{EngineRuntime, Session};

const PRIVATE_ADDRESSES: &str = "krishiv.io.egress.privateAddresses";
const REFUSED: &str = "outside an embedded session";

fn session(mode: DeclMode, private_addresses: Option<&str>) -> Session {
    let mut builder = EngineRuntime::builder().catalogs(CatalogSetup::new(mode));
    if let Some(value) = private_addresses {
        builder = builder.config(PRIVATE_ADDRESSES, value);
    }
    Session::builder()
        .runtime(builder.build().unwrap())
        .build()
        .unwrap()
}

/// What opening `hdfs://` answers, by path (`query_env`) and through a declared catalog's stores.
fn opens(session: &Session) -> [Result<(), String>; 2] {
    let (config, _) = session.state.conf.query_snapshot();
    let by_path = session
        .state
        .runtime
        .query_stores(Arc::clone(&config))
        .open("hdfs://nn/t")
        .map(|_| ())
        .map_err(|e| e.to_string());
    let declared = session
        .declared_stores(&config)
        .paths(session.credential_scope(), Vec::new())
        .locate("hdfs://nn/t")
        .map(|_| ())
        .map_err(|e| e.to_string());
    [by_path, declared]
}

#[test]
fn an_embedded_session_opens_hdfs() {
    let private = Session::builder().build().unwrap();
    for s in [private, session(DeclMode::Embedded, None)] {
        assert_eq!(opens(&s), [Ok(()), Ok(())]);
    }
}

#[test]
fn a_server_refuses_hdfs_whatever_its_egress_settings() {
    for egress in [None, Some("allow"), Some("deny")] {
        for answer in opens(&session(DeclMode::Server, egress)) {
            let error = answer.unwrap_err();
            assert!(error.contains(REFUSED), "{egress:?}: {error}");
        }
    }
}

#[test]
fn an_embedded_session_with_an_egress_policy_refuses_hdfs() {
    for answer in opens(&session(DeclMode::Embedded, Some("deny"))) {
        let error = answer.unwrap_err();
        assert!(error.contains(REFUSED), "{error}");
    }
}

#[test]
fn a_server_refuses_reads_and_writes_in_sql() {
    let s = session(DeclMode::Server, Some("allow"));
    for sql in [
        "SELECT * FROM parquet.`hdfs://nn/t`",
        "INSERT OVERWRITE DIRECTORY 'hdfs://nn/t' USING parquet SELECT 1 AS a",
        "CREATE TEMPORARY VIEW v USING parquet OPTIONS (path 'hdfs://nn/t')",
    ] {
        let ran = block_on(async { s.sql(sql).await?.collect().await });
        let error = ran.map(|_| ()).unwrap_err().to_string();
        assert!(error.contains(REFUSED), "{sql}: {error}");
    }
}
