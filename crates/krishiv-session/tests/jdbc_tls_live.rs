// SPDX-License-Identifier: Apache-2.0
//! `format("jdbc")` with `sslmode=verify-full`, against the TLS server that
//! `tests/scripts/postgres-catalog-live.sh` starts. The script runs each test in a process that trusts
//! (or does not trust) the authority of the server's certificate, through `SSL_CERT_FILE`.
#![cfg(test)]

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{EngineRuntime, Session};

fn session() -> Session {
    let runtime = EngineRuntime::builder()
        .config("krishiv.experimental.jdbc", "true")
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

fn url(sslmode: &str) -> String {
    let port = std::env::var("KRISHIV_TEST_POSTGRES_TLS_PORT").unwrap();
    format!("jdbc:postgresql://localhost:{port}/crm?user=postgres&password=postgres&{sslmode}")
}

fn write(s: &Session, url: &str, table: &str) -> Result<(), KrishivError> {
    block_on(async {
        s.sql("SELECT 41 AS i")
            .await?
            .write()
            .format("jdbc")
            .mode("overwrite")
            .option("url", url)
            .option("dbtable", table)
            .save("")
            .await
    })
}

/// How many rows `table` has.
fn read(s: &Session, url: &str, table: &str) -> Result<usize, KrishivError> {
    let frame = s
        .read()
        .format("jdbc")
        .option("url", url)
        .option("dbtable", table)
        .load(Vec::<String>::new());
    let batches = block_on(frame.collect())?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
}

#[test]
#[ignore = "needs the server of tests/scripts/postgres-catalog-live.sh"]
fn a_trusted_server_is_written_and_read() {
    let s = session();
    for (sslmode, table) in [
        ("sslmode=verify-full", "checked_full"),
        ("sslmode=verify-ca", "checked_ca"),
        ("ssl=true", "checked_ssl"),
    ] {
        write(&s, &url(sslmode), table).unwrap();
        assert_eq!(read(&s, &url(sslmode), table).unwrap(), 1, "{sslmode}");
    }
}

#[test]
#[ignore = "needs the server of tests/scripts/postgres-catalog-live.sh"]
fn an_untrusted_server_is_refused() {
    let s = session();
    let checked = url("sslmode=verify-full");
    for refused in [
        write(&s, &checked, "never_made"),
        read(&s, &checked, "numbers").map(drop),
    ] {
        let error = refused.unwrap_err();
        let tls = |cause: &KrishivError| {
            cause
                .to_string()
                .contains("TLS with the Postgres server failed")
        };
        assert!(error.causes().any(tls), "{error}");
    }
    // The server answers, and only the check refuses it.
    assert_eq!(read(&s, &url("sslmode=require"), "spans").unwrap(), 1);
}
