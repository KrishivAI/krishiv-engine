// SPDX-License-Identifier: Apache-2.0
//! The same rows both ways: tables read with Krishiv's own planning and with the plan of a real Iceberg REST server
//! (the Java `CatalogHandlers` behind Apache's REST fixture). Runs only when `KRISHIV_ICEBERG_REST_PLAN_URL` names
//! one; `tests/scripts/iceberg_rest_plan.sh` starts it. The server offers the planning endpoints but never asks for
//! them, so a proxy in this process adds `scan-planning-mode = server` to its `loadTable` answers.

use std::io::{Read, Write};
use std::net::TcpStream;

use futures::executor::block_on;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::super::super::read_tests::{pairs, rows, session_with};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

/// Sends `request` to `host` and returns the status and the body. HTTP/1.0, so the answer is never chunked.
fn forward(host: &str, request: &Seen) -> (u16, String) {
    let mut s = TcpStream::connect(host).unwrap();
    write!(
        s,
        "{} {} HTTP/1.0\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        request.method,
        request.target,
        request.body.len(),
        request.body
    )
    .unwrap();
    let mut answer = String::new();
    s.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

/// The server at `uri`, asking for planned scans of every table.
fn planning(uri: &str) -> Server {
    let host = uri
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_owned();
    serve(move |r| {
        let (status, body) = forward(&host, r);
        let path = r.target.split('?').next().unwrap_or_default();
        let loads = r.method == "GET"
            && path
                .split_once("/tables/")
                .is_some_and(|(_, table)| !table.contains('/'));
        if !loads || status != 200 {
            return Reply::Json(status, body);
        }
        let mut answer: Value = serde_json::from_str(&body).unwrap();
        answer["config"]["scan-planning-mode"] = json!("server");
        Reply::Json(status, answer.to_string())
    })
}

fn session(uri: &str, write: bool) -> Session {
    session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", uri),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            (
                "krishiv.catalog.lake.option.write",
                if write { "true" } else { "false" },
            ),
        ],
        &[],
    )
}

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Position deletes (format 2) and deletion vectors (format 3), files of two partition specs and of two schemas.
/// The filters go to the server, whose plan must keep every row they keep.
/// Equality deletes are not here: no SQL of Krishiv or Spark writes them.
#[test]
fn a_real_server_plans_the_rows_krishiv_plans() {
    let Ok(uri) = std::env::var("KRISHIV_ICEBERG_REST_PLAN_URL") else {
        return;
    };
    let own = session(&uri, true);
    let server = planning(&uri);
    let planned = session(&server.base, false);
    run(&own, "CREATE SCHEMA lake.planned");
    for version in [2, 3] {
        let t = format!("lake.planned.v{version}");
        run(
            &own,
            &format!(
                "CREATE TABLE {t} (id BIGINT, name STRING) TBLPROPERTIES (\
                 'format-version' = '{version}', 'write.delete.mode' = 'merge-on-read')"
            ),
        );
        for sql in [
            "INSERT INTO {t} VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            "DELETE FROM {t} WHERE id = 2",
            "ALTER TABLE {t} ADD PARTITION FIELD bucket(4, id)",
            "ALTER TABLE {t} RENAME COLUMN name TO label",
            "INSERT INTO {t} VALUES (4, 'd'), (5, 'e'), (6, 'f')",
            "DELETE FROM {t} WHERE id = 5",
        ] {
            run(&own, &sql.replace("{t}", &t));
        }
        for (sql, expected) in [
            (
                format!("SELECT id, label FROM {t}"),
                pairs(&[(1, "a"), (3, "c"), (4, "d"), (6, "f")]),
            ),
            (
                format!("SELECT id, label FROM {t} WHERE id > 3 AND label <> 'd'"),
                pairs(&[(6, "f")]),
            ),
            (
                format!("SELECT id, label FROM {t} WHERE id IN (1, 4, 5) OR label LIKE 'f%'"),
                pairs(&[(1, "a"), (4, "d"), (6, "f")]),
            ),
            (
                format!("SELECT id, label FROM {t} WHERE NOT (id < 4 OR label IS NULL)"),
                pairs(&[(4, "d"), (6, "f")]),
            ),
            (
                format!("SELECT id, label FROM {t} WHERE id NOT IN (1, 3) AND length(label) = 1"),
                pairs(&[(4, "d"), (6, "f")]),
            ),
            (
                format!("SELECT count(*), max(label) FROM {t}"),
                pairs(&[(4, "f")]),
            ),
        ] {
            assert_eq!(rows(&own, &sql), expected, "own planning: {sql}");
            let before = plans(&server, version);
            assert_eq!(rows(&planned, &sql), expected, "the server's plan: {sql}");
            assert!(plans(&server, version) > before, "no plan asked for: {sql}");
        }
    }
}

/// How many plans of table `v{version}` were asked for.
fn plans(server: &Server, version: i32) -> usize {
    let tail = format!("/tables/v{version}/plan");
    server
        .seen()
        .iter()
        .filter(|r| r.method == "POST" && r.target.ends_with(&tail))
        .count()
}
