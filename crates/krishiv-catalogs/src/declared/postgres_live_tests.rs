// SPDX-License-Identifier: Apache-2.0
//! Declared `postgres` catalogs that read a running PostgreSQL server over TLS, with a fake platform.
//! `tests/scripts/postgres-catalog-live.sh` starts the server, fills it and runs these tests:
//! `KRISHIV_TEST_POSTGRES_TLS_PORT` is its port on `localhost`, `SSL_CERT_FILE` the authority of its certificate.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_session::events::{EngineEvent, EventSink};
use krishiv_session::{EngineRuntime, ExplainMode, Session};
use serde_json::{Value, json};

use super::postgres_tests::{
    Database, PASSWORD, TOKEN, catalogs, ends, granted, identifiers, platform, refusal, run,
    session,
};
use crate::http_test_server::Server;

/// The live database, changed by `change`.
fn database(change: impl Fn(&mut Database)) -> Database {
    let port = std::env::var("KRISHIV_TEST_POSTGRES_TLS_PORT").unwrap();
    let mut database = Database::at("localhost", port.parse().unwrap());
    change(&mut database);
    database
}

fn live(change: impl Fn(&mut Database)) -> Server {
    let database = database(change);
    platform(move |r| granted(r, &database))
}

fn failed(server: &Server, sql: &str) -> KrishivError {
    let error = run(&session(server, "alice", |setup| setup), sql).unwrap_err();
    let text = format!("{error} {error:?}");
    for hidden in [PASSWORD, "krishiv_ro", "localhost", "127.0.0.1"] {
        assert!(!text.contains(hidden), "{text}");
    }
    error
}

fn shown(s: &Session, sql: &str) -> String {
    run(s, sql)
        .unwrap()
        .iter()
        .map(|batch| format!("{:?}", batch.columns()))
        .collect()
}

#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn a_table_is_read_under_its_name_with_one_grant_a_session() {
    let server = live(|_| {});
    let s = session(&server, "alice", |setup| setup);
    assert_eq!(
        shown(
            &s,
            "SELECT id, `Full Name`, total FROM crm.public.`Orders 2` ORDER BY id"
        ),
        shown(
            &s,
            "SELECT * FROM VALUES (1, 'Asha', CAST(10.50 AS DECIMAL(10, 2))), (2, NULL, NULL) t(a, b, c)"
        )
    );
    assert_eq!(
        shown(&s, "SELECT count(*) FROM crm.public.numbers WHERE i > 10"),
        shown(&s, "SELECT 199990L")
    );
    assert_eq!(
        shown(
            &s,
            "SELECT a.id FROM crm.public.`Orders 2` a JOIN crm.public.`Orders 2` b USING (id) ORDER BY 1"
        ),
        shown(&s, "SELECT * FROM VALUES (1), (2) t(a)")
    );
    let (mut asked, _) = identifiers(&server);
    let told = ends(&server, asked.len());
    assert!(
        told.iter().all(|end| *end == json!({"outcome": "done"})),
        "{told:?}"
    );
    let (_, mut ended) = identifiers(&server);
    asked.sort();
    ended.sort();
    assert_eq!(asked, ended);
}

/// A kept result would show one person's rows, or old rows, without asking the platform.
#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn a_repeated_statement_asks_the_platform_again() {
    let server = live(|_| {});
    let s = session(&server, "alice", |setup| setup);
    s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
    let sql = "SELECT count(*) FROM crm.public.numbers";
    let first = shown(&s, sql);
    let (asked, _) = identifiers(&server);
    assert_eq!(shown(&s, sql), first);
    assert_eq!(identifiers(&server).0.len(), 2 * asked.len());
}

#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn a_wrong_password_and_a_refused_person_are_told_apart() {
    let server = live(|database| database.password = "wrong-password".to_owned());
    let e = failed(&server, "SELECT * FROM crm.public.numbers");
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    assert!(
        e.to_string()
            .contains("refused the connection's user or password (SQLSTATE 28P01)"),
        "{e}"
    );
    assert_eq!(
        ends(&server, 1),
        [json!({"outcome": "failed", "reason": "auth_failed", "sqlstate": "28P01"})]
    );

    let server = platform(|_| refusal(403, "permission_denied"));
    let e = failed(&server, "SELECT * FROM crm.public.numbers");
    assert_eq!(e.error_class(), ErrorClass::KrishivInsufficientPermissions);
}

#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn a_read_that_the_database_ends_is_an_error_and_not_a_short_result() {
    // Its session is terminated after some rows.
    let server = live(|_| {});
    let e = failed(&server, "SELECT sum(i) FROM crm.public.dies");
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
    let told = ends(&server, 2);
    assert!(
        told.iter()
            .any(|end| end["outcome"] == "failed" && end["reason"] == "server_error"),
        "{told:?}"
    );
}

#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn the_limits_of_the_platform_hold() {
    let server = live(|database| database.max_rows = 100);
    let e = failed(&server, "SELECT sum(i) FROM crm.public.numbers");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLimitExceeded,
        "{e}"
    );

    let server = live(|database| database.timeout = 1);
    let start = Instant::now();
    let e = failed(&server, "SELECT * FROM crm.public.slow");
    assert!(e.to_string().contains("time limit"), "{e}");
    assert!(start.elapsed() < Duration::from_secs(20));

    let server = live(|database| database.expires = 2);
    let start = Instant::now();
    let e = failed(&server, "SELECT * FROM crm.public.slow");
    assert!(e.to_string().contains("is over"), "{e}");
    assert!(start.elapsed() < Duration::from_secs(20));
}

/// The first session describes `numbers.i` as an integer, the second finds a `real`: its bits are no integer.
/// `spans.span` was an `interval[]` and is a `text` that looks like an array.
/// `duration.duration` is gone: the server takes the name for the whole row of the table `duration`.
#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn a_column_that_changes_its_type_before_the_scan_is_an_error() {
    for sql in [
        "SELECT i FROM crm.public.numbers",
        "SELECT span FROM crm.public.spans",
        "SELECT duration FROM crm.public.duration",
    ] {
        refused_after_a_change(sql);
    }
    let same = live(|_| {});
    let s = session(&same, "alice", |setup| setup);
    let rows = shown(&s, "SELECT span FROM crm.public.spans");
    assert!(
        rows.contains("1 day") && rows.contains("02:00:00"),
        "{rows}"
    );
}

fn refused_after_a_change(sql: &str) {
    let (before, after) = (
        database(|_| {}),
        database(|database| database.name = "crm_later".to_owned()),
    );
    let calls = AtomicUsize::new(0);
    let server = platform(move |r| match calls.fetch_add(1, Ordering::SeqCst) {
        0 => granted(r, &before),
        _ => granted(r, &after),
    });
    let e = failed(&server, sql);
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
    assert!(e.to_string().contains("columns changed"), "{e}");
    let told = ends(&server, 2);
    assert!(
        told.iter().all(|end| *end == json!({"outcome": "done"})),
        "{told:?}"
    );
}

/// The role of the server could own the tables: the engine itself must refuse, and say that it does.
#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn a_statement_that_writes_is_refused() {
    let server = live(|_| {});
    let s = session(&server, "alice", |setup| setup);
    let rows = "SELECT count(*), sum(i) FROM crm.public.numbers";
    let before = shown(&s, rows);
    let mut others = Vec::new();
    for sql in [
        "INSERT INTO crm.public.numbers VALUES (1)",
        "INSERT OVERWRITE crm.public.numbers VALUES (1)",
        "DELETE FROM crm.public.numbers",
        "UPDATE crm.public.numbers SET i = 0",
        "TRUNCATE TABLE crm.public.numbers",
        "ALTER TABLE crm.public.numbers ADD COLUMN x INT",
        "DROP TABLE crm.public.numbers",
        "CREATE TABLE crm.public.made (a INT)",
        "CREATE TABLE crm.public.made AS SELECT 1 AS a",
    ] {
        let e = run(&s, sql).unwrap_err();
        if !matches!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature | ErrorClass::UnsupportedFeatureTableOperation
        ) {
            others.push(format!("{sql}: {e}"));
        }
    }
    assert!(others.is_empty(), "{others:#?}");
    assert_eq!(shown(&s, rows), before);
    assert!(!shown(&s, "SHOW TABLES IN crm.public").contains("made"));
}

#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn time_travel_is_refused() {
    let server = live(|_| {});
    let e = failed(&server, "SELECT * FROM crm.public.numbers VERSION AS OF 1");
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTimeTravel,
        "{e}"
    );
}

#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn the_role_may_not_read_a_table_it_has_no_right_to() {
    let server = live(|_| {});
    let e = failed(&server, "SELECT * FROM crm.public.private");
    assert!(e.to_string().contains("SQLSTATE 42501"), "{e}");
}

#[derive(Clone, Default)]
struct Buf(Arc<Mutex<Vec<u8>>>);

impl Write for Buf {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct Collect(Mutex<Vec<Value>>);

impl EventSink for Collect {
    fn name(&self) -> &str {
        "collect"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        let mut all = self.0.lock().unwrap();
        for event in batch {
            if let EngineEvent::Query(query) = &**event {
                all.push(query.to_json());
            }
        }
    }
}

/// Needs a process of its own (nextest): it installs the global log subscriber.
#[test]
#[ignore = "needs tests/scripts/postgres-catalog-live.sh"]
fn the_password_is_in_no_plan_log_event_or_history() {
    let logs = Buf::default();
    let writer = logs.clone();
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    )
    .unwrap();
    let sink = Arc::new(Collect::default());
    let server = live(|_| {});
    let runtime = EngineRuntime::builder()
        .catalogs(catalogs(&server))
        .event_sink(Arc::clone(&sink) as Arc<dyn EventSink>)
        .build()
        .unwrap();
    let s = Session::builder()
        .runtime(runtime)
        .principal(Principal::new("alice", PrincipalKind::User))
        .build()
        .unwrap();

    let mut seen: Vec<(&str, String)> = Vec::new();
    let query = "SELECT count(*) FROM crm.public.numbers WHERE i > 10";
    seen.push(("the rows", shown(&s, query)));
    let df = block_on(s.sql(query)).unwrap();
    for mode in [ExplainMode::Extended, ExplainMode::Formatted] {
        seen.push(("the plan", block_on(df.explain(mode)).unwrap()));
    }
    seen.push(("EXPLAIN", shown(&s, &format!("EXPLAIN EXTENDED {query}"))));
    let e = run(&s, "SELECT * FROM crm.public.private").unwrap_err();
    seen.push(("the error", format!("{e} {e:?}")));
    for table in ["queries", "query_history", "catalogs"] {
        seen.push((
            "a system table",
            shown(&s, &format!("SELECT * FROM system.{table}")),
        ));
    }
    seen.push(("the settings", shown(&s, "SET -v")));
    let until = Instant::now() + Duration::from_secs(20);
    while sink.0.lock().unwrap().len() < 4 {
        assert!(Instant::now() < until, "no events");
        std::thread::sleep(Duration::from_millis(10));
    }
    seen.extend(
        sink.0
            .lock()
            .unwrap()
            .iter()
            .map(|e| ("an event", e.to_string())),
    );
    let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(
        text.contains("query finished"),
        "no log record was captured"
    );
    seen.extend(text.lines().map(|line| ("a log record", line.to_owned())));

    for (place, text) in &seen {
        for hidden in [PASSWORD, "krishiv_ro", TOKEN] {
            assert!(
                !text.contains(hidden),
                "{hidden} is in {place}: {}",
                text.chars().take(400).collect::<String>()
            );
        }
    }
}
