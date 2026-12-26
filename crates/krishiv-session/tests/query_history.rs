// SPDX-License-Identifier: Apache-2.0
//! `system.query_history` end to end (release 0.4 B3): one row per ended statement, whose rows it shows and what it
//! never holds. The rows come from the event bus, on another thread, so every test waits for the row it expects.
#![cfg(test)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{Array, Int32Array, RecordBatch};
use futures::StreamExt;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::{
    AccessDecision, AccessPolicy, EngineRuntime, Principal, PrincipalKind, Privilege, Securable,
    Session,
};

/// The first column of `sql`, as strings (the query casts to STRING itself).
pub(crate) fn strings(s: &Session, sql: &str) -> Vec<String> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for batch in &batches {
        let c = batch.column(0);
        if let Some(v) = c.as_string_view_opt() {
            out.extend((0..v.len()).map(|i| v.value(i).to_owned()));
        } else {
            let v = c.as_string::<i32>();
            out.extend((0..v.len()).map(|i| v.value(i).to_owned()));
        }
    }
    out
}

/// The rows of `sql` once `done` holds for them.
pub(crate) fn wait_for(s: &Session, sql: &str, done: impl Fn(&[String]) -> bool) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let rows = strings(s, sql);
        if done(&rows) {
            return rows;
        }
        assert!(Instant::now() < deadline, "{sql}: still {rows:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

pub(crate) fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(drop)
}

/// Lets a principal see every row of the system tables only when it is named `admin`, and nobody read `secret_t`.
struct Policy;

impl AccessPolicy for Policy {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let refused = match privilege {
            Privilege::Monitor => principal.name != "admin",
            _ => format!("{securable:?}").contains("secret_t"),
        };
        let decision = if refused {
            AccessDecision::Deny {
                reason: "refused".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

pub(crate) fn session_of(rt: &Arc<EngineRuntime>, name: &str) -> Session {
    Session::builder()
        .runtime(Arc::clone(rt))
        .principal(Principal::new(name, PrincipalKind::User))
        .access_policy(Arc::new(Policy))
        .build()
        .unwrap()
}

#[test]
fn every_class_of_statement_gets_one_row_with_its_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ana");
    let out = dir.path().join("w").to_str().unwrap().replace('\\', "/");
    run(&s, "SELECT 'read'").unwrap();
    run(
        &s,
        &format!("INSERT OVERWRITE DIRECTORY '{out}' USING parquet SELECT id FROM range(3)"),
    )
    .unwrap();
    // A global temporary view is DDL; a session's own temporary view is a SESSION statement.
    run(&s, "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
    run(&s, "SET spark.sql.shuffle.partitions=3").unwrap();
    run(&s, "SELECT * FROM no_such_table").unwrap_err();

    let rows = wait_for(
        &s,
        "SELECT concat_ws('|', coalesce(statement_class, '-'), outcome, coalesce(error_class, '-')) \
         FROM system.query_history WHERE statement_text NOT LIKE '%query_history%' ORDER BY submitted_at",
        |rows| rows.len() >= 5,
    );
    assert_eq!(rows.len(), 5, "{rows:?}");
    for expected in [
        "READ|finished|-",
        "WRITE|finished|-",
        "DDL|finished|-",
        "SESSION|finished|-",
    ] {
        assert_eq!(
            rows.iter().filter(|r| *r == expected).count(),
            1,
            "{expected}: {rows:?}"
        );
    }
    assert!(
        rows.iter()
            .any(|r| r.ends_with("|failed|TABLE_OR_VIEW_NOT_FOUND")),
        "{rows:?}"
    );
}

#[test]
fn a_refused_and_a_cancelled_statement_have_their_own_outcomes() {
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ana");
    // A registered table: a temporary view would be read with the rights on what it reads, not on its own name.
    let secret =
        RecordBatch::try_from_iter([("a", Arc::new(Int32Array::from(vec![1])) as Arc<dyn Array>)])
            .unwrap();
    s.register_batches("secret_t", secret.schema(), vec![secret])
        .unwrap();
    run(&s, "SELECT a FROM secret_t").unwrap_err();
    let refused = wait_for(
        &s,
        "SELECT concat_ws('|', outcome, error_class) FROM system.query_history WHERE statement_text LIKE '%secret_t'",
        |rows| !rows.is_empty(),
    );
    assert_eq!(refused, ["denied|KRISHIV_INSUFFICIENT_PERMISSIONS"]);

    block_on(async {
        let df = s.sql("SELECT id FROM range(100000000)").await.unwrap();
        let mut rows = df.execute_stream().await.unwrap();
        rows.next().await.unwrap().unwrap();
        s.interrupt_all();
        while let Some(Ok(_)) = rows.next().await {}
    });
    let cancelled = wait_for(
        &s,
        "SELECT concat_ws('|', outcome, cancel_reason) FROM system.query_history WHERE outcome = 'cancelled'",
        |rows| !rows.is_empty(),
    );
    assert_eq!(cancelled, ["cancelled|user"]);
}

#[test]
fn a_principal_sees_its_own_rows_and_a_monitor_every_row() {
    let rt = EngineRuntime::builder().build().unwrap();
    let ana = session_of(&rt, "ana");
    let bob = session_of(&rt, "bob");
    let admin = session_of(&rt, "admin");
    run(&ana, "SELECT 1 AS of_ana").unwrap();
    run(&bob, "SELECT 1 AS of_bob").unwrap();
    // The administrator's view shows that both rows are there before the others are asked.
    wait_for(
        &admin,
        "SELECT DISTINCT principal FROM system.query_history WHERE statement_text LIKE '%AS of%'",
        |rows| rows.len() == 2,
    );
    for (s, me, other) in [(&ana, "ana", "bob"), (&bob, "bob", "ana")] {
        assert_eq!(
            strings(s, "SELECT DISTINCT principal FROM system.query_history"),
            [me]
        );
        for sql in [
            format!(
                "SELECT CAST(count(*) AS STRING) FROM system.query_history WHERE principal = '{other}'"
            ),
            format!(
                "SELECT CAST(count(*) AS STRING) FROM system.query_history a JOIN system.query_history b \
                 ON a.query_id = b.query_id WHERE b.statement_text LIKE '%AS of_{other}'"
            ),
        ] {
            assert_eq!(strings(s, &sql), ["0"], "{me}: {sql}");
        }
    }
}

#[test]
fn a_literal_never_reaches_a_row() {
    const MARKER: &str = "hunter2marker";
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ana");
    run(&s, &format!("SELECT '{MARKER}' AS shown")).unwrap();
    run(&s, &format!("SET krishiv_test.password={MARKER}")).unwrap();
    run(&s, &format!("SELECT CAST('{MARKER}' AS INT) AS bad")).unwrap_err();
    let rows = wait_for(
        &s,
        "SELECT to_json(struct(*)) FROM system.query_history",
        |rows| {
            rows.iter().any(|r| r.contains("AS shown"))
                && rows.iter().any(|r| r.contains("AS bad"))
                && rows.iter().any(|r| r.contains("SESSION"))
        },
    );
    assert!(rows.iter().all(|r| !r.contains(MARKER)), "{rows:?}");
}

#[test]
fn what_a_statement_reads_and_writes_is_null_until_the_engine_reports_it() {
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ana");
    run(&s, "SELECT 1 AS one").unwrap();
    let rows = wait_for(
        &s,
        "SELECT concat_ws('|', CAST(reads IS NULL AS STRING), CAST(writes IS NULL AS STRING), \
         CAST(ended_at >= submitted_at AS STRING), CAST(result_cache_hit AS STRING)) \
         FROM system.query_history WHERE statement_text LIKE '%AS one'",
        |rows| !rows.is_empty(),
    );
    assert_eq!(rows, ["true|true|true|false"]);
}
