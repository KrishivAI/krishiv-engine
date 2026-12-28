// SPDX-License-Identifier: Apache-2.0
//! `system.usage` end to end (release 0.4 B3): the sum over `is_latest` rows, whose rows it shows and what it never
//! holds.
#![cfg(test)]

use std::sync::Arc;

use futures::StreamExt as _;
use futures::executor::block_on;
use krishiv_session::events::{EngineEvent, EventSink};
use krishiv_session::{EngineRuntime, Principal, PrincipalKind, Session};

use crate::query_history::{run, session_of, strings, wait_for};

#[test]
fn the_latest_rows_add_up_to_what_the_statements_used() {
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ana");
    for _ in 0..3 {
        run(&s, "SELECT sum(id) FROM range(1000)").unwrap();
    }
    run(&s, "SELECT * FROM no_such_table").unwrap_err();
    // The history keeps a statement's tokens with spaces between them, so a system table reads `system . name`.
    wait_for(
        &s,
        "SELECT query_id FROM system.query_history WHERE statement_text NOT LIKE '%system . %'",
        |rows| rows.len() == 4,
    );
    // Both tables take a statement's rows from one event, so they agree on every statement in both.
    let rows = strings(
        &s,
        "SELECT concat_ws('|', CAST(count(*) AS STRING), CAST(count(DISTINCT u.query_id) AS STRING), \
         CAST(sum(u.wall_ns) <=> sum(h.wall_ns) AS STRING), CAST(sum(u.cpu_ns) <=> sum(h.cpu_ns) AS STRING), \
         CAST(sum(u.wall_ns) > 0 AS STRING)) \
         FROM system.usage u JOIN system.query_history h ON u.query_id = h.query_id \
         WHERE u.is_latest AND h.statement_text NOT LIKE '%system . %'",
    );
    assert_eq!(rows, ["4|4|true|true|true"]);
    assert_eq!(
        strings(
            &s,
            "SELECT DISTINCT concat_ws('|', record_kind, fidelity, principal, \
             CAST(window_end >= window_start AS STRING)) FROM system.usage"
        ),
        ["final|exact|ana|true"]
    );
}

#[test]
fn a_principal_sees_its_own_usage_and_a_monitor_all_of_it() {
    let rt = EngineRuntime::builder().build().unwrap();
    let ana = session_of(&rt, "ana");
    let bob = session_of(&rt, "bob");
    let admin = session_of(&rt, "admin");
    run(&ana, "SELECT 1").unwrap();
    run(&bob, "SELECT 1").unwrap();
    wait_for(
        &admin,
        "SELECT DISTINCT principal FROM system.usage WHERE principal <> 'admin'",
        |rows| rows.len() == 2,
    );
    for (s, me) in [(&ana, "ana"), (&bob, "bob")] {
        assert_eq!(
            strings(s, "SELECT DISTINCT principal FROM system.usage"),
            [me]
        );
    }
}

/// Both tables name the service and the agent that ran a statement for a user, as `system.queries` does.
#[test]
fn a_statement_run_for_a_user_names_the_service_and_the_agent() {
    let rt = EngineRuntime::builder().build().unwrap();
    let via = Session::builder()
        .runtime(Arc::clone(&rt))
        .principal(
            Principal::new("ana", PrincipalKind::User)
                .with_delegator("gateway")
                .with_actor("agent-7"),
        )
        .build()
        .unwrap();
    let own = session_of(&rt, "ana");
    let admin = session_of(&rt, "admin");
    run(&via, "SELECT 1").unwrap();
    run(&own, "SELECT 1").unwrap();
    for table in ["system.query_history", "system.usage"] {
        let rows = wait_for(
            &admin,
            &format!(
                "SELECT concat_ws('|', coalesce(delegated_by, '-'), coalesce(actor, '-')) FROM {table} \
                 WHERE principal = 'ana' ORDER BY actor NULLS LAST"
            ),
            |rows| rows.len() == 2,
        );
        assert_eq!(rows, ["gateway|agent-7", "-|-"], "{table}");
    }
}

struct Ignore;

impl EventSink for Ignore {
    fn name(&self) -> &'static str {
        "ignore"
    }

    fn deliver(&self, _: &[Arc<EngineEvent>]) {}
}

/// Samples are taken only with an event sink configured; the table then has them too.
#[test]
fn a_running_statement_has_a_progress_row_until_its_final_one_is_the_latest() {
    let rt = EngineRuntime::builder()
        .event_sink(Arc::new(Ignore))
        .config("krishiv.events.progressInterval", "1s")
        .build()
        .unwrap();
    let ana = session_of(&rt, "ana");
    let admin = session_of(&rt, "admin");
    let df = block_on(ana.sql("SELECT id FROM range(0, 10000000)")).unwrap();
    let mut stream = block_on(df.execute_stream()).unwrap();
    // One batch read, the rest held back: the statement stays running.
    block_on(stream.next()).unwrap().unwrap();
    let latest = "SELECT concat_ws('|', record_kind, fidelity) FROM system.usage \
                  WHERE principal = 'ana' AND is_latest";
    wait_for(&admin, latest, |rows| rows == ["progress|sampled"]);
    drop(stream);
    wait_for(&admin, latest, |rows| rows == ["final|exact"]);
    assert_eq!(
        strings(
            &admin,
            "SELECT DISTINCT record_kind FROM system.usage WHERE principal = 'ana' ORDER BY 1"
        ),
        ["final", "progress"]
    );
}

#[test]
fn a_literal_never_reaches_a_usage_row() {
    const MARKER: &str = "hunter2marker";
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ana");
    run(&s, &format!("SELECT '{MARKER}' AS shown")).unwrap();
    run(&s, &format!("SELECT CAST('{MARKER}' AS INT) AS bad")).unwrap_err();
    let rows = wait_for(&s, "SELECT to_json(struct(*)) FROM system.usage", |rows| {
        rows.len() >= 2
    });
    assert!(rows.iter().all(|r| !r.contains(MARKER)), "{rows:?}");
}
