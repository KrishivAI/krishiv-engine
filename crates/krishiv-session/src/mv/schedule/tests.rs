// SPDX-License-Identifier: Apache-2.0
//! `REFRESH EVERY`: when a view is due, who refreshes it, and what stops it.

use std::sync::Mutex;
use std::time::Instant;

use krishiv_common::error::ErrorClass;

use super::*;
use crate::mv::create::tests::World;
use crate::store::CreateMode;

const HOUR_US: i64 = 3_600_000_000;

/// A server that allows short intervals.
fn world() -> World {
    World::with(&[("krishiv.ivm.minRefreshInterval", "50ms")])
}

/// Sessions as a server without authentication opens them; the principals asked for go to `seen`.
fn sessions(w: &World, seen: &Arc<Mutex<Vec<Principal>>>) -> Arc<OwnerSessions> {
    let (base, seen) = (w.session.clone(), Arc::clone(seen));
    Arc::new(move |principal: Principal| {
        seen.lock().unwrap().push(principal.clone());
        let policy = Arc::clone(&base.state.policy);
        Ok(base.new_session_as(principal, policy))
    })
}

fn start(w: &World) -> ViewSchedule {
    w.session
        .start_view_schedule(sessions(w, &Arc::default()))
        .unwrap()
}

/// The number of refreshes the schedule made of `view`.
fn scheduled(w: &World, view: &str) -> usize {
    let name = w.session.mv_name(&[view.to_owned()]);
    let history = w.session.runtime().mvs.store.history(&name).unwrap();
    history
        .iter()
        .filter(|r| r.trigger == RefreshTrigger::Schedule)
        .count()
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn stop(schedule: ViewSchedule) {
    futures::executor::block_on(schedule.stop());
}

#[test]
fn a_view_follows_its_sources_until_the_schedule_stops() {
    let w = world();
    let seen = Arc::default();
    let schedule = w.session.start_view_schedule(sessions(&w, &seen)).unwrap();
    // The query's names are those of the namespace the view was created in, not of a new session's.
    w.ok("CREATE DATABASE other");
    w.ok("USE other");
    w.ok("CREATE TABLE near (a INT) USING delta");
    w.ok("CREATE MATERIALIZED VIEW v REFRESH EVERY '100 milliseconds' AS SELECT a FROM near");
    assert_eq!(w.ok("SELECT * FROM v"), 0);
    w.ok("INSERT INTO near VALUES (1), (2)");
    wait_until("the schedule refreshes the view", || {
        w.ok("SELECT * FROM v") == 2
    });

    let principal = seen.lock().unwrap().first().cloned().unwrap();
    assert_eq!(principal.name, w.session.state.principal.name);
    assert_eq!(principal.definer_for.as_deref(), Some("scheduler"));

    stop(schedule);
    let made = scheduled(&w, "v");
    assert!(made > 0);
    w.ok("INSERT INTO near VALUES (3)");
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(scheduled(&w, "v"), made);
    assert_eq!(w.ok("SELECT * FROM v"), 2);
    // Nothing would refresh a new one now.
    assert_eq!(
        w.class("CREATE MATERIALIZED VIEW u REFRESH EVERY '1 hour' AS SELECT a FROM near"),
        ErrorClass::KrishivUnsupportedFeature
    );
}

#[test]
fn a_new_schedule_takes_the_cadence_from_the_history() {
    let w = world();
    let first = start(&w);
    w.ok("CREATE MATERIALIZED VIEW slow REFRESH EVERY '1 hour' AS SELECT a FROM src");
    stop(first);
    let second = start(&w);
    // `fast` shows that the new schedule has looked at the views.
    w.ok("CREATE MATERIALIZED VIEW fast REFRESH EVERY '100 milliseconds' AS SELECT a FROM src");
    wait_until("the other view is refreshed", || scheduled(&w, "fast") > 1);
    assert_eq!(scheduled(&w, "slow"), 0);
    stop(second);
}

#[test]
fn a_view_that_fails_holds_up_no_other() {
    let w = world();
    let schedule = start(&w);
    let every = "REFRESH EVERY '100 milliseconds'";
    w.ok("CREATE TABLE gone (a INT) USING delta");
    w.ok(&format!(
        "CREATE MATERIALIZED VIEW broken {every} AS SELECT a FROM gone"
    ));
    w.ok(&format!(
        "CREATE MATERIALIZED VIEW good {every} AS SELECT a FROM src"
    ));
    w.ok("DROP TABLE gone");
    w.ok("INSERT INTO src VALUES (3, 'z')");
    wait_until("the healthy view is refreshed", || {
        w.ok("SELECT * FROM good") == 3
    });
    let made = scheduled(&w, "good");
    wait_until("and goes on", || scheduled(&w, "good") > made + 1);
    stop(schedule);
}

#[test]
fn a_view_whose_table_was_dropped_is_left_alone() {
    let w = world();
    let schedule = start(&w);
    w.ok("CREATE MATERIALIZED VIEW v REFRESH EVERY '1 hour' AS SELECT a FROM src");
    stop(schedule);
    let name = w.session.mv_name(&["v".to_owned()]);
    let store = &w.session.runtime().mvs.store;
    let entry = store.get(&name).unwrap().unwrap().entry;
    let refresh = |entry| {
        let sessions = sessions(&w, &Arc::default());
        futures::executor::block_on(refresh(&*sessions, entry)).unwrap();
    };
    refresh(entry.clone());
    assert_eq!(scheduled(&w, "v"), 1);

    // A restart forgets the table's name and keeps its files: such a view goes on.
    let catalog = &w.session.state.catalog.store;
    let table = catalog.table("default", "v").unwrap();
    catalog.drop_table_entry(&table);
    refresh(entry.clone());
    assert_eq!(scheduled(&w, "v"), 2);
    assert!(
        catalog
            .create_table((*table).clone(), CreateMode::ErrorIfExists)
            .unwrap()
    );

    // The schedule may have read the record just before the drop removed it: nothing of the view comes back.
    w.ok("DROP TABLE v");
    assert!(store.get(&name).unwrap().is_none());
    w.ok("INSERT INTO src VALUES (3, 'z')");
    refresh(entry);
    assert!(!w.dir.path().join("wh").join("v").exists());
    assert!(store.get(&name).unwrap().is_none());
    assert_eq!(scheduled(&w, "v"), 0);
}

#[test]
fn a_schedule_waits_while_another_server_runs_one() {
    let w = world();
    let store = &w.session.runtime().mvs.store;
    let lease = |length| store.lease_schedule("another", now_us(), length).unwrap();
    assert!(lease(HOUR_US));
    let schedule = start(&w);
    w.ok("CREATE MATERIALIZED VIEW v REFRESH EVERY '100 milliseconds' AS SELECT a FROM src");
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(scheduled(&w, "v"), 0);
    assert!(lease(0));
    wait_until("the schedule takes over", || scheduled(&w, "v") > 0);
    assert!(!lease(HOUR_US));
    stop(schedule);
    assert!(lease(HOUR_US));
}

#[test]
fn an_engine_has_one_schedule() {
    let w = world();
    let schedule = start(&w);
    let e = w
        .session
        .start_view_schedule(sessions(&w, &Arc::default()))
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    stop(schedule);
    stop(start(&w));
}

#[test]
fn an_interval_below_the_servers_minimum_is_refused() {
    let w = World::new();
    let schedule = start(&w);
    let e = w.err("CREATE MATERIALIZED VIEW v REFRESH EVERY '59 seconds' AS SELECT a FROM src");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivMvRefreshIntervalTooShort
    );
    w.assert_absent("v");
    w.ok("CREATE MATERIALIZED VIEW v REFRESH EVERY '1 minute' AS SELECT a FROM src");
    assert_eq!(
        w.definition("v").unwrap().every.as_deref(),
        Some("1 minute")
    );
    stop(schedule);
}

#[test]
fn the_next_refresh_is_one_interval_after_the_last() {
    let due = |last, text: &str, minimum| {
        let (interval, _) = parse_string(text).unwrap();
        next_due(last, interval, Duration::from_secs(minimum))
    };
    assert_eq!(due(5, "2 hours", 60), 2 * HOUR_US + 5);
    assert_eq!(due(0, "1 day 1 hour", 60), 25 * HOUR_US);
    // The minimum holds for a view created under a lower one.
    assert_eq!(due(7, "1 second", 60), 60_000_007);
    // 1970-01-31 and one month: the last day of February.
    assert_eq!(due(30 * DAY_US, "1 month", 60), 58 * DAY_US);
    assert_eq!(due(i64::MAX - 1, "1 day", 60), i64::MAX);
}
