// SPDX-License-Identifier: Apache-2.0
//! `REFRESH EVERY`: when a view is due, who refreshes it, and what stops it.

use std::sync::Mutex;
use std::time::Instant;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::ErrorClass;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, PolicyVersion, Privilege, Securable, SparkProfile,
};

use super::*;
use crate::auth::Method;
use crate::mv::create::tests::World;
use crate::mv::refresh::internal;
use crate::mv::refresh::tests::block_on;
use crate::mv::store::{
    CheckRecord, MemoryMvStore, MvState, MvStore, RefreshRecord, RefreshTrigger, StoredMv,
};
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

/// When the newest refresh of `view` started.
fn newest(w: &World, view: &str) -> Option<i64> {
    let name = w.session.mv_name(&[view.to_owned()]);
    let history = w.session.runtime().mvs.store.history(&name).unwrap();
    history.last().map(|r| r.started_us)
}

fn entry(w: &World, view: &str) -> MvEntry {
    let name = w.session.mv_name(&[view.to_owned()]);
    let stored = w.session.runtime().mvs.store.get(&name).unwrap();
    stored.unwrap().entry
}

/// One scheduled refresh of `view`, chosen when its newest had started at `newest`.
fn refresh_once(w: &World, view: &str, newest: Option<i64>) -> Result<(), KrishivError> {
    let sessions = sessions(w, &Arc::default());
    block_on(refresh(&*sessions, entry(w, view), newest))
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
        let newest = newest(&w, "v");
        block_on(refresh(&*sessions, entry, newest)).unwrap();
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

#[test]
fn a_view_means_what_it_did_when_it_was_created() {
    let w = world();
    w.ok("SET spark.sql.ansi.doubleQuotedIdentifiers = true");
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT \"a\" AS value FROM src");
    w.ok("SET spark.sql.ansi.doubleQuotedIdentifiers = false");
    w.ok("INSERT INTO src VALUES (3, 'z')");
    w.ok("REFRESH MATERIALIZED VIEW v");
    assert_eq!(w.ok("SELECT * FROM v WHERE value = 3"), 1);
    // The sessions of a schedule have the settings of the server.
    w.ok("INSERT INTO src VALUES (4, 'z')");
    refresh_once(&w, "v", newest(&w, "v")).unwrap();
    assert_eq!(w.ok("SELECT * FROM v WHERE value IN (3, 4)"), 2);
    assert_eq!(
        w.session
            .conf()
            .get("spark.sql.ansi.doubleQuotedIdentifiers")
            .as_deref(),
        Some("false")
    );
}

#[test]
fn a_view_reads_the_tables_it_did_when_it_was_created() {
    let w = world();
    w.ok("CREATE DATABASE other");
    w.ok("CREATE TABLE other.src (a INT) USING delta");
    w.ok("INSERT INTO other.src VALUES (10)");
    w.ok("SET spark.sql.path.enabled = true");
    w.ok("SET PATH = spark_catalog.other, spark_catalog.default");
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    assert_eq!(w.ok("SELECT * FROM default.v WHERE a = 10"), 1);
    assert_eq!(w.ok("SELECT * FROM default.v"), 1);
    w.ok("SET PATH = spark_catalog.default, spark_catalog.other");
    w.ok("INSERT INTO other.src VALUES (11)");
    w.ok("REFRESH MATERIALIZED VIEW default.v");
    assert_eq!(w.ok("SELECT * FROM default.v WHERE a IN (10, 11)"), 2);
    assert_eq!(w.ok("SELECT * FROM default.v"), 2);
    // The sessions of a schedule have no path of their own.
    w.ok("INSERT INTO other.src VALUES (12)");
    refresh_once(&w, "v", newest(&w, "v")).unwrap();
    assert_eq!(w.ok("SELECT * FROM default.v WHERE a >= 10"), 3);
    assert_eq!(w.ok("SELECT * FROM default.v"), 3);
}

/// The analysis of a query does not read these; its evaluation does.
#[test]
fn a_view_keeps_the_evaluation_settings_it_was_created_under() {
    let w = world();
    w.ok("SET krishiv.sql.legacy.statisticalAggregate = true");
    // One row: `NaN` under the legacy setting, else `NULL`.
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a, stddev(a) AS d FROM src GROUP BY a");
    let old = w.session.meaning_settings();
    let rows = w.ok("SELECT * FROM v WHERE isnan(d)");
    assert!(rows > 0);
    w.ok("SET krishiv.sql.legacy.statisticalAggregate = false");
    w.ok("SET krishiv.io.text.secondOffsets = false");
    w.ok("SET krishiv.sql.binaryOutputStyle = HEX");
    w.ok("INSERT INTO src VALUES (3, 'z')");
    w.ok("REFRESH MATERIALIZED VIEW v");
    assert_eq!(w.ok("SELECT * FROM v WHERE isnan(d)"), rows + 1);
    assert_eq!(w.ok("SELECT * FROM v WHERE d IS NULL"), 0);

    assert_ne!(w.session.meaning_settings(), old);
    let other = w.session.with_meaning_settings(&old).unwrap();
    assert_eq!(other.meaning_settings(), old);
    assert_eq!(other.conf().get("krishiv.sql.binaryOutputStyle"), None);
}

/// The record of a view that an older version made has no setting that only the evaluation reads.
#[test]
fn a_view_of_an_older_version_is_evaluated_under_the_settings_of_the_session() {
    let w = world();
    let mut old = w.session.meaning_settings();
    let evaluation = [
        "krishiv.sql.legacy.statisticalAggregate",
        "krishiv.io.text.secondOffsets",
    ];
    for key in evaluation {
        assert!(old.remove(key).is_some());
    }
    w.ok("SET krishiv.sql.legacy.statisticalAggregate = true");
    w.ok("SET krishiv.sql.binaryOutputStyle = HEX");
    w.ok("SET spark.sql.caseSensitive = true");
    let other = w.session.with_meaning_settings(&old).unwrap();
    let get = |key| other.conf().get(key);
    assert_eq!(get(evaluation[0]).as_deref(), Some("true"));
    assert_eq!(get("krishiv.sql.binaryOutputStyle").as_deref(), Some("HEX"));
    // The others are those of the record, in which this one was not set.
    assert_eq!(old.get("spark.sql.caseSensitive"), None);
    assert_eq!(get("spark.sql.caseSensitive"), None);
}

/// Spark 3.5 casts without errors, which no setting of the session says.
#[test]
fn a_view_keeps_the_defaults_of_the_release_it_was_created_under() {
    let w = world();
    let old = w.session.new_session_with_profile(SparkProfile::V3_5);
    let text = "CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT CAST(b AS INT) AS n FROM src";
    crate::mv::refresh::tests::sql(&old, text).unwrap();
    w.ok("INSERT INTO src VALUES (3, 'z')");
    w.ok("REFRESH MATERIALIZED VIEW v");
    assert_eq!(w.ok("SELECT * FROM v WHERE n IS NULL"), 3);
}

/// Spark 3.5 and 4.0 read two adjacent literals as one text, later releases a quote: the grammar has no setting.
#[test]
fn a_view_keeps_the_grammar_of_the_release_it_was_created_under() {
    let w = world();
    let old = w.session.new_session_with_profile(SparkProfile::V3_5);
    let text = "CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT b, 'it''s' AS t FROM src";
    crate::mv::refresh::tests::sql(&old, text).unwrap();
    w.ok("INSERT INTO src VALUES (3, 'z')");
    w.ok("REFRESH MATERIALIZED VIEW v");
    assert_eq!(w.ok("SELECT * FROM v WHERE t = 'its'"), 3);

    let other = w.session.with_meaning_settings(&old.meaning_settings());
    let other = other.unwrap();
    assert_eq!(other.spark_profile(), SparkProfile::V3_5);
    assert_eq!(other.meaning_settings(), old.meaning_settings());
}

/// A view over a delegated catalog is read with the token of the request, whatever the settings.
#[test]
fn a_session_with_other_settings_keeps_the_request() {
    let w = world();
    let mut settings = w.session.meaning_settings();
    settings.insert("spark.sql.caseSensitive".to_owned(), "true".to_owned());
    let asks = |session: &Session| {
        let other = session.with_meaning_settings(&settings).unwrap();
        assert_eq!(other.meaning_settings(), settings);
        format!("{:?}", other.inbound())
    };
    w.session.set_inbound_credential(Method::Oidc, None);
    assert_eq!(asks(&w.session), format!("{:?}", w.session.inbound()));
    assert!(asks(&w.session).contains("Oidc"));
    let options = crate::QueryOptions {
        inbound_credential: Some((Method::Mtls, None)),
        ..crate::QueryOptions::default()
    };
    let request = w.session.with_options(options).unwrap();
    assert!(asks(&request).contains("Mtls"));
}

/// Allows everything but to manage the server, which `REFRESH MATERIALIZED VIEW` needs.
struct NoManage;

impl AccessPolicy for NoManage {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = match privilege {
            Privilege::Manage => AccessDecision::Deny {
                reason: "not theirs".to_owned(),
            },
            _ => AccessDecision::Allow,
        };
        std::future::ready(Ok(decision)).boxed()
    }
}

#[test]
fn an_owner_who_lost_the_right_to_refresh_does_not() {
    let w = world();
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    let base = w.session.clone();
    let owner = move |principal| Ok(base.new_session_as(principal, Arc::new(NoManage)));
    let refused = block_on(refresh(&owner, entry(&w, "v"), newest(&w, "v")));
    assert_eq!(refused.unwrap_err().sql_state(), Some("42501"));
    assert_eq!(scheduled(&w, "v"), 0);
}

#[test]
fn a_view_refreshed_since_it_was_chosen_is_not_refreshed_again() {
    let w = world();
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    let chosen = newest(&w, "v");
    w.ok("REFRESH MATERIALIZED VIEW v");
    refresh_once(&w, "v", chosen).unwrap();
    assert_eq!(scheduled(&w, "v"), 0);
    refresh_once(&w, "v", newest(&w, "v")).unwrap();
    assert_eq!(scheduled(&w, "v"), 1);
}

#[test]
fn a_view_that_was_never_filled_is_tried_again() {
    let w = world();
    w.ok("CREATE TABLE d (a INT) USING delta");
    w.ok("INSERT INTO d VALUES (0)");
    w.err("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT 1 / a AS x FROM d");
    w.ok("INSERT OVERWRITE d VALUES (1)");
    refresh_once(&w, "v", newest(&w, "v")).unwrap();
    assert_eq!(w.ok("SELECT * FROM v"), 1);
}

/// The server ended before the first refresh made the table, and after the restart the catalog does not know it.
#[test]
fn a_view_without_a_table_is_filled_after_a_restart() {
    let w = world();
    w.ok("CREATE MATERIALIZED VIEW v INCREMENTAL AUTO AS SELECT a FROM src");
    let mvs = &w.session.runtime().mvs;
    let name = w.session.mv_name(&["v".to_owned()]);
    let stored = mvs.store.get(&name).unwrap().unwrap();
    let mut new = stored.entry;
    new.table_id = None;
    new.state = MvState::default();
    w.session.save(new, stored.revision).unwrap();
    std::fs::remove_dir_all(w.dir.path().join("wh/v")).unwrap();
    let catalog = &w.session.state.catalog.store;
    catalog.drop_table("default", "v").unwrap();
    refresh_once(&w, "v", newest(&w, "v")).unwrap();
    assert!(entry(&w, "v").table_id.is_some());
    assert_eq!(scheduled(&w, "v"), 1);
}

/// What the schedule plans at `now` for the view `v`.
fn planned(schedule: &mut Schedule, w: &World, now: i64) -> i64 {
    schedule.start_due(now).unwrap();
    schedule.due[&w.session.mv_name(&["v".to_owned()])].at_us
}

#[test]
fn a_clock_that_was_set_back_puts_a_refresh_off_by_one_interval_at_most() {
    let w = world();
    let running = start(&w);
    w.ok("CREATE MATERIALIZED VIEW v REFRESH EVERY '1 hour' AS SELECT a FROM src");
    stop(running);
    let mut schedule = Schedule {
        on: Scheduled(Arc::clone(w.session.runtime())),
        sessions: sessions(&w, &Arc::default()),
        due: HashMap::new(),
        running: HashMap::new(),
        tasks: JoinSet::new(),
        lease: Lease::new(),
    };
    let last = newest(&w, "v").unwrap();
    assert_eq!(planned(&mut schedule, &w, last + 1), last + HOUR_US);
    // One day back: the view is due an hour from then, and stays so at the next look.
    let back = last - DAY_US;
    assert_eq!(planned(&mut schedule, &w, back), back + HOUR_US);
    assert_eq!(planned(&mut schedule, &w, back + 5), back + HOUR_US);
    assert!(schedule.running.is_empty());
}

/// The schedule keeps its lease for as long as the run of an abandoned refresh can still commit.
#[test]
fn a_stopping_schedule_keeps_its_lease_until_the_last_run_ended() {
    let w = world();
    let schedule = start(&w);
    w.ok("CREATE MATERIALIZED VIEW v REFRESH EVERY '100 milliseconds' AS SELECT a FROM src");
    let name = w.session.mv_name(&["v".to_owned()]);
    let mvs = &w.session.runtime().mvs;
    let writing = futures::executor::block_on(mvs.writing_of(&name));
    wait_until("a refresh waits for the run", || {
        mvs.lock_of(&name).try_lock().is_err()
    });
    let mut other = Lease::new();
    std::thread::scope(|s| {
        let stopping = s.spawn(|| stop(schedule));
        std::thread::sleep(Duration::from_millis(400));
        assert!(!stopping.is_finished());
        assert!(!other.hold(&*mvs.store, now_us()).unwrap());
        drop(writing);
        stopping.join().unwrap();
    });
    assert!(other.hold(&*mvs.store, now_us()).unwrap());
}

/// A store that cannot read the history of the view `broken`.
#[derive(Default)]
struct NoHistory(MemoryMvStore);

impl MvStore for NoHistory {
    fn get(&self, name: &[String]) -> Result<Option<StoredMv>, KrishivError> {
        self.0.get(name)
    }

    fn list(&self) -> Result<Vec<StoredMv>, KrishivError> {
        self.0.list()
    }

    fn create(&self, entry: MvEntry) -> Result<Option<u64>, KrishivError> {
        self.0.create(entry)
    }

    fn replace(&self, entry: MvEntry, revision: u64) -> Result<Option<u64>, KrishivError> {
        self.0.replace(entry, revision)
    }

    fn remove(&self, name: &[String]) -> Result<bool, KrishivError> {
        self.0.remove(name)
    }

    fn record(
        &self,
        name: &[String],
        id: &str,
        record: RefreshRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.0.record(name, id, record, keep)
    }

    fn history(&self, name: &[String]) -> Result<Vec<RefreshRecord>, KrishivError> {
        if name.last().is_some_and(|n| n == "broken") {
            return Err(internal("the history is unavailable"));
        }
        self.0.history(name)
    }

    fn record_check(
        &self,
        name: &[String],
        id: &str,
        check: CheckRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.0.record_check(name, id, check, keep)
    }

    fn checks(&self, name: &[String]) -> Result<Vec<CheckRecord>, KrishivError> {
        self.0.checks(name)
    }
}

/// The store leaves the lease to the trait's default too: everybody gets it.
#[test]
fn a_history_that_cannot_be_read_holds_up_no_other_view() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = crate::EngineRuntime::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().join("wh").to_str().unwrap(),
        )
        .config("krishiv.ivm.minRefreshInterval", "50ms")
        .mv_store(Arc::new(NoHistory::default()))
        .build()
        .unwrap();
    let session = Session::builder().runtime(runtime).build().unwrap();
    let w = World { dir, session };
    w.ok("CREATE TABLE src (a INT) USING delta");
    let schedule = start(&w);
    let every = "REFRESH EVERY '100 milliseconds'";
    for view in ["broken", "good"] {
        w.ok(&format!(
            "CREATE MATERIALIZED VIEW {view} {every} AS SELECT a FROM src"
        ));
    }
    w.ok("INSERT INTO src VALUES (3)");
    wait_until("the other view is refreshed", || {
        w.ok("SELECT * FROM good") == 1
    });
    stop(schedule);
}
