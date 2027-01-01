// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the drift check.

use std::path::Path;

use futures::executor::block_on;
use krishiv_common::error::{InternalError, KrishivError, KrishivSpillIoError};
use krishiv_plan::analyzer::{AllowAll, Principal, PrincipalKind};

use crate::mv::store::{MemoryMvStore, MvEntry, MvStore, RefreshRecord, StoredMv};
use crate::{
    AccessDecision, AccessPolicy, BoxFuture, EngineRuntime, PolicyVersion, Privilege, Securable,
};

use super::*;
use crate::mv::refresh::tests::{name, refresh_reasons, rows, sql, view_over_source};

/// A view over a one-row source with a check due after every refresh.
fn checked_view(dir: &Path, select: &str) -> (Session, String) {
    let session = Session::new().unwrap();
    let source = view_over_source(dir, &session, select);
    let key = IVM_DRIFT_CHECK_INTERVAL.key;
    session.conf().set(key, "1us").unwrap();
    (session, source)
}

/// Refreshes the view, which has nothing to refresh, and returns its checks.
fn checks(session: &Session) -> Vec<CheckRecord> {
    assert_eq!(refresh_reasons(session), ["no_source_change"]);
    recorded(session)
}

fn recorded(session: &Session) -> Vec<CheckRecord> {
    let store = &session.runtime().mvs.store;
    store.checks(&name(session)).unwrap()
}

/// Changes the view's table behind its back and records the change as the view's own.
fn drift(session: &Session, table: &Path, statements: &[&str]) {
    let quoted = format!("delta.`{}`", table.display());
    for statement in statements {
        sql(session, &statement.replace("{mv}", &quoted)).unwrap();
    }
    let store = &session.runtime().mvs.store;
    let mut stored = store.get(&name(session)).unwrap().unwrap();
    let version = stored.entry.state.table_version.unwrap();
    let writes = i64::try_from(statements.len()).unwrap();
    stored.entry.state.table_version = Some(version + writes);
    stored.entry.state.row_sum = Some("of the rows before".to_owned());
    store.replace(stored.entry, stored.revision).unwrap();
}

/// The values of the view's one `INT` column, sorted.
fn values(session: &Session, table: &Path) -> Vec<i32> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    let query = format!("SELECT * FROM delta.`{}`", table.display());
    let mut values: Vec<i32> = sql(session, &query)
        .unwrap()
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    values.sort_unstable();
    values
}

#[test]
fn a_check_is_due_after_its_interval_and_when_the_clock_went_back() {
    let second = Duration::from_secs(1);
    assert!(!due(None, 5, Duration::ZERO));
    assert!(due(None, 5, second));
    assert!(!due(Some(0), 999_999, second));
    assert!(due(Some(0), 1_000_000, second));
    assert!(due(Some(10), 5, second));
}

/// The sum by group and the kept sum of the same rows are taken by different code.
#[test]
fn the_kept_sum_is_compared_with_the_rows_of_the_table() {
    use crate::mv::upkeep::{RowSum, RowSummer};
    let column = |values: &[i32]| -> arrow_array::ArrayRef {
        Arc::new(arrow_array::Int32Array::from(values.to_vec()))
    };
    let rows = |values: &[i32]| RecordBatch::try_from_iter([("a", column(values))]).unwrap();
    let batch = rows(&[1, 2, 2, 7]);
    let encoder = MvDelta::new("v", None, vec![Batch::new(batch.slice(0, 0))])
        .unwrap()
        .encoder()
        .unwrap();
    let mut held = vec![Sum::default(); GROUPS];
    for key in encoder.encode_batch(&batch).unwrap() {
        add(&mut held, &key);
    }
    let kept = |values: &[i32]| {
        let mut sum = RowSum::default();
        let summer = RowSummer::new(&batch.schema()).unwrap();
        summer.add(&mut sum, &rows(values)).unwrap();
        sum.to_string()
    };
    assert_eq!(has_kept_sum(Some(&kept(&[7, 2, 1, 2])), &held), Some(true));
    assert_eq!(has_kept_sum(Some(&kept(&[7, 2, 1])), &held), Some(false));
    assert_eq!(has_kept_sum(Some(&kept(&[7, 2, 1, 3])), &held), Some(false));
    assert_eq!(has_kept_sum(Some("of the rows before"), &held), None);
    assert_eq!(has_kept_sum(None, &held), None);
}

#[test]
fn no_check_runs_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new().unwrap();
    view_over_source(dir.path(), &session, "a");
    assert!(checks(&session).is_empty());
}

#[test]
fn a_view_that_holds_its_query_is_clean() {
    let dir = tempfile::tempdir().unwrap();
    let (session, _) = checked_view(dir.path(), "a");
    let checks = checks(&session);
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].outcome, CheckOutcome::Clean);
    assert_eq!(checks[0].rows, 1);
}

#[test]
fn a_check_waits_for_its_interval() {
    let dir = tempfile::tempdir().unwrap();
    let (session, _) = checked_view(dir.path(), "a");
    let key = IVM_DRIFT_CHECK_INTERVAL.key;
    session.conf().set(key, "1h").unwrap();
    let hour = 3_600_000_000;
    for (now, count) in [(0, 1), (hour - 1, 1), (hour, 2), (2 * hour - 1, 2)] {
        block_on(session.check_drift_when_due(&name(&session), now)).unwrap();
        assert_eq!(recorded(&session).len(), count, "at {now}");
    }
}

#[test]
fn a_view_that_drifted_is_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let (session, source) = checked_view(dir.path(), "a");
    sql(&session, &format!("INSERT INTO {source} VALUES (2), (2)")).unwrap();
    assert_eq!(refresh_reasons(&session), ["missing_operator_state"]);
    assert!(recorded(&session).is_empty());
    let table = dir.path().join("mv");
    let statements = [
        "DELETE FROM {mv} WHERE a = 1",
        "INSERT INTO {mv} VALUES (2), (7), (CAST(NULL AS INT))",
    ];
    drift(&session, &table, &statements);

    let found = checks(&session);
    let CheckOutcome::Drifted {
        groups,
        missing,
        extra,
        repaired,
    } = &found[0].outcome
    else {
        panic!("{:?}", found[0].outcome);
    };
    assert_eq!((*missing, *extra), (1, 3));
    assert!((1..=4).contains(groups));
    assert_eq!(found[0].rows, 3);
    let version = found[0].table_version.unwrap();
    assert_eq!(*repaired, Some(version + 1));
    assert_eq!(values(&session, &table), [1, 2, 2]);
    let store = &session.runtime().mvs.store;
    let repaired_state = store.get(&name(&session)).unwrap().unwrap().entry.state;
    assert_eq!(repaired_state.row_sum, None);

    // The repair is the view's own commit: nothing to refresh, and nothing left to repair.
    let again = checks(&session);
    assert_eq!(again[1].outcome, CheckOutcome::Clean);
    assert_eq!(again[1].table_version, *repaired);
}

#[test]
fn a_check_reads_the_sources_as_the_last_refresh_did() {
    let dir = tempfile::tempdir().unwrap();
    let (session, source) = checked_view(dir.path(), "a");
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    let store = &session.runtime().mvs.store;
    let stored = store.get(&name(&session)).unwrap().unwrap();
    let (rows, outcome) = block_on(session.check_drift(stored)).unwrap();
    assert_eq!((rows, outcome), (1, CheckOutcome::Clean));
}

#[test]
fn a_check_whose_source_version_is_gone_is_recorded_as_failed() {
    let dir = tempfile::tempdir().unwrap();
    let (session, _) = checked_view(dir.path(), "a");
    let store = &session.runtime().mvs.store;
    let mut stored = store.get(&name(&session)).unwrap().unwrap();
    for version in stored.entry.state.source_versions.values_mut() {
        let (id, _) = version.rsplit_once('@').unwrap();
        *version = format!("{id}@99");
    }
    store.replace(stored.entry, stored.revision).unwrap();
    block_on(session.check_drift_when_due(&name(&session), 0)).unwrap();
    let found = recorded(&session);
    assert!(
        matches!(found[0].outcome, CheckOutcome::Failed { .. }),
        "{:?}",
        found[0].outcome
    );
    assert_eq!(rows(&session, &dir.path().join("mv")), 1);
}

#[test]
fn a_recorded_error_has_no_storage_details() {
    let e = KrishivError::from(KrishivSpillIoError {
        operation: "write".into(),
        path: "/var/spill/tenant-7/x".into(),
        reason: "disk full on host-12".into(),
    });
    let (class, message) = recorded_error(&vec!["v".to_owned()], "drift check", &e);
    assert_eq!(class, e.error_class().name());
    for detail in ["/var/spill", "tenant-7", "host-12", "disk full"] {
        assert!(!message.contains(detail), "{message}");
    }
}

/// A check reads the source at the version of the last refresh; a cache queued before it holds the
/// current rows.
#[test]
fn a_check_does_not_fill_a_cache_with_the_rows_of_an_old_version() {
    let dir = tempfile::tempdir().unwrap();
    let (session, source) = checked_view(dir.path(), "a");
    sql(&session, &format!("INSERT INTO {source} VALUES (2)")).unwrap();
    let query = format!("SELECT a FROM {source}");
    let cached = block_on(session.sql(&query)).unwrap().cache();
    let store = &session.runtime().mvs.store;
    let stored = store.get(&name(&session)).unwrap().unwrap();
    let (rows, outcome) = block_on(session.check_drift(stored)).unwrap();
    assert_eq!((rows, outcome), (1, CheckOutcome::Clean));
    for _ in 0..2 {
        let batches = block_on(cached.collect()).unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }
}

#[test]
fn a_repair_drops_cached_reads_of_the_view_table() {
    let dir = tempfile::tempdir().unwrap();
    let (session, _) = checked_view(dir.path(), "a");
    let table = dir.path().join("mv");
    drift(&session, &table, &["INSERT INTO {mv} VALUES (7)"]);
    let query = format!("SELECT * FROM delta.`{}`", table.display());
    let _cached = block_on(session.sql(&query)).unwrap().cache();
    assert_eq!(values(&session, &table), [1, 7]);

    let found = checks(&session);
    let outcome = &found[0].outcome;
    assert!(
        matches!(
            outcome,
            CheckOutcome::Drifted {
                repaired: Some(_),
                ..
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(values(&session, &table), [1]);
}

/// A refresh of another runtime that shares the store lands between the comparison and the repair:
/// it has restored the missing row, so the repair must not add it again.
#[test]
fn a_repair_gives_way_to_a_refresh_after_its_comparison() {
    use crate::mv::refresh::tests::block_on;
    let dir = tempfile::tempdir().unwrap();
    let (session, _) = checked_view(dir.path(), "a");
    let table = dir.path().join("mv");
    drift(&session, &table, &["DELETE FROM {mv} WHERE a = 1"]);

    let store = &session.runtime().mvs.store;
    let StoredMv { entry, revision } = store.get(&name(&session)).unwrap().unwrap();
    let location = block_on(session.check_refresh(&entry)).unwrap();
    let since = u64::try_from(entry.state.table_version.unwrap()).unwrap();
    let table_id = entry.table_id.clone().unwrap();
    let tables = &session.query_env().catalog.delta;
    let source = crate::table_commands::delta_source(&location);
    let root = tables.root_text(&source).unwrap();
    let own = BTreeMap::from([(root, format!("{table_id}@{since}"))]);
    let own = Arc::new(Pins::parse(&own).unwrap());
    let sources = Arc::new(Pins::parse(&entry.state.source_versions).unwrap());
    let compared = block_on(session.compare(&entry, &location, sources, own)).unwrap();
    let Compared::Differs(found) = compared else {
        panic!("the view did not drift");
    };
    assert_eq!((found.missing, found.extra), (1, 0));

    sql(&session, "REFRESH MATERIALIZED VIEW v FULL").unwrap();
    assert_eq!(values(&session, &table), [1]);

    let repair = session.repair(entry, revision, &location, since, &table_id, &found.delta);
    let repaired = block_on(repair);
    assert_eq!(values(&session, &table), [1]);
    assert_eq!(repaired.unwrap(), None);
}

/// A store that keeps views and refreshes but fails every call about drift checks.
#[derive(Default)]
struct NoChecks(MemoryMvStore);

fn unavailable() -> KrishivError {
    InternalError {
        message: "the check store is unavailable".to_owned(),
    }
    .into()
}

impl MvStore for NoChecks {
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
        self.0.history(name)
    }

    fn record_check(
        &self,
        _: &[String],
        _: &str,
        _: CheckRecord,
        _: usize,
    ) -> Result<(), KrishivError> {
        Err(unavailable())
    }

    fn checks(&self, _: &[String]) -> Result<Vec<CheckRecord>, KrishivError> {
        Err(unavailable())
    }

    fn lease_schedule(&self, holder: &str, now: i64, length: i64) -> Result<bool, KrishivError> {
        self.0.lease_schedule(holder, now, length)
    }
}

#[test]
fn a_store_that_fails_the_check_does_not_fail_the_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = EngineRuntime::builder()
        .mv_store(Arc::new(NoChecks::default()))
        .build()
        .unwrap();
    let session = Session::builder().runtime(runtime).build().unwrap();
    view_over_source(dir.path(), &session, "a");
    let key = IVM_DRIFT_CHECK_INTERVAL.key;
    session.conf().set(key, "1us").unwrap();
    assert!(block_on(session.check_drift_when_due(&name(&session), 0)).is_err());
    assert_eq!(refresh_reasons(&session), ["no_source_change"]);
}

/// Allows everything but `MONITOR` on a `system` securable.
struct AllButMonitor;

impl AccessPolicy for AllButMonitor {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = match (securable, privilege) {
            (Securable::System(_), Privilege::Monitor) => AccessDecision::Deny {
                reason: "monitor".to_owned(),
            },
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn the_system_table_shows_a_principal_the_checks_of_its_own_views() {
    let dir = tempfile::tempdir().unwrap();
    let (session, _) = checked_view(dir.path(), "a");
    drift(
        &session,
        &dir.path().join("mv"),
        &["INSERT INTO {mv} VALUES (9)"],
    );
    checks(&session);
    let query = "SELECT * FROM system.materialized_view_checks \
                 WHERE outcome = 'drifted' AND rows = 1 AND missing_rows = 0 AND extra_rows = 1 \
                 AND repaired_version = table_version + 1 AND reason IS NULL";
    let count = |s: &Session, q: &str| -> usize {
        sql(s, q).unwrap().iter().map(RecordBatch::num_rows).sum()
    };
    assert_eq!(count(&session, query), 1);
    let eve = Principal::new("eve", PrincipalKind::User);
    let every = "SELECT * FROM system.materialized_view_checks";
    let other = session.new_session_as(eve.clone(), Arc::new(AllButMonitor));
    assert_eq!(count(&other, every), 0);
    // `AllowAll` grants `MONITOR` too: an operator sees every view's checks.
    let operator = session.new_session_as(eve, Arc::new(AllowAll));
    assert_eq!(count(&operator, every), 1);
}
