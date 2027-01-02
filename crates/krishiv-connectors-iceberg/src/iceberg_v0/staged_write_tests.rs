// SPDX-License-Identifier: Apache-2.0
//! Tests of staged writes (`WriteBranch::Staged`, `spark.wap.id`; design 0.4 branches and tags §4): the snapshot is
//! added on top of `main`'s and no ref moves; a retried key stages nothing more (§4.1); `main` moving first, a lost
//! answer, its snapshot expired before the look or staged by two runs at once; `DELETE` in both row-level modes; and that no push-ingest mark moves with a write `main` does not show.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::spec::{Snapshot, TableMetadata};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use krishiv_exec::planner::{
    INGEST_MARK_OPTION, IngestMark, IngestMarks, RowLevelOperation, TableProvider,
};

use super::append::{BRANCH_PROP, IDEMPOTENCY_KEY_PROP, WAP_ID_PROP};
use super::branch_write_tests::{
    append, append_to, existing, head_id, meanwhile, open, or_new, point, prop, snapshots, table,
};
use super::commit::{CommitContext, CommitOutcome, CommitTable};
use super::commit_history_tests::{assert_sent_once_and_kept, assert_unknown_error, expire};
use super::commit_tests::{
    Case, Fault, Foreign, INIT, OURS, When, case, case_empty, case_with, exists,
};
use super::cow_tests::Dml;
use super::maintenance::cherrypick;
use super::provider::WriteBranch;
use super::provider_tests::{Env, env, ixn_schema};
use super::sink::io_clock;
use super::sink_tests::{Catalog, create, expected, parquet_files, read_back, request};
use super::table::IcebergTable;

fn staged(id: &str) -> WriteBranch {
    WriteBranch::Staged(id.to_owned())
}

/// The one snapshot staged as `id`.
fn staged_snapshot(catalog: &Catalog, id: &str) -> Arc<Snapshot> {
    let m = catalog.metadata();
    let mut found = m
        .snapshots()
        .filter(|s| prop(s, WAP_ID_PROP).as_deref() == Some(id));
    let one = Arc::clone(found.next().expect("a staged snapshot"));
    assert!(found.next().is_none(), "staged twice as {id}");
    one
}

#[test]
fn a_staged_append_moves_no_ref() {
    let env = env();
    let catalog = table(&env);
    let base = head_id(&catalog, "main");
    append(&env, &catalog, &staged("w1"), 10..20, None);
    let s = staged_snapshot(&catalog, "w1");
    assert_eq!(s.parent_snapshot_id(), Some(base));
    assert_eq!(prop(&s, BRANCH_PROP), None);
    assert_eq!(head_id(&catalog, "main"), base);
    assert_eq!(catalog.metadata().current_snapshot_id(), Some(base));
    assert_eq!(read_back(&env, &catalog), expected(0..10));

    // Staged writes do not build on each other, and `main` goes its own way.
    append(&env, &catalog, &staged("w2"), 20..30, None);
    let second = staged_snapshot(&catalog, "w2");
    assert_eq!(second.parent_snapshot_id(), Some(base));
    append(&env, &catalog, &existing("main"), 40..45, None);
    assert_eq!(read_back(&env, &catalog), expected((0..10).chain(40..45)));

    // The snapshot holds `main`'s rows of then and its own.
    point(&env, &catalog, "main", "branch", s.snapshot_id());
    assert_eq!(read_back(&env, &catalog), expected(0..20));
}

#[test]
fn a_staged_write_to_an_empty_table_leaves_it_empty() {
    let env = env();
    let catalog = Catalog::new(&create(&env, ixn_schema(), false, &[]));
    append(&env, &catalog, &staged("w1"), 0..5, None);
    let s = staged_snapshot(&catalog, "w1");
    assert_eq!(s.parent_snapshot_id(), None);
    assert!(catalog.metadata().current_snapshot().is_none());
    assert!(read_back(&env, &catalog).is_empty());
}

/// §4.1: the key counts as done for `main`, the branch the snapshot is staged for, though `main` does not show it.
#[test]
fn a_retried_staged_write_is_a_replay() {
    let env = env();
    let catalog = table(&env);
    let base = head_id(&catalog, "main");
    append(&env, &catalog, &staged("w1"), 10..20, Some("job"));
    let s = staged_snapshot(&catalog, "w1");
    assert_eq!(prop(&s, IDEMPOTENCY_KEY_PROP).as_deref(), Some("job"));

    let (count, files) = (snapshots(&catalog), parquet_files(&env, true).len());
    for target in [staged("w1"), staged("w2"), existing("main")] {
        append(&env, &catalog, &target, 10..20, Some("job"));
        assert_eq!(snapshots(&catalog), count, "{target:?}");
        assert_eq!(parquet_files(&env, true).len(), files, "{target:?}");
    }
    assert_eq!(head_id(&catalog, "main"), base);

    // On another branch the same key is another write.
    append(&env, &catalog, &or_new("dev"), 10..20, Some("job"));
    assert_eq!(snapshots(&catalog), count + 1);
}

#[test]
fn a_staged_write_follows_main_when_it_moves_first() {
    let env = env();
    let catalog = table(&env);
    let planned = open(&env, &catalog, &staged("w1")).unwrap();
    let before = catalog.state();
    append(&env, &catalog, &existing("main"), 50..55, None);
    let main = head_id(&catalog, "main");
    let after = catalog.state();
    catalog.restore(before);
    meanwhile(&catalog, after);
    append_to(&env, &planned, 10..20, None);
    let s = staged_snapshot(&catalog, "w1");
    assert_eq!(s.parent_snapshot_id(), Some(main));
    assert_eq!(head_id(&catalog, "main"), main);
    assert_eq!(read_back(&env, &catalog), expected((0..10).chain(50..55)));
}

/// The request landed and its answer was lost, alone and with another writer on `main` since: the probe finds the
/// snapshot, which no ref reaches, and nothing is sent again.
#[test]
fn a_staged_write_with_a_lost_answer_is_found() {
    for moved in [false, true] {
        let mut c = case();
        let base = c.base.current_snapshot_id();
        c.cat.script(&[Fault::LostResponse]);
        if moved {
            c.cat
                .on(When::AfterRequest(1), c.foreign("f.parquet", 902, "main"));
        }
        let m = c.run_as(Some("w1")).unwrap();
        let ours = m.snapshot_by_id(OURS).unwrap();
        assert_eq!(prop(ours, WAP_ID_PROP).as_deref(), Some("w1"), "{moved}");
        let main = if moved { Some(902) } else { base };
        assert_eq!(m.current_snapshot_id(), main);
        assert_eq!(c.cat.requests(), 1, "{moved}");
        assert!(exists(&c.list(1)) && exists(&c.manifest()) && exists(&c.data()));
        if moved {
            c.check(&[INIT, "902|1|f.parquet"]);
        } else {
            c.check(&[INIT]);
        }
    }
}

/// The snapshot landed, its answer was lost and it was expired before the look. No ref ever held it, so only the
/// table's sequence number tells: staging it again would give the client two writes for one.
#[test]
fn a_staged_write_expired_after_a_lost_answer_is_unknown() {
    for version in [1, 2, 3] {
        for moved in [false, true] {
            let mut c = case_with(version, &[]);
            c.cat.script(&[Fault::LostResponse]);
            if moved {
                c.cat
                    .on(When::AfterRequest(1), c.foreign("f.parquet", 902, "main"));
            }
            c.cat.on(When::AfterRequest(1), expire(vec![OURS]));
            let e = c.run_as(Some("w1")).unwrap_err();
            assert_unknown_error(&c, &e);
        }
    }
}

/// The request never arrived. From version 2 on the unchanged sequence number proves it and the write is sent
/// again; version 1 has no such number, so the write ends as unknown.
#[test]
fn a_staged_write_that_did_not_arrive_is_sent_again_when_that_is_certain() {
    for version in [2, 3] {
        let mut c = case_with(version, &[]);
        c.cat.script(&[Fault::ServerErrorBeforeApply]);
        let m = c.run_as(Some("w1")).unwrap();
        assert!(m.snapshot_by_id(OURS).is_some(), "v{version}");
        assert_eq!(c.cat.requests(), 2, "v{version}");
    }
    let mut c = case_with(1, &[]);
    c.cat.script(&[Fault::ServerErrorBeforeApply]);
    let e = c.run_as(Some("w1")).unwrap_err();
    assert_unknown_error(&c, &e);
}

/// A table of `version` with a snapshot on `main`, so that the staged one has a parent, or without.
fn case_of(version: u8, parent: bool) -> Case {
    if parent {
        case_with(version, &[])
    } else {
        case_empty(version)
    }
}

/// The snapshot landed, its answer was lost, it was expired and the table could not be read since. The catalog
/// would take a second copy on version 1 and without a parent, so none is sent.
#[test]
fn a_staged_write_is_not_sent_again_before_the_table_was_read() {
    for version in [1, 2, 3] {
        for parent in [true, false] {
            let mut c = case_of(version, parent);
            c.cat.script(&[Fault::LostResponse]);
            c.cat.on(When::AfterRequest(1), expire(vec![OURS]));
            c.cat.fail_loads(10);
            let e = c.run_as(Some("w1")).unwrap_err();
            assert_sent_once_and_kept(&c, &e);
            assert!(e.message().contains("could not be read"), "{e}");
        }
    }
    // One load that worked among those that failed is enough.
    let mut c = case_with(2, &[]);
    c.cat.script(&[Fault::ServerErrorBeforeApply]);
    c.cat.fail_loads(2);
    assert!(c.run_as(Some("w1")).unwrap().snapshot_by_id(OURS).is_some());
    assert_eq!(c.cat.requests(), 2);
}

/// Another writer moved `main` first. Its snapshot is there and holds the only number given out since, so this
/// write was not applied: staged again on the new head, after a 409 and after an unknown answer. Version 1 and a
/// snapshot without a parent leave no such proof.
#[test]
fn a_staged_write_is_staged_again_when_every_number_since_is_another_writers() {
    for fault in [Fault::Answer, Fault::ServerErrorBeforeApply] {
        for version in [1, 2, 3] {
            for parent in [true, false] {
                let what = format!("{fault:?}, v{version}, parent {parent}");
                let mut c = case_of(version, parent);
                c.cat.script(&[fault]);
                c.cat
                    .on(When::BeforeRequest(1), c.foreign("f.parquet", 902, "main"));
                let done = c.run_as(Some("w1"));
                if version == 1 || !parent {
                    assert_unknown_error(&c, &done.unwrap_err());
                    continue;
                }
                let m = done.unwrap();
                let ours = m.snapshot_by_id(OURS).unwrap();
                assert_eq!(ours.parent_snapshot_id(), Some(902), "{what}");
                assert_eq!(m.current_snapshot_id(), Some(902), "{what}");
                assert_eq!(c.cat.requests(), 2, "{what}");
            }
        }
    }
}

/// `write` with no parent in the snapshot it adds, under the sequence number `number` if given.
fn without_parent(write: Foreign, number: Option<i64>) -> Foreign {
    Box::new(move |m| {
        Box::pin(async move {
            let (requirements, updates) = write(m).await;
            let mut json = serde_json::to_value(updates).unwrap();
            for update in json.as_array_mut().unwrap() {
                if let Some(snapshot) = update.get_mut("snapshot") {
                    let snapshot = snapshot.as_object_mut().unwrap();
                    snapshot.remove("parent-snapshot-id");
                    if let Some(number) = number {
                        snapshot.insert("sequence-number".to_owned(), number.into());
                    }
                }
            }
            (requirements, serde_json::from_value(json).unwrap())
        })
    })
}

/// Another writer's snapshot without a parent proves nothing: it may share its number with one that was expired.
#[test]
fn a_number_of_a_snapshot_without_a_parent_is_no_proof() {
    let mut c = case_with(2, &[]);
    c.cat.script(&[Fault::ServerErrorBeforeApply]);
    let apart = without_parent(c.foreign("f.parquet", 902, "apart"), None);
    c.cat.on(When::AfterRequest(1), apart);
    let e = c.run_as(Some("w1")).unwrap_err();
    let m = c.cat.metadata().0;
    assert_eq!(m.snapshot_by_id(902).unwrap().parent_snapshot_id(), None);
    assert_unknown_error(&c, &e);
}

/// The request was delivered twice: the first copy was applied, the second answered 409. While the snapshot is
/// there it is found; once it was expired the write ends as unknown and keeps its files.
#[test]
fn a_staged_write_delivered_twice_is_never_staged_twice() {
    for version in [1, 2, 3] {
        for moved in [false, true] {
            for expired in [false, true] {
                let what = format!("v{version}, moved {moved}, expired {expired}");
                let mut c = case_with(version, &[]);
                c.cat.script(&[Fault::AppliedThen409]);
                if moved {
                    c.cat
                        .on(When::AfterRequest(1), c.foreign("f.parquet", 902, "main"));
                }
                if expired {
                    c.cat.on(When::AfterRequest(1), expire(vec![OURS]));
                    let e = c.run_as(Some("w1")).unwrap_err();
                    assert_unknown_error(&c, &e);
                } else {
                    let m = c.run_as(Some("w1")).unwrap();
                    assert!(m.snapshot_by_id(OURS).is_some(), "{what}");
                    assert_eq!(c.cat.requests(), 1, "{what}");
                }
            }
        }
    }
}

/// Nor does a whole row of numbers once another writer's snapshot without a parent set the last one back: the number
/// of this write's snapshot, which was added and expired, was then given to another.
#[test]
fn a_number_given_out_twice_is_no_proof() {
    for version in [2, 3] {
        let mut c = case_with(version, &[]);
        let first = c.base.last_sequence_number();
        c.cat.script(&[Fault::LostResponse]);
        c.cat.on(When::AfterRequest(1), expire(vec![OURS]));
        let apart = without_parent(c.foreign("f.parquet", 902, "apart"), Some(first));
        c.cat.on(When::AfterRequest(1), apart);
        c.cat
            .on(When::AfterRequest(1), c.foreign("g.parquet", 903, "main"));
        let e = c.run_as(Some("w1")).unwrap_err();
        let m = c.cat.metadata().0;
        let number = |id| m.snapshot_by_id(id).unwrap().sequence_number();
        assert_eq!((number(902), number(903)), (first, first + 1), "v{version}");
        assert_unknown_error(&c, &e);
    }
}

/// `publish_changes(wap_id)` on `catalog`'s table.
fn bring_to_main(
    env: &Env,
    catalog: &Arc<Catalog>,
    wap_id: &str,
) -> Result<(i64, i64), KrishivError> {
    bring_to_main_over(env, catalog, catalog.as_ref(), Named::Wap(wap_id))
}

/// How a procedure names the snapshot.
#[derive(Debug, Clone, Copy)]
enum Named<'a> {
    /// `publish_changes`.
    Wap(&'a str),
    /// `cherrypick_snapshot`.
    Id(i64),
}

/// [`bring_to_main`] with `over` in front of the catalog, the snapshot given as `named`.
#[expect(
    clippy::unwrap_in_result,
    reason = "the Result is the procedure's answer under test; the set-up may panic"
)]
fn bring_to_main_over(
    env: &Env,
    catalog: &Arc<Catalog>,
    over: &dyn CommitTable,
    named: Named<'_>,
) -> Result<(i64, i64), KrishivError> {
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
        .unwrap()
        .with_committer(Arc::clone(catalog) as Arc<dyn CommitTable>);
    let (_, io, clock) = table.maintenance_parts(io_clock).unwrap();
    let cx = CommitContext {
        io: &io,
        clock: clock.as_ref(),
        max_metadata_bytes: 1 << 24,
    };
    match named {
        Named::Wap(wap_id) => env.rt.block_on(cherrypick::publish(over, cx, wap_id)),
        Named::Id(id) => env.rt.block_on(cherrypick::pick(over, cx, id)),
    }
}

/// Two runs of one write stage at once. On an empty table nothing refuses the second (no head to assert, no parent
/// whose sequence number would be too old), so both land. The id is refused, as in Java, until one of them was
/// expired; the other then reaches `main` once.
#[test]
fn a_write_staged_by_two_runs_at_once_is_refused_until_one_is_expired() {
    let env = env();
    let catalog = Catalog::new(&create(&env, ixn_schema(), false, &[]));
    let first = open(&env, &catalog, &staged("w1")).unwrap();
    let second = open(&env, &catalog, &staged("w1")).unwrap();
    let before = catalog.state();
    append_to(&env, &first, 0..5, Some("job"));
    let after = catalog.state();
    catalog.restore(before);
    meanwhile(&catalog, after);
    append_to(&env, &second, 0..5, Some("job"));
    let mut ids: Vec<i64> = catalog
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids.len(), 2);

    let e = bring_to_main(&env, &catalog, "w1").unwrap_err();
    let both = format!("WAP ID 'w1': {}, {}. Expire all but one", ids[0], ids[1]);
    assert!(e.to_string().contains(&both), "{e}");
    assert!(catalog.metadata().current_snapshot().is_none());

    let removed = TableUpdate::RemoveSnapshots {
        snapshot_ids: vec![ids[0]],
    };
    let outcome = env.rt.block_on(catalog.commit(vec![], vec![removed]));
    assert!(matches!(outcome, CommitOutcome::Committed(_)));
    let (picked, current) = bring_to_main(&env, &catalog, "w1").unwrap();
    assert_eq!(picked, ids[1]);
    assert_eq!(head_id(&catalog, "main"), current);
    assert_eq!(read_back(&env, &catalog), expected(0..5));

    let e = bring_to_main(&env, &catalog, "w1").unwrap_err();
    assert!(e.to_string().contains("already"), "{e}");
    assert_eq!(read_back(&env, &catalog), expected(0..5));
}

/// Different writes under one WAP id are refused as in Java, with and without a key.
#[test]
fn a_wap_id_of_several_writes_is_refused() {
    for keys in [
        [Some("a"), Some("b")],
        [Some("a"), None],
        [None, Some("a")],
        [None, None],
    ] {
        let env = env();
        let catalog = table(&env);
        let base = head_id(&catalog, "main");
        append(&env, &catalog, &staged("w1"), 10..20, keys[0]);
        append(&env, &catalog, &staged("w1"), 20..30, keys[1]);
        let e = bring_to_main(&env, &catalog, "w1").unwrap_err();
        assert!(e.to_string().contains("non-unique WAP ID"), "{keys:?}: {e}");
        assert_eq!(head_id(&catalog, "main"), base, "{keys:?}");
    }
}

/// The catalog with another writer's commits landing right after the first load.
struct LandsAfterLoad {
    catalog: Arc<Catalog>,
    after: Mutex<Option<(TableMetadata, String)>>,
}

#[async_trait]
impl CommitTable for LandsAfterLoad {
    fn name(&self) -> String {
        self.catalog.name()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        self.catalog.commit(requirements, updates).await
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        let m = self.catalog.load(all_snapshots).await;
        if let Some(after) = self.after.lock().unwrap().take() {
            self.catalog.restore(after);
        }
        m
    }
}

/// A second snapshot staged under the id after the procedure found the first one is refused like one that was there
/// before, whether `main` can be moved to the first, moves too, or moved earlier so that the first is copied.
#[test]
fn a_wap_id_staged_again_during_the_call_is_refused() {
    for (moved_before, moves) in [(false, false), (false, true), (true, false), (true, true)] {
        let what = format!("moved before {moved_before}, moves {moves}");
        let env = env();
        let catalog = table(&env);
        append(&env, &catalog, &staged("w1"), 10..20, None);
        if moved_before {
            append(&env, &catalog, &existing("main"), 50..55, None);
        }
        let before = catalog.state();
        append(&env, &catalog, &staged("w1"), 20..30, None);
        if moves {
            append(&env, &catalog, &existing("main"), 60..65, None);
        }
        let main = head_id(&catalog, "main");
        let after = catalog.state();
        catalog.restore(before);
        let over = LandsAfterLoad {
            catalog: Arc::clone(&catalog),
            after: Mutex::new(Some(after)),
        };
        let e = bring_to_main_over(&env, &catalog, &over, Named::Wap("w1")).unwrap_err();
        assert!(e.to_string().contains("non-unique WAP ID"), "{what}: {e}");
        assert_eq!(head_id(&catalog, "main"), main, "{what}");
    }
}

/// What follows the first request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum After {
    /// The table answers.
    Answer,
    /// No answer; the request never arrives.
    Lost,
    /// As `Lost`, and every later load fails.
    LostAndUnreadable,
}

/// The catalog with other writers' commits landing right before the first request.
struct LandsBeforeRequest {
    catalog: Arc<Catalog>,
    before: Mutex<Option<(TableMetadata, String)>>,
    then: After,
    requests: AtomicUsize,
}

#[async_trait]
impl CommitTable for LandsBeforeRequest {
    fn name(&self) -> String {
        self.catalog.name()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let before = self.before.lock().unwrap().take();
        if let Some(before) = before {
            self.catalog.restore(before);
            if self.then != After::Answer {
                return CommitOutcome::Unknown("503".to_owned());
            }
        }
        self.catalog.commit(requirements, updates).await
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        if self.then == After::LostAndUnreadable && self.requests.load(Ordering::SeqCst) > 0 {
            return Err(InternalError {
                message: "503".to_owned(),
            }
            .into());
        }
        self.catalog.load(all_snapshots).await
    }
}

/// The picked snapshot expires while its copy is sent, also with its WAP id given to a new snapshot. The expiry may
/// have deleted the files the copy names, so nothing is sent again: refused when the request met a conflict, unknown
/// when it had no answer (it may still arrive), also when the table cannot be read afterwards.
#[test]
fn a_snapshot_expired_during_the_call_is_not_copied() {
    // Status checks without real waits.
    let fast = [
        ("commit.status-check.min-wait-ms", "1"),
        ("commit.status-check.max-wait-ms", "1"),
    ];
    for then in [After::Answer, After::Lost, After::LostAndUnreadable] {
        for (by_id, staged_again) in [(true, false), (false, false), (false, true)] {
            let what = format!("{then:?}, by id {by_id}, staged again {staged_again}");
            let env = env();
            let catalog = Catalog::new(&create(&env, ixn_schema(), false, &fast));
            append(&env, &catalog, &existing("main"), 0..10, None);
            append(&env, &catalog, &staged("w1"), 10..20, None);
            let id = staged_snapshot(&catalog, "w1").snapshot_id();
            // `main` moves, so the snapshot has to be copied.
            append(&env, &catalog, &existing("main"), 50..55, None);
            let before = catalog.state();
            let expired = TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![id],
            };
            let outcome = env.rt.block_on(catalog.commit(vec![], vec![expired]));
            assert!(matches!(outcome, CommitOutcome::Committed(_)), "{what}");
            if staged_again {
                append(&env, &catalog, &staged("w1"), 20..30, None);
            }
            if then == After::Answer {
                append(&env, &catalog, &existing("main"), 60..65, None);
            }
            let main = head_id(&catalog, "main");
            let held = snapshots(&catalog);
            let after = catalog.state();
            catalog.restore(before);
            let over = LandsBeforeRequest {
                catalog: Arc::clone(&catalog),
                before: Mutex::new(Some(after)),
                then,
                requests: AtomicUsize::new(0),
            };
            let named = if by_id {
                Named::Id(id)
            } else {
                Named::Wap("w1")
            };
            let e = bring_to_main_over(&env, &catalog, &over, named).unwrap_err();
            let text = if then == After::LostAndUnreadable {
                "the picked snapshot may have expired".to_owned()
            } else {
                format!("Cannot cherry-pick unknown snapshot ID: {id}")
            };
            assert!(e.to_string().contains(&text), "{what}: {e}");
            let class = if then == After::Answer {
                ErrorClass::KrishivIcebergProcedureArgument
            } else {
                ErrorClass::KrishivIcebergCommitStateUnknown
            };
            assert_eq!(e.error_class(), class, "{what}: {e}");
            assert_eq!(over.requests.load(Ordering::SeqCst), 1, "{what}");
            assert_eq!(head_id(&catalog, "main"), main, "{what}");
            assert_eq!(snapshots(&catalog), held, "{what}");
        }
    }
}

#[test]
fn a_staged_delete_leaves_main_alone() {
    for mode in ["copy-on-write", "merge-on-read"] {
        let env = env();
        let props = [("write.delete.mode", mode)];
        let catalog = Catalog::new(&create(&env, ixn_schema(), false, &props));
        append(&env, &catalog, &existing("main"), 0..10, None);
        let base = head_id(&catalog, "main");
        let p = open(&env, &catalog, &staged("w1")).unwrap();
        let dml = Dml::over(&env, &p, RowLevelOperation::Delete);
        if mode == "copy-on-write" {
            dml.delete("id < 3").unwrap();
        } else {
            dml.mor_delete("id < 3").unwrap();
        }
        let s = staged_snapshot(&catalog, "w1");
        assert_eq!(s.parent_snapshot_id(), Some(base), "{mode}");
        assert_eq!(head_id(&catalog, "main"), base, "{mode}");
        assert_eq!(read_back(&env, &catalog), expected(0..10), "{mode}");
        point(&env, &catalog, "main", "branch", s.snapshot_id());
        assert_eq!(read_back(&env, &catalog), expected(3..10), "{mode}");
    }
}

/// A push-ingest mark is the whole table's: moved with rows `main` does not show, a client would take them for
/// delivered.
#[test]
fn an_ingest_mark_moves_only_with_main() {
    let env = env();
    let catalog = table(&env);
    let mark = IngestMark::new("s", None, 3).unwrap();
    let mut req = request(None);
    req.options.insert(
        INGEST_MARK_OPTION.to_owned(),
        IngestMarks::new(vec![mark]).unwrap().to_string(),
    );
    for (target, takes) in [
        (existing("main"), true),
        (or_new("dev"), false),
        (staged("w1"), false),
    ] {
        let p = open(&env, &catalog, &target).unwrap();
        assert_eq!(p.capabilities().ingest_marks, takes, "{target:?}");
        let sink = p.writer(&req);
        assert_eq!(sink.is_ok(), takes, "{target:?}");
        if let Err(e) = sink {
            assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
        }
    }
    assert_eq!(snapshots(&catalog), 1);
}
