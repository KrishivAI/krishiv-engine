// SPDX-License-Identifier: Apache-2.0
//! Tests of staged writes (`WriteBranch::Staged`, `spark.wap.id`; design 0.4 branches and tags §4): the snapshot is
//! added on top of `main`'s and no ref moves; a retried key stages nothing more (§4.1); `main` moving first, a lost
//! answer, its snapshot expired before the look or staged by two runs at once; `DELETE` in both row-level modes; and that no push-ingest mark moves with a write `main` does not show.

use std::sync::Arc;

use iceberg::spec::Snapshot;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::{
    INGEST_MARK_OPTION, IngestMark, IngestMarks, RowLevelOperation, TableProvider,
};

use super::append::{BRANCH_PROP, IDEMPOTENCY_KEY_PROP, WAP_ID_PROP};
use super::branch_write_tests::{
    append, append_to, existing, head_id, meanwhile, open, or_new, point, prop, snapshots, table,
};
use super::commit::{CommitContext, CommitTable};
use super::commit_history_tests::{assert_unknown_error, expire};
use super::commit_tests::{Fault, INIT, OURS, When, case, case_with, exists};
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

/// `publish_changes(wap_id)` on `catalog`'s table.
#[expect(
    clippy::unwrap_in_result,
    reason = "the Result is the procedure's answer under test; the set-up may panic"
)]
fn bring_to_main(
    env: &Env,
    catalog: &Arc<Catalog>,
    wap_id: &str,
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
    env.rt
        .block_on(cherrypick::publish(catalog.as_ref(), cx, wap_id))
}

/// Two runs of one write stage at once. On an empty table nothing refuses the second (no head to assert, no parent
/// whose sequence number would be too old), so both land; they are one write and reach `main` once.
#[test]
fn a_write_staged_by_two_runs_at_once_reaches_main_once() {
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
    let ids: Vec<i64> = catalog
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    assert_eq!(ids.len(), 2);

    let (picked, current) = bring_to_main(&env, &catalog, "w1").unwrap();
    assert_eq!(Some(picked), ids.iter().copied().min());
    assert_eq!(head_id(&catalog, "main"), current);
    assert_eq!(read_back(&env, &catalog), expected(0..5));

    let e = bring_to_main(&env, &catalog, "w1").unwrap_err();
    assert!(e.to_string().contains("already"), "{e}");
    assert_eq!(read_back(&env, &catalog), expected(0..5));
}

/// Different writes under one WAP id, or writes without a key to compare, stay refused as in Java.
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
