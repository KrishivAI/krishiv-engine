// SPDX-License-Identifier: Apache-2.0
//! Tests of staged writes (`WriteBranch::Staged`, `spark.wap.id`; design 0.4 branches and tags §4): the snapshot is
//! added on top of `main`'s and no ref moves; a retried key stages nothing more (§4.1); `main` moving first, a lost
//! answer; `DELETE` in both row-level modes; and that no push-ingest mark moves with a write `main` does not show.

use std::sync::Arc;

use iceberg::spec::Snapshot;
use krishiv_common::error::ErrorClass;
use krishiv_exec::planner::{
    INGEST_MARK_OPTION, IngestMark, IngestMarks, RowLevelOperation, TableProvider,
};

use super::append::{BRANCH_PROP, IDEMPOTENCY_KEY_PROP, WAP_ID_PROP};
use super::branch_write_tests::{
    append, append_to, existing, head_id, meanwhile, open, or_new, point, prop, snapshots, table,
};
use super::commit_tests::{Fault, INIT, OURS, When, case, exists};
use super::cow_tests::Dml;
use super::provider::WriteBranch;
use super::provider_tests::{env, ixn_schema};
use super::sink_tests::{Catalog, create, expected, parquet_files, read_back, request};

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
            assert_eq!(e.error_class(), ErrorClass::KrishivIngestUnsupportedTable);
        }
    }
    assert_eq!(snapshots(&catalog), 1);
}
