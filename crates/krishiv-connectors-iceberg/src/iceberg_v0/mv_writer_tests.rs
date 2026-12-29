// SPDX-License-Identifier: Apache-2.0
//! The writer in the sink's mark (design `0.4-commit-protocol.md` §7.2 "The writer in the mark")
//! on `mv_sink_tests`' fixture: a commit's summary carries `krishiv.writer` and
//! `newest_own_commit` reads it back; a commit whose sink's newest snapshot is of a run outside
//! its lineage is refused at every epoch, before the write, on the commit loop's base and after
//! a race, and leaves no snapshot and no file; the lineage's runs and commits without a writer
//! pass.

use std::sync::atomic::Ordering;

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    MvCommit, MvSink as _, MvTable as _, SINK_WRITER, SinkCommit, SinkLineage, SinkWriter,
    StoredWriter, commit_append, commit_overwrite,
};

use super::mv_race_tests::{in_the_window, staged};
use super::mv_sink_tests::{Fixture, commit, files_settled_at, foreign, own, snapshot_of, summary};
use super::provider_tests::ixn_schema;
use super::sink_tests::{expected, input_schema, parquet_files, range, read_back};

pub(super) fn run(incarnation: u64, generation: u32) -> SinkWriter {
    SinkWriter::new(None, incarnation, generation).unwrap()
}

/// The commit of `epoch` by this sink's run `writer`, which has no ancestor.
pub(super) fn by(writer: SinkWriter, epoch: u64) -> MvCommit {
    commit(own(), epoch).with_writer(SinkLineage::new(writer))
}

fn conflict(err: &KrishivError) {
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivSinkWriterConflict,
        "{err}"
    );
}

#[test]
fn a_commit_records_its_writer_and_the_newest_own_commit_names_it() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let none = f
        .append(&sink, &commit(own(), 1), vec![range(0, 1)])
        .unwrap();
    let m = f.catalog.metadata();
    assert_eq!(summary(&m, snapshot_of(&none), SINK_WRITER), None);

    let writer = run(7, 2);
    let made = f
        .append(&sink, &by(writer.clone(), 2), vec![range(1, 3)])
        .unwrap();
    let m = f.catalog.metadata();
    assert_eq!(
        summary(&m, snapshot_of(&made), SINK_WRITER),
        Some(writer.to_text())
    );
    let newest = f.env.rt.block_on(sink.newest_own_commit(&own())).unwrap();
    assert_eq!(
        newest.and_then(|o| o.writer),
        Some(StoredWriter::Text(writer.to_text()))
    );
}

#[test]
fn another_runs_table_is_refused_before_anything_is_written() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = f
        .append(&sink, &by(run(8, 1), 2), vec![range(0, 2)])
        .unwrap();
    let files = parquet_files(&f.env, false).len();
    let uuid = f.uuid();
    // Below, at and above the other run's epoch.
    for epoch in [1, 2, 3] {
        let mine = by(run(7, 1), epoch);
        let rows = vec![range(5, 6)];
        conflict(
            &f.env
                .rt
                .block_on(commit_append(&sink, &mine, head.clone(), &uuid, rows))
                .unwrap_err(),
        );
        let rows = vec![range(5, 6)];
        conflict(
            &f.env
                .rt
                .block_on(commit_overwrite(&sink, &mine, &uuid, input_schema(), rows))
                .unwrap_err(),
        );
    }
    assert_eq!(f.head("main"), head, "nothing was committed");
    assert_eq!(parquet_files(&f.env, false).len(), files);
}

#[test]
fn an_overwrite_is_refused_when_the_other_runs_commit_is_below_the_head() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &by(run(8, 1), 2), vec![range(0, 2)])
        .unwrap();
    // Another sink's commit on top: this sink's newest snapshot is no ref's head.
    let head = f
        .append(&sink, &commit(foreign(), 1), vec![range(2, 3)])
        .unwrap();
    let uuid = f.uuid();
    let mine = by(run(7, 1), 3);
    let out = f.env.rt.block_on(commit_overwrite(
        &sink,
        &mine,
        &uuid,
        input_schema(),
        vec![range(5, 6)],
    ));
    conflict(&out.unwrap_err());
    assert_eq!(f.head("main"), head, "nothing was committed");
}

#[test]
fn another_runs_commit_on_the_base_is_refused_whatever_its_epoch() {
    for theirs in [1, 2, 3] {
        let f = Fixture::new(ixn_schema());
        let sink = f.sink("main");
        let head = f
            .append(&sink, &by(run(8, 1), theirs), vec![range(0, 2)])
            .unwrap();
        let files = parquet_files(&f.env, false).len();
        // No driver's check: the commit loop itself refuses.
        let err = f
            .append(&sink, &by(run(7, 1), 2), vec![range(5, 6)])
            .unwrap_err();
        conflict(&err);
        assert_eq!(f.head("main"), head, "{theirs}: nothing was committed");
        assert_eq!(files_settled_at(&f, files), files, "{theirs}");
        assert_eq!(f.pool.reserved(), 0);
    }
}

#[test]
fn another_runs_commit_landing_in_the_window_is_refused_whatever_its_epoch() {
    for theirs in [2, 3, 4] {
        for overwrite in [false, true] {
            let f = Fixture::new(ixn_schema());
            let sink = f.sink("main");
            let head = f
                .append(&sink, &commit(own(), 1), vec![range(0, 2)])
                .unwrap();
            let other = f.sink("main");
            let landed = staged(&f, || {
                f.append(&other, &by(run(8, 1), theirs), vec![range(2, 4)])
                    .unwrap();
            });
            let id = landed.0.current_snapshot_id();
            let files = parquet_files(&f.env, false).len();
            let fired = in_the_window(&f.catalog, landed);

            let mine = by(run(7, 1), 3);
            let rows = vec![range(5, 6)];
            let uuid = f.uuid();
            let out = if overwrite {
                f.env
                    .rt
                    .block_on(commit_overwrite(&sink, &mine, &uuid, input_schema(), rows))
                    .map(|_| ())
            } else {
                f.env
                    .rt
                    .block_on(sink.append(&mine, "t", head, rows))
                    .map(|_| ())
            };
            conflict(&out.unwrap_err());
            assert!(fired.load(Ordering::SeqCst), "it landed in the window");
            assert_eq!(f.catalog.metadata().current_snapshot_id(), id);
            assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
            assert_eq!(
                files_settled_at(&f, files),
                files,
                "{theirs} {overwrite}: this write's files deleted"
            );
        }
    }
}

#[test]
fn the_lineages_commits_and_commits_without_a_writer_pass() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let first = f
        .append(&sink, &commit(own(), 1), vec![range(0, 1)])
        .unwrap();
    // On a commit without a writer, by a first run.
    let mut version = first;
    // The same run at its next generation, then a run restored from it.
    let restored = SinkLineage::new(run(9, 1)).with_ancestor(run(7, 2));
    let commits = [
        by(run(7, 1), 2),
        by(run(7, 2), 3),
        commit(own(), 4).with_writer(restored.clone()),
    ];
    for (c, at) in commits.iter().zip(1..) {
        let out = f.commit_append(&sink, c, version, vec![range(at, at + 1)]);
        let SinkCommit::Committed { version: v } = out else {
            panic!("not committed: {out:?}");
        };
        version = v;
    }
    // A replay by the lineage is still a replay.
    let replay = commit(own(), 4).with_writer(restored);
    let out = f.commit_append(&sink, &replay, version.clone(), vec![range(8, 9)]);
    assert_eq!(out, SinkCommit::NoOp { version });
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
}
