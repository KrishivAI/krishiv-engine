// SPDX-License-Identifier: Apache-2.0
//! Tests of an overwrite that depends on the table as it was seen (`MvCommit::with_seen`), on `mv_sink_tests`' fixture:
//! a commit of another sink after the head seen refuses it, found at the load or landing in the window, and leaves the
//! other sink's rows and no file; one before that head does not, nor the sink's own lower epoch, nor a commit without a
//! mark; a history without the head seen refuses; a replay is found before the check.

use std::sync::atomic::Ordering;

use arrow_array::RecordBatch;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{MvTable as _, SinkCommit, TableSeen, TableVersion, commit_overwrite};
use krishiv_exec::planner::TableProvider as _;
use krishiv_exec::testing::Batches;
use krishiv_types::batch::Batch;

use super::mv::IcebergMvTable;
use super::mv_race_tests::{in_the_window, staged};
use super::mv_sink_tests::{Fixture, commit, files_settled_at, foreign, own};
use super::provider_tests::ixn_schema;
use super::sink_tests::{
    expected, input_schema, parquet_files, provider, range, read_back, request, run,
};

fn seen(f: &Fixture, sink: &IcebergMvTable) -> TableSeen {
    f.env.rt.block_on(sink.seen(&own())).unwrap()
}

/// The sink's overwrite of `epoch`, decided on `head`.
fn overwrite(
    f: &Fixture,
    sink: &IcebergMvTable,
    epoch: u64,
    head: TableVersion,
    rows: Vec<RecordBatch>,
) -> Result<SinkCommit, KrishivError> {
    let uuid = f.uuid();
    let commit = commit(own(), epoch).with_seen(head);
    f.env
        .rt
        .block_on(commit_overwrite(sink, &commit, &uuid, input_schema(), rows))
}

fn refused(result: Result<SinkCommit, KrishivError>, why: &str) {
    let error = result.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{error}"
    );
    assert!(error.to_string().contains(why), "{error}");
}

fn committed(result: Result<SinkCommit, KrishivError>) {
    let done = result.unwrap();
    assert!(matches!(done, SinkCommit::Committed { .. }), "{done:?}");
}

#[test]
fn the_head_and_the_newest_own_commit_come_from_one_load() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let empty = seen(&f, &sink);
    assert_eq!(empty.head, f.head("main"));
    assert_eq!(empty.newest_own, None);

    f.append(&sink, &commit(own(), 4), vec![range(0, 2)])
        .unwrap();
    let theirs = f
        .append(&sink, &commit(foreign(), 9), vec![range(2, 3)])
        .unwrap();
    let now = seen(&f, &sink);
    assert_eq!(now.head, theirs);
    assert_eq!(now.newest_own.unwrap().epoch, 4);
}

#[test]
fn a_commit_of_another_sink_after_the_head_seen_refuses() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let head = seen(&f, &sink).head;
    let theirs = f
        .append(&f.sink("main"), &commit(foreign(), 1), vec![range(10, 12)])
        .unwrap();
    let files = parquet_files(&f.env, false).len();

    // Not because of its epoch: that is above the other one's.
    let done = overwrite(&f, &sink, 7, head, vec![range(20, 21)]);
    refused(done, "committed to the table after this write was decided");
    assert_eq!(f.head("main"), theirs);
    assert_eq!(read_back(&f.env, &f.catalog), expected([0, 1, 10, 11]));
    assert_eq!(files_settled_at(&f, files), files);
}

#[test]
fn a_first_commit_of_another_sink_refuses_a_write_decided_on_the_empty_table() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = seen(&f, &sink).head;
    let theirs = f
        .append(&f.sink("main"), &commit(foreign(), 1), vec![range(10, 12)])
        .unwrap();
    let done = overwrite(&f, &sink, 1, head, vec![range(20, 21)]);
    refused(done, "committed to the table after this write was decided");
    assert_eq!(f.head("main"), theirs);
}

#[test]
fn a_commit_of_another_sink_landing_in_the_window_refuses() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let head = seen(&f, &sink).head;
    let other = f.sink("main");
    let landed = staged(&f, || {
        f.append(&other, &commit(foreign(), 1), vec![range(10, 12)])
            .unwrap();
    });
    let files = parquet_files(&f.env, false).len();
    let fired = in_the_window(&f.catalog, landed);

    let done = overwrite(&f, &sink, 2, head, vec![range(20, 21)]);
    assert!(fired.load(Ordering::SeqCst), "it landed in the window");
    refused(done, "committed to the table after this write was decided");
    assert_eq!(read_back(&f.env, &f.catalog), expected([0, 1, 10, 11]));
    assert_eq!(files_settled_at(&f, files), files);
}

#[test]
fn what_came_before_the_head_seen_does_not_refuse() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&f.sink("main"), &commit(foreign(), 9), vec![range(0, 2)])
        .unwrap();
    let head = seen(&f, &sink).head;
    committed(overwrite(&f, &sink, 1, head, vec![range(20, 21)]));
    assert_eq!(read_back(&f.env, &f.catalog), expected([20]));
}

#[test]
fn a_lower_epoch_of_the_sink_itself_does_not_refuse() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = seen(&f, &sink).head;
    f.append(&f.sink("main"), &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    committed(overwrite(&f, &sink, 2, head, vec![range(20, 21)]));
    assert_eq!(read_back(&f.env, &f.catalog), expected([20]));
}

#[test]
fn a_commit_without_a_mark_does_not_refuse() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let head = seen(&f, &sink).head;
    let plain = provider(&f.env, &f.catalog.location(), &f.catalog);
    let input = Batches::new(input_schema(), vec![Batch::new(range(5, 6))]);
    let (out, _pool, _runner) = run(&f.env, plain.writer(&request(None)).unwrap(), input, None);
    out.unwrap();
    assert_ne!(f.head("main"), head);
    committed(overwrite(&f, &sink, 2, head, vec![range(20, 21)]));
    assert_eq!(read_back(&f.env, &f.catalog), expected([20]));
}

#[test]
fn a_history_without_the_head_seen_refuses() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let before = f.catalog.state();
    f.append(&sink, &commit(own(), 2), vec![range(2, 3)])
        .unwrap();
    let head = seen(&f, &sink).head;
    f.catalog.restore(before);
    let done = overwrite(&f, &sink, 3, head, vec![range(20, 21)]);
    refused(done, "no longer in the branch's history");
    assert_eq!(read_back(&f.env, &f.catalog), expected([0, 1]));
}

#[test]
fn a_replay_is_found_before_the_check() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = seen(&f, &sink).head;
    committed(overwrite(&f, &sink, 1, head.clone(), vec![range(0, 2)]));
    f.append(&f.sink("main"), &commit(foreign(), 1), vec![range(10, 12)])
        .unwrap();
    let again = overwrite(&f, &sink, 1, head, vec![range(0, 2)]).unwrap();
    assert!(matches!(again, SinkCommit::NoOp { .. }), "{again:?}");
}
