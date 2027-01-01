// SPDX-License-Identifier: Apache-2.0
//! The writer token of a stream sink's commit ([`SinkFence`]): stored as a table property by
//! an append, an overwrite and a delta, and checked on every attempt's base.

use std::sync::atomic::Ordering;

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    MvCommit, SINK_FENCE, SinkCommit, SinkFence, SinkMark, commit_append, commit_overwrite,
};

use super::mv_race_tests::{in_the_window, staged};
use super::mv_sink_tests::{Fixture, commit, files_settled_at, foreign, own, snapshot_of, summary};
use super::provider_tests::ixn_schema;
use super::sink_tests::{expected, input_schema, parquet_files, range, read_back};

/// The fence of `mark`'s sink in pipeline `pipe`.
fn fence(mark: SinkMark, token: Option<u64>, generation: u64) -> SinkFence {
    SinkFence::new(mark, Some("pipe"), token, generation).unwrap()
}

/// The commit of `epoch` by `mark` under a token.
pub(super) fn fenced(mark: SinkMark, epoch: u64, token: Option<u64>, generation: u64) -> MvCommit {
    commit(mark.clone(), epoch).with_fence(fence(mark, token, generation))
}

pub(super) fn assert_fenced(err: &KrishivError, reason: ErrorClass) {
    assert_eq!(err.error_class(), reason, "{err}");
}

/// The stored text of `own()`'s scope and sink.
pub(super) fn stored(f: &Fixture) -> Option<String> {
    let key = fence(own(), None, 0).property();
    f.catalog.metadata().properties().get(&key).cloned()
}

#[test]
fn an_append_and_an_overwrite_store_the_token_and_name_it_in_the_snapshot() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v = f
        .append(&sink, &fenced(own(), 1, Some(5), 1), vec![range(0, 4)])
        .unwrap();
    let text = fence(own(), Some(5), 1).to_text();
    assert_eq!(stored(&f), Some(text));
    assert_eq!(
        summary(&f.catalog.metadata(), snapshot_of(&v), SINK_FENCE),
        Some(fence(own(), Some(5), 1).to_tag())
    );

    // A full refresh: another query id over the whole table, in the same scope.
    let refresh = fenced(foreign(), 1, Some(6), 1);
    let done = f
        .env
        .rt
        .block_on(commit_overwrite(
            &sink,
            &refresh,
            &f.uuid(),
            input_schema(),
            vec![range(4, 8)],
        ))
        .unwrap();
    assert!(matches!(done, SinkCommit::Committed { .. }), "{done:?}");
    assert_eq!(
        stored(&f),
        Some(fence(foreign(), Some(6), 1).to_text()),
        "one property for the scope and sink"
    );
    assert_eq!(read_back(&f.env, &f.catalog), expected(4..8));

    // The query from before the refresh, a later epoch and generation of it.
    let old = fenced(own(), 9, Some(5), 9);
    let err = f.append(&sink, &old, vec![range(8, 9)]).unwrap_err();
    assert_fenced(&err, ErrorClass::KrishivSinkWriterFencedLowerToken);
    assert_eq!(read_back(&f.env, &f.catalog), expected(4..8));
}

#[test]
fn a_fenced_writer_is_refused_whatever_its_epoch() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &fenced(own(), 2, Some(5), 2), vec![range(0, 4)])
        .unwrap();
    let id = f.catalog.metadata().current_snapshot_id();
    let files = parquet_files(&f.env, false).len();
    for (token, generation, reason) in [
        (Some(4), 9, ErrorClass::KrishivSinkWriterFencedLowerToken),
        (None, 9, ErrorClass::KrishivSinkWriterFencedTokenRequired),
        (Some(5), 1, ErrorClass::KrishivSinkWriterFencedReplaced),
    ] {
        for epoch in [1, 2, 3] {
            let mine = fenced(own(), epoch, token, generation);
            let err = f.append(&sink, &mine, vec![range(4, 8)]).unwrap_err();
            assert_fenced(&err, reason);
        }
    }
    assert_eq!(f.catalog.metadata().current_snapshot_id(), id);
    assert_eq!(files_settled_at(&f, files), files);

    // The next generation, then a new token, whose generations start again.
    f.append(&sink, &fenced(own(), 3, Some(5), 3), vec![range(4, 6)])
        .unwrap();
    f.append(&sink, &fenced(own(), 4, Some(6), 1), vec![range(6, 8)])
        .unwrap();
    assert_eq!(stored(&f), Some(fence(own(), Some(6), 1).to_text()));
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..8));
}

/// A higher token that lands between the read and the commit: the retry reads it.
#[test]
fn a_higher_token_landing_in_the_window_refuses_the_retry() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let other = f.sink("main");
    let landed = staged(&f, || {
        f.append(&other, &fenced(own(), 1, Some(6), 1), vec![range(0, 4)])
            .unwrap();
    });
    let id = landed.0.current_snapshot_id();
    let files = parquet_files(&f.env, false).len();
    let fired = in_the_window(&f.catalog, landed);

    let mine = fenced(own(), 2, Some(5), 1);
    let err = f.append(&sink, &mine, vec![range(4, 8)]).unwrap_err();
    assert_fenced(&err, ErrorClass::KrishivSinkWriterFencedLowerToken);
    assert!(fired.load(Ordering::SeqCst), "it landed in the window");
    assert_eq!(f.catalog.metadata().current_snapshot_id(), id);
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
    assert_eq!(files_settled_at(&f, files), files);
    assert_eq!(f.pool.reserved(), 0);
}

/// The old query's newest snapshot is its own epoch, with its own token: the tag alone would
/// answer `NoOp`. The property of the scope names the higher token of the other query.
#[test]
fn a_replay_and_an_empty_group_are_refused_after_another_query_of_the_scope() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &fenced(own(), 1, Some(5), 1), vec![range(0, 4)])
        .unwrap();
    let head = f
        .append(&sink, &fenced(foreign(), 1, Some(6), 1), vec![range(4, 8)])
        .unwrap();
    let uuid = f.uuid();
    for (epoch, rows) in [(1, vec![range(0, 4)]), (2, vec![])] {
        let mine = fenced(own(), epoch, Some(5), 1);
        let done = commit_append(&sink, &mine, head.clone(), &uuid, rows);
        let err = f.env.rt.block_on(done).unwrap_err();
        assert_fenced(&err, ErrorClass::KrishivSinkWriterFencedLowerToken);
    }
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..8));
}
