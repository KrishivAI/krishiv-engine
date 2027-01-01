// SPDX-License-Identifier: Apache-2.0
//! A commit whose history was expired before its outcome was known: this write's snapshot may be
//! among the expired ones, so its absence proves nothing
//! (`KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN`, no file deleted), for an append too.

use iceberg::TableUpdate;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{SINK_WRITER, SinkLineage};

use super::commit_tests::{
    Case, Fault, Foreign, INIT, MINE, OURS, When, case, exists, foreign_with,
};
use super::mv_sink_tests::own;
use super::mv_writer_tests::run;
use super::validate::{Validation, history_complete};

/// Another writer's `expire_snapshots` removes `ids`.
pub(super) fn expire(ids: Vec<i64>) -> Foreign {
    Box::new(move |_| {
        Box::pin(async move {
            (
                vec![],
                vec![TableUpdate::RemoveSnapshots { snapshot_ids: ids }],
            )
        })
    })
}

/// A foreign append to `main` with the snapshot-summary entries `extra`.
fn foreign_summarised(
    c: &Case,
    name: &str,
    id: i64,
    extra: Vec<(&'static str, String)>,
) -> Foreign {
    let (env, clock, base) = (&c.env, &c.clock, &c.base);
    foreign_with(env, clock, base, name, id, "main", None, None, extra)
}

fn chain(links: &[(i64, Option<i64>)]) -> impl Fn(i64) -> Option<Option<i64>> + '_ {
    move |id| links.iter().find(|(i, _)| *i == id).map(|(_, p)| *p)
}

/// The write ends unknown, naming its write id, with every file kept and no second request.
fn assert_unknown(c: &mut Case) {
    let e = c.run().unwrap_err();
    assert_unknown_error(c, &e);
}

pub(super) fn assert_unknown_error(c: &Case, e: &KrishivError) {
    assert!(e.message().contains("is not complete"), "{e}");
    assert_sent_once_and_kept(c, e);
}

/// The write ended as unknown after one request and kept every file it wrote.
pub(super) fn assert_sent_once_and_kept(c: &Case, e: &KrishivError) {
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitStateUnknown,
        "{e}"
    );
    assert!(e.message().contains("w-ours"), "{e}");
    assert_eq!(c.cat.requests(), 1);
    assert!(exists(&c.list(1)) && exists(&c.manifest()) && exists(&c.data()));
}

/// The commit landed, its answer was lost, another append followed and this write's snapshot was
/// expired: sending the append again would publish its rows twice.
#[test]
fn an_own_commit_expired_after_a_lost_answer_is_unknown() {
    let mut c = case();
    c.cat.script(&[Fault::LostResponse]);
    c.cat
        .on(When::AfterRequest(1), c.foreign("f.parquet", 901, "main"));
    c.cat.on(When::AfterRequest(1), expire(vec![OURS]));
    assert_unknown(&mut c);
    // This write's rows are in the table once, through the other append's manifest list.
    c.check(&[INIT, MINE, "901|1|f.parquet"]);
}

/// The same for a sink, with the other append made by another run of it: the gap is reported before
/// the other run, since "another writer committed" would say that this commit did not land.
#[test]
fn a_gap_in_the_history_is_unknown_before_another_run_is_a_conflict() {
    let mut c = case();
    let mut theirs = own().iceberg_summary(2).to_vec();
    theirs.push((SINK_WRITER, run(8, 1).to_text()));
    c.cat.script(&[Fault::LostResponse]);
    c.cat.on(
        When::AfterRequest(1),
        foreign_summarised(&c, "f.parquet", 901, theirs),
    );
    c.cat.on(When::AfterRequest(1), expire(vec![OURS]));
    let e = c
        .run_validated(&Validation {
            own_mark: Some((own(), 1)),
            writer: Some(SinkLineage::new(run(7, 1))),
            ..Validation::none()
        })
        .unwrap_err();
    assert_unknown_error(&c, &e);
}

/// The same after a conflict: the request may have been delivered twice, the first time applied.
#[test]
fn a_conflict_with_a_gap_in_the_history_is_unknown() {
    let mut c = case();
    c.cat
        .on(When::BeforeRequest(1), c.foreign("f.parquet", 901, "main"));
    c.cat
        .on(When::BeforeRequest(1), c.foreign("g.parquet", 902, "main"));
    c.cat.on(When::BeforeRequest(1), expire(vec![901]));
    assert_unknown(&mut c);
}

/// Another append won and nothing was expired: the walk shows every snapshot since the base, so
/// this append is sent again on top of it.
#[test]
fn a_whole_history_is_rebased_on() {
    let mut c = case();
    c.cat
        .on(When::BeforeRequest(1), c.foreign("f.parquet", 901, "main"));
    let m = c.run().unwrap();
    assert_eq!(m.current_snapshot_id(), Some(OURS));
    c.check(&[INIT, MINE, "901|1|f.parquet"]);
}

/// The pure rule over parent chains.
#[test]
fn a_history_is_whole_when_the_walk_meets_the_base_or_its_line() {
    let links = &[(1, None), (2, Some(1)), (3, Some(2)), (4, Some(3))];
    assert!(history_complete(Some(4), Some(2), chain(links)));
    assert!(history_complete(Some(2), Some(2), chain(links)));
    assert!(history_complete(Some(4), None, chain(links)));
    // Rolled back to an ancestor of the base, and on from there.
    assert!(history_complete(Some(1), Some(2), chain(links)));
    let rolled = &[(1, None), (2, Some(1)), (5, Some(1)), (6, Some(5))];
    assert!(history_complete(Some(6), Some(2), chain(rolled)));
    // The base expired, still named as a parent.
    let base_gone = &[(3, Some(2)), (4, Some(3))];
    assert!(history_complete(Some(4), Some(2), chain(base_gone)));
    // A snapshot between was expired, its id kept or cut from its child.
    let gap = &[(1, None), (2, Some(1)), (4, Some(3))];
    assert!(!history_complete(Some(4), Some(2), chain(gap)));
    let cut = &[(1, None), (2, Some(1)), (4, None)];
    assert!(!history_complete(Some(4), Some(2), chain(cut)));
    // From an empty table the walk must reach a first snapshot.
    assert!(!history_complete(Some(4), None, chain(gap)));
    // The branch is gone: its base must still be listed.
    assert!(history_complete(None, Some(2), chain(links)));
    assert!(!history_complete(None, Some(9), chain(links)));
    assert!(history_complete(None, None, chain(links)));
    // A cycle ends.
    let cycle = &[(1, Some(2)), (2, Some(1))];
    assert!(!history_complete(Some(1), Some(7), chain(cycle)));
}
