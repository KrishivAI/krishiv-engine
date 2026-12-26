// SPDX-License-Identifier: Apache-2.0
//! A commit whose history was expired before its outcome was known: this write's snapshot may be
//! among the expired ones, so its absence proves nothing
//! (`KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN`, no file deleted), for an append too.

use iceberg::TableUpdate;
use krishiv_common::error::ErrorClass;

use super::commit_tests::{Case, Fault, Foreign, INIT, MINE, OURS, When, case, exists};
use super::validate::history_complete;

/// Another writer's `expire_snapshots` removes `ids`.
fn expire(ids: Vec<i64>) -> Foreign {
    Box::new(move |_| {
        Box::pin(async move {
            (
                vec![],
                vec![TableUpdate::RemoveSnapshots { snapshot_ids: ids }],
            )
        })
    })
}

fn chain(links: &[(i64, Option<i64>)]) -> impl Fn(i64) -> Option<Option<i64>> + '_ {
    move |id| links.iter().find(|(i, _)| *i == id).map(|(_, p)| *p)
}

/// The write ends unknown, naming its write id, with every file kept and no second request.
fn assert_unknown(c: &mut Case) {
    let e = c.run().unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitStateUnknown,
        "{e}"
    );
    assert!(e.message().contains("is not complete"), "{e}");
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
