// SPDX-License-Identifier: Apache-2.0
//! Tests of the walk and of every row of the decision table.

use std::collections::HashMap;

use super::*;

/// A branch: each snapshot's id, its parent and its mark.
fn history(nodes: &[(i64, Option<i64>, Option<u64>)]) -> impl Fn(i64) -> Option<Node> {
    let nodes: HashMap<i64, Node> = nodes
        .iter()
        .map(|&(id, parent, mark)| (id, Node { parent, mark }))
        .collect();
    move |id| nodes.get(&id).copied()
}

fn intent(base: Option<i64>, landed_through: Landed, first: u64) -> TableIntent {
    TableIntent {
        uuid: "t".into(),
        branch: "main".into(),
        base,
        landed_through,
        first,
    }
}

fn result(landed: Landed, end: End) -> Walk {
    Walk { landed, end }
}

fn id(group: u64) -> IntentId {
    IntentId {
        group,
        generation: 1,
        n: 0,
    }
}

fn known(intent: Option<(u64, &TableIntent)>) -> Known<'_> {
    Known {
        intent: intent.map(|(group, i)| (id(group), i)),
        floor: None,
        closed: false,
        deferred: false,
    }
}

fn tried(epoch: u64) -> Section {
    Section {
        epoch,
        unsent: false,
    }
}

#[test]
fn a_walk_without_an_intent_reads_the_newest_mark() {
    let node = history(&[(1, None, None), (2, Some(1), Some(4)), (3, Some(2), None)]);
    let at = |head| walk(head, None, &node);
    assert_eq!(at(Some(3)), result(Landed::Epoch(4), End::NoIntent));
    assert_eq!(at(Some(1)), result(Landed::None, End::NoIntent));
    assert_eq!(at(None), result(Landed::None, End::NoIntent));
    let expired = history(&[(3, Some(2), None)]);
    let found = walk(Some(3), None, expired);
    assert_eq!(found, result(Landed::Unknown, End::Gap));
}

#[test]
fn a_walk_stops_at_the_base_of_the_intent() {
    // 2 is the base; 3 is another writer's commit, 4 is a commit of the attempt.
    let node = history(&[
        (1, None, Some(3)),
        (2, Some(1), None),
        (3, Some(2), None),
        (4, Some(3), Some(8)),
    ]);
    let i = intent(Some(2), Landed::Epoch(3), 7);
    let at = |head| walk(Some(head), Some(&i), &node);
    assert_eq!(at(4), result(Landed::Epoch(8), End::AfterBase));
    assert_eq!(at(3), result(Landed::Epoch(3), End::Base));
    assert_eq!(at(2), result(Landed::Epoch(3), End::Base));
    // Rolled back behind the base.
    assert_eq!(at(1), result(Landed::Epoch(3), End::BehindBase));
}

#[test]
fn the_mark_of_the_base_is_not_a_commit_of_the_attempt() {
    let node = history(&[(1, None, Some(5))]);
    let i = intent(Some(1), Landed::Epoch(5), 6);
    let found = walk(Some(1), Some(&i), &node);
    assert_eq!(found, result(Landed::Epoch(5), End::Base));
}

#[test]
fn an_expired_base_still_ends_the_walk() {
    let node = history(&[(3, Some(2), None)]);
    let i = intent(Some(2), Landed::Epoch(5), 6);
    let found = walk(Some(3), Some(&i), &node);
    assert_eq!(found, result(Landed::Epoch(5), End::Base));
    // A gap before the base says nothing, whatever the intent recorded.
    let i = intent(Some(1), Landed::Epoch(5), 6);
    let found = walk(Some(3), Some(&i), &node);
    assert_eq!(found, result(Landed::Unknown, End::Gap));
}

#[test]
fn a_table_without_snapshots_has_the_root_as_its_base() {
    let node = history(&[(1, None, None), (2, Some(1), Some(6))]);
    let i = intent(None, Landed::None, 6);
    let at = |head| walk(head, Some(&i), &node);
    assert_eq!(at(None), result(Landed::None, End::Base));
    assert_eq!(at(Some(1)), result(Landed::None, End::Base));
    assert_eq!(at(Some(2)), result(Landed::Epoch(6), End::AfterBase));
}

#[test]
fn a_branch_without_the_base_is_behind_it() {
    let node = history(&[(1, None, None)]);
    let i = intent(Some(9), Landed::Epoch(3), 7);
    let found = walk(Some(1), Some(&i), &node);
    assert_eq!(found, result(Landed::Unknown, End::BehindBase));
}

#[test]
fn row_1_a_landed_section_is_dropped() {
    let i = intent(Some(1), Landed::Epoch(5), 6);
    // Also when the group is closed, and when no request was sent.
    let closed = Known {
        closed: true,
        ..known(Some((8, &i)))
    };
    let at = result(Landed::Epoch(5), End::Base);
    assert_eq!(closed.decide(at, tried(5)), Action::Drop);
    let unsent = Section {
        epoch: 4,
        unsent: true,
    };
    assert_eq!(known(None).decide(at, unsent), Action::Drop);
}

#[test]
fn row_2_a_closed_group_that_is_gone_was_rolled_back() {
    let i = intent(Some(1), Landed::Epoch(5), 6);
    let closed = Known {
        closed: true,
        ..known(Some((8, &i)))
    };
    let at = result(Landed::Epoch(5), End::Base);
    assert_eq!(closed.decide(at, tried(6)), Action::LostMark);
    assert_eq!(closed.decide(at, tried(8)), Action::LostMark);
    // A later group goes on, and records that the closed one is decided.
    assert_eq!(closed.decide(at, tried(9)), Action::Commit);
    assert_eq!(closed.landed_through(at), Landed::Epoch(8));
    // A deferred file explains why a closed group is not in the table.
    let deferred = Known {
        deferred: true,
        ..closed
    };
    assert_eq!(deferred.decide(at, tried(6)), Action::Commit);
    assert_eq!(deferred.landed_through(at), Landed::Epoch(5));
    // An open group did not land.
    let open = known(Some((8, &i)));
    assert_eq!(open.decide(at, tried(6)), Action::Commit);
    assert_eq!(open.landed_through(at), Landed::Epoch(5));
}

#[test]
fn row_2_holds_behind_the_base() {
    let i = intent(Some(9), Landed::Epoch(5), 6);
    let closed = Known {
        closed: true,
        ..known(Some((8, &i)))
    };
    for landed in [Landed::Epoch(5), Landed::Unknown] {
        let at = result(landed, End::BehindBase);
        assert_eq!(closed.decide(at, tried(7)), Action::LostMark);
        assert_eq!(closed.landed_through(at), Landed::Epoch(8));
    }
}

#[test]
fn row_3_a_section_above_the_landed_epoch_is_committed() {
    let above = result(Landed::Epoch(5), End::NoIntent);
    assert_eq!(known(None).decide(above, tried(6)), Action::Commit);
    let nothing = result(Landed::None, End::NoIntent);
    assert_eq!(known(None).decide(nothing, tried(0)), Action::Commit);
}

#[test]
fn row_4_a_section_that_was_not_tried_is_committed() {
    let gap = result(Landed::Unknown, End::Gap);
    let unsent = Section {
        epoch: 7,
        unsent: true,
    };
    assert_eq!(known(None).decide(gap, unsent), Action::Commit);
    let i = intent(Some(1), Landed::Unknown, 5);
    let floor = |floor, intent| Known {
        floor,
        ..known(intent)
    };
    // Above the floor, and above the group of the newest intent.
    assert_eq!(
        floor(Some(Floor::Group(4)), None).decide(gap, tried(7)),
        Action::Commit
    );
    let newer = floor(Some(Floor::Group(4)), Some((6, &i)));
    assert_eq!(newer.decide(gap, tried(7)), Action::Commit);
    // No group was tried yet, and the first one has the number 0.
    let start = floor(Some(Floor::Start), None);
    assert_eq!(start.decide(gap, tried(0)), Action::Commit);
    let zero = floor(Some(Floor::Group(0)), None);
    assert_eq!(zero.decide(gap, tried(0)), Action::LostMark);
    assert_eq!(zero.decide(gap, tried(1)), Action::Commit);
    // Each of these may have been tried.
    for known in [
        floor(None, None),
        floor(Some(Floor::Group(7)), None),
        floor(Some(Floor::Group(4)), Some((7, &i))),
        floor(None, Some((6, &i))),
    ] {
        assert_eq!(known.decide(gap, tried(7)), Action::LostMark);
    }
}

#[test]
fn row_5_an_attempt_that_did_not_land_is_repeated() {
    let i = intent(Some(1), Landed::Unknown, 5);
    let at = result(Landed::Unknown, End::Base);
    let known = known(Some((8, &i)));
    assert_eq!(known.decide(at, tried(5)), Action::Commit);
    assert_eq!(known.decide(at, tried(8)), Action::Commit);
    // The intent says nothing about an epoch before its first.
    assert_eq!(known.decide(at, tried(4)), Action::LostMark);
}

#[test]
fn row_6_the_rest_is_a_lost_mark() {
    let i = intent(Some(1), Landed::Epoch(3), 5);
    let gap = result(Landed::Unknown, End::Gap);
    let known = known(Some((8, &i)));
    assert_eq!(known.decide(gap, tried(6)), Action::LostMark);
    assert_eq!(known.landed_through(gap), Landed::Unknown);
}

/// A group lands, its answer is lost, and the replay after a takeover finds it, with any number
/// of other commits before and after it, and with old snapshots expired.
#[test]
fn a_replay_never_commits_twice() {
    for others_before in 0..3_i64 {
        for others_after in 0..3_i64 {
            let ours = others_before + 1;
            let head = ours + others_after;
            let nodes: Vec<_> = (0..=head)
                .map(|n| (n, (n > 0).then(|| n - 1), (n == ours).then_some(7)))
                .collect();
            let i = intent(Some(0), Landed::Unknown, 6);
            for expired in 0..=nodes.len() {
                let node = history(&nodes[expired..]);
                let at = walk(Some(head), Some(&i), node);
                for closed in [false, true] {
                    let known = Known {
                        closed,
                        ..known(Some((7, &i)))
                    };
                    for epoch in [6, 7] {
                        let action = known.decide(at, tried(epoch));
                        assert_ne!(action, Action::Commit, "{nodes:?}, {expired} expired");
                    }
                }
            }
        }
    }
}
