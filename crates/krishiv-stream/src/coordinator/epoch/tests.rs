// SPDX-License-Identifier: Apache-2.0
//! The epoch state machine (S2 R11, R15): T14, T16 and the ended-task rules.

use krishiv_exec::exchange::stream::MAX_QUEUED_BARRIERS;
use std::sync::Arc;

use krishiv_types::stream::{
    EpochId, SinkId, SourceId, SourceOffset, SourceSplit, SplitId, TaskId,
};

use super::{AckOutcome, DropCounts, Dropped, EpochPhase, EpochTracker};
use crate::ack::BarrierAck;
use crate::sink::{PreparedTxn, TxnPayload};
use crate::source::ReadUnit;
use crate::task::AckKind;

const GEN: u32 = 3;

fn task(partition: u32) -> TaskId {
    TaskId {
        fragment: 0,
        partition,
    }
}

fn ack(epoch: u64, partition: u32) -> BarrierAck {
    BarrierAck {
        epoch: EpochId(epoch),
        generation: GEN,
        task: task(partition),
        source_positions: Vec::new(),
        event_time: Vec::new(),
        watermarks: Vec::new(),
        split_watermarks: Vec::new(),
        ended_splits: Vec::new(),
        new_splits: Vec::new(),
        state: Vec::new(),
        prepared: Vec::new(),
        rows_in: 0,
        rows_out: 0,
        late_rows: Vec::new(),
        key_load: Vec::new(),
        future_rows: Vec::new(),
        bad_records: 0,
        source_gaps: Vec::new(),
        source_requests: Vec::new(),
    }
}

fn split(name: &str) -> SourceSplit {
    SourceSplit {
        source: SourceId(0),
        split: SplitId::new(name),
    }
}

fn unit(name: &str) -> ReadUnit {
    ReadUnit {
        split: SplitId::new(name),
        index: 0,
        version: 1,
        descriptor: Arc::from(Vec::new()),
    }
}

fn off(n: u8) -> SourceOffset {
    SourceOffset {
        version: 1,
        bytes: Arc::from(vec![n]),
    }
}

fn txn(epoch: u64) -> PreparedTxn {
    PreparedTxn {
        sink_id: SinkId::default_single(),
        epoch: EpochId(epoch),
        generation: GEN,
        format_version: 1,
        has_file_actions: false,
        payload: TxnPayload::None,
    }
}

fn taken(complete: bool) -> AckOutcome {
    AckOutcome::Taken { complete }
}

fn class(err: &krishiv_common::error::KrishivError) -> String {
    err.error_class().name().to_string()
}

/// Opens and injects `epoch` for tasks 0 and 1.
fn start(t: &mut EpochTracker, epoch: u64, checkpoint: bool) {
    t.open(EpochId(epoch), checkpoint).unwrap();
    t.inject(EpochId(epoch), [task(0), task(1)]).unwrap();
}

/// Acks `epoch` from tasks 0 and 1 and aligns it.
fn finish_acks(t: &mut EpochTracker, epoch: u64) {
    t.ack(ack(epoch, 0), AckKind::Barrier).unwrap();
    assert_eq!(t.ack(ack(epoch, 1), AckKind::Barrier).unwrap(), taken(true));
    t.align(EpochId(epoch)).unwrap();
}

#[test]
fn phases_run_in_order_and_non_checkpoint_epochs_end_aligned() {
    let mut t = EpochTracker::new(GEN, 2);
    start(&mut t, 0, false);
    assert_eq!(t.phase(EpochId(0)), Some(EpochPhase::Injected));
    finish_acks(&mut t, 0);
    assert_eq!(t.phase(EpochId(0)), Some(EpochPhase::Aligned));
    let err = t.durable(EpochId(0)).unwrap_err();
    assert_eq!(class(&err), "INTERNAL_ERROR");

    start(&mut t, 1, true);
    finish_acks(&mut t, 1);
    t.durable(EpochId(1)).unwrap();
    t.committed(EpochId(1)).unwrap();
    assert_eq!(t.phase(EpochId(1)), Some(EpochPhase::Committed));
    t.forget_through(EpochId(1)).unwrap();
    assert_eq!(t.phase(EpochId(0)), None);
    // The next epoch after a forgotten one opens in order.
    t.open(EpochId(2), false).unwrap();
}

#[test]
fn steps_out_of_order_are_internal_errors() {
    let mut t = EpochTracker::new(GEN, 2);
    t.open(EpochId(5), true).unwrap();
    assert!(t.open(EpochId(7), true).is_err(), "a skipped epoch");
    t.open(EpochId(6), true).unwrap();
    assert!(t.inject(EpochId(6), [task(0)]).is_err(), "6 before 5");
    t.inject(EpochId(5), [task(0)]).unwrap();
    t.inject(EpochId(6), [task(0)]).unwrap();
    assert!(t.align(EpochId(5)).is_err(), "no ack yet");
    t.ack(ack(5, 0), AckKind::Barrier).unwrap();
    t.ack(ack(6, 0), AckKind::Barrier).unwrap();
    assert!(t.align(EpochId(6)).is_err(), "6 aligned before 5");
    t.align(EpochId(5)).unwrap();
    t.align(EpochId(6)).unwrap();
    assert!(t.durable(EpochId(6)).is_err(), "6 durable before 5");
    t.durable(EpochId(5)).unwrap();
    t.durable(EpochId(6)).unwrap();
    assert!(t.forget_through(EpochId(5)).is_err(), "5 is not committed");
    assert!(t.committed(EpochId(7)).is_err(), "7 has no record");
    // One lake commit at 6 closes the group (.., 6]: 5 is committed with it.
    t.committed(EpochId(6)).unwrap();
    assert_eq!(t.phase(EpochId(5)), Some(EpochPhase::Committed));
    assert!(t.committed(EpochId(6)).is_err(), "6 is already committed");
    t.forget_through(EpochId(6)).unwrap();
    assert!(t.forget_through(EpochId(9)).is_err(), "9 never opened");

    // Acks no epoch waits for.
    let mut t = EpochTracker::new(GEN, 2);
    t.open(EpochId(0), false).unwrap();
    for (bad, why) in [
        (ack(0, 0), "epoch 0 not injected"),
        (ack(4, 0), "epoch 4 has no record"),
    ] {
        let err = t.ack(bad, AckKind::Barrier).unwrap_err();
        assert_eq!(class(&err), "INTERNAL_ERROR", "{why}");
    }
    t.inject(EpochId(0), [task(0)]).unwrap();
    let err = t.ack(ack(0, 9), AckKind::Barrier).unwrap_err();
    assert!(err.to_string().contains("does not wait for it"), "{err}");
}

/// T14: acks reordered, duplicated across generations, an equal and a different repeat after the
/// epoch finished (R11).
#[test]
fn t14_reordered_duplicated_and_repeated_acks() {
    let mut t = EpochTracker::new(GEN, 2);
    start(&mut t, 0, false);
    start(&mut t, 1, false);
    // Reordered: epoch 1's acks come first, task 1 before task 0.
    assert_eq!(t.ack(ack(1, 1), AckKind::Barrier).unwrap(), taken(false));
    assert_eq!(t.ack(ack(1, 0), AckKind::Barrier).unwrap(), taken(true));
    assert!(t.align(EpochId(1)).is_err(), "epoch 0 is not aligned");
    // Another generation's copy of an ack is dropped, newer or older.
    for generation in [GEN - 1, GEN + 1] {
        let mut stale = ack(0, 1);
        stale.generation = generation;
        stale.rows_in = 99;
        assert_eq!(
            t.ack(stale, AckKind::Barrier).unwrap(),
            AckOutcome::Dropped(Dropped::OtherGeneration)
        );
    }
    assert!(!t.all_acked(EpochId(0)));
    finish_acks(&mut t, 0);
    t.align(EpochId(1)).unwrap();

    // After the epoch finished: an equal repeat is dropped, a different one is an error.
    assert_eq!(
        t.ack(ack(1, 0), AckKind::Barrier).unwrap(),
        AckOutcome::Dropped(Dropped::Repeat)
    );
    let mut different = ack(1, 0);
    different.rows_out = 7;
    let err = t.ack(different, AckKind::Barrier).unwrap_err();
    assert_eq!(class(&err), "INTERNAL_ERROR");
    // The same ack under the other kind differs too.
    assert!(t.ack(ack(1, 0), AckKind::Ended).is_err());

    t.forget_through(EpochId(1)).unwrap();
    assert_eq!(
        t.ack(ack(0, 0), AckKind::Barrier).unwrap(),
        AckOutcome::Dropped(Dropped::Forgotten)
    );
    assert_eq!(
        t.dropped(),
        DropCounts {
            other_generation: 2,
            repeat: 1,
            forgotten: 1,
        }
    );
}

/// T16: `maxInFlightCheckpoints` 1 with `commitEveryCheckpoints` 3 makes progress: a durable epoch
/// waiting only for its group's lake commit does not count (R11).
#[test]
fn t16_one_in_flight_checkpoint_with_groups_of_three_makes_progress() {
    let mut t = EpochTracker::new(GEN, 1);
    let commit_every = 3;
    let mut waiting_for_commit = Vec::new();
    for e in 0..9 {
        t.open(EpochId(e), true).unwrap();
        // Earlier epochs of the group are durable, waiting for the commit: they do not count.
        assert!(t.may_inject(), "epoch {e} blocked");
        t.inject(EpochId(e), [task(0), task(1)]).unwrap();
        assert_eq!(t.in_flight_checkpoints(), 1);
        finish_acks(&mut t, e);
        assert_eq!(t.in_flight_checkpoints(), 1, "aligned, not durable");
        t.durable(EpochId(e)).unwrap();
        assert_eq!(t.in_flight_checkpoints(), 0);
        waiting_for_commit.push(e);
        if waiting_for_commit.len() == commit_every {
            for c in waiting_for_commit.drain(..) {
                t.committed(EpochId(c)).unwrap();
            }
        }
    }
    assert_eq!(t.phase(EpochId(8)), Some(EpochPhase::Committed));
}

#[test]
fn the_checkpoint_bound_holds_the_next_checkpoint_only() {
    let mut t = EpochTracker::new(GEN, 1);
    start(&mut t, 0, true);
    t.open(EpochId(1), true).unwrap();
    assert!(!t.may_inject(), "a second checkpoint in flight");
    let err = t.inject(EpochId(1), [task(0)]).unwrap_err();
    assert!(err.to_string().contains("past a bound"), "{err}");
    assert_eq!(
        t.is_checkpoint(EpochId(1)),
        Some(true),
        "the record keeps checkpoint = true"
    );
    finish_acks(&mut t, 0);
    assert!(!t.may_inject(), "aligned is still in flight");
    t.durable(EpochId(0)).unwrap();
    assert!(t.may_inject());

    // A non-checkpoint epoch is not held by checkpoints in flight.
    let mut t = EpochTracker::new(GEN, 1);
    start(&mut t, 0, true);
    t.open(EpochId(1), false).unwrap();
    assert!(t.may_inject());
}

#[test]
fn at_most_max_queued_barriers_epochs_wait_for_alignment() {
    let mut t = EpochTracker::new(GEN, 1);
    let limit = u64::try_from(MAX_QUEUED_BARRIERS).unwrap();
    for e in 0..limit {
        start(&mut t, e, false);
    }
    t.open(EpochId(limit), false).unwrap();
    assert_eq!(t.queued_barriers(), MAX_QUEUED_BARRIERS);
    assert!(!t.may_inject());
    finish_acks(&mut t, 0);
    assert!(t.may_inject());
    assert!(!EpochTracker::new(GEN, 1).may_inject(), "nothing open");
}

/// R15: an ended task's last ack is its ack of the epoch it was in; later epochs do not wait for
/// it; its prepared txns go once, into the first checkpoint from that epoch on.
#[test]
fn an_ended_task_is_not_waited_for_and_its_txns_go_once() {
    let mut t = EpochTracker::new(GEN, 2);
    start(&mut t, 0, false);
    start(&mut t, 1, false);
    let mut last = ack(0, 1);
    last.prepared = vec![txn(0)];
    last.rows_in = 5;
    assert_eq!(t.ack(last.clone(), AckKind::Ended).unwrap(), taken(false));
    // Epoch 1 was injected already: it stops waiting for task 1.
    assert_eq!(t.ack(ack(1, 0), AckKind::Barrier).unwrap(), taken(true));
    assert_eq!(t.ack(ack(0, 0), AckKind::Barrier).unwrap(), taken(true));
    t.align(EpochId(0)).unwrap();
    t.align(EpochId(1)).unwrap();
    // Later epochs, injected with every task, leave it out too.
    start(&mut t, 2, true);
    assert_eq!(t.ack(ack(2, 0), AckKind::Barrier).unwrap(), taken(true));
    let err = t.ack(ack(2, 1), AckKind::Barrier).unwrap_err();
    assert!(err.to_string().contains("does not wait for it"), "{err}");
    t.align(EpochId(2)).unwrap();
    assert_eq!(t.ended()[&task(1)].ack, last, "carried into every manifest");

    // Epochs 0 and 1 are no checkpoints: checkpoint 2 holds the txn, the same on a retried write.
    let carried = |t: &EpochTracker, e: u64| t.carried_acks(EpochId(e), |_, _| true);
    assert_eq!(carried(&t, 1)[0].prepared, [], "1 is no checkpoint");
    for _ in 0..2 {
        let two = carried(&t, 2);
        assert_eq!(two.len(), 1);
        assert_eq!(two[0].prepared, [txn(0)]);
        assert_eq!(two[0].rows_in, 0, "its rows count once, in its own epoch");
    }
    t.durable(EpochId(2)).unwrap();
    assert_eq!(t.ended()[&task(1)].prepared_in, Some(EpochId(2)));
    assert_eq!(carried(&t, 2)[0].prepared, [txn(0)], "2's own write");
    start(&mut t, 3, true);
    let three = carried(&t, 3);
    assert_eq!(three[0].prepared, [], "once");
    assert_eq!(three[0].task, task(1), "still carried");
}

#[test]
fn an_ended_tasks_txns_go_into_the_first_checkpoint_while_two_are_in_flight() {
    let mut t = EpochTracker::new(GEN, 2);
    start(&mut t, 0, false);
    let mut last = ack(0, 1);
    last.prepared = vec![txn(0)];
    let (a, b) = (split("a"), split("b"));
    last.source_positions = vec![
        (a.clone(), unit("a"), off(1)),
        (b.clone(), unit("b"), off(2)),
    ];
    t.ack(last, AckKind::Ended).unwrap();
    t.ack(ack(0, 0), AckKind::Barrier).unwrap();
    t.align(EpochId(0)).unwrap();
    for e in 1..=2 {
        start(&mut t, e, true);
        t.ack(ack(e, 0), AckKind::Barrier).unwrap();
        t.align(EpochId(e)).unwrap();
    }
    // Checkpoint 2's manifest is built before 1's is durable: 1 holds the txn, 2 does not.
    assert_eq!(
        t.carried_acks(EpochId(1), |_, _| true)[0].prepared,
        [txn(0)]
    );
    assert_eq!(t.carried_acks(EpochId(2), |_, _| true)[0].prepared, []);
    // A split another task reads now leaves the carried positions.
    let kept = t.carried_acks(EpochId(2), |_, s| *s != b);
    assert_eq!(kept[0].source_positions, [(a, unit("a"), off(1))]);
    let kinds: Vec<AckKind> = t.acks_with_kind(EpochId(0)).map(|(_, k)| k).collect();
    assert_eq!(kinds, [AckKind::Barrier, AckKind::Ended]);
}

#[test]
fn an_ended_task_that_acks_again_is_an_internal_error() {
    let mut t = EpochTracker::new(GEN, 2);
    t.open(EpochId(0), false).unwrap();
    t.open(EpochId(1), false).unwrap();
    t.inject(EpochId(0), [task(0), task(1)]).unwrap();
    t.ack(ack(0, 1), AckKind::Ended).unwrap();
    // Epoch 1 is injected after the end: a barrier ack from the ended task is refused.
    t.inject(EpochId(1), [task(0), task(1)]).unwrap();
    assert!(t.ack(ack(1, 1), AckKind::Barrier).is_err());
}

#[test]
fn a_restart_keeps_durable_epochs_and_the_ended_tasks_they_hold() {
    let mut t = EpochTracker::new(GEN, 3);
    start(&mut t, 0, true);
    t.ack(ack(0, 1), AckKind::Ended).unwrap();
    t.ack(ack(0, 0), AckKind::Barrier).unwrap();
    t.align(EpochId(0)).unwrap();
    t.durable(EpochId(0)).unwrap();
    t.open(EpochId(1), true).unwrap();
    t.inject(EpochId(1), [task(0), task(2)]).unwrap();
    t.ack(ack(1, 2), AckKind::Ended).unwrap();

    t.restart(GEN + 1, Some(EpochId(0)));
    assert_eq!(t.generation(), GEN + 1);
    assert_eq!(t.phase(EpochId(1)), None, "epoch 1 is reopened");
    assert_eq!(
        t.ended().keys().copied().collect::<Vec<_>>(),
        [task(1)],
        "task 2's end is in no durable manifest: it runs again"
    );
    // Old-generation acks are dropped; epoch 1 reopens in order.
    assert_eq!(
        t.ack(ack(1, 0), AckKind::Barrier).unwrap(),
        AckOutcome::Dropped(Dropped::OtherGeneration)
    );
    t.open(EpochId(1), true).unwrap();
    t.inject(EpochId(1), [task(0), task(1), task(2)]).unwrap();
    let mut a = ack(1, 0);
    a.generation = GEN + 1;
    assert_eq!(
        t.ack(a, AckKind::Barrier).unwrap(),
        taken(false),
        "task 2 runs again"
    );

    // A new process with a durable manifest at 7 opens 8 next; with none, any first epoch.
    let mut t = EpochTracker::new(GEN, 1);
    t.restart(GEN + 1, Some(EpochId(7)));
    assert!(t.open(EpochId(9), true).is_err());
    t.open(EpochId(8), true).unwrap();
    t.restart(GEN + 2, None);
    t.open(EpochId(0), true).unwrap();
}

#[test]
fn a_restart_over_a_manifest_the_tracker_had_not_seen_durable_keeps_it() {
    // The manifest of epoch 0 landed, but the attempt failed before the tracker heard of it.
    let mut t = EpochTracker::new(GEN, 1);
    start(&mut t, 0, true);
    t.ack(ack(0, 1), AckKind::Ended).unwrap();
    t.ack(ack(0, 0), AckKind::Barrier).unwrap();
    t.align(EpochId(0)).unwrap();

    t.restart(GEN + 1, Some(EpochId(0)));
    assert_eq!(t.phase(EpochId(0)), Some(EpochPhase::Durable));
    assert_eq!(
        t.ended().get(&task(1)).and_then(|e| e.prepared_in),
        Some(EpochId(0)),
        "the manifest of epoch 0 holds the end of task 1"
    );
    t.open(EpochId(1), true).unwrap();
    t.inject(EpochId(1), [task(0), task(1)]).unwrap();
    let mut a = ack(1, 0);
    a.generation = GEN + 1;
    assert_eq!(t.ack(a, AckKind::Barrier).unwrap(), taken(true));
    t.align(EpochId(1)).unwrap();
    t.durable(EpochId(1)).unwrap();
}

#[test]
fn an_end_in_an_open_epoch_is_taken_and_its_injection_does_not_wait_for_it() {
    let mut t = EpochTracker::new(GEN, 1);
    t.open(EpochId(0), false).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        t.ack(ack(0, 1), AckKind::Ended).ok(),
        Some(taken(false)),
        "the task ended in e0 before its barrier"
    );
    // A barrier ack of an open epoch is still refused.
    assert_eq!(
        t.ack(ack(0, 0), AckKind::Barrier).map_err(|e| class(&e)),
        Err("INTERNAL_ERROR".to_owned())
    );
    t.inject(EpochId(0), [task(0), task(1)])
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(!t.all_acked(EpochId(0)));
    assert_eq!(t.ack(ack(0, 0), AckKind::Barrier).ok(), Some(taken(true)));
    assert_eq!(t.acks(EpochId(0)).count(), 2);
}

/// An `Ended` ack of a forgotten epoch is dropped only as a repeat of the end taken; after a
/// barrier ack of that epoch it is two different acks, an error as while the epoch was kept.
#[test]
fn a_late_end_of_a_forgotten_epoch_is_a_repeat_or_an_error() {
    let mut t = EpochTracker::new(GEN, 2);
    start(&mut t, 0, false);
    assert_eq!(t.ack(ack(0, 1), AckKind::Ended).unwrap(), taken(false));
    assert_eq!(t.ack(ack(0, 0), AckKind::Barrier).unwrap(), taken(true));
    t.align(EpochId(0)).unwrap();
    t.forget_through(EpochId(0)).unwrap();
    assert_eq!(
        t.ack(ack(0, 1), AckKind::Ended).unwrap(),
        AckOutcome::Dropped(Dropped::Forgotten),
        "the end again"
    );
    let mut other = ack(0, 1);
    other.rows_in = 3;
    let err = t.ack(other, AckKind::Ended).unwrap_err();
    assert_eq!(class(&err), "INTERNAL_ERROR");
    let err = t.ack(ack(0, 0), AckKind::Ended).unwrap_err();
    assert_eq!(class(&err), "INTERNAL_ERROR", "{err}");
    assert!(err.to_string().contains("did not end in"), "{err}");
    assert_eq!(
        t.ack(ack(0, 0), AckKind::Barrier).unwrap(),
        AckOutcome::Dropped(Dropped::Forgotten),
        "a barrier repeat is still dropped"
    );
}

/// A replay skips the epochs of another branch: only an epoch named with `allow_gap` may follow a gap.
#[test]
fn only_a_named_gap_opens() {
    let mut t = EpochTracker::new(GEN, 2);
    t.allow_gap(EpochId(4));
    start(&mut t, 0, false);
    finish_acks(&mut t, 0);
    let error = t.open(EpochId(3), false).unwrap_err();
    assert_eq!(class(&error), "INTERNAL_ERROR");

    start(&mut t, 4, false);
    finish_acks(&mut t, 4);
    // The gap is used up, and an epoch at or below the newest never opens.
    t.allow_gap(EpochId(2));
    assert!(t.open(EpochId(2), false).is_err());
    assert!(t.open(EpochId(6), false).is_err());
    t.open(EpochId(5), false).unwrap();
}
