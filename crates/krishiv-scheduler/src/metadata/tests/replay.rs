// SPDX-License-Identifier: Apache-2.0
//! The state is its log: whoever applies the same records has the same state.

use std::collections::BTreeMap;

use crate::metadata::testing::{Events, Rng, StateReplica};
use crate::metadata::{
    Batch, BatchId, ClusterState, Ledger, MemberId, QueryChange, Record, Replica,
};

fn change_name(change: &QueryChange) -> &'static str {
    match change {
        QueryChange::Admitted => "admitted",
        QueryChange::PlanStored(_) => "plan stored",
        QueryChange::TakenOver { .. } => "taken over",
        QueryChange::PlanRevised(_) => "plan revised",
        QueryChange::Outputs(_) => "outputs",
        QueryChange::Rerun(_) => "rerun",
        QueryChange::CacheMoves(_) => "cache moves",
        QueryChange::FillTokens(_) => "fill tokens",
        QueryChange::Released(_) => "released",
        QueryChange::Intent(_) => "intent",
        QueryChange::Outcome(_) => "outcome",
        QueryChange::Ended { .. } => "ended",
    }
}

/// Runs a leader over random records. Returns its batches and its ledger.
fn leader(seed: u64, count: u32) -> (Vec<Batch>, Ledger, u32) {
    let (mut events, mut rng) = (Events::new(seed), Rng::new(!seed));
    let mut ledger = Ledger::new(ClusterState::default());
    let member = MemberId {
        node_id: 1,
        process_start: 1,
    };
    for record in events.begin(ledger.ahead(), 1, member) {
        ledger.propose(record).unwrap();
    }
    let (mut log, mut refused) = (Vec::new(), 0);
    for _ in 0..count {
        let record = events.next(ledger.ahead());
        let before = ledger.ahead().clone();
        if ledger.propose(record).is_err() {
            refused += 1;
            assert_eq!(*ledger.ahead(), before, "a refused record changes nothing");
        }
        if rng.chance(30) {
            log.extend(ledger.next_batch(BatchId(rng.bytes16())).cloned());
        }
        if rng.chance(30) {
            ledger.acknowledged().unwrap();
        }
    }
    for _ in 0..2 {
        ledger.acknowledged().unwrap();
        log.extend(ledger.next_batch(BatchId(rng.bytes16())).cloned());
    }
    ledger.acknowledged().unwrap();
    (log, ledger, refused)
}

#[test]
fn a_replayed_log_gives_the_leaders_state_from_any_snapshot() {
    let mut seen: BTreeMap<String, u32> = BTreeMap::new();
    let mut refused = 0;
    for seed in 0..150 {
        let (log, ledger, not_taken) = leader(seed, 200);
        refused += not_taken;
        assert_eq!(ledger.saved(), ledger.ahead(), "seed {seed}");

        let mut replayed = ClusterState::default();
        for record in log.iter().flat_map(|b| &b.records) {
            replayed.apply(record).unwrap();
            let kind = match record {
                Record::QueryChange { change, .. } => change_name(change).to_owned(),
                record => record.kind().to_string(),
            };
            *seen.entry(kind).or_default() += 1;
        }
        assert_eq!(replayed, *ledger.saved(), "seed {seed}");

        // The store's own copy: a snapshot in the middle, then the rest.
        let middle = log.len() / 2;
        let mut store = StateReplica::default();
        for batch in &log[..middle] {
            store.apply(batch).unwrap();
        }
        let write = store.freeze();
        store.apply(&log[middle]).unwrap();
        let bytes = write();
        let mut restored = store.empty();
        restored.restore(bytes).unwrap();
        for batch in &log[middle..] {
            restored.apply(batch).unwrap();
        }
        let end = restored.freeze()();
        assert_eq!(
            restored.read(&end).as_ref(),
            Some(ledger.saved()),
            "seed {seed}"
        );
    }
    // The generator reaches all 13 kinds: 12 besides 105, and its 12 changes.
    assert_eq!(seen.len(), 24, "{seen:?}");
    assert!(refused > 500, "only {refused} records were refused");
}
