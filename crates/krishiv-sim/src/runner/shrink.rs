// SPDX-License-Identifier: Apache-2.0
//! Makes a failing [`Case`] smaller while the same check still fails:
//! fewer faults first, then fewer queries, hosts and settings, then smaller
//! query trees.

use super::case::{Case, Faults};
use crate::faults::What;

/// The smallest case found from `case` within `steps` tries, and the tries
/// made. `fails` runs a case and says whether it fails as `case` does.
pub fn shrink(mut case: Case, steps: usize, fails: &mut dyn FnMut(&Case) -> bool) -> (Case, usize) {
    let mut tries = 0;
    let mut smaller = candidates(&case);
    // The next candidate, and how many in a row did not fail. After one that
    // did, the search goes on at the same place: what came before it was
    // tried a moment ago.
    let (mut at, mut passed) = (0, 0);
    while passed < smaller.len() && tries < steps {
        at %= smaller.len();
        tries += 1;
        if fails(&smaller[at]) {
            case = smaller.swap_remove(at);
            smaller = candidates(&case);
            passed = 0;
        } else {
            at += 1;
            passed += 1;
        }
    }
    (case, tries)
}

/// Cases a step smaller than `case`.
fn candidates(case: &Case) -> Vec<Case> {
    let mut out = Vec::new();
    let mut add = |change: &dyn Fn(&mut Case)| {
        let mut smaller = case.clone();
        change(&mut smaller);
        if smaller != *case {
            out.push(smaller);
        }
    };
    if let Some(faults) = &case.faults {
        for fewer in fewer_faults(faults) {
            add(&|c| c.faults = Some(fewer.clone()));
        }
    }
    if case.queries.len() > 1 {
        for i in 0..case.queries.len() {
            add(&|c| c.queries = vec![case.queries[i].clone()]);
        }
        for i in 0..case.queries.len() {
            add(&|c| {
                c.queries.remove(i);
            });
        }
    }
    add(&|c| c.jobs = 1);
    for workers in [1, case.workers.saturating_sub(1)] {
        add(&|c| c.workers = workers.max(1));
    }
    for partitions in [1, case.partitions.saturating_sub(1)] {
        add(&|c| c.partitions = partitions.max(1));
    }
    add(&|c| c.slots = 1);
    for i in 0..case.conf.len() {
        add(&|c| {
            c.conf.remove(i);
        });
    }
    for (i, q) in case.queries.iter().enumerate() {
        for tree in q.tree.iter().flat_map(super::Tree::smaller) {
            add(&|c| c.queries[i] = tree.query(&q.name));
        }
    }
    out
}

/// `faults` with one of them left out. An event goes with the one that
/// mends it: a host that stays down is another failure.
fn fewer_faults(faults: &Faults) -> Vec<Faults> {
    let mut out = Vec::new();
    let mut add = |change: &dyn Fn(&mut Faults)| {
        let mut fewer = faults.clone();
        change(&mut fewer);
        if fewer != *faults {
            out.push(fewer);
        }
    };
    let of_host = |what: &What| matches!(what, What::Crash(_) | What::Restart(_));
    add(&|f| f.events.clear());
    add(&|f| f.messages.clear());
    add(&|f| f.store.clear());
    add(&|f| f.killed = None);
    add(&|f| f.events.retain(|(_, w)| of_host(w)));
    add(&|f| f.events.retain(|(_, w)| !of_host(w)));
    for i in 0..faults.messages.len() {
        add(&|f| {
            f.messages.remove(i);
        });
    }
    for i in 0..faults.store.len() {
        add(&|f| {
            f.store.remove(i);
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::super::{Node, NodeKind};
    use super::*;
    use crate::faults::When;
    use crate::messages::{Effect, Kind, MessageRule};

    fn has(node: &Node, kind: NodeKind) -> bool {
        node.kind == kind || node.inputs.iter().any(|n| has(n, kind))
    }

    #[test]
    fn what_the_failure_needs_stays_and_the_rest_goes() {
        let joins = |c: &Case| {
            let trees = c.queries.iter().filter_map(|q| q.tree.as_ref());
            trees.filter(|t| has(&t.root, NodeKind::Join)).count()
        };
        let mut case = (1..)
            .map(|seed| Case::draw("generated", seed).unwrap())
            .find(|c| joins(c) > 0 && c.workers > 2)
            .unwrap();
        let rule = |kind| MessageRule {
            kind,
            from: 0,
            to: 1,
            effect: Effect::LoseAnswer,
        };
        let at = |ms, what| (When::At(Duration::from_millis(ms)), what);
        case.faults = Some(Faults {
            messages: vec![rule(Kind::Run), rule(Kind::Fetch)],
            events: vec![
                at(1, What::Crash("worker-0".to_owned())),
                at(2, What::Restart("worker-0".to_owned())),
            ],
            until_ms: 9,
            ..Faults::default()
        });
        // Fails when a join runs on two workers and a fetch is lost.
        let mut fails = |c: &Case| {
            let faults = c.faults.as_ref().unwrap();
            assert_ne!(faults.events.len(), 1, "a crash without its restart");
            let lost = faults.messages.iter().any(|m| m.kind == Kind::Fetch);
            joins(c) > 0 && c.workers >= 2 && lost
        };
        let (small, tries) = shrink(case.clone(), 5000, &mut fails);
        assert!(tries < 5000);
        assert_eq!(
            (small.workers, small.partitions, small.slots, small.jobs),
            (2, 1, 1, 1)
        );
        assert!(small.conf.is_empty());
        let faults = small.faults.as_ref().unwrap();
        assert_eq!((faults.messages.len(), faults.events.len()), (1, 0));
        assert_eq!(small.queries.len(), 1);
        let tree = small.queries[0].tree.as_ref().unwrap();
        assert_eq!(tree.root.size(), 3, "a join of two tables: {tree:?}");
        assert_eq!(small.queries[0].sql, tree.query("q").sql);

        assert_eq!(shrink(case.clone(), 3, &mut |_| false), (case, 3));
    }
}
