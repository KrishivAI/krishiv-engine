// SPDX-License-Identifier: Apache-2.0
//! T11: random epochs, restarts included, against a map that keeps each key's value and expiry.

use std::collections::BTreeMap;

use proptest::prelude::*;

use super::*;

const TTL_MS: i64 = 10;
const KEYS: [&str; 6] = ["a", "b", "c", "d", "ea", "eb"];

/// One epoch: how far the clock moves (ms), the keys written with their base relative to the
/// clock (ms), and whether the query restarts afterwards.
type Epoch = (i64, BTreeMap<usize, i64>, bool);

fn epochs(step: std::ops::Range<i64>) -> impl Strategy<Value = Vec<Epoch>> {
    let writes = prop::collection::btree_map(0..KEYS.len(), -15_i64..15, 0..5);
    prop::collection::vec((step, writes, any::<bool>()), 1..25)
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::default() })]

    /// Over a clock that never steps back, reads and the number of swept entries are the model's.
    #[test]
    fn a_forward_clock_matches_the_model(
        epochs in epochs(0..8),
        clock in prop::sample::select(vec![TtlClock::Event, TtlClock::Processing]),
    ) {
        let spec = ttl(TTL_MS, clock);
        let mut run = Run::start(spec);
        let mut model: BTreeMap<&str, (String, i64)> = BTreeMap::new();
        let mut now = 0;
        for (n, (step, writes, restart)) in epochs.into_iter().enumerate() {
            now += step * MS;
            let value = n.to_string();
            let writes: Vec<(&str, &str, i64)> = writes
                .iter()
                .map(|(k, base)| {
                    let base = if clock == TtlClock::Event { now + base * MS } else { now };
                    (KEYS[*k], value.as_str(), base)
                })
                .collect();
            let removed = run.epoch(now, &writes);

            let before = model.len();
            model.retain(|_, (_, expires)| *expires > now);
            prop_assert_eq!(removed, (before - model.len()) as u64);
            for (key, value, base) in writes {
                let mut expires = base + TTL_MS * MS;
                if let (TtlClock::Event, Some((_, old))) = (clock, model.get(key)) {
                    expires = expires.max(*old);
                }
                if expires > now {
                    model.insert(key, (value.to_owned(), expires));
                }
            }

            if restart {
                run = run.restart(spec, spec);
            }
            run.assert_index_matches();
            for key in KEYS {
                prop_assert_eq!(run.read(key, now), model.get(key).map(|(v, _)| v.clone()));
            }
        }
    }

    /// Over a processing clock that also steps back, no expired value is read, a value is never
    /// lost before the furthest clock reaches its expiry, and one epoch past every expiry empties
    /// the state.
    #[test]
    fn a_clock_that_steps_back_loses_nothing_early(epochs in epochs(-12..12)) {
        let spec = processing(TTL_MS);
        let mut run = Run::start(spec);
        let mut model: BTreeMap<&str, (String, i64)> = BTreeMap::new();
        let (mut now, mut furthest) = (0, 0);
        for (n, (step, writes, restart)) in epochs.into_iter().enumerate() {
            now += step * MS;
            furthest = furthest.max(now);
            let value = n.to_string();
            let writes: Vec<(&str, &str, i64)> =
                writes.keys().map(|k| (KEYS[*k], value.as_str(), now)).collect();
            run.epoch(now, &writes);
            for (key, value, base) in writes {
                model.insert(key, (value.to_owned(), base + TTL_MS * MS));
            }
            if restart {
                run = run.restart(spec, spec);
            }
            run.assert_index_matches();
            for key in KEYS {
                let read = run.read(key, now);
                match model.get(key) {
                    Some((value, expires)) if *expires > furthest => {
                        prop_assert_eq!(read.as_ref(), Some(value));
                    }
                    Some((value, expires)) if *expires > now => {
                        prop_assert!(read.is_none() || read.as_ref() == Some(value));
                    }
                    _ => prop_assert_eq!(read, None),
                }
            }
        }
        run.epoch(furthest + (TTL_MS + 1) * MS, &[]);
        prop_assert!(run.entries(ELEMENT).is_empty() && run.entries(INDEX).is_empty());
    }
}
