// SPDX-License-Identifier: Apache-2.0
//! The delta operators' state split over partitions in one process (M1-T): every Δ is hash-partitioned by its
//! key, each partition keeps its own join arrangements and aggregate groups, and the union of the partitions'
//! outputs and state must equal one unpartitioned instance's after every epoch, retractions included.

#![expect(clippy::expect_used, reason = "a failure is the test's")]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, Int64Array};
use arrow_schema::DataType as ArrowType;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction};
use krishiv_exec::ivm::agg_state::{GroupState, IvmAggSpec};
use krishiv_exec::ivm::arrangement::{Arrangement, JoinKey, delta_join};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_types::parse_data_type;

const PARTITIONS: usize = 4;
const EPOCHS: usize = 40;

/// One change: `(key, value, weight)`; the key may be NULL.
type Change = (Option<i64>, i64, i64);

/// The partition of a key. NULL keys go to partition 0: they group together and never join.
fn partition(key: Option<i64>) -> usize {
    let Some(k) = key else { return 0 };
    let mixed = k.cast_unsigned().wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32;
    usize::try_from(mixed).expect("32 bits") % PARTITIONS
}

fn split(delta: &[Change]) -> Vec<Vec<Change>> {
    let mut out = vec![Vec::new(); PARTITIONS];
    for &change in delta {
        out[partition(change.0)].push(change);
    }
    out
}

/// A seeded stream of Δs that only retracts rows it has inserted.
struct Source {
    seed: u64,
    live: Vec<(Option<i64>, i64)>,
}

impl Source {
    fn new(seed: u64) -> Self {
        Self {
            seed,
            live: Vec::new(),
        }
    }

    /// SplitMix64.
    fn below(&mut self, n: u64) -> u64 {
        self.seed = self.seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn delta(&mut self) -> Vec<Change> {
        let mut out = Vec::new();
        for _ in 0..1 + self.below(24) {
            if !self.live.is_empty() && self.below(3) == 0 {
                let at = self.below(self.live.len() as u64);
                let (k, v) = self
                    .live
                    .swap_remove(usize::try_from(at).expect("an index"));
                out.push((k, v, -1));
            } else {
                let k = (self.below(10) != 0).then(|| self.below(12).cast_signed());
                let v = self.below(5).cast_signed();
                self.live.push((k, v));
                out.push((k, v, 1));
            }
        }
        out
    }
}

fn longs(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(values.collect::<Int64Array>())
}

fn join_side(input: usize) -> Arrangement {
    let key = JoinKey {
        data_type: parse_data_type("bigint").expect("type parses"),
        null_safe: false,
    };
    Arrangement::new(1, input, 0, &[key]).expect("arrangement")
}

/// Joins one Δ of each side and adds the output's weights into `out`.
fn join_into(
    sides: &mut [Arrangement; 2],
    left: &[Change],
    right: &[Change],
    out: &mut BTreeMap<Vec<Vec<u8>>, i64>,
) {
    let [l, r] = sides;
    let prepare = |a: &Arrangement, delta: &[Change]| {
        let k = longs(delta.iter().map(|c| c.0));
        let v = longs(delta.iter().map(|c| Some(c.1)));
        let weights: Vec<i64> = delta.iter().map(|c| c.2).collect();
        a.prepare(&[Arc::clone(&k)], &[k, v], &weights, LateRetraction::Error)
            .expect("prepares")
    };
    let (dl, dr) = (prepare(l, left), prepare(r, right));
    for row in delta_join(&mut [l, r], &[&dl, &dr], &[0, 1]).expect("joins") {
        *out.entry(row.rows).or_insert(0) += row.weight;
    }
}

fn state_of<'a>(sides: impl Iterator<Item = &'a Arrangement>) -> BTreeMap<Vec<u8>, i64> {
    let mut out = BTreeMap::new();
    for side in sides {
        for (entry, weight) in side.entries() {
            assert!(
                out.insert(entry.to_vec(), weight).is_none(),
                "one row is held by two partitions"
            );
        }
    }
    out
}

#[test]
fn a_partitioned_delta_join_equals_one_instance() {
    let (mut left, mut right) = (Source::new(1), Source::new(2));
    let mut single = [join_side(0), join_side(1)];
    let mut parts: Vec<_> = (0..PARTITIONS)
        .map(|_| [join_side(0), join_side(1)])
        .collect();
    let (mut inserted, mut retracted) = (0, 0);
    for epoch in 0..EPOCHS {
        let (dl, dr) = (left.delta(), right.delta());

        let mut expected = BTreeMap::new();
        join_into(&mut single, &dl, &dr, &mut expected);
        expected.retain(|_, w| *w != 0);

        let mut got = BTreeMap::new();
        for ((sides, l), r) in parts.iter_mut().zip(split(&dl)).zip(split(&dr)) {
            join_into(sides, &l, &r, &mut got);
        }
        got.retain(|_, w| *w != 0);

        assert_eq!(got, expected, "output of epoch {epoch}");
        for side in 0..2 {
            assert_eq!(
                state_of(parts.iter().map(|p| &p[side])),
                state_of(std::iter::once(&single[side])),
                "side {side} after epoch {epoch}"
            );
        }
        inserted += expected.values().filter(|&&w| w > 0).count();
        retracted += expected.values().filter(|&&w| w < 0).count();
    }
    assert!(inserted > 0 && retracted > 0, "{inserted} {retracted}");
    let used = parts
        .iter()
        .filter(|p| p[0].entries().next().is_some())
        .count();
    assert!(used > 1, "every key landed in one partition");
}

type Groups = BTreeMap<Option<i64>, GroupState>;

/// The argument types of `count`, `sum` and `avg`.
const ARGS: [ArrowType; 3] = [
    ArrowType::Int64,
    ArrowType::Int64,
    ArrowType::Decimal128(10, 2),
];

/// Folds one Δ into its groups and drops a group whose last row left.
fn aggregate_into(specs: &[IvmAggSpec], groups: &mut Groups, delta: &[Change]) {
    let values = longs(delta.iter().map(|c| Some(c.1)));
    // The incremental average takes decimals and intervals only.
    let decimals: ArrayRef = Arc::new(
        delta
            .iter()
            .map(|c| Some(i128::from(c.1)))
            .collect::<Decimal128Array>()
            .with_precision_and_scale(10, 2)
            .expect("a decimal type"),
    );
    for (row, &(key, _, weight)) in delta.iter().enumerate() {
        let args: Vec<_> = specs
            .iter()
            .zip(ARGS)
            .map(|(s, arg)| {
                let column = if arg == ArrowType::Int64 {
                    &values
                } else {
                    &decimals
                };
                s.value_at(column, row).expect("a value")
            })
            .collect();
        let group = groups
            .entry(key)
            .or_insert_with(|| GroupState::new(specs.len()));
        group.apply(&args, weight).expect("in range");
        if group.rows() == 0 {
            groups.remove(&key);
        }
    }
}

/// One group's stored bytes and results.
type Stored = (Vec<u8>, Vec<Option<i128>>);

/// Each group's stored form and results.
fn results<'a>(
    specs: &[IvmAggSpec],
    groups: impl Iterator<Item = &'a Groups>,
) -> BTreeMap<Option<i64>, Stored> {
    let mut out = BTreeMap::new();
    for (key, group) in groups.flatten() {
        let mut bytes = Vec::new();
        group.encode(specs, &mut bytes).expect("encodes");
        let values = group
            .calls()
            .iter()
            .zip(specs)
            .map(|(call, spec)| call.emit(spec).expect("emits"))
            .collect();
        assert!(
            out.insert(*key, (bytes, values)).is_none(),
            "group {key:?} is held by two partitions"
        );
    }
    out
}

#[test]
fn partitioned_aggregate_groups_equal_one_instance() {
    let specs: Vec<_> = [
        AggregateFunction::Count,
        AggregateFunction::Sum,
        AggregateFunction::Avg,
    ]
    .into_iter()
    .zip(ARGS)
    .map(|(f, arg)| {
        let call = AggregateExpr::new(f, 0, arg, "a");
        IvmAggSpec::new(&call, true).expect("an incremental call")
    })
    .collect();
    let mut source = Source::new(3);
    let mut single = Groups::new();
    let mut parts = vec![Groups::new(); PARTITIONS];
    for epoch in 0..EPOCHS {
        let delta = source.delta();
        aggregate_into(&specs, &mut single, &delta);
        for (groups, part) in parts.iter_mut().zip(split(&delta)) {
            aggregate_into(&specs, groups, &part);
        }
        assert_eq!(
            results(&specs, parts.iter()),
            results(&specs, std::iter::once(&single)),
            "after epoch {epoch}"
        );
    }
    let used = parts.iter().filter(|g| !g.is_empty()).count();
    assert!(used > 1, "every key landed in one partition");
}
