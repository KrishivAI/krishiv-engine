// SPDX-License-Identifier: Apache-2.0
//! The 2-way delta join (`krishiv_exec::ivm::arrangement`) against a batch inner join: after every epoch the
//! consolidated `Σ` of the delta-join outputs equals `L ⋈ R` over `Σ` of each input, with `=` and `<=>` key
//! columns and NULL keys; and late retractions under each `krishiv.ivm.lateRetraction` value.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array};
use krishiv_common::error::ErrorClass;
use krishiv_exec::ivm::arrangement::{
    Arrangement, JoinKey, LateRetraction, PreparedDelta, delta_join,
};
use krishiv_exec::rows::row_value::encode_row;
use krishiv_types::DataType;

use crate::changes::{Bag, Changes, Epoch, Rng, Row, apply, seeds};
use crate::reference::{Batch, Col, Table, Ty};

/// The left input `l(k1 INT, k2 BIGINT, a INT)` and the right `r(k1, k2, b)`, keyed by `(k1, k2)`.
const LEFT: [Col; 3] = [
    Col {
        name: "k1",
        ty: Ty::Int,
    },
    Col {
        name: "k2",
        ty: Ty::BigInt,
    },
    Col {
        name: "a",
        ty: Ty::Int,
    },
];
const RIGHT: [Col; 3] = [
    Col {
        name: "k1",
        ty: Ty::Int,
    },
    Col {
        name: "k2",
        ty: Ty::BigInt,
    },
    Col {
        name: "b",
        ty: Ty::Int,
    },
];

/// A payload no generated row carries: the late-retraction rows the test manages itself.
const LATE_PAYLOAD: i128 = 99;

/// One key shape: whether each key column's edge is `<=>`.
#[derive(Clone, Copy)]
struct Shape {
    null_safe: [bool; 2],
}

impl Shape {
    fn keys(self) -> Vec<JoinKey> {
        vec![
            JoinKey {
                data_type: DataType::Integer,
                null_safe: self.null_safe[0],
            },
            JoinKey {
                data_type: DataType::Long,
                null_safe: self.null_safe[1],
            },
        ]
    }

    fn select(self) -> String {
        let op = |ns: bool| if ns { "<=>" } else { "=" };
        format!(
            "SELECT l.k1, l.k2, l.a, r.k1, r.k2, r.b FROM l JOIN r ON l.k1 {} r.k1 AND l.k2 {} r.k2",
            op(self.null_safe[0]),
            op(self.null_safe[1])
        )
    }
}

fn domains() -> [Vec<Option<i128>>; 3] {
    [
        vec![None, Some(0), Some(1), Some(2)],
        vec![
            None,
            Some(0),
            Some(i128::from(i64::MIN)),
            Some(i128::from(i64::MAX)),
        ],
        vec![None, Some(-1), Some(0), Some(1), Some(7)],
    ]
}

/// One side of the join: its arrangement, the integrated bag and the `RowValue` of every row it has seen.
struct Side {
    arrangement: Arrangement,
    bag: Bag,
    rows: HashMap<Vec<u8>, Row>,
}

impl Side {
    fn new(input: usize, shape: Shape) -> Self {
        Self {
            arrangement: Arrangement::new(1, input, 0, &shape.keys()).expect("arrangement"),
            bag: Bag::new(),
            rows: HashMap::new(),
        }
    }

    /// The epoch's changes prepared against the arrangement.
    fn prepare(
        &mut self,
        epoch: &Epoch,
        policy: LateRetraction,
    ) -> krishiv_exec::Result<PreparedDelta> {
        let row_cols = self.columns(epoch);
        let weights: Vec<i64> = epoch.iter().map(|(_, w)| *w).collect();
        let keys = [Arc::clone(&row_cols[0]), Arc::clone(&row_cols[1])];
        self.arrangement.prepare(&keys, &row_cols, &weights, policy)
    }

    /// The epoch's rows as columns `(k1, k2, payload)`; each row is remembered by its `RowValue`.
    fn columns(&mut self, epoch: &Epoch) -> [ArrayRef; 3] {
        let col = |i: usize| epoch.iter().map(move |(r, _)| r[i]);
        let k1: ArrayRef = Arc::new(Int32Array::from_iter(
            col(0).map(|v| v.map(|v| i32::try_from(v).expect("int"))),
        ));
        let k2: ArrayRef = Arc::new(Int64Array::from_iter(
            col(1).map(|v| v.map(|v| i64::try_from(v).expect("bigint"))),
        ));
        let p: ArrayRef = Arc::new(Int32Array::from_iter(
            col(2).map(|v| v.map(|v| i32::try_from(v).expect("int"))),
        ));
        let row_cols = [k1, k2, p];
        for (i, (row, _)) in epoch.iter().enumerate() {
            let mut bytes = Vec::new();
            encode_row(&row_cols, i, &mut bytes).expect("encodes");
            self.rows.insert(bytes, row.clone());
        }
        row_cols
    }

    fn row(&self, bytes: &[u8]) -> Row {
        self.rows
            .get(bytes)
            .cloned()
            .expect("a row this side encoded")
    }
}

/// The incremental join of one shape and seed: two sides and the consolidated `Σ` of the outputs.
struct Join {
    left: Side,
    right: Side,
    out: BTreeMap<(Row, Row), i64>,
    /// Rows the arrangements dropped for a NULL `=` key, and output rows matched on a NULL `<=>` key.
    null_dropped: u64,
    null_matched: usize,
}

impl Join {
    fn new(shape: Shape) -> Self {
        Self {
            left: Side::new(0, shape),
            right: Side::new(1, shape),
            out: BTreeMap::new(),
            null_dropped: 0,
            null_matched: 0,
        }
    }

    /// Runs the delta join of two prepared Δs (probe order reversed or not) and integrates the epochs into
    /// the sides' bags.
    fn step(
        &mut self,
        (dl, dr): (&PreparedDelta, &PreparedDelta),
        el: &Epoch,
        er: &Epoch,
        reversed: bool,
    ) {
        self.null_dropped += dl.null_keys_dropped() + dr.null_keys_dropped();
        // The probe order changes the work, never the output: both orders are exercised.
        let order: &[usize] = if reversed { &[1, 0] } else { &[0, 1] };
        let joined = delta_join(
            &mut [&mut self.left.arrangement, &mut self.right.arrangement],
            &[dl, dr],
            order,
        )
        .expect("a prepared delta join");
        for j in joined {
            let key = (self.left.row(&j.rows[0]), self.right.row(&j.rows[1]));
            let e = self.out.entry(key.clone()).or_insert(0);
            *e += j.weight;
            if *e == 0 {
                self.out.remove(&key);
            }
        }
        for (row, w) in el {
            apply(&mut self.left.bag, row, *w);
        }
        for (row, w) in er {
            apply(&mut self.right.bag, row, *w);
        }
    }

    /// The consolidated output as the session prints it, sorted; every weight must be positive.
    fn rendered(&mut self, seed: u64, epoch: usize) -> Vec<Vec<String>> {
        let mut rows = Vec::new();
        for ((l, r), &w) in &self.out {
            assert!(
                w > 0,
                "seed {seed} epoch {epoch}: output row {l:?} {r:?} has weight {w}"
            );
            if l[0].is_none() || l[1].is_none() {
                self.null_matched += 1;
            }
            let text: Vec<String> = l
                .iter()
                .chain(r)
                .map(|v| v.map_or_else(|| "NULL".to_owned(), |v| v.to_string()))
                .collect();
            for _ in 0..w {
                rows.push(text.clone());
            }
        }
        rows.sort();
        rows
    }

    /// Asserts the output equals the batch join of the two bags.
    fn check(&mut self, shape: Shape, batch: &mut Batch, seed: u64, epoch: usize) {
        let expected = batch
            .run_tables(
                &[
                    Table {
                        name: "l",
                        cols: &LEFT,
                        bag: &self.left.bag,
                    },
                    Table {
                        name: "r",
                        cols: &RIGHT,
                        bag: &self.right.bag,
                    },
                ],
                &shape.select(),
            )
            .unwrap_or_else(|class| {
                panic!("seed {seed} epoch {epoch}: batch join failed: {class}")
            });
        let got = self.rendered(seed, epoch);
        assert_eq!(
            got,
            expected,
            "seed {seed} epoch {epoch} ({}): delta join != batch join\nleft {:?}\nright {:?}",
            shape.select(),
            self.left.bag,
            self.right.bag
        );
    }
}

const SHAPES: [Shape; 3] = [
    Shape {
        null_safe: [false, false],
    },
    Shape {
        null_safe: [false, true],
    },
    Shape {
        null_safe: [true, true],
    },
];

/// The other side's generator seed, so the two inputs differ.
fn right_seed(seed: u64) -> u64 {
    seed ^ 0x0a5a_5a5a_5a5a_5a5a
}

#[test]
fn ivm_oracle_join_2way() {
    let mut batch = Batch::new();
    let domains = domains();
    let (mut null_dropped, mut null_matched) = (0, 0);
    for shape in SHAPES {
        for seed in seeds() {
            let mut join = Join::new(shape);
            let mut gl = Changes::new(seed, &domains);
            let mut gr = Changes::new(right_seed(seed), &domains);
            for epoch in 0..10 {
                let (el, er) = (gl.epoch(6), gr.epoch(6));
                let dl = join
                    .left
                    .prepare(&el, LateRetraction::Error)
                    .unwrap_or_else(|e| panic!("seed {seed} epoch {epoch}: left Δ: {e}"));
                let dr = join
                    .right
                    .prepare(&er, LateRetraction::Error)
                    .unwrap_or_else(|e| panic!("seed {seed} epoch {epoch}: right Δ: {e}"));
                join.step((&dl, &dr), &el, &er, epoch % 2 == 1);
                join.check(shape, &mut batch, seed, epoch);
            }
            null_dropped += join.null_dropped;
            if shape.null_safe[1] {
                null_matched += join.null_matched;
            }
        }
    }
    assert!(null_dropped > 0, "no row was dropped for a NULL `=` key");
    assert!(
        null_matched > 0,
        "no output row matched on a NULL `<=>` key"
    );
}

/// Late retractions: rows with [`LATE_PAYLOAD`] are inserted by the test, then retracted by more than they
/// hold, on either side. `error` and `full_refresh` fail with `KRISHIV_IVM_LATE_RETRACTION` and leave both
/// arrangements untouched (the epoch is then run without the late row and the oracle still holds);
/// `warn_drop` clamps the retraction, counts the excess and the row leaves the state.
#[test]
fn ivm_oracle_late_retraction() {
    let mut batch = Batch::new();
    let domains = domains();
    let shape = SHAPES[1];
    let late_class =
        ErrorClass::from_name("KRISHIV_IVM_LATE_RETRACTION").expect("a registered class");
    for policy in [
        LateRetraction::Error,
        LateRetraction::FullRefresh,
        LateRetraction::WarnDrop,
    ] {
        let (mut lates, mut dropped, mut injected) = (0, 0_u64, 0_u64);
        for seed in seeds() {
            let mut join = Join::new(shape);
            let mut gl = Changes::new(seed, &domains);
            let mut gr = Changes::new(right_seed(seed), &domains);
            let mut rng = Rng(seed.rotate_left(17) ^ 0x1a7e);
            // The test's own rows per side, with their stored weights.
            let mut own: [Bag; 2] = [Bag::new(), Bag::new()];
            for epoch in 0..10 {
                let mut epochs = [gl.epoch(6), gr.epoch(6)];
                let side = rng.below(2);
                let present = own[side].iter().next().map(|(r, w)| (r.clone(), *w));
                let late = match present {
                    // Retract a test row by more than it holds.
                    Some((row, w)) if rng.chance(50) => {
                        let excess = 1 + i64::try_from(rng.below(2)).unwrap_or(0);
                        Some((row, -(w + excess), excess))
                    }
                    // Insert a test row (its key never NULL, so it is arranged).
                    _ => {
                        let row: Row = vec![
                            Some(i128::try_from(rng.below(3)).unwrap_or(0)),
                            Some(0),
                            Some(LATE_PAYLOAD),
                        ];
                        epochs[side].push((row, 2));
                        apply(&mut own[side], &epochs[side].last().expect("pushed").0, 2);
                        None
                    }
                };
                if let Some((row, w, excess)) = &late {
                    let mut with_late = epochs[side].clone();
                    with_late.push((row.clone(), *w));
                    let target = if side == 0 {
                        &mut join.left
                    } else {
                        &mut join.right
                    };
                    let result = target.prepare(&with_late, policy);
                    lates += 1;
                    match policy {
                        LateRetraction::WarnDrop => {
                            let delta = result.unwrap_or_else(|e| {
                                panic!("seed {seed} epoch {epoch}: warn_drop failed: {e}")
                            });
                            assert_eq!(
                                delta.late_retractions_dropped(),
                                excess.unsigned_abs(),
                                "seed {seed} epoch {epoch}: dropped weight"
                            );
                            dropped += delta.late_retractions_dropped();
                            injected += excess.unsigned_abs();
                            // The clamped retraction is what the state integrates: the row leaves.
                            epochs[side].push((row.clone(), *w + excess));
                            own[side].remove(row);
                        }
                        _ => {
                            let e = result.err().unwrap_or_else(|| {
                                panic!("seed {seed} epoch {epoch}: a late retraction prepared")
                            });
                            assert_eq!(
                                e.error_class(),
                                late_class,
                                "seed {seed} epoch {epoch}: {e}"
                            );
                        }
                    }
                }
                let [el, er] = epochs;
                let dl = join
                    .left
                    .prepare(&el, policy)
                    .unwrap_or_else(|e| panic!("seed {seed} epoch {epoch}: left Δ: {e}"));
                let dr = join
                    .right
                    .prepare(&er, policy)
                    .unwrap_or_else(|e| panic!("seed {seed} epoch {epoch}: right Δ: {e}"));
                join.step((&dl, &dr), &el, &er, epoch % 2 == 1);
                join.check(shape, &mut batch, seed, epoch);
            }
        }
        assert!(lates > 0, "{policy:?}: no late retraction was reached");
        assert_eq!(dropped, injected, "{policy:?}: dropped weight");
    }
}
