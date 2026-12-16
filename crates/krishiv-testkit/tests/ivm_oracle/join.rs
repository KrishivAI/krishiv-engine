// SPDX-License-Identifier: Apache-2.0
//! The n-way delta join (`krishiv_exec::ivm::arrangement`) against a batch inner join: after every epoch the
//! consolidated `Σ` of the delta-join outputs equals `t0 ⋈ t1` (2 inputs) or `t0 ⋈ t1 ⋈ t2` (3) over `Σ` of
//! each input, with `=` and `<=>` key columns and NULL keys; and late retractions under each
//! `krishiv.ivm.lateRetraction` value.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array};
use krishiv_common::error::ErrorClass;
use krishiv_exec::ivm::arrangement::{Arrangement, JoinKey, delta_join};
use krishiv_exec::ivm::weighted::{LateRetraction, PreparedDelta};
use krishiv_exec::rows::row_value::encode_row;
use krishiv_types::DataType;

use crate::changes::{Bag, Changes, Epoch, Rng, Row, apply, fixed_seeds, seeds};
use crate::reference::{Batch, Col, Table, Ty};

/// Every input `t<i>(k1 INT, k2 BIGINT, p INT)`, keyed by `(k1, k2)`.
const COLS: [Col; 3] = [
    Col {
        name: "k1",
        ty: Ty::Int,
    },
    Col {
        name: "k2",
        ty: Ty::BigInt,
    },
    Col {
        name: "p",
        ty: Ty::Int,
    },
];

/// The input names: the batch query's table `NAMES[i]` is input `i`.
const NAMES: [&str; 3] = ["t0", "t1", "t2"];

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

    /// The batch inner join of `n` inputs, each joined to the one before it on both key columns.
    fn select(self, n: usize) -> String {
        let op = |ns: bool| if ns { "<=>" } else { "=" };
        let cols: Vec<String> = NAMES[..n]
            .iter()
            .flat_map(|t| COLS.iter().map(move |c| format!("{t}.{}", c.name)))
            .collect();
        let mut sql = format!("SELECT {} FROM {}", cols.join(", "), NAMES[0]);
        for w in NAMES[..n].windows(2) {
            let (a, b) = (w[0], w[1]);
            sql.push_str(&format!(
                " JOIN {b} ON {a}.k1 {} {b}.k1 AND {a}.k2 {} {b}.k2",
                op(self.null_safe[0]),
                op(self.null_safe[1])
            ));
        }
        sql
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

/// The incremental join of one shape and seed: `n` sides and the consolidated `Σ` of the outputs.
struct Join {
    shape: Shape,
    sides: Vec<Side>,
    out: BTreeMap<Vec<Row>, i64>,
    /// Rows the arrangements dropped for a NULL `=` key, and output rows matched on a NULL `<=>` key.
    null_dropped: u64,
    null_matched: usize,
}

impl Join {
    fn new(shape: Shape, n: usize) -> Self {
        Self {
            shape,
            sides: (0..n).map(|i| Side::new(i, shape)).collect(),
            out: BTreeMap::new(),
            null_dropped: 0,
            null_matched: 0,
        }
    }

    /// Prepares each side's epoch under `policy`.
    fn prepare(
        &mut self,
        epochs: &[Epoch],
        policy: LateRetraction,
        (seed, epoch): (u64, usize),
    ) -> Vec<PreparedDelta> {
        self.sides
            .iter_mut()
            .zip(epochs)
            .enumerate()
            .map(|(i, (side, e))| {
                side.prepare(e, policy).unwrap_or_else(|err| {
                    panic!("seed {seed} epoch {epoch}: Δ of input {i}: {err}")
                })
            })
            .collect()
    }

    /// Runs the delta join of the prepared Δs in `order` and integrates the epochs into the sides' bags.
    fn step(&mut self, deltas: &[PreparedDelta], epochs: &[Epoch], order: &[usize]) {
        self.null_dropped += deltas
            .iter()
            .map(PreparedDelta::null_keys_dropped)
            .sum::<u64>();
        let refs: Vec<&PreparedDelta> = deltas.iter().collect();
        let mut arrangements: Vec<&mut Arrangement> =
            self.sides.iter_mut().map(|s| &mut s.arrangement).collect();
        let joined = delta_join(&mut arrangements, &refs, order).expect("a prepared delta join");
        for j in joined {
            let key: Vec<Row> = self
                .sides
                .iter()
                .zip(&j.rows)
                .map(|(side, bytes)| side.row(bytes))
                .collect();
            let e = self.out.entry(key.clone()).or_insert(0);
            *e += j.weight;
            if *e == 0 {
                self.out.remove(&key);
            }
        }
        for (side, e) in self.sides.iter_mut().zip(epochs) {
            for (row, w) in e {
                apply(&mut side.bag, row, *w);
            }
        }
    }

    /// The consolidated output as the session prints it, sorted; every weight must be positive.
    fn rendered(&mut self, seed: u64, epoch: usize) -> Vec<Vec<String>> {
        let mut rows = Vec::new();
        for (key, &w) in &self.out {
            assert!(
                w > 0,
                "seed {seed} epoch {epoch}: output row {key:?} has weight {w}"
            );
            if key[0][0].is_none() || key[0][1].is_none() {
                self.null_matched += 1;
            }
            let text: Vec<String> = key
                .iter()
                .flatten()
                .map(|v| v.map_or_else(|| "NULL".to_owned(), |v| v.to_string()))
                .collect();
            for _ in 0..w {
                rows.push(text.clone());
            }
        }
        rows.sort();
        rows
    }

    /// Asserts the output equals the batch join of the sides' bags.
    fn check(&mut self, batch: &mut Batch, seed: u64, epoch: usize) {
        let n = self.sides.len();
        let select = self.shape.select(n);
        let tables: Vec<Table<'_>> = self
            .sides
            .iter()
            .zip(NAMES)
            .map(|(side, name)| Table {
                name,
                cols: &COLS,
                bag: &side.bag,
            })
            .collect();
        let expected = batch.run_tables(&tables, &select).unwrap_or_else(|class| {
            panic!("seed {seed} epoch {epoch}: batch join failed: {class}")
        });
        let bags: Vec<Bag> = self.sides.iter().map(|s| s.bag.clone()).collect();
        let got = self.rendered(seed, epoch);
        assert_eq!(
            got, expected,
            "seed {seed} epoch {epoch} ({select}): delta join != batch join\ninputs {bags:?}"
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

/// Input `i`'s generator seed, so the inputs differ.
fn input_seed(seed: u64, i: usize) -> u64 {
    if i == 0 {
        seed
    } else {
        seed ^ 0x0a5a_5a5a_5a5a_5a5a_u64.rotate_left(u32::try_from(i).unwrap_or(0) * 7)
    }
}

/// The probe orders of `n` inputs: every permutation.
fn probe_orders(n: usize) -> Vec<Vec<usize>> {
    if n == 1 {
        return vec![vec![0]];
    }
    let mut out = Vec::new();
    for rest in probe_orders(n - 1) {
        for at in 0..=rest.len() {
            let mut order = rest.clone();
            order.insert(at, n - 1);
            out.push(order);
        }
    }
    out
}

/// `n` inputs on one key tuple in every shape and seed, 10 epochs each, the probe order cycling through
/// every permutation (it changes the work, never the output). Returns the NULL `=` drops and the NULL `<=>`
/// matches seen, so the callers can assert both paths ran.
fn join_nway(n: usize, max_changes: usize) -> (u64, usize) {
    let mut batch = Batch::new();
    let domains = domains();
    let orders = probe_orders(n);
    let (mut null_dropped, mut null_matched) = (0, 0);
    for shape in SHAPES {
        for seed in seeds() {
            let mut join = Join::new(shape, n);
            let mut gens: Vec<Changes<'_>> = (0..n)
                .map(|i| Changes::new(input_seed(seed, i), &domains))
                .collect();
            for epoch in 0..10 {
                let epochs: Vec<Epoch> = gens.iter_mut().map(|g| g.epoch(max_changes)).collect();
                let deltas = join.prepare(&epochs, LateRetraction::Error, (seed, epoch));
                join.step(&deltas, &epochs, &orders[epoch % orders.len()]);
                join.check(&mut batch, seed, epoch);
            }
            null_dropped += join.null_dropped;
            if shape.null_safe[1] {
                null_matched += join.null_matched;
            }
        }
    }
    (null_dropped, null_matched)
}

#[test]
fn ivm_oracle_join_2way() {
    let (null_dropped, null_matched) = join_nway(2, 6);
    if fixed_seeds() {
        assert!(null_dropped > 0, "no row was dropped for a NULL `=` key");
        assert!(
            null_matched > 0,
            "no output row matched on a NULL `<=>` key"
        );
    }
}

/// Three inputs on one key tuple: each term `ΔR_i` probes the others integrated or as they stood, and the
/// `Σ` of the outputs is `t0 ⋈ t1 ⋈ t2` after every epoch, in all six probe orders.
#[test]
fn ivm_oracle_join_3way() {
    let (null_dropped, null_matched) = join_nway(3, 5);
    if fixed_seeds() {
        assert!(null_dropped > 0, "no row was dropped for a NULL `=` key");
        assert!(
            null_matched > 0,
            "no output row matched on a NULL `<=>` key"
        );
    }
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
        let (mut late_count, mut dropped, mut injected) = (0, 0_u64, 0_u64);
        for seed in seeds() {
            let mut join = Join::new(shape, 2);
            let mut gl = Changes::new(input_seed(seed, 0), &domains);
            let mut gr = Changes::new(input_seed(seed, 1), &domains);
            let mut rng = Rng(seed.rotate_left(17) ^ 0x1a7e);
            // The test's own rows per side, with their stored weights.
            let mut own: [Bag; 2] = [Bag::new(), Bag::new()];
            for epoch in 0..10 {
                let mut epochs = [gl.epoch(6), gr.epoch(6)];
                let side = rng.below(2);
                let present = own[side].iter().next().map(|(r, w)| (r.clone(), *w));
                // Under `warn_drop`, the Δ prepared with the late row: it is what gets stepped.
                let mut warned: Option<PreparedDelta> = None;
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
                    let result = join.sides[side].prepare(&with_late, policy);
                    late_count += 1;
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
                            // The join steps the clamped Δ itself. The reference bag loses the row (its
                            // stored weight is retracted), so a clamp that kept the row fails `check`.
                            warned = Some(delta);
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
                let deltas = match warned {
                    Some(delta) => {
                        let other = 1 - side;
                        let prepared = join.sides[other]
                            .prepare(&epochs[other], policy)
                            .unwrap_or_else(|err| {
                                panic!("seed {seed} epoch {epoch}: Δ of input {other}: {err}")
                            });
                        if side == 0 {
                            vec![delta, prepared]
                        } else {
                            vec![prepared, delta]
                        }
                    }
                    None => join.prepare(&epochs, policy, (seed, epoch)),
                };
                let order: &[usize] = if epoch % 2 == 1 { &[1, 0] } else { &[0, 1] };
                join.step(&deltas, &epochs, order);
                join.check(&mut batch, seed, epoch);
            }
        }
        if fixed_seeds() {
            assert!(late_count > 0, "{policy:?}: no late retraction was reached");
        }
        assert_eq!(dropped, injected, "{policy:?}: dropped weight");
    }
}
