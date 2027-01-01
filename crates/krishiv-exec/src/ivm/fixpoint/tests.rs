// SPDX-License-Identifier: Apache-2.0
//! The loop against the recursion run from scratch over the integrated inputs, over random epochs: the paths of
//! an acyclic graph (the loop joined with a base table, on either side) and their doubling (the loop joined with
//! itself); cycles and both limits; NULL keys; what a refresh costs; the errors.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, Int64Array};
use arrow_schema::{DataType as A, Field};
use krishiv_types::parse_data_type;

use krishiv_common::error::ErrorClass;

use super::*;
use crate::ivm::testing::Lcg;

type Row = (i64, Option<i64>);
type Rows = BTreeMap<Row, i64>;

const WIDE: LoopBounds = LoopBounds {
    level: 100,
    rows: 1_000_000,
};

fn fields() -> Fields {
    vec![
        Field::new("src", A::Int64, true),
        Field::new("dst", A::Int64, true),
    ]
    .into()
}

fn columns(rows: &[(Row, i64)]) -> (Vec<ArrayRef>, Vec<i64>) {
    let src: Int64Array = rows.iter().map(|r| Some(r.0.0)).collect();
    let dst: Int64Array = rows.iter().map(|r| r.0.1).collect();
    (
        vec![Arc::new(src), Arc::new(dst)],
        rows.iter().map(|r| r.1).collect(),
    )
}

fn delta_of(rows: &[(Row, i64)]) -> LoopDelta {
    let (c, w) = columns(rows);
    LoopDelta::from_columns(1, &c, &w).expect("a change")
}

fn decoded(columns: &[ArrayRef], weights: &[i64]) -> Vec<(Row, i64)> {
    let src = columns[0].as_primitive::<Int64Type>();
    let dst = columns[1].as_primitive::<Int64Type>();
    (0..weights.len())
        .map(|i| {
            let d = dst.is_valid(i).then(|| dst.value(i));
            ((src.value(i), d), weights[i])
        })
        .collect()
}

fn rows_of(delta: &LoopDelta) -> Vec<(Row, i64)> {
    let (c, w) = delta.to_columns(&fields()).expect("columns");
    decoded(&c, &w)
}

/// How the recursive term joins.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Shape {
    /// `r JOIN e ON r.dst = e.src`.
    LoopThenBase,
    /// `e JOIN r ON e.src = r.dst`.
    BaseThenLoop,
    /// `r a JOIN r b ON a.dst = b.src`.
    Itself,
}

/// `SELECT r.src, e.dst FROM r JOIN e ON r.dst = e.src`, or the loop with itself.
struct Paths {
    shape: Shape,
    join: LoopJoin,
    steps: u32,
}

impl Paths {
    fn new(shape: Shape) -> Self {
        let kinds = match shape {
            Shape::LoopThenBase => [LoopSide::Loop, LoopSide::Base],
            Shape::BaseThenLoop => [LoopSide::Base, LoopSide::Loop],
            Shape::Itself => [LoopSide::Loop, LoopSide::Loop],
        };
        let key = JoinKey {
            data_type: parse_data_type("bigint").expect("type"),
            null_safe: false,
        };
        Self {
            shape,
            join: LoopJoin::new(2, &[key], kinds).expect("a join"),
            steps: 0,
        }
    }

    fn begin(&mut self, edges: &[(Row, i64)]) -> Result<()> {
        let (rows, weights) = columns(edges);
        let base = SideRows {
            keys: &rows[..1],
            rows: &rows,
            weights: &weights,
        };
        self.join.begin(&base, LateRetraction::Error)
    }
}

impl LoopTerm for Paths {
    fn base_changed(&self) -> bool {
        self.join.base_changed()
    }

    fn step(&mut self, level: u32, delta: &LoopDelta) -> Result<LoopDelta> {
        self.steps += 1;
        let (rows, weights) = delta.to_columns(&fields())?;
        let by = |key: usize| SideRows {
            keys: &rows[key..=key],
            rows: &rows,
            weights: &weights,
        };
        let (by_src, by_dst) = (by(0), by(1));
        let (changes, from, to) = match self.shape {
            Shape::LoopThenBase => ([Some(&by_dst), None], 0, 1),
            Shape::BaseThenLoop => ([None, Some(&by_dst)], 1, 0),
            Shape::Itself => ([Some(&by_dst), Some(&by_src)], 0, 1),
        };
        let mut next = LoopDelta::default();
        for joined in self.join.step(level, changes)? {
            let side = |i: usize| -> Result<Row> {
                let c = decode_rows(&fields(), &[joined.rows[i].as_slice()])
                    .map_err(|e| internal(e.to_string()))?;
                Ok(decoded(&c, &[1])[0].0)
            };
            let row = (side(from)?.0, side(to)?.1);
            let (c, w) = columns(&[(row, joined.weight)]);
            for (r, w) in LoopDelta::from_columns(1, &c, &w)?.rows() {
                next.add(1, r.to_vec(), w)?;
            }
        }
        Ok(next)
    }
}

/// The recursion from scratch: all rows, and the rows of each level. The caller's graph is acyclic.
fn recursion(shape: Shape, seed: &Rows, edges: &Rows) -> (Rows, Vec<u64>) {
    let (mut all, mut levels, mut level) = (Rows::new(), Vec::new(), seed.clone());
    while !level.is_empty() {
        let n: i64 = level.values().sum();
        levels.push(u64::try_from(n).expect("a count"));
        let right = if shape == Shape::Itself {
            &level
        } else {
            edges
        };
        let mut next = Rows::new();
        for (a, w) in &level {
            for (b, v) in right {
                if a.1 == Some(b.0) {
                    *next.entry((a.0, b.1)).or_default() += w * v;
                }
            }
        }
        for (r, w) in level {
            *all.entry(r).or_default() += w;
        }
        level = next;
    }
    (all, levels)
}

fn apply(rows: &mut Rows, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *rows.entry(*r).or_default() += w;
    }
    rows.retain(|_, w| *w != 0);
}

/// Random inserts of edges upwards (so the graph has no cycle; one in eight ends in NULL) and deletes.
fn changes(rng: &mut Lcg, rows: &Rows, nodes: u64) -> Vec<(Row, i64)> {
    let (mut now, mut out) = (rows.clone(), Vec::new());
    for _ in 0..rng.index(5) {
        let change = if rng.next(5) < 2 && !now.is_empty() {
            let at = rng.index(now.len());
            (*now.keys().nth(at).expect("a row"), -1)
        } else {
            let src = i64::try_from(rng.next(nodes - 1)).expect("small");
            let up = i64::try_from(rng.next(3)).expect("small") + 1;
            let dst = (rng.next(8) > 0).then_some(src + up);
            ((src, dst), 1)
        };
        apply(&mut now, &[change]);
        out.push(change);
    }
    out
}

#[test]
fn a_refresh_agrees_with_the_recursion_from_scratch() {
    for shape in [Shape::LoopThenBase, Shape::BaseThenLoop, Shape::Itself] {
        for seed in 0..25 {
            let mut rng = Lcg(seed);
            let (mut term, mut state) = (Paths::new(shape), LoopState::new(1));
            let (mut anchor, mut edges, mut result) = (Rows::new(), Rows::new(), Rows::new());
            for epoch in 0..20 {
                let d_anchor = changes(&mut rng, &anchor, 7);
                apply(&mut anchor, &d_anchor);
                if shape != Shape::Itself {
                    let d_edges = changes(&mut rng, &edges, 7);
                    apply(&mut edges, &d_edges);
                    term.begin(&d_edges).expect("begin");
                }
                let out = state
                    .refresh(delta_of(&d_anchor), &mut term, WIDE)
                    .expect("a refresh");
                term.join.end();
                apply(&mut result, &rows_of(&out));
                let (want, levels) = recursion(shape, &anchor, &edges);
                assert_eq!(result, want, "{shape:?}, seed {seed}, epoch {epoch}");
                assert_eq!(
                    state.levels(),
                    levels,
                    "{shape:?}, seed {seed}, epoch {epoch}"
                );
            }
            // Everything retracted: no state is left.
            let gone = |rows: &Rows| rows.iter().map(|(r, w)| (*r, -w)).collect::<Vec<_>>();
            if shape != Shape::Itself {
                term.begin(&gone(&edges)).expect("begin");
            }
            let out = state
                .refresh(delta_of(&gone(&anchor)), &mut term, WIDE)
                .expect("a refresh");
            apply(&mut result, &rows_of(&out));
            assert!(result.is_empty() && state.levels().is_empty());
            assert_eq!(term.join.stored(), [0, 0]);
        }
    }
}

/// A chain `0 → 1 → … → n` and the seed `(0, 0)`.
fn chain(n: i64, bounds: LoopBounds) -> (Paths, LoopState, Result<LoopDelta>) {
    let (mut term, mut state) = (Paths::new(Shape::LoopThenBase), LoopState::new(1));
    let edges: Vec<_> = (0..n).map(|i| ((i, Some(i + 1)), 1)).collect();
    term.begin(&edges).expect("begin");
    let out = state.refresh(delta_of(&[((0, Some(0)), 1)]), &mut term, bounds);
    term.join.end();
    term.steps = 0;
    (term, state, out)
}

fn class<T>(result: Result<T>) -> ErrorClass {
    let error = result.err().expect("an error");
    error.error_class()
}

#[test]
fn only_changed_levels_run() {
    let (mut term, mut state, out) = chain(50, WIDE);
    assert_eq!(out.expect("a refresh").rows().count(), 51);
    // No change: no level runs.
    let none = state.refresh(LoopDelta::default(), &mut term, WIDE);
    assert!(none.expect("a refresh").is_empty());
    assert_eq!(term.steps, 0);
    // A seed near the end: only the levels it reaches run, and the deeper ones keep their rows.
    let out = state.refresh(delta_of(&[((9, Some(49)), 1)]), &mut term, WIDE);
    let mut rows = rows_of(&out.expect("a refresh"));
    rows.sort_unstable();
    assert_eq!(rows, [((9, Some(49)), 1), ((9, Some(50)), 1)]);
    assert_eq!(term.steps, 2);
    assert_eq!(state.levels().len(), 51);
}

#[test]
fn a_new_cycle_hits_the_level_limit() {
    let (mut term, mut state, out) = chain(3, WIDE);
    out.expect("a refresh");
    term.begin(&[((3, Some(0)), 1)]).expect("begin");
    let out = state.refresh(LoopDelta::default(), &mut term, WIDE);
    assert_eq!(class(out), ErrorClass::RecursionLevelLimitExceeded);
}

#[test]
fn the_limits_are_those_of_the_batch_loop() {
    // Levels 0 to 3 have rows, so round 4 starts and finds nothing: it needs a limit of 4.
    let level = |level| LoopBounds { level, ..WIDE };
    let complete = |(_, state, out): (Paths, LoopState, Result<LoopDelta>)| {
        let mut rows = rows_of(&out.expect("a refresh"));
        rows.sort_unstable();
        let expected: Vec<(Row, i64)> = (0..4).map(|i| ((0, Some(i)), 1)).collect();
        assert_eq!(rows, expected);
        assert_eq!(state.levels(), [1, 1, 1, 1]);
    };
    complete(chain(3, level(4)));
    assert_eq!(
        class(chain(3, level(3)).2),
        ErrorClass::RecursionLevelLimitExceeded
    );
    let rows = |rows| LoopBounds { rows, ..WIDE };
    complete(chain(3, rows(4)));
    assert_eq!(
        class(chain(3, rows(3)).2),
        ErrorClass::RecursionRowLimitExceeded
    );
    // The levels above the changed ones count: 4 rows and one more seed that ends at once.
    let (mut term, mut state, out) = chain(3, rows(4));
    out.expect("a refresh");
    let out = state.refresh(delta_of(&[((8, Some(9)), 1)]), &mut term, rows(4));
    assert_eq!(class(out), ErrorClass::RecursionRowLimitExceeded);
}

#[test]
fn more_rows_than_a_count_holds_hit_the_row_limit() {
    let bounds = LoopBounds {
        rows: u64::MAX,
        ..WIDE
    };
    let many = |nodes: &[i64]| {
        let rows: Vec<_> = nodes.iter().map(|&n| ((n, Some(n)), i64::MAX)).collect();
        delta_of(&rows)
    };
    // One level past `u64::MAX`.
    let (mut term, mut state) = (Paths::new(Shape::LoopThenBase), LoopState::new(1));
    let out = state.refresh(many(&[1, 2, 3]), &mut term, bounds);
    assert_eq!(class(out), ErrorClass::RecursionRowLimitExceeded);
    // Two levels, each within it.
    let (mut term, mut state) = (Paths::new(Shape::LoopThenBase), LoopState::new(1));
    term.begin(&[((1, Some(2)), 1), ((2, Some(3)), 1)])
        .expect("begin");
    let out = state.refresh(many(&[1, 2]), &mut term, bounds);
    assert_eq!(class(out), ErrorClass::RecursionRowLimitExceeded);
}

#[test]
fn a_retraction_the_loop_never_had_is_an_error() {
    let (mut term, mut state) = (Paths::new(Shape::LoopThenBase), LoopState::new(1));
    let out = state.refresh(delta_of(&[((0, Some(0)), -1)]), &mut term, WIDE);
    assert_eq!(class(out), ErrorClass::KrishivIvmLateRetraction);
    // The same number of rows, but another row: the join state sees it.
    let (mut term, mut state, out) = chain(1, WIDE);
    out.expect("a refresh");
    let swap = delta_of(&[((5, Some(5)), -1), ((6, Some(6)), 1)]);
    let out = state.refresh(swap, &mut term, WIDE);
    assert_eq!(class(out), ErrorClass::KrishivIvmLateRetraction);
}

#[test]
fn a_weight_past_i64_is_an_error() {
    let mut delta = LoopDelta::default();
    delta.add(1, vec![1], i64::MAX).expect("add");
    let error = delta.add(1, vec![1], 1).expect_err("an overflow");
    assert_eq!(error.error_class(), ErrorClass::KrishivIvmWeightOverflow);
    let mut term = Paths::new(Shape::LoopThenBase);
    term.begin(&[((0, Some(1)), 2)]).expect("begin");
    let anchor = delta_of(&[((0, Some(0)), i64::MAX)]);
    let error = term.step(0, &anchor).expect_err("an overflow");
    assert_eq!(error.error_class(), ErrorClass::KrishivIvmWeightOverflow);
}

#[test]
fn a_join_checks_its_inputs() {
    assert_eq!(
        class(LoopJoin::new(2, &[], [LoopSide::Base; 2])),
        ErrorClass::InternalError
    );
    let mut itself = Paths::new(Shape::Itself);
    assert_eq!(class(itself.begin(&[])), ErrorClass::InternalError);
    let mut term = Paths::new(Shape::LoopThenBase);
    assert_eq!(
        class(term.join.step(0, [None, None])),
        ErrorClass::InternalError
    );
    assert_eq!(term.join.state_names(), ["loop_0.k1", "arr_1_0.k1"]);
}
