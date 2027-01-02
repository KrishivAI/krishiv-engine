// SPDX-License-Identifier: Apache-2.0
//! The invertible aggregate state (`krishiv_exec::ivm::agg_state`) against batch `GROUP BY`: COUNT, SUM,
//! `try_sum`, AVG over INT, DECIMAL and DOUBLE (values whose sums are exact in any order), and the overflow edges at the bounds of BIGINT and DECIMAL(38). AVG over
//! BIGINT is not covered: past 2^53 the batch answer depends on the order of the rows.

use std::collections::BTreeMap;

use arrow_buffer::i256;
use arrow_schema::DataType;
use krishiv_common::error::ErrorClass;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction as F};
use krishiv_exec::ivm::agg_state::{GroupState, IvmAggSpec};
use krishiv_kernels::text::java_double_string;

use crate::changes::{Bag, Changes, apply, fixed_seeds, seeds};
use crate::reference::{Batch, Col, Ty, decimal, double};

/// One shape: the value column's type, its value domain and the aggregate calls.
struct Shape {
    value: Ty,
    domain: Vec<Option<i128>>,
    calls: Vec<F>,
    epochs: usize,
}

fn arrow(t: Ty) -> DataType {
    match t {
        Ty::Int => DataType::Int32,
        Ty::BigInt => DataType::Int64,
        Ty::Decimal(p, s) => DataType::Decimal128(p, s),
        Ty::Double => DataType::Float64,
    }
}

fn sql_name(f: &F) -> &'static str {
    match f {
        F::Count => "count",
        F::Sum => "sum",
        F::TrySum => "try_sum",
        F::Avg => "avg",
        F::TryAvg => "try_avg",
        _ => unreachable!("only invertible calls"),
    }
}

/// The emitted value as the session prints it.
pub(crate) fn render(spec: &IvmAggSpec, v: Option<i128>) -> String {
    match (v, spec.result_type()) {
        (None, _) => "NULL".into(),
        (Some(v), DataType::Decimal128(_, s) | DataType::Decimal64(_, s)) => decimal(v, *s),
        (Some(v), DataType::Float64) => java_double_string(double(v)),
        (Some(v), _) => v.to_string(),
    }
}

/// Runs one shape for one seed: after every epoch the incremental groups equal the batch `GROUP BY`, or both
/// fail with the same class at the same epoch.
/// Returns how many epochs ended in the same error on both sides and how many were range-guarded.
fn run(shape: &Shape, seed: u64, batch: &mut Batch) -> (usize, usize) {
    let (mut errors, mut guards) = (0, 0);
    let cols = [
        Col {
            name: "k",
            ty: Ty::Int,
        },
        Col {
            name: "v",
            ty: shape.value,
        },
    ];
    let domains = [
        vec![None, Some(0), Some(1), Some(2), Some(3)],
        shape.domain.clone(),
    ];
    let specs: Vec<IvmAggSpec> = shape
        .calls
        .iter()
        .map(|f| {
            IvmAggSpec::new(
                &AggregateExpr::new(f.clone(), 1, arrow(shape.value), "a"),
                true,
            )
            .expect("incremental")
        })
        .collect();
    let select = format!(
        "SELECT k, {} FROM t GROUP BY k",
        shape
            .calls
            .iter()
            .map(|f| format!("{}(v)", sql_name(f)))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let mut changes = Changes::new(seed, &domains);
    let mut inputs = Bag::new();
    let mut groups: BTreeMap<Option<i128>, GroupState> = BTreeMap::new();
    for epoch in 0..shape.epochs {
        for (row, w) in changes.epoch(6) {
            apply(&mut inputs, &row, w);
            let values: Vec<_> = specs.iter().map(|_| row[1]).collect();
            groups
                .entry(row[0])
                .or_insert_with(|| GroupState::new(&specs))
                .apply(&values, w)
                .unwrap_or_else(|e| panic!("seed {seed} epoch {epoch}: apply {e:?}"));
        }
        groups.retain(|_, g| g.rows() != 0);
        let ivm: Result<Vec<Vec<String>>, ErrorClass> = groups
            .iter()
            .map(|(k, g)| {
                let mut out = vec![k.map_or_else(|| "NULL".into(), |k| k.to_string())];
                for (spec, state) in specs.iter().zip(g.calls()) {
                    let v = state.emit(spec).map_err(|e| e.error_class())?;
                    out.push(render(spec, v));
                }
                Ok(out)
            })
            .collect();
        let ivm = ivm.map(|mut r| {
            r.sort();
            r
        });
        let expected = batch.run(&cols, &inputs, &select);
        // Spark sums in input order, so a group whose partial sums leave the range while the exact sum fits
        // (the range guard, design r12) has an order-dependent batch answer: an error for this order, the
        // exact sum for another. There the IVM value must be the exact sum, checked here, not batch's error.
        let guarded = groups.values().any(|g| {
            specs
                .iter()
                .zip(g.calls())
                .any(|(spec, st)| st.range_guard_hit(spec))
        });
        if guarded
            && expected.is_err()
            && let Ok(rows) = &ivm
        {
            assert_eq!(
                rows,
                &exact(&shape.calls, &specs, &inputs),
                "seed {seed} epoch {epoch}: guarded groups"
            );
            guards += 1;
            continue;
        }
        let ivm = ivm.map_err(Some);
        let expected = expected.map_err(|class| ErrorClass::from_name(&class));
        errors += usize::from(ivm.is_err());
        assert_eq!(
            ivm, expected,
            "seed {seed} epoch {epoch}: {select} over {inputs:?}"
        );
    }
    (errors, guards)
}

/// COUNT and SUM per group computed exactly (in `i256`) from the bag: the answer for a range-guarded group.
fn exact(calls: &[F], specs: &[IvmAggSpec], inputs: &Bag) -> Vec<Vec<String>> {
    let mut sums: BTreeMap<Option<i128>, (i128, Option<i256>)> = BTreeMap::new();
    for (row, &w) in inputs {
        let e = sums.entry(row[0]).or_insert((0, None));
        if let Some(v) = row[1] {
            e.0 += i128::from(w);
            e.1 = Some(
                e.1.unwrap_or(i256::ZERO) + i256::from_i128(v) * i256::from_i128(i128::from(w)),
            );
        }
    }
    let mut out: Vec<Vec<String>> = sums
        .into_iter()
        .map(|(k, (count, sum))| {
            let mut r = vec![k.map_or_else(|| "NULL".into(), |k| k.to_string())];
            for (f, spec) in calls.iter().zip(specs) {
                r.push(match f {
                    F::Count => count.to_string(),
                    _ => render(spec, sum.map(|s| s.to_i128().expect("a guarded sum fits"))),
                });
            }
            r
        })
        .collect();
    out.sort();
    out
}

#[test]
fn ivm_oracle_agg_int_decimal() {
    let shapes = [
        Shape {
            value: Ty::Int,
            domain: vec![
                None,
                Some(0),
                Some(1),
                Some(-1),
                Some(17),
                Some(-1000),
                Some(i128::from(i32::MAX)),
                Some(i128::from(i32::MIN)),
            ],
            calls: vec![F::Count, F::Sum, F::TrySum, F::Avg, F::TryAvg],
            epochs: 12,
        },
        Shape {
            value: Ty::Decimal(10, 2),
            domain: vec![
                None,
                Some(0),
                Some(1),
                Some(-1),
                Some(12_345),
                Some(-99_999),
                Some(9_999_999_999),
                Some(-9_999_999_999),
            ],
            calls: vec![F::Count, F::Sum, F::TrySum, F::Avg, F::TryAvg],
            epochs: 12,
        },
    ];
    let mut batch = Batch::new();
    for seed in seeds() {
        for shape in &shapes {
            run(shape, seed, &mut batch);
        }
    }
}

#[test]
fn ivm_oracle_agg_double() {
    let of = |x: f64| Some(i128::from(x.to_bits()));
    // Every partial sum is a multiple of 1/4 below 2^51, so the batch sum is exact in any order.
    let finite = [0.0, -0.0, 0.5, -0.25, 1.75, -1000.0, 1_099_511_627_776.25];
    let special = [0.5, -0.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN];
    let shape = |values: &[f64]| Shape {
        value: Ty::Double,
        domain: [None]
            .into_iter()
            .chain(values.iter().map(|&x| of(x)))
            .collect(),
        calls: vec![F::Count, F::Sum, F::TrySum, F::Avg, F::TryAvg],
        epochs: 12,
    };
    let shapes = [shape(&finite), shape(&special)];
    let mut batch = Batch::new();
    for seed in seeds() {
        for shape in &shapes {
            run(shape, seed, &mut batch);
        }
    }
}

#[test]
fn ivm_oracle_overflow_edges() {
    let shapes = [
        Shape {
            value: Ty::BigInt,
            domain: vec![
                None,
                Some(1),
                Some(-1),
                Some(i128::from(i64::MAX)),
                Some(i128::from(i64::MIN)),
            ],
            calls: vec![F::Count, F::Sum],
            epochs: 10,
        },
        Shape {
            value: Ty::Decimal(38, 0),
            domain: vec![
                None,
                Some(1),
                Some(-1),
                Some(10_i128.pow(38) - 1),
                Some(1 - 10_i128.pow(38)),
            ],
            calls: vec![F::Count, F::Sum, F::TrySum],
            epochs: 10,
        },
    ];
    let mut batch = Batch::new();
    let (mut errors, mut guards) = (0, 0);
    for seed in seeds() {
        for shape in &shapes {
            let (e, g) = run(shape, seed, &mut batch);
            errors += e;
            guards += g;
        }
    }
    if fixed_seeds() {
        assert!(
            errors > 0 && guards > 0,
            "the edges were not reached: {errors} error epochs, {guards} guarded"
        );
    }
}
