// SPDX-License-Identifier: Apache-2.0
//! The F-C2b refusals SQL cannot reach, on hand-built inputs: `one_row_per_group` (a union row
//! alone in its aggregate group) and `finalized` (every output a finalisable merge). Each refusal
//! sits beside the accepted shape it breaks, so the named condition is what refuses.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, LogicalPlan,
    PlanNode, ReadSource, ResolvedExpr, ResolvedFunction, Scan,
};
use krishiv_types::DataType;

use super::{finalized, one_row_per_group};
use crate::expr::{call, column, lit};

fn long(id: u64, name: &str) -> BoundColumn {
    BoundColumn {
        id: AttrId(id),
        name: name.to_owned(),
        data_type: DataType::Long,
        nullable: true,
    }
}

/// `P`'s keys `a`, `b` and state `s`.
fn a() -> BoundColumn {
    long(1, "a")
}
fn b() -> BoundColumn {
    long(2, "b")
}
fn s() -> BoundColumn {
    long(3, "s")
}

fn int(v: i32) -> Arc<Expr> {
    lit(Literal::Integer(v))
}

fn null() -> Arc<Expr> {
    lit(Literal::Null(Some(DataType::Long)))
}

/// The expansion's outputs, one per item position: ids 10, 11, ...
fn outputs(n: u64) -> Vec<BoundColumn> {
    (0..n).map(|i| long(10 + i, &format!("o{i}"))).collect()
}

fn group(ids: &[u64]) -> Vec<Arc<Expr>> {
    ids.iter().map(|i| column(&long(*i, "g"))).collect()
}

/// `ROLLUP(a, b)` without the grand total: `(a, b, 0, s)` and `(a, NULL, 1, s)`, the third
/// position Spark's grouping id.
fn rollup() -> (Vec<Vec<Arc<Expr>>>, Vec<Vec<AttrId>>) {
    (
        vec![
            vec![column(&a()), column(&b()), int(0), column(&s())],
            vec![column(&a()), null(), int(1), column(&s())],
        ],
        vec![vec![AttrId(1), AttrId(2)], vec![AttrId(1)]],
    )
}

fn alias(expr: Arc<Expr>, id: u64) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
        expr,
        output: long(id, "x"),
    })))
}

/// A `Project` of `exprs` (its input is not read).
fn project(exprs: Vec<Arc<Expr>>) -> Arc<LogicalPlan> {
    let scan = Arc::new(LogicalPlan::new(PlanNode::Scan(Scan {
        variant_requests: Vec::new(),
        approx_nearest: None,
        source: ReadSource::Table {
            time_travel: None,
            name: vec!["t".to_owned()],
            options: BTreeMap::new(),
        },
        output: Vec::new(),
        version: None,
    })));
    Arc::new(LogicalPlan::new(PlanNode::Project { input: scan, exprs }))
}

#[test]
fn bare_keys_and_distinct_grouping_ids_are_one_row_per_group() {
    let (items, sets) = rollup();
    assert!(one_row_per_group(
        &items,
        &sets,
        &outputs(4),
        &[],
        &group(&[10, 11, 12])
    ));
}

/// Without the grouping id `(1, NULL)` of the coarser set and a real NULL `b` of the finer
/// one share a group.
#[test]
fn no_grouping_id_refuses() {
    let items = vec![
        vec![column(&a()), column(&b()), column(&s())],
        vec![column(&a()), null(), column(&s())],
    ];
    let sets = vec![vec![AttrId(1), AttrId(2)], vec![AttrId(1)]];
    assert!(!one_row_per_group(
        &items,
        &sets,
        &outputs(3),
        &[],
        &group(&[10, 11])
    ));
    // The grouping id present but not grouped on is the same.
    let (items, sets) = rollup();
    assert!(!one_row_per_group(
        &items,
        &sets,
        &outputs(4),
        &[],
        &group(&[10, 11])
    ));
}

/// `GROUPING SETS ((a, b), (a, b))` has one grouping id for both sets: without Spark's
/// position column the two copies of a row share a group; with it they do not.
#[test]
fn duplicate_sets_need_a_position_column() {
    let row = |gid: i32| vec![column(&a()), column(&b()), int(gid), column(&s())];
    let sets = vec![vec![AttrId(1), AttrId(2)]; 2];
    let items = vec![row(0), row(0)];
    assert!(!one_row_per_group(
        &items,
        &sets,
        &outputs(4),
        &[],
        &group(&[10, 11, 12])
    ));
    let positioned = |pos: i32| {
        let mut r = row(0);
        r.insert(3, int(pos));
        r
    };
    let items = vec![positioned(0), positioned(1)];
    assert!(one_row_per_group(
        &items,
        &sets,
        &outputs(5),
        &[],
        &group(&[10, 11, 12, 13])
    ));
}

/// A branch item `a % 10` keyed on `a`: two `a` groups of the merged partial can share an
/// aggregate group.
#[test]
fn a_function_of_a_key_refuses() {
    let (mut items, sets) = rollup();
    items[0][0] = call(
        Builtin::Remainder,
        vec![column(&a()), int(10)],
        DataType::Long,
    );
    assert!(!one_row_per_group(
        &items,
        &sets,
        &outputs(4),
        &[],
        &group(&[10, 11, 12])
    ));
}

/// A spine projection computing `o0 + 1` from the key's position: the grouping reads the
/// computed value, not the key. A plain rename of the same position is accepted.
#[test]
fn a_spine_computing_a_key_refuses() {
    let (items, sets) = rollup();
    let rest = || vec![column(&long(11, "o1")), column(&long(12, "o2"))];
    let computed = project(
        [
            vec![alias(
                call(
                    Builtin::Add,
                    vec![column(&long(10, "o0")), int(1)],
                    DataType::Long,
                ),
                20,
            )],
            rest(),
        ]
        .concat(),
    );
    let g = group(&[20, 11, 12]);
    assert!(!one_row_per_group(
        &items,
        &sets,
        &outputs(4),
        &[computed],
        &g
    ));
    let renamed = project([vec![alias(column(&long(10, "o0")), 20)], rest()].concat());
    assert!(one_row_per_group(
        &items,
        &sets,
        &outputs(4),
        &[renamed],
        &g
    ));
}

/// A grouping that omits `b`: the finer set's `b` groups merge.
#[test]
fn a_grouping_omitting_a_key_refuses() {
    let (items, sets) = rollup();
    assert!(!one_row_per_group(
        &items,
        &sets,
        &outputs(4),
        &[],
        &group(&[10, 12])
    ));
}

fn sum(arg: Arc<Expr>, filter: Option<Arc<Expr>>) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Registry {
                name: "sum".to_owned(),
                id: 1,
            },
            kind: FunctionKind::Aggregate,
            args: vec![arg],
            distinct: false,
            filter,
            within_group: Vec::new(),
            data_type: DataType::Long,
            nullable: true,
            deterministic: true,
        },
    ))))
}

fn merge() -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::StateInput {
        columns: vec![column(&s())],
        raw_type: DataType::Long,
    })))
}

fn finalises(e: &Arc<Expr>) -> bool {
    let mut found = false;
    let _ = Arc::clone(e).transform_down(&mut |x: Arc<Expr>| {
        found |= matches!(
            x.node,
            ExprNode::Resolved(ResolvedExpr::FinalizeState { .. })
        );
        Ok::<_, std::convert::Infallible>(x)
    });
    found
}

/// A state merge, alone or inside an expression, becomes a `FinalizeState`; an output still
/// calling an aggregate (raw values, or a merge with a `FILTER`) needs the merge above.
#[test]
fn only_state_merges_finalise() {
    let plus = call(
        Builtin::Add,
        vec![sum(merge(), None), int(1)],
        DataType::Long,
    );
    let out = finalized(&[sum(merge(), None), plus, column(&a())]).expect("finalised");
    assert!(finalises(&out[0]) && finalises(&out[1]), "{out:?}");
    assert!(finalized(&[sum(column(&a()), None)]).is_none());
    assert!(finalized(&[sum(merge(), Some(column(&b())))]).is_none());
    assert!(finalized(&[sum(merge(), None), sum(column(&a()), None)]).is_none());
}
