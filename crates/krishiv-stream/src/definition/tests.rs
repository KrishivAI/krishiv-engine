// SPDX-License-Identifier: Apache-2.0
//! Which edits of a query change its operators' hashes and which do not, and pinned values.

use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field};
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput};
use krishiv_plan::{
    BoundColumn, Builtin, ExprNode, FunctionId, FunctionKind, Literal, ResolvedExpr,
    ResolvedFunction,
};

use super::*;
use crate::lower::tests::leaf;

fn source(names: &[&str], nullable: bool) -> Definition {
    let fields: Vec<_> = (names.iter())
        .map(|n| Field::new(*n, ArrowType::Int64, nullable))
        .collect();
    Definition::source(SourceId(0), &Schema::new(fields)).unwrap()
}

fn column(id: u64) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Column(BoundColumn {
        id: AttrId(id),
        name: format!("c{id}"),
        data_type: DataType::Long,
        nullable: false,
    })))
}

fn greater(id: u64, than: i64) -> Arc<Expr> {
    let args = vec![
        Arc::new(column(id)),
        Arc::new(Expr::new(ExprNode::Literal(Literal::Long(than)))),
    ];
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Builtin(Builtin::Gt),
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::Boolean,
            nullable: true,
            deterministic: true,
        },
    ))))
}

fn filter(input: PhysNode, layout: &[u64], predicate: Arc<Expr>) -> PhysNode {
    PhysNode::Filter {
        input: Box::new(input),
        layout: layout.iter().copied().map(AttrId).collect(),
        predicate,
        subqueries: Vec::new(),
    }
}

fn project(input: PhysNode, layout: &[u64], items: Vec<ProjectItemPlan>) -> PhysNode {
    PhysNode::Project {
        input: Box::new(input),
        layout: layout.iter().copied().map(AttrId).collect(),
        items,
        nullable: None,
        subqueries: Vec::new(),
    }
}

fn at(index: usize) -> ProjectItemPlan {
    ProjectItemPlan::Column { index, name: None }
}

fn call(function: AggregateFunction, arg: usize) -> AggregateExpr {
    AggregateExpr::new(function, arg, ArrowType::Int64, "out")
}

fn by(group_by: Vec<usize>, aggregates: Vec<AggregateExpr>) -> AggregatePlan {
    AggregatePlan {
        distinct: vec![false; aggregates.len()],
        group_by,
        aggregates,
        output: AggregateOutput::Final,
        unsorted_map_keys_from: None,
        unique_keys: false,
        sorted_key: None,
    }
}

/// The hashes of `sum(second column)` by the first.
fn sum_by_first(rows: &Definition) -> OperatorHashes {
    let plan = by(vec![0], vec![call(AggregateFunction::Sum, 1)]);
    rows.aggregate(&plan).unwrap().0
}

#[test]
fn an_edit_that_keeps_the_meaning_keeps_the_hashes() {
    let abc = source(&["a", "b", "c"], false);
    let want = sum_by_first(&abc);
    assert_eq!(sum_by_first(&source(&["a", "b"], false)), want, "pruned");
    assert_eq!(sum_by_first(&source(&["a", "b"], true)), want, "nullable");

    // `c, a, b`, then `a, b` under other attribute ids.
    let turned = project(leaf(), &[10, 11, 12], vec![at(2), at(0), at(1)]);
    let turned = project(turned, &[20, 21, 22], vec![at(1), at(2)]);
    assert_eq!(
        sum_by_first(&abc.above(&turned).unwrap()),
        want,
        "reordered"
    );

    let mut named = call(AggregateFunction::Sum, 1);
    named.name = "total".to_owned();
    let named = abc.aggregate(&by(vec![0], vec![named])).unwrap().0;
    assert_eq!(named, want, "another output name");
}

#[test]
fn another_input_or_key_changes_the_lineage_and_another_call_the_detail() {
    let abc = source(&["a", "b", "c"], false);
    let want = sum_by_first(&abc);
    let kept = |than| {
        let above = filter(leaf(), &[0, 1, 2], greater(0, than));
        sum_by_first(&abc.above(&above).unwrap())
    };
    let hashes = |plan| abc.aggregate(&plan).unwrap().0;

    let (one, two) = (kept(1), kept(2));
    assert_ne!(one.lineage, want.lineage, "a filter");
    assert_ne!(one.lineage, two.lineage, "another filter");
    assert_eq!(one.detail, two.detail);
    let keyed = hashes(by(vec![2], vec![call(AggregateFunction::Sum, 1)]));
    assert_ne!(keyed.lineage, want.lineage, "another key");

    let mut masked = call(AggregateFunction::Sum, 1);
    masked.mask = Some(2);
    for (calls, what) in [
        (vec![call(AggregateFunction::Sum, 2)], "another argument"),
        (vec![call(AggregateFunction::Max, 1)], "another function"),
        (vec![masked], "a FILTER"),
        (
            vec![
                call(AggregateFunction::Sum, 1),
                call(AggregateFunction::Sum, 1),
            ],
            "one more call",
        ),
    ] {
        let changed = hashes(by(vec![0], calls));
        assert_eq!(changed.lineage, want.lineage, "{what}");
        assert_ne!(changed.detail, want.detail, "{what}");
    }

    let other = Definition::source(
        SourceId(1),
        &Schema::new(vec![
            Field::new("a", ArrowType::Int64, false),
            Field::new("b", ArrowType::Int64, false),
        ]),
    );
    assert_ne!(
        sum_by_first(&other.unwrap()).lineage,
        want.lineage,
        "another source"
    );
}

/// The results of an aggregate are other columns than its input, and tell its calls apart.
#[test]
fn an_aggregate_over_an_aggregate_follows_its_calls() {
    let abc = source(&["a", "b", "c"], false);
    let over = |function| {
        let below = abc
            .aggregate(&by(vec![0], vec![call(function, 1)]))
            .unwrap()
            .1;
        sum_by_first(&below)
    };
    let (sum, max) = (over(AggregateFunction::Sum), over(AggregateFunction::Max));
    assert_eq!(sum.lineage, max.lineage);
    assert_ne!(sum.detail, max.detail);
    assert_ne!(sum.lineage, sum_by_first(&abc).lineage);
}

#[test]
fn a_column_the_input_lacks_is_an_internal_error() {
    let a = source(&["a"], false);
    for above in [
        project(leaf(), &[0], vec![at(1)]),
        project(leaf(), &[0, 1], vec![at(0)]),
        filter(leaf(), &[0], greater(5, 1)),
    ] {
        let error = a.above(&above).unwrap_err().to_string();
        assert!(
            error.contains("the definition of a streaming query"),
            "{error}"
        );
    }
}

/// Checkpoints hold these values: a change here needs a new `LINEAGE_VERSION`.
#[test]
fn the_stored_values_never_change() {
    let rows = source(&["a", "b"], false);
    let above = filter(leaf(), &[0, 1], greater(0, 1));
    let hashes = sum_by_first(&rows.above(&above).unwrap());
    assert_eq!(
        (hashes.lineage, hashes.detail),
        (8_472_076_858_925_453_639, 4_993_733_814_892_336_224)
    );
}
