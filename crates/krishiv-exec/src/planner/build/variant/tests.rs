// SPDX-License-Identifier: Apache-2.0
//! The filter split of a scan with variant requests, and its `EXPLAIN` text.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_io::{ColumnPath, VariantField, VariantFieldKind, VariantRequest};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, CastMode, Expr, ExprNode, FunctionId, FunctionKind, Literal,
    ReadSource, ResolvedExpr, ResolvedFunction, Scan,
};
use krishiv_types::DataType;

use super::{shown, split};

fn col(id: u64, name: &str, t: DataType) -> BoundColumn {
    BoundColumn {
        id: AttrId(id),
        name: name.to_owned(),
        data_type: t,
        nullable: true,
    }
}

fn v() -> BoundColumn {
    col(1, "v", DataType::String)
}

fn k() -> BoundColumn {
    col(2, "k", DataType::Integer)
}

fn c(b: &BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        b.clone(),
    ))))
}

fn int(v: i32) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Literal(Literal::Integer(v))))
}

fn call(b: Builtin, args: Vec<Arc<Expr>>) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Builtin(b),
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

fn and(parts: Vec<Arc<Expr>>) -> Arc<Expr> {
    parts
        .into_iter()
        .reduce(|l, r| call(Builtin::And, vec![l, r]))
        .unwrap_or_else(|| int(0))
}

fn field(path: &str, data_type: DataType, fail_on_error: bool) -> VariantField {
    VariantField {
        kind: VariantFieldKind::Value,
        path: path.to_owned(),
        data_type,
        fail_on_error,
        time_zone: "UTC".to_owned(),
    }
}

fn scan(requested: bool) -> Scan {
    Scan {
        source: ReadSource::files("parquet", Vec::new(), BTreeMap::new()),
        output: vec![v(), k()],
        version: None,
        approx_nearest: None,
        variant_requests: if requested {
            vec![VariantRequest {
                column: ColumnPath::new("v"),
                fields: vec![
                    field("$.a", DataType::Long, true),
                    field("$.b", DataType::String, false),
                ],
            }]
        } else {
            Vec::new()
        },
    }
}

fn k_gt(n: i32) -> Arc<Expr> {
    call(Builtin::Gt, vec![c(&k()), int(n)])
}

#[test]
fn a_predicate_reading_no_requested_column_is_pushed_whole() {
    let p = and(vec![k_gt(1), call(Builtin::IsNotNull, vec![c(&v())])]);
    let (pushed, again) = split(&scan(false), &p, true);
    assert_eq!(pushed.as_deref(), Some(&*p));
    assert!(!again);
    let p = k_gt(1);
    let (pushed, again) = split(&scan(true), &p, true);
    assert_eq!(pushed.as_deref(), Some(&*p));
    assert!(!again);
}

#[test]
fn conjuncts_reading_a_requested_column_stay_above() {
    let p = and(vec![
        k_gt(1),
        call(Builtin::IsNotNull, vec![c(&v())]),
        k_gt(5),
    ]);
    let (pushed, again) = split(&scan(true), &p, true);
    assert_eq!(pushed.as_deref(), Some(&*and(vec![k_gt(1), k_gt(5)])));
    assert!(again);
    let only = call(Builtin::IsNull, vec![c(&v())]);
    assert_eq!(split(&scan(true), &only, true), (None, true));
}

#[test]
fn nothing_after_a_raising_requested_conjunct_is_pushed() {
    let cast = Arc::new(Expr::new(ExprNode::Cast {
        expr: c(&v()),
        to: DataType::Integer,
        mode: CastMode::Ansi,
    }));
    let p = and(vec![
        k_gt(1),
        call(Builtin::Gt, vec![cast, int(0)]),
        k_gt(5),
    ]);
    let (pushed, again) = split(&scan(true), &p, true);
    assert_eq!(pushed.as_deref(), Some(&*k_gt(1)));
    assert!(again);
}

#[test]
fn explain_lists_the_requests() {
    assert_eq!(shown(&scan(false)), None);
    assert_eq!(
        shown(&scan(true)).as_deref(),
        Some("VariantRequests: [v: $.a bigint, try $.b string]")
    );
}

#[test]
fn explain_names_a_nested_variant_by_its_path_and_a_null_test_by_itself() {
    let mut s = scan(true);
    s.variant_requests.push(VariantRequest {
        column: ColumnPath(vec!["s".to_owned(), "x".to_owned()]),
        fields: Vec::new(),
    });
    assert_eq!(
        shown(&s).as_deref(),
        Some("VariantRequests: [v: $.a bigint, try $.b string; s.x: (null test)]")
    );
}
