// SPDX-License-Identifier: Apache-2.0
//! The engine's filters as the SDK's: what a connector is offered.
//!
//! Only a filter whose every part has an SDK form is offered (a conjunct is `Exact` or it is not
//! pushed, so a partial `And` would be wrong). Left out: `StartsWith`, `Contains`, membership
//! filters, any collation but `UTF8_BINARY`, and literals of the decimal, date and timestamp types.
//! Also left out in 0.4, because a store's own null handling gets them wrong under `Exact` (the
//! semantics are on `krishiv_connector_sdk::Filter`): `NOT`, `<>`, and a NULL literal anywhere (a
//! comparison with NULL is never TRUE; many stores read `= NULL` as `IS NULL`).

use krishiv_connector_sdk::{CompareOp, Filter, Literal};
use krishiv_io::{CmpOp, Collation, PushdownExpr, ScalarValue};

/// `expr` as an SDK filter, or `None` when any part has no SDK form.
pub(super) fn to_filter(expr: &PushdownExpr) -> Option<Filter> {
    Some(match expr {
        PushdownExpr::Cmp {
            column,
            op,
            value,
            collation,
        } => {
            binary(collation)?;
            Filter::Compare {
                column: column.0.clone(),
                op: op_of(*op)?,
                value: literal(value)?,
            }
        }
        PushdownExpr::In {
            column,
            values,
            collation,
        } => {
            binary(collation)?;
            Filter::In {
                column: column.0.clone(),
                values: values.iter().map(literal).collect::<Option<_>>()?,
            }
        }
        PushdownExpr::IsNull(c) => Filter::IsNull(c.0.clone()),
        PushdownExpr::IsNotNull(c) => Filter::IsNotNull(c.0.clone()),
        PushdownExpr::And(parts) => {
            Filter::And(parts.iter().map(to_filter).collect::<Option<_>>()?)
        }
        PushdownExpr::Or(parts) => Filter::Or(parts.iter().map(to_filter).collect::<Option<_>>()?),
        // `NOT` is not offered in 0.4 (module docs).
        _ => return None,
    })
}

fn binary(collation: &Collation) -> Option<()> {
    matches!(collation, Collation::Utf8Binary).then_some(())
}

fn op_of(op: CmpOp) -> Option<CompareOp> {
    Some(match op {
        CmpOp::Eq => CompareOp::Eq,
        CmpOp::Lt => CompareOp::Lt,
        CmpOp::LtEq => CompareOp::LtEq,
        CmpOp::Gt => CompareOp::Gt,
        CmpOp::GtEq => CompareOp::GtEq,
        // `<>` is not offered in 0.4 (module docs).
        _ => return None,
    })
}

fn literal(value: &ScalarValue) -> Option<Literal> {
    Some(match value {
        ScalarValue::Boolean(b) => Literal::Bool(*b),
        ScalarValue::Int8(v) => Literal::Int(i64::from(*v)),
        ScalarValue::Int16(v) => Literal::Int(i64::from(*v)),
        ScalarValue::Int32(v) => Literal::Int(i64::from(*v)),
        ScalarValue::Int64(v) => Literal::Int(*v),
        ScalarValue::Float32(v) => Literal::Float(f64::from(*v)),
        ScalarValue::Float64(v) => Literal::Float(*v),
        ScalarValue::Utf8(s) => Literal::Str(s.clone()),
        ScalarValue::Binary(b) => Literal::Bytes(b.clone()),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use krishiv_io::ColumnPath;

    fn col(n: &str) -> ColumnPath {
        ColumnPath(vec![n.to_owned()])
    }

    #[test]
    fn a_comparison_maps() {
        let e = PushdownExpr::Cmp {
            column: col("a"),
            op: CmpOp::Gt,
            value: ScalarValue::Int32(3),
            collation: Collation::Utf8Binary,
        };
        assert_eq!(
            to_filter(&e),
            Some(Filter::Compare {
                column: vec!["a".into()],
                op: CompareOp::Gt,
                value: Literal::Int(3)
            })
        );
    }

    #[test]
    fn a_part_without_an_sdk_form_drops_the_whole_filter() {
        let ok = PushdownExpr::IsNull(col("a"));
        let bad = PushdownExpr::StartsWith {
            column: col("b"),
            prefix: "x".into(),
            collation: Collation::Utf8Binary,
        };
        assert!(to_filter(&PushdownExpr::And(vec![ok.clone(), bad])).is_none());
        assert!(to_filter(&PushdownExpr::And(vec![ok.clone(), ok])).is_some());
        let lcase = PushdownExpr::Cmp {
            column: col("a"),
            op: CmpOp::Eq,
            value: ScalarValue::Utf8("x".into()),
            collation: Collation::Other("UTF8_LCASE".into()),
        };
        assert!(to_filter(&lcase).is_none());
        let date = PushdownExpr::Cmp {
            column: col("a"),
            op: CmpOp::Eq,
            value: ScalarValue::Date32(1),
            collation: Collation::Utf8Binary,
        };
        assert!(to_filter(&date).is_none());
    }

    /// A comparison with NULL is never TRUE, and a store's own `= NULL` may mean `IS NULL`: never offered.
    #[test]
    fn a_null_literal_is_never_offered() {
        let eq_null = PushdownExpr::Cmp {
            column: col("a"),
            op: CmpOp::Eq,
            value: ScalarValue::Null,
            collation: Collation::Utf8Binary,
        };
        assert!(to_filter(&eq_null).is_none());
        let in_null = PushdownExpr::In {
            column: col("a"),
            values: vec![ScalarValue::Int32(1), ScalarValue::Null],
            collation: Collation::Utf8Binary,
        };
        assert!(to_filter(&in_null).is_none());
        let is_null = PushdownExpr::IsNull(col("a"));
        assert_eq!(to_filter(&is_null), Some(Filter::IsNull(vec!["a".into()])));
    }

    /// `NOT` and `<>` are where a naive two-valued evaluation returns NULL rows: not offered in 0.4.
    #[test]
    fn not_and_not_equal_are_not_offered() {
        let gt = PushdownExpr::Cmp {
            column: col("a"),
            op: CmpOp::Gt,
            value: ScalarValue::Int32(3),
            collation: Collation::Utf8Binary,
        };
        assert!(to_filter(&PushdownExpr::Not(Box::new(gt.clone()))).is_none());
        assert!(
            to_filter(&PushdownExpr::Or(vec![
                gt.clone(),
                PushdownExpr::Not(Box::new(gt))
            ]))
            .is_none()
        );
        let ne = PushdownExpr::Cmp {
            column: col("a"),
            op: CmpOp::NotEq,
            value: ScalarValue::Int32(3),
            collation: Collation::Utf8Binary,
        };
        assert!(to_filter(&ne).is_none());
    }
}
