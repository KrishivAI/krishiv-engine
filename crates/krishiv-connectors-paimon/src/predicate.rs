// SPDX-License-Identifier: Apache-2.0
//! Our pushed filters as the library's, to skip partitions, buckets and files.
//!
//! The filter above the scan stays, so a translation may keep more rows than the filter does and
//! never fewer. What has no safe translation is left out: a collated comparison, floating-point
//! literals (`NaN` orders differently), `char(n)` columns (padding), timestamps finer than the
//! microseconds the engine reads, and nested columns.

use krishiv_io::{CmpOp, Collation, ColumnPath, PushdownExpr, ScalarValue};
use paimon::spec::{DataField, DataType, Datum, Predicate, PredicateBuilder};

/// `expr` over the columns `fields`, or `None` when nothing of it can be pushed.
pub(crate) fn translate(expr: &PushdownExpr, fields: &[DataField]) -> Option<Predicate> {
    let builder = PredicateBuilder::new(fields);
    walk(expr, fields, &builder).map(|(p, _)| p)
}

/// The translation and whether it is exact, not a superset.
fn walk(
    expr: &PushdownExpr,
    fields: &[DataField],
    to: &PredicateBuilder,
) -> Option<(Predicate, bool)> {
    let exact = |p: paimon::Result<Predicate>| Some((p.ok()?, true));
    match expr {
        PushdownExpr::Cmp {
            column,
            op,
            value,
            collation: Collation::Utf8Binary,
        } => {
            let field = field(column, fields)?;
            let (name, value) = (field.name(), datum(field, value)?);
            exact(match op {
                CmpOp::Eq => to.equal(name, value),
                CmpOp::NotEq => to.not_equal(name, value),
                CmpOp::Lt => to.less_than(name, value),
                CmpOp::LtEq => to.less_or_equal(name, value),
                CmpOp::Gt => to.greater_than(name, value),
                CmpOp::GtEq => to.greater_or_equal(name, value),
            })
        }
        PushdownExpr::In {
            column,
            values,
            collation: Collation::Utf8Binary,
        } if !values.is_empty() => {
            let field = field(column, fields)?;
            let values = values.iter().map(|v| datum(field, v));
            exact(to.is_in(field.name(), values.collect::<Option<Vec<_>>>()?))
        }
        PushdownExpr::IsNull(column) => exact(to.is_null(field(column, fields)?.name())),
        PushdownExpr::IsNotNull(column) => exact(to.is_not_null(field(column, fields)?.name())),
        PushdownExpr::StartsWith {
            column,
            prefix,
            collation: Collation::Utf8Binary,
        } => {
            let field = field(column, fields)?;
            let prefix = datum(field, &ScalarValue::Utf8(prefix.clone()))?;
            exact(to.starts_with(field.name(), prefix))
        }
        PushdownExpr::And(parts) => {
            let kept: Vec<_> = parts.iter().filter_map(|p| walk(p, fields, to)).collect();
            if kept.is_empty() {
                return None;
            }
            let all = kept.len() == parts.len() && kept.iter().all(|(_, exact)| *exact);
            Some((
                Predicate::and(kept.into_iter().map(|(p, _)| p).collect()),
                all,
            ))
        }
        PushdownExpr::Or(parts) if !parts.is_empty() => {
            let kept = parts
                .iter()
                .map(|p| walk(p, fields, to))
                .collect::<Option<Vec<_>>>()?;
            let all = kept.iter().all(|(_, exact)| *exact);
            Some((
                Predicate::or(kept.into_iter().map(|(p, _)| p).collect()),
                all,
            ))
        }
        // The negation of a superset would drop rows.
        PushdownExpr::Not(inner) => match walk(inner, fields, to)? {
            (p, true) => Some((Predicate::negate(p), true)),
            (_, false) => None,
        },
        _ => None,
    }
}

/// The top-level column `column`.
fn field<'a>(column: &ColumnPath, fields: &'a [DataField]) -> Option<&'a DataField> {
    let [name] = column.0.as_slice() else {
        return None;
    };
    fields.iter().find(|f| f.name() == name)
}

/// `value` as a literal of `field`, when it has exactly the column's type.
fn datum(field: &DataField, value: &ScalarValue) -> Option<Datum> {
    let instant = |micros: i64| {
        let nanos = i32::try_from(micros.rem_euclid(1000)).ok()? * 1000;
        Some((micros.div_euclid(1000), nanos))
    };
    Some(match (field.data_type(), value) {
        (DataType::Boolean(_), ScalarValue::Boolean(v)) => Datum::Bool(*v),
        (DataType::TinyInt(_), ScalarValue::Int8(v)) => Datum::TinyInt(*v),
        (DataType::SmallInt(_), ScalarValue::Int16(v)) => Datum::SmallInt(*v),
        (DataType::Int(_), ScalarValue::Int32(v)) => Datum::Int(*v),
        (DataType::BigInt(_), ScalarValue::Int64(v)) => Datum::Long(*v),
        (DataType::VarChar(_), ScalarValue::Utf8(v)) => Datum::String(v.clone()),
        (DataType::Date(_), ScalarValue::Date32(v)) => Datum::Date(*v),
        (DataType::Timestamp(t), ScalarValue::TimestampNtzMicros(v)) if t.precision() <= 6 => {
            let (millis, nanos) = instant(*v)?;
            Datum::Timestamp { millis, nanos }
        }
        (DataType::LocalZonedTimestamp(t), ScalarValue::TimestampMicros(v))
            if t.precision() <= 6 =>
        {
            let (millis, nanos) = instant(*v)?;
            Datum::LocalZonedTimestamp { millis, nanos }
        }
        (
            DataType::Decimal(t),
            ScalarValue::Decimal128 {
                unscaled,
                precision,
                scale,
            },
        ) if t.precision() == u32::from(*precision)
            && i64::from(t.scale()) == i64::from(*scale) =>
        {
            Datum::Decimal {
                unscaled: *unscaled,
                precision: t.precision(),
                scale: t.scale(),
            }
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use paimon::spec::{BigIntType, DoubleType, TimestampType, VarCharType};

    fn fields() -> Vec<DataField> {
        let field = |id, name: &str, t| DataField::new(id, name.to_owned(), t);
        vec![
            field(0, "id", DataType::BigInt(BigIntType::new())),
            field(1, "x", DataType::Double(DoubleType::new())),
            field(2, "s", DataType::VarChar(VarCharType::string_type())),
            field(3, "n", DataType::Timestamp(TimestampType::new(9).unwrap())),
        ]
    }

    fn eq(name: &str, value: ScalarValue) -> PushdownExpr {
        PushdownExpr::eq(ColumnPath(vec![name.to_owned()]), value)
    }

    #[test]
    fn literals_of_the_columns_type_are_pushed_and_others_are_not() {
        assert!(translate(&eq("id", ScalarValue::Int64(1)), &fields()).is_some());
        assert!(translate(&eq("s", ScalarValue::Utf8("a".into())), &fields()).is_some());
        for refused in [
            eq("id", ScalarValue::Int32(1)),
            eq("x", ScalarValue::Float64(1.0)),
            eq("n", ScalarValue::TimestampNtzMicros(1)),
            eq("nowhere", ScalarValue::Int64(1)),
        ] {
            assert!(translate(&refused, &fields()).is_none(), "{refused:?}");
        }
    }

    #[test]
    fn a_partial_conjunction_is_kept_but_never_negated() {
        let (good, bad) = (
            eq("id", ScalarValue::Int64(1)),
            eq("x", ScalarValue::Float64(1.0)),
        );
        let both = PushdownExpr::And(vec![good.clone(), bad.clone()]);
        assert!(translate(&both, &fields()).is_some());
        assert!(translate(&PushdownExpr::Not(Box::new(both)), &fields()).is_none());
        assert!(translate(&PushdownExpr::Or(vec![good.clone(), bad]), &fields()).is_none());
        assert!(translate(&PushdownExpr::Not(Box::new(good)), &fields()).is_some());
    }
}
