// SPDX-License-Identifier: Apache-2.0
//! [`Filter::evaluate`]: the reference evaluation of a filter over an Arrow batch, under the rules
//! documented on [`Filter`] (SQL three-valued logic, Spark's NaN ordering, UTF-8 byte order).

use std::cmp::Ordering;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::DataType;

use crate::{CompareOp, ConnectorError, Filter, Literal};

impl Filter {
    /// The filter's value on each row of `batch`: `true`, `false`, or null for unknown. A connector
    /// that answers [`FilterSupport::Exact`](crate::FilterSupport::Exact) returns exactly the rows
    /// where this is `true`.
    ///
    /// Columns of the integer, float, boolean, string and binary types are supported.
    ///
    /// # Errors
    /// `unsupported` for a column that is not in `batch`, a column of another type, or a literal
    /// of a kind the column cannot be compared with.
    pub fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray, ConnectorError> {
        Ok(BooleanArray::from(self.values(batch)?))
    }

    fn values(&self, batch: &RecordBatch) -> Result<Vec<Option<bool>>, ConnectorError> {
        let rows = batch.num_rows();
        Ok(match self {
            Self::Compare { column, op, value } => {
                let c = Column::find(batch, column)?;
                check_kind(&c.array, value)?;
                (0..rows)
                    .map(|i| {
                        if c.is_null(i) {
                            return Ok(None);
                        }
                        Ok(compare(&c.array, i, value)?.map(|o| holds(*op, o)))
                    })
                    .collect::<Result<_, _>>()?
            }
            Self::IsNull(column) => {
                let c = Column::find(batch, column)?;
                (0..rows).map(|i| Some(c.is_null(i))).collect()
            }
            Self::IsNotNull(column) => {
                let c = Column::find(batch, column)?;
                (0..rows).map(|i| Some(!c.is_null(i))).collect()
            }
            Self::In { column, values } => {
                let c = Column::find(batch, column)?;
                // Every literal is of a kind the column takes, whether or not a row reaches it.
                for v in values {
                    check_kind(&c.array, v)?;
                }
                (0..rows)
                    .map(|i| {
                        if c.is_null(i) {
                            return Ok(None);
                        }
                        let mut unknown = false;
                        for v in values {
                            match compare(&c.array, i, v)? {
                                Some(Ordering::Equal) => return Ok(Some(true)),
                                Some(_) => {}
                                None => unknown = true,
                            }
                        }
                        Ok((!unknown).then_some(false))
                    })
                    .collect::<Result<_, ConnectorError>>()?
            }
            Self::And(parts) => fold(batch, parts, false)?,
            Self::Or(parts) => fold(batch, parts, true)?,
            Self::Not(inner) => inner
                .values(batch)?
                .into_iter()
                .map(|v| v.map(|b| !b))
                .collect(),
        })
    }
}

/// `And` (`decisive = false`) or `Or` (`decisive = true`): the decisive value wins, then unknown.
fn fold(
    batch: &RecordBatch,
    parts: &[Filter],
    decisive: bool,
) -> Result<Vec<Option<bool>>, ConnectorError> {
    let mut out = vec![Some(!decisive); batch.num_rows()];
    for part in parts {
        for (acc, v) in out.iter_mut().zip(part.values(batch)?) {
            *acc = match (*acc, v) {
                (Some(a), _) if a == decisive => Some(a),
                (_, Some(b)) if b == decisive => Some(b),
                (Some(a), Some(_)) => Some(a),
                _ => None,
            };
        }
    }
    Ok(out)
}

fn holds(op: CompareOp, o: Ordering) -> bool {
    match op {
        CompareOp::Eq => o == Ordering::Equal,
        CompareOp::NotEq => o != Ordering::Equal,
        CompareOp::Lt => o == Ordering::Less,
        CompareOp::LtEq => o != Ordering::Greater,
        CompareOp::Gt => o == Ordering::Greater,
        CompareOp::GtEq => o != Ordering::Less,
    }
}

/// A column of the batch with the struct arrays above it (a null parent makes the row null).
struct Column {
    array: ArrayRef,
    parents: Vec<ArrayRef>,
}

impl Column {
    fn find(batch: &RecordBatch, path: &[String]) -> Result<Self, ConnectorError> {
        let missing = || ConnectorError::unsupported(format!("no column `{}`", path.join(".")));
        let (first, rest) = path.split_first().ok_or_else(missing)?;
        let mut array = batch.column_by_name(first).cloned().ok_or_else(missing)?;
        let mut parents = Vec::new();
        for name in rest {
            let child = array
                .as_struct_opt()
                .and_then(|s| s.column_by_name(name))
                .cloned()
                .ok_or_else(missing)?;
            parents.push(array);
            array = child;
        }
        Ok(Self { array, parents })
    }

    fn is_null(&self, i: usize) -> bool {
        self.array.is_null(i) || self.parents.iter().any(|p| p.is_null(i))
    }
}

/// A number read from a column: integers exactly, floats as `f64`.
#[derive(Clone, Copy)]
enum Num {
    Int(i128),
    Float(f64),
}

/// The order of the non-null cell `i` of `array` against `literal`; `None` when the literal is NULL.
fn compare(
    array: &ArrayRef,
    i: usize,
    literal: &Literal,
) -> Result<Option<Ordering>, ConnectorError> {
    if matches!(literal, Literal::Null) {
        return Ok(None);
    }
    let mismatch = || {
        ConnectorError::unsupported(format!(
            "a {} column cannot be compared with a {} literal",
            array.data_type(),
            kind(literal)
        ))
    };
    if let Some(n) = number(array, i) {
        let ord = match (n, literal) {
            (Num::Int(a), Literal::Int(b)) => a.cmp(&i128::from(*b)),
            (Num::Int(a), Literal::Float(b)) => spark_cmp(int_as_f64(a), *b),
            (Num::Float(a), Literal::Int(b)) => spark_cmp(a, int_as_f64(i128::from(*b))),
            (Num::Float(a), Literal::Float(b)) => spark_cmp(a, *b),
            _ => return Err(mismatch()),
        };
        return Ok(Some(ord));
    }
    let ord = match (array.data_type(), literal) {
        (DataType::Boolean, Literal::Bool(b)) => array.as_boolean().value(i).cmp(b),
        (DataType::Utf8, Literal::Str(s)) => array
            .as_string::<i32>()
            .value(i)
            .as_bytes()
            .cmp(s.as_bytes()),
        (DataType::LargeUtf8, Literal::Str(s)) => array
            .as_string::<i64>()
            .value(i)
            .as_bytes()
            .cmp(s.as_bytes()),
        (DataType::Utf8View, Literal::Str(s)) => {
            array.as_string_view().value(i).as_bytes().cmp(s.as_bytes())
        }
        (DataType::Binary, Literal::Bytes(b)) => array.as_binary::<i32>().value(i).cmp(b),
        (DataType::LargeBinary, Literal::Bytes(b)) => array.as_binary::<i64>().value(i).cmp(b),
        (DataType::BinaryView, Literal::Bytes(b)) => array.as_binary_view().value(i).cmp(b),
        _ => return Err(mismatch()),
    };
    Ok(Some(ord))
}

/// `unsupported` when `literal` is of a kind `array`'s type is never compared with, whatever its
/// rows (none, or all NULL, included). A NULL literal compares with anything.
fn check_kind(array: &ArrayRef, literal: &Literal) -> Result<(), ConnectorError> {
    let fits = matches!(
        (array.data_type(), literal),
        (_, Literal::Null)
            | (
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float32
                    | DataType::Float64,
                Literal::Int(_) | Literal::Float(_),
            )
            | (DataType::Boolean, Literal::Bool(_))
            | (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                Literal::Str(_)
            )
            | (
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
                Literal::Bytes(_)
            )
    );
    if fits {
        Ok(())
    } else {
        Err(ConnectorError::unsupported(format!(
            "a {} column cannot be compared with a {} literal",
            array.data_type(),
            kind(literal)
        )))
    }
}

fn number(array: &ArrayRef, i: usize) -> Option<Num> {
    Some(match array.data_type() {
        DataType::Int8 => Num::Int(array.as_primitive::<Int8Type>().value(i).into()),
        DataType::Int16 => Num::Int(array.as_primitive::<Int16Type>().value(i).into()),
        DataType::Int32 => Num::Int(array.as_primitive::<Int32Type>().value(i).into()),
        DataType::Int64 => Num::Int(array.as_primitive::<Int64Type>().value(i).into()),
        DataType::UInt8 => Num::Int(array.as_primitive::<UInt8Type>().value(i).into()),
        DataType::UInt16 => Num::Int(array.as_primitive::<UInt16Type>().value(i).into()),
        DataType::UInt32 => Num::Int(array.as_primitive::<UInt32Type>().value(i).into()),
        DataType::UInt64 => Num::Int(array.as_primitive::<UInt64Type>().value(i).into()),
        DataType::Float32 => Num::Float(array.as_primitive::<Float32Type>().value(i).into()),
        DataType::Float64 => Num::Float(array.as_primitive::<Float64Type>().value(i)),
        _ => return None,
    })
}

#[expect(
    clippy::cast_precision_loss,
    reason = "Spark compares an integer with a double as two doubles"
)]
fn int_as_f64(v: i128) -> f64 {
    v as f64
}

/// Spark's double order (`SQLOrderingUtil.compareDoubles`): equal values first (so `-0.0 = 0.0`),
/// then every NaN equal to each other and above every other value.
fn spark_cmp(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

fn kind(literal: &Literal) -> &'static str {
    match literal {
        Literal::Null => "NULL",
        Literal::Bool(_) => "boolean",
        Literal::Int(_) => "integer",
        Literal::Float(_) => "float",
        Literal::Str(_) => "string",
        Literal::Bytes(_) => "bytes",
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Float64Array, Int64Array, StringArray};
    use arrow_schema::{Field, Schema};

    use super::*;

    fn col(name: &str) -> Vec<String> {
        vec![name.to_owned()]
    }

    fn cmp(name: &str, op: CompareOp, value: Literal) -> Filter {
        Filter::Compare {
            column: col(name),
            op,
            value,
        }
    }

    fn batch() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("f", DataType::Float64, true),
                Field::new("s", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None, Some(5)])),
                Arc::new(Float64Array::from(vec![Some(f64::NAN), Some(2.5), None])),
                Arc::new(StringArray::from(vec![Some("Z"), Some("a"), Some("é")])),
            ],
        )
        .unwrap()
    }

    fn eval(f: &Filter) -> Vec<Option<bool>> {
        f.evaluate(&batch()).unwrap().iter().collect()
    }

    #[test]
    fn a_literal_of_the_wrong_kind_is_unsupported_whatever_the_rows() {
        let empty = batch().slice(0, 0);
        let wrong = cmp("a", CompareOp::Eq, Literal::Str("x".to_owned()));
        assert!(wrong.evaluate(&empty).is_err());
        // An early match does not hide a later literal of the wrong kind.
        let early = Filter::In {
            column: col("a"),
            values: vec![Literal::Int(1), Literal::Str("x".to_owned())],
        };
        assert!(early.evaluate(&batch()).is_err());
    }

    #[test]
    fn not_over_a_nullable_column_is_unknown_on_null() {
        let gt = cmp("a", CompareOp::Gt, Literal::Int(3));
        assert_eq!(eval(&gt), [Some(false), None, Some(true)]);
        // `NOT (a > 3)` does not return the NULL row: the naive `!(a > 3)` would.
        let not = Filter::Not(Box::new(gt));
        assert_eq!(eval(&not), [Some(true), None, Some(false)]);
        let ne = cmp("a", CompareOp::NotEq, Literal::Int(1));
        assert_eq!(eval(&ne), [Some(false), None, Some(true)]);
    }

    #[test]
    fn nan_equals_nan_and_sorts_above_every_number() {
        let eq = cmp("f", CompareOp::Eq, Literal::Float(f64::NAN));
        assert_eq!(eval(&eq), [Some(true), Some(false), None]);
        let gt = cmp("f", CompareOp::Gt, Literal::Float(f64::INFINITY));
        assert_eq!(eval(&gt), [Some(true), Some(false), None]);
        let lt = cmp("f", CompareOp::Lt, Literal::Float(f64::NAN));
        assert_eq!(eval(&lt), [Some(false), Some(true), None]);
        // An integer literal against a float column compares as a double.
        let int = cmp("f", CompareOp::Gt, Literal::Int(2));
        assert_eq!(eval(&int), [Some(true), Some(true), None]);
        assert_eq!(spark_cmp(-0.0, 0.0), Ordering::Equal);
    }

    #[test]
    fn strings_compare_by_utf8_bytes() {
        let lt = cmp("s", CompareOp::Lt, Literal::Str("a".into()));
        // 'Z' (0x5A) < 'a' (0x61) < 'é' (0xC3 0xA9).
        assert_eq!(eval(&lt), [Some(true), Some(false), Some(false)]);
    }

    #[test]
    fn in_with_a_null_value_is_true_or_unknown() {
        let f = Filter::In {
            column: col("a"),
            values: vec![Literal::Int(1), Literal::Null],
        };
        assert_eq!(eval(&f), [Some(true), None, None]);
        let f = Filter::In {
            column: col("a"),
            values: vec![Literal::Int(1)],
        };
        assert_eq!(eval(&f), [Some(true), None, Some(false)]);
        let null = cmp("a", CompareOp::Eq, Literal::Null);
        assert_eq!(eval(&null), [None, None, None]);
    }

    #[test]
    fn and_or_follow_three_valued_logic() {
        let unknown_or_true = cmp("a", CompareOp::Gt, Literal::Int(0));
        let never = cmp("a", CompareOp::Gt, Literal::Int(9));
        let and = Filter::And(vec![unknown_or_true.clone(), never.clone()]);
        assert_eq!(eval(&and), [Some(false), None, Some(false)]);
        let or = Filter::Or(vec![never, Filter::IsNull(col("a"))]);
        assert_eq!(eval(&or), [Some(false), Some(true), Some(false)]);
        let or = Filter::Or(vec![
            unknown_or_true,
            cmp("a", CompareOp::Lt, Literal::Int(0)),
        ]);
        assert_eq!(eval(&or), [Some(true), None, Some(true)]);
        assert_eq!(
            eval(&Filter::IsNotNull(col("a"))),
            [Some(true), Some(false), Some(true)]
        );
    }

    #[test]
    fn a_missing_column_or_a_mismatched_literal_is_refused() {
        let b = batch();
        let missing = cmp("zz", CompareOp::Eq, Literal::Int(1));
        assert_eq!(
            missing.evaluate(&b).unwrap_err().class,
            "KRISHIV_UNSUPPORTED_FEATURE"
        );
        let mismatch = cmp("s", CompareOp::Eq, Literal::Int(1));
        assert!(mismatch.evaluate(&b).is_err());
    }
}
