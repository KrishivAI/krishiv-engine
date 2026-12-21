// SPDX-License-Identifier: Apache-2.0
//! Which files a pushed predicate drops before they are opened, as Spark's
//! `BinaryFileFormat.createFilterFunction`: comparisons of `length` and
//! `modificationTime` and their `AND`/`OR`/`NOT`. This is narrower than
//! statistics pruning on purpose: a file that stays is checked against
//! `maxLength`, so `length IN (..)` must not drop one.

use std::cmp::Ordering;

use super::{LENGTH, MODIFICATION_TIME};
use crate::request::{CmpOp, PushdownExpr, ScalarValue};

/// Whether a file of `size` bytes modified at `modified_micros` (whole
/// milliseconds) stays under `predicate`.
pub(super) fn keeps(
    predicate: Option<&PushdownExpr>,
    size: u64,
    modified_micros: Option<i64>,
) -> bool {
    predicate
        // `NOT` pushed to the leaves, so an unknown part never turns into a drop.
        .and_then(|p| eval(&p.to_nnf(), i128::from(size), modified_micros))
        .unwrap_or(true)
}

/// The predicate's value for the file, or `None` where Spark has no file filter.
fn eval(p: &PushdownExpr, size: i128, modified: Option<i64>) -> Option<bool> {
    match p {
        PushdownExpr::Cmp {
            column, op, value, ..
        } if column.0.len() == 1 => {
            let ordering = if column.root().eq_ignore_ascii_case(LENGTH) {
                let literal = match value {
                    ScalarValue::Int8(v) => i128::from(*v),
                    ScalarValue::Int16(v) => i128::from(*v),
                    ScalarValue::Int32(v) => i128::from(*v),
                    ScalarValue::Int64(v) => i128::from(*v),
                    _ => return None,
                };
                size.cmp(&literal)
            } else if column.root().eq_ignore_ascii_case(MODIFICATION_TIME) {
                let ScalarValue::TimestampMicros(v) = value else {
                    return None;
                };
                // Spark compares milliseconds with `java.sql.Timestamp.getTime`,
                // so the literal loses its microseconds.
                modified?.div_euclid(1000).cmp(&v.div_euclid(1000))
            } else {
                return None;
            };
            Some(match op {
                CmpOp::Eq => ordering == Ordering::Equal,
                CmpOp::NotEq => ordering != Ordering::Equal,
                CmpOp::Lt => ordering == Ordering::Less,
                CmpOp::LtEq => ordering != Ordering::Greater,
                CmpOp::Gt => ordering == Ordering::Greater,
                CmpOp::GtEq => ordering != Ordering::Less,
            })
        }
        // A conjunct without a file filter drops nothing.
        PushdownExpr::And(xs) => xs
            .iter()
            .filter_map(|x| eval(x, size, modified))
            .reduce(|a, b| a && b),
        PushdownExpr::Or(xs) => {
            let mut any = false;
            for x in xs {
                any |= eval(x, size, modified)?;
            }
            Some(any)
        }
        _ => None,
    }
}
