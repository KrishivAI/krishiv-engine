// SPDX-License-Identifier: Apache-2.0
//! String operators (`LIKE`, `||`) and the `Utf8View` ↔ `Utf8` boundary of
//! the string kernels.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, LargeStringArray, RecordBatch,
    StringArray, StringViewArray,
};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::DataType as ArrowType;
use krishiv_kernels::string::{self, BinOperand, LikePattern, StrOperand};

use super::logic::str_value;
use super::{PhysExpr, Value};
use crate::error::Result;
use crate::planner::build::{internal, unsupported};

/// `a` with views and 64-bit offsets converted to the kernels' offset arrays
/// (`Utf8View` and `LargeUtf8` to `Utf8`, `BinaryView` to `Binary`); other
/// arrays as they are.
pub(super) fn from_view(a: &ArrayRef) -> Result<ArrayRef> {
    Ok(match a.data_type() {
        ArrowType::Utf8View => Arc::new(a.as_string_view().iter().collect::<StringArray>()),
        ArrowType::LargeUtf8 => Arc::new(large_to_utf8(a.as_string::<i64>())?),
        ArrowType::BinaryView => Arc::new(a.as_binary_view().iter().collect::<BinaryArray>()),
        _ => Arc::clone(a),
    })
}

/// `large` with 32-bit offsets, sharing its value bytes and validity: only
/// the offsets are rebased.
fn large_to_utf8(large: &LargeStringArray) -> Result<StringArray> {
    let offsets = large.value_offsets();
    let first = offsets[0];
    let too_large = || unsupported("a string column of more than 2 GiB in one batch");
    let rebased = offsets
        .iter()
        .map(|o| i32::try_from(o - first).map_err(|_| too_large()))
        .collect::<Result<Vec<i32>>>()?;
    let start = usize::try_from(first).map_err(|_| too_large())?;
    let len = usize::try_from(rebased[rebased.len() - 1]).map_err(|_| too_large())?;
    let values = large.values().slice_with_length(start, len);
    StringArray::try_new(
        OffsetBuffer::new(ScalarBuffer::from(rebased)),
        values,
        large.nulls().cloned(),
    )
    .map_err(|e| internal(&e.to_string()))
}

/// `a` with offset arrays converted to views (Spark's carriers).
pub(super) fn to_view(a: &ArrayRef) -> Result<ArrayRef> {
    Ok(match a.data_type() {
        ArrowType::Utf8 => Arc::new(StringViewArray::from(a.as_string::<i32>())),
        ArrowType::LargeUtf8 => Arc::new(StringViewArray::from(a.as_string::<i64>())),
        ArrowType::Binary => Arc::new(BinaryViewArray::from(a.as_binary::<i32>())),
        ArrowType::Utf8View | ArrowType::BinaryView => Arc::clone(a),
        other => return Err(internal(&format!("{other} is not a string or binary"))),
    })
}

fn is_binary(t: &ArrowType) -> bool {
    matches!(t, ArrowType::BinaryView | ArrowType::Binary)
}

fn is_string(t: &ArrowType) -> bool {
    matches!(
        t,
        ArrowType::Utf8View | ArrowType::Utf8 | ArrowType::LargeUtf8
    )
}

/// `s LIKE pattern [ESCAPE c]`, with a literal pattern compiled once.
#[derive(Debug)]
struct Like {
    s: Arc<dyn PhysExpr>,
    pattern: Arc<dyn PhysExpr>,
    escape: char,
}

pub(super) fn like(mut args: Vec<Arc<dyn PhysExpr>>) -> Result<Arc<dyn PhysExpr>> {
    let escape = if args.len() == 3 {
        let e = args.pop().ok_or_else(|| internal("LIKE arity"))?;
        let v = e.eval(
            &RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())),
            0,
        );
        match v {
            Ok(Value::Scalar(s)) if is_string(s.data_type()) && s.is_valid(0) => {
                let text = str_value(s.as_ref(), 0);
                let mut chars = text.chars();
                match (chars.next(), chars.next()) {
                    (Some(c), None) => c,
                    _ => return Err(unsupported("a LIKE escape that is not one character")),
                }
            }
            _ => return Err(unsupported("a LIKE escape that is not a literal")),
        }
    } else {
        '\\'
    };
    let pattern = args.pop().ok_or_else(|| internal("LIKE arity"))?;
    let s = args.pop().ok_or_else(|| internal("LIKE arity"))?;
    if !is_string(s.data_type()) || !is_string(pattern.data_type()) {
        return Err(unsupported("LIKE over non-string values"));
    }
    Ok(Arc::new(Like { s, pattern, escape }))
}

impl PhysExpr for Like {
    fn data_type(&self) -> &ArrowType {
        &ArrowType::Boolean
    }

    fn nullable(&self) -> bool {
        self.s.nullable() || self.pattern.nullable()
    }

    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        let (s, p) = (
            self.s.eval(batch, partition)?,
            self.pattern.eval(batch, partition)?,
        );
        let scalar = s.is_scalar() && p.is_scalar();
        let rows = if scalar { 1 } else { batch.num_rows() };
        let (sa, pa) = (s.array(), p.array());
        // A column against one pattern: compiled once, matched in one loop.
        if !s.is_scalar()
            && p.is_scalar()
            && pa.is_valid(0)
            && let Some(column) = sa.as_string_view_opt()
        {
            let Some(first) = (0..column.len()).find(|&i| column.is_valid(i)) else {
                return Ok(Value::Array(Arc::new(BooleanArray::new_null(rows))));
            };
            let pattern = LikePattern::compile(str_value(pa.as_ref(), 0), self.escape, first)?;
            return Ok(Value::Array(Arc::new(BooleanArray::new(
                pattern.matches_views(column),
                column.nulls().cloned(),
            ))));
        }
        let at = |v: &Value, i: usize| if v.is_scalar() { 0 } else { i };
        let mut values = Vec::with_capacity(rows);
        let mut valid = Vec::with_capacity(rows);
        let mut compiled: Option<(usize, LikePattern)> = None;
        for i in 0..rows {
            let (si, pi) = (at(&s, i), at(&p, i));
            let ok = sa.is_valid(si) && pa.is_valid(pi);
            valid.push(ok);
            if !ok {
                values.push(false);
                continue;
            }
            // Recompile only when the pattern row changes (once for a literal).
            if compiled.as_ref().is_none_or(|(row, _)| *row != pi) {
                let pattern = str_value(pa.as_ref(), pi);
                compiled = Some((pi, LikePattern::compile(pattern, self.escape, i)?));
            }
            let m = compiled
                .as_ref()
                .is_some_and(|(_, c)| c.matches(str_value(sa.as_ref(), si)));
            values.push(m);
        }
        let out: ArrayRef = Arc::new(BooleanArray::new(
            BooleanBuffer::from(values),
            Some(NullBuffer::from(valid)),
        ));
        Ok(if scalar {
            Value::Scalar(out)
        } else {
            Value::Array(out)
        })
    }
}

/// `concat(s, ...)` / `||`: NULL if any argument is NULL.
#[derive(Debug)]
struct Concat {
    args: Vec<Arc<dyn PhysExpr>>,
    nullable: bool,
    /// Every argument is binary: the result is binary.
    binary: bool,
}

pub(super) fn concat(args: Vec<Arc<dyn PhysExpr>>, nullable: bool) -> Result<Arc<dyn PhysExpr>> {
    // `concat(array, array, ...)`: the arrays joined, NULL if any is NULL.
    // Arrays that differ only in the child field's name or nullability
    // (`item` from a registered batch, `element` from a literal) are one
    // Spark type: their element types are what must agree.
    let element = |t: &ArrowType| match t {
        ArrowType::List(f) => Some(f.data_type().clone()),
        _ => None,
    };
    if let Some(first) = args.first()
        && let Some(want) = element(first.data_type())
        && args
            .iter()
            .all(|a| element(a.data_type()).as_ref() == Some(&want))
    {
        // The child is nullable if any input's is: the result holds both.
        let child_nullable = args.iter().any(|a| match a.data_type() {
            ArrowType::List(f) => f.is_nullable(),
            _ => false,
        });
        let out = match first.data_type() {
            ArrowType::List(f) => ArrowType::List(Arc::new(arrow_schema::Field::new(
                f.name().clone(),
                want,
                child_nullable,
            ))),
            other => other.clone(),
        };
        return Ok(Arc::new(ConcatArrays {
            args,
            out,
            nullable,
        }));
    }
    let binary = !args.is_empty() && args.iter().all(|a| is_binary(a.data_type()));
    // `concat()` has no argument and is the empty string (Spark 4.2.0 and 4.3.0 runs).
    if !(binary || args.iter().all(|a| is_string(a.data_type()))) {
        return Err(unsupported("concat of non-string values"));
    }
    Ok(Arc::new(Concat {
        args,
        nullable,
        binary,
    }))
}

/// `concat(a1, a2, ...)` over arrays of one type.
#[derive(Debug)]
struct ConcatArrays {
    args: Vec<Arc<dyn PhysExpr>>,
    out: ArrowType,
    nullable: bool,
}

impl PhysExpr for ConcatArrays {
    fn is_constant(&self) -> bool {
        self.args.iter().all(|a| a.is_constant())
    }

    fn data_type(&self) -> &ArrowType {
        &self.out
    }

    fn nullable(&self) -> bool {
        self.nullable
    }

    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        let values = self
            .args
            .iter()
            .map(|a| a.eval(batch, partition))
            .collect::<Result<Vec<_>>>()?;
        let scalar = values.iter().all(Value::is_scalar);
        let rows = if scalar { 1 } else { batch.num_rows() };
        let lists: Vec<&arrow_array::ListArray> =
            values.iter().map(|v| v.array().as_list::<i32>()).collect();
        let children: Vec<&dyn Array> = lists.iter().map(|l| l.values().as_ref()).collect();
        let at = |k: usize, row: usize| if values[k].is_scalar() { 0 } else { row };
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0_i32);
        let mut valid = Vec::with_capacity(rows);
        let mut picks: Vec<(usize, usize)> = Vec::new();
        for row in 0..rows {
            let ok = lists
                .iter()
                .enumerate()
                .all(|(k, l)| l.is_valid(at(k, row)));
            if ok {
                for (k, l) in lists.iter().enumerate() {
                    let r = at(k, row);
                    let bound =
                        |i: i32| usize::try_from(i).map_err(|_| internal("a negative list offset"));
                    let (start, end) = (
                        bound(l.value_offsets()[r])?,
                        bound(l.value_offsets()[r + 1])?,
                    );
                    picks.extend((start..end).map(|i| (k, i)));
                }
            }
            valid.push(ok);
            offsets.push(
                i32::try_from(picks.len())
                    .map_err(|_| internal("a concatenated array is too big"))?,
            );
        }
        let ArrowType::List(field) = &self.out else {
            return Err(internal("concat of arrays typed as a non-list"));
        };
        let child = if children.iter().all(|c| c.is_empty()) || picks.is_empty() {
            arrow_array::new_empty_array(field.data_type())
        } else {
            arrow_select::interleave::interleave(&children, &picks)
                .map_err(|e| internal(&e.to_string()))?
        };
        let out: ArrayRef = Arc::new(
            arrow_array::ListArray::try_new(
                Arc::clone(field),
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                child,
                Some(NullBuffer::from(valid)),
            )
            .map_err(|e| internal(&e.to_string()))?,
        );
        Ok(if scalar {
            Value::Scalar(out)
        } else {
            Value::Array(out)
        })
    }
}

impl PhysExpr for Concat {
    fn is_constant(&self) -> bool {
        self.args.iter().all(|a| a.is_constant())
    }

    fn data_type(&self) -> &ArrowType {
        if self.binary {
            &ArrowType::BinaryView
        } else {
            &ArrowType::Utf8View
        }
    }

    fn nullable(&self) -> bool {
        self.nullable
    }

    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        if self.args.is_empty() {
            let empty: ArrayRef = Arc::new(arrow_array::StringViewArray::from(vec![""]));
            return Ok(Value::Scalar(empty));
        }
        let values = self
            .args
            .iter()
            .map(|a| a.eval(batch, partition))
            .collect::<Result<Vec<_>>>()?;
        let scalar = values.iter().all(Value::is_scalar);
        let arrays = values
            .iter()
            .map(|v| from_view(v.array()))
            .collect::<Result<Vec<_>>>()?;
        if self.binary {
            let parts: Vec<BinOperand<'_, i32>> = values
                .iter()
                .zip(&arrays)
                .enumerate()
                .map(|(i, (v, a))| {
                    let b = a.as_binary::<i32>();
                    if v.is_scalar() && !(scalar && i == 0) {
                        BinOperand::Scalar(b.is_valid(0).then(|| b.value(0)))
                    } else {
                        BinOperand::Array(b)
                    }
                })
                .collect();
            let out: ArrayRef = Arc::new(string::concat_binary(&parts)?);
            let out = to_view(&out)?;
            return Ok(if scalar {
                Value::Scalar(out)
            } else {
                Value::Array(out)
            });
        }
        let parts: Vec<StrOperand<'_, i32>> = values
            .iter()
            .zip(&arrays)
            .enumerate()
            .map(|(i, (v, a))| {
                let s = a.as_string::<i32>();
                // The kernel needs one column operand.
                if v.is_scalar() && !(scalar && i == 0) {
                    StrOperand::Scalar(s.is_valid(0).then(|| s.value(0)))
                } else {
                    StrOperand::Array(s)
                }
            })
            .collect();
        let out: ArrayRef = Arc::new(string::concat(&parts)?);
        let out = to_view(&out)?;
        Ok(if scalar {
            Value::Scalar(out)
        } else {
            Value::Array(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{Field, Schema};

    use super::*;

    /// A column of the test batch.
    #[derive(Debug)]
    struct Col(usize, ArrowType);

    impl PhysExpr for Col {
        fn data_type(&self) -> &ArrowType {
            &self.1
        }

        fn nullable(&self) -> bool {
            true
        }

        fn eval(&self, batch: &RecordBatch, _partition: u32) -> Result<Value> {
            Ok(Value::Array(Arc::clone(batch.column(self.0))))
        }
    }

    #[test]
    fn to_view_shares_the_value_bytes() {
        let utf8: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![
            Some("ab"),
            None,
            Some("cd"),
        ]));
        let view = to_view(&utf8).unwrap();
        let view = view.as_string_view();
        assert_eq!(
            view.iter().collect::<Vec<_>>(),
            [Some("ab"), None, Some("cd")]
        );
        assert_eq!(
            view.data_buffers()[0].as_ptr(),
            utf8.as_string::<i32>().values().as_ptr(),
            "Utf8 bytes are not copied"
        );
        let bin: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![Some(&b"xy"[..]), None]));
        let view = to_view(&bin).unwrap();
        assert_eq!(
            view.as_binary_view().data_buffers()[0].as_ptr(),
            bin.as_binary::<i32>().values().as_ptr(),
            "Binary bytes are not copied"
        );
    }

    #[test]
    fn concat_reads_large_utf8() {
        let large: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("a"), None, Some("c")]));
        let view: ArrayRef = Arc::new(StringViewArray::from(vec!["x", "y", "z"]));
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("l", ArrowType::LargeUtf8, true),
                Field::new("v", ArrowType::Utf8View, false),
            ])),
            vec![large, view],
        )
        .unwrap();
        let e = concat(
            vec![
                Arc::new(Col(0, ArrowType::LargeUtf8)),
                Arc::new(Col(1, ArrowType::Utf8View)),
            ],
            true,
        )
        .unwrap();
        let Value::Array(out) = e.eval(&batch, 0).unwrap() else {
            panic!("a column in, a column out");
        };
        let out: Vec<_> = out.as_string_view().iter().collect();
        assert_eq!(out, vec![Some("ax"), None, Some("cz")]);
    }

    #[test]
    fn large_utf8_shares_its_value_bytes() {
        let large = LargeStringArray::from(vec![Some("ab"), None, Some("cde"), Some("f")]);
        let sliced = large.slice(1, 2);
        let utf8 = large_to_utf8(&sliced).unwrap();
        assert_eq!(utf8.iter().collect::<Vec<_>>(), vec![None, Some("cde")]);
        assert_eq!(utf8.value_offsets(), &[0, 0, 3]);
        assert_eq!(
            utf8.values().as_ptr(),
            large.values().as_ptr().wrapping_add(2),
            "the value bytes are not copied"
        );
    }
}
