// SPDX-License-Identifier: Apache-2.0
//! Variable values of `ARRAY`, `STRUCT` and `MAP` type (T196): one row of an
//! Arrow column as the unresolved constructor that rebuilds it
//! (`array(..)`, `named_struct(..)`, `map(..)` over literals), cast to the
//! column's type, so a query reading the variable resolves it like any
//! expression. Scalar values stay literals ([`crate::command::arrow_value`]).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType as ArrowType;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::VariableValue;
use krishiv_plan::{CastMode, Expr, ExprNode, Literal};
use krishiv_types::DataType;

use crate::command::arrow_value;

/// Whether `t` is a nested Arrow carrier this module rebuilds.
pub(crate) fn is_nested(t: &ArrowType) -> bool {
    matches!(
        t,
        ArrowType::List(_) | ArrowType::LargeList(_) | ArrowType::Struct(_) | ArrowType::Map(..)
    )
}

/// The value of `array` at `row` with its type: a literal for a scalar
/// type, the constructor of a nested one.
pub(crate) fn arrow_variable_value(
    array: &ArrayRef,
    row: usize,
) -> Result<(DataType, VariableValue), KrishivError> {
    if !is_nested(array.data_type()) {
        return arrow_value(array, row).map(|(t, l)| (t, l.into()));
    }
    nested_variable_value(array, row, DataType::from_arrow(array.data_type())?)
}

/// [`arrow_variable_value`] of a value whose analyzed or declared type is `declared`: a collation
/// (the Arrow carrier is a plain string) and an interval's fields are kept.
pub(crate) fn declared_variable_value(
    array: &ArrayRef,
    row: usize,
    declared: Option<&DataType>,
) -> Result<(DataType, VariableValue), KrishivError> {
    if !is_nested(array.data_type()) {
        return crate::command::declared_value(array, row, declared).map(|(t, l)| (t, l.into()));
    }
    match declared {
        Some(t) if t.contains_collation() || contains_ansi_interval(t) => {
            nested_variable_value(array, row, t.clone())
        }
        _ => arrow_variable_value(array, row),
    }
}

/// Whether `t` holds an ANSI interval, whose fields its Arrow carrier does not say.
fn contains_ansi_interval(t: &DataType) -> bool {
    match t {
        DataType::YearMonthInterval { .. } | DataType::DayTimeInterval { .. } => true,
        DataType::Array(a) => contains_ansi_interval(a.element_type()),
        DataType::Map(m) => {
            contains_ansi_interval(m.key_type()) || contains_ansi_interval(m.value_type())
        }
        DataType::Struct(s) => s
            .fields()
            .iter()
            .any(|f| contains_ansi_interval(f.data_type())),
        _ => false,
    }
}

/// `t` with every collated string plain.
fn without_collation(t: &DataType) -> DataType {
    use krishiv_types::{ArrayType, MapType, StructField, StructType};
    match t {
        DataType::CollatedString(_) => DataType::String,
        DataType::Array(a) => DataType::Array(Arc::new(ArrayType::new(
            without_collation(a.element_type()),
            a.contains_null(),
        ))),
        DataType::Map(m) => DataType::Map(Arc::new(MapType::new(
            without_collation(m.key_type()),
            without_collation(m.value_type()),
            m.value_contains_null(),
        ))),
        DataType::Struct(s) => DataType::Struct(StructType::new(s.fields().iter().map(|f| {
            StructField::new(f.name(), without_collation(f.data_type()), f.nullable())
                .with_metadata(f.metadata().clone())
        }))),
        other => other.clone(),
    }
}

/// The nested value of `array` at `row` as the constructor cast to `data_type`.
fn nested_variable_value(
    array: &ArrayRef,
    row: usize,
    data_type: DataType,
) -> Result<(DataType, VariableValue), KrishivError> {
    if array.is_null(row) {
        return Ok((data_type.clone(), Literal::Null(Some(data_type)).into()));
    }
    let value = Expr::new(ExprNode::Cast {
        expr: Arc::new(constructor(array, row, Some(&data_type))?),
        to: data_type.clone(),
        mode: CastMode::Default,
    });
    Ok((data_type, VariableValue::Nested(Arc::new(value))))
}

/// One value of `array` as an expression: a literal, or a constructor. `declared` is its type
/// where the column's type is known, which alone holds an interval's fields.
fn element(
    array: &ArrayRef,
    row: usize,
    declared: Option<&DataType>,
) -> Result<Expr, KrishivError> {
    if is_nested(array.data_type()) && !array.is_null(row) {
        return constructor(array, row, declared);
    }
    if is_nested(array.data_type()) {
        // As a non-NULL child is built: strings plain (the outer cast restores a collation), an
        // interval's fields kept.
        let t = match declared {
            Some(t) => without_collation(t),
            None => DataType::from_arrow(array.data_type())?,
        };
        return Ok(Expr::new(ExprNode::Literal(Literal::Null(Some(t)))));
    }
    // A collation is left to the cast of the whole value.
    let interval = declared.filter(|t| contains_ansi_interval(t));
    let value = crate::command::declared_value(array, row, interval)?.1;
    Ok(Expr::new(ExprNode::Literal(value)))
}

/// The constructor of the non-NULL nested value of `array` at `row`.
fn constructor(
    array: &ArrayRef,
    row: usize,
    declared: Option<&DataType>,
) -> Result<Expr, KrishivError> {
    let element_type = match declared {
        Some(DataType::Array(a)) => Some(a.element_type()),
        _ => None,
    };
    let items = |values: &ArrayRef| -> Result<Vec<Expr>, KrishivError> {
        (0..values.len())
            .map(|i| element(values, i, element_type))
            .collect()
    };
    Ok(match array.data_type() {
        ArrowType::List(_) => Expr::function("array", items(&array.as_list::<i32>().value(row))?),
        ArrowType::LargeList(_) => {
            Expr::function("array", items(&array.as_list::<i64>().value(row))?)
        }
        ArrowType::Struct(fields) => {
            let s = array.as_struct();
            let mut args = Vec::with_capacity(fields.len() * 2);
            for (i, (f, c)) in fields.iter().zip(s.columns()).enumerate() {
                let field_type = match declared {
                    Some(DataType::Struct(t)) => {
                        t.fields().get(i).map(krishiv_types::StructField::data_type)
                    }
                    _ => None,
                };
                args.push(Expr::new(ExprNode::Literal(Literal::String(
                    f.name().clone(),
                ))));
                args.push(element(c, row, field_type)?);
            }
            Expr::function("named_struct", args)
        }
        ArrowType::Map(..) => {
            let entries = array.as_map().value(row);
            let (keys, values) = (entries.column(0), entries.column(1));
            let mut args = Vec::with_capacity(entries.len() * 2);
            let (key_type, value_type) = match declared {
                Some(DataType::Map(m)) => (Some(m.key_type()), Some(m.value_type())),
                _ => (None, None),
            };
            for i in 0..entries.len() {
                args.push(element(keys, i, key_type)?);
                args.push(element(values, i, value_type)?);
            }
            Expr::function("map", args)
        }
        other => {
            return Err(crate::session::internal(format!(
                "a nested variable value of type {other}"
            )));
        }
    })
}
