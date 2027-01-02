// SPDX-License-Identifier: Apache-2.0
//! The element-access signatures: `array_size`, `get`, `element_at` and
//! `try_element_at` (Spark 4.2's `ArraySize`, `GetArrayItem`-based `get`,
//! `ElementAt` and `TryElementAt`). Checked against the `array.sql`,
//! `map.sql` and `try_element_at.sql` goldens.
//!
//! `array_size` casts an untyped `NULL` to an array (and is NULL for it);
//! `get` takes a real array only (an untyped `NULL` is `VOID`, refused) and
//! an `INT` index; `element_at` takes an array and an `INT` index, or a map
//! and a key of the map's key type.

use krishiv_common::error::{
    DatatypeMismatchInvalidOrderingType, DatatypeMismatchMapFunctionDiffTypes,
    DatatypeMismatchUnexpectedInputType, InvalidExtractBaseFieldType, KrishivError,
};
use krishiv_types::{DataType, MapType};

use super::defs::{Spec, exact, scalar};
use super::hof::{call_sql, ordinal, quoted};
use crate::signature::{ArgType, CallTypes, Constant, InputBuilder, InputType, Inputs};

fn unexpected(name: &str, c: &CallTypes<'_>, index: usize, required: &str) -> KrishivError {
    DatatypeMismatchUnexpectedInputType {
        sql_expr: call_sql(name, c),
        param_index: ordinal(index).to_owned(),
        required_type: required.to_owned(),
        input_sql: format!("\"{}\"", c.sql(index).unwrap_or_default()),
        input_type: quoted(c.data_type(index)),
    }
    .into()
}

/// `array_size(array)`: the number of elements, NULL for NULL.
fn array_size(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    if !matches!(c.data_type(0), Some(DataType::Array(_))) {
        return Err(unexpected("array_size", c, 0, "\"ARRAY\""));
    }
    Ok(ArgType::new(DataType::Integer, c.any_nullable()))
}

/// Whether `array[index]` can be NULL (Spark's `computeNullabilityFromArray`): under ANSI, where
/// an index out of range raises, an index that is not a constant reads a NULL only from a NULL array
/// or element (whatever the index's own nullability).
fn array_element_nullable(c: &CallTypes<'_>, array: &krishiv_types::ArrayType) -> bool {
    !c.ansi()
        || c.foldable(1)
        || c.args().first().is_none_or(|a| a.nullable)
        || array.contains_null()
}

/// The element of the array argument, or the `UNEXPECTED_INPUT_TYPE` error.
fn element_of(name: &str, c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    match c.data_type(0) {
        Some(DataType::Array(a)) => Ok(ArgType::new(a.element_type().clone(), true)),
        _ => Err(unexpected(name, c, 0, "\"ARRAY\"")),
    }
}

/// `get(array, index)`: the element, NULL out of range.
fn get(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    element_of("get", c)
}

/// `element_at` / `try_element_at`: the array element or the map value. Spark analyzes
/// `try_element_at` as the `element_at` it stands for, so the errors of both name `element_at`.
fn element_at_named(name: &'static str, c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    match c.data_type(0) {
        Some(DataType::Map(m))
            if key_fields_differ(m.key_type(), c.data_type(1))
                || no_common_type(m.key_type(), c.data_type(1)) =>
        {
            Err(DatatypeMismatchMapFunctionDiffTypes {
                sql_expr: call_sql("element_at", c),
                function_name: "`element_at`".to_owned(),
                data_type: "\"MAP\"".to_owned(),
                left_type: quoted(c.data_type(0)),
                right_type: quoted(c.data_type(1)),
            }
            .into())
        }
        Some(DataType::Map(m)) => Ok(ArgType::new(m.value_type().clone(), true)),
        // Spark's `ElementAt` widens a `TINYINT` or `SMALLINT` index to
        // `INT`; a `BIGINT`, fraction or other type is not cast.
        Some(DataType::Array(_)) if !int_index(c.data_type(1)) => {
            Err(unexpected("element_at", c, 1, "\"INT\""))
        }
        Some(DataType::Array(a)) if name == "element_at" => Ok(ArgType::new(
            a.element_type().clone(),
            array_element_nullable(c, a),
        )),
        Some(DataType::Array(_)) => element_of(name, c),
        _ => Err(unexpected("element_at", c, 0, "(\"ARRAY\" or \"MAP\")")),
    }
}

fn element_at(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    element_at_named("element_at", c)
}

fn try_element_at(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    element_at_named("try_element_at", c)
}

/// `base[index]` (the lowering of a subscript): the array element or the map
/// value, NULL when absent. A struct base never gets here: the analyzer
/// reads it as a field.
fn subscript(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    // An array index must be integral (Spark's `GetArrayItem`); a string,
    // fraction or boolean is not cast to one.
    if matches!(c.data_type(0), Some(DataType::Array(_)))
        && !matches!(
            c.data_type(1),
            None | Some(
                DataType::Null
                    | DataType::Byte
                    | DataType::Short
                    | DataType::Integer
                    | DataType::Long
            )
        )
    {
        return Err(DatatypeMismatchUnexpectedInputType {
            sql_expr: format!(
                "\"{}[{}]\"",
                c.sql(0).unwrap_or_default(),
                c.sql(1).unwrap_or_default()
            ),
            param_index: ordinal(1).to_owned(),
            required_type: "\"INTEGRAL\"".to_owned(),
            input_sql: format!("\"{}\"", c.sql(1).unwrap_or_default()),
            input_type: quoted(c.data_type(1)),
        }
        .into());
    }
    match c.data_type(0) {
        // `GetMapValue` orders its keys, which `element_at` finds out only when
        // it runs.
        Some(DataType::Map(m)) if m.key_type() == &DataType::CalendarInterval => {
            Err(DatatypeMismatchInvalidOrderingType {
                sql_expr: format!(
                    "\"{}[{}]\"",
                    c.sql(0).unwrap_or_default(),
                    c.sql(1).unwrap_or_default()
                ),
                function_name: "`getmapvalue`".to_owned(),
                data_type: format!("\"{}\"", m.key_type().sql()),
            }
            .into())
        }
        Some(DataType::Map(m)) => Ok(ArgType::new(m.value_type().clone(), true)),
        Some(DataType::Array(a)) => Ok(ArgType::new(
            a.element_type().clone(),
            array_element_nullable(c, a),
        )),
        other => Err(InvalidExtractBaseFieldType {
            base: format!("\"{}\"", c.sql(0).unwrap_or_default()),
            other: quoted(other),
        }
        .into()),
    }
}

/// `element_at`'s arguments: as [`index_inputs`], but a key whose interval fields
/// differ from the map's stays as it is for the result rule to refuse.
fn element_at_inputs(c: &CallTypes<'_>) -> Vec<InputType> {
    if let Some(DataType::Map(m)) = c.data_type(0)
        && (key_fields_differ(m.key_type(), c.data_type(1))
            || no_common_type(m.key_type(), c.data_type(1)))
    {
        return vec![InputType::Any, InputType::Any];
    }
    if matches!(c.data_type(0), Some(DataType::Array(_))) && !int_index(c.data_type(1)) {
        return vec![InputType::Any, InputType::Any];
    }
    index_inputs(c)
}

/// Whether `element_at` takes `index` for an array: not an untyped `NULL`.
fn int_index(index: Option<&DataType>) -> bool {
    matches!(
        index,
        Some(DataType::Byte | DataType::Short | DataType::Integer)
    )
}

/// Whether Spark's `findTightestCommonType` finds nothing for these key types: they are of
/// different families (a string is not promoted to a number). Nested types are left to the cast.
fn no_common_type(map_key: &DataType, key: Option<&DataType>) -> bool {
    let family = |t: &DataType| match t {
        DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_) => Some(0),
        DataType::String | DataType::CollatedString(_) => Some(1),
        DataType::Binary => Some(2),
        DataType::Boolean => Some(3),
        DataType::Date | DataType::Timestamp | DataType::TimestampNtz => Some(4),
        _ => None,
    };
    matches!((family(map_key), key.and_then(family)), (Some(a), Some(b)) if a != b)
}

/// Whether `key` is an ANSI interval of the map key's family with other fields:
/// `element_at` takes them as different types.
fn key_fields_differ(map_key: &DataType, key: Option<&DataType>) -> bool {
    use DataType as T;
    match (map_key, key) {
        (T::YearMonthInterval { .. }, Some(k @ T::YearMonthInterval { .. }))
        | (T::DayTimeInterval { .. }, Some(k @ T::DayTimeInterval { .. })) => map_key != k,
        _ => false,
    }
}

/// The second argument: the map's key type, else an `INT` index.
fn index_inputs(c: &CallTypes<'_>) -> Vec<InputType> {
    let second = match c.data_type(0) {
        Some(DataType::Map(m)) => exact(m.key_type().clone()),
        _ => exact(DataType::Integer),
    };
    vec![InputType::Any, second]
}

/// `base[index]`: as `element_at`, but a non-integral array index stays
/// as it is for the result rule to refuse.
fn subscript_inputs(c: &CallTypes<'_>) -> Vec<InputType> {
    let integral = matches!(
        c.data_type(1),
        None | Some(
            DataType::Null | DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
        )
    );
    if matches!(c.data_type(0), Some(DataType::Array(_))) && !integral {
        return vec![InputType::Any, InputType::Any];
    }
    index_inputs(c)
}

/// The type of the key of its first argument: every string leaf becomes `BINARY`, the shape stays.
fn collation_key_result(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    let t = c
        .data_type(0)
        .map_or(DataType::Binary, DataType::collation_key_type);
    Ok(ArgType::new(t, c.args().first().is_none_or(|a| a.nullable)))
}

/// `__collation_map_keys(m, type)`: the map with its keys keyed and its values as they are.
fn collation_map_keys_result(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    let t = match c.data_type(0) {
        Some(DataType::Map(m)) => DataType::Map(std::sync::Arc::new(MapType::new(
            m.key_type().collation_key_type(),
            m.value_type().clone(),
            m.value_contains_null(),
        ))),
        other => other.cloned().unwrap_or(DataType::Null),
    };
    Ok(ArgType::new(t, c.args().first().is_none_or(|a| a.nullable)))
}

/// `__collation_greatest` and `__collation_least`: a plain string, NULL only if both are.
fn collation_pick_result(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    let nullable = c.args().iter().skip(1).all(|a| a.nullable);
    Ok(ArgType::new(DataType::String, nullable))
}

/// `__collation_array_set`: the type of its second argument (the array), NULL-able.
fn collation_array_set_result(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    let t = c.data_type(1).cloned().unwrap_or(DataType::Null);
    let t = match (&t, c.data_type(3), c.constant(0)) {
        (DataType::Array(a), Some(DataType::Array(b)), Some(Constant::String(op))) => {
            let contains_null = match op.as_str() {
                "union" => a.contains_null() || b.contains_null(),
                "intersect" => a.contains_null() && b.contains_null(),
                _ => a.contains_null(),
            };
            DataType::Array(std::sync::Arc::new(krishiv_types::ArrayType::new(
                a.element_type().clone(),
                contains_null,
            )))
        }
        _ => t,
    };
    Ok(ArgType::new(t, true))
}

/// The signatures of this family.
pub(super) fn specs() -> Vec<Spec> {
    let mut out = scalar(
        &["array_size"],
        &Inputs::Expects(vec![InputType::Array]),
        array_size,
    );
    out.extend(scalar(
        &["get"],
        &Inputs::Expects(vec![InputType::Any, exact(DataType::Integer)]),
        get,
    ));
    let built = Inputs::Built(InputBuilder(element_at_inputs));
    let sub = Inputs::Built(InputBuilder(subscript_inputs));
    out.extend(scalar(&["__subscript"], &sub, subscript));
    out.extend(scalar(
        &["__collation_key"],
        &Inputs::Expects(vec![InputType::Any, exact(DataType::String)]),
        collation_key_result,
    ));
    out.extend(scalar(
        &["__collation_map_keys"],
        &Inputs::Expects(vec![InputType::Any, exact(DataType::String)]),
        collation_map_keys_result,
    ));
    out.extend(scalar(
        &["__collation_greatest", "__collation_least"],
        &Inputs::Expects(vec![
            exact(DataType::String),
            exact(DataType::String),
            exact(DataType::String),
        ]),
        collation_pick_result,
    ));
    out.extend(scalar(
        &["__collation_array_set"],
        &Inputs::Expects(vec![
            exact(DataType::String),
            InputType::Any,
            InputType::Any,
            InputType::Any,
            InputType::Any,
        ]),
        collation_array_set_result,
    ));
    out.extend(scalar(&["element_at"], &built, element_at));
    out.extend(scalar(&["try_element_at"], &built, try_element_at));
    out
}
