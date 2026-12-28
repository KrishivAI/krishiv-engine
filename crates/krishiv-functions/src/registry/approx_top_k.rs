// SPDX-License-Identifier: Apache-2.0
//! The `approx_top_k` family (Spark 4.1+, `ApproxTopKAggregates.scala` and `ApproxTopKExpressions.scala` at
//! `v4.2.0`): the aggregates `approx_top_k(expr, k, maxItemsTracked)`, `approx_top_k_accumulate(expr,
//! maxItemsTracked)` and `approx_top_k_combine(state, maxItemsTracked)`, and the scalar
//! `approx_top_k_estimate(state, k)`. The analyzer writes the omitted constants into the call (`k` 5,
//! `maxItemsTracked` 10000, the combine's `-1` for "not given"), as Spark's constructors do, so every rule sees the
//! full arity and the names show them.
//!
//! The rules check what Spark's `checkInputDataTypes` checks: the item type (`<typeName> columns are not supported`),
//! the state struct's four fields, and that the sizes are constants. The values of `k` and `maxItemsTracked` (NULL,
//! not positive, over 1000000, under `k`) are checked when the query runs, as Spark checks them on first use; the
//! combine's explicit size alone is checked here, as Spark's constructor does. A size whose implicit cast to `INT`
//! fails (`2147483648L`) raises the cast's error here.

use krishiv_common::error::{
    ApproxTopKMaxItemsTrackedExceedsLimit, ApproxTopKNonPositiveArg, ApproxTopKNullArg,
    DatatypeMismatchTypeCheckFailureWithHint, DatatypeMismatchUnexpectedInputType,
    FailedFunctionCall, KrishivError,
};
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use super::defs::{Spec, scalar};
use crate::signature::{ArgType, CallTypes, Constant, InputType, Inputs};

/// The largest `maxItemsTracked` Spark takes (`ApproxTopK.MAX_ITEMS_TRACKED_LIMIT`).
pub const MAX_ITEMS_TRACKED_LIMIT: i32 = 1_000_000;
/// The combine's size when the call gives none (`ApproxTopK.VOID_MAX_ITEMS_TRACKED`).
pub const VOID_MAX_ITEMS_TRACKED: i32 = -1;
/// `k` when omitted (`ApproxTopK.DEFAULT_K`).
pub const DEFAULT_K: i32 = 5;
/// `maxItemsTracked` when omitted (`ApproxTopK.DEFAULT_MAX_ITEMS_TRACKED`).
pub const DEFAULT_MAX_ITEMS_TRACKED: i32 = 10_000;

fn call_sql(name: &str, c: &CallTypes<'_>) -> String {
    let args: Vec<String> = (0..c.args().len())
        .map(|i| c.sql(i).unwrap_or_default())
        .collect();
    format!("\"{name}({})\"", args.join(", "))
}

fn failure(name: &str, c: &CallTypes<'_>, msg: String) -> KrishivError {
    DatatypeMismatchTypeCheckFailureWithHint {
        sql_expr: call_sql(name, c),
        msg,
        hint: String::new(),
    }
    .into()
}

/// Whether the sketch counts items of this type (Spark's `ApproxTopK.isDataTypeSupported`; every `StringType`,
/// collated ones included).
pub fn is_item_type_supported(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::String
            | DataType::CollatedString(_)
            | DataType::Decimal(_)
    )
}

/// `array<struct<item: T, count: bigint>>`, the result of `approx_top_k` and `approx_top_k_estimate`.
pub fn result_type(item: DataType) -> DataType {
    ArrayType::new(
        StructType::new([
            StructField::new("item", item, true),
            StructField::new("count", DataType::Long, false),
        ])
        .into(),
        false,
    )
    .into()
}

/// `struct<sketch: binary, maxItemsTracked: int, itemDataType: T, itemDataTypeDDL: string>`, the state
/// `approx_top_k_accumulate` and `approx_top_k_combine` return (`itemDataType` is always NULL: only its type
/// matters).
pub fn state_type(item: DataType) -> DataType {
    StructType::new([
        StructField::new("sketch", DataType::Binary, false),
        StructField::new("maxItemsTracked", DataType::Integer, false),
        StructField::new("itemDataType", item, true),
        StructField::new("itemDataTypeDDL", DataType::String, false),
    ])
    .into()
}

/// The item type check of the aggregates over items.
fn check_item(name: &str, c: &CallTypes<'_>) -> Result<DataType, KrishivError> {
    let t = c.data_type(0).cloned().unwrap_or(DataType::Null);
    if is_item_type_supported(&t) {
        Ok(t)
    } else {
        Err(failure(
            name,
            c,
            format!("{} columns are not supported", t.type_name()),
        ))
    }
}

/// A size argument must be foldable; a constant whose cast to `INT` failed raises that failure.
fn check_constant(name: &str, c: &CallTypes<'_>, i: usize, msg: &str) -> Result<(), KrishivError> {
    if !c.foldable(i) {
        return Err(failure(name, c, msg.to_owned()));
    }
    if let Some(Constant::Error(e)) = c.constant(i) {
        return Err(e.clone());
    }
    Ok(())
}

const K_CONSTANT: &str = "K must be a constant literal";
const SIZE_CONSTANT: &str = "Number of items tracked must be a constant literal";

/// The result rule of `approx_top_k(expr, k, maxItemsTracked)`.
pub(super) fn top_k(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    const NAME: &str = "approx_top_k";
    let item = check_item(NAME, c)?;
    check_constant(NAME, c, 1, K_CONSTANT)?;
    check_constant(NAME, c, 2, SIZE_CONSTANT)?;
    Ok(ArgType::new(result_type(item), false))
}

/// The result rule of `approx_top_k_accumulate(expr, maxItemsTracked)`.
pub(super) fn accumulate(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    const NAME: &str = "approx_top_k_accumulate";
    let item = check_item(NAME, c)?;
    check_constant(NAME, c, 1, SIZE_CONSTANT)?;
    Ok(ArgType::new(state_type(item), false))
}

/// The state argument: a struct (`UNEXPECTED_INPUT_TYPE` otherwise) of Spark's four fields
/// (`ApproxTopK.checkStateFieldAndType`); its item type.
fn check_state(name: &str, c: &CallTypes<'_>) -> Result<DataType, KrishivError> {
    let Some(DataType::Struct(s)) = c.data_type(0) else {
        return Err(DatatypeMismatchUnexpectedInputType {
            sql_expr: call_sql(name, c),
            param_index: "first".to_owned(),
            required_type: "\"STRUCT\"".to_owned(),
            input_sql: format!("\"{}\"", c.sql(0).unwrap_or_default()),
            input_type: c
                .data_type(0)
                .map_or_else(|| "\"VOID\"".to_owned(), |t| format!("\"{}\"", t.sql())),
        }
        .into());
    };
    let fields = s.fields();
    let whole = || DataType::Struct(s.clone()).simple_string();
    let [sketch, size, item, ddl] = fields else {
        return Err(failure(
            name,
            c,
            format!(
                "State must be a struct with 4 fields. Expected struct: \
                 struct<sketch:binary,maxItemsTracked:int,itemDataType:any,itemDataTypeDDL:string>. Got: {}",
                whole()
            ),
        ));
    };
    let field = |ordinal: &str, want: &str, got: &DataType| {
        failure(
            name,
            c,
            format!(
                "State struct must have the {ordinal} field to be {want}. Got: {}",
                got.simple_string()
            ),
        )
    };
    if *sketch.data_type() != DataType::Binary {
        return Err(field("first", "binary", sketch.data_type()));
    }
    if *size.data_type() != DataType::Integer {
        return Err(field("second", "int", size.data_type()));
    }
    if !is_item_type_supported(item.data_type()) {
        return Err(field("third", "a supported data type", item.data_type()));
    }
    if !matches!(
        ddl.data_type(),
        DataType::String | DataType::CollatedString(_)
    ) {
        return Err(field("fourth", "string", ddl.data_type()));
    }
    Ok(item.data_type().clone())
}

/// The result rule of `approx_top_k_combine(state, maxItemsTracked)`. A given size is checked first, as Spark's
/// two-argument constructor checks it before analysis. That constructor reads the constant as a Java `Integer`, so
/// a size of any type stored otherwise (not `INT`, `DATE` or a year-month interval) fails the call as
/// `FAILED_FUNCTION_CALL` (Spark 4.2.0 function matrix); a `DATE` or year-month interval reads, then fails the type
/// check.
pub(super) fn combine(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    const NAME: &str = "approx_top_k_combine";
    match c.constant(1) {
        Some(Constant::Null) => {
            return Err(ApproxTopKNullArg {
                arg_name: "`maxItemsTracked`".to_owned(),
            }
            .into());
        }
        _ if unreadable_size(c) => {
            return Err(FailedFunctionCall {
                func_name: format!("`{NAME}`"),
            }
            .into());
        }
        Some(Constant::Integral(v)) if *v != i64::from(VOID_MAX_ITEMS_TRACKED) => {
            check_max_items_tracked(*v)?;
        }
        _ => {}
    }
    let item = check_state(NAME, c)?;
    check_constant(NAME, c, 1, SIZE_CONSTANT)?;
    Ok(ArgType::new(state_type(item), false))
}

/// The input types of `approx_top_k_combine`: a size of a type Spark does not hold as a Java `Integer` is
/// left uncast, so [`combine`] sees its type and fails the call as Spark's constructor does; any other size is cast
/// to `INT` (a `DATE` or year-month interval then fails the type check, as in Spark).
pub(super) fn combine_inputs(c: &CallTypes<'_>) -> Vec<InputType> {
    let size = if unreadable_size(c) {
        InputType::Any
    } else {
        InputType::Exact(DataType::Integer)
    };
    vec![InputType::Any, size]
}

/// Whether the size argument has a type Spark's constructor cannot read as a Java `Integer` (NULL has its own error).
fn unreadable_size(c: &CallTypes<'_>) -> bool {
    c.data_type(1)
        .is_some_and(|t| *t != DataType::Null && !is_stored_as_int(t))
}

/// Whether Spark holds a value of type `t` as a Java `Integer`.
fn is_stored_as_int(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Integer | DataType::Date | DataType::YearMonthInterval { .. }
    )
}

/// The result rule of `approx_top_k_estimate(state, k)`.
pub(super) fn estimate(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    const NAME: &str = "approx_top_k_estimate";
    let item = check_state(NAME, c)?;
    check_constant(NAME, c, 1, K_CONSTANT)?;
    Ok(ArgType::new(result_type(item), false))
}

/// `maxItemsTracked` in `1..=1000000` (Spark's one-argument `checkMaxItemsTracked`: the limit first).
///
/// # Errors
/// `APPROX_TOP_K_MAX_ITEMS_TRACKED_EXCEEDS_LIMIT` above the limit, or the
/// non-positive value error when `v <= 0`.
pub fn check_max_items_tracked(v: i64) -> Result<(), KrishivError> {
    if v > i64::from(MAX_ITEMS_TRACKED_LIMIT) {
        return Err(ApproxTopKMaxItemsTrackedExceedsLimit {
            max_items_tracked: v.to_string(),
            limit: MAX_ITEMS_TRACKED_LIMIT.to_string(),
        }
        .into());
    }
    if v <= 0 {
        return Err(non_positive("maxItemsTracked", v));
    }
    Ok(())
}

/// `APPROX_TOP_K_NON_POSITIVE_ARG` for argument `arg`.
pub fn non_positive(arg: &str, v: i64) -> KrishivError {
    ApproxTopKNonPositiveArg {
        arg_name: format!("`{arg}`"),
        arg_value: v.to_string(),
    }
    .into()
}

/// The signatures of this family's scalar, `approx_top_k_estimate`.
pub(super) fn specs() -> Vec<Spec> {
    scalar(
        &["approx_top_k_estimate"],
        &Inputs::Expects(vec![InputType::Any, InputType::Exact(DataType::Integer)]),
        estimate,
    )
}
