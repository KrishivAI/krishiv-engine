// SPDX-License-Identifier: Apache-2.0
//! The `approx_top_k` family's rules against Spark 4.2.0 (`tests/spark-golden/functions/approx_top_k/fixture.json`,
//! cases 66-105: what Spark checks at analysis).

use krishiv_types::{StructField, StructType, YearMonthField};

use super::*;
use crate::registry::approx_top_k::{result_type, state_type};

fn int(v: i64) -> Option<Constant> {
    Some(Constant::Integral(v))
}

fn class(r: Result<ArgType, KrishivError>) -> ErrorClass {
    r.unwrap_err().error_class()
}

fn msg(r: Result<ArgType, KrishivError>) -> String {
    r.unwrap_err().to_string()
}

#[test]
fn approx_top_k_types_its_result_and_takes_the_supported_item_types() {
    let i = ty(DataType::Integer);
    let r = result(
        "approx_top_k",
        &[i.clone(), i.clone(), i.clone()],
        &[None, int(5), int(10)],
    );
    assert_eq!(r.unwrap(), ty(result_type(DataType::Integer)));
    let r = result(
        "approx_top_k_accumulate",
        &[ty(dec(10, 2)), i.clone()],
        &[None, int(10)],
    );
    assert_eq!(r.unwrap(), ty(state_type(dec(10, 2))));
    // Cases 79-84: binary, array, map, struct, interval and NULL items.
    for (t, name) in [
        (DataType::Binary, "binary"),
        (
            DataType::Array(ArrayType::new(DataType::Integer, true).into()),
            "array",
        ),
        (DataType::Null, "void"),
    ] {
        let r = result(
            "approx_top_k",
            &[ty(t), i.clone(), i.clone()],
            &[None, int(5), int(10)],
        );
        assert!(
            msg(r).contains(&format!("{name} columns are not supported")),
            "{name}"
        );
    }
}

#[test]
fn approx_top_k_sizes_must_be_constants() {
    let i = ty(DataType::Integer);
    let args = [i.clone(), i.clone(), i];
    // Case 66: `approx_top_k(c, c)`.
    let r = result("approx_top_k", &args, &[None, None, int(10_000)]);
    assert_eq!(
        class(r),
        ErrorClass::DatatypeMismatchTypeCheckFailureWithHint
    );
    let r = result("approx_top_k", &args, &[None, None, int(10_000)]);
    assert!(msg(r).contains("K must be a constant literal"));
    // Case 67, 77.
    let r = result("approx_top_k", &args, &[None, int(5), None]);
    assert!(msg(r).contains("Number of items tracked must be a constant literal"));
    let r = result("approx_top_k_accumulate", &args[..2], &[None, None]);
    assert!(msg(r).contains("Number of items tracked must be a constant literal"));
    // Values are checked when the query runs (case 56 analyses).
    assert!(result("approx_top_k", &args, &[None, int(0), int(-3)]).is_ok());
    // Case 71: the failed cast of `2147483648L` to `INT`.
    let failed = Constant::Error(KrishivError::from(krishiv_common::error::CastOverflow {
        value: "2147483648L".to_owned(),
        source_type: "\"BIGINT\"".to_owned(),
        target_type: "\"INT\"".to_owned(),
    }));
    let r = result("approx_top_k", &args, &[None, Some(failed), int(10_000)]);
    assert_eq!(class(r), ErrorClass::CastOverflow);
}

fn state(item: DataType) -> ArgType {
    ty(state_type(item))
}

#[test]
fn the_state_functions_check_the_state_struct() {
    let i = ty(DataType::Integer);
    let r = result(
        "approx_top_k_estimate",
        &[state(DataType::Long), i.clone()],
        &[None, int(5)],
    );
    assert_eq!(r.unwrap(), ty(result_type(DataType::Long)));
    let r = result(
        "approx_top_k_combine",
        &[state(DataType::String), i.clone()],
        &[None, int(-1)],
    );
    assert_eq!(r.unwrap(), ty(state_type(DataType::String)));
    // Cases 93, 105: not a struct.
    let r = result(
        "approx_top_k_estimate",
        &[i.clone(), i.clone()],
        &[int(1), int(5)],
    );
    assert_eq!(class(r), ErrorClass::DatatypeMismatchUnexpectedInputType);
    let r = result(
        "approx_top_k_combine",
        &[i.clone(), i.clone()],
        &[int(1), int(-1)],
    );
    assert_eq!(class(r), ErrorClass::DatatypeMismatchUnexpectedInputType);
    // A struct of the wrong shape.
    let short = ty(DataType::Struct(StructType::new([StructField::new(
        "a",
        DataType::Integer,
        false,
    )])));
    let r = result(
        "approx_top_k_estimate",
        &[short, i.clone()],
        &[None, int(5)],
    );
    assert!(msg(r).contains("State must be a struct with 4 fields"));
    let r = result(
        "approx_top_k_estimate",
        &[state(DataType::Binary), i.clone()],
        &[None, int(5)],
    );
    assert!(msg(r).contains("third field to be a supported data type. Got: binary"));
    // The estimate's `k` must be a constant.
    let r = result(
        "approx_top_k_estimate",
        &[state(DataType::Long), i],
        &[None, None],
    );
    assert!(msg(r).contains("K must be a constant literal"));
}

#[test]
fn the_combine_checks_a_given_size_first() {
    let i = ty(DataType::Integer);
    let s = state(DataType::String);
    // Cases 102-104.
    let r = result(
        "approx_top_k_combine",
        &[s.clone(), i.clone()],
        &[None, int(0)],
    );
    assert_eq!(class(r), ErrorClass::ApproxTopKNonPositiveArg);
    let r = result(
        "approx_top_k_combine",
        &[s.clone(), i.clone()],
        &[None, int(1_000_001)],
    );
    assert_eq!(class(r), ErrorClass::ApproxTopKMaxItemsTrackedExceedsLimit);
    let r = result(
        "approx_top_k_combine",
        &[s.clone(), i.clone()],
        &[None, Some(Constant::Null)],
    );
    assert_eq!(class(r), ErrorClass::ApproxTopKNullArg);
    // Before the state's type, as Spark's constructor runs before analysis.
    let r = result(
        "approx_top_k_combine",
        &[i.clone(), i.clone()],
        &[int(1), int(0)],
    );
    assert_eq!(class(r), ErrorClass::ApproxTopKNonPositiveArg);
    assert!(result("approx_top_k_combine", &[s, i], &[None, int(1_000_000)]).is_ok());
}

#[test]
fn a_combine_size_spark_does_not_hold_as_an_int_fails_the_call() {
    let s = state(DataType::Integer);
    // Spark 4.2.0 function matrix: the constructor reads the size as a Java `Integer`, so these fail the call
    // before any check, even an integral value in range.
    for (t, v) in [
        (DataType::Short, int(1)),
        (DataType::Byte, int(1)),
        (DataType::Long, int(1)),
        (DataType::String, Some(Constant::String("abc".to_owned()))),
        (DataType::Boolean, Some(Constant::Boolean(true))),
        (DataType::Double, Some(Constant::Fractional(15))),
        (DataType::Binary, Some(Constant::Binary(vec![1]))),
    ] {
        let r = result(
            "approx_top_k_combine",
            &[s.clone(), ty(t.clone())],
            &[None, v],
        );
        assert_eq!(class(r), ErrorClass::FailedFunctionCall, "{t:?}");
    }
    // A DATE or year-month interval reads as an `Integer` (the type check, not this rule, refuses it).
    let ym = DataType::YearMonthInterval {
        start: YearMonthField::Year,
        end: YearMonthField::Month,
    };
    for t in [DataType::Date, ym] {
        let r = result(
            "approx_top_k_combine",
            &[s.clone(), ty(t.clone())],
            &[None, int(10)],
        );
        assert!(r.is_ok(), "{t:?}");
    }
}
