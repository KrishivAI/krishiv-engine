// SPDX-License-Identifier: Apache-2.0
//! Tests for the function registry: the signatures, arities, result types and Spark catalog agreement of the definitions. The helpers are here; the tests are in `tests/`.

use std::sync::Arc;

use krishiv_common::error::{ErrorClass, InvalidOptionsNonMapFunction, KrishivError};
use krishiv_types::{ArrayType, DataType, DecimalType};

use super::{
    Aggregate, Execution, FunctionDef, Lookup, builtins, is_grammar_only, is_krishiv_only,
};
use crate::scalar::scalar_names;
use crate::signature::{
    ArgType, CallTypes, Constant, FunctionKind, InputType, Inputs, Operator, SparkProfile,
};

fn def(name: &str) -> &'static FunctionDef {
    match builtins().lookup(name, SparkProfile::default()) {
        Lookup::Found(d) => d,
        other => panic!("{name}: {other:?}"),
    }
}

fn result(
    name: &str,
    args: &[ArgType],
    consts: &[Option<Constant>],
) -> Result<ArgType, KrishivError> {
    (def(name).result)(&CallTypes::new(args, consts))
}

fn ty(t: DataType) -> ArgType {
    ArgType::new(t, false)
}

fn null_ty() -> ArgType {
    ArgType {
        data_type: None,
        nullable: true,
    }
}

fn dec(p: u32, s: u32) -> DataType {
    DataType::Decimal(DecimalType::try_new(p, s).unwrap())
}

/// The input of the time fields: either timestamp, or a time of any
/// precision of the default (Spark 4.3) profile, `[0, 9]`.
fn timestamp_or_time() -> InputType {
    InputType::OneOf(
        [DataType::Timestamp, DataType::TimestampNtz]
            .into_iter()
            .chain((0..=DataType::TIME_MAX_PRECISION).map(|precision| DataType::Time { precision }))
            .collect(),
    )
}

fn nullable(t: DataType) -> ArgType {
    ArgType::new(t, true)
}

/// A nullable struct of one `INT` field, for `min`/`max` result checks.
fn nullable_struct() -> ArgType {
    use krishiv_types::{StructField, StructType};

    ArgType::new(
        DataType::Struct(StructType::new(vec![StructField::new(
            "f",
            DataType::Integer,
            true,
        )])),
        true,
    )
}

/// The analyzer's `uniform` result type and the executor's bind type agree
/// on every pair of bound kinds: both layers map their own type to the
/// shared `uniform_result` rule, and the test pins the two mappers against
/// each other so one side cannot drift without the other.
/// `t` as the executor hands it to a function, and as functions return it.
fn wide(t: &DataType) -> arrow_schema::DataType {
    krishiv_types::arrow::client_arrow_type(&t.to_arrow())
}

mod text;

mod approx_top_k;
mod signatures1;
mod signatures2;
mod signatures3;

#[test]
fn the_leakproof_declarations_are_sorted_registry_entries() {
    let names = super::leakproof::LEAKPROOF;
    assert!(names.windows(2).all(|w| w[0] < w[1]), "sorted, no repeats");
    for name in names {
        assert!(
            def(name).leakproof,
            "{name} is a registry entry and flagged"
        );
        assert!(builtins().leakproof(name));
    }
    assert!(!def("upper").leakproof);
    assert!(!builtins().leakproof("no_such_function"));
}

#[test]
fn every_function_has_one_decision_on_rerun_safety() {
    use super::order;
    let by_type: Vec<&str> = order::BY_TYPE.iter().map(|(n, _)| *n).collect();
    let lists = [
        order::ALWAYS,
        by_type.as_slice(),
        order::NEVER,
        order::SIDE_EFFECTS,
    ];
    for names in lists {
        assert!(names.windows(2).all(|w| w[0] < w[1]), "sorted, no repeats");
    }
    let registry: std::collections::BTreeSet<&str> =
        builtins().functions().iter().map(|d| d.name).collect();
    let decided: Vec<&str> = lists[..3].concat();
    let undecided: Vec<&&str> = registry.iter().filter(|n| !decided.contains(n)).collect();
    assert!(
        undecided.is_empty(),
        "no decision in registry/order.rs: {undecided:?}"
    );
    let unknown: Vec<&&str> = decided.iter().filter(|n| !registry.contains(*n)).collect();
    assert!(unknown.is_empty(), "not in the registry: {unknown:?}");
    assert_eq!(decided.len(), registry.len(), "a name is in two lists");
}

#[test]
fn a_nondeterministic_function_is_order_sensitive() {
    for def in builtins().functions() {
        assert!(
            def.deterministic || def.order == super::OrderRule::Never,
            "{}",
            def.name
        );
    }
}

#[test]
fn sums_and_extremes_are_decided_by_type_and_ansi_mode() {
    use krishiv_types::DataType as T;
    let holds = |name: &str, t: T, ansi| builtins().order_insensitive(name, &[t], ansi);
    // (type, ANSI sum, non-ANSI sum, min and max)
    let cases = [
        (T::Byte, true, true, true),
        (T::Short, true, true, true),
        (T::Integer, false, true, true),
        (T::Long, false, true, true),
        (T::Float, false, false, false),
        (T::Double, false, false, false),
        (T::String, false, false, true),
    ];
    for (t, ansi, legacy, extreme) in cases {
        assert_eq!(holds("sum", t.clone(), true), ansi, "{t:?}");
        assert_eq!(holds("sum", t.clone(), false), legacy, "{t:?}");
        assert_eq!(holds("try_sum", t.clone(), false), ansi, "{t:?}");
        assert_eq!(holds("min", t.clone(), true), extreme, "{t:?}");
        assert_eq!(holds("max", t, false), extreme);
    }
    assert!(!builtins().order_insensitive("sum", &[], false));
    assert!(!builtins().order_insensitive("no_such_function", &[], false));
    assert!(builtins().side_effects("no_such_function"));
    assert!(!builtins().side_effects("sum"));
}
