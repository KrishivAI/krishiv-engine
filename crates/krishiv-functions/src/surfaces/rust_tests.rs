// SPDX-License-Identifier: Apache-2.0
//! Tests of the Rust back end: names, types, the argument placement rules and the dispatcher arms.

use std::collections::BTreeSet;

use super::rust::{default_column, dispatch_arm, function_name, generate_with, param_name, render};
use super::{Row, parse_params};

fn rendered(row: &Row) -> String {
    let params = parse_params(row.params).expect("parses");
    render(row, &params).expect("renders").1
}

#[test]
fn names_are_snake_case_and_keywords_take_a_trailing_underscore() {
    assert_eq!(param_name("numBits"), "num_bits");
    assert_eq!(param_name("col"), "col");
    assert_eq!(param_name("type"), "type_");
    assert_eq!(param_name("value"), "value_");
    assert_eq!(function_name("struct").expect("listed"), "struct_");
    assert_eq!(function_name("abs").expect("plain"), "abs");
    assert!(function_name("match").is_err(), "an unlisted keyword fails");
}

#[test]
fn defaults_become_columns() {
    assert_eq!(default_column("True").expect("bool"), "support::lit(true)");
    assert_eq!(default_column("-1").expect("int"), "support::int_lit(-1)");
    assert_eq!(default_column("\"x\"").expect("str"), "support::lit(\"x\")");
    assert!(default_column("0.5").is_err());
}

#[test]
fn required_arguments_are_one_vec() {
    let text = rendered(&Row::new(
        "atan2",
        "col1: ColumnOrName | float, col2: ColumnOrName | float",
    ));
    assert!(
        text.contains(
            "pub fn atan2(col1: impl NumberOrColumn, col2: impl NumberOrColumn) -> Column"
        ),
        "{text}"
    );
    assert!(
        text.contains("support::call(\"atan2\", vec![col1.into_column(), col2.into_column()])"),
        "{text}"
    );
}

#[test]
fn optional_arguments_are_dropped_filled_defaulted_or_always_sent() {
    let text = rendered(&Row::new(
        "round",
        "col: ColumnOrName, scale: Column | int = None",
    ));
    assert!(text.contains("scale: Option<Column>"), "{text}");
    assert!(text.contains("if let Some(value) = scale {"), "{text}");
    let text = rendered(&Row::new(
        "first",
        "col: ColumnOrName, ignorenulls: bool = False",
    ));
    assert!(text.contains("ignorenulls: Option<bool>"), "{text}");
    assert!(text.contains("None => support::lit(false)"), "{text}");
    let text = rendered(
        &Row::new(
            "lag",
            "col: ColumnOrName, offset: int = 1, default: Any = None",
        )
        .always("default"),
    );
    assert!(text.contains("offset: Option<i64>"), "{text}");
    assert!(text.contains("None => support::lit_null()"), "{text}");
    let text = rendered(
        &Row::new("f", "a: ColumnOrName, m: str = None, p: str = None").filled(&[("m", "GCM")]),
    );
    assert!(text.contains("} else if p.is_some() {"), "{text}");
    assert!(text.contains("support::lit(\"GCM\")"), "{text}");
    let text =
        rendered(&Row::new("s", "a: ColumnOrName, seed: Column | int = None").random("seed"));
    assert!(text.contains("None => support::random_seed()"), "{text}");
    let text = rendered(
        &Row::new(
            "make_ym_interval",
            "years: ColumnOrName = None, months: ColumnOrName = None",
        )
        .zero_filled(),
    );
    assert!(text.contains("None => support::int_lit(0)"), "{text}");
}

#[test]
fn varargs_options_and_reversal() {
    let text = rendered(&Row::new("concat_ws", "sep: str, *cols: ColumnOrName"));
    assert!(
        text.contains("cols: impl IntoIterator<Item = Column>"),
        "{text}"
    );
    assert!(
        text.contains("support::call(\"concat_ws\", call_args)"),
        "{text}"
    );
    let text = rendered(&Row::new("array", "*cols: ColumnOrName"));
    assert!(text.contains("cols.into_iter().collect()"), "{text}");
    let text = rendered(&Row::new("json_tuple", "col: ColumnOrName, *fields: str"));
    assert!(text.contains("fields: &[&str]"), "{text}");
    let text = rendered(&Row::new(
        "from_csv",
        "col: ColumnOrName, schema: Column | str, options: dict[str, str] = None",
    ));
    assert!(text.contains("options: Option<&[(&str, &str)]>"), "{text}");
    assert!(text.contains("support::options(value)"), "{text}");
    let text =
        rendered(&Row::new("trim", "col: ColumnOrName, trim: ColumnOrName = None").reversed());
    assert!(text.contains("call_args.reverse();"), "{text}");
    let params = parse_params("*cols: ColumnOrName, x: ColumnOrName").expect("parses");
    assert!(
        render(
            &Row::new("bad", "*cols: ColumnOrName, x: ColumnOrName"),
            &params
        )
        .is_err()
    );
}

#[test]
fn dispatcher_arms_read_each_kind() {
    let params = parse_params(
        "col: ColumnOrName, n: int = None, s: str = None, b: bool = False, o: dict[str, str] = None, x: ColumnOrName | int",
    )
    .expect("parses");
    let arm = dispatch_arm("f", &params).expect("arm");
    assert_eq!(
        arm,
        "\"f\" => f(a.column()?, a.opt_int(1)?, a.opt_string(1)?.as_deref(), a.opt_boolean(1)?, None, a.typed()?),"
    );
    let params = parse_params("tz: Column = None, ts: ColumnOrName, *keys: str").expect("parses");
    let arm = dispatch_arm("g", &params).expect("arm");
    // `*keys` counts as one later argument: the optional `tz` is read only when a key is left over.
    assert!(arm.contains("a.opt_column(2)"), "{arm}");
    assert!(arm.contains("a.rest_strings()?"), "{arm}");
}

#[test]
fn a_registered_function_without_a_rust_row_is_an_error() {
    let registered: BTreeSet<&str> = ["no_such_function_anywhere"].into_iter().collect();
    let err = generate_with(&registered, &BTreeSet::new()).expect_err("unaccounted");
    assert!(err.contains("no_such_function_anywhere"), "{err}");
}

#[test]
fn an_unfilled_optional_before_another_optional_is_refused() {
    let row = Row::new(
        "f",
        "col: ColumnOrName, a: ColumnOrName = None, b: ColumnOrName = None",
    );
    let params = parse_params(row.params).expect("parses");
    let err = render(&row, &params).expect_err("`a` would take `b`'s place");
    assert!(err.contains("`a`") && err.contains(".filled"), "{err}");
    // Filled, an omitted `a` before a given `b` is sent as the fill, so `b` keeps its position.
    let text = rendered(&row.filled(&[("a", "X")]));
    assert!(
        text.contains("} else if b.is_some() {") && text.contains("support::lit(\"X\")"),
        "{text}"
    );
}

#[test]
fn every_hand_written_builder_is_in_the_session_public_api() {
    // Design D4: a name the generator skips must be a builder that already shipped.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../krishiv-session/public-api.txt");
    let api = std::fs::read_to_string(&path).expect("public-api.txt");
    for name in super::table::RUST_HAND_WRITTEN {
        let item = format!("pub fn krishiv_session::functions::{name}(");
        assert!(api.contains(&item), "`{name}` is not in {}", path.display());
    }
}
