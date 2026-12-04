// SPDX-License-Identifier: Apache-2.0
//! What a function's name and argument count say about which arguments give the result's collation.

use super::BINARY_RESULT;

/// How many leading arguments of `name` only select (a null test) and so take no part in the
/// collation of the result: `nvl2(selector, if_not_null, if_null)`.
pub(super) fn selector_args(name: &str) -> usize {
    usize::from(name.eq_ignore_ascii_case("nvl2"))
}

/// `listagg(x)` and `string_agg(x)`, with or without DISTINCT, keep the collation of `x` in their result
/// (Spark's `ListAgg.dataType` is `child.dataType`).
pub(super) fn keeps_arg_collation(name: &str) -> bool {
    matches!(name, "listagg" | "string_agg")
}

/// Whether `name` called with `count` arguments returns a binary-collated string whatever its
/// arguments: the `BINARY_RESULT` calls, except the CASE-like `decode(expr, search, result, ...)`,
/// which is typed by its result positions (the 2-argument form is the charset decoder).
pub(super) fn binary_result(name: &str, count: usize) -> bool {
    BINARY_RESULT.contains(&name) && !(name == "decode" && count >= 3)
}

/// Whether argument `index` of `name` (of `count`) is one of its result positions: `if(cond, a, b)`
/// and `decode(expr, search, result, ..., default)` take their collation from the results alone,
/// never from the condition or the searched values (those are compared, not returned).
pub(super) fn is_result_arg(name: &str, index: usize, count: usize) -> bool {
    if name.eq_ignore_ascii_case("if") && count == 3 {
        index >= 1
    } else if name.eq_ignore_ascii_case("decode") && count >= 3 {
        // Results sit at 2, 4, ...; an even count ends in the default.
        index >= 2 && (index.is_multiple_of(2) || index == count - 1)
    } else {
        true
    }
}

/// Whether `name` reads one element of its first argument, an array or a map: the second argument
/// is the index or the key, and takes no part in the collation of the result.
pub(super) fn is_lookup(name: &str) -> bool {
    ["__subscript", "element_at", "try_element_at", "get"]
        .iter()
        .any(|f| name.eq_ignore_ascii_case(f))
}

/// How many leading arguments of `name` give the collation of the result: the others are numbers
/// (`left(str, len)` takes its collation from `str` alone, even when `len` is written
/// `collate(2, utf8_lcase)`, which Spark casts to an integer).
pub(super) fn collation_args(name: &str, n: usize) -> usize {
    if is_lookup(name) {
        0
    } else if [
        "left",
        "right",
        "repeat",
        "substring",
        "substr",
        "format_string",
        "printf",
        // The Tuple sketch aggregates hash their key; the mode string is parsed apart from it.
        "tuple_sketch_agg_double",
        "tuple_sketch_agg_integer",
    ]
    .iter()
    .any(|f| name.eq_ignore_ascii_case(f))
    {
        1.min(n)
    } else {
        n
    }
}
