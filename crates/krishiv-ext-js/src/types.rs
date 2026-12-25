// SPDX-License-Identifier: Apache-2.0
//! Which SQL types a JavaScript function takes and returns, and the Arrow types they travel in.

use std::{collections::HashSet, sync::Arc};

use arrow_schema::{DataType as ArrowType, Field, Fields};
use krishiv_common::error::KrishivError;
use krishiv_types::{DataType, arrow::edge_arrow_type};

use crate::unsupported;

/// Checks that a value of type `t` has a JavaScript form.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for types without one (intervals, `TIME`, `VARIANT`, nanosecond timestamps, spatial
/// and user-defined types), at any depth, and for a struct with two fields of one name.
pub fn check_argument(t: &DataType) -> Result<(), KrishivError> {
    match t {
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::String
        | DataType::CollatedString(_)
        | DataType::Binary
        | DataType::Decimal(_)
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz => Ok(()),
        DataType::Array(a) => check_argument(a.element_type()),
        DataType::Map(m) => {
            check_argument(m.key_type())?;
            check_argument(m.value_type())
        }
        DataType::Struct(s) => {
            let mut names = HashSet::new();
            for field in s.fields() {
                if !names.insert(field.name()) {
                    return Err(unsupported(format!(
                        "a struct with two fields named `{}` in a JavaScript function",
                        field.name()
                    )));
                }
                check_argument(field.data_type())?;
            }
            Ok(())
        }
        other => Err(unsupported(format!(
            "the type {} in a JavaScript function",
            other.sql()
        ))),
    }
}

/// The Arrow type in which the JavaScript module returns `t`: plain strings and binaries instead of views, decimals in
/// 128 bits.
///
/// # Errors
/// As [`check_argument`].
pub fn carrier(t: &DataType) -> Result<ArrowType, KrishivError> {
    check_argument(t)?;
    Ok(plain(&edge_arrow_type(&t.to_arrow())))
}

fn plain(t: &ArrowType) -> ArrowType {
    let field = |f: &Field| Arc::new(f.clone().with_data_type(plain(f.data_type())));
    match t {
        ArrowType::Utf8View => ArrowType::Utf8,
        ArrowType::BinaryView => ArrowType::Binary,
        ArrowType::List(f) => ArrowType::List(field(f)),
        ArrowType::Map(f, sorted) => ArrowType::Map(field(f), *sorted),
        ArrowType::Struct(fields) => {
            ArrowType::Struct(fields.iter().map(|f| field(f)).collect::<Fields>())
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sql(t: &str) -> DataType {
        t.parse().unwrap()
    }

    #[test]
    fn nested_types_travel_without_views_and_small_decimals() {
        let t = carrier(&sql(
            "struct<a: array<string>, m: map<string, binary>, d: decimal(5,2)>",
        ))
        .unwrap();
        let text = t.to_string();
        assert!(!text.contains("View"), "{text}");
        assert!(text.contains("Decimal128(5, 2)"), "{text}");
        assert!(!text.contains("Decimal64"), "{text}");
    }

    #[test]
    fn types_without_a_javascript_form_are_refused_at_any_depth() {
        for t in [
            "interval day",
            "variant",
            "time(6)",
            "array<variant>",
            "map<int, interval year>",
            "struct<a: struct<b: variant>>",
        ] {
            let e = check_argument(&sql(t)).unwrap_err();
            assert!(e.message().contains("JavaScript"), "{t}: {e}");
        }
    }

    #[test]
    fn two_fields_of_one_name_are_refused() {
        let e = check_argument(&sql("struct<a: int, a: int>")).unwrap_err();
        assert!(e.message().contains("`a`"), "{e}");
    }
}
