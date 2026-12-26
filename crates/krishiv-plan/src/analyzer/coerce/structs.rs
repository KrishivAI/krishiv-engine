// SPDX-License-Identifier: Apache-2.0
//! Which struct casts the array functions may insert.
//!
//! `array_position`, `array_remove`, `array_append`, `array_union` and the like bring an array
//! and the other argument to one type through Spark's `implicitCast`. With
//! `spark.sql.ansi.enabled` off that casts no struct to another struct, at any level, so the
//! types stay different and the call is refused (`ARRAY_FUNCTION_DIFF_TYPES`,
//! `BINARY_ARRAY_DIFF_TYPES`). Under ANSI the fields widen. Checked against a Spark 4.2.0 run.

use krishiv_types::DataType;

use super::{Arg, Rules};

/// `casts` without those that Spark does not insert under `rules`.
pub(super) fn implicit_only(
    args: &[Arg<'_>],
    casts: Vec<Option<DataType>>,
    rules: Rules,
) -> Vec<Option<DataType>> {
    if rules.ansi {
        return casts;
    }
    casts
        .into_iter()
        .zip(args)
        .map(|(cast, arg)| {
            cast.filter(|to| {
                arg.ty
                    .is_none_or(|from| !changes_struct(from, to, rules.case_sensitive))
            })
        })
        .collect()
}

/// Whether a cast from `from` to `to` turns a struct into another struct at some level.
/// Nullability never makes two structs different, nor does the case of the field names unless
/// names are case-sensitive.
fn changes_struct(from: &DataType, to: &DataType, case_sensitive: bool) -> bool {
    match (from, to) {
        (DataType::Struct(_), DataType::Struct(_)) if case_sensitive => {
            !from.equals_ignore_nullability(to)
        }
        (DataType::Struct(_), DataType::Struct(_)) => !from.equals_ignore_case_and_nullability(to),
        (DataType::Array(f), DataType::Array(t)) => {
            changes_struct(f.element_type(), t.element_type(), case_sensitive)
        }
        (DataType::Map(f), DataType::Map(t)) => {
            changes_struct(f.key_type(), t.key_type(), case_sensitive)
                || changes_struct(f.value_type(), t.value_type(), case_sensitive)
        }
        _ => false,
    }
}
