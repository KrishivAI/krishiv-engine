// SPDX-License-Identifier: Apache-2.0

//! Constant folding does not build a string past 1 MiB (CR-5).

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType as ArrowType;

/// The most bytes a folded string may have: a larger result stays a call, for
/// the executor to evaluate in batches that its memory pool accounts (CR-5).
pub(super) const FOLD_MAX_BYTES: i128 = 1 << 20;

/// Whether `name(args)` would build a string past [`FOLD_MAX_BYTES`]
/// (`repeat`, `space`, `lpad`, `rpad` over constants).
pub(super) fn result_too_large(name: &str, args: &[ArrayRef]) -> bool {
    use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
    let count = |a: &ArrayRef| -> Option<i128> {
        if a.len() != 1 || a.is_null(0) {
            return None;
        }
        match a.data_type() {
            ArrowType::Int8 => Some(i128::from(a.as_primitive::<Int8Type>().value(0))),
            ArrowType::Int16 => Some(i128::from(a.as_primitive::<Int16Type>().value(0))),
            ArrowType::Int32 => Some(i128::from(a.as_primitive::<Int32Type>().value(0))),
            ArrowType::Int64 => Some(i128::from(a.as_primitive::<Int64Type>().value(0))),
            _ => None,
        }
    };
    let width = |a: &ArrayRef| -> Option<i128> {
        if a.len() != 1 || a.is_null(0) {
            return None;
        }
        let len = match a.data_type() {
            ArrowType::Utf8 => a.as_string::<i32>().value(0).len(),
            ArrowType::LargeUtf8 => a.as_string::<i64>().value(0).len(),
            ArrowType::Utf8View => a.as_string_view().value(0).len(),
            _ => return None,
        };
        i128::try_from(len).ok()
    };
    // Every character is at most four bytes.
    let bytes = match (name.to_ascii_lowercase().as_str(), args) {
        ("repeat", [s, n]) => width(s).zip(count(n)).map(|(w, n)| w * n),
        ("space", [n]) => count(n),
        ("lpad" | "rpad", [_, n, ..]) => count(n).map(|n| n * 4),
        _ => None,
    };
    bytes.is_some_and(|b| b > FOLD_MAX_BYTES)
}

/// `Some` when the call may fold; `None` when its result is too large.
pub(super) fn within_limit(name: &str, args: &[ArrayRef]) -> Option<()> {
    (!result_too_large(name, args)).then_some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringArray;
    use std::sync::Arc;

    #[test]
    fn a_huge_repeat_or_pad_stays_a_call() {
        let text = |v: &str| -> ArrayRef { Arc::new(StringArray::from(vec![v])) };
        let int = |v: i32| -> ArrayRef { Arc::new(arrow_array::Int32Array::from(vec![v])) };
        // CR-5: `repeat('x', 1000000000)` is not built while analysing.
        assert!(result_too_large("repeat", &[text("x"), int(1_000_000_000)]));
        assert!(result_too_large("REPEAT", &[text("abc"), int(400_000)]));
        assert!(result_too_large("space", &[int(2_000_000)]));
        assert!(result_too_large(
            "lpad",
            &[text("x"), int(2_000_000), text("y")]
        ));
        assert!(!result_too_large("repeat", &[text("x"), int(1000)]));
        assert!(!result_too_large("repeat", &[text("x"), int(-5)]));
        assert!(!result_too_large("upper", &[text("x")]));
    }
}
