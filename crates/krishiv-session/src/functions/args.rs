// SPDX-License-Identifier: Apache-2.0
//! The argument conversions of the generated builders (ADR 0063, design D3): a parameter PySpark types
//! `Column | int`, `Column | float` or `bool | Column` takes a `Column` or a Rust value, never a `&str`
//! (a name is `col("x")`, so a string is never silently a column).

use crate::Column;

pub(crate) use super::{lit, lit_null};

pub(crate) mod sealed {
    /// Only this module implements the argument traits.
    pub trait Sealed {}
    impl Sealed for crate::Column {}
    impl Sealed for bool {}
    impl Sealed for i32 {}
    impl Sealed for i64 {}
    impl Sealed for f64 {}
}

/// A column, or an integer that becomes a literal (INT when it fits, else BIGINT, as PySpark's `lit`).
///
/// ```
/// use krishiv_session::functions::{col, date_add};
/// let (a, b) = (date_add(col("d"), 1), date_add(col("d"), col("n")));
/// ```
pub trait IntOrColumn: sealed::Sealed {
    /// The column.
    fn into_column(self) -> Column;
}

/// A column, or a number that becomes a literal (an integer as in [`IntOrColumn`], an `f64` a DOUBLE).
///
/// ```
/// use krishiv_session::functions::{atan2, col};
/// let (a, b) = (atan2(1.0, col("x")), atan2(col("y"), col("x")));
/// ```
pub trait NumberOrColumn: sealed::Sealed {
    /// The column.
    fn into_column(self) -> Column;
}

/// A column, or a `bool` that becomes a literal.
pub trait BoolOrColumn: sealed::Sealed {
    /// The column.
    fn into_column(self) -> Column;
}

impl IntOrColumn for Column {
    fn into_column(self) -> Column {
        self
    }
}

impl IntOrColumn for i32 {
    fn into_column(self) -> Column {
        lit(self)
    }
}

impl IntOrColumn for i64 {
    fn into_column(self) -> Column {
        int_lit(self)
    }
}

impl NumberOrColumn for Column {
    fn into_column(self) -> Column {
        self
    }
}

impl NumberOrColumn for i32 {
    fn into_column(self) -> Column {
        lit(self)
    }
}

impl NumberOrColumn for i64 {
    fn into_column(self) -> Column {
        int_lit(self)
    }
}

impl NumberOrColumn for f64 {
    fn into_column(self) -> Column {
        lit(self)
    }
}

impl BoolOrColumn for Column {
    fn into_column(self) -> Column {
        self
    }
}

impl BoolOrColumn for bool {
    fn into_column(self) -> Column {
        lit(self)
    }
}

/// An integer literal by PySpark's rule: INT when it fits, else BIGINT.
pub(crate) fn int_lit(value: i64) -> Column {
    match i32::try_from(value) {
        Ok(small) => lit(small),
        Err(_) => lit(value),
    }
}

/// String options as a `MAP<STRING, STRING>` literal, in order.
pub(crate) fn options(pairs: &[(&str, &str)]) -> Column {
    super::map_literal(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
    )
}

/// The unresolved call of the registry function `name`.
pub(crate) fn call(name: &str, args: Vec<Column>) -> Column {
    Column::function(name, args, false)
}

/// A random INT seed, as PySpark draws one for `count_min_sketch` when none is given (only the low 32
/// bits count there).
pub(crate) fn random_seed() -> Column {
    use std::hash::{BuildHasher as _, Hasher as _};
    let bits = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    lit(i32::from_le_bytes(
        bits.to_le_bytes()[..4].try_into().unwrap_or([0; 4]),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shown(c: &Column) -> String {
        format!("{c:?}")
    }

    #[test]
    fn an_integer_is_int_when_it_fits_and_bigint_otherwise() {
        assert_eq!(shown(&int_lit(7)), shown(&lit(7_i32)));
        assert_eq!(shown(&int_lit(1 << 40)), shown(&lit(1_i64 << 40)));
        assert_eq!(shown(&IntOrColumn::into_column(7_i64)), shown(&lit(7_i32)));
        assert_eq!(
            shown(&NumberOrColumn::into_column(2.5)),
            shown(&lit(2.5_f64))
        );
        assert_eq!(shown(&BoolOrColumn::into_column(true)), shown(&lit(true)));
    }

    #[test]
    fn a_column_passes_through_and_an_i32_becomes_an_int_literal() {
        let c = super::super::col("c");
        assert_eq!(shown(&IntOrColumn::into_column(c.clone())), shown(&c));
        assert_eq!(shown(&NumberOrColumn::into_column(c.clone())), shown(&c));
        assert_eq!(shown(&BoolOrColumn::into_column(c.clone())), shown(&c));
        assert_eq!(shown(&IntOrColumn::into_column(7_i32)), shown(&lit(7_i32)));
        assert_eq!(
            shown(&NumberOrColumn::into_column(7_i32)),
            shown(&lit(7_i32))
        );
    }

    #[test]
    fn options_keep_their_order() {
        let c = options(&[("b", "1"), ("a", "2")]);
        assert_eq!(
            shown(&c),
            shown(&super::super::map_literal(vec![
                ("b".to_owned(), "1".to_owned()),
                ("a".to_owned(), "2".to_owned())
            ]))
        );
    }

    #[test]
    fn a_random_seed_is_an_int_literal() {
        assert!(
            shown(&random_seed()).contains("Integer"),
            "{}",
            shown(&random_seed())
        );
    }
}
