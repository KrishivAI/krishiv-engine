// SPDX-License-Identifier: Apache-2.0
//! The column names of an `ALTER TABLE` on a table whose format takes nested ones.

use super::*;

/// The name a statement writes for a column: one part, or the parts of a dotted path.
pub(super) fn path_of(column: &ColumnName) -> Result<Vec<String>, KrishivError> {
    match column {
        ColumnName::Ident(i) => Ok(vec![i.value.clone()]),
        ColumnName::Path(parts) => Ok(parts.iter().map(|p| p.value.clone()).collect()),
        _ => Err(unsupported("IDENTIFIER() column names")),
    }
}

/// A name that must have one part; `refused` says what a dotted one would be.
pub(super) fn one_part(column: &ColumnName, refused: &str) -> Result<String, KrishivError> {
    match path_of(column)?.as_slice() {
        [one] => Ok(one.clone()),
        _ => Err(unsupported(refused)),
    }
}
