// SPDX-License-Identifier: Apache-2.0
//! What each save mode does to the target table, as Spark's `JdbcRelationProvider.createRelation`.

/// What to do about a table that exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveMode {
    /// Add the rows to it.
    Append,
    /// Replace it.
    Overwrite,
    /// Fail.
    ErrorIfExists,
    /// Leave it alone and write nothing.
    Ignore,
}

/// How the table is made ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plan {
    /// Insert into the table as it is, by its own column names.
    Insert,
    /// Empty the table, then as [`Plan::Insert`].
    Truncate,
    /// Make the table.
    Create,
    /// Drop the table and make it again.
    Recreate,
    /// Write nothing.
    Nothing,
}

/// The table exists and the mode is [`SaveMode::ErrorIfExists`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the table exists already")]
pub struct AlreadyExists;

/// The plan for a table that `exists` or not. `truncate` is the option, `cascades` what the dialect says
/// about its `TRUNCATE`: only one known not to cascade stands in for the drop.
///
/// # Errors
/// [`AlreadyExists`].
pub fn plan(
    mode: SaveMode,
    exists: bool,
    truncate: bool,
    cascades: Option<bool>,
) -> Result<Plan, AlreadyExists> {
    if !exists {
        return Ok(Plan::Create);
    }
    match mode {
        SaveMode::Append => Ok(Plan::Insert),
        SaveMode::Overwrite if truncate && cascades == Some(false) => Ok(Plan::Truncate),
        SaveMode::Overwrite => Ok(Plan::Recreate),
        SaveMode::ErrorIfExists => Err(AlreadyExists),
        SaveMode::Ignore => Ok(Plan::Nothing),
    }
}

#[cfg(test)]
#[path = "modes_tests.rs"]
mod tests;
