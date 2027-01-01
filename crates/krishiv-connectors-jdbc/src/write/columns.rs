// SPDX-License-Identifier: Apache-2.0
//! The columns of a new table, and the columns an insert names, as Spark's `JdbcUtils.schemaString` and
//! `getInsertStatement`.

use crate::dialect::{ColumnType, Dialect, TypeRules};

/// One column of the `DataFrame`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    /// Its name.
    pub name: String,
    /// Its type, or nothing for one no database column holds.
    pub column_type: Option<ColumnType>,
    /// Whether it may hold null.
    pub nullable: bool,
}

/// Why the columns do not fit.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ColumnError {
    /// The database has no type for the column.
    #[error("Can't get JDBC type for column `{0}`")]
    NoType(String),
    /// `createTableColumnTypes` names a column twice.
    #[error("the option createTableColumnTypes names column `{0}` twice")]
    Duplicate(String),
    /// `createTableColumnTypes` names a column the `DataFrame` does not have.
    #[error("createTableColumnTypes option column {0} not found in schema")]
    Unknown(String),
    /// The table has no column for one of the `DataFrame`'s.
    #[error("the table has no column `{0}`")]
    NotInTable(String),
}

/// How the session compares names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Names {
    /// `spark.sql.caseSensitive`.
    pub case_sensitive: bool,
}

impl Names {
    pub(crate) fn same(self, a: &str, b: &str) -> bool {
        a == b || (!self.case_sensitive && a.to_lowercase() == b.to_lowercase())
    }
}

/// The column list of a `CREATE TABLE`. `given` is `createTableColumnTypes`, parsed.
///
/// # Errors
/// [`ColumnError`], the option's own errors first.
pub fn create_list(
    dialect: &dyn Dialect,
    fields: &[Field],
    given: &[(String, ColumnType)],
    names: Names,
    rules: TypeRules,
) -> Result<String, ColumnError> {
    for (index, (name, _)) in given.iter().enumerate() {
        if given[..index]
            .iter()
            .any(|(other, _)| names.same(other, name))
        {
            return Err(ColumnError::Duplicate(name.clone()));
        }
    }
    let mut types = Vec::with_capacity(given.len());
    for (name, _) in given {
        if !fields.iter().any(|field| names.same(&field.name, name)) {
            return Err(ColumnError::Unknown(name.clone()));
        }
    }
    for (name, column_type) in given {
        let text = dialect
            .write_type(column_type, rules)
            .ok_or_else(|| ColumnError::NoType(name.clone()))?;
        types.push((name, text));
    }
    let mut list = Vec::with_capacity(fields.len());
    for field in fields {
        let text = match types.iter().find(|(name, _)| names.same(name, &field.name)) {
            Some((_, text)) => text.clone(),
            None => field
                .column_type
                .as_ref()
                .and_then(|column_type| dialect.write_type(column_type, rules))
                .ok_or_else(|| ColumnError::NoType(field.name.clone()))?,
        };
        let not_null = if field.nullable { "" } else { " NOT NULL" };
        list.push(format!("{} {text}{not_null}", dialect.quote(&field.name)));
    }
    Ok(list.join(", "))
}

/// The columns an insert names: the `DataFrame`'s, in its order, as the table spells them. The first
/// match wins, as in Spark. Without the table's columns, the `DataFrame`'s own names stand.
///
/// # Errors
/// [`ColumnError::NotInTable`].
pub fn insert_names(
    fields: &[Field],
    table: Option<&[String]>,
    names: Names,
) -> Result<Vec<String>, ColumnError> {
    fields
        .iter()
        .map(|field| match table {
            None => Ok(field.name.clone()),
            Some(columns) => columns
                .iter()
                .find(|column| names.same(column, &field.name))
                .cloned()
                .ok_or_else(|| ColumnError::NotInTable(field.name.clone())),
        })
        .collect()
}

#[cfg(test)]
#[path = "columns_tests.rs"]
mod tests;
