// SPDX-License-Identifier: Apache-2.0
//! Spark's `MySQLDialect`.

use super::{ColumnType, Database, Dialect, Failure, TypeRules, common};

/// Spark's `MySQLDialect`.
#[derive(Debug, Clone, Copy)]
pub struct MySql;

impl Dialect for MySql {
    fn database(&self) -> Database {
        Database::MySql
    }

    fn write_type(&self, column: &ColumnType, rules: TypeRules) -> Option<String> {
        let name = match column {
            // `REAL` is a double in MySQL.
            ColumnType::Float => "FLOAT",
            ColumnType::String => "LONGTEXT",
            ColumnType::Byte => "TINYINT",
            ColumnType::Short => "SMALLINT",
            ColumnType::TimestampNtz if !rules.legacy => "DATETIME",
            _ => return common::write_type(column, rules),
        };
        Some(name.to_owned())
    }

    /// `ER_NO_SUCH_TABLE`.
    fn is_not_found(&self, failure: Failure<'_>) -> bool {
        failure.number == Some(1146)
    }

    fn quote(&self, name: &str) -> String {
        format!("`{}`", name.replace('`', "``"))
    }

    fn comment_text(&self, table: &str, comment: &str) -> Option<String> {
        // Only the quote is doubled, as Spark's `MySQLDialect` does (`escapeSql`): MySQL reads a
        // backslash as an escape, and the stored comment is the one Spark stores.
        Some(format!(
            "ALTER TABLE {table}\nCOMMENT = '{}'",
            comment.replace('\'', "''")
        ))
    }

    fn marker(&self, _number: usize) -> String {
        "?".to_owned()
    }

    /// The protocol counts parameters in 16 bits.
    fn max_parameters(&self) -> usize {
        usize::from(u16::MAX)
    }
}
