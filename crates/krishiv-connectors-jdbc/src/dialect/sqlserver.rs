// SPDX-License-Identifier: Apache-2.0
//! Spark's `MsSqlServerDialect`.

use super::{ColumnType, Database, Dialect, Failure, TypeRules, common};

/// Spark's `MsSqlServerDialect`.
#[derive(Debug, Clone, Copy)]
pub struct SqlServer;

impl Dialect for SqlServer {
    fn database(&self) -> Database {
        Database::SqlServer
    }

    fn write_type(&self, column: &ColumnType, rules: TypeRules) -> Option<String> {
        let name = match column {
            ColumnType::Timestamp | ColumnType::TimestampNtz => "DATETIME",
            ColumnType::String => "NVARCHAR(MAX)",
            ColumnType::Boolean => "BIT",
            ColumnType::Binary => "VARBINARY(MAX)",
            ColumnType::Short if rules.legacy => return common::write_type(column, rules),
            ColumnType::Byte | ColumnType::Short => "SMALLINT",
            _ => return common::write_type(column, rules),
        };
        Some(name.to_owned())
    }

    /// "Invalid object name".
    fn is_not_found(&self, failure: Failure<'_>) -> bool {
        failure.number == Some(208)
    }

    /// Spark has none for SQL Server, and goes on without the comment.
    fn comment_text(&self, _table: &str, _comment: &str) -> Option<String> {
        None
    }

    fn marker(&self, number: usize) -> String {
        format!("@P{number}")
    }

    /// 2,100 for one call, of which `sp_executesql` takes two for the statement and its declarations.
    fn max_parameters(&self) -> usize {
        2098
    }

    /// The most rows one `VALUES` list takes.
    fn max_rows(&self) -> usize {
        1000
    }
}
