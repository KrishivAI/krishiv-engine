// SPDX-License-Identifier: Apache-2.0
//! Spark's `OracleDialect`.

use super::{ColumnType, Database, Dialect, Failure, TypeRules, common};

/// Spark's `OracleDialect`.
#[derive(Debug, Clone, Copy)]
pub struct Oracle;

impl Dialect for Oracle {
    fn database(&self) -> Database {
        Database::Oracle
    }

    fn write_type(&self, column: &ColumnType, rules: TypeRules) -> Option<String> {
        let name = match column {
            ColumnType::Boolean => "NUMBER(1)",
            ColumnType::Byte => "NUMBER(3)",
            ColumnType::Short => "NUMBER(5)",
            ColumnType::Int => "NUMBER(10)",
            ColumnType::Long => "NUMBER(19)",
            // Spark's own choice: the server rounds to four decimals.
            ColumnType::Float | ColumnType::Double => "NUMBER(19, 4)",
            ColumnType::String => "VARCHAR2(255)",
            ColumnType::Varchar(length) => return Some(format!("VARCHAR2({length})")),
            ColumnType::Timestamp if !rules.legacy => "TIMESTAMP WITH LOCAL TIME ZONE",
            _ => return common::write_type(column, rules),
        };
        Some(name.to_owned())
    }

    fn truncate_text(&self, table: &str, cascade: Option<bool>) -> String {
        let cascade = if cascade == Some(true) {
            "\nCASCADE"
        } else {
            ""
        };
        format!("TRUNCATE TABLE {table}{cascade}")
    }

    /// Spark looks in the message, as the driver's error number is that of the outermost error.
    fn is_not_found(&self, failure: Failure<'_>) -> bool {
        ["ORA-00942", "ORA-39165"]
            .iter()
            .any(|code| failure.message.contains(code))
    }

    fn marker(&self, number: usize) -> String {
        format!(":{number}")
    }

    fn max_parameters(&self) -> usize {
        usize::from(u16::MAX)
    }

    /// Before release 23 a `VALUES` list takes one row.
    fn max_rows(&self) -> usize {
        1
    }
}
