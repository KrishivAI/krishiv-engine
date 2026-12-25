// SPDX-License-Identifier: Apache-2.0
//! The column types of Spark's `JdbcUtils.getCommonJDBCType`, which a dialect falls back to.

use super::{ColumnType, TypeRules};
use crate::options::Release;

/// The type for a column its dialect does not name, or nothing when Spark has none. `BYTE` and `TEXT`
/// are Spark's own texts, though no database here has a type `BYTE`.
pub(super) fn write_type(column: &ColumnType, rules: TypeRules) -> Option<String> {
    Some(match column {
        ColumnType::Boolean => "BIT(1)".to_owned(),
        ColumnType::Byte => "BYTE".to_owned(),
        ColumnType::Short | ColumnType::Int => "INTEGER".to_owned(),
        ColumnType::Long => "BIGINT".to_owned(),
        ColumnType::Float => "REAL".to_owned(),
        ColumnType::Double => "DOUBLE PRECISION".to_owned(),
        ColumnType::Decimal(precision, scale) => format!("DECIMAL({precision},{scale})"),
        ColumnType::String => "TEXT".to_owned(),
        ColumnType::Char(length) => format!("CHAR({length})"),
        ColumnType::Varchar(length) => format!("VARCHAR({length})"),
        ColumnType::Binary => "BLOB".to_owned(),
        ColumnType::Date => "DATE".to_owned(),
        ColumnType::Timestamp | ColumnType::TimestampNtz => "TIMESTAMP".to_owned(),
        // Spark maps these from 4.3 on.
        ColumnType::Time(precision) if rules.release >= Release::V4_3 => {
            format!("TIME({precision})")
        }
        ColumnType::TimestampNanos(precision) if rules.release >= Release::V4_3 => {
            format!("TIMESTAMP({precision})")
        }
        ColumnType::Time(_) | ColumnType::TimestampNanos(_) | ColumnType::Array(_) => return None,
    })
}
