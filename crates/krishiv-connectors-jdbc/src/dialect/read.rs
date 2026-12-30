// SPDX-License-Identifier: Apache-2.0
//! The type Spark reads a column as: `JdbcUtils.getCatalystType` and the `getCatalystType` of the
//! MySQL, SQL Server and Oracle dialects, on what the database's JDBC driver says about the column.
//! The same in Spark 4.0 to 4.3 except for `TIME`. The preview option `preferTimestampNanos` of 4.3
//! is not here. PostgreSQL's columns are resolved by `crate::types` instead.

use super::{ColumnType, Database};
use crate::options::Release;

/// The numbers of `java.sql.Types`, and those the drivers add.
pub mod sql_type {
    #![expect(missing_docs, reason = "each is the name of the type it numbers")]

    pub const LONGNVARCHAR: i32 = -16;
    pub const NCHAR: i32 = -15;
    pub const NVARCHAR: i32 = -9;
    pub const ROWID: i32 = -8;
    pub const BIT: i32 = -7;
    pub const TINYINT: i32 = -6;
    pub const BIGINT: i32 = -5;
    pub const LONGVARBINARY: i32 = -4;
    pub const VARBINARY: i32 = -3;
    pub const BINARY: i32 = -2;
    pub const LONGVARCHAR: i32 = -1;
    pub const NULL: i32 = 0;
    pub const CHAR: i32 = 1;
    pub const NUMERIC: i32 = 2;
    pub const DECIMAL: i32 = 3;
    pub const INTEGER: i32 = 4;
    pub const SMALLINT: i32 = 5;
    pub const FLOAT: i32 = 6;
    pub const REAL: i32 = 7;
    pub const DOUBLE: i32 = 8;
    pub const VARCHAR: i32 = 12;
    pub const BOOLEAN: i32 = 16;
    pub const DATE: i32 = 91;
    pub const TIME: i32 = 92;
    pub const TIMESTAMP: i32 = 93;
    pub const STRUCT: i32 = 2002;
    pub const BLOB: i32 = 2004;
    pub const CLOB: i32 = 2005;
    pub const REF: i32 = 2006;
    pub const SQLXML: i32 = 2009;
    pub const NCLOB: i32 = 2011;
    /// SQL Server.
    pub const GEOMETRY: i32 = -157;
    /// SQL Server.
    pub const GEOGRAPHY: i32 = -158;
    /// Oracle.
    pub const BINARY_FLOAT: i32 = 100;
    /// Oracle.
    pub const BINARY_DOUBLE: i32 = 101;
    /// Oracle.
    pub const TIMESTAMP_TZ: i32 = -101;
    /// Oracle.
    pub const TIMESTAMP_LTZ: i32 = -102;
    /// Oracle.
    pub const INTERVAL_YM: i32 = -103;
    /// Oracle.
    pub const INTERVAL_DS: i32 = -104;
}

/// What a JDBC driver's `ResultSetMetaData` says about one column.
#[derive(Debug, Clone, Copy)]
pub struct Reported<'a> {
    /// `getColumnType`, one of [`sql_type`].
    pub sql_type: i32,
    /// `getColumnTypeName`.
    pub type_name: &'a str,
    /// `getPrecision`.
    pub precision: i32,
    /// `getScale`.
    pub scale: i32,
    /// `isSigned`.
    pub signed: bool,
}

/// The settings a column's type depends on.
#[derive(Debug, Clone, Copy)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each is one independent Spark setting"
)]
pub struct ReadRules {
    /// The Spark release followed.
    pub release: Release,
    /// The `preferTimestampNTZ` option.
    pub ntz: bool,
    /// `spark.sql.legacy.mysql.timestampNTZMapping.enabled` or
    /// `spark.sql.legacy.mssqlserver.numericMapping.enabled`.
    pub legacy: bool,
    /// `spark.sql.legacy.mysql.bitArrayMapping.enabled`.
    pub legacy_bits: bool,
    /// `spark.sql.legacy.mssqlserver.datetimeoffsetMapping.enabled`.
    pub legacy_offset: bool,
    /// From 4.3: `spark.sql.timeType.enabled` without `spark.sql.legacy.jdbc.timeMapping.enabled`.
    pub time_type: bool,
    /// `spark.sql.legacy.charVarcharAsString`.
    pub char_as_string: bool,
    /// `spark.sql.legacy.decimal.retainFractionDigitsOnTruncate`.
    pub keep_fraction: bool,
}

/// The type a column reads as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadType {
    /// One that can also be written.
    Column(ColumnType),
    /// `interval year to month`.
    YearMonthInterval,
    /// `interval day to second`.
    DayTimeInterval,
    /// `void`.
    Null,
}

const MAX_PRECISION: i32 = 38;
/// The precision of a `TIME` whose scale the driver does not say, and the largest one.
const TIME_PRECISION: (u8, i32) = (6, 9);

/// The type the column reads as, or nothing where Spark raises `UNRECOGNIZED_SQL_TYPE`.
#[must_use]
pub fn read_type(database: Database, column: Reported<'_>, rules: ReadRules) -> Option<ReadType> {
    let own = match database {
        Database::PostgreSql => None,
        Database::MySql => mysql(column, rules),
        Database::SqlServer => sql_server(column, rules),
        Database::Oracle => oracle(column),
    };
    own.or_else(|| common(column, rules))
}

fn mysql(column: Reported<'_>, rules: ReadRules) -> Option<ReadType> {
    let named = |name: &str| column.type_name.eq_ignore_ascii_case(name);
    let signed = |yes, no| if column.signed { yes } else { no };
    let bits = match column.sql_type {
        // The MariaDB driver, then MySQL's own.
        sql_type::VARBINARY => named("BIT") && column.precision != 1,
        sql_type::BIT => column.precision > 1,
        _ => false,
    };
    Some(ReadType::Column(match column.sql_type {
        _ if bits && rules.legacy_bits => ColumnType::Long,
        _ if bits => ColumnType::Binary,
        sql_type::VARCHAR if named("TINYTEXT") => ColumnType::String,
        sql_type::VARCHAR | sql_type::CHAR if named("JSON") => ColumnType::String,
        sql_type::TINYINT => signed(ColumnType::Byte, ColumnType::Short),
        sql_type::SMALLINT => signed(ColumnType::Short, ColumnType::Int),
        sql_type::INTEGER if named("MEDIUMINT UNSIGNED") => ColumnType::Int,
        sql_type::REAL | sql_type::FLOAT => signed(ColumnType::Float, ColumnType::Double),
        sql_type::TIMESTAMP if named("DATETIME") => timestamp(rules),
        sql_type::TIMESTAMP if !rules.legacy => ColumnType::Timestamp,
        _ => return None,
    }))
}

fn sql_server(column: Reported<'_>, rules: ReadRules) -> Option<ReadType> {
    Some(ReadType::Column(match column.sql_type {
        // Spark compares the case here.
        _ if column.type_name.contains("datetimeoffset") => {
            if rules.legacy_offset {
                ColumnType::String
            } else {
                ColumnType::Timestamp
            }
        }
        // `tinyint` has no sign here, and goes to 255.
        sql_type::SMALLINT | sql_type::TINYINT if !rules.legacy => ColumnType::Short,
        sql_type::REAL if !rules.legacy => ColumnType::Float,
        sql_type::GEOMETRY | sql_type::GEOGRAPHY => ColumnType::Binary,
        _ => return None,
    }))
}

fn oracle(column: Reported<'_>) -> Option<ReadType> {
    Some(ReadType::Column(match column.sql_type {
        // `NUMBER` without a precision, and `FLOAT`, whose scale is -127.
        sql_type::NUMERIC if column.precision == 0 || column.scale == -127 => {
            ColumnType::Decimal(38, 10)
        }
        sql_type::TIMESTAMP_TZ | sql_type::TIMESTAMP_LTZ => ColumnType::Timestamp,
        sql_type::BINARY_FLOAT => ColumnType::Float,
        sql_type::BINARY_DOUBLE => ColumnType::Double,
        sql_type::INTERVAL_YM => return Some(ReadType::YearMonthInterval),
        sql_type::INTERVAL_DS => return Some(ReadType::DayTimeInterval),
        _ => return None,
    }))
}

fn common(column: Reported<'_>, rules: ReadRules) -> Option<ReadType> {
    let length = u32::try_from(column.precision).unwrap_or(0);
    Some(ReadType::Column(match column.sql_type {
        sql_type::BIGINT if column.signed => ColumnType::Long,
        sql_type::BIGINT => ColumnType::Decimal(20, 0),
        sql_type::BIT | sql_type::BOOLEAN => ColumnType::Boolean,
        sql_type::BINARY | sql_type::VARBINARY | sql_type::LONGVARBINARY | sql_type::BLOB => {
            ColumnType::Binary
        }
        sql_type::CHAR if !rules.char_as_string => ColumnType::Char(length),
        sql_type::VARCHAR if !rules.char_as_string => ColumnType::Varchar(length),
        sql_type::CHAR
        | sql_type::VARCHAR
        | sql_type::LONGVARCHAR
        | sql_type::NCHAR
        | sql_type::NVARCHAR
        | sql_type::LONGNVARCHAR
        | sql_type::CLOB
        | sql_type::NCLOB
        | sql_type::REF
        | sql_type::ROWID
        | sql_type::SQLXML
        | sql_type::STRUCT => ColumnType::String,
        sql_type::DATE => ColumnType::Date,
        sql_type::DECIMAL | sql_type::NUMERIC => {
            decimal(column.precision, column.scale, rules.keep_fraction)
        }
        // Spark's own choice: a `REAL` its dialect does not name is a double, a `FLOAT` is not.
        sql_type::DOUBLE | sql_type::REAL => ColumnType::Double,
        sql_type::FLOAT => ColumnType::Float,
        sql_type::INTEGER if !column.signed => ColumnType::Long,
        sql_type::INTEGER | sql_type::SMALLINT | sql_type::TINYINT => ColumnType::Int,
        sql_type::TIME if rules.time_type && rules.release >= Release::V4_3 => {
            let (default, max) = TIME_PRECISION;
            let precision = u8::try_from(column.scale).ok();
            ColumnType::Time(
                precision
                    .filter(|&digits| i32::from(digits) <= max)
                    .unwrap_or(default),
            )
        }
        sql_type::TIME | sql_type::TIMESTAMP => timestamp(rules),
        sql_type::NULL => return Some(ReadType::Null),
        _ => return None,
    }))
}

fn timestamp(rules: ReadRules) -> ColumnType {
    if rules.ntz {
        ColumnType::TimestampNtz
    } else {
        ColumnType::Timestamp
    }
}

/// The decimal of a column with this precision and scale, cut to what Spark holds.
fn decimal(precision: i32, scale: i32, keep_fraction: bool) -> ColumnType {
    let (precision, scale) = if precision == 0 && scale == 0 {
        (MAX_PRECISION, 18)
    } else if scale < 0 {
        (precision.saturating_sub(scale), 0)
    } else {
        let precision = precision.max(scale);
        let lost = if keep_fraction {
            0
        } else {
            precision.saturating_sub(MAX_PRECISION).max(0)
        };
        (precision, scale.saturating_sub(lost).max(0))
    };
    let bounded = |digits: i32| digits.clamp(0, MAX_PRECISION);
    ColumnType::Decimal(
        u8::try_from(bounded(precision)).unwrap_or(38),
        i8::try_from(bounded(scale)).unwrap_or(38),
    )
}

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;
