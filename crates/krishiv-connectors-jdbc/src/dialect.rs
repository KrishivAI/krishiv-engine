// SPDX-License-Identifier: Apache-2.0
//! What differs between databases when Spark writes to them, as its `JdbcDialect` classes
//! (design 0.4 jdbc §6). Read from Spark 4.0.0 to 4.3.0.
//!
//! Table names are the caller's text, as in Spark. They go only through the extended protocol, which
//! takes one statement, and a line break follows each, so that a trailing `--` cannot swallow our text.

use std::fmt::Write as _;

use crate::options::Release;
use crate::sql::quote;

/// The type of a column that is written, as far as a database's type depends on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnType {
    /// `boolean`.
    Boolean,
    /// `tinyint`.
    Byte,
    /// `smallint`.
    Short,
    /// `int`.
    Int,
    /// `bigint`.
    Long,
    /// `float`.
    Float,
    /// `double`.
    Double,
    /// `decimal(precision, scale)`.
    Decimal(u8, i8),
    /// `string`.
    String,
    /// `char(n)`, which only `createTableColumnTypes` gives.
    Char(u32),
    /// `varchar(n)`, which only `createTableColumnTypes` gives.
    Varchar(u32),
    /// `binary`.
    Binary,
    /// `date`.
    Date,
    /// `timestamp`.
    Timestamp,
    /// `timestamp_ntz`.
    TimestampNtz,
    /// `time(precision)`.
    Time(u8),
    /// `timestamp_ltz(precision)` or `timestamp_ntz(precision)` with a precision of 7 to 9.
    TimestampNanos(u8),
    /// `array`.
    Array(Box<ColumnType>),
}

/// The settings a column's type depends on.
#[derive(Debug, Clone, Copy)]
pub struct TypeRules {
    /// The Spark release followed.
    pub release: Release,
    /// `spark.sql.legacy.postgres.datetimeMapping.enabled`.
    pub legacy_postgres_datetime: bool,
}

/// One database's SQL. The default methods are those of Spark's `JdbcDialect`.
pub trait Dialect: std::fmt::Debug + Sync {
    /// The type a new table gives a column, or nothing when Spark has none.
    fn write_type(&self, column: &ColumnType, rules: TypeRules) -> Option<String>;

    /// Whether `TRUNCATE` also empties the tables that refer to this one; nothing when unknown. Spark
    /// truncates instead of dropping only when it is known not to.
    fn truncate_cascades(&self) -> Option<bool>;

    /// The statement that empties a table. `cascade` is the `cascadeTruncate` option.
    fn truncate_text(&self, table: &str, cascade: Option<bool>) -> String;

    /// Whether an error of the existence probe means that there is no such table.
    fn is_not_found(&self, sqlstate: &str) -> bool;

    /// An identifier, quoted.
    fn quote(&self, name: &str) -> String {
        quote(name)
    }

    /// The probe that succeeds when the table exists.
    fn exists_text(&self, table: &str) -> String {
        format!("SELECT 1 FROM {table}\nWHERE 1=0")
    }

    /// The statement that drops a table.
    fn drop_text(&self, table: &str) -> String {
        format!("DROP TABLE {table}")
    }

    /// The statement that makes a table. `columns` is the finished list, `options` the
    /// `createTableOptions` text.
    fn create_text(&self, table: &str, columns: &str, options: &str) -> String {
        format!("CREATE TABLE {table}\n({columns}) {options}")
    }

    /// The statement that sets a table's comment.
    fn comment_text(&self, table: &str, comment: &str) -> String {
        format!(
            "COMMENT ON TABLE {table}\nIS '{}'",
            comment.replace('\'', "''")
        )
    }

    /// The insert of `rows` rows, with its parameters numbered row by row.
    fn insert_text(&self, table: &str, columns: &[String], rows: usize) -> String {
        let names: Vec<String> = columns.iter().map(|name| self.quote(name)).collect();
        let mut text = format!("INSERT INTO {table}\n({}) VALUES ", names.join(","));
        for row in 0..rows {
            text.push_str(if row == 0 { "(" } else { ",(" });
            for column in 0..columns.len() {
                let comma = if column == 0 { "" } else { "," };
                // Writing to a `String` does not fail.
                let _ = write!(text, "{comma}${}", row * columns.len() + column + 1);
            }
            text.push(')');
        }
        text
    }

    /// The most parameters one statement takes.
    fn max_parameters(&self) -> usize;

    /// How many rows one insert sends, at most `batch_size` and at least one.
    fn rows_per_insert(&self, batch_size: usize, columns: usize) -> usize {
        batch_size
            .min(self.max_parameters() / columns.max(1))
            .max(1)
    }
}

/// The dialect a `jdbc:` URL names, or nothing for a database that is not supported.
#[must_use]
pub fn of(url: &str) -> Option<&'static dyn Dialect> {
    let prefix = "jdbc:postgresql:";
    url.get(..prefix.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
        .then_some(&PostgreSql as &dyn Dialect)
}

/// Spark's `PostgresDialect`.
#[derive(Debug, Clone, Copy)]
pub struct PostgreSql;

impl Dialect for PostgreSql {
    fn write_type(&self, column: &ColumnType, rules: TypeRules) -> Option<String> {
        Some(match column {
            ColumnType::Boolean => "BOOLEAN".to_owned(),
            ColumnType::Byte | ColumnType::Short => "SMALLINT".to_owned(),
            ColumnType::Int => "INTEGER".to_owned(),
            ColumnType::Long => "BIGINT".to_owned(),
            ColumnType::Float => "FLOAT4".to_owned(),
            ColumnType::Double => "FLOAT8".to_owned(),
            ColumnType::Decimal(precision, scale) => format!("NUMERIC({precision},{scale})"),
            ColumnType::String => "TEXT".to_owned(),
            ColumnType::Char(length) => format!("CHAR({length})"),
            ColumnType::Varchar(length) => format!("VARCHAR({length})"),
            ColumnType::Binary => "BYTEA".to_owned(),
            ColumnType::Date => "DATE".to_owned(),
            ColumnType::Timestamp if !rules.legacy_postgres_datetime => {
                "TIMESTAMP WITH TIME ZONE".to_owned()
            }
            ColumnType::Timestamp | ColumnType::TimestampNtz => "TIMESTAMP".to_owned(),
            // Spark maps these from 4.3 on.
            ColumnType::Time(_) | ColumnType::TimestampNanos(_)
                if rules.release < Release::V4_3 =>
            {
                return None;
            }
            ColumnType::Time(precision) => format!("TIME({precision})"),
            ColumnType::TimestampNanos(precision) => format!("TIMESTAMP({precision})"),
            ColumnType::Array(element) => format!("{}[]", self.write_type(element, rules)?),
        })
    }

    fn truncate_cascades(&self) -> Option<bool> {
        Some(false)
    }

    /// `ONLY` keeps the tables that inherit from this one.
    fn truncate_text(&self, table: &str, cascade: Option<bool>) -> String {
        let cascade = if cascade == Some(true) {
            "\nCASCADE"
        } else {
            ""
        };
        format!("TRUNCATE TABLE ONLY {table}{cascade}")
    }

    /// An undefined table, schema or object.
    fn is_not_found(&self, sqlstate: &str) -> bool {
        matches!(sqlstate, "42P01" | "3F000" | "42704")
    }

    /// The protocol counts parameters in 16 bits.
    fn max_parameters(&self) -> usize {
        usize::from(u16::MAX)
    }
}

#[cfg(test)]
#[path = "dialect_tests.rs"]
mod tests;
