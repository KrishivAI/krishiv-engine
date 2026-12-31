// SPDX-License-Identifier: Apache-2.0
//! The partitions of a jdbc read: Spark's `JDBCRelation.columnPartition`, which cuts the range
//! between `lowerBound` and `upperBound` into one `WHERE` clause a partition.

use krishiv_kernels::datetime::TimeZoneRules;
use krishiv_kernels::text::{
    spark_date_to_string, spark_string_to_date, spark_string_to_timestamp,
    spark_string_to_timestamp_ntz, spark_timestamp_to_string,
};

use crate::decimal::Decimal;
use crate::java;
use crate::options::{PartitionColumn, Release};
use crate::sql::quote;

/// Spark's `spark.sql.debug.maxToStringFields`, for the schema an error prints.
const MAX_FIELDS: usize = 25;

/// What a column's Spark type means for partitioning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    /// Any numeric type.
    Numeric,
    /// `DATE`.
    Date,
    /// `TIMESTAMP`.
    Timestamp,
    /// `TIMESTAMP_NTZ`: a partition column from Spark 4.3 on.
    TimestampNtz,
    /// Every other type.
    Other,
}

/// A column of the table's resolved schema.
#[derive(Debug, Clone, Copy)]
pub struct Column<'a> {
    /// Its name in the database.
    pub name: &'a str,
    /// What its type means here.
    pub kind: ColumnKind,
    /// Its Spark type as an error prints it (`bigint`, `timestamp_ntz`).
    pub type_name: &'a str,
}

/// The session facts the clauses depend on.
#[derive(Debug, Clone, Copy)]
pub struct Session<'a> {
    /// The Spark release the session follows.
    pub release: Release,
    /// `spark.sql.caseSensitive`.
    pub case_sensitive: bool,
    /// The session time zone.
    pub zone: &'a dyn TimeZoneRules,
    /// Today in that zone, in days since the epoch: the date of a bound that is only a time.
    pub today: i32,
}

/// Why Spark refuses the partition options; the messages are Spark's.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PartitionError {
    /// `partitionColumn` names no column of the table.
    #[error("User-defined partition column {column} not found in the JDBC relation: {schema}.")]
    ColumnNotFound {
        /// The option as written.
        column: String,
        /// The table's schema.
        schema: String,
    },
    /// The column is not a number, a date or a timestamp.
    #[error("Partition column type should be numeric, date, or timestamp, but {0} found.")]
    ColumnType(String),
    /// A bound of a numeric column is not a `long`.
    #[error("For input string: \"{0}\"")]
    Number(String),
    /// A bound of a date or timestamp column does not parse.
    #[error("Cannot parse the bound value {value} as {type_name}")]
    Bound {
        /// The option as written.
        value: String,
        /// The column's Spark type.
        type_name: String,
    },
    /// `lowerBound` is above `upperBound`.
    #[error(
        "requirement failed: Operation not allowed: the lower bound of partitioning column is \
         larger than the upper bound. Lower bound: {lower}; Upper bound: {upper}"
    )]
    Reversed {
        /// The lower bound as a number (days or microseconds for a date or timestamp).
        lower: i64,
        /// The upper bound, likewise.
        upper: i64,
    },
    /// The stride came to zero or left the `long` range, where Spark fails on the arithmetic.
    #[error("the partition stride between {lower} and {upper} cannot be computed")]
    Stride {
        /// The lower bound as a number.
        lower: i64,
        /// The upper bound, likewise.
        upper: i64,
    },
}

/// The partitions of one read. Clauses are built one at a time, so a large `numPartitions` costs
/// no memory here.
#[derive(Debug, Clone)]
pub struct Partitions {
    split: Option<Split>,
}

#[derive(Debug, Clone)]
struct Split {
    /// The quoted column.
    column: String,
    kind: ColumnKind,
    start: i64,
    stride: i64,
    count: i32,
}

/// Spark's partitions for `column` (`None`: no `partitionColumn`) over the table's `columns`.
///
/// # Errors
/// What Spark raises for the column, its bounds and their order.
pub fn partitions(
    column: Option<&PartitionColumn>,
    num_partitions: Option<i32>,
    columns: &[Column<'_>],
    session: &Session<'_>,
) -> Result<Partitions, PartitionError> {
    let whole = Ok(Partitions::whole());
    // `Options` refuses a partition column without `numPartitions`.
    let (Some(wanted), Some(count)) = (column, num_partitions) else {
        return whole;
    };
    let found = find(&wanted.name, columns, session)?;
    let lower = bound(&wanted.lower, found, session)?;
    let upper = bound(&wanted.upper, found, session)?;
    if count <= 1 || lower == upper {
        return whole;
    }
    if lower > upper {
        return Err(PartitionError::Reversed { lower, upper });
    }
    // Java's `long` subtraction: a range above `Long.MaxValue` comes out negative.
    let range = upper.wrapping_sub(lower);
    let count = match i32::try_from(range) {
        Ok(range) if (0..count).contains(&range) => range,
        _ => count,
    };
    let (start, stride) =
        stride(lower, upper, count).ok_or(PartitionError::Stride { lower, upper })?;
    Ok(Partitions {
        split: Some(Split {
            column: quote(found.name),
            kind: found.kind,
            start,
            stride,
            count,
        }),
    })
}

/// The first partition's upper bound less one stride, and the stride.
fn stride(lower: i64, upper: i64, count: i32) -> Option<(i64, i64)> {
    let parts = Decimal::integer(i64::from(count));
    let part = |bound| Decimal::integer(bound).div(parts)?.half_even(18);
    let precise = part(upper)?.sub(part(lower)?)?;
    let stride = precise.truncate().filter(|stride| *stride != 0)?;
    let whole = Decimal::integer(stride);
    // The strides the last partition falls short of the upper bound by; half go to the first.
    let lost = precise.sub(whole)?.mul(parts)?.div(whole)?;
    let offset = lost.div(Decimal::integer(2))?.mul(whole)?.half_up()?;
    Some((lower.wrapping_add(offset), stride))
}

fn find<'c, 'a>(
    name: &str,
    columns: &'c [Column<'a>],
    session: &Session<'_>,
) -> Result<&'c Column<'a>, PartitionError> {
    let same = |a: &str| {
        if session.case_sensitive {
            a == name
        } else {
            equals_ignore_case(a, name)
        }
    };
    let found = columns
        .iter()
        .find(|column| same(column.name) || same(&quote(column.name)))
        .ok_or_else(|| PartitionError::ColumnNotFound {
            column: name.to_owned(),
            schema: schema_string(columns),
        })?;
    let usable = match found.kind {
        ColumnKind::Numeric | ColumnKind::Date | ColumnKind::Timestamp => true,
        ColumnKind::TimestampNtz => session.release >= Release::V4_3,
        ColumnKind::Other => false,
    };
    if usable {
        Ok(found)
    } else {
        Err(PartitionError::ColumnType(found.type_name.to_owned()))
    }
}

/// `String.equalsIgnoreCase`: characters match as they are, upper-cased or lower-cased.
fn equals_ignore_case(a: &str, b: &str) -> bool {
    let fold = |c: char| {
        let mut upper = c.to_uppercase();
        let upper = match (upper.next(), upper.next()) {
            (Some(one), None) => one,
            _ => c,
        };
        upper.to_lowercase().next().unwrap_or(upper)
    };
    a.chars().map(fold).eq(b.chars().map(fold))
}

/// `StructType.simpleString`, cut as Spark cuts a wide one.
fn schema_string(columns: &[Column<'_>]) -> String {
    let shown = if columns.len() > MAX_FIELDS {
        MAX_FIELDS - 1
    } else {
        columns.len()
    };
    let mut fields: Vec<String> = columns
        .iter()
        .take(shown)
        .map(|c| format!("{}: {}", c.name, c.type_name))
        .collect();
    if shown < columns.len() {
        fields.push(format!("... {} more fields", columns.len() - shown));
    }
    format!("struct<{}>", fields.join(","))
}

/// A bound as the number the stride is taken over.
fn bound(value: &str, column: &Column<'_>, session: &Session<'_>) -> Result<i64, PartitionError> {
    let parsed = match column.kind {
        ColumnKind::Date => spark_string_to_date(value).map(i64::from),
        ColumnKind::Timestamp => spark_string_to_timestamp(value, session.zone, session.today)
            .ok()
            .flatten(),
        ColumnKind::TimestampNtz => spark_string_to_timestamp_ntz(value),
        ColumnKind::Numeric | ColumnKind::Other => {
            return java::long(value).ok_or_else(|| PartitionError::Number(value.to_owned()));
        }
    };
    parsed.ok_or_else(|| PartitionError::Bound {
        value: value.to_owned(),
        type_name: column.type_name.to_owned(),
    })
}

impl Partitions {
    /// The whole table as one partition: a read without a `partitionColumn`.
    #[must_use]
    pub fn whole() -> Self {
        Self { split: None }
    }

    /// How many partitions the read has: at least one.
    #[must_use]
    pub fn count(&self) -> i32 {
        self.split.as_ref().map_or(1, |split| split.count)
    }

    /// The `WHERE` clause of partition `index` (from 0); `None` reads the whole table. `zone` is
    /// the zone [`partitions`] was given.
    #[must_use]
    pub fn clause(&self, index: i32, zone: &dyn TimeZoneRules) -> Option<String> {
        let split = self.split.as_ref()?;
        // Java's `long` addition, repeated `index` times.
        let low = split
            .start
            .wrapping_add(split.stride.wrapping_mul(i64::from(index)));
        let literal = |value: i64| match split.kind {
            ColumnKind::Date => {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "Spark's `value.toInt`; between two parsed dates, so inside `i32`"
                )]
                let days = value as i32;
                format!("'{}'", spark_date_to_string(days))
            }
            ColumnKind::Timestamp => {
                format!("'{}'", spark_timestamp_to_string(value, Some(zone)))
            }
            ColumnKind::TimestampNtz => format!("'{}'", spark_timestamp_to_string(value, None)),
            ColumnKind::Numeric | ColumnKind::Other => value.to_string(),
        };
        let column = &split.column;
        let from = (index != 0).then(|| format!("{column} >= {}", literal(low)));
        let to = (index != split.count - 1)
            .then(|| format!("{column} < {}", literal(low.wrapping_add(split.stride))));
        match (from, to) {
            (Some(from), Some(to)) => Some(format!("{from} AND {to}")),
            (Some(from), None) => Some(from),
            (None, Some(to)) => Some(format!("{to} or {column} is null")),
            (None, None) => None,
        }
    }
}

#[cfg(test)]
#[path = "partition_tests.rs"]
mod tests;
