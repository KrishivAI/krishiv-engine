// SPDX-License-Identifier: Apache-2.0
//! Spark data types and their Spark renderings (`simpleString`, `catalogString`,
//! `sql`, `typeName`).

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::names::NameRule;

use crate::collation::Collation;
use crate::error::{self, Result};
use crate::nested::{ArrayType, MapType, StructField, StructType, UdtType};

/// A Spark SQL data type.
///
/// Covers void (the type of a bare `NULL`), boolean, integral, floating-point, string, binary, decimal, date,
/// timestamp, time, interval, geometry, geography and variant types and the nested array, map and struct types.
/// Char/varchar types are not represented yet; parsing them yields `KRISHIV_UNSUPPORTED_FEATURE`.
///
/// Build `Time`, `Geometry` and `Geography` with [`Self::time`],
/// [`Self::geometry`] and [`Self::geography`], which check Spark's bounds.
///
/// Equality follows Spark's `StringType.equals`, which ignores whether the
/// `UTF8_BINARY` collation was written: [`Self::String`] equals the
/// display-only marker `CollatedString(UTF8_BINARY)` (ADR 0043, update
/// 2026-11-07), also inside nested types, and `Hash` agrees.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum DataType {
    /// `VOID`: the type of an untyped `NULL`; every value is null.
    Null,
    /// `BOOLEAN`.
    Boolean,
    /// `TINYINT` (8-bit signed).
    Byte,
    /// `SMALLINT` (16-bit signed).
    Short,
    /// `INT` (32-bit signed).
    Integer,
    /// `BIGINT` (64-bit signed).
    Long,
    /// `FLOAT` (IEEE 754 binary32).
    Float,
    /// `DOUBLE` (IEEE 754 binary64).
    Double,
    /// `STRING`: binary-safe, may hold bytes that are not valid UTF-8.
    String,
    /// `STRING COLLATE x`: a string compared under collation `x` (ADR 0043).
    /// The values are the same UTF-8 text; the collation is part of the type.
    /// With `UTF8_BINARY` it is a display-only marker (ADR 0043, update
    /// 2026-11-07): Spark keeps a written `COLLATE UTF8_BINARY` in the schema
    /// line, and the type behaves as plain [`Self::String`] everywhere else
    /// (see [`Self::contains_collation`]).
    CollatedString(Collation),
    /// `BINARY`.
    Binary,
    /// `DECIMAL(p, s)`.
    Decimal(DecimalType),
    /// `DATE`: days since 1970-01-01.
    Date,
    /// `TIMESTAMP` (`TIMESTAMP_LTZ`): microseconds since the epoch, a UTC
    /// instant shown in the session time zone.
    Timestamp,
    /// `TIMESTAMP_NTZ`: microseconds since the epoch, no time zone.
    TimestampNtz,
    /// `TIMESTAMP_LTZ(p)`, `7 ≤ p ≤ 9` (Spark 4.3, behind
    /// `spark.sql.timestampNanosTypes.enabled`): nanoseconds since the epoch, a UTC instant
    /// shown in the session time zone. Lower precisions are [`Self::Timestamp`].
    TimestampNanos {
        /// Fractional digits of seconds, in `7..=9`.
        precision: u8,
    },
    /// `TIMESTAMP_NTZ(p)`, `7 ≤ p ≤ 9`: as [`Self::TimestampNanos`] without a time zone.
    TimestampNtzNanos {
        /// Fractional digits of seconds, in `7..=9`.
        precision: u8,
    },
    /// `TIME(p)`: nanoseconds since midnight, `0 ≤ p ≤ 6` fractional
    /// digits of seconds. The precision is part of the type only: as in
    /// Spark, a value may carry more digits than `p`.
    Time {
        /// Fractional digits of seconds, at most [`Self::TIME_MAX_PRECISION`].
        precision: u8,
    },
    /// `GEOMETRY(srid)`: a spatial value in a Cartesian reference system.
    Geometry {
        /// The spatial reference of every value, or [`Srid::Any`].
        srid: Srid,
    },
    /// `GEOGRAPHY(srid)`: a spatial value in a geographic reference system.
    Geography {
        /// The spatial reference of every value, or [`Srid::Any`].
        srid: Srid,
    },
    /// `INTERVAL YEAR`, `INTERVAL MONTH` or `INTERVAL YEAR TO MONTH`: a count
    /// of months. Build it with [`Self::year_month_interval`].
    YearMonthInterval {
        /// The leading field.
        start: YearMonthField,
        /// The trailing field; equal to `start` for a single-field type.
        end: YearMonthField,
    },
    /// `INTERVAL DAY`, `INTERVAL HOUR TO SECOND`, ...: a count of microseconds.
    /// Build it with [`Self::day_time_interval`].
    DayTimeInterval {
        /// The leading field.
        start: DayTimeField,
        /// The trailing field; equal to `start` for a single-field type.
        end: DayTimeField,
    },
    /// `INTERVAL`: Spark's `CalendarIntervalType`, months, days and
    /// microseconds, each counted on its own.
    CalendarInterval,
    /// `ARRAY<element>`.
    Array(Arc<ArrayType>),
    /// `MAP<key, value>`.
    Map(Arc<MapType>),
    /// `STRUCT<name: type, ...>`.
    Struct(StructType),
    /// `VARIANT`: a self-describing semi-structured value in the Parquet
    /// Variant v1 encoding (`crate::variant`), held unshredded in memory as
    /// a `(metadata, value)` byte pair. Not orderable and not hashable.
    Variant,
    /// A user-defined type (Spark's `UserDefinedType`): stored as its underlying SQL type, which is what the
    /// engine computes on; the type keeps the class names a client needs to rebuild the object.
    Udt(Arc<UdtType>),
}

impl PartialEq for DataType {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::CollatedString(a), Self::CollatedString(b)) => a == b,
            (Self::CollatedString(c), Self::String) | (Self::String, Self::CollatedString(c)) => {
                c.is_utf8_binary()
            }
            (Self::Decimal(a), Self::Decimal(b)) => a == b,
            (Self::Time { precision: a }, Self::Time { precision: b })
            | (Self::TimestampNanos { precision: a }, Self::TimestampNanos { precision: b })
            | (
                Self::TimestampNtzNanos { precision: a },
                Self::TimestampNtzNanos { precision: b },
            ) => a == b,
            (Self::Geometry { srid: a }, Self::Geometry { srid: b })
            | (Self::Geography { srid: a }, Self::Geography { srid: b }) => a == b,
            (
                Self::YearMonthInterval { start: a, end: b },
                Self::YearMonthInterval { start: c, end: d },
            ) => a == c && b == d,
            (
                Self::DayTimeInterval { start: a, end: b },
                Self::DayTimeInterval { start: c, end: d },
            ) => a == c && b == d,
            (Self::Array(a), Self::Array(b)) => a == b,
            (Self::Map(a), Self::Map(b)) => a == b,
            (Self::Struct(a), Self::Struct(b)) => a == b,
            (Self::Udt(a), Self::Udt(b)) => a == b,
            (a, b) => a.is_payload_free() && std::mem::discriminant(a) == std::mem::discriminant(b),
        }
    }
}

impl Eq for DataType {}

impl std::hash::Hash for DataType {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        // The marker hashes as `String`, which it equals.
        let this = match self {
            Self::CollatedString(c) if c.is_utf8_binary() => &Self::String,
            other => other,
        };
        std::mem::discriminant(this).hash(state);
        match this {
            Self::CollatedString(c) => c.hash(state),
            Self::Decimal(d) => d.hash(state),
            Self::Time { precision }
            | Self::TimestampNanos { precision }
            | Self::TimestampNtzNanos { precision } => precision.hash(state),
            Self::Geometry { srid } | Self::Geography { srid } => srid.hash(state),
            Self::YearMonthInterval { start, end } => {
                start.hash(state);
                end.hash(state);
            }
            Self::DayTimeInterval { start, end } => {
                start.hash(state);
                end.hash(state);
            }
            Self::Array(a) => a.hash(state),
            Self::Map(m) => m.hash(state),
            Self::Struct(st) => st.hash(state),
            Self::Udt(u) => u.hash(state),
            _ => {}
        }
    }
}

/// The type grammar of a Spark release line: what a type string or a type read from outside may
/// say. Spark 4.3 added `TIME(7..=9)` and `TIMESTAMP[_NTZ|_LTZ](p)`; the default is 4.3 (the default
/// profile).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TypeGrammar {
    /// Spark 4.2 and older: `TIME(0..=6)`, no timestamp precision.
    V4_2,
    /// Spark 4.3: `TIME(0..=9)`, `TIMESTAMP[_NTZ|_LTZ](6)` is the microsecond type and 7..=9 the
    /// nanosecond types, which the grammar refuses (`FEATURE_NOT_ENABLED` is the session's to raise).
    #[default]
    V4_3,
    /// Spark 4.3 with `spark.sql.timestampNanosTypes.enabled`: `TIMESTAMP[_NTZ|_LTZ](7..=9)` builds
    /// the nanosecond types.
    V4_3Nanos,
}

impl TypeGrammar {
    /// The grammar of a session whose profile is Spark 4.3 or later (`spark_4_3`) or older.
    #[must_use]
    pub const fn new(spark_4_3: bool) -> Self {
        if spark_4_3 { Self::V4_3 } else { Self::V4_2 }
    }

    /// `self` with the nanosecond timestamp types on (`spark.sql.timestampNanosTypes.enabled`);
    /// Spark 4.2 and older never have them.
    #[must_use]
    pub const fn with_nanos(self, enabled: bool) -> Self {
        match self {
            Self::V4_2 => Self::V4_2,
            Self::V4_3 | Self::V4_3Nanos => {
                if enabled {
                    Self::V4_3Nanos
                } else {
                    Self::V4_3
                }
            }
        }
    }

    /// Whether `TIMESTAMP[_NTZ|_LTZ](p)` is part of the grammar (Spark 4.3).
    #[must_use]
    pub const fn has_timestamp_precision(self) -> bool {
        !matches!(self, Self::V4_2)
    }

    /// Whether `TIMESTAMP[_NTZ|_LTZ](7..=9)` builds the nanosecond types.
    #[must_use]
    pub const fn nanos_types(self) -> bool {
        matches!(self, Self::V4_3Nanos)
    }

    /// The largest `TIME` precision the grammar takes.
    #[must_use]
    pub const fn max_time_precision(self) -> u8 {
        match self {
            Self::V4_2 => 6,
            Self::V4_3 | Self::V4_3Nanos => DataType::TIME_MAX_PRECISION,
        }
    }

    /// The release whose error texts this grammar's refusals use.
    #[must_use]
    pub const fn release(self) -> krishiv_common::error::SparkRelease {
        match self {
            Self::V4_2 => krishiv_common::error::SparkRelease::V4_2,
            Self::V4_3 | Self::V4_3Nanos => krishiv_common::error::SparkRelease::V4_3,
        }
    }
}

impl DataType {
    /// The types that carry no value besides their kind: equal to themselves by kind alone. The
    /// match is exhaustive, so a new variant must be placed here to compile.
    const fn is_payload_free(&self) -> bool {
        match self {
            Self::Null
            | Self::Boolean
            | Self::Byte
            | Self::Short
            | Self::Integer
            | Self::Long
            | Self::Float
            | Self::Double
            | Self::String
            | Self::Binary
            | Self::Date
            | Self::Timestamp
            | Self::TimestampNtz
            | Self::CalendarInterval
            | Self::Variant => true,
            Self::CollatedString(_)
            | Self::Decimal(_)
            | Self::Time { .. }
            | Self::TimestampNanos { .. }
            | Self::TimestampNtzNanos { .. }
            | Self::Geometry { .. }
            | Self::Geography { .. }
            | Self::YearMonthInterval { .. }
            | Self::DayTimeInterval { .. }
            | Self::Array(_)
            | Self::Map(_)
            | Self::Struct(_)
            | Self::Udt(_) => false,
        }
    }
}

/// A field of a year-month interval type (Spark's `YearMonthIntervalType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum YearMonthField {
    /// `YEAR`.
    Year,
    /// `MONTH`.
    Month,
}

impl YearMonthField {
    /// The field's name in a `simpleString`.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Year => "year",
            Self::Month => "month",
        }
    }
}

/// A field of a day-time interval type (Spark's `DayTimeIntervalType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DayTimeField {
    /// `DAY`.
    Day,
    /// `HOUR`.
    Hour,
    /// `MINUTE`.
    Minute,
    /// `SECOND`.
    Second,
}

impl DayTimeField {
    /// The field's name in a `simpleString`.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Hour => "hour",
            Self::Minute => "minute",
            Self::Second => "second",
        }
    }
}

/// `interval start` or `interval start to end`.
fn interval_string(start: &str, end: &str) -> String {
    if start == end {
        format!("interval {start}")
    } else {
        format!("interval {start} to {end}")
    }
}

/// The spatial reference of a geometry or geography type: one SRID for
/// every value, or `ANY` (each value carries its own).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Srid {
    /// Every value has this SRID.
    Fixed(i32),
    /// Values may have different SRIDs (Spark's `GEOMETRY(ANY)`).
    Any,
}

impl Srid {
    /// The integer Spark uses for [`Srid::Any`] where an SRID is an
    /// integer (Spark Connect types and Arrow field metadata).
    pub const MIXED: i32 = -1;

    /// The SRID as Spark Connect and Arrow metadata write it:
    /// [`Self::MIXED`] for `ANY`.
    pub const fn to_i32(self) -> i32 {
        match self {
            Self::Fixed(srid) => srid,
            Self::Any => Self::MIXED,
        }
    }

    /// The inverse of [`Self::to_i32`].
    pub const fn from_i32(srid: i32) -> Self {
        if srid == Self::MIXED {
            Self::Any
        } else {
            Self::Fixed(srid)
        }
    }

    /// The coordinate reference system Spark names a fixed SRID with in its JSON schemas and
    /// file metadata, if Spark supports the SRID: `SRID:0`, `OGC:CRS84` (4326), `EPSG:3857`
    /// and the rest of Spark's registry of 10,714 systems (`srs.rs`). `geographic` limits the
    /// answer to the 1,406 geographic ones.
    pub fn crs(srid: i32, geographic: bool) -> Option<&'static str> {
        crate::srs::name_of(srid, geographic)
    }
}

impl fmt::Display for Srid {
    /// `ANY` renders as Spark's `simpleString` does, in lower case.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fixed(srid) => write!(f, "{srid}"),
            Self::Any => f.write_str("any"),
        }
    }
}

impl DataType {
    /// The deepest nesting of array, map and struct types accepted from
    /// outside (a type string, Arrow, JSON, Spark Connect, a plan). Spark has
    /// no limit; this one keeps every recursive walk over a type, and the
    /// JSON form of a type, within bounds.
    pub const MAX_NESTING_DEPTH: usize = 32;

    /// Spark's default `spark.sql.debug.maxToStringFields`: a struct's
    /// `simpleString` lists at most this many fields.
    pub const MAX_TO_STRING_FIELDS: usize = 25;

    /// Spark's `TimeType.MAX_PRECISION`.
    pub const TIME_MAX_PRECISION: u8 = 9;
    /// Spark's default precision of `TIME` (`TimeType.DEFAULT_PRECISION`).
    pub const TIME_DEFAULT_PRECISION: u8 = 6;

    /// Spark's `YearMonthIntervalType()`, `INTERVAL YEAR TO MONTH`.
    pub const DEFAULT_YEAR_MONTH_INTERVAL: Self = Self::YearMonthInterval {
        start: YearMonthField::Year,
        end: YearMonthField::Month,
    };
    /// Spark's `DayTimeIntervalType()`, `INTERVAL DAY TO SECOND`.
    pub const DEFAULT_DAY_TIME_INTERVAL: Self = Self::DayTimeInterval {
        start: DayTimeField::Day,
        end: DayTimeField::Second,
    };

    /// `INTERVAL start [TO end]` of the year-month family.
    ///
    /// # Errors
    /// `INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION` when `end` comes
    /// before `start`.
    pub fn year_month_interval(start: YearMonthField, end: YearMonthField) -> Result<Self> {
        if end < start {
            return Err(error::interval_from_to(start.name(), end.name()));
        }
        Ok(Self::YearMonthInterval { start, end })
    }

    /// `INTERVAL start [TO end]` of the day-time family.
    ///
    /// # Errors
    /// `INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION` when `end` comes
    /// before `start`.
    pub fn day_time_interval(start: DayTimeField, end: DayTimeField) -> Result<Self> {
        if end < start {
            return Err(error::interval_from_to(start.name(), end.name()));
        }
        Ok(Self::DayTimeInterval { start, end })
    }

    /// Whether a string with a collation other than `UTF8_BINARY` occurs in
    /// this type, at any depth. The display-only `UTF8_BINARY` marker does not
    /// count: it behaves as plain `STRING`.
    #[must_use]
    pub fn contains_collation(&self) -> bool {
        match self {
            Self::CollatedString(c) => !c.is_utf8_binary(),
            Self::Array(a) => a.element_type().contains_collation(),
            Self::Map(m) => {
                m.key_type().contains_collation() || m.value_type().contains_collation()
            }
            Self::Struct(s) => s
                .fields()
                .iter()
                .any(|f| f.data_type().contains_collation()),
            Self::Udt(u) => u.sql_type().contains_collation(),
            _ => false,
        }
    }

    /// The largest `TIME` precision in this type (nested types included); `None` without one.
    #[must_use]
    pub fn max_time_precision(&self) -> Option<u8> {
        match self {
            Self::Time { precision } => Some(*precision),
            Self::Array(a) => a.element_type().max_time_precision(),
            Self::Map(m) => m
                .key_type()
                .max_time_precision()
                .max(m.value_type().max_time_precision()),
            Self::Struct(s) => s
                .fields()
                .iter()
                .filter_map(|f| f.data_type().max_time_precision())
                .max(),
            Self::Udt(u) => u.sql_type().max_time_precision(),
            _ => None,
        }
    }

    /// `self`, or `UNSUPPORTED_TIME_PRECISION` (worded as Spark 4.2 words it) when `grammar` is
    /// [`TypeGrammar::V4_2`] and the type holds a `TIME(7..=9)`, which only Spark 4.3 has. For a
    /// type read from outside (schema JSON, Spark Connect) under an older profile.
    ///
    /// # Errors
    /// As above.
    pub fn in_grammar(self, grammar: TypeGrammar) -> Result<Self> {
        match self.max_time_precision() {
            Some(p)
                if grammar == TypeGrammar::V4_2 && p > TypeGrammar::V4_2.max_time_precision() =>
            {
                Err(error::time_precision(&p.to_string()).in_release(grammar.release()))
            }
            _ => Ok(self),
        }
    }

    /// `self`, or `KRISHIV_UNSUPPORTED_FEATURE` if it holds a collated
    /// string. The analyzer does not take collated types yet (ADR 0043,
    /// unit 2a): a user-facing entry point that cannot honour a collation
    /// refuses it here, so no operator compares such a column as bytes.
    ///
    /// # Errors
    /// As above.
    pub fn refuse_collations(self) -> Result<Self> {
        if self.contains_collation() {
            return Err(error::unsupported(format!(
                "collated strings (\"{}\")",
                self.sql()
            )));
        }
        Ok(self)
    }

    /// `STRING COLLATE collation`. A written `UTF8_BINARY` stays a
    /// [`Self::CollatedString`] (the display-only marker, ADR 0043 update
    /// 2026-11-07); plain `STRING` is [`Self::String`].
    #[must_use]
    pub fn collated_string(collation: Collation) -> Self {
        Self::CollatedString(collation)
    }

    /// Whether this is a string type of either form, including the
    /// display-only `UTF8_BINARY` marker.
    #[must_use]
    pub fn is_string_type(&self) -> bool {
        matches!(self, Self::String | Self::CollatedString(_))
    }

    /// `self` with the display-only `UTF8_BINARY` marker replaced by plain [`Self::String`] at
    /// any depth: what type unification (set operations, `IN (subquery)`, `UNPIVOT`) works on.
    #[must_use]
    pub fn without_binary_marker(&self) -> Self {
        match self {
            Self::CollatedString(c) if c.is_utf8_binary() => Self::String,
            Self::Array(a) if a.element_type().any_type(&Self::is_binary_marker) => {
                Self::Array(Arc::new(ArrayType::new(
                    a.element_type().without_binary_marker(),
                    a.contains_null(),
                )))
            }
            Self::Map(m)
                if m.key_type().any_type(&Self::is_binary_marker)
                    || m.value_type().any_type(&Self::is_binary_marker) =>
            {
                Self::Map(Arc::new(MapType::new(
                    m.key_type().without_binary_marker(),
                    m.value_type().without_binary_marker(),
                    m.value_contains_null(),
                )))
            }
            Self::Struct(s)
                if s.fields()
                    .iter()
                    .any(|f| f.data_type().any_type(&Self::is_binary_marker)) =>
            {
                Self::Struct(StructType::new(s.fields().iter().map(|f| {
                    StructField::new(
                        f.name(),
                        f.data_type().without_binary_marker(),
                        f.nullable(),
                    )
                    .with_metadata(f.metadata().clone())
                })))
            }
            other => other.clone(),
        }
    }

    /// Whether this is the display-only `UTF8_BINARY` marker itself.
    #[must_use]
    pub fn is_binary_marker(&self) -> bool {
        matches!(self, Self::CollatedString(c) if c.is_utf8_binary())
    }

    /// The type of the collation key of a value of this type: every string leaf is `BINARY`,
    /// the shape is unchanged.
    #[must_use]
    pub fn collation_key_type(&self) -> Self {
        match self {
            Self::String | Self::CollatedString(_) => Self::Binary,
            Self::Array(a) => Self::Array(Arc::new(ArrayType::new(
                a.element_type().collation_key_type(),
                a.contains_null(),
            ))),
            Self::Map(m) => Self::Map(Arc::new(MapType::new(
                m.key_type().collation_key_type(),
                m.value_type().collation_key_type(),
                m.value_contains_null(),
            ))),
            Self::Struct(s) => Self::Struct(StructType::new(s.fields().iter().map(|f| {
                StructField::new(f.name(), f.data_type().collation_key_type(), f.nullable())
            }))),
            // A user-defined type is physically its storage type.
            Self::Udt(u) => u.sql_type().collation_key_type(),
            other => other.clone(),
        }
    }

    /// Whether this is a collated string that is more than the display-only
    /// `UTF8_BINARY` marker.
    #[must_use]
    pub fn is_collated_string(&self) -> bool {
        matches!(self, Self::CollatedString(c) if !c.is_utf8_binary())
    }

    /// `TIME(precision)`.
    ///
    /// # Errors
    /// `UNSUPPORTED_TIME_PRECISION` when `precision > 9` (Spark 4.3's `TimeType.MAX_PRECISION`;
    /// the front ends refuse 7..=9 under an older profile).
    pub fn time(precision: u32) -> Result<Self> {
        match u8::try_from(precision) {
            Ok(p) if p <= Self::TIME_MAX_PRECISION => Ok(Self::Time { precision: p }),
            _ => Err(error::time_precision(&precision.to_string())),
        }
    }

    /// `TIMESTAMP_LTZ(precision)`: [`Self::Timestamp`] up to 6, [`Self::TimestampNanos`] for 7-9.
    ///
    /// # Errors
    /// `UNSUPPORTED_TIME_PRECISION` when `precision > 9`.
    pub fn timestamp_ltz(precision: u32) -> Result<Self> {
        match precision {
            0..=6 => Ok(Self::Timestamp),
            7..=9 => Ok(Self::TimestampNanos {
                precision: u8::try_from(precision).unwrap_or(Self::TIME_MAX_PRECISION),
            }),
            _ => Err(error::time_precision(&precision.to_string())),
        }
    }

    /// `TIMESTAMP_NTZ(precision)`: [`Self::TimestampNtz`] up to 6, [`Self::TimestampNtzNanos`] for 7-9.
    ///
    /// # Errors
    /// `UNSUPPORTED_TIME_PRECISION` when `precision > 9`.
    pub fn timestamp_ntz(precision: u32) -> Result<Self> {
        match precision {
            0..=6 => Ok(Self::TimestampNtz),
            7..=9 => Ok(Self::TimestampNtzNanos {
                precision: u8::try_from(precision).unwrap_or(Self::TIME_MAX_PRECISION),
            }),
            _ => Err(error::time_precision(&precision.to_string())),
        }
    }

    /// `GEOMETRY(srid)`.
    ///
    /// # Errors
    /// `ST_INVALID_SRID_VALUE` for an SRID Spark does not support (see
    /// [`Srid::crs`]).
    pub fn geometry(srid: Srid) -> Result<Self> {
        check_srid(srid, false).map(|srid| Self::Geometry { srid })
    }

    /// `GEOGRAPHY(srid)`.
    ///
    /// # Errors
    /// `ST_INVALID_SRID_VALUE` for an SRID that is not a geographic system of the registry.
    pub fn geography(srid: Srid) -> Result<Self> {
        check_srid(srid, true).map(|srid| Self::Geography { srid })
    }

    /// Spark's `DataType.simpleString`, e.g. `int`, `decimal(10,2)`,
    /// `struct<a:int>` (at most [`Self::MAX_TO_STRING_FIELDS`] fields of a
    /// struct are listed).
    pub fn simple_string(&self) -> String {
        self.render(Render::Simple)
    }

    /// Spark's `DataType.catalogString`: [`Self::simple_string`] with every
    /// struct field listed.
    pub fn catalog_string(&self) -> String {
        self.render(Render::Catalog)
    }

    /// Spark's `DataType.sql`, e.g. `INT`, `DECIMAL(10,2)`,
    /// `STRUCT<a: INT NOT NULL COMMENT 'c'>`.
    pub fn sql(&self) -> String {
        self.sql_with(NameRule::Spark4)
    }

    /// A type as Spark's Scala `toString` prints it (`LongType`, `DecimalType(10,2)`,
    /// `StructType(StructField(a,LongType,true))`): the case objects' names and the case classes' fields, as the
    /// `org.apache.spark.sql.types` sources at v4.2.0 define them. A type Spark's Arrow reader has no form for
    /// prints as its SQL name.
    pub fn scala_string(&self) -> String {
        match self {
            Self::Null => "NullType".to_owned(),
            Self::Boolean => "BooleanType".to_owned(),
            Self::Byte => "ByteType".to_owned(),
            Self::Short => "ShortType".to_owned(),
            Self::Integer => "IntegerType".to_owned(),
            Self::Long => "LongType".to_owned(),
            Self::Float => "FloatType".to_owned(),
            Self::Double => "DoubleType".to_owned(),
            Self::String => "StringType".to_owned(),
            Self::CollatedString(c) if c.is_utf8_binary() => "StringType".to_owned(),
            Self::CollatedString(c) => format!("StringType({c})"),
            Self::Binary => "BinaryType".to_owned(),
            Self::Decimal(d) => format!("DecimalType({},{})", d.precision(), d.scale()),
            Self::Date => "DateType".to_owned(),
            Self::Timestamp => "TimestampType".to_owned(),
            Self::TimestampNtz => "TimestampNTZType".to_owned(),
            Self::CalendarInterval => "CalendarIntervalType".to_owned(),
            Self::Variant => "VariantType".to_owned(),
            Self::Array(a) => format!(
                "ArrayType({},{})",
                a.element_type().scala_string(),
                a.contains_null()
            ),
            Self::Map(m) => format!(
                "MapType({},{},{})",
                m.key_type().scala_string(),
                m.value_type().scala_string(),
                m.value_contains_null()
            ),
            Self::Struct(s) => {
                let fields: Vec<String> = s
                    .fields()
                    .iter()
                    .map(|f| {
                        format!(
                            "StructField({},{},{})",
                            f.name(),
                            f.data_type().scala_string(),
                            f.nullable()
                        )
                    })
                    .collect();
                format!("StructType({})", fields.join(","))
            }
            other => other.sql(),
        }
    }

    /// [`Self::sql`] with struct field names quoted by `names`: Spark 3.5 leaves `1a` bare,
    /// 4.x quotes it.
    pub fn sql_with(&self, names: NameRule) -> String {
        self.render(Render::Sql(names))
    }

    /// Spark's `DataType.typeName` (the name used in Spark's JSON schemas),
    /// e.g. `integer`, `long`, `decimal(10,2)`, `array`.
    pub fn type_name(&self) -> String {
        match self {
            Self::Byte => "byte".to_owned(),
            Self::Short => "short".to_owned(),
            Self::Integer => "integer".to_owned(),
            Self::Long => "long".to_owned(),
            Self::Decimal(_)
            | Self::CollatedString(_)
            | Self::Time { .. }
            | Self::TimestampNanos { .. }
            | Self::TimestampNtzNanos { .. }
            | Self::Geometry { .. }
            | Self::Geography { .. }
            | Self::YearMonthInterval { .. }
            | Self::DayTimeInterval { .. } => self.atomic_simple_string(),
            other => other.keyword().to_owned(),
        }
    }

    /// The `simpleString` of an atomic type.
    fn atomic_simple_string(&self) -> String {
        match self {
            Self::Decimal(d) => format!("decimal({},{})", d.precision, d.scale),
            Self::CollatedString(c) => format!("string collate {c}"),
            Self::Time { precision } => format!("time({precision})"),
            Self::TimestampNanos { precision } => format!("timestamp_ltz({precision})"),
            Self::TimestampNtzNanos { precision } => format!("timestamp_ntz({precision})"),
            Self::Geometry { srid } => format!("geometry({srid})"),
            Self::Geography { srid } => format!("geography({srid})"),
            Self::YearMonthInterval { start, end } => interval_string(start.name(), end.name()),
            Self::DayTimeInterval { start, end } => interval_string(start.name(), end.name()),
            other => other.keyword().to_owned(),
        }
    }

    fn render(&self, how: Render) -> String {
        let mut out = String::new();
        self.render_into(how, &mut out);
        out
    }

    fn render_into(&self, how: Render, out: &mut String) {
        let sql = matches!(how, Render::Sql(_));
        let (open, sep) = if sql { ("<", ", ") } else { ("<", ",") };
        match self {
            Self::Array(a) => {
                out.push_str(if sql { "ARRAY" } else { "array" });
                out.push_str(open);
                a.element_type().render_into(how, out);
                out.push('>');
            }
            Self::Map(m) => {
                out.push_str(if sql { "MAP" } else { "map" });
                out.push_str(open);
                m.key_type().render_into(how, out);
                out.push_str(sep);
                m.value_type().render_into(how, out);
                out.push('>');
            }
            Self::Struct(s) => {
                out.push_str(if sql { "STRUCT" } else { "struct" });
                out.push_str(open);
                let fields = s.fields();
                let shown = match how {
                    Render::Simple => fields.len().min(Self::MAX_TO_STRING_FIELDS),
                    _ => fields.len(),
                };
                for (i, f) in fields.iter().take(shown).enumerate() {
                    if i > 0 {
                        out.push_str(sep);
                    }
                    if let Render::Sql(names) = how {
                        out.push_str(&krishiv_common::names::quote_if_needed(f.name(), names));
                        out.push_str(": ");
                    } else {
                        out.push_str(f.name());
                        out.push(':');
                    }
                    f.data_type().render_into(how, out);
                    if sql {
                        if !f.nullable() {
                            out.push_str(" NOT NULL");
                        }
                        if let Some(c) = f.metadata().comment() {
                            out.push_str(" COMMENT '");
                            out.push_str(&c.replace('\'', "\\'"));
                            out.push('\'');
                        }
                    }
                }
                // Spark's `truncatedString`: the listed fields, a separator,
                // then how many are left out.
                if shown < fields.len() {
                    out.push_str(sep);
                    out.push_str(&format!("... {} more fields", fields.len() - shown));
                }
                out.push('>');
            }
            Self::CollatedString(c) => {
                out.push_str(if sql {
                    "STRING COLLATE "
                } else {
                    "string collate "
                });
                out.push_str(&c.to_string());
            }
            // Spark 4.2.0 (checked on a real run): `simpleString` is the type name, `catalogString` and `sql` are the
            // storage type's.
            Self::Udt(u) => match how {
                Render::Simple => out.push_str(&u.type_name()),
                Render::Catalog | Render::Sql(_) => u.sql_type().render_into(how, out),
            },
            atomic if sql => out.push_str(&atomic.atomic_simple_string().to_ascii_uppercase()),
            atomic => out.push_str(&atomic.atomic_simple_string()),
        }
    }

    /// The `simpleString` keyword of a non-parameterized type.
    fn keyword(&self) -> &'static str {
        match self {
            Self::Null => "void",
            Self::Boolean => "boolean",
            Self::Byte => "tinyint",
            Self::Short => "smallint",
            Self::Integer => "int",
            Self::Long => "bigint",
            Self::Float => "float",
            Self::Double => "double",
            Self::String | Self::CollatedString(_) => "string",
            Self::Binary => "binary",
            Self::Decimal(_) => "decimal",
            Self::Date => "date",
            Self::Timestamp | Self::TimestampNanos { .. } => "timestamp",
            Self::TimestampNtz | Self::TimestampNtzNanos { .. } => "timestamp_ntz",
            Self::Time { .. } => "time",
            Self::Geometry { .. } => "geometry",
            Self::Geography { .. } => "geography",
            Self::YearMonthInterval { .. }
            | Self::DayTimeInterval { .. }
            | Self::CalendarInterval => "interval",
            Self::Array(_) => "array",
            Self::Map(_) => "map",
            Self::Struct(_) => "struct",
            Self::Variant => "variant",
            Self::Udt(_) => "udt",
        }
    }
}

/// Which of Spark's renderings of a type.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Render {
    Simple,
    Catalog,
    Sql(NameRule),
}

fn check_srid(srid: Srid, geographic: bool) -> Result<Srid> {
    match srid {
        Srid::Fixed(s) if Srid::crs(s, geographic).is_none() => {
            Err(error::invalid_srid(&s.to_string()))
        }
        _ => Ok(srid),
    }
}

/// Formats as Spark's `simpleString`.
impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.simple_string())
    }
}

/// Parses a Spark DDL type string; see [`crate::parse_data_type`].
impl FromStr for DataType {
    type Err = KrishivError;

    fn from_str(s: &str) -> Result<Self> {
        crate::parse_data_type(s)
    }
}

/// How a decimal's unscaled value is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DecimalStorage {
    /// Precision ≤ 18: the unscaled value fits an `i64` (the fast path).
    I64,
    /// Precision 19..=38: the unscaled value needs an `i128`.
    I128,
}

/// Spark's `DecimalType(precision, scale)`, with Spark's bounds:
/// `0 ≤ scale ≤ precision ≤ 38`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DecimalType {
    precision: u8,
    scale: u8,
}

impl DecimalType {
    /// Spark's `DecimalType.MAX_PRECISION`.
    pub const MAX_PRECISION: u8 = 38;
    /// Spark's `DecimalType.MAX_SCALE`.
    pub const MAX_SCALE: u8 = 38;
    /// Spark's `Decimal.MAX_LONG_DIGITS`: the largest precision whose unscaled
    /// values always fit an `i64`.
    pub const MAX_LONG_DIGITS: u8 = 18;
    /// Spark's `DecimalType.USER_DEFAULT`, `decimal(10,0)`: the type of a bare
    /// `DECIMAL` in DDL.
    pub const USER_DEFAULT: Self = Self {
        precision: 10,
        scale: 0,
    };
    /// Spark's `DecimalType.SYSTEM_DEFAULT`, `decimal(38,18)`.
    pub const SYSTEM_DEFAULT: Self = Self {
        precision: 38,
        scale: 18,
    };

    /// Builds `decimal(precision, scale)`, failing as Spark's `DecimalType`
    /// constructor does.
    ///
    /// # Errors
    /// `DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION` when `precision > 38`; an
    /// error when `scale > precision` (checked first, as in Spark).
    pub fn try_new(precision: u32, scale: u32) -> Result<Self> {
        if scale > precision {
            return Err(error::scale_exceeds_precision(
                &precision.to_string(),
                &scale.to_string(),
            ));
        }
        match (u8::try_from(precision), u8::try_from(scale)) {
            (Ok(p), Ok(s)) if p <= Self::MAX_PRECISION => Ok(Self {
                precision: p,
                scale: s,
            }),
            _ => Err(error::precision_exceeds_max(&precision.to_string())),
        }
    }

    /// Total number of digits.
    pub const fn precision(self) -> u8 {
        self.precision
    }

    /// Digits after the decimal point.
    pub const fn scale(self) -> u8 {
        self.scale
    }

    /// The physical storage of the unscaled value: `i64` for precision ≤ 18.
    pub const fn storage(self) -> DecimalStorage {
        if self.precision <= Self::MAX_LONG_DIGITS {
            DecimalStorage::I64
        } else {
            DecimalStorage::I128
        }
    }
}

impl From<DecimalType> for DataType {
    fn from(d: DecimalType) -> Self {
        Self::Decimal(d)
    }
}
