// SPDX-License-Identifier: Apache-2.0
//! Column default values (format v3) as Spark shows and reads them, checked against Spark 4.1.0 +
//! Iceberg 1.12.0 (`tests/fixtures/iceberg-1.12.0/defaults`).
//!
//! A field's `initial-default` is what a file without the column reads as (Spark's
//! `EXISTS_DEFAULT` metadata), its `write-default` what an `INSERT` that omits the column stores
//! (`CURRENT_DEFAULT`). Spark's metadata holds them as SQL text ([`spark_metadata`]); a scan's
//! Arrow schema holds the first as [`krishiv_io::INITIAL_DEFAULT_KEY`] ([`scan_metadata`]).

use crate::plan::snapshot::civil;
use iceberg::spec::{Literal, NestedField, PrimitiveLiteral, PrimitiveType, Type};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_io::ScalarValue;
use krishiv_kernels::text::{java_decimal_string, java_double_string, java_float_string32};
use std::fmt::Write as _;

/// Spark's metadata key of the value rows written before the column read as.
const EXISTS_DEFAULT: &str = "EXISTS_DEFAULT";
/// Spark's metadata key of the value an `INSERT` without the column stores.
const CURRENT_DEFAULT: &str = "CURRENT_DEFAULT";

/// Adds `f`'s defaults to its Spark metadata, as Spark's SQL text. A `timestamptz` is written in
/// UTC (Spark uses the session's time zone).
///
/// # Errors
/// As [`scalar`].
pub(super) fn spark_metadata(
    f: &NestedField,
    metadata: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<(), KrishivError> {
    for (key, default) in [
        (CURRENT_DEFAULT, &f.write_default),
        (EXISTS_DEFAULT, &f.initial_default),
    ] {
        if let Some(d) = default {
            let text = sql_text(&scalar(f, d)?, "").ok_or_else(|| refused(f))?;
            metadata.insert(key.to_owned(), text.into());
        }
    }
    Ok(())
}

/// Adds `f`'s initial default to the metadata of its field in a scan's Arrow schema.
///
/// # Errors
/// As [`scalar`].
pub(super) fn scan_metadata(
    f: &NestedField,
    metadata: &mut arrow_schema::Metadata,
) -> Result<(), KrishivError> {
    if let Some(d) = &f.initial_default {
        let text = krishiv_io::default_text(&scalar(f, d)?).ok_or_else(|| refused(f))?;
        metadata.insert(krishiv_io::INITIAL_DEFAULT_KEY.to_owned(), text);
    }
    Ok(())
}

/// Adds the write default of the column `f` to the metadata of its field in a scan's Arrow schema,
/// where an `INSERT` that omits the column finds it. The text is evaluated in the session's time
/// zone, so a `timestamptz` names its own.
///
/// # Errors
/// As [`scalar`].
pub(super) fn write_metadata(
    f: &NestedField,
    metadata: &mut arrow_schema::Metadata,
) -> Result<(), KrishivError> {
    if let Some(d) = &f.write_default {
        let text = sql_text(&scalar(f, d)?, "+00:00").ok_or_else(|| refused(f))?;
        metadata.insert(CURRENT_DEFAULT.to_owned(), text);
    }
    Ok(())
}

/// The refusal of a default of `f` that Spark's types cannot hold.
fn refused(f: &NestedField) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!(
            "the Iceberg default value of the column {} of type {}",
            f.name, f.field_type
        ),
    }
    .into()
}

/// The default `value` of `f` as a value of its Spark type.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a default that is not a primitive value of the field's type.
fn scalar(f: &NestedField, value: &Literal) -> Result<ScalarValue, KrishivError> {
    use PrimitiveLiteral as L;
    use PrimitiveType as P;
    use ScalarValue as S;
    let (Type::Primitive(ty), Literal::Primitive(v)) = (f.field_type.as_ref(), value) else {
        return Err(refused(f));
    };
    Ok(match (ty, v) {
        (P::Boolean, L::Boolean(v)) => S::Boolean(*v),
        (P::Int, L::Int(v)) => S::Int32(*v),
        (P::Long, L::Long(v)) => S::Int64(*v),
        (P::Float, L::Float(v)) => S::Float32(v.0),
        (P::Double, L::Double(v)) => S::Float64(v.0),
        (P::Decimal { precision, scale }, L::Int128(v)) => S::Decimal128 {
            unscaled: *v,
            precision: u8::try_from(*precision).map_err(|_| refused(f))?,
            scale: i8::try_from(*scale).map_err(|_| refused(f))?,
        },
        (P::Date, L::Int(v)) => S::Date32(*v),
        (P::Timestamp, L::Long(v)) => S::TimestampNtzMicros(*v),
        (P::Timestamptz, L::Long(v)) => S::TimestampMicros(*v),
        (P::String, L::String(v)) => S::Utf8(v.clone()),
        (P::Uuid, L::UInt128(v)) => S::Utf8(uuid_text(*v)),
        (P::Fixed(_) | P::Binary, L::Binary(v)) => S::Binary(v.clone()),
        _ => return Err(refused(f)),
    })
}

/// The 36-character form of a UUID, lowercase as Java's `UUID.toString`.
fn uuid_text(v: u128) -> String {
    let hex = format!("{v:032x}");
    [
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..],
    ]
    .join("-")
}

/// `value` as Spark's `Literal.sql` writes it, with `zone` after a `TIMESTAMP`'s text; `None` for
/// a value no Iceberg type holds.
fn sql_text(value: &ScalarValue, zone: &str) -> Option<String> {
    use ScalarValue as S;
    Some(match value {
        S::Boolean(v) => v.to_string(),
        S::Int32(v) => v.to_string(),
        S::Int64(v) => format!("{v}L"),
        S::Float32(v) => format!("CAST('{}' AS FLOAT)", java_float_string32(*v)),
        S::Float64(v) if v.is_finite() => format!("{}D", java_double_string(*v)),
        S::Float64(v) => format!("CAST('{}' AS DOUBLE)", java_double_string(*v)),
        S::Decimal128 {
            unscaled, scale, ..
        } => format!("{}BD", java_decimal_string(*unscaled, *scale)),
        S::Utf8(v) => format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'")),
        S::Binary(v) => {
            let mut out = "X'".to_owned();
            for b in v {
                let _ = write!(out, "{b:02X}");
            }
            out.push('\'');
            out
        }
        S::Date32(v) => format!("DATE '{}'", date_text(i64::from(*v))),
        S::TimestampMicros(v) => format!("TIMESTAMP '{}{zone}'", timestamp_text(*v)),
        S::TimestampNtzMicros(v) => format!("TIMESTAMP_NTZ '{}'", timestamp_text(*v)),
        _ => return None,
    })
}

/// `yyyy-MM-dd`, with a sign before years outside 0 to 9999.
fn date_text(days: i64) -> String {
    let (y, m, d) = civil(days);
    let sign = match y {
        ..0 => "-",
        0..=9999 => "",
        _ => "+",
    };
    format!("{sign}{:04}-{m:02}-{d:02}", y.unsigned_abs())
}

/// `yyyy-MM-dd HH:mm:ss[.ffffff]`, the fraction without trailing zeros.
fn timestamp_text(micros: i64) -> String {
    const DAY: i64 = 86_400_000_000;
    let rest = micros.rem_euclid(DAY);
    let (second, fraction) = (rest / 1_000_000, rest % 1_000_000);
    let mut out = format!(
        "{} {:02}:{:02}:{:02}",
        date_text(micros.div_euclid(DAY)),
        second / 3600,
        second / 60 % 60,
        second % 60
    );
    if fraction != 0 {
        let _ = write!(out, ".{}", format!("{fraction:06}").trim_end_matches('0'));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `Literal(value).sql` of Spark 4.1.0 (`spark-shell`, session time zone UTC), the zone of a
    /// `TIMESTAMP` added.
    #[test]
    fn sql_text_of_values_the_fixture_lacks() {
        use ScalarValue as S;
        for (value, want) in [
            (S::Utf8("it's".to_owned()), r"'it\'s'"),
            (S::Utf8(r"a\b".to_owned()), r"'a\\b'"),
            (S::Utf8(r"\'".to_owned()), r"'\\\''"),
            (S::Utf8("a\nb".to_owned()), "'a\nb'"),
            (S::Binary(Vec::new()), "X''"),
            (S::Int64(i64::MIN), "-9223372036854775808L"),
            (S::Float64(f64::NAN), "CAST('NaN' AS DOUBLE)"),
            (S::Float64(f64::INFINITY), "CAST('Infinity' AS DOUBLE)"),
            (S::Float64(1e20), "1.0E20D"),
            (S::Float32(f32::NEG_INFINITY), "CAST('-Infinity' AS FLOAT)"),
            (S::Float32(1e-7), "CAST('1.0E-7' AS FLOAT)"),
            (
                S::Decimal128 {
                    unscaled: 1,
                    precision: 38,
                    scale: 10,
                },
                "1E-10BD",
            ),
            (S::Date32(-719_529), "DATE '-0001-12-31'"),
            (S::Date32(-800_000), "DATE '-0221-09-04'"),
            (S::Date32(3_000_000), "DATE '+10183-09-21'"),
            (
                S::TimestampNtzMicros(-1),
                "TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'",
            ),
            (
                S::TimestampNtzMicros(-70_000_000_000_000_000),
                "TIMESTAMP_NTZ '-0249-10-15 19:33:20'",
            ),
            (
                S::TimestampMicros(1_500_000),
                "TIMESTAMP '1970-01-01 00:00:01.5+00:00'",
            ),
            (
                S::TimestampMicros(0),
                "TIMESTAMP '1970-01-01 00:00:00+00:00'",
            ),
        ] {
            assert_eq!(sql_text(&value, "+00:00").as_deref(), Some(want));
        }
    }

    #[test]
    fn a_default_of_another_type_is_refused() {
        let int = Type::Primitive(PrimitiveType::Int);
        let f = NestedField::optional(1, "a", int).with_initial_default(Literal::string("x"));
        let e = spark_metadata(&f, &mut serde_json::Map::new()).unwrap_err();
        assert!(
            e.to_string().contains("default value of the column a"),
            "{e}"
        );
        assert!(scan_metadata(&f, &mut arrow_schema::Metadata::default()).is_err());
    }
}
