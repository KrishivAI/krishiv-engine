// SPDX-License-Identifier: Apache-2.0
//! `to_csv`: a struct column printed as CSV records (split from `csv.rs`, T193).

use super::*;

/// Options of `to_csv` resolved once at bind.
#[derive(Debug, Clone)]
pub struct ToCsvOptions {
    /// How a binary value prints (`spark.sql.binaryOutputStyle`).
    pub binary: crate::binary_style::BinaryStyle,
    /// Quoting settings (`sep`, `quote`, `escape`, `escape_escape`,
    /// `empty_value`).
    pub syntax: Syntax,
    /// Quote every value.
    pub quote_all: bool,
    /// Quote values holding a quote.
    pub escape_quotes: bool,
    /// Custom line separator inside values (`None`: `\n`).
    pub line_sep: Option<String>,
    /// Text written for NULL.
    pub null_value: String,
    /// Date pattern.
    pub date_pattern: Option<DateTimePattern>,
    /// Time pattern (`None`: the default `HH:mm:ss[.fraction]`).
    pub time_pattern: Option<DateTimePattern>,
    /// Timestamp pattern.
    pub timestamp_pattern: Option<DateTimePattern>,
    /// Timestamp_ntz pattern.
    pub ntz_pattern: Option<DateTimePattern>,
}

/// One value as the file shows it. Whitespace at either end is dropped when
/// the options ask for it (`ignoreLeadingWhiteSpace` and
/// `ignoreTrailingWhiteSpace`, both on by default when writing), and a value
/// left empty is written as the empty value.
fn push_quoted(out: &mut String, value: Option<&str>, o: &ToCsvOptions) {
    let s = &o.syntax;
    let quote = s.quote.unwrap_or('\0');
    let (mut text, is_null) = match value {
        None => (o.null_value.as_str(), true),
        Some(v) => (v, false),
    };
    if !is_null {
        if s.ltrim {
            text = text.trim_start_matches(|c: char| c <= ' ');
        }
        if s.rtrim {
            text = text.trim_end_matches(|c: char| c <= ' ');
        }
    }
    if text.is_empty() {
        if is_null {
            if o.quote_all {
                out.push(quote);
                out.push(quote);
            }
        } else {
            out.push_str(&s.empty_value);
        }
        return;
    }
    let needs = o.quote_all
        || text.starts_with(quote)
        || text.contains(s.sep.as_str())
        || text.contains(['\n', '\r'])
        || (o.escape_quotes && text.contains(quote))
        || o.line_sep
            .as_ref()
            .is_some_and(|e| text.contains(e.as_str()));
    if !needs {
        out.push_str(text);
        return;
    }
    out.push(quote);
    for c in text.chars() {
        if c == quote {
            if let Some(e) = s.escape {
                out.push(e);
            }
        } else if Some(c) == s.escape
            && let Some(ee) = s.escape_escape
        {
            out.push(ee);
        }
        out.push(c);
    }
    out.push(quote);
}

/// Spark's text of a nested value: a struct `{a, b}`, an array `[a, b]`, a
/// map `{k -> v}`, a null element `null`, and scalars as their plain text
/// (dates and timestamps in the CSV formats).
fn nested_text(
    a: &ArrayRef,
    row: usize,
    out: &mut String,
    format_date: &impl Fn(i32) -> Result<String, KernelError>,
    format_timestamp: &impl Fn(i64, Option<u16>) -> Result<String, KernelError>,
    format_ntz: &impl Fn(i64, u16) -> Result<String, KernelError>,
) -> Result<(), KernelError> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
        Int64Type, TimestampMicrosecondType,
    };
    use std::fmt::Write as _;
    if a.is_null(row) {
        out.push_str("null");
        return Ok(());
    }
    let each = |child: &ArrayRef, range: std::ops::Range<usize>, out: &mut String| {
        for (n, i) in range.enumerate() {
            if n > 0 {
                out.push_str(", ");
            }
            nested_text(child, i, out, format_date, format_timestamp, format_ntz)?;
        }
        Ok::<(), KernelError>(())
    };
    match a.data_type() {
        DataType::Boolean => out.push_str(if a.as_boolean().value(row) {
            "true"
        } else {
            "false"
        }),
        DataType::Int8 => {
            let _ = write!(out, "{}", a.as_primitive::<Int8Type>().value(row));
        }
        DataType::Int16 => {
            let _ = write!(out, "{}", a.as_primitive::<Int16Type>().value(row));
        }
        DataType::Int32 => {
            let _ = write!(out, "{}", a.as_primitive::<Int32Type>().value(row));
        }
        DataType::Int64 => {
            let _ = write!(out, "{}", a.as_primitive::<Int64Type>().value(row));
        }
        DataType::Float32 => out.push_str(&java_float_string32(
            a.as_primitive::<Float32Type>().value(row),
        )),
        DataType::Float64 => out.push_str(&java_double_string(
            a.as_primitive::<Float64Type>().value(row),
        )),
        DataType::Decimal128(_, sc) => out.push_str(&java_decimal_string(
            a.as_primitive::<Decimal128Type>().value(row),
            *sc,
        )),
        DataType::Utf8View => out.push_str(a.as_string_view().value(row)),
        DataType::Utf8 => out.push_str(a.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => out.push_str(a.as_string::<i64>().value(row)),
        DataType::Date32 => out.push_str(&format_date(a.as_primitive::<Date32Type>().value(row))?),
        DataType::Time64(TimeUnit::Nanosecond) => out.push_str(&crate::cast::time::format_time(
            a.as_primitive::<arrow_array::types::Time64NanosecondType>()
                .value(row),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => out.push_str(&format_timestamp(
            a.as_primitive::<TimestampMicrosecondType>().value(row),
            None,
        )?),
        DataType::Timestamp(TimeUnit::Microsecond, None) => out.push_str(&format_ntz(
            a.as_primitive::<TimestampMicrosecondType>().value(row),
            0,
        )?),
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
            let (micros, rest) = split_timestamp_nanos(
                a.as_primitive::<arrow_array::types::TimestampNanosecondType>()
                    .value(row),
                9,
            );
            out.push_str(&if zone.is_some() {
                format_timestamp(micros, Some(rest))?
            } else {
                format_ntz(micros, rest)?
            });
        }
        DataType::List(_) => {
            let list = a.as_list::<i32>();
            let o = list.value_offsets();
            let (lo, hi) = (
                usize::try_from(o[row]).unwrap_or(0),
                usize::try_from(o[row.saturating_add(1)]).unwrap_or(0),
            );
            out.push('[');
            each(list.values(), lo..hi, out)?;
            out.push(']');
        }
        DataType::LargeList(_) => {
            let list = a.as_list::<i64>();
            let o = list.value_offsets();
            let (lo, hi) = (
                usize::try_from(o[row]).unwrap_or(0),
                usize::try_from(o[row.saturating_add(1)]).unwrap_or(0),
            );
            out.push('[');
            each(list.values(), lo..hi, out)?;
            out.push(']');
        }
        DataType::Struct(_) => {
            let st = a.as_struct();
            out.push('{');
            for (n, child) in st.columns().iter().enumerate() {
                if n > 0 {
                    out.push_str(", ");
                }
                nested_text(child, row, out, format_date, format_timestamp, format_ntz)?;
            }
            out.push('}');
        }
        DataType::Map(..) => {
            let m = a.as_map();
            let o = m.value_offsets();
            let (lo, hi) = (
                usize::try_from(o[row]).unwrap_or(0),
                usize::try_from(o[row.saturating_add(1)]).unwrap_or(0),
            );
            out.push('{');
            for (n, i) in (lo..hi).enumerate() {
                if n > 0 {
                    out.push_str(", ");
                }
                nested_text(m.keys(), i, out, format_date, format_timestamp, format_ntz)?;
                out.push_str(" -> ");
                nested_text(
                    m.values(),
                    i,
                    out,
                    format_date,
                    format_timestamp,
                    format_ntz,
                )?;
            }
            out.push('}');
        }
        other => {
            return Err(KernelError::unsupported(format!(
                "CSV with a nested value of type {other}"
            )));
        }
    }
    Ok(())
}

/// Renders `col` rows into CSV lines.
///
/// # Errors
/// `KernelError` for a value the pattern cannot show.
pub fn struct_to_csv(
    col: &StructArray,
    kinds: &[FieldKind],
    o: &ToCsvOptions,
    format_date: &impl Fn(i32) -> Result<String, KernelError>,
    format_timestamp: &impl Fn(i64, Option<u16>) -> Result<String, KernelError>,
    format_ntz: &impl Fn(i64, u16) -> Result<String, KernelError>,
) -> Result<StringArray, KernelError> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
        Int64Type, TimestampMicrosecondType,
    };
    use std::fmt::Write as _;
    let mut out = StringBuilder::new();
    let mut line = String::new();
    let mut cell = String::new();
    for row in 0..col.len() {
        line.clear();
        if col.is_null(row) {
            out.append_null();
            continue;
        }
        for (k, kind) in kinds.iter().enumerate() {
            if k > 0 {
                line.push_str(&o.syntax.sep);
            }
            let a = col.column(k);
            cell.clear();
            let present = if a.is_null(row) {
                false
            } else {
                match (kind, a.data_type()) {
                    (FieldKind::Bool, _) => {
                        cell.push_str(if a.as_boolean().value(row) {
                            "true"
                        } else {
                            "false"
                        });
                        true
                    }
                    (FieldKind::Int(8), _) => {
                        let _ = write!(cell, "{}", a.as_primitive::<Int8Type>().value(row));
                        true
                    }
                    (FieldKind::Int(16), _) => {
                        let _ = write!(cell, "{}", a.as_primitive::<Int16Type>().value(row));
                        true
                    }
                    (FieldKind::Int(32), _) => {
                        let _ = write!(cell, "{}", a.as_primitive::<Int32Type>().value(row));
                        true
                    }
                    (FieldKind::Int(_), _) => {
                        let _ = write!(cell, "{}", a.as_primitive::<Int64Type>().value(row));
                        true
                    }
                    (FieldKind::F32, _) => {
                        cell.push_str(&java_float_string32(
                            a.as_primitive::<Float32Type>().value(row),
                        ));
                        true
                    }
                    (FieldKind::F64, _) => {
                        cell.push_str(&java_double_string(
                            a.as_primitive::<Float64Type>().value(row),
                        ));
                        true
                    }
                    (FieldKind::Decimal(_, s), _) => {
                        cell.push_str(&java_decimal_string(
                            a.as_primitive::<Decimal128Type>().value(row),
                            *s,
                        ));
                        true
                    }
                    (FieldKind::Str, DataType::Utf8View) => {
                        cell.push_str(a.as_string_view().value(row));
                        true
                    }
                    (FieldKind::Str, DataType::Utf8) => {
                        cell.push_str(a.as_string::<i32>().value(row));
                        true
                    }
                    (FieldKind::Str, _) => {
                        cell.push_str(a.as_string::<i64>().value(row));
                        true
                    }
                    (FieldKind::Bin, DataType::BinaryView) => {
                        o.binary.write(a.as_binary_view().value(row), &mut cell);
                        true
                    }
                    (FieldKind::Bin, DataType::Binary) => {
                        o.binary.write(a.as_binary::<i32>().value(row), &mut cell);
                        true
                    }
                    (FieldKind::Bin, _) => {
                        o.binary.write(a.as_binary::<i64>().value(row), &mut cell);
                        true
                    }
                    (FieldKind::Date, _) => {
                        cell.push_str(&format_date(a.as_primitive::<Date32Type>().value(row))?);
                        true
                    }
                    (FieldKind::Time, _) => {
                        let nanos = a
                            .as_primitive::<arrow_array::types::Time64NanosecondType>()
                            .value(row);
                        match &o.time_pattern {
                            Some(p) => cell.push_str(
                                &p.format_local(nanos.div_euclid(1_000))
                                    .map_err(|e| KernelError::with_row(Some(row), e))?,
                            ),
                            None => cell.push_str(&crate::cast::time::format_time(nanos)),
                        }
                        true
                    }
                    (FieldKind::Timestamp, _) => {
                        cell.push_str(&format_timestamp(
                            a.as_primitive::<TimestampMicrosecondType>().value(row),
                            None,
                        )?);
                        true
                    }
                    (FieldKind::TimestampNtz, _) => {
                        cell.push_str(&format_ntz(
                            a.as_primitive::<TimestampMicrosecondType>().value(row),
                            0,
                        )?);
                        true
                    }
                    // Spark 4.3 `formatNanos` / `formatWithoutTimeZoneNanos`: floored to the
                    // precision, the pattern decides the digits.
                    (FieldKind::TimestampNanos(p) | FieldKind::TimestampNtzNanos(p), _) => {
                        let (micros, rest) = split_timestamp_nanos(
                            a.as_primitive::<arrow_array::types::TimestampNanosecondType>()
                                .value(row),
                            *p,
                        );
                        cell.push_str(&if matches!(kind, FieldKind::TimestampNanos(_)) {
                            format_timestamp(micros, Some(rest))?
                        } else {
                            format_ntz(micros, rest)?
                        });
                        true
                    }
                    (FieldKind::Nested, _) => {
                        nested_text(a, row, &mut cell, format_date, format_timestamp, format_ntz)?;
                        true
                    }
                    (FieldKind::Null, _) => false,
                    // `eval` hands `to_csv` an interval as its text, and only
                    // `from_csv` makes these kinds.
                    (
                        FieldKind::YearMonth(..) | FieldKind::DayTime(..) | FieldKind::Calendar,
                        _,
                    ) => {
                        return Err(KernelError::internal("an interval kind in to_csv"));
                    }
                }
            };
            push_quoted(&mut line, present.then_some(cell.as_str()), o);
        }
        out.append_value(&line);
    }
    Ok(out.finish())
}
