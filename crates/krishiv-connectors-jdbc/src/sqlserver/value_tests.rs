// SPDX-License-Identifier: Apache-2.0
use super::*;

fn text_as(text: &str, column: &ColumnType) -> Result<String, ServerError> {
    let parameter = Parameter::Text(text.to_owned());
    value(&parameter, Some(column)).map(|data| format!("{data:?}"))
}

#[test]
fn decimals_are_numbers_with_their_scale() {
    for (text, unscaled, scale) in [
        ("1.50", 150, 2),
        ("-0.05", -5, 2),
        ("0", 0, 0),
        ("-12", -12, 0),
    ] {
        let number = numeric(text).unwrap();
        assert_eq!(
            (number.value(), number.scale()),
            (unscaled, scale),
            "{text}"
        );
    }
    let widest = "9".repeat(38);
    assert_eq!(numeric(&widest).unwrap().precision(), 38);
}

#[test]
fn a_decimal_the_driver_cannot_hold_stays_text() {
    // 38 digits after the point: one more than fits beside the zero before it.
    let smallest = format!("0.{}1", "0".repeat(37));
    for text in [smallest.as_str(), "1E+5", "", "+1", ".5", "NaN"] {
        assert!(numeric(text).is_none(), "{text}");
    }
    let sent = text_as(&smallest, &ColumnType::Decimal(38, 38)).unwrap();
    assert!(sent.starts_with("String"), "{sent}");
}

#[test]
fn dates_count_from_the_first_day_of_year_one() {
    for (text, days) in [
        ("0001-01-01", 0),
        ("1970-01-01", 719_162),
        ("2024-02-29", 738_944),
        ("9999-12-31", 3_652_058),
    ] {
        assert_eq!(date(text).map(Date::days), Some(days), "{text}");
    }
}

#[test]
fn a_timestamp_keeps_its_microseconds() {
    let read = timestamp("1970-01-01 23:59:59.123456").unwrap();
    assert_eq!(read.date().days(), 719_162);
    assert_eq!(read.time().increments(), 863_991_234_560);
    assert_eq!(read.time().scale(), 7);
    let whole = timestamp("1970-01-01 00:00:01.0").unwrap();
    assert_eq!(whole.time().increments(), 10_000_000);
}

#[test]
fn dates_the_server_cannot_hold_are_refused_without_the_value() {
    for (text, column) in [
        ("0000-12-31", ColumnType::Date),
        ("10000-01-01", ColumnType::Date),
        ("-0001-01-01", ColumnType::Date),
        ("10000-01-01 00:00:00.0", ColumnType::Timestamp),
        ("2024-01-01 24:00:00.0", ColumnType::TimestampNtz),
    ] {
        let error = text_as(text, &column).unwrap_err();
        assert!(error.state().is_none());
        assert!(!error.to_string().contains(text), "{error}");
    }
}

#[test]
fn a_nanosecond_timestamp_is_sent_as_a_datetime2() {
    let column = ColumnType::TimestampNanos(9);
    let data = text_as("2024-01-01 00:00:00.123456", &column).unwrap();
    assert!(data.starts_with("DateTime2(Some("), "{data}");
    let read = timestamp("2024-01-01 00:00:00.123456").unwrap();
    assert_eq!(read.time().increments(), 1_234_560);
    assert_eq!(read.time().scale(), 7);
    // Days since 0001-01-01.
    assert_eq!(read.date().days(), 738_885);
}

#[test]
fn a_null_is_binary_only_in_a_binary_column() {
    let null = Parameter::Null;
    for (column, binary) in [
        (Some(ColumnType::Binary), true),
        (Some(ColumnType::Date), false),
        (None, false),
    ] {
        let data = value(&null, column.as_ref()).unwrap();
        assert_eq!(
            matches!(data, ColumnData::Binary(None)),
            binary,
            "{column:?}"
        );
        assert_eq!(
            matches!(data, ColumnData::String(None)),
            !binary,
            "{column:?}"
        );
    }
}
