// SPDX-License-Identifier: Apache-2.0
//! The `.xlsx` writer. A workbook is a zip package whose directory is known
//! only at the end, so it is held in memory (and counted in
//! [`Encoder::buffered_bytes`]) until the file is finished.
//!
//! Each value becomes the cell the reader (`convert.rs`) turns back into the
//! same value. What an Excel cell cannot hold exactly is written as text in
//! Spark's grammar: integers past 2^53, decimals past 15 digits, NaN and the
//! infinities, dates before 1900-03-01 (Excel counts a 29 February 1900) and
//! date-times with a part below a millisecond. A null has no cell, and neither
//! does the empty string, which therefore reads back as null. A write whose rows
//! or edge columns would be lost that way is refused, and so is a timestamp whose
//! local time in `timeZone` is past the range of a timestamp.
//!
//! Rows past a sheet's limit go to further sheets, each with the header again.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, Date32Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Schema, SchemaRef};
use bytes::Bytes;
use krishiv_kernels::cast::{CastMode, CastOptions, FixedOffset, cast};
use krishiv_kernels::datetime::{TimeZoneRules, ZoneRef, resolve_zone};
use rust_xlsxwriter::{Format, Workbook, XlsxError};

use super::convert::supported;
use super::options::{ExcelOptions, MAX_COLUMNS, MAX_ROWS, Sheet};
use crate::csv::convert::Kind;
use crate::error::{FormatError, FormatResult, unsupported, unsupported_column};
use crate::format::{Encoder, WrittenFile};
use crate::options::FormatOptions;
use crate::stats::{FileStatistics, Precision};
use crate::text::invalid_option;

/// The most UTF-16 units of a sheet's name.
const MAX_SHEET_NAME: usize = 31;

/// The most characters of a cell's text.
const MAX_TEXT: usize = 32_767;

/// The largest integer a cell's `f64` holds with all its neighbours.
const MAX_EXACT: u64 = 1 << 53;

/// The most digits of a decimal an `f64` gives back unchanged.
const MAX_DIGITS: u8 = 15;

/// Days from 1899-12-30, Excel's day 0, to 1970-01-01.
const UNIX_DAY: i64 = 25_569;

/// The first serial that means the same date in Excel and in the calendar
/// (1900-03-01).
const FIRST_SERIAL: i64 = 61;

/// The serial past the last date Excel shows (9999-12-31).
const END_SERIAL: i64 = 2_958_466;

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// What one cell is taken to hold in memory, besides its text.
const HELD_PER_CELL: usize = 64;

/// What one cell is taken to add to the file, besides its text.
const FILED_PER_CELL: u64 = 8;

/// What the options of a write ask for.
#[derive(Debug, Clone)]
struct Target {
    sheet: String,
    header: bool,
    zone: ZoneRef,
}

fn target(o: &FormatOptions) -> FormatResult<Target> {
    let opts = ExcelOptions::new(o).map_err(FormatError::Other)?;
    let refuse = |name: &str, value: &str, why: &str| {
        FormatError::Other(invalid_option("excel", name, value, why))
    };
    if opts.region.is_some() {
        let value = o.str("dataAddress").unwrap_or_default();
        return Err(refuse(
            "dataAddress",
            value,
            "a write takes a sheet name, not a range of cells",
        ));
    }
    if let Some(index) = o.int("sheetIndex") {
        return Err(refuse(
            "sheetIndex",
            &index.to_string(),
            "a write names its sheet with dataAddress",
        ));
    }
    if opts.header_rows > 1 {
        return Err(refuse(
            "headerRows",
            &opts.header_rows.to_string(),
            "a write has no header row or one",
        ));
    }
    if opts.list_sheets {
        return Err(refuse("operation", "listSheets", "it only reads"));
    }
    let sheet = match opts.sheet {
        Sheet::Name(name) => name,
        Sheet::Index(_) => "Sheet1".to_owned(),
    };
    rust_xlsxwriter::utility::check_sheet_name(&sheet)
        .map_err(|e| refuse("dataAddress", &sheet, &e.to_string()))?;
    let zone = resolve_zone(o.str("timeZone").unwrap_or("UTC")).map_err(FormatError::Other)?;
    Ok(Target {
        sheet,
        header: opts.header_rows == 1,
        zone,
    })
}

/// Refuses a schema or options an Excel file cannot take.
///
/// # Errors
/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` for a column without a cell type;
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for an option only a read takes;
/// `KRISHIV_UNSUPPORTED_FEATURE` for more columns than a sheet has.
pub(super) fn check(schema: &Schema, o: &FormatOptions) -> FormatResult<()> {
    target(o)?;
    if schema.fields().len() > MAX_COLUMNS as usize {
        return Err(FormatError::Other(unsupported(format!(
            "writing more than {MAX_COLUMNS} columns to an Excel sheet"
        ))));
    }
    for field in schema.fields() {
        // A read gives NULL for every value of a negative scale, so such a column is refused.
        let writable = |k: &Kind| supported(k) && !matches!(k, Kind::Decimal(_, s) if *s < 0);
        if !Kind::of_field(field).is_ok_and(|k| writable(&k)) {
            return Err(unsupported_column("Excel", field));
        }
    }
    Ok(())
}

fn failed(e: &XlsxError) -> FormatError {
    FormatError::Other(unsupported(format!("writing this Excel workbook: {e}")))
}

/// One cell's value.
#[derive(Debug, PartialEq)]
enum Cell<'a> {
    Empty,
    Bool(bool),
    Number(f64),
    Date(f64),
    DateTime(f64),
    Text(std::borrow::Cow<'a, str>),
}

fn integer(v: i64) -> Cell<'static> {
    match v.to_string().parse::<f64>() {
        Ok(n) if v.unsigned_abs() <= MAX_EXACT => Cell::Number(n),
        _ => Cell::Text(v.to_string().into()),
    }
}

fn float(v: f64) -> Cell<'static> {
    if v.is_finite() {
        Cell::Number(v)
    } else if v.is_nan() {
        Cell::Text("NaN".into())
    } else if v > 0.0 {
        Cell::Text("Infinity".into())
    } else {
        Cell::Text("-Infinity".into())
    }
}

/// A `FLOAT` as the number that shows its shortest digits.
fn single(v: f32) -> Cell<'static> {
    float(v.to_string().parse().unwrap_or_else(|_| f64::from(v)))
}

fn decimal(text: String, precision: u8) -> Cell<'static> {
    match text.parse::<f64>() {
        Ok(n) if precision <= MAX_DIGITS => Cell::Number(n),
        _ => Cell::Text(text.into()),
    }
}

/// The date `days` after 1970-01-01.
fn date(days: i32) -> FormatResult<Cell<'static>> {
    let serial = i64::from(days) + UNIX_DAY;
    if (FIRST_SERIAL..END_SERIAL).contains(&serial)
        && let Ok(serial) = i32::try_from(serial)
    {
        return Ok(Cell::Date(f64::from(serial)));
    }
    spark_text(&Date32Array::from(vec![days]))
}

/// The wall-clock time `micros` after 1970-01-01T00:00.
fn date_time(micros: i64) -> FormatResult<Cell<'static>> {
    let day = micros.div_euclid(MICROS_PER_DAY) + UNIX_DAY;
    let in_day = micros.rem_euclid(MICROS_PER_DAY);
    if (FIRST_SERIAL..END_SERIAL).contains(&day)
        && in_day % 1000 == 0
        && let Ok(day) = i32::try_from(day)
        && let Ok(millis) = u32::try_from(in_day / 1000)
    {
        return Ok(Cell::DateTime(
            f64::from(day) + f64::from(millis) / 86_400_000.0,
        ));
    }
    spark_text(&TimestampMicrosecondArray::from(vec![micros]))
}

/// The one value of `value` as the text `CAST(.. AS STRING)` gives it, which
/// covers every year a date or timestamp holds.
fn spark_text(value: &dyn Array) -> FormatResult<Cell<'static>> {
    let options = CastOptions {
        mode: CastMode::Legacy,
        time_zone: &FixedOffset(0),
    };
    let text = cast(value, &DataType::Utf8, &options)
        .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
    Ok(Cell::Text(
        text.as_string::<i32>().value(0).to_owned().into(),
    ))
}

/// The cell of row `row` of `column`.
fn cell<'a>(column: &'a ArrayRef, row: usize, zone: &ZoneRef) -> FormatResult<Cell<'a>> {
    if column.data_type() == &DataType::Null || column.is_null(row) {
        return Ok(Cell::Empty);
    }
    Ok(match column.data_type() {
        DataType::Boolean => Cell::Bool(column.as_boolean().value(row)),
        DataType::Int8 => integer(column.as_primitive::<Int8Type>().value(row).into()),
        DataType::Int16 => integer(column.as_primitive::<Int16Type>().value(row).into()),
        DataType::Int32 => integer(column.as_primitive::<Int32Type>().value(row).into()),
        DataType::Int64 => integer(column.as_primitive::<Int64Type>().value(row)),
        DataType::Float32 => single(column.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => float(column.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal64(p, _) => decimal(
            column.as_primitive::<Decimal64Type>().value_as_string(row),
            *p,
        ),
        DataType::Decimal128(p, _) => decimal(
            column.as_primitive::<Decimal128Type>().value_as_string(row),
            *p,
        ),
        DataType::Utf8 => Cell::Text(column.as_string::<i32>().value(row).into()),
        DataType::LargeUtf8 => Cell::Text(column.as_string::<i64>().value(row).into()),
        DataType::Utf8View => Cell::Text(column.as_string_view().value(row).into()),
        DataType::Date32 => date(column.as_primitive::<Date32Type>().value(row))?,
        DataType::Timestamp(_, instant) => {
            let micros = column.as_primitive::<TimestampMicrosecondType>().value(row);
            if instant.is_some() {
                let offset = zone.offset_at_utc(micros.div_euclid(1_000_000));
                let local = micros
                    .checked_add(i64::from(offset) * 1_000_000)
                    .ok_or_else(|| {
                        FormatError::WriteFailed(format!(
                            "the timestamp {micros} (microseconds since 1970-01-01T00:00Z) has no local time in the \
                             time zone of the option timeZone"
                        ))
                    })?;
                date_time(local)?
            } else {
                date_time(micros)?
            }
        }
        other => {
            return Err(FormatError::Other(unsupported(format!(
                "writing {other} values to Excel"
            ))));
        }
    })
}

/// `base` for the `n`th further sheet, cut so the number fits.
fn further_name(base: &str, n: u32) -> String {
    if base == "Sheet1" {
        return format!("Sheet{}", n + 1);
    }
    let suffix = format!("_{}", n + 1);
    let mut left = MAX_SHEET_NAME - suffix.len();
    let mut name: String = base
        .chars()
        .take_while(|c| {
            let fits = c.len_utf16() <= left;
            left = left.saturating_sub(c.len_utf16());
            fits
        })
        .collect();
    name.push_str(&suffix);
    name
}

/// The writer of one workbook (see the module docs).
pub(super) struct ExcelEncoder {
    book: Workbook,
    target: Target,
    names: Vec<String>,
    dates: Format,
    date_times: Format,
    /// The sheet being filled, from 0, and its next row.
    sheet: u32,
    row: u32,
    /// The most rows of one sheet, the header included.
    sheet_rows: u32,
    held: usize,
    filed: u64,
    /// Of the data rows of the current sheet: how many, whether the first and the last
    /// had no cell, and whether the first column had one.
    data_rows: u32,
    first_empty: bool,
    last_empty: bool,
    first_column_filled: bool,
    last_column_filled: bool,
}

impl ExcelEncoder {
    /// The writer of rows of `schema`.
    ///
    /// # Errors
    /// As [`check`].
    pub(super) fn new(schema: &SchemaRef, o: &FormatOptions) -> FormatResult<Self> {
        check(schema, o)?;
        let mut encoder = Self {
            book: Workbook::new(),
            target: target(o)?,
            names: schema.fields().iter().map(|f| f.name().clone()).collect(),
            dates: Format::new().set_num_format("yyyy-mm-dd"),
            date_times: Format::new().set_num_format("yyyy-mm-dd hh:mm:ss.000"),
            sheet: 0,
            row: 0,
            sheet_rows: MAX_ROWS,
            held: 0,
            filed: 0,
            data_rows: 0,
            first_empty: false,
            last_empty: false,
            first_column_filled: false,
            last_column_filled: false,
        };
        encoder.start_sheet()?;
        Ok(encoder)
    }

    /// Refuses a sheet that would read back shifted or short: a read takes its rows and
    /// columns from the cells that have a value, so a `NULL` at those edges is lost.
    fn keeps_bounds(&self) -> FormatResult<()> {
        // A column with an empty name has no header cell, so only its values hold it.
        let unnamed = |name: Option<&String>| name.is_some_and(String::is_empty);
        let lost = (self.data_rows > 0 && self.last_empty)
            || if self.target.header {
                (!self.names.is_empty() && self.names.iter().all(String::is_empty))
                    || (unnamed(self.names.first()) && !self.first_column_filled)
                    || (unnamed(self.names.last()) && !self.last_column_filled)
            } else {
                self.data_rows > 0
                    && (self.first_empty || !self.first_column_filled || !self.last_column_filled)
            };
        if lost {
            return Err(FormatError::Other(unsupported(
                "writing an Excel sheet whose last row is all NULL; without a header row, whose \
                 first row, first column or last column is all NULL; or with one, whose first \
                 or last column has an empty name and only NULLs, or whose names are all empty",
            )));
        }
        Ok(())
    }

    /// Adds sheet `self.sheet`, with its header.
    fn start_sheet(&mut self) -> FormatResult<()> {
        let name = if self.sheet == 0 {
            self.target.sheet.clone()
        } else {
            further_name(&self.target.sheet, self.sheet)
        };
        let sheet = self.book.add_worksheet();
        sheet.set_name(name).map_err(|e| failed(&e))?;
        self.row = 0;
        self.data_rows = 0;
        self.first_column_filled = false;
        self.last_column_filled = false;
        if self.target.header {
            for (column, name) in (0u16..).zip(&self.names) {
                sheet
                    .write_string(0, column, name)
                    .map_err(|e| failed(&e))?;
                self.held += HELD_PER_CELL + name.len();
                self.filed += FILED_PER_CELL + name.len() as u64 / 4;
            }
            self.row = 1;
        }
        Ok(())
    }
}

impl Encoder for ExcelEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        for row in 0..batch.num_rows() {
            if self.row >= self.sheet_rows {
                self.keeps_bounds()?;
                self.sheet += 1;
                self.start_sheet()?;
            }
            let at = self.row;
            let sheet = self
                .book
                .worksheet_from_index(self.sheet as usize)
                .map_err(|e| failed(&e))?;
            let mut empty = true;
            for (column, values) in (0u16..).zip(batch.columns()) {
                let mut text_len = 0;
                match cell(values, row, &self.target.zone)? {
                    Cell::Empty => continue,
                    // An empty string writes no cell either.
                    Cell::Text(s) if s.is_empty() => continue,
                    Cell::Bool(b) => sheet.write_boolean(at, column, b),
                    Cell::Number(n) => sheet.write_number(at, column, n),
                    Cell::Date(n) => sheet.write_number_with_format(at, column, n, &self.dates),
                    Cell::DateTime(n) => {
                        sheet.write_number_with_format(at, column, n, &self.date_times)
                    }
                    Cell::Text(s) => {
                        if s.len() > MAX_TEXT && s.chars().count() > MAX_TEXT {
                            return Err(FormatError::Other(unsupported(format!(
                                "writing more than {MAX_TEXT} characters to an Excel cell"
                            ))));
                        }
                        text_len = s.len();
                        sheet.write_string(at, column, s.as_ref())
                    }
                }
                .map_err(|e| failed(&e))?;
                empty = false;
                self.first_column_filled |= column == 0;
                self.last_column_filled |= usize::from(column) + 1 == batch.num_columns();
                self.held += HELD_PER_CELL + text_len;
                self.filed += FILED_PER_CELL + text_len as u64 / 4;
            }
            if self.data_rows == 0 {
                self.first_empty = empty;
            }
            self.last_empty = empty;
            self.data_rows += 1;
            self.row += 1;
        }
        Ok(())
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        None
    }

    fn finish(mut self: Box<Self>) -> FormatResult<WrittenFile> {
        self.keeps_bounds()?;
        let bytes = self.book.save_to_buffer().map_err(|e| failed(&e))?;
        let statistics = FileStatistics {
            bytes: Precision::Exact(bytes.len() as u64),
            ..FileStatistics::default()
        };
        Ok(WrittenFile::new(bytes.into(), statistics))
    }

    fn buffered_bytes(&self) -> usize {
        self.held
    }

    fn written_bytes(&self) -> u64 {
        self.filed
    }
}

#[cfg(test)]
mod encode_tests {
    use std::sync::Arc;

    use super::*;

    fn text(s: &str) -> Cell<'_> {
        Cell::Text(s.into())
    }

    #[test]
    fn what_a_number_cell_cannot_hold_is_text() {
        assert_eq!(integer(1 << 53), Cell::Number(9_007_199_254_740_992.0));
        assert_eq!(integer((1 << 53) + 1), text("9007199254740993"));
        assert_eq!(integer(i64::MIN), text("-9223372036854775808"));
        assert_eq!(float(f64::NAN), text("NaN"));
        assert_eq!(float(f64::NEG_INFINITY), text("-Infinity"));
        assert_eq!(single(0.1), Cell::Number(0.1));
        assert_eq!(decimal("1.50".to_owned(), 15), Cell::Number(1.5));
        assert_eq!(decimal("1.50".to_owned(), 16), text("1.50"));
    }

    #[test]
    fn dates_excel_does_not_count_right_are_text() {
        // 1900-03-01 is day -25508 of the Unix count.
        assert_eq!(date(-25_508).expect("cell"), Cell::Date(61.0));
        assert_eq!(date(-25_509).expect("cell"), text("1900-02-28"));
        assert_eq!(date(0).expect("cell"), Cell::Date(25_569.0));
        assert_eq!(
            date_time(43_200_000_000).expect("cell"),
            Cell::DateTime(25_569.5)
        );
        assert_eq!(
            date_time(1).expect("cell"),
            text("1970-01-01 00:00:00.000001")
        );
    }

    #[test]
    fn a_date_past_every_calendar_library_is_still_written() {
        assert_eq!(date(i32::MAX).expect("cell"), text("+5881580-07-11"));
        assert_eq!(date(i32::MIN).expect("cell"), text("-5877641-06-23"));
        assert_eq!(
            date_time(i64::MAX).expect("cell"),
            text("+294247-01-10 04:00:54.775807")
        );
        assert_eq!(
            date_time(i64::MIN).expect("cell"),
            text("-290308-12-21 19:59:05.224192")
        );
    }

    #[test]
    fn a_timestamp_with_no_local_time_in_the_zone_is_refused() {
        const HOUR: i64 = 3_600_000_000;
        let in_zone = |micros: i64, zone: &str| {
            let column: ArrayRef =
                Arc::new(TimestampMicrosecondArray::from(vec![micros]).with_timezone("UTC"));
            let zone = resolve_zone(zone).expect("zone");
            // The cell borrows the column, so only its text leaves the closure.
            match cell(&column, 0, &zone) {
                Ok(Cell::Text(t)) => Ok(t.into_owned()),
                Ok(other) => panic!("{other:?}"),
                Err(e) => Err(e),
            }
        };
        let last = "+294247-01-10 04:00:54.775807";
        let first = "-290308-12-21 19:59:05.224192";
        // The last value the shift keeps in range, and the next one.
        assert_eq!(in_zone(i64::MAX - HOUR, "+01:00").expect("cell"), last);
        assert_eq!(in_zone(i64::MIN + HOUR, "-01:00").expect("cell"), first);
        for (micros, zone) in [
            (i64::MAX - HOUR + 1, "+01:00"),
            (i64::MAX, "+01:00"),
            (i64::MIN + HOUR - 1, "-01:00"),
            (i64::MIN, "-01:00"),
        ] {
            let refused = in_zone(micros, zone);
            assert!(
                matches!(&refused, Err(FormatError::WriteFailed(m)) if m.contains(&micros.to_string())),
                "{micros} in {zone}: {refused:?}"
            );
        }
        // A shift away from the limit is fine.
        assert!(in_zone(i64::MAX, "-01:00").is_ok());
        assert!(in_zone(i64::MIN, "+01:00").is_ok());
    }

    #[test]
    fn further_sheets_keep_their_names_short() {
        assert_eq!(further_name("Sheet1", 1), "Sheet2");
        assert_eq!(further_name("data", 2), "data_3");
        assert_eq!(
            further_name(&"x".repeat(31), 1),
            format!("{}_2", "x".repeat(29))
        );
    }

    #[test]
    fn a_full_sheet_goes_on_to_the_next_with_its_header() -> FormatResult<()> {
        let schema = std::sync::Arc::new(Schema::new(vec![arrow_schema::Field::new(
            "n",
            DataType::Int32,
            false,
        )]));
        let user = std::collections::BTreeMap::from([(
            "headerRows".to_owned(),
            krishiv_common::secret::OptionValue::from_user("headerRows", "1".to_owned()),
        )]);
        let (o, _) = super::super::options::OPTIONS
            .parse(&user, &krishiv_common::config::Config::new())
            .map_err(FormatError::Other)?;
        let mut encoder = ExcelEncoder::new(&schema, &o)?;
        encoder.sheet_rows = 3;
        let batch = RecordBatch::try_new(
            schema,
            vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![
                1, 2, 3,
            ]))],
        )
        .map_err(|e| FormatError::Corrupt(e.to_string()))?;
        encoder.write(&batch)?;
        assert_eq!(encoder.sheet, 1);
        assert_eq!(encoder.row, 2);
        assert_eq!(
            encoder
                .book
                .worksheets()
                .iter()
                .map(rust_xlsxwriter::Worksheet::name)
                .collect::<Vec<_>>(),
            ["Sheet1", "Sheet2"]
        );
        Ok(())
    }
}
