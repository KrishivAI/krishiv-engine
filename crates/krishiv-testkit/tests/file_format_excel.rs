// SPDX-License-Identifier: Apache-2.0
//! The Excel format passes the file-format conformance suite on
//! krishiv-io's `people` workbooks, directly and through the executor.

#![expect(clippy::expect_used, reason = "fixtures fail the test loudly")]

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int32Array, RecordBatch, StringViewArray,
    TimestampMicrosecondArray,
};
use arrow_schema::DataType;
use krishiv_io::{FileFormat, FormatRegistry};
use krishiv_testkit::file_format::drive::ThroughExecutor;
use krishiv_testkit::file_format::{FormatFixture, ReadOnlyFixture, Sample, SuiteResult};

#[derive(Debug, Clone, Copy)]
struct ExcelFixture;

impl FormatFixture for ExcelFixture {
    fn supports(&self, dt: &DataType) -> bool {
        // A cell holds one scalar value: no binary or nested columns.
        !matches!(
            dt,
            DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
                | DataType::Struct(_)
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(..)
                | DataType::Map(..)
        )
    }

    fn caches_footer(&self) -> bool {
        false
    }

    fn metadata_has_schema(&self) -> bool {
        false
    }
    fn writes_on_close(&self) -> bool {
        true
    }

    fn format(&self) -> Arc<dyn FileFormat> {
        FormatRegistry::with_defaults()
            .get("excel")
            .expect("excel is a default format")
    }

    fn options(&self) -> Vec<(String, String)> {
        vec![("headerRows".into(), "1".into())]
    }

    fn unit_rows(&self, _rows: usize) -> Vec<(String, String)> {
        Vec::new()
    }
}

/// Days since 1970-01-01.
fn day(y: i16, m: i8, d: i8) -> i32 {
    let date = jiff::civil::date(y, m, d);
    let epoch = jiff::civil::date(1970, 1, 1);
    epoch
        .until((jiff::Unit::Day, date))
        .expect("in range")
        .get_days()
}

/// Microseconds since 1970-01-01 00:00.
fn micros(y: i16, mo: i8, d: i8, h: i64, mi: i64, s: i64) -> i64 {
    i64::from(day(y, mo, d)) * 86_400_000_000 + (h * 3600 + mi * 60 + s) * 1_000_000
}

fn rows() -> SuiteResult<RecordBatch> {
    let columns: Vec<(&str, ArrayRef, bool)> = vec![
        ("id", Arc::new(Int32Array::from(vec![1, 2, 3, 4])), true),
        (
            "name",
            Arc::new(StringViewArray::from(vec![
                Some("ada"),
                None,
                Some("grace"),
                Some("lin"),
            ])),
            true,
        ),
        (
            "amount",
            Arc::new(Float64Array::from(vec![
                Some(1.5),
                Some(2.25),
                None,
                Some(-7.0),
            ])),
            true,
        ),
        (
            "day",
            Arc::new(Date32Array::from(vec![
                Some(day(2024, 1, 2)),
                Some(day(1999, 12, 31)),
                None,
                Some(day(1900, 3, 1)),
            ])),
            true,
        ),
        (
            "at",
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(micros(2024, 1, 2, 3, 4, 5)),
                Some(micros(1999, 12, 31, 23, 59, 59)),
                None,
                Some(micros(2000, 2, 29, 12, 0, 0)),
            ])),
            true,
        ),
        (
            "ok",
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
            ])),
            true,
        ),
        (
            "code",
            Arc::new(StringViewArray::from(vec![
                Some("007"),
                Some("042"),
                None,
                Some("x1"),
            ])),
            true,
        ),
    ];
    RecordBatch::try_from_iter_with_nullable(columns).map_err(|e| e.to_string())
}

impl ReadOnlyFixture for ExcelFixture {
    fn samples(&self) -> SuiteResult<Vec<Sample>> {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../krishiv-io/tests/fixtures/excel"
        );
        let expected = rows()?;
        ["people.xlsx", "people.xls"]
            .into_iter()
            .map(|name| {
                Ok(Sample {
                    name,
                    bytes: std::fs::read(format!("{dir}/{name}")).map_err(|e| e.to_string())?,
                    schema: expected.schema(),
                    expected: expected.clone(),
                })
            })
            .collect()
    }
}

krishiv_testkit::file_format_conformance!(excel, ExcelFixture);
krishiv_testkit::file_format_conformance!(excel_exec, ThroughExecutor(ExcelFixture));

/// The files other writers made (see the module docs).
mod samples {
    use krishiv_testkit::file_format::{read_projection, read_samples, read_selection};

    use super::ExcelFixture;

    #[test]
    fn rows_and_counts() {
        read_samples(&ExcelFixture).expect("samples read");
    }

    #[test]
    fn projection() {
        read_projection(&ExcelFixture).expect("samples project");
    }

    #[test]
    fn selection_and_row_index() {
        read_selection(&ExcelFixture).expect("samples select");
    }
}
