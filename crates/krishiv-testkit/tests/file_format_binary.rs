// SPDX-License-Identifier: Apache-2.0
//! The `binaryFile` format (read only) passes the file-format conformance
//! suite, directly and through the executor.

#![expect(clippy::expect_used, reason = "fixtures fail the test loudly")]

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryViewArray, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::DataType;
use krishiv_io::{FileFormat, FileRef, FormatRegistry};
use krishiv_testkit::file_format::drive::ThroughExecutor;
use krishiv_testkit::file_format::{FormatFixture, ReadOnlyFixture, Sample, SuiteResult};
use krishiv_types::DataType as Type;

#[derive(Debug, Clone, Copy)]
struct BinaryFixture;

impl FormatFixture for BinaryFixture {
    fn format(&self) -> Arc<dyn FileFormat> {
        FormatRegistry::with_defaults()
            .get("binaryFile")
            .expect("binaryFile is a default format")
    }

    fn unit_rows(&self, _rows: usize) -> Vec<(String, String)> {
        Vec::new()
    }
}

/// The one row `binaryFile` reads for `bytes` listed as `path` at `modified`.
fn row(path: &str, modified: Option<i64>, bytes: &[u8]) -> SuiteResult<RecordBatch> {
    let timestamp = Type::Timestamp.to_arrow();
    let DataType::Timestamp(_, zone) = timestamp else {
        return Err(format!("not a timestamp: {timestamp}"));
    };
    // Hadoop's `FileStatus` holds milliseconds.
    let modified = modified.map(|t| t.div_euclid(1000) * 1000);
    let length = i64::try_from(bytes.len()).map_err(|e| e.to_string())?;
    let columns: Vec<(&str, ArrayRef, bool)> = vec![
        ("path", Arc::new(StringViewArray::from(vec![path])), true),
        (
            "modificationTime",
            Arc::new(TimestampMicrosecondArray::from(vec![modified]).with_timezone_opt(zone)),
            true,
        ),
        ("length", Arc::new(Int64Array::from(vec![length])), true),
        (
            "content",
            Arc::new(BinaryViewArray::from(vec![bytes])),
            true,
        ),
    ];
    RecordBatch::try_from_iter_with_nullable(columns).map_err(|e| e.to_string())
}

impl ReadOnlyFixture for BinaryFixture {
    fn samples(&self) -> SuiteResult<Vec<Sample>> {
        let bytes: Vec<u8> = (0..=u8::MAX).collect();
        let expected = row("", None, &bytes)?;
        Ok(vec![Sample {
            name: "blob.bin",
            schema: expected.schema(),
            bytes,
            expected,
        }])
    }

    fn expected(&self, sample: &Sample, file: &FileRef) -> SuiteResult<RecordBatch> {
        row(&file.display_path(), file.modified_micros, &sample.bytes)
    }
}

krishiv_testkit::file_format_conformance!(read_only binary_file, BinaryFixture);
krishiv_testkit::file_format_conformance!(read_only binary_file_exec, ThroughExecutor(BinaryFixture));
