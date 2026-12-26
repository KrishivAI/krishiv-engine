// SPDX-License-Identifier: Apache-2.0
//! The ORC format (read only) passes the file-format conformance suite on
//! files written by Spark 4.2.0 (`tests/fixtures/orc/spark-4.2.0`), directly
//! and through the executor.

#![expect(clippy::expect_used, reason = "fixtures fail the test loudly")]

use std::sync::Arc;

use arrow_array::{ArrayRef, Int16Array, Int32Array, Int64Array, RecordBatch, StringViewArray};
use krishiv_io::{FileFormat, FormatRegistry};
use krishiv_testkit::file_format::drive::ThroughExecutor;
use krishiv_testkit::file_format::{FormatFixture, ReadOnlyFixture, Sample, SuiteResult};

#[derive(Debug, Clone, Copy)]
struct OrcFixture;

impl FormatFixture for OrcFixture {
    fn format(&self) -> Arc<dyn FileFormat> {
        FormatRegistry::with_defaults()
            .get("orc")
            .expect("orc is a default format")
    }

    fn unit_rows(&self, _rows: usize) -> Vec<(String, String)> {
        Vec::new()
    }
}

/// The columns of `spark.json` with values that need no conversion.
fn rows() -> SuiteResult<RecordBatch> {
    let strings: Vec<String> = (0..64).map(|i| format!("v{i}")).collect();
    let columns: Vec<(&str, ArrayRef, bool)> = vec![
        ("id", Arc::new(Int64Array::from_iter_values(0..64)), true),
        ("s", Arc::new(Int16Array::from_iter_values(0..64)), true),
        ("i", Arc::new(Int32Array::from_iter_values(0..64)), true),
        (
            "str",
            Arc::new(StringViewArray::from_iter_values(strings)),
            true,
        ),
        (
            "nul",
            Arc::new(Int64Array::from_iter(
                (0..64).map(|i| (i % 3 != 0).then_some(i)),
            )),
            true,
        ),
    ];
    RecordBatch::try_from_iter_with_nullable(columns).map_err(|e| e.to_string())
}

impl ReadOnlyFixture for OrcFixture {
    fn samples(&self) -> SuiteResult<Vec<Sample>> {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/orc/spark-4.2.0"
        );
        let expected = rows()?;
        ["none.orc", "snappy.orc", "zstd.orc"]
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

krishiv_testkit::file_format_conformance!(read_only orc, OrcFixture);
krishiv_testkit::file_format_conformance!(read_only orc_exec, ThroughExecutor(OrcFixture));
