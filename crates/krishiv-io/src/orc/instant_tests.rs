// SPDX-License-Identifier: Apache-2.0
//! A `timestamp with local time zone` column (ORC `TIMESTAMP_INSTANT`) of a file written by
//! pyarrow (`tests/fixtures/orc/pyarrow-26/`, `tests/scripts/gen_orc_instant.py`): Spark's own
//! writer never produces the type, so the Spark fixtures do not reach this decoder.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};

use super::format_tests::Env;
use crate::request::{ColumnPath, ScanRequest};

const INSTANT: &[u8] = include_bytes!("../../../../tests/fixtures/orc/pyarrow-26/instant.orc");

/// What `gen_orc_instant.py` printed: epoch microseconds per row.
const WANT: [Option<i64>; 5] = [
    Some(1_420_070_400_000_000),
    None,
    Some(-1_000_000),
    Some(1_797_854_400_123_456),
    Some(-2_208_988_800_000_000),
];

fn one(batches: &[RecordBatch]) -> &RecordBatch {
    assert_eq!(batches.len(), 1);
    &batches[0]
}

#[test]
fn an_instant_column_reads_as_a_timestamp_of_the_same_instants() {
    let env = Env::new();
    let file = env.put("instant.orc", INSTANT);
    let schema = env.metadata(&file).unwrap().schema();
    let at = schema.field_with_name("at").unwrap();
    assert!(
        matches!(at.data_type(), DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) if tz.as_ref() == "UTC"),
        "{at:?}"
    );
    let batches = env.scan(&file, &ScanRequest::all(Arc::clone(&schema)));
    let batch = one(&batches);
    let ids = batch.column(0).as_primitive::<Int32Type>();
    assert_eq!(ids.values().to_vec(), vec![0, 1, 2, 3, 4]);
    let got = batch.column(1).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(got.iter().collect::<Vec<_>>(), WANT);
}

#[test]
fn an_instant_column_alone_keeps_its_null() {
    let env = Env::new();
    let file = env.put("instant.orc", INSTANT);
    let schema = env.metadata(&file).unwrap().schema();
    let mut req = ScanRequest::all(schema);
    req.projection = vec![ColumnPath::new("at")];
    let batches = env.scan(&file, &req);
    let batch = one(&batches);
    assert_eq!(batch.num_columns(), 1);
    let got = batch.column(0).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(got.null_count(), 1);
    assert_eq!(got.iter().collect::<Vec<_>>(), WANT);
}
