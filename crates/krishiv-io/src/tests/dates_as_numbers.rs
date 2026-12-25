// SPDX-License-Identifier: Apache-2.0
//! Dates and timestamps read as numbers, for a format that allows it.

use super::*;

/// Only for a format that says so: Parquet's rule refuses each of these.
#[test]
fn dates_and_timestamps_read_as_numbers_when_the_format_does() {
    use arrow_array::{Int64Array, TimestampMicrosecondArray};
    let ts = |tz: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, tz.map(Into::into));
    let days = || Int32Array::from(vec![Some(-1), None]);
    let dates = || Date32Array::from(vec![Some(-1), None]);
    let micros = TimestampMicrosecondArray::from(vec![Some(-1), None]).with_timezone("UTC");
    let longs = Int64Array::from(vec![Some(-1), None]);
    let cases: [(ArrayRef, ArrayRef); 3] = [
        (Arc::new(days()), Arc::new(dates())),
        (Arc::new(dates()), Arc::new(days())),
        (Arc::new(micros), Arc::new(longs)),
    ];
    for (stored, read) in cases {
        let file = schema(vec![f("c", stored.data_type().clone())]);
        let table = schema(vec![f("c", read.data_type().clone())]);
        mapper(&table, &file, by_name()).unwrap_err();
        let req = ScanRequest::all(table);
        let m = SchemaMapper::with_dates_as_numbers(&req, Arc::clone(&file), "f", true).unwrap();
        let batch = RecordBatch::try_new(file, vec![stored]).unwrap();
        assert_eq!(m.map_batch(&batch).unwrap().column(0), &read);
    }
    let (file, table) = (
        schema(vec![f("c", DataType::Int64)]),
        schema(vec![f("c", ts(None))]),
    );
    let req = ScanRequest::all(table);
    SchemaMapper::with_dates_as_numbers(&req, file, "f", true).unwrap_err();
}
