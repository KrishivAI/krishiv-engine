// SPDX-License-Identifier: Apache-2.0
//! `with_unknown_fields_error` over a Parquet file; the comparison itself is
//! tested in `src/unknown_columns_tests.rs`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::ErrorClass;
use parquet::file::properties::WriterProperties;

use super::tests::{Env, rows, write};
use crate::ScanRequest;

#[test]
fn a_new_file_column_fails_the_read_when_asked() {
    let env = Env::new();
    let int = |n: &str| Field::new(n, DataType::Int32, true);
    let schema = Arc::new(Schema::new(vec![int("a"), int("b")]));
    let col = || Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef;
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![col(), col()]).unwrap();
    let file = env.put(
        "new_column.parquet",
        write(&[batch], WriterProperties::default()),
    );
    let o = env.options(&[]);
    let strict = o.clone().with_unknown_fields_error(true);
    // Reads no column at all: the new one is still found.
    let narrow = ScanRequest::new(Arc::new(Schema::new(vec![int("a")])), Vec::new());

    assert_eq!(rows(&env.scan(&file, &narrow, &o).unwrap()), 2);
    let all = ScanRequest::all(schema);
    assert_eq!(rows(&env.scan(&file, &all, &strict).unwrap()), 2);
    let e = env.scan(&file, &narrow, &strict).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnknownFieldInRecord);
}
