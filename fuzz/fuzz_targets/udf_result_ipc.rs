// SPDX-License-Identifier: Apache-2.0
//! The Python UDF pool's readers of a worker's result stream (`krishiv_udf_pool::decode_result` for a scalar
//! call, `decode_batch` for a relation task's result,
//! `decode_batches` for a data source read; design P3-T014 §3.3) on arbitrary bytes: a worker is
//! untrusted, so any stream must give a column (a batch) or an error, never panic, abort on an allocation or
//! take super-linear time or memory (run with `-timeout` and `-rss_limit_mb`). The first byte picks the reader,
//! the declared type and the expected row count; the rest is the stream.
#![no_main]

use arrow_array::Array;
use arrow_schema::{DataType, Field, Schema};
use libfuzzer_sys::fuzz_target;
use std::sync::Arc;

fuzz_target!(|data: &[u8]| {
    let Some((&pick, stream)) = data.split_first() else {
        return;
    };
    let return_type = match pick % 4 {
        0 => DataType::Int64,
        1 => DataType::Utf8View,
        2 => DataType::Float64,
        _ => DataType::List(Arc::new(Field::new("element", DataType::Int64, true))),
    };
    if pick & 0x40 != 0 {
        // A data source read: any number of batches, with a column or without any.
        let fields = if pick & 0x20 != 0 {
            vec![Field::new("a", return_type, true)]
        } else {
            Vec::new()
        };
        let schema = Arc::new(Schema::new(fields));
        if let Ok(batches) = krishiv_udf_pool::decode_batches(stream.to_vec(), &schema, 1 << 20) {
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert!(!schema.fields().is_empty() || rows <= 1 << 20);
        }
        return;
    }
    if pick & 0x80 != 0 {
        // A relation task's result: two columns, the second non-nullable.
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", return_type, true),
            Field::new("b", DataType::Int64, false),
        ]));
        if let Ok(batch) = krishiv_udf_pool::decode_batch(stream.to_vec(), &schema) {
            assert_eq!(batch.schema(), schema);
            assert_eq!(batch.column(1).null_count(), 0);
        }
        return;
    }
    let rows = usize::from((pick >> 2) & 0x1f);
    if let Ok(column) = krishiv_udf_pool::decode_result(stream.to_vec(), &return_type, rows) {
        assert_eq!(column.data_type(), &return_type);
        assert_eq!(column.len(), rows);
    }
});
