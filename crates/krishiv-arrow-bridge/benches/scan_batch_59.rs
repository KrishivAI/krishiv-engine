// SPDX-License-Identifier: Apache-2.0
//! What a Lance scan batch pays to cross from Arrow 59 to 60: per column type,
//! the whole crossing next to a full validation alone (`validate_full`), which
//! is the part that grows with the rows.

#![expect(
    missing_docs,
    reason = "criterion_group! generates an undocumented function"
)]
#![expect(
    clippy::expect_used,
    reason = "a broken fixture must fail the bench loudly, not skip it"
)]

use std::hint::black_box;
use std::sync::Arc;

use arrow_array_59::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Int64Array, RecordBatch, StringArray,
    StringViewArray,
};
use arrow_schema_59::{DataType, Field};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use krishiv_arrow_bridge::record_batch_59_to_60;

const ROWS: usize = 8192;
const VECTOR: i32 = 128;

fn text() -> impl Iterator<Item = String> {
    (0..ROWS).map(|i| format!("customer comment number {i:08}"))
}

fn columns() -> Vec<(&'static str, ArrayRef)> {
    let ints: Int64Array = (0i64..).take(ROWS).collect();
    let utf8: StringArray = text().map(Some).collect();
    let views: StringViewArray = text().map(Some).collect();
    let floats: Float32Array = (0u16..=u16::MAX)
        .cycle()
        .map(|v| Some(f32::from(v)))
        .take(ROWS * 128)
        .collect();
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let vectors = FixedSizeListArray::new(item, VECTOR, Arc::new(floats), None);
    vec![
        ("int64", Arc::new(ints)),
        ("utf8", Arc::new(utf8)),
        ("utf8_view", Arc::new(views)),
        ("vector_128", Arc::new(vectors)),
    ]
}

fn scan_batch(c: &mut Criterion) {
    let mut group = c.benchmark_group("scan_batch_59");
    group.throughput(Throughput::Elements(ROWS as u64));
    for (name, column) in columns() {
        let data = column.to_data();
        let batch = RecordBatch::try_from_iter([("c", column)]).expect("one valid column");
        group.bench_function(format!("cross/{name}"), |b| {
            b.iter(|| record_batch_59_to_60(black_box(&batch)).expect("crosses"));
        });
        group.bench_function(format!("validate_only/{name}"), |b| {
            b.iter(|| black_box(&data).validate_full().expect("valid"));
        });
    }
    group.finish();
}

criterion_group!(benches, scan_batch);
criterion_main!(benches);
