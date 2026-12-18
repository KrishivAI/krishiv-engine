// SPDX-License-Identifier: Apache-2.0
//! The sample that picks a file's shredding schema is cut as Spark cuts it.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use krishiv_kernels::variant::VariantColumnBuilder;

use super::{SAMPLE_ROWS, Shredding, Step, row_bytes};
use crate::FileFormat as _;
use crate::parquet::ParquetFormat;

/// `{<name>: 5}` as a variant: its metadata and value bytes.
fn object(name: u8) -> ([u8; 5], [u8; 7]) {
    (
        [0x01, 0x01, 0x00, 0x01, name],
        [0x02, 0x01, 0x00, 0x00, 0x02, 0x0C, 5],
    )
}

/// One batch of `fields.len()` rows; row `i` holds the object `{fields[i]: 5}`.
fn batch(fields: &[u8]) -> RecordBatch {
    let mut column = VariantColumnBuilder::with_capacity(fields.len());
    for f in fields {
        let (m, v) = object(*f);
        column.append(&m, &v);
    }
    let column = column.finish().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        column.data_type().clone(),
        true,
    )]));
    RecordBatch::try_new(schema, vec![column]).unwrap()
}

fn shredding(batch: &RecordBatch) -> Shredding {
    let options = ParquetFormat
        .options()
        .parse(
            &std::iter::empty().collect(),
            &krishiv_common::config::Config::new(),
        )
        .unwrap()
        .0;
    Shredding::new(&batch.schema(), &options).unwrap().unwrap()
}

/// The file's layout after `batch` is pushed: the Debug text of its schema and
/// the rows written with it.
fn started(s: &mut Shredding, batch: &RecordBatch) -> (String, usize) {
    match s.push(batch).unwrap() {
        Step::Start(schema, written) => (
            format!("{schema:?}"),
            written.iter().map(RecordBatch::num_rows).sum(),
        ),
        Step::Held => panic!("the sample is still open"),
        Step::Write(_) => panic!("the sample was closed before"),
    }
}

#[test]
fn a_row_is_sized_by_its_data_not_by_the_buffers_it_sits_in() {
    let big = batch(&[b'a'; 1000]);
    let one = row_bytes(&big, 0);
    assert_eq!(one, row_bytes(&big.slice(500, 10), 0));
    // bitset + slot + the variant's bitset, two slots and two padded values
    assert_eq!(one, 8 + 8 + (8 + 16 + 8 + 8));
}

#[test]
fn the_row_that_crosses_the_size_limit_ends_the_sample() {
    // Rows 0 and 1 hold `a`, rows 2..10 hold `z`. With room for two rows the
    // third crosses the limit, so the rest of the batch is not sampled.
    let rows = *b"aazzzzzzzz";
    let b = batch(&rows);
    let two = row_bytes(&b, 0) * 2;

    let mut cut = shredding(&b);
    cut.sample_bytes = two - 1;
    let (schema, written) = started(&mut cut, &b);
    assert_eq!(written, 10, "the rows past the sample are still written");
    assert!(schema.contains("\"a\""), "{schema}");
    assert!(!schema.contains("\"z\""), "{schema}");

    let mut whole = shredding(&b);
    whole.sample_bytes = usize::MAX;
    assert!(whole.push(&b).unwrap().is_held());
    let Step::Start(schema, _) = whole.start(&b.schema()).unwrap().unwrap() else {
        panic!("a sample ends at the close");
    };
    assert!(format!("{schema:?}").contains("\"z\""));
}

#[test]
fn the_sample_ends_at_4096_rows_inside_a_batch() {
    let mut rows = vec![b'a'; SAMPLE_ROWS];
    rows.extend([b'z'; 100]);
    let b = batch(&rows);
    let mut s = shredding(&b);
    let (schema, written) = started(&mut s, &b);
    assert_eq!(written, SAMPLE_ROWS + 100);
    assert!(
        !schema.contains("\"z\""),
        "rows past the 4,096th are not sampled"
    );
}
