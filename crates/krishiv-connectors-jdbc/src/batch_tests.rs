// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use krishiv_kernels::datetime::resolve_zone;

use super::{BatchError, Batches, ReadAs};
use crate::clock::{Clock, SparkLine};
use crate::copy::{CopyError, CopyRows};
use crate::types::Decoder;

const INT4: ReadAs = ReadAs {
    decoder: Decoder::Int4,
    dimensions: 0,
};

/// The batches made of `rows`, each of one optional `int4`, with `columns` of them in the schema.
fn read(
    columns: usize,
    max_rows: usize,
    max_bytes: usize,
    rows: &[Option<i32>],
) -> Vec<RecordBatch> {
    let fields: Vec<Field> = (0..columns)
        .map(|i| Field::new(i.to_string(), Decoder::Int4.arrow_type(false), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let mut batches = Batches::new(schema, &vec![INT4; columns], max_rows, max_bytes).unwrap();

    let mut stream = b"PGCOPY\n\xff\r\n\0".to_vec();
    stream.extend([0; 8]);
    for row in rows {
        stream.extend(1_i16.to_be_bytes());
        match row {
            Some(value) => {
                stream.extend(4_i32.to_be_bytes());
                stream.extend(value.to_be_bytes());
            }
            None => stream.extend((-1_i32).to_be_bytes()),
        }
    }
    stream.extend((-1_i16).to_be_bytes());

    let zone = resolve_zone("UTC").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut out = Vec::new();
    let mut copy = CopyRows::new(1, 1024);
    copy.push::<CopyError>(&stream, |row| {
        out.extend(batches.push(&row, &clock).unwrap());
        Ok(())
    })
    .unwrap();
    copy.finish().unwrap();
    out.extend(batches.finish().unwrap());
    assert_eq!(batches.bytes(), 0);
    out
}

fn rows(batches: &[RecordBatch]) -> Vec<usize> {
    batches.iter().map(RecordBatch::num_rows).collect()
}

#[test]
fn a_batch_ends_at_the_row_count() {
    let five = [Some(1), None, Some(3), Some(4), Some(5)];
    assert_eq!(rows(&read(1, 2, usize::MAX, &five)), [2, 2, 1]);
    assert_eq!(rows(&read(1, 5, usize::MAX, &five)), [5]);
    assert_eq!(rows(&read(1, 2, usize::MAX, &[])), [0_usize; 0]);
}

#[test]
fn a_batch_ends_at_the_byte_limit() {
    // Each value counts 4 bytes and 16 of overhead; a NULL only the overhead.
    let values = [Some(1), Some(2), None, Some(4)];
    assert_eq!(rows(&read(1, 100, 40, &values)), [2, 2]);
}

#[test]
fn no_column_still_counts_the_rows() {
    let batches = read(0, 2, usize::MAX, &[Some(1), Some(1), Some(1)]);
    assert_eq!(rows(&batches), [2, 1]);
}

#[test]
fn a_decoder_for_each_column() {
    let schema = Arc::new(Schema::empty());
    let error = Batches::new(schema, &[INT4], 1, 1).unwrap_err();
    assert!(matches!(
        error,
        BatchError::Width {
            expected: 0,
            found: 1
        }
    ));
}

#[test]
fn an_array_column_makes_a_list_of_the_schema() {
    let array = ReadAs {
        decoder: Decoder::Int4,
        dimensions: 2,
    };
    let data_type = crate::array::arrow_type(Decoder::Int4, false, 2);
    let schema = Arc::new(Schema::new(vec![Field::new("a", data_type, true)]));
    let mut batches = Batches::new(schema, &[array], 1, usize::MAX).unwrap();
    let zone = resolve_zone("UTC").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut stream = b"PGCOPY\n\xff\r\n\0".to_vec();
    stream.extend([0; 8]);
    stream.extend(1_i16.to_be_bytes());
    stream.extend((-1_i32).to_be_bytes());
    stream.extend((-1_i16).to_be_bytes());
    let mut out = Vec::new();
    CopyRows::new(1, 1024)
        .push::<CopyError>(&stream, |row| {
            out.extend(batches.push(&row, &clock).unwrap());
            Ok(())
        })
        .unwrap();
    assert_eq!(rows(&out), [1]);
}

#[test]
fn bits_are_charged_as_they_are_held() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "b",
        Decoder::Bits.arrow_type(false),
        true,
    )]));
    let bits = ReadAs {
        decoder: Decoder::Bits,
        dimensions: 0,
    };
    let mut batches = Batches::new(schema, &[bits], 10, 600).unwrap();
    // One row of `bit(800)`: the bit count, then 100 bytes.
    let mut stream = b"PGCOPY\n\xff\r\n\0".to_vec();
    stream.extend([0; 8]);
    stream.extend(1_i16.to_be_bytes());
    stream.extend(104_i32.to_be_bytes());
    stream.extend(800_i32.to_be_bytes());
    stream.extend([0xff; 100]);
    stream.extend((-1_i16).to_be_bytes());
    let zone = resolve_zone("UTC").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut out = Vec::new();
    CopyRows::new(1, 1024)
        .push::<CopyError>(&stream, |row| {
            out.extend(batches.push(&row, &clock).unwrap());
            Ok(())
        })
        .unwrap();
    assert_eq!(rows(&out), [1]);
}
