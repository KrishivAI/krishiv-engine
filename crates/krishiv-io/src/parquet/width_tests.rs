// SPDX-License-Identifier: Apache-2.0
//! A byte-array column's decoded value bytes from the footer (design `0.4-MEM-EST` 4.5): size
//! statistics first, a plain chunk's size less the length prefixes, nothing for a dictionary or
//! delta chunk without size statistics; summed over row groups.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::basic::Encoding;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

use super::ParquetFormat;
use super::tests::{Env, write};
use crate::{FileFormat as _, MetadataNeeds, ValueBytes};

/// Rows of a string column `s` (every `null_every`-th row NULL; nullable only when some row is)
/// and an int column `i`: `rows` values drawn from five strings of 30 bytes each, so a dictionary
/// holds five entries.
fn batch(rows: usize, null_every: usize) -> RecordBatch {
    let words: Vec<String> = (0..5).map(|k| format!("{k:0>30}")).collect();
    let s: StringArray = (0..rows)
        .map(|r| (r % null_every != null_every - 1).then(|| words[r % 5].as_str()))
        .collect();
    let i = Int32Array::from_iter_values((0..rows).map(|r| i32::try_from(r).unwrap()));
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, null_every <= rows),
        Field::new("i", DataType::Int32, false),
    ]));
    RecordBatch::try_new(schema, vec![Arc::new(s) as ArrayRef, Arc::new(i)]).unwrap()
}

/// The value bytes of each column of `bytes`, by name, as the footer reader gives them.
fn widths(env: &Env, name: &str, bytes: Vec<u8>) -> Vec<(String, Option<ValueBytes>)> {
    let file = env.put(name, bytes);
    let o = env.options(&[]);
    let meta = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, &file, MetadataNeeds::default(), &o),
        )
        .unwrap();
    meta.statistics()
        .columns
        .iter()
        .map(|c| (c.path.0.join("."), c.value_bytes))
        .collect()
}

fn of(widths: &[(String, Option<ValueBytes>)], column: &str) -> Option<ValueBytes> {
    widths
        .iter()
        .find(|(n, _)| n == column)
        .and_then(|(_, w)| *w)
}

/// Krishiv's own writer records size statistics, so a dictionary-encoded column's decoded bytes
/// are exact: 30 bytes for each non-null value, though the chunk stores a byte or so of index.
#[test]
fn krishiv_written_files_carry_size_statistics() {
    let env = Env::new();
    let b = batch(10_000, 10);
    let options = ParquetFormat
        .options()
        .parse(
            &std::collections::BTreeMap::new(),
            &krishiv_common::config::Config::new(),
        )
        .unwrap()
        .0;
    let mut encoder = ParquetFormat::encoder_with(&b.schema(), &options, |p| p).unwrap();
    encoder.write(&b).unwrap();
    let mut file = Vec::new();
    while let Some(bytes) = encoder.take_bytes() {
        file.extend_from_slice(&bytes);
    }
    file.extend_from_slice(&encoder.finish().unwrap().tail);
    let w = widths(&env, "krishiv.parquet", file);
    let s = of(&w, "s").unwrap();
    assert_eq!(
        s,
        ValueBytes {
            bytes: 9_000 * 30,
            values: 9_000
        }
    );
    assert_eq!(s.mean(), Some(30.0));
    // A fixed-width column has a known width without the footer.
    assert_eq!(of(&w, "i"), None);
}

/// Without size statistics a plain chunk's uncompressed size less the 4-byte prefixes is close to
/// the value bytes (page headers and levels stay in), a dictionary chunk's is not used, and a delta
/// chunk's neither.
#[test]
fn without_size_statistics_only_plain_chunks_give_a_width() {
    let env = Env::new();
    // Statistics off: arrow-rs then writes no size statistics either.
    let props = |dictionary: bool| {
        WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .set_dictionary_enabled(dictionary)
    };
    let b = batch(10_000, 1_000_000);
    let plain = widths(
        &env,
        "plain.parquet",
        write(std::slice::from_ref(&b), props(false).build()),
    );
    let s = of(&plain, "s").unwrap();
    assert_eq!(s.values, 10_000, "a required column needs no null count");
    let mean = s.mean().unwrap();
    assert!((30.0..32.0).contains(&mean), "{mean}");

    let dict = widths(
        &env,
        "dict.parquet",
        write(std::slice::from_ref(&b), props(true).build()),
    );
    assert_eq!(of(&dict, "s"), None);

    let delta = props(false)
        .set_column_encoding("s".into(), Encoding::DELTA_LENGTH_BYTE_ARRAY)
        .build();
    let delta = widths(&env, "delta.parquet", write(&[b], delta));
    assert_eq!(of(&delta, "s"), None);
}

/// A nullable column's null count comes from the chunk's statistics: without them its non-null
/// values are unknown, and so is the width.
#[test]
fn a_nullable_chunk_needs_its_null_count() {
    let env = Env::new();
    let b = batch(1_000, 10);
    let none = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .set_dictionary_enabled(false)
        .build();
    assert_eq!(of(&widths(&env, "n.parquet", write(&[b], none)), "s"), None);
}

/// Over several row groups the bytes and values add up; a file where one group has none has none.
#[test]
fn value_bytes_sum_over_row_groups() {
    let env = Env::new();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1_000))
        .build();
    let w = widths(&env, "groups.parquet", write(&[batch(5_000, 5)], props));
    assert_eq!(
        of(&w, "s"),
        Some(ValueBytes {
            bytes: 4_000 * 30,
            values: 4_000
        })
    );
    assert_eq!(ValueBytes::default().mean(), None);
}
