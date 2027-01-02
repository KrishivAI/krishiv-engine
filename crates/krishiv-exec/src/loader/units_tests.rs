// SPDX-License-Identifier: Apache-2.0
//! Tests of how the units of a plan are measured, over units held in memory.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_data::ByteView;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use krishiv_io::{ColumnBytes, StoreId, UnitCost, VersionToken};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::error::Result;
use crate::loader::units::{Samples, growth, owned_views};
use crate::physical::SplitFileRef;

const MIB: u64 = 1 << 20;

/// `groups`: the rows and the bytes in the file of each unit.
fn units(groups: &[(u64, u64)]) -> Vec<LoaderUnit> {
    (0_u32..)
        .zip(groups)
        .map(|(group, (rows, bytes))| LoaderUnit {
            kind: UnitKind::ParquetRowGroup,
            file: SplitFileRef {
                store: StoreId::new("file://"),
                path: "t/a.parquet".into(),
                size: 1,
                version: VersionToken::Immutable,
                modified_micros: None,
            },
            group,
            bytes: 0..*bytes,
            group_rows: *rows,
            size: UnitSize::default(),
        })
        .collect()
}

/// The query reads every byte of a unit, and decoding adds none.
fn costs(units: &[LoaderUnit]) -> Vec<UnitCost> {
    units
        .iter()
        .map(|unit| UnitCost {
            stored: unit.bytes.end,
            ..UnitCost::default()
        })
        .collect()
}

/// Counts and measures `units` as a plan does.
async fn size_units(
    reader: &TextReader,
    units: &mut [LoaderUnit],
    costs: &[UnitCost],
    filtered: bool,
    at_once: usize,
    pool: Arc<dyn MemoryPool>,
) -> Result<()> {
    count_rows(reader, units, filtered, at_once, Arc::clone(&pool)).await?;
    measure_units(reader, units, costs, filtered, at_once, pool).await
}

fn pool(limit: u64) -> Arc<dyn MemoryPool> {
    TreePool::new(&MemoryConfig {
        limit: Some(usize::try_from(limit).unwrap()),
        spill_scratch_reserve: 0,
        resident_guard: false,
        quantum: 1,
        ..MemoryConfig::default()
    })
}

fn numbers(rows: u64) -> RecordBatch {
    let ids: Int64Array = (0..i64::try_from(rows).unwrap()).collect();
    RecordBatch::try_from_iter([("n", Arc::new(ids) as ArrayRef)]).unwrap()
}

/// Batches of 4,096 rows at most, whose every row is the same text of `len`
/// bytes, as a dictionary page gives them.
fn same_text(rows: u64, len: usize) -> Vec<Result<RecordBatch>> {
    let text = Buffer::from(vec![b'a'; len]);
    let view = ByteView::new(u32::try_from(len).unwrap(), b"aaaa").as_u128();
    let mut left = usize::try_from(rows).unwrap();
    let mut out = Vec::new();
    while left > 0 {
        let now = left.min(4096);
        left -= now;
        let views = ScalarBuffer::from(vec![view; now]);
        let array = StringViewArray::try_new(views, vec![text.clone()], None).unwrap();
        out.push(Ok(RecordBatch::try_from_iter([(
            "s",
            Arc::new(array) as ArrayRef,
        )])
        .unwrap()));
    }
    out
}

/// A query that gives a number a row and reads a text of `text[unit]` bytes.
#[derive(Debug, Default)]
struct TextReader {
    text: Vec<usize>,
    /// Units the query keeps no row of.
    dropped: Vec<u32>,
    /// The rows of each unit in pages the filter does not skip; all if `None`.
    scanned: Option<u64>,
    /// The query gives the text, not a number.
    gives_text: bool,
    /// Units whose columns were read.
    inputs: Mutex<Vec<u32>>,
    /// Reads made and not yet finished, and the most there were.
    open: Arc<AtomicUsize>,
    most: AtomicUsize,
}

impl UnitReader for TextReader {
    fn read(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        let open = self.open.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(open, Ordering::SeqCst);
        let counter = Arc::clone(&self.open);
        let rows = if self.dropped.contains(&unit.group) {
            0
        } else {
            unit.group_rows
        };
        if self.gives_text {
            return stream::iter(same_text(rows, self.text[unit.group as usize])).boxed();
        }
        stream::once(async move {
            tokio::task::yield_now().await;
            counter.fetch_sub(1, Ordering::SeqCst);
            Ok(numbers(rows))
        })
        .boxed()
    }

    fn read_inputs(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        self.inputs.lock().unwrap().push(unit.group);
        let rows = self.scanned.unwrap_or(unit.group_rows);
        stream::iter(same_text(rows, self.text[unit.group as usize])).boxed()
    }
}

/// 40,960 rows share one text of 256 KiB: copied for each row they would take
/// 10 GiB, counted for each batch 2.5 MiB.
#[tokio::test]
async fn a_text_many_rows_share_is_measured_once_and_not_copied() {
    let reader = TextReader {
        text: vec![256 << 10],
        ..TextReader::default()
    };
    for filtered in [false, true] {
        let mut units = units(&[(40_960, 256 << 10)]);
        let costs = costs(&units);
        size_units(&reader, &mut units, &costs, filtered, 1, pool(4 * MIB))
            .await
            .unwrap();
        let decoded = units[0].size.decoded_bytes;
        // The text, and a view of 16 bytes a row.
        let want = (256 << 10) + 16 * 40_960;
        assert!((want..want + want / 8).contains(&decoded), "{decoded}");
    }
}

/// One row of 1 MiB says nothing about the 100,000 short rows of another unit.
#[tokio::test]
async fn one_wide_row_does_not_raise_the_units_of_short_rows() {
    let reader = TextReader {
        text: vec![1 << 20, 16, 16],
        ..TextReader::default()
    };
    for filtered in [false, true] {
        let mut units = units(&[(1, MIB), (100_000, MIB / 4), (90_000, MIB / 4)]);
        let costs = costs(&units);
        size_units(&reader, &mut units, &costs, filtered, 2, pool(64 * MIB))
            .await
            .unwrap();
        let decoded: Vec<u64> = units.iter().map(|u| u.size.decoded_bytes).collect();
        assert!(decoded[0] >= MIB, "{decoded:?}");
        assert!(decoded[1..].iter().all(|d| *d < 4 * MIB), "{decoded:?}");
    }
}

/// The unit with the most rows and bytes is one the filter drops: nothing
/// reads it again, so its columns are not read to measure them.
#[tokio::test]
async fn a_unit_without_kept_rows_is_not_measured() {
    let reader = TextReader {
        text: vec![8 << 20, 16, 16],
        dropped: vec![0],
        ..TextReader::default()
    };
    let mut units = units(&[(5_000, 8 * MIB), (1_000, 100), (10, 200)]);
    let costs = costs(&units);
    size_units(&reader, &mut units, &costs, true, 1, pool(MIB))
        .await
        .unwrap();
    assert_eq!(*reader.inputs.lock().unwrap(), [1, 2]);
    assert_eq!(units[0].size.rows, 0);
}

#[tokio::test]
async fn no_more_reads_are_open_than_asked_for() {
    let reader = TextReader {
        text: vec![16; 50],
        ..TextReader::default()
    };
    let mut units = units(&[(10, 100); 50]);
    let costs = costs(&units);
    size_units(&reader, &mut units, &costs, true, 4, pool(MIB))
        .await
        .unwrap();
    assert!((1..=4).contains(&reader.most.load(Ordering::SeqCst)));
}

/// Text the query keeps is copied for each row. The unit with the most rows
/// has short text; the largest in the file repeats one long text, which its
/// shared buffers hide.
#[tokio::test]
async fn kept_text_is_measured_on_the_largest_unit_too() {
    let reader = TextReader {
        text: vec![16, 16 << 10],
        gives_text: true,
        ..TextReader::default()
    };
    let mut units = units(&[(5_000, 100), (1_000, 20_000)]);
    let costs = costs(&units);
    size_units(&reader, &mut units, &costs, false, 1, pool(64 * MIB))
        .await
        .unwrap();
    let size = units[1].size;
    assert!(size.bytes >= 1_000 * (16 << 10), "{size:?}");
    assert!(size.decoded_bytes >= size.bytes, "{size:?}");
    // The short text keeps its own size.
    assert!(units[0].size.bytes < MIB, "{:?}", units[0].size);
}

/// Three units hold as many bytes of a column the query only reads. Two of
/// them have one row, and the number they give is not as wide as the 100,000
/// numbers of the other.
#[tokio::test]
async fn a_wide_column_the_query_only_reads_makes_no_row_wider() {
    let reader = TextReader {
        text: vec![16; 3],
        ..TextReader::default()
    };
    let mut units = units(&[(100_000, 10 * MIB), (1, 9 * MIB), (1, 8 * MIB)]);
    let costs = costs(&units);
    size_units(&reader, &mut units, &costs, false, 1, pool(64 * MIB))
        .await
        .unwrap();
    assert!(units[0].size.bytes >= 800_000);
    for unit in &units[1..] {
        assert!((8..4096).contains(&unit.size.bytes), "{:?}", unit.size);
        assert!(unit.size.decoded_bytes >= 8 * MIB, "{:?}", unit.size);
    }
}

/// The filter skips all but 100 rows of each unit, which share one text of
/// 256 KiB: the other 99,900 rows would share it too.
#[tokio::test]
async fn a_text_the_read_rows_share_is_not_multiplied_by_the_skipped_ones() {
    let reader = TextReader {
        text: vec![256 << 10; 3],
        scanned: Some(100),
        ..TextReader::default()
    };
    let mut units = units(&[(100_000, MIB); 3]);
    let costs = costs(&units);
    size_units(&reader, &mut units, &costs, true, 1, pool(64 * MIB))
        .await
        .unwrap();
    assert_eq!(reader.inputs.lock().unwrap().len(), 1);
    // The text, and a view of 16 bytes a row of a unit that skips none.
    let most = units.iter().map(|u| u.size.decoded_bytes).max().unwrap();
    let want = (256 << 10) + 16 * 100_000;
    assert!((want..want + want / 8).contains(&most), "{most}");
}

/// The unit that is not measured has what its own scan reserves.
#[tokio::test]
async fn every_unit_covers_what_its_scan_reserves() {
    let reader = TextReader {
        text: vec![16; 2],
        ..TextReader::default()
    };
    let mut units = units(&[(1_000, 100), (999, 99)]);
    let costs = [3 * MIB, 5 * MIB].map(|decoding| UnitCost {
        stored: 100,
        decoding,
        ..UnitCost::default()
    });
    for filtered in [false, true] {
        size_units(&reader, &mut units, &costs, filtered, 1, pool(MIB))
            .await
            .unwrap();
        let decoded: Vec<u64> = units.iter().map(|u| u.size.decoded_bytes).collect();
        assert_eq!(decoded, [3 * MIB + 100, 5 * MIB + 100]);
    }
    let error = size_units(&reader, &mut units, &costs[..1], true, 1, pool(MIB)).await;
    assert!(error.is_err());
}

/// Long text compresses to fewer bytes than the short text of the other units,
/// so the unit that has it is none of the samples. Its decoded size gives it
/// away, or that the footer has none; the last unit has that from a column the query only reads.
#[tokio::test]
async fn long_text_outside_the_samples_is_measured() {
    let reader = TextReader {
        text: vec![16, 16, 16, 2 << 10, 16],
        gives_text: true,
        ..TextReader::default()
    };
    let mut units = units(&[
        (50_000, 100),
        (10_000, 200_000),
        (100, 10_000),
        (10_000, 1_500),
        (10_000, 1_500),
    ]);
    for decoded in [Some(20 * MIB), None] {
        let mut costs = costs(&units);
        for (cost, unit) in costs.iter_mut().zip(&units) {
            cost.decoded = Some(32 * unit.group_rows);
            cost.columns = vec![text_column("s", 16, unit.group_rows)];
        }
        costs[3].decoded = decoded;
        costs[4].decoded = decoded;
        size_units(&reader, &mut units, &costs, false, 1, pool(64 * MIB))
            .await
            .unwrap();
        assert!(units[3].size.bytes >= 10_000 * (2 << 10), "{units:?}");
        assert!(units[4].size.bytes < MIB, "{units:?}");
    }
}

/// The cost of a column of text, every value `len` bytes.
fn text_column(name: &str, len: u64, rows: u64) -> ColumnBytes {
    ColumnBytes {
        path: [name.to_owned()].into(),
        least: (16 + len.saturating_sub(12)) * rows,
        values: 16 * rows,
        text: len * rows,
        inline: len.min(12) * rows,
    }
}

/// The footer has a text once that the query gives several times. So text a
/// little longer than in the samples can make much longer rows, also where
/// another column has shorter text, where it no longer fits in the 16 bytes
/// every text has, or where a column of the result has text of two.
#[tokio::test]
async fn text_given_more_than_once_is_covered_in_units_not_read() {
    // The last unit has the fewest bytes in the file, so it is no sample.
    let groups = [(20_000, 2_000), (10_000, 100_000), (10_000, 900)];
    // The lengths in the result and in the columns `a` and `b` of the file.
    let aliases = |a: u64, b: u64| (vec![a, a, a, a, b], [a, b]);
    // Twice `coalesce(a, b)`, each null in every other row.
    let chosen = |len: u64| (vec![len, len], [len / 2, len - len / 2]);
    for (samples, last) in [
        (aliases(16, 16), aliases(16, 16)),
        (aliases(16, 16), aliases(40, 16)),
        (aliases(16, 16), aliases(200, 16)),
        (aliases(12, 12), aliases(13, 12)),
        (aliases(16, 200), aliases(200, 16)),
        (chosen(100), chosen(180)),
        (chosen(12), chosen(13)),
    ] {
        let lengths = [&samples, &samples, &last];
        // In small batches: an estimate has room for one of them.
        let batches: Vec<Vec<RecordBatch>> = groups
            .iter()
            .zip(lengths)
            .map(|(&(rows, _), (result, _))| {
                let columns = result.iter().enumerate().map(|(i, &len)| {
                    let text = "x".repeat(usize::try_from(len).unwrap());
                    let values = std::iter::repeat_n(text, 1_000);
                    let array = StringViewArray::from_iter_values(values);
                    (format!("c{i}"), Arc::new(array) as ArrayRef)
                });
                let batch = RecordBatch::try_from_iter(columns).unwrap();
                vec![batch; usize::try_from(rows / 1_000).unwrap()]
            })
            .collect();
        let taken: u64 = (batches[2].iter())
            .map(|b| owned_views(b.clone()).unwrap().get_array_memory_size() as u64)
            .sum();
        let mut units = units(&groups);
        let mut costs = costs(&units);
        for ((cost, unit), (_, [a, b])) in costs.iter_mut().zip(&units).zip(lengths) {
            let rows = unit.group_rows;
            cost.columns = vec![text_column("a", *a, rows), text_column("b", *b, rows)];
            cost.decoded = Some(cost.columns.iter().map(|c| c.values + c.text).sum());
        }
        let reader = BatchReader(batches);
        let pool = pool(64 * MIB);
        count_rows(&reader, &mut units, false, 1, Arc::clone(&pool))
            .await
            .unwrap();
        assert!(!Samples::of(&units, &costs).unwrap().each().contains(&2));
        measure_units(&reader, &mut units, &costs, false, 1, pool)
            .await
            .unwrap();
        let size = units[2].size;
        assert!(size.bytes >= taken, "{last:?}: {taken} {size:?}");
        assert!(size.bytes <= 2 * taken, "{last:?}: {taken} {size:?}");
    }
}

/// A unit with fewer values, each with more bytes, and one with more values,
/// each with fewer. Read as bytes the first takes more than the other, and read
/// as decimals of 16 bytes the second does.
#[test]
fn growth_has_more_values_and_longer_ones_apart() {
    const ROWS: u64 = 1_000;
    // Lists of values of `len` bytes, of which up to 12 need no place of their own.
    let cost = |values: u64, len: u64| {
        let text = if len > 12 { values * len } else { 0 };
        UnitCost {
            columns: vec![ColumnBytes {
                path: ["l".to_owned()].into(),
                values: 16 * values * ROWS,
                text: text * ROWS,
                least: (16 * values + text) * ROWS,
                inline: 0,
            }],
            ..UnitCost::default()
        }
    };
    let (short, long) = (cost(100, 5), cost(80, 16));
    let as_bytes = (80 * 32 - 100 * 16) * ROWS;
    let as_decimals = (100 - 80) * 16 * ROWS;
    assert!(growth(&short, ROWS, &long, ROWS) >= as_bytes);
    assert!(growth(&long, ROWS, &short, ROWS) >= as_decimals);
}

/// Both columns store 16 bytes a value. The decimals measured may have been read
/// in one byte each, so the query's other rows can have all 16 more.
#[test]
fn growth_has_all_the_bytes_that_are_not_sure() {
    const ROWS: u64 = 1_000;
    let cost = UnitCost {
        columns: vec![ColumnBytes {
            path: ["d".to_owned()].into(),
            values: 16 * ROWS,
            text: 16 * ROWS,
            least: 16 * ROWS,
            inline: 0,
        }],
        ..UnitCost::default()
    };
    assert!(growth(&cost, ROWS, &cost, ROWS) >= 16 * ROWS);
}

/// What a scan keeps to skip pages counts only for a query with a filter.
#[test]
fn a_cost_has_every_part_of_what_a_scan_holds() {
    let cost = UnitCost {
        stored: 1,
        decoded: Some(1_000),
        columns: Vec::new(),
        decoding: 20,
        gaps: 300,
        filtered_gaps: 600,
        probes: 10,
        rewritten: 4_000,
        page_skipping: 50_000,
    };
    assert_eq!(cost.reserved(false), 4_321);
    assert_eq!(cost.reserved(true), 54_621);
    // Freed before the columns are read, so the larger of the two.
    let probing = UnitCost {
        probes: 60_000,
        ..cost
    };
    assert_eq!(probing.reserved(false), 4_321);
    assert_eq!(probing.reserved(true), 60_000);
}

/// Gives `batches[unit]`.
#[derive(Debug)]
struct BatchReader(Vec<Vec<RecordBatch>>);

impl UnitReader for BatchReader {
    fn read(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        let batches = self.0[unit.group as usize].clone();
        stream::iter(batches.into_iter().map(Ok)).boxed()
    }

    fn read_inputs(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        self.read(unit)
    }
}

/// Booleans take a bit a row, and an array of them much more than its bits
/// when it has one row. The third unit has nulls, which the first lacks.
#[tokio::test]
async fn rows_of_one_width_cover_what_their_arrays_take() {
    let flags = |rows: usize, null: bool| {
        let array: BooleanArray = (0..rows)
            .map(|i| (!null || i % 2 == 0).then_some(true))
            .collect();
        RecordBatch::try_from_iter_with_nullable([("b", Arc::new(array) as ArrayRef, true)])
            .unwrap()
    };
    let batches = vec![
        flags(100_000, false),
        flags(1, false),
        flags(90_000, true),
        flags(1, false),
    ];
    let taken: Vec<u64> = batches
        .iter()
        .map(|b| b.get_array_memory_size() as u64)
        .collect();
    let mut units = units(&[(100_000, 13_000), (1, 10), (90_000, 12_000), (1, 10)]);
    let costs = costs(&units);
    let reader = BatchReader(batches.into_iter().map(|b| vec![b]).collect());
    let pool = pool(MIB);
    count_rows(&reader, &mut units, false, 2, Arc::clone(&pool))
        .await
        .unwrap();
    measure_units(&reader, &mut units, &costs, false, 2, pool)
        .await
        .unwrap();
    for (unit, taken) in units.iter().zip(taken) {
        assert!(unit.size.bytes >= taken, "{taken} {:?}", unit.size);
        assert!(unit.size.bytes <= 2 * taken, "{taken} {:?}", unit.size);
    }
}
