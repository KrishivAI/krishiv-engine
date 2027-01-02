// SPDX-License-Identifier: Apache-2.0
//! Tests of how the units of a plan are measured, over units held in memory.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_data::ByteView;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use krishiv_io::{StoreId, VersionToken};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::error::Result;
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
        stream::iter(same_text(unit.group_rows, self.text[unit.group as usize])).boxed()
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
        let mut units = units(&[(40_960, MIB)]);
        count_units(&reader, &mut units, filtered, 1, pool(4 * MIB))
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
        count_units(&reader, &mut units, filtered, 2, pool(64 * MIB))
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
    count_units(&reader, &mut units, true, 1, pool(MIB))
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
    count_units(&reader, &mut units, true, 4, pool(MIB))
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
    count_units(&reader, &mut units, false, 1, pool(64 * MIB))
        .await
        .unwrap();
    let size = units[1].size;
    assert!(size.bytes >= 1_000 * (16 << 10), "{size:?}");
    assert!(size.decoded_bytes >= size.bytes, "{size:?}");
    // The short text keeps its own size.
    assert!(units[0].size.bytes < MIB, "{:?}", units[0].size);
}
