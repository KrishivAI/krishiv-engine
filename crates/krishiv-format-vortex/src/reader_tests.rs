// SPDX-License-Identifier: Apache-2.0
//! The decoder driven by hand over files Vortex wrote at the pin.
#![cfg(feature = "vortex")]

use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::{ListBuilder, TimestampNanosecondBuilder, UInt8Builder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Int64Array, RecordBatch, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use krishiv_common::error::ErrorClass;
use krishiv_io::{
    ByteRange, ColumnPath, Decoder, FileFormat, FileMetadata, FormatError, FormatResult,
    ROW_INDEX_COLUMN, RowSelection, ScanRequest, Step, UnitPlan,
};

use crate::reader::{BATCH_ROWS, VortexDecoder};
use crate::tests::{Env, batch, vortex_file};
use crate::{VortexFormat, VortexMetadata};

pub(crate) struct Opened {
    pub(crate) bytes: Bytes,
    pub(crate) meta: Arc<VortexMetadata>,
}

/// What a drained decoder did.
pub(crate) struct Drained {
    pub(crate) batches: Vec<RecordBatch>,
    reads: usize,
}

impl Opened {
    pub(crate) fn new(bytes: Vec<u8>) -> Self {
        let env = Env::new();
        let file = env.put("a.vortex", bytes.clone());
        let meta = env.read(&file).unwrap();
        Self {
            bytes: bytes.into(),
            meta,
        }
    }

    pub(crate) fn request(&self, columns: &[&str]) -> ScanRequest {
        let projection = columns.iter().map(|c| ColumnPath::new(*c)).collect();
        ScanRequest::new(self.meta.schema(), projection)
    }

    pub(crate) fn decoder(&self, req: &ScanRequest) -> VortexDecoder {
        VortexDecoder::new(&self.meta, self.plan(req), req).unwrap()
    }

    fn plan(&self, req: &ScanRequest) -> UnitPlan {
        let whole = ByteRange::new(0, self.bytes.len() as u64);
        VortexFormat
            .plan_units(self.meta.as_ref(), &whole, req)
            .unwrap()
    }

    /// The plan and the request of a read of `columns`.
    pub(crate) fn planned(&self, columns: &[&str]) -> (UnitPlan, ScanRequest) {
        let req = self.request(columns);
        (self.plan(&req), req)
    }

    /// The file's bytes at `ranges`, as a decoder is pushed them.
    pub(crate) fn data(&self, ranges: Vec<Range<u64>>) -> Vec<(Range<u64>, Bytes)> {
        let data = ranges.into_iter().map(|r| {
            let at = usize::try_from(r.start).unwrap()..usize::try_from(r.end).unwrap();
            (r, self.bytes.slice(at))
        });
        data.collect()
    }

    pub(crate) fn drain(&self, req: &ScanRequest) -> FormatResult<Drained> {
        let mut decoder = self.decoder(req);
        let mut out = Drained {
            batches: Vec::new(),
            reads: 0,
        };
        loop {
            match decoder.step()? {
                Step::Done => break,
                Step::Batch(b) => out.batches.push(b),
                Step::NeedData(ranges) => {
                    out.reads += ranges.len();
                    decoder.push(self.data(ranges))?;
                }
                _ => panic!("a step this test does not know"),
            }
        }
        assert_eq!(decoder.buffered_bytes(), 0);
        Ok(out)
    }

    pub(crate) fn rows(&self, req: &ScanRequest) -> RecordBatch {
        let batches = self.drain(req).unwrap().batches;
        concat_batches(&batches[0].schema(), &batches).unwrap()
    }
}

const ROWS: i64 = 50_000;

#[test]
fn every_row_comes_back_in_order_in_bounded_batches() {
    let f = Opened::new(vortex_file(&batch(ROWS)));
    let out = f.drain(&f.request(&["id", "name"])).unwrap();
    assert!(
        out.batches
            .iter()
            .all(|b| b.num_rows() as u64 <= BATCH_ROWS)
    );
    assert!(out.reads > 0);
    let all = concat_batches(&out.batches[0].schema(), &out.batches).unwrap();
    assert_eq!(all.schema().as_ref(), f.meta.schema().as_ref());
    let ids = all.column(0).as_primitive::<Int64Type>();
    assert!(ids.values().iter().copied().eq(0..ROWS));
    let names = all.column(1).as_string_view();
    for (i, name) in (0..ROWS).zip(names) {
        assert_eq!(
            name.map(str::to_owned),
            (i % 3 != 0).then(|| format!("name {i}"))
        );
    }
}

#[test]
fn a_projection_keeps_its_order_and_reads_less() {
    let f = Opened::new(vortex_file(&batch(ROWS)));
    let swapped = f.rows(&f.request(&["name", "id"]));
    assert_eq!(swapped.schema().field(0).name(), "name");
    assert_eq!(swapped.schema().field(1).name(), "id");
    let all = f.drain(&f.request(&["id", "name"])).unwrap();
    let one = f.drain(&f.request(&["id"])).unwrap();
    assert_eq!(one.batches[0].num_columns(), 1);
    assert!(one.reads < all.reads, "{} of {}", one.reads, all.reads);
}

#[test]
fn no_columns_count_the_rows_without_a_read() {
    let f = Opened::new(vortex_file(&batch(ROWS)));
    let out = f.drain(&f.request(&[])).unwrap();
    assert_eq!(out.reads, 0);
    let rows: usize = out.batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(i64::try_from(rows).unwrap(), ROWS);
}

#[test]
fn a_selection_returns_its_rows_with_their_file_row_numbers() {
    let f = Opened::new(vortex_file(&batch(ROWS)));
    let mut req = f.request(&["id"]);
    req.selection = Some(RowSelection::from_ranges([
        3..5,
        4095..4098,
        49_999..50_000,
    ]));
    req.metadata_cols.row_index = true;
    let got = f.rows(&req);
    let want = [3, 4, 4095, 4096, 4097, 49_999];
    assert_eq!(got.column(0).as_primitive::<Int64Type>().values(), &want);
    assert_eq!(got.schema().field(1).name(), ROW_INDEX_COLUMN);
    assert_eq!(got.column(1).as_primitive::<Int64Type>().values(), &want);

    req.selection = Some(RowSelection::from_ranges(std::iter::empty()));
    let none = f.drain(&req).unwrap();
    assert!(none.batches.is_empty());
    assert_eq!(none.reads, 0);
}

#[test]
fn every_row_split_belongs_to_exactly_one_file_split() {
    let f = Opened::new(vortex_file(&batch(200_000)));
    let req = f.request(&["id"]);
    let size = f.bytes.len() as u64;
    let mut owned = Vec::new();
    for i in 0..7 {
        let split = ByteRange::new(size * i / 7, size * (i + 1) / 7);
        let plan = VortexFormat
            .plan_units(f.meta.as_ref(), &split, &req)
            .unwrap();
        owned.extend(plan.units.iter().map(|u| u.first_row..u.first_row + u.rows));
    }
    assert_eq!(owned, f.meta.splits);
}

#[test]
fn small_decimals_come_back_as_the_engine_carries_them() {
    let small = Decimal128Array::from(vec![Some(12_345), None, Some(-1)])
        .with_precision_and_scale(10, 2)
        .unwrap();
    let wide = Decimal128Array::from(vec![Some(i128::from(i64::MAX) * 4), Some(0), None])
        .with_precision_and_scale(30, 3)
        .unwrap();
    let schema = Schema::new(vec![
        Field::new("small", DataType::Decimal128(10, 2), true),
        Field::new("wide", DataType::Decimal128(30, 3), true),
    ]);
    let input =
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(small), Arc::new(wide)]).unwrap();
    let f = Opened::new(vortex_file(&input));
    let got = f.rows(&f.request(&["small", "wide"]));
    assert_eq!(
        got.schema().field(0).data_type(),
        &DataType::Decimal64(10, 2)
    );
    assert_eq!(
        got.schema().field(1).data_type(),
        &DataType::Decimal128(30, 3)
    );
    let small = got
        .column(0)
        .as_primitive::<arrow_array::types::Decimal64Type>();
    assert_eq!(
        small.iter().collect::<Vec<_>>(),
        [Some(12_345), None, Some(-1)]
    );
    assert_eq!(got.column(1).as_ref(), input.column(1).as_ref());
}

/// A Vortex file of `columns` as one batch.
fn file_of(columns: &[(&str, ArrayRef)]) -> Opened {
    let input = RecordBatch::try_from_iter_with_nullable(
        columns.iter().map(|(name, a)| (*name, Arc::clone(a), true)),
    )
    .unwrap();
    Opened::new(vortex_file(&input))
}

/// `columns` as one batch, in and out of a Vortex file.
fn through_a_file(columns: &[(&str, ArrayRef)]) -> RecordBatch {
    let names: Vec<&str> = columns.iter().map(|(name, _)| *name).collect();
    let f = file_of(columns);
    let batches = f.drain(&f.request(&names)).unwrap().batches;
    assert_eq!(batches[0].schema().fields(), f.meta.schema().fields());
    concat_batches(&batches[0].schema(), &batches).unwrap()
}

/// vortex-spark reads none of these; the file's other columns still read.
#[test]
fn types_spark_cannot_read_are_refused_by_column() {
    let unsigned: ArrayRef = Arc::new(UInt32Array::from(vec![Some(u32::MAX), None]));
    let mut list = ListBuilder::new(UInt8Builder::new());
    list.append_value([Some(u8::MAX), None]);
    list.append_null();
    let field = Arc::new(Field::new("u", DataType::UInt64, true));
    let inner: ArrayRef = Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(1)]));
    let row = StructArray::new(
        vec![field].into(),
        vec![inner],
        Some(vec![true, false].into()),
    );
    let f = file_of(&[
        ("id", Arc::new(Int64Array::from(vec![1, 2]))),
        ("u", unsigned),
        ("l", Arc::new(list.finish())),
        ("s", Arc::new(row)),
    ]);
    for (name, dt) in [("u", "UInt32"), ("l", "UInt8"), ("s", "UInt64")] {
        let (plan, req) = f.planned(&["id", name]);
        let Err(FormatError::Failed(e)) = VortexDecoder::new(&f.meta, plan, &req) else {
            panic!("{name} was read");
        };
        assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
        let text = e.to_string();
        assert!(
            text.contains(&format!("the type {dt} of the column `{name}`")),
            "{text}"
        );
    }
    let ids = f.drain(&f.request(&["id"])).unwrap().batches;
    assert_eq!(ids.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
}

/// Before 1970 as well, where Arrow's cast would round up.
#[test]
fn nanoseconds_are_rounded_down_at_any_depth() {
    let nanos =
        || TimestampNanosecondArray::from(vec![Some(-1), Some(1_999), None, Some(i64::MIN)]);
    let micros = TimestampMicrosecondArray::from(vec![
        Some(-1),
        Some(1),
        None,
        Some(i64::MIN.div_euclid(1_000)),
    ]);
    let field = Arc::new(Field::new("t", nanos().data_type().clone(), true));
    let row = StructArray::new(
        vec![field].into(),
        vec![Arc::new(nanos()) as ArrayRef],
        None,
    );
    let mut list = ListBuilder::new(TimestampNanosecondBuilder::new());
    for value in &nanos() {
        list.append_value([value]);
    }
    let got = through_a_file(&[
        ("t", Arc::new(nanos())),
        ("s", Arc::new(row)),
        ("l", Arc::new(list.finish())),
    ]);
    let within = [
        Arc::clone(got.column(0)),
        Arc::clone(got.column(1).as_struct().column(0)),
        Arc::clone(got.column(2).as_list::<i32>().values()),
    ];
    for (i, column) in within.iter().enumerate() {
        assert_eq!(
            column.as_primitive::<TimestampMicrosecondType>(),
            &micros,
            "column {i}"
        );
    }
}

#[test]
fn coarse_timestamps_become_microseconds() {
    let got = through_a_file(&[
        (
            "s",
            Arc::new(TimestampSecondArray::from(vec![Some(-2), None])),
        ),
        (
            "ms",
            Arc::new(TimestampMillisecondArray::from(vec![Some(-2), None]).with_timezone("UTC")),
        ),
    ]);
    let seconds: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
        Some(-2_000_000),
        None,
    ]));
    let millis: ArrayRef =
        Arc::new(TimestampMicrosecondArray::from(vec![Some(-2_000), None]).with_timezone("UTC"));
    assert_eq!(got.column(0), &seconds);
    assert_eq!(got.column(1), &millis);
}

#[test]
fn a_timestamp_past_the_microsecond_range_is_an_error_not_a_null() {
    let far = TimestampMillisecondArray::from(vec![i64::MAX / 10]);
    let f = file_of(&[("t", Arc::new(far))]);
    let got = f.drain(&f.request(&["t"])).map(|d| d.batches);
    assert!(matches!(got, Err(FormatError::Corrupt(_))), "{got:?}");
}

/// `bytes` with every `id` renamed to `renamed`, of the same length.
fn renamed(bytes: &[u8], id: &str, renamed: &str) -> Option<Vec<u8>> {
    assert_eq!(id.len(), renamed.len());
    let mut out = bytes.to_vec();
    let at: Vec<usize> = bytes
        .windows(id.len())
        .enumerate()
        .filter_map(|(i, w)| (w == id.as_bytes()).then_some(i))
        .collect();
    for i in &at {
        out[*i..i + id.len()].copy_from_slice(renamed.as_bytes());
    }
    (!at.is_empty()).then_some(out)
}

fn names_encoding(e: &FormatError, id: &str) -> bool {
    matches!(e, FormatError::Failed(cause) if cause.to_string().contains(id))
}

#[test]
fn an_unknown_layout_encoding_is_named() {
    let bytes = vortex_file(&batch(3000));
    let bytes = renamed(&bytes, "vortex.flat", "vortex.flax").unwrap();
    let env = Env::new();
    let file = env.put("a.vortex", bytes);
    let e = env.read(&file).err().unwrap();
    assert!(names_encoding(&e, "vortex.flax"), "{e:?}");
}

/// The footer lists the array encodings, so the file opens; reading a chunk
/// that uses the unknown one fails.
#[test]
fn an_unknown_array_encoding_is_named() {
    let good = vortex_file(&batch(3000));
    let mut named = 0;
    for (id, unknown) in [
        ("fastlanes.bitpacked", "fastlanes.bitpackex"),
        ("vortex.sequence", "vortex.sequencx"),
        ("vortex.primitive", "vortex.primitivx"),
        ("vortex.fsst", "vortex.fssx"),
        ("vortex.varbinview", "vortex.varbinviex"),
    ] {
        let Some(bytes) = renamed(&good, id, unknown) else {
            continue;
        };
        let f = Opened::new(bytes);
        match f.drain(&f.request(&["id", "name"])) {
            // Listed in the footer, used by no chunk.
            Ok(_) => {}
            Err(e) => {
                assert!(names_encoding(&e, unknown), "{id}: {e:?}");
                named += 1;
            }
        }
    }
    assert!(named > 0);
}

/// Flipped bytes in the data either decode or fail with a typed error; they
/// never panic, hang or change the number of rows.
#[test]
fn flipped_data_bytes_never_escape_as_a_panic() {
    let good = vortex_file(&batch(3000));
    let f = Opened::new(good.clone());
    let req = f.request(&["id", "name"]);
    let last = f.meta.footer.segment_map().iter().map(|s| s.offset).max();
    let end = usize::try_from(last.unwrap()).unwrap();
    for at in (0..end).step_by((end / 200).max(1)) {
        let mut bytes = good.clone();
        bytes[at] ^= 0xff;
        let bad = Opened {
            bytes: bytes.into(),
            meta: Arc::clone(&f.meta),
        };
        match bad.drain(&req) {
            Ok(out) => {
                let rows: usize = out.batches.iter().map(RecordBatch::num_rows).sum();
                assert_eq!(rows, 3000, "byte {at}");
            }
            Err(FormatError::Corrupt(_)) => {}
            Err(e) => panic!("byte {at}: {e:?}"),
        }
    }
}

#[test]
fn an_empty_file_has_no_units() {
    let empty = RecordBatch::try_from_iter([(
        "a",
        Arc::new(Int64Array::from(Vec::<i64>::new())) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let f = Opened::new(vortex_file(&empty));
    assert!(f.drain(&f.request(&["a"])).unwrap().batches.is_empty());
}
