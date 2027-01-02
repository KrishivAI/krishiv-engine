// SPDX-License-Identifier: Apache-2.0
//! What [`unit_costs`] says of Parquet row groups against what a scan of them
//! holds.

use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, FixedSizeBinaryBuilder, LargeListBuilder, ListBuilder, UInt32Builder,
};
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

use super::ParquetFormat;
use super::tests::{Env, write};
use crate::request::ColumnPath;
use crate::{
    ByteRange, FileFormat, FileRef, MetadataNeeds, ScanRequest, Step, UnitCost, unit_costs,
};

/// The costs of every row group of `file` for the columns `names`, all if empty.
fn costs(env: &Env, file: &FileRef, names: &[&str]) -> Vec<UnitCost> {
    costs_with(env, file, names, &[])
}

fn costs_with(env: &Env, file: &FileRef, names: &[&str], o: &[(&str, &str)]) -> Vec<UnitCost> {
    let o = env.options(o);
    let meta = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, file, MetadataNeeds::default(), &o),
        )
        .unwrap();
    let mut req = ScanRequest::all(meta.schema());
    if !names.is_empty() {
        req.projection = names.iter().map(|n| ColumnPath::new(*n)).collect();
    }
    let costs = unit_costs(&env.io, &ParquetFormat, file, &req, &o);
    let costs = env.rt.block_on(costs).unwrap();
    costs.into_iter().map(|(_, cost)| cost).collect()
}

/// Two small columns beside a large one: a read of both takes the large one
/// along, and the scan reserves it.
#[test]
fn a_cost_has_the_bytes_between_the_columns() {
    // Less than the 64 KiB a read of a local file may waste.
    const WIDE: usize = 40_000;
    let env = Env::new();
    let small: ArrayRef = Arc::new(Int32Array::from_iter_values(0..100));
    let wide: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..100).map(|i| format!("{i:02}").repeat(WIDE / 200)),
    ));
    let batch = RecordBatch::try_from_iter([
        ("a", Arc::clone(&small)),
        ("wide", wide),
        ("b", Arc::clone(&small)),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .build();
    let file = env.put("gap.parquet", write(&[batch], props));

    let both = costs(&env, &file, &["a", "b"]).remove(0);
    assert!(both.stored < 8 << 10, "{both:?}");
    assert!(both.gaps >= WIDE as u64, "{both:?}");
    assert!(both.reserved(false) >= both.stored + both.gaps, "{both:?}");
    let one = costs(&env, &file, &["a"]).remove(0);
    assert_eq!(one.gaps, 0, "{one:?}");
}

/// A filter on the small columns reads their dictionaries before the columns,
/// in one request with what lies between them, whatever the settings cut off
/// the request for the whole columns.
#[test]
fn a_filtered_cost_has_the_requests_before_the_columns() {
    const WIDE: usize = 40_000;
    let env = Env::new();
    let small: ArrayRef = Arc::new(Int32Array::from_iter_values((0..100).map(|i| i % 4)));
    let wide: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..100).map(|i| format!("{i:02}").repeat(WIDE / 200)),
    ));
    let batch = RecordBatch::try_from_iter([
        ("a", Arc::clone(&small)),
        ("wide", wide),
        ("b", Arc::clone(&small)),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .build();
    let file = env.put("probe.parquet", write(&[batch], props));
    let all = costs(&env, &file, &["a", "b"]).remove(0);
    assert!(all.probes >= WIDE as u64, "{all:?}");
    assert!(all.filtered_gaps >= all.gaps, "{all:?}");
    assert!(all.reserved(true) >= all.probes, "{all:?}");
    let off = [
        ("pageIndex", "false"),
        ("bloomFilter", "false"),
        ("dictionaryFilter", "false"),
    ];
    let none = costs_with(&env, &file, &["a", "b"], &off).remove(0);
    assert_eq!(none.probes, 0, "{none:?}");
}

/// The gaps of a part of the ranges, which one request for all of them would
/// not have.
#[test]
fn the_gap_limit_covers_every_part_of_the_ranges() {
    let env = Env::new();
    let file = env.put("any.parquet", vec![0; 16]);
    // The second gap is too wide for any request, the others are not.
    let ranges = [
        0..100,
        30_100..30_200,
        9_000_000..9_000_100,
        9_040_100..9_040_200,
    ];
    let most = env.io.gap_limit(&file, &ranges);
    assert_eq!(most, 30_000 + 40_000);
    for part in 0..16_usize {
        let part: Vec<_> = (ranges.iter().enumerate())
            .filter(|(i, _)| part & (1 << i) != 0)
            .map(|(_, r)| r.clone())
            .collect();
        let held: u64 = part.iter().map(|r| r.end - r.start).sum();
        let gaps = env.io.request_bytes(&file, &part) - held;
        assert!(gaps <= most, "{part:?}: {gaps}");
    }
    assert_eq!(env.io.gap_limit(&file, &[]), 0);
}

/// The copy of the footer is made only to skip pages: not with the option off,
/// and not for a file without an offset index.
#[test]
fn a_cost_has_the_footer_copy_only_if_pages_can_be_skipped() {
    let env = Env::new();
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..100));
    let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
    let indexed = env.put(
        "indexed.parquet",
        write(
            std::slice::from_ref(&batch),
            WriterProperties::builder().build(),
        ),
    );
    assert!(costs(&env, &indexed, &[])[0].page_skipping > 0);
    let off = [("pageIndex", "false")];
    assert_eq!(costs_with(&env, &indexed, &[], &off)[0].page_skipping, 0);
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .set_offset_index_disabled(true)
        .build();
    let plain = env.put("plain.parquet", write(&[batch], props));
    assert_eq!(costs(&env, &plain, &[])[0].page_skipping, 0);
}

/// A dictionary has a repeated text once. The size statistics count it for
/// every row; without them the footer does not say how long the text is.
#[test]
fn a_cost_has_a_repeated_text_for_every_row_or_no_size() {
    let env = Env::new();
    let text: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(8 << 10); 1_000]));
    let batch = RecordBatch::try_from_iter([("s", text)]).unwrap();
    let file = |name: &str, statistics| {
        let props = WriterProperties::builder()
            .set_statistics_enabled(statistics)
            .build();
        env.put(name, write(std::slice::from_ref(&batch), props))
    };
    let with = costs(&env, &file("with.parquet", EnabledStatistics::Page), &[]).remove(0);
    assert!(with.stored < 64 << 10, "{with:?}");
    assert!(with.decoded.unwrap() >= 1_000 * (8 << 10), "{with:?}");
    let without = costs(&env, &file("without.parquet", EnabledStatistics::None), &[]).remove(0);
    assert_eq!(without.decoded, None, "{without:?}");
}

/// Text that compresses well is small in the file and not in the cost.
#[test]
fn a_cost_has_the_decoded_size_of_its_columns_only() {
    let env = Env::new();
    let batch = RecordBatch::try_from_iter([
        (
            "a",
            Arc::new(Int32Array::from_iter_values(0..100)) as ArrayRef,
        ),
        (
            "text",
            Arc::new(StringArray::from_iter_values(
                (0..100).map(|i| format!("{i} {}", "x".repeat(4 << 10))),
            )),
        ),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let file = env.put("text.parquet", write(&[batch], props));
    let text = costs(&env, &file, &["text"]).remove(0);
    let decoded = text.decoded.unwrap();
    assert!(decoded >= 100 * (4 << 10), "{text:?}");
    assert!(text.stored < decoded / 4, "{text:?}");
    let a = costs(&env, &file, &["a"]).remove(0);
    assert!((400..4 << 10).contains(&a.decoded.unwrap()), "{a:?}");
}

/// A chunk of LZO is decompressed into a chunk of its own first. The decoder
/// has all of them, and the scratch for the largest, when it asks for the
/// memory of the last one.
#[test]
fn a_cost_has_the_chunks_lzo_is_rewritten_to() {
    let env = Env::new();
    let fixture = |name: &str| {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/parquet/lzo/"
        );
        std::fs::read(format!("{dir}{name}")).unwrap()
    };
    let plain = env.put("p.parquet", fixture("groups.uncompressed.parquet"));
    assert!(costs(&env, &plain, &[]).iter().all(|c| c.rewritten == 0));

    let file = env.put("l.parquet", fixture("groups.lzo.parquet"));
    let costs = costs(&env, &file, &[]);
    assert!(costs.len() > 1);
    let o = env.options(&[]);
    let meta = env
        .io
        .read_metadata(&ParquetFormat, &file, MetadataNeeds::default(), &o);
    let meta = env.rt.block_on(meta).unwrap();
    let req = ScanRequest::all(meta.schema());
    let planned = ParquetFormat
        .plan_units(meta.as_ref(), &ByteRange::whole(file.size), &req)
        .unwrap();
    for (unit, cost) in planned.units.into_iter().zip(costs) {
        let alone = crate::UnitPlan {
            units: vec![unit],
            owned: 1,
            pruned_by_statistics: 0,
        };
        let open = ParquetFormat.open(&env.io, Arc::clone(&meta), alone, &req, &o);
        let mut d = env.rt.block_on(open).unwrap();
        let mut most = 0;
        loop {
            match d.step().unwrap() {
                Step::NeedData(ranges) => {
                    if ranges.is_empty() {
                        most = most.max(d.buffered_bytes() + d.next_decode_bytes());
                    }
                    let data = env.rt.block_on(env.io.get_ranges(&file, &ranges)).unwrap();
                    d.push(ranges.into_iter().zip(data).collect()).unwrap();
                }
                Step::Batch(_) => {}
                Step::Done => break,
            }
        }
        assert!(cost.rewritten > 0 && most > 0);
        assert!(most as u64 <= cost.reserved(false), "{most} {cost:?}");
    }
}

/// Every list has an end to keep, also one inside another list.
#[test]
fn a_cost_has_the_ends_of_lists_in_lists() {
    const ROWS: usize = 50;
    const INNER: usize = 200;
    let env = Env::new();
    let mut lists = ListBuilder::new(ListBuilder::new(BooleanBuilder::new()));
    for _ in 0..ROWS {
        for _ in 0..INNER {
            lists.values().values().append_value(true);
            lists.values().append(true);
        }
        lists.append(true);
    }
    let batch = RecordBatch::try_from_iter([("l", Arc::new(lists.finish()) as ArrayRef)]).unwrap();
    for statistics in [EnabledStatistics::Page, EnabledStatistics::None] {
        let props = WriterProperties::builder()
            .set_statistics_enabled(statistics)
            .build();
        let file = env.put("lists.parquet", write(std::slice::from_ref(&batch), props));
        let decoded = costs(&env, &file, &[])[0].decoded.unwrap();
        let ends = (4 * ROWS * INNER) as u64;
        assert!((ends..2 * ends).contains(&decoded), "{decoded} {ends}");
    }
}

/// A probed dictionary is kept, and the read of the rest of its column and the
/// column before it can take it along once more.
#[test]
fn a_filtered_cost_has_a_kept_dictionary_twice() {
    let env = Env::new();
    let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..4_000));
    // 20 texts of 1,000 bytes, which only the dictionary has.
    let b: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..4_000).map(|i| format!("{:02}", i % 20).repeat(500)),
    ));
    let batch = RecordBatch::try_from_iter([("a", a), ("b", b)]).unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .build();
    let file = env.put("kept.parquet", write(&[batch], props));
    let both = costs(&env, &file, &["a", "b"]).remove(0);
    assert_eq!(both.gaps, 0, "{both:?}");
    assert!(both.filtered_gaps >= 20_000, "{both:?}");
    // No column is before it, so no request takes it along.
    let b = costs(&env, &file, &["b"]).remove(0);
    assert_eq!(b.filtered_gaps, 0, "{b:?}");
    let off = [("dictionaryFilter", "false")];
    let off = costs_with(&env, &file, &["a", "b"], &off).remove(0);
    assert_eq!(off.filtered_gaps, 0, "{off:?}");
}

/// The gap before the column and its dictionary are together more than one
/// request may waste, so none has both.
#[test]
fn a_filtered_cost_has_no_dictionary_too_far_from_the_columns() {
    let env = Env::new();
    let few: ArrayRef = Arc::new(Int32Array::from_iter_values((0..4_000).map(|i| i % 4)));
    let text = |distinct: usize, len: usize| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(
            (0..4_000).map(|i| format!("{:04}", i % distinct).repeat(len / 4)),
        ))
    };
    // A column of 100,000 bytes between them, more than the 64 KiB allowed.
    let batch = RecordBatch::try_from_iter([
        ("a", few),
        ("between", text(100, 1_000)),
        ("b", text(20, 1_000)),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .build();
    let file = env.put("far.parquet", write(&[batch], props));
    let far = costs(&env, &file, &["a", "b"]).remove(0);
    assert_eq!(far.filtered_gaps, 0, "{far:?}");
}

/// The ends in a large list take 8 bytes.
#[test]
fn a_cost_has_the_ends_of_large_lists() {
    const ROWS: usize = 50;
    const INNER: usize = 200;
    let env = Env::new();
    let mut lists = LargeListBuilder::new(LargeListBuilder::new(BooleanBuilder::new()));
    for _ in 0..ROWS {
        for _ in 0..INNER {
            lists.values().values().append_value(true);
            lists.values().append(true);
        }
        lists.append(true);
    }
    let batch = RecordBatch::try_from_iter([("l", Arc::new(lists.finish()) as ArrayRef)]).unwrap();
    let file = env.put("large.parquet", write(&[batch], WriterProperties::new()));
    let decoded = costs(&env, &file, &[])[0].decoded.unwrap();
    let ends = (8 * ROWS * INNER) as u64;
    assert!((ends..2 * ends).contains(&decoded), "{decoded} {ends}");
}

/// Each column of text or lists has its own bytes, and short text may take
/// none besides the 16 of each value.
#[test]
fn a_cost_has_the_bytes_of_each_text_column() {
    let env = Env::new();
    let text = |len: usize| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(
            (0..1_000).map(|i| format!("{i:04}").repeat(len / 4)),
        ))
    };
    let n: ArrayRef = Arc::new(Int32Array::from_iter_values(0..1_000));
    let batch = RecordBatch::try_from_iter([("n", n), ("a", text(12)), ("b", text(200))]).unwrap();
    let file = env.put("each.parquet", write(&[batch], WriterProperties::new()));
    let columns = costs(&env, &file, &[]).remove(0).columns;
    let names: Vec<&str> = columns.iter().map(|c| c.path[0].as_str()).collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(columns[0].least, 16_000);
    assert_eq!(columns[0].text, 12_000);
    assert!((16_000..17_000).contains(&columns[0].values), "{columns:?}");
    assert_eq!(columns[1].least, 204_000);
    assert_eq!(columns[1].text, 200_000);
}

/// Without size statistics the footer has the bytes of the pages, which are
/// more than the text, so no text is sure.
#[test]
fn a_cost_has_no_sure_text_without_its_length() {
    let env = Env::new();
    let text = StringArray::from_iter_values((0..1_000).map(|i| format!("{i:012}")));
    let batch = RecordBatch::try_from_iter([("a", Arc::new(text) as ArrayRef)]).unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_data_page_row_count_limit(1)
        .set_write_batch_size(1)
        .build();
    let file = env.put("pages.parquet", write(&[batch], props));
    let columns = costs(&env, &file, &[]).remove(0).columns;
    assert_eq!(columns[0].least, 16_000);
    // More than 12 bytes and the length a value: the headers.
    assert!(columns[0].text > 17_000, "{columns:?}");
}

/// Unsigned numbers are read as the next wider type. A schema given for the
/// read can make those in a list wider still, so they have room for any.
#[test]
fn a_cost_has_the_width_numbers_are_read_with() {
    let env = Env::new();
    let mut lists = ListBuilder::new(UInt32Builder::new());
    for _ in 0..100 {
        lists.append_value((0..50).map(Some));
    }
    let batch = RecordBatch::try_from_iter([("l", Arc::new(lists.finish()) as ArrayRef)]).unwrap();
    let file = env.put("wide.parquet", write(&[batch], WriterProperties::new()));
    let cost = costs(&env, &file, &[]).remove(0);
    let decoded = cost.decoded.unwrap();
    assert!((40_000..43_000).contains(&decoded), "{cost:?}");
    // A list may have no item and still count as a value.
    assert_eq!(cost.columns[0].least, 16 * (5_000 - 100));
    assert!(
        (80_000..83_000).contains(&cost.columns[0].values),
        "{cost:?}"
    );
    assert_eq!(cost.columns[0].text, 0);
}

/// Bytes of one length can be read as `binary`, which keeps those of more than
/// 12 bytes outside the 16 of each value. A null has none.
#[test]
fn a_cost_has_the_bytes_of_values_of_one_length() {
    let env = Env::new();
    let column = |len: i32, list: bool| {
        let mut lists = ListBuilder::new(FixedSizeBinaryBuilder::new(len));
        for _ in 0..1_000 {
            let value = vec![7; usize::try_from(len).unwrap()];
            lists.values().append_value(value).unwrap();
            lists.values().append_null();
            lists.append(true);
        }
        let lists = lists.finish();
        let array: ArrayRef = if list {
            Arc::new(lists)
        } else {
            Arc::clone(lists.values())
        };
        let batch = RecordBatch::try_from_iter([("b", array)]).unwrap();
        let name = format!("bytes-{len}-{list}.parquet");
        let file = env.put(&name, write(&[batch], WriterProperties::new()));
        costs(&env, &file, &[]).remove(0).columns.remove(0)
    };
    for list in [false, true] {
        let (short, long) = (column(1, list), column(16, list));
        assert_eq!((short.text, long.text), (0, 16_000));
        assert_eq!(short.values, long.values);
        assert_eq!(long.least - short.least, 16_000);
    }
}

/// A decimal can be stored with bytes that only repeat its sign and that
/// `binary` leaves out, so none of its bytes are sure. Plain bytes are all read.
#[test]
fn a_cost_has_no_sure_bytes_for_decimals_of_any_length() {
    use arrow_array::cast::AsArray;
    use parquet::data_type::{ByteArray, ByteArrayType};
    let env = Env::new();
    let message = "message m { required binary d (DECIMAL(38,0)); required binary b; }";
    let schema = Arc::new(parse_message_type(message).unwrap());
    let mut buf = Vec::new();
    let mut w = SerializedFileWriter::new(&mut buf, schema, Arc::default()).unwrap();
    let mut rg = w.next_row_group().unwrap();
    let values = vec![ByteArray::from(1_i128.to_be_bytes().to_vec()); 1_000];
    while let Some(mut col) = rg.next_column().unwrap() {
        col.typed::<ByteArrayType>()
            .write_batch(&values, None, None)
            .unwrap();
        col.close().unwrap();
    }
    rg.close().unwrap();
    w.close().unwrap();
    let file = env.put("signs.parquet", buf);

    let columns = costs(&env, &file, &[]).remove(0).columns;
    let (decimal, plain) = (&columns[0], &columns[1]);
    assert_eq!((decimal.text, plain.text), (16_000, 16_000));
    assert_eq!((decimal.least, decimal.inline), (16_000, 0));
    assert_eq!((plain.least, plain.inline), (20_000, 12_000));

    let binary = |name| Field::new(name, DataType::Binary, true);
    let schema = Arc::new(Schema::new(vec![binary("d"), binary("b")]));
    let read = env
        .scan(&file, &ScanRequest::all(schema), &env.options(&[]))
        .unwrap();
    let len = |at: usize| read[0].column(at).as_binary::<i32>().value(0).len();
    assert_eq!((len(0), len(1)), (1, 16));
}

/// A dot in a name does not make it the path of a field in a struct.
#[test]
fn a_cost_tells_a_dotted_name_from_a_nested_one() {
    let env = Env::new();
    let text = |s: &str| Arc::new(StringArray::from(vec![s; 10])) as ArrayRef;
    let field = Arc::new(Field::new("b", DataType::Utf8, false));
    let nested = StructArray::from(vec![(field, text("nested"))]);
    let batch =
        RecordBatch::try_from_iter([("a.b", text("dotted")), ("a", Arc::new(nested) as ArrayRef)])
            .unwrap();
    let file = env.put("dots.parquet", write(&[batch], WriterProperties::new()));
    let columns = costs(&env, &file, &[]).remove(0).columns;
    assert_eq!(*columns[0].path, ["a.b"]);
    assert_eq!(*columns[1].path, ["a", "b"]);
}

/// A scan does not read a Bloom filter larger than an eighth of its column.
#[test]
fn a_filtered_cost_has_only_bloom_filters_a_scan_reads() {
    let env = Env::new();
    let batch = |rows: i32| {
        let n: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows));
        RecordBatch::try_from_iter([("n", n)]).unwrap()
    };
    let probes = |name: &str, rows: i32, values: u64| {
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_bloom_filter_enabled(true)
            .set_bloom_filter_max_ndv(values)
            .build();
        let file = env.put(name, write(&[batch(rows)], props));
        costs_with(&env, &file, &[], &[("pageIndex", "false")])[0].probes
    };
    assert_eq!(probes("large.parquet", 100, 100_000), 0);
    assert!(probes("small.parquet", 100_000, 1_000) > 0);
}
