// SPDX-License-Identifier: Apache-2.0
//! What [`unit_costs`] says of Parquet row groups against what a scan of them
//! holds.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use super::ParquetFormat;
use super::tests::{Env, write};
use crate::request::ColumnPath;
use crate::{
    ByteRange, FileFormat, FileRef, MetadataNeeds, ScanRequest, Step, UnitCost, unit_costs,
};

/// The costs of every row group of `file` for the columns `names`, all if empty.
fn costs(env: &Env, file: &FileRef, names: &[&str]) -> Vec<UnitCost> {
    let o = env.options(&[]);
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

    let both = costs(&env, &file, &["a", "b"])[0];
    assert!(both.stored < 8 << 10, "{both:?}");
    assert!(both.gaps >= WIDE as u64, "{both:?}");
    assert!(both.reserved(false) >= both.stored + both.gaps, "{both:?}");
    let one = costs(&env, &file, &["a"])[0];
    assert_eq!(one.gaps, 0, "{one:?}");
}

/// Text that compresses well is small in the file and not in the cost.
#[test]
fn a_cost_has_the_uncompressed_size_of_its_columns_only() {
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
    let text = costs(&env, &file, &["text"])[0];
    assert!(text.uncompressed >= 100 * (4 << 10), "{text:?}");
    assert!(text.stored < text.uncompressed / 4, "{text:?}");
    let a = costs(&env, &file, &["a"])[0];
    assert!(a.uncompressed < 4 << 10, "{a:?}");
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
