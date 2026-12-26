// SPDX-License-Identifier: Apache-2.0
//! What a scan of a Vortex file holds: the gate over concurrent splits, files
//! of many splits, wide splits, and damaged data.
#![cfg(feature = "vortex")]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use krishiv_common::config::Config;
use krishiv_io::{
    ByteRange, Decoder, FileFormat, FileMetadata, FileRef, FormatError, ScanGate, ScanOptions,
    ScanRequest, ScanStream, Step,
};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};

use crate::VortexFormat;
use crate::reader_tests::Opened;
use crate::tests::{Env, batch, vortex_file};

async fn stream(
    env: &Env,
    file: &FileRef,
    split: ByteRange,
    req: &ScanRequest,
    pool: &Arc<dyn MemoryPool>,
    gate: &Arc<ScanGate>,
) -> ScanStream {
    let options = VortexFormat
        .options()
        .parse(&BTreeMap::new(), &Config::new())
        .unwrap()
        .0;
    let id = pool.register("FileScan", None);
    ScanStream::open(
        &env.io,
        &VortexFormat,
        file.clone(),
        split,
        req,
        &options,
        Reservation::new(Arc::clone(pool), id),
        ScanOptions::default(),
    )
    .await
    .unwrap()
    .with_gate(Arc::clone(gate))
}

fn pool() -> Arc<dyn MemoryPool> {
    TreePool::new(&MemoryConfig::default())
}

/// Eight splits of one file, read at once under a gate that fits about one and
/// a half of them: they wait for each other, every row comes back, and the
/// gate is never exceeded.
#[test]
fn concurrent_splits_wait_at_a_small_gate() {
    const ROWS: i64 = 400_000;
    let env = Env::new();
    let file = env.put("gate.vortex", vortex_file(&batch(ROWS)));
    let req = ScanRequest::all(env.read(&file).unwrap().schema());
    env.rt.block_on(async {
        // The share of the largest unit, from a scan of the whole file alone.
        let alone_pool = pool();
        let alone = Arc::new(ScanGate::new(&alone_pool, usize::MAX));
        let whole = ByteRange::whole(file.size);
        let mut one = stream(&env, &file, whole, &req, &alone_pool, &alone).await;
        let mut share = 0;
        while one.next_batch().await.unwrap().is_some() {
            share = share.max(alone.bytes());
        }
        assert!(share > 0);
        drop(one);

        let pool = pool();
        let budget = share * 3 / 2;
        let gate = Arc::new(ScanGate::new(&pool, budget));
        let mut tasks = Vec::new();
        for i in 0..8 {
            let split = ByteRange::new(file.size * i / 8, file.size * (i + 1) / 8);
            let mut s = stream(&env, &file, split, &req, &pool, &gate).await;
            let gate = Arc::clone(&gate);
            tasks.push(tokio::spawn(async move {
                let (mut rows, mut peak) = (0, 0);
                while let Some(b) = s.next_batch().await.unwrap() {
                    rows += b.num_rows();
                    peak = peak.max(gate.bytes());
                    tokio::task::yield_now().await;
                }
                (rows, peak, s.gate_wait_ns())
            }));
        }
        let (mut rows, mut peak, mut waited) = (0, 0, 0);
        for task in tasks {
            let (r, p, w) = task.await.unwrap();
            rows += r;
            peak = peak.max(p);
            waited += w;
        }
        assert_eq!(i64::try_from(rows).unwrap(), ROWS);
        assert!(peak <= budget, "{peak} of {budget}");
        assert!(waited > 0, "no split waited");
        assert_eq!(gate.overcommitted(), 0);
        assert_eq!((gate.active(), gate.bytes()), (0, 0));
    });
}

/// The most a drain holds between steps, and what its first step asked for.
struct Held {
    encoded: usize,
    first_ranges: usize,
    first_bytes: u64,
}

fn held(f: &Opened, req: &ScanRequest) -> Held {
    let mut decoder = f.decoder(req);
    let mut out = Held {
        encoded: 0,
        first_ranges: 0,
        first_bytes: 0,
    };
    loop {
        match decoder.step().unwrap() {
            Step::Done => return out,
            Step::Batch(_) => {}
            Step::NeedData(ranges) => {
                if out.first_ranges == 0 {
                    out.first_ranges = ranges.len();
                    out.first_bytes = ranges.iter().map(|r| r.end - r.start).sum();
                }
                decoder.push(f.data(ranges)).unwrap();
            }
            _ => panic!("a step this test does not know"),
        }
        out.encoded = out.encoded.max(decoder.buffered_bytes());
    }
}

/// Eight times the splits: neither the bytes held nor the first step's reads
/// follow the number of splits, only their size.
#[test]
fn a_file_of_many_splits_is_read_one_split_at_a_time() {
    let few = Opened::new(vortex_file(&batch(200_000)));
    let many = Opened::new(vortex_file(&batch(1_600_000)));
    assert!(many.meta.splits.len() >= 4 * few.meta.splits.len());
    let columns = ["id", "name"];
    let a = held(&few, &few.request(&columns));
    let b = held(&many, &many.request(&columns));
    assert!(
        b.encoded <= 2 * a.encoded,
        "held {} then {}",
        a.encoded,
        b.encoded
    );
    assert!(
        b.first_bytes <= 2 * a.first_bytes,
        "first step read {} then {}",
        a.first_bytes,
        b.first_bytes
    );
    assert!(b.first_ranges <= 2 * a.first_ranges);
}

/// A batch of a wide file, with every buffer it keeps alive, fits in what the
/// decoder told the gate it would hold.
#[test]
fn a_wide_batch_fits_in_the_reported_working_set() {
    let rows = 20_000_i64;
    let columns = (0..200_i64).map(|c| {
        let values: ArrayRef = if c % 2 == 0 {
            Arc::new(Int64Array::from_iter_values((0..rows).map(|r| r * c)))
        } else {
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|r| format!("column {c} row {r}")),
            ))
        };
        (format!("c{c}"), values)
    });
    let f = Opened::new(vortex_file(&RecordBatch::try_from_iter(columns).unwrap()));
    let mut decoder = f.decoder(&ScanRequest::all(f.meta.schema()));
    let mut working = 0;
    loop {
        match decoder.step().unwrap() {
            Step::Done => break,
            Step::NeedData(ranges) => decoder.push(f.data(ranges)).unwrap(),
            Step::Batch(b) => {
                let size = b.get_array_memory_size();
                assert!(size <= working, "batch of {size}, reported {working}");
            }
            _ => panic!("a step this test does not know"),
        }
        working = working.max(decoder.working_bytes());
    }
}

/// The working set is 0 whenever no unit is in hand, which tells the scan to
/// return the unit's share: before the first unit, when the next one asks for
/// its data, after the last one and after an error.
#[test]
fn the_working_set_is_zero_between_units() {
    let f = Opened::new(vortex_file(&batch(400_000)));
    let units = f.meta.splits.len();
    assert!(units > 1);
    let req = f.request(&["id", "name"]);
    let mut decoder = f.decoder(&req);
    assert_eq!(decoder.working_bytes(), 0);
    let (mut ended, mut in_hand) = (0, false);
    loop {
        let step = decoder.step().unwrap();
        let working = decoder.working_bytes();
        if in_hand && working == 0 {
            ended += 1;
        }
        in_hand = working > 0;
        match step {
            Step::Done => break,
            Step::Batch(_) => assert!(in_hand),
            Step::NeedData(ranges) => {
                decoder.push(f.data(ranges)).unwrap();
                in_hand = decoder.working_bytes() > 0;
                assert!(in_hand);
            }
            _ => panic!("a step this test does not know"),
        }
    }
    assert!(!in_hand);
    assert_eq!(ended, units);

    let mut decoder = f.decoder(&req);
    let failed = loop {
        match decoder.step() {
            Ok(Step::NeedData(ranges)) => {
                let zeros = ranges.into_iter().map(|r| {
                    let len = usize::try_from(r.end - r.start).unwrap();
                    (r, vec![0; len].into())
                });
                decoder.push(zeros.collect()).unwrap();
            }
            Ok(Step::Batch(_)) => {}
            Ok(_) => break false,
            Err(_) => break true,
        }
    };
    assert!(failed);
    assert_eq!(decoder.working_bytes(), 0);
}

/// Data segments cut to zeros from some point on, and segments swapped for
/// another's bytes, fail typed or decode to the same number of rows.
#[test]
fn zeroed_and_shifted_data_fails_typed() {
    let f = Opened::new(vortex_file(&batch(3000)));
    let req = f.request(&["id", "name"]);
    let good = f.bytes.to_vec();
    for s in f.meta.footer.segment_map().iter() {
        let start = usize::try_from(s.offset).unwrap();
        let len = usize::try_from(s.length).unwrap();
        for keep in [0, 1, len / 2, len.saturating_sub(1)] {
            let mut zeroed = good.clone();
            zeroed[start + keep.min(len)..start + len].fill(0);
            let mut shifted = good.clone();
            shifted[start..start + len].rotate_left(keep.min(len));
            for bytes in [zeroed, shifted] {
                let bad = Opened {
                    bytes: bytes.into(),
                    meta: Arc::clone(&f.meta),
                };
                match bad.drain(&req) {
                    Ok(out) => {
                        let rows: usize = out.batches.iter().map(RecordBatch::num_rows).sum();
                        assert_eq!(rows, 3000, "segment at {start}, kept {keep}");
                    }
                    Err(FormatError::Corrupt(_)) => {}
                    Err(e) => panic!("segment at {start}, kept {keep}: {e:?}"),
                }
            }
        }
    }
}
