// SPDX-License-Identifier: Apache-2.0
//! Tests for shuffle frames and files: header and batch round trips, checksums, commits and damaged data.
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::exchange::{Exchange, ExchangeFrame, MapOutputId};
use krishiv_exec::physical::ExchangeId;
use krishiv_memory::{MemoryConfig, MemoryPool, SpillConfig, SpillManager, TreePool};

use crate::LocalShuffle;
use crate::frame::{self, FrameError, FrameHeader, FrameKind, HEADER_BYTES};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
    ]))
}

fn batch(from: i64, n: i64) -> RecordBatch {
    let keys: Vec<i64> = (from..from + n).collect();
    let values: Vec<Option<String>> = keys
        .iter()
        .map(|k| (k % 3 != 0).then(|| format!("v{k}")))
        .collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(StringArray::from(values)),
        ],
    )
    .unwrap()
}

fn output(map: u32, attempt: u32) -> MapOutputId {
    MapOutputId {
        exchange: ExchangeId(7),
        stage_attempt: 0,
        map,
        attempt,
    }
}

/// Every frame of `reduce` of `map`'s committed output, `End` included.
fn read(shuffle: &LocalShuffle, map: u32, reduce: u32) -> Result<Vec<RecordBatch>, KrishivError> {
    let mut reader = shuffle.reader(ExchangeId(7), 0, map, reduce)?;
    let mut out = Vec::new();
    loop {
        match block_on(reader.next())? {
            ExchangeFrame::Data(b) => out.push(b),
            ExchangeFrame::End => return Ok(out),
        }
    }
}

fn header(kind: FrameKind) -> FrameHeader {
    FrameHeader {
        kind,
        id: 3,
        stage_attempt: 1,
        map: 2,
        attempt: 4,
        sequence: 5,
        reduce: 6,
    }
}

#[test]
fn a_frame_round_trips_with_its_header_and_batch() {
    let body = frame::batch_body(&batch(0, 10)).unwrap();
    let bytes = frame::encode(&header(FrameKind::Data), &body).unwrap();
    assert_eq!(&bytes[..4], b"KXFR");
    assert_eq!(frame::body_len(&bytes).unwrap(), body.len());
    let (h, b) = frame::decode(&bytes).unwrap();
    assert_eq!(h, header(FrameKind::Data));
    assert_eq!(frame::body_batch(b).unwrap(), batch(0, 10));
}

#[test]
fn damaged_frames_are_refused() {
    let body = frame::batch_body(&batch(0, 10)).unwrap();
    let good = frame::encode(&header(FrameKind::Data), &body).unwrap();
    let mut flipped = good.clone();
    let last = flipped.len() - 1;
    flipped[last] ^= 1;
    assert_eq!(frame::decode(&flipped), Err(FrameError::Checksum));
    let mut version = good.clone();
    version[4] = 2;
    assert_eq!(frame::decode(&version), Err(FrameError::Version(2)));
    let mut magic = good.clone();
    magic[0] = b'X';
    assert_eq!(frame::decode(&magic), Err(FrameError::Magic));
    // `Barrier` (4) is reserved for streaming.
    let mut kind = good.clone();
    kind[6] = 4;
    assert_eq!(frame::decode(&kind), Err(FrameError::Kind(4)));
    let mut lz4 = good.clone();
    lz4[7] = 1;
    assert_eq!(frame::decode(&lz4), Err(FrameError::Compression(1)));
    assert_eq!(
        frame::decode(&good[..good.len() - 1]),
        Err(FrameError::Truncated(good.len() - 1))
    );
    assert_eq!(
        frame::decode(&good[..HEADER_BYTES - 1]),
        Err(FrameError::Truncated(HEADER_BYTES - 1))
    );
    let mut longer = good;
    longer.push(0);
    assert!(matches!(frame::decode(&longer), Err(FrameError::Body(_))));
    assert!(matches!(
        frame::body_batch(b"not ipc"),
        Err(FrameError::Body(_))
    ));
}

fn write_and_commit(shuffle: &LocalShuffle, map: u32, attempt: u32, from: i64) {
    let mut w = shuffle.writer(output(map, attempt), 2, schema()).unwrap();
    w.write(0, &batch(from, 5)).unwrap();
    w.write(1, &batch(from + 5, 3)).unwrap();
    w.write(0, &batch(from + 8, 2)).unwrap();
    w.commit().unwrap();
}

fn commits_are_visible_once_and_first_wins(shuffle: &LocalShuffle) {
    // Before the commit nothing is readable.
    let mut w = shuffle.writer(output(0, 0), 2, schema()).unwrap();
    w.write(0, &batch(0, 5)).unwrap();
    let before = read(shuffle, 0, 0).unwrap_err();
    assert_eq!(before.error_class(), ErrorClass::InternalError, "{before}");
    // A writer dropped without its commit leaves nothing.
    drop(w);
    assert!(read(shuffle, 0, 0).is_err());
    assert!(shuffle.committed(ExchangeId(7), 0).is_empty());

    write_and_commit(shuffle, 0, 1, 0);
    assert_eq!(read(shuffle, 0, 0).unwrap(), vec![batch(0, 5), batch(8, 2)]);
    assert_eq!(read(shuffle, 0, 1).unwrap(), vec![batch(5, 3)]);
    // A later attempt of the same map partition is ignored, whatever it
    // wrote; another map partition is its own.
    write_and_commit(shuffle, 0, 2, 100);
    write_and_commit(shuffle, 1, 0, 200);
    assert_eq!(read(shuffle, 0, 0).unwrap(), vec![batch(0, 5), batch(8, 2)]);
    assert_eq!(read(shuffle, 1, 1).unwrap(), vec![batch(205, 3)]);
    assert_eq!(
        shuffle
            .committed(ExchangeId(7), 0)
            .into_iter()
            .collect::<Vec<_>>(),
        vec![(0, 1), (1, 0)]
    );
    // Another stage attempt has none of them.
    assert!(shuffle.reader(ExchangeId(7), 1, 0, 0).is_err());
    assert!(shuffle.reader(ExchangeId(7), 0, 0, 2).is_err());
}

#[test]
fn commit_before_read_in_memory() {
    commits_are_visible_once_and_first_wins(&LocalShuffle::in_memory());
}

#[test]
fn commit_before_read_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let shuffle = LocalShuffle::on_disk(scope.clone());
    commits_are_visible_once_and_first_wins(&shuffle);
    // One file per committed output; the dropped writer's and the losing
    // attempt's files are gone.
    let files = std::fs::read_dir(scope.dir()).unwrap().count();
    assert_eq!(files, 2);
}

/// A manager with a cap of `max` bytes, in its own directory.
fn capped(max: u64) -> (tempfile::TempDir, SpillManager) {
    let dir = tempfile::tempdir().unwrap();
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        max_bytes: max,
        ..SpillConfig::default()
    })
    .unwrap();
    (dir, manager)
}

#[test]
fn files_count_against_the_spill_cap_until_they_are_deleted() {
    let (_dir, manager) = capped(1 << 20);
    let scope = manager.scope().unwrap();
    let shuffle = LocalShuffle::on_disk(scope.clone());
    let on_disk = || -> u64 {
        std::fs::read_dir(scope.dir())
            .unwrap()
            .map(|f| f.unwrap().metadata().unwrap().len())
            .sum()
    };
    write_and_commit(&shuffle, 0, 0, 0);
    let one = manager.used_bytes();
    assert!(one > 0);
    assert_eq!(one, on_disk());
    // A losing attempt and a writer dropped without its commit give theirs
    // back.
    write_and_commit(&shuffle, 0, 1, 0);
    assert_eq!(manager.used_bytes(), one);
    let mut w = shuffle.writer(output(1, 0), 2, schema()).unwrap();
    w.write(0, &batch(0, 5)).unwrap();
    assert!(manager.used_bytes() > one);
    assert_eq!(manager.used_bytes(), on_disk());
    drop(w);
    assert_eq!(manager.used_bytes(), one);
    // A reader keeps the output it reads, and its bytes, past the shuffle.
    let reader = shuffle.reader(ExchangeId(7), 0, 0, 0).unwrap();
    drop(shuffle);
    assert_eq!(manager.used_bytes(), one);
    drop(reader);
    assert_eq!(manager.used_bytes(), 0);
    assert_eq!(on_disk(), 0);
}

#[test]
fn a_shuffle_over_the_spill_cap_fails_and_gives_its_bytes_back() {
    let (_dir, manager) = capped(4096);
    let scope = manager.scope().unwrap();
    let shuffle = LocalShuffle::on_disk(scope);
    let mut w = shuffle.writer(output(0, 0), 2, schema()).unwrap();
    let mut written = 0;
    let e = loop {
        match w.write(0, &batch(0, 5)) {
            Ok(()) => written += 1,
            Err(e) => break e,
        }
        assert!(written < 1000, "the cap was never hit");
    };
    assert!(written > 0);
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillCapExceeded, "{e}");
    let used = manager.used_bytes();
    assert!(used > 0 && used <= 4096, "{used}");
    assert!(
        e.to_string().contains(&format!(
            "{used} bytes are in use: 0 by spill files, {used} by shuffle files, 0 by Python workers"
        )),
        "{e}"
    );
    drop(w);
    assert_eq!(manager.used_bytes(), 0);
    // The space is free again for the next attempt.
    write_and_commit(&shuffle, 0, 1, 0);
}

#[test]
fn a_damaged_file_is_corrupt_not_wrong_rows() {
    let dir = tempfile::tempdir().unwrap();
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let shuffle = LocalShuffle::on_disk(scope.clone());
    write_and_commit(&shuffle, 0, 0, 0);
    let path = std::fs::read_dir(scope.dir())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut bytes = std::fs::read(&path).unwrap();
    // The last byte of the first frame's body.
    let first = HEADER_BYTES + frame::body_len(&bytes).unwrap();
    bytes[first - 1] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();
    let e = read(&shuffle, 0, 0).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillFileCorrupt, "{e}");
    // Partition 1's frames are intact.
    assert_eq!(read(&shuffle, 0, 1).unwrap(), vec![batch(5, 3)]);
}

#[test]
fn writes_are_checked() {
    let shuffle = LocalShuffle::in_memory();
    assert!(shuffle.writer(output(0, 0), 0, schema()).is_err());
    let mut w = shuffle.writer(output(0, 0), 2, schema()).unwrap();
    assert!(w.write(2, &batch(0, 1)).is_err());
    let other = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    assert!(w.write(0, &other).is_err());
}

/// The on-disk output of map 0 and the byte offset of each frame in it.
fn one_output_on_disk() -> (
    tempfile::TempDir,
    LocalShuffle,
    std::path::PathBuf,
    Vec<usize>,
) {
    let dir = tempfile::tempdir().unwrap();
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let shuffle = LocalShuffle::on_disk(scope.clone());
    write_and_commit(&shuffle, 0, 0, 0);
    let path = std::fs::read_dir(scope.dir())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let bytes = std::fs::read(&path).unwrap();
    let mut offsets = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        offsets.push(at);
        at += HEADER_BYTES + frame::body_len(&bytes[at..]).unwrap();
    }
    (dir, shuffle, path, offsets)
}

#[test]
fn a_damaged_frame_kind_is_corrupt_not_a_short_partition() {
    // Frames in write order: p0 data, p1 data, p0 data, p0 end, p1 end.
    let (_dir, shuffle, path, offsets) = one_output_on_disk();
    assert_eq!(offsets.len(), 5);
    let mut bytes = std::fs::read(&path).unwrap();
    // The first data frame of partition 0 claims to be its end.
    bytes[offsets[0] + 6] = 2;
    std::fs::write(&path, &bytes).unwrap();
    let e = read(&shuffle, 0, 0).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillFileCorrupt, "{e}");
    // A value frame among rows.
    bytes[offsets[0] + 6] = 3;
    std::fs::write(&path, &bytes).unwrap();
    let e = read(&shuffle, 0, 0).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillFileCorrupt, "{e}");
    // A frame of another map output in this one's place.
    bytes[offsets[0] + 6] = 1;
    bytes[offsets[0] + 20] = 9;
    std::fs::write(&path, &bytes).unwrap();
    let e = read(&shuffle, 0, 0).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillFileCorrupt, "{e}");
    // A truncated file.
    std::fs::write(&path, &bytes[..offsets[1]]).unwrap();
    let e = read(&shuffle, 0, 1).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillIoError, "{e}");
}

#[test]
fn a_committed_output_holds_no_open_file() {
    // Readers open the file themselves: removing the file under a committed
    // output makes the next reader fail to open it.
    let (_dir, shuffle, path, _) = one_output_on_disk();
    let mut early = shuffle.reader(ExchangeId(7), 0, 0, 1).unwrap();
    std::fs::remove_file(&path).unwrap();
    let e = read(&shuffle, 0, 0).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillIoError, "{e}");
    // One opened before still reads (its descriptor keeps the file).
    assert!(matches!(
        block_on(early.next()).unwrap(),
        ExchangeFrame::Data(_)
    ));
}

/// `committed_bytes` (row 30c m5): the frames of the first committed attempt
/// of each map partition for one reduce partition, summed; a later attempt
/// of a map partition, an uncommitted writer and another stage attempt do
/// not count; an exchange nothing committed to is unknown.
#[test]
fn committed_bytes_sum_the_first_committed_attempts() {
    let shuffle = LocalShuffle::in_memory();
    let id = ExchangeId(7);
    assert_eq!(shuffle.committed_bytes(id, 0, 0), None);
    write_and_commit(&shuffle, 0, 0, 0);
    let one = shuffle.committed_bytes(id, 0, 0).unwrap();
    // Two data frames and the `End` frame, each with its header.
    assert!(one > 3 * HEADER_BYTES as u64, "{one}");
    let other = shuffle.committed_bytes(id, 0, 1).unwrap();
    assert!(other > 0 && other < one, "{other} vs {one}");
    // A second map partition adds its frames; a later attempt of map 0 does not.
    write_and_commit(&shuffle, 1, 0, 100);
    write_and_commit(&shuffle, 0, 1, 200);
    let two = shuffle.committed_bytes(id, 0, 0).unwrap();
    assert_eq!(two, 2 * one);
    // A writer that never commits is not counted.
    let mut w = shuffle.writer(output(2, 0), 2, schema()).unwrap();
    w.write(0, &batch(0, 5)).unwrap();
    assert_eq!(shuffle.committed_bytes(id, 0, 0), Some(two));
    drop(w);
    // Another stage attempt of the exchange is kept apart.
    assert_eq!(shuffle.committed_bytes(id, 1, 0), None);
}

#[test]
fn frames_in_memory_are_charged_until_the_shuffle_drops() {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(64 * 1024),
        // No rounding up: the reservation is then exactly the frames stored.
        quantum: 1,
        ..MemoryConfig::default()
    });
    let query = root.child("q", None);
    let shuffle = LocalShuffle::in_memory_charged(Arc::clone(&query));
    write_and_commit(&shuffle, 0, 0, 0);
    let held = query.reserved();
    let stored: u64 = (0..2)
        .filter_map(|r| shuffle.committed_bytes(ExchangeId(7), 0, r))
        .sum();
    assert_eq!(u64::try_from(held).unwrap(), stored);
    // A losing attempt returns its bytes.
    write_and_commit(&shuffle, 0, 1, 0);
    assert_eq!(query.reserved(), held);
    // A write the pool cannot hold fails; dropping its writer returns all.
    let mut w = shuffle.writer(output(1, 0), 2, schema()).unwrap();
    let refused = w.write(0, &batch(0, 100_000)).unwrap_err();
    assert_eq!(
        refused.error_class(),
        ErrorClass::UnableToAcquireMemory,
        "{refused}"
    );
    drop(w);
    assert_eq!(query.reserved(), held);
    drop(shuffle);
    assert_eq!(query.reserved(), 0);
}
