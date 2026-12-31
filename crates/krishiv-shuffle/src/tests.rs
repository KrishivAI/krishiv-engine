// SPDX-License-Identifier: Apache-2.0
//! Tests for shuffle frames and files: header and batch round trips, checksums, commits and damaged data.
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::exchange::{Exchange, ExchangeFrame, MapOutputId};
use krishiv_exec::physical::ExchangeId;
use krishiv_memory::{SpillConfig, SpillManager};

use crate::codec::{self, Codec};
use crate::frame::{self, FrameError, FrameHeader, FrameKind, HEADER_BYTES};
use crate::{LocalShuffle, ShuffleBytes};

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
        compression: 0,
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
    let mut codec = good.clone();
    codec[7] = 3;
    assert_eq!(frame::decode(&codec), Err(FrameError::Compression(3)));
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

const CODECS: [Codec; 2] = [Codec::Lz4, Codec::Zstd(1)];

#[test]
fn compressed_bodies_round_trip() {
    let body = frame::batch_body(&batch(0, 5000)).unwrap();
    for codec in CODECS {
        for body in [&body[..], &[], &[7]] {
            let packed = codec::pack(codec, body).unwrap().unwrap();
            assert_eq!(codec::unpack(codec.code(), &packed).unwrap(), body);
        }
        let packed = codec::compress(codec, &body).unwrap().unwrap();
        assert!(packed.len() < body.len() * 9 / 10, "{codec:?}");
        assert_eq!(codec::rows(codec.code(), &packed).unwrap(), batch(0, 5000));
    }
    assert_eq!(codec::compress(Codec::None, &body), Ok(None));
}

/// Bytes without a pattern, from a linear congruential generator.
fn noise(n: usize) -> Vec<u8> {
    let mut state = 42_u64;
    let next = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        state.to_be_bytes()[0]
    };
    std::iter::repeat_with(next).take(n).collect()
}

#[test]
fn a_body_that_does_not_shrink_is_kept() {
    for codec in CODECS {
        assert_eq!(codec::compress(codec, &noise(10_000)), Ok(None));
        assert_eq!(codec::compress(codec, &[]), Ok(None));
    }
}

#[test]
fn damaged_compressed_bodies_are_refused() {
    let body = frame::batch_body(&batch(0, 500)).unwrap();
    for codec in CODECS {
        let good = codec::pack(codec, &body).unwrap().unwrap();
        let unpack = |bytes: &[u8]| codec::unpack(codec.code(), bytes);
        assert_eq!(unpack(&good[..3]), Err(FrameError::Truncated(3)));
        assert!(matches!(
            unpack(&good[..good.len() / 2]),
            Err(FrameError::Body(_))
        ));
        // The length it claims is wrong: one more, one less, and more than any body has.
        let length = u32::try_from(body.len()).unwrap();
        for claimed in [length + 1, length - 1, u32::MAX] {
            let mut wrong = good.clone();
            wrong[..4].copy_from_slice(&claimed.to_le_bytes());
            assert!(
                matches!(unpack(&wrong), Err(FrameError::Body(_))),
                "{codec:?} {claimed}"
            );
        }
    }
    assert_eq!(codec::unpack(9, &[0; 8]), Err(FrameError::Compression(9)));
}

#[test]
fn a_shuffle_with_a_codec_reads_back_its_rows_and_counts_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    for codec in CODECS {
        let bytes = Arc::<ShuffleBytes>::default();
        let shuffle =
            LocalShuffle::on_disk_with(manager.scope().unwrap(), codec, Arc::clone(&bytes));
        let mut writer = shuffle.writer(output(0, 0), 2, schema()).unwrap();
        writer.write(0, &batch(0, 5000)).unwrap();
        writer.write(1, &batch(5000, 5000)).unwrap();
        writer.commit().unwrap();
        assert_eq!(read(&shuffle, 0, 1).unwrap(), [batch(5000, 5000)]);
        assert_eq!(shuffle.partitions(ExchangeId(7), 0, 0), Some(2));
        let mut raw = shuffle.raw_reader(ExchangeId(7), 0, 0, 0).unwrap();
        let kept = raw.next_frame().unwrap().unwrap();
        assert_eq!(kept.compression, codec.code());
        assert_eq!(
            codec::rows(kept.compression, &kept.bytes[HEADER_BYTES..]).unwrap(),
            batch(0, 5000)
        );
        assert!(raw.next_frame().unwrap().is_none());
        let [raw, stored, frames, kept_raw] =
            [&bytes.raw, &bytes.stored, &bytes.frames, &bytes.kept_raw]
                .map(|n| n.load(std::sync::atomic::Ordering::Relaxed));
        assert!(stored < raw, "{codec:?}: {stored} of {raw}");
        assert_eq!((frames, kept_raw), (2, 0));
    }
}
