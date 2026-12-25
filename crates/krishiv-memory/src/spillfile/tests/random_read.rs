// SPDX-License-Identifier: Apache-2.0
//! Reading single frames of a spill file by offset.

use super::*;

/// Writes `batches`, one frame each; returns the file and the frames' offsets.
fn write_indexed(scope: &SpillScope, pool: &Pool, batches: &[Batch]) -> (SpillFile, Vec<u64>) {
    let mut w = scope.writer(schema_i64(), pool.reservation()).unwrap();
    let mut offsets = Vec::new();
    for b in batches {
        offsets.push(w.bytes_written());
        w.write(b).unwrap();
    }
    (w.finish().unwrap(), offsets)
}

fn three() -> Vec<Batch> {
    vec![
        int_batch(0, 100, Weights::Const(1)),
        int_batch(100, 7, Weights::Column(Int64Array::from(vec![-2; 7]))),
        int_batch(200, 1000, Weights::Const(-1)),
    ]
}

fn assert_same(got: &Batch, want: &Batch) {
    assert_eq!(got.data(), want.data());
    assert_eq!(
        format!("{:?}", got.weights()),
        format!("{:?}", want.weights())
    );
}

#[test]
fn frames_are_read_in_any_order() {
    for codec in [SpillCodec::None, SpillCodec::Lz4, SpillCodec::Zstd] {
        let (_dir, _manager, scope, pool) = env(codec);
        let batches = three();
        let (file, offsets) = write_indexed(&scope, &pool, &batches);
        let mut frames = file.random_reader(pool.reservation()).unwrap();
        for i in [2, 0, 1, 1, 2, 0] {
            assert_same(&frames.read(offsets[i]).unwrap(), &batches[i]);
        }
        // The last frame stays reserved until the reader drops.
        assert!(pool.root.reserved() > 0);
        drop(frames);
        assert_eq!(pool.root.reserved(), 0);
    }
}

#[test]
fn an_offset_without_a_data_frame_is_an_error() {
    let (_dir, _manager, scope, pool) = env(SpillCodec::None);
    let batches = three();
    let (file, offsets) = write_indexed(&scope, &pool, &batches);
    let len = fs::metadata(file.path()).unwrap().len();
    let footer = len - (FRAME_HEADER_LEN + format::FOOTER_PAYLOAD_LEN) as u64;
    let mut frames = file.random_reader(pool.reservation()).unwrap();
    for bad in [0, offsets[1] + 1, footer, len - 1, len, len + 1, u64::MAX] {
        let e = frames.read(bad).unwrap_err();
        assert_eq!(class(&e), ErrorClass::KrishivSpillFileCorrupt, "{bad}: {e}");
        assert_eq!(pool.root.reserved(), 0, "{bad}");
        assert_same(&frames.read(offsets[1]).unwrap(), &batches[1]);
    }
}

#[test]
fn a_damaged_frame_leaves_the_others_readable() {
    let (_dir, _manager, scope, pool) = env(SpillCodec::Lz4);
    let batches = three();
    let (file, offsets) = write_indexed(&scope, &pool, &batches);
    let mut bytes = fs::read(file.path()).unwrap();
    bytes[usize::try_from(offsets[1]).unwrap() + FRAME_HEADER_LEN + 3] ^= 0x40;
    fs::write(file.path(), bytes).unwrap();
    let mut frames = file.random_reader(pool.reservation()).unwrap();
    let e = frames.read(offsets[1]).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivSpillFileCorrupt, "{e}");
    assert_same(&frames.read(offsets[2]).unwrap(), &batches[2]);
    assert_same(&frames.read(offsets[0]).unwrap(), &batches[0]);
}

#[test]
fn a_refused_frame_can_be_read_again_and_a_cancelled_scope_reads_nothing() {
    let (_dir, _manager, scope, pool) = env(SpillCodec::None);
    let batches = three();
    let (file, offsets) = write_indexed(&scope, &pool, &batches);
    let limit = file.max_read_reservation();
    let small = Pool::new(Some(limit));
    let mut frames = file.random_reader(small.reservation()).unwrap();
    let mut other = small.reservation();
    other.try_grow(limit).unwrap();
    let e = frames.read(offsets[2]).unwrap_err();
    assert!(matches!(e, SpillError::Memory(_)), "{e}");
    drop(other);
    assert_same(&frames.read(offsets[2]).unwrap(), &batches[2]);
    scope.cancel().unwrap();
    let e = frames.read(offsets[0]).unwrap_err();
    assert!(matches!(e, SpillError::Cancelled), "{e}");
}
