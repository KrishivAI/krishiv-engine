// SPDX-License-Identifier: Apache-2.0
//! Frames as bytes: they come back equal, and any other bytes are refused.

use std::collections::HashMap;

use arrow_array::{Array, Int64Array, StringArray, StringViewArray};
use arrow_data::ArrayData;

use super::super::SpillCodec;
use super::*;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Utf8View, true),
    ]))
}

fn batch(rows: i64, weights: impl FnOnce(usize) -> Weights) -> Batch {
    let text = |i: i64| (i % 3 != 0).then(|| format!("a value longer than twelve bytes {i}"));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(
            (0..rows)
                .map(|i| (i % 5 != 0).then_some(i))
                .collect::<Int64Array>(),
        ),
        Arc::new((0..rows).map(text).collect::<StringArray>()),
        Arc::new((0..rows).map(text).collect::<StringViewArray>()),
    ];
    let data = RecordBatch::try_new(schema(), columns).unwrap();
    let weights = weights(data.num_rows());
    Batch::with_weights(data, weights).unwrap()
}

fn batches() -> Vec<Batch> {
    let whole = batch(1000, |_| Weights::Const(1));
    let slice = Batch::with_weights(whole.data().slice(700, 9), Weights::Const(-3)).unwrap();
    vec![
        whole,
        batch(17, |n| Weights::Column((0..n as i64).collect())),
        slice,
        batch(0, |_| Weights::Const(1)),
    ]
}

fn config(codec: SpillCodec) -> SpillConfig {
    SpillConfig {
        codec,
        ..SpillConfig::default()
    }
}

fn written(codec: SpillCodec) -> (Vec<u8>, FrameIndex) {
    let (mut encoder, mut bytes) = FrameEncoder::new("s3://b/o", schema(), &config(codec)).unwrap();
    for batch in batches() {
        bytes.extend(encoder.encode(&batch).unwrap());
    }
    let (footer, index) = encoder.finish();
    bytes.extend(footer);
    (bytes, index)
}

fn read(index: &FrameIndex, i: usize, bytes: &[u8]) -> Result<Batch, SpillError> {
    let span = &index.frames()[i];
    let range = span.range();
    let range = usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap();
    index.decode(span, &Buffer::from(&bytes[range]))
}

#[test]
fn frames_come_back_equal_in_any_order_with_every_codec() {
    for codec in [SpillCodec::None, SpillCodec::Lz4, SpillCodec::Zstd] {
        let (bytes, index) = written(codec);
        assert_eq!(index.bytes(), bytes.len() as u64);
        assert_eq!(index.num_rows(), 1026);
        let wrote = batches();
        assert_eq!(index.frames().len(), wrote.len());
        for i in (0..wrote.len()).rev() {
            assert_eq!(read(&index, i, &bytes).unwrap(), wrote[i], "{codec:?} {i}");
            assert_eq!(index.frames()[i].num_rows(), wrote[i].num_rows() as u64);
        }
    }
}

#[test]
fn the_bytes_are_those_of_a_spill_file() {
    use crate::{MemoryConfig, MemoryPool, Reservation, SpillManager, TreePool};

    // A spill directory must be private, whatever the umask.
    let dir = tempfile::Builder::new()
        .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
        .tempdir()
        .unwrap();
    for codec in [SpillCodec::None, SpillCodec::Lz4] {
        let manager = SpillManager::open(&SpillConfig {
            dir: dir.path().to_owned(),
            ..config(codec)
        })
        .unwrap();
        let scope = manager.scope().unwrap();
        let pool = TreePool::new(&MemoryConfig::default()).child("q", None);
        let id = pool.register("test", None);
        let mut writer = scope
            .writer(schema(), Reservation::new(Arc::clone(&pool), id))
            .unwrap();
        for batch in batches() {
            writer.write(&batch).unwrap();
        }
        let file = writer.finish().unwrap();
        assert_eq!(std::fs::read(file.path()).unwrap(), written(codec).0);
    }
}

#[test]
fn a_changed_byte_a_cut_and_another_frame_are_refused() {
    let (bytes, index) = written(SpillCodec::Lz4);
    let span = index.frames()[1];
    let start = usize::try_from(span.range().start).unwrap();
    let end = usize::try_from(span.range().end).unwrap();
    let frame = &bytes[start..end];
    let refused = |bytes: &[u8]| {
        let e = index.decode(&span, &Buffer::from(bytes)).unwrap_err();
        assert!(matches!(e, SpillError::Corrupt { .. }), "{e}");
        assert!(e.to_string().contains("s3://b/o"), "{e}");
    };
    for i in 0..frame.len() {
        let mut changed = frame.to_vec();
        changed[i] ^= 1;
        refused(&changed);
    }
    refused(&frame[..frame.len() - 1]);
    refused(&[]);
    // A sound frame that is not this one: another object of the same length under this name.
    let (mut encoder, _) = FrameEncoder::new("x", schema(), &config(SpillCodec::Lz4)).unwrap();
    let other = batch(17, |n| Weights::Column((1..=n as i64).collect()));
    let mut other = encoder.encode(&other).unwrap();
    refused(&other);
    other.resize(frame.len(), 0);
    refused(&other);
}

/// Bytes of the allocations behind `batch`, each counted once: the buffers of an uncompressed frame are slices of one.
/// Arrow rounds an allocation up to 64 bytes, which no reservation counts, so that is taken off again.
fn allocated(batch: &Batch) -> usize {
    fn add(data: &ArrayData, seen: &mut HashMap<usize, usize>) {
        let nulls = data.nulls().map(|n| n.buffer());
        for buffer in data.buffers().iter().chain(nulls) {
            seen.insert(
                buffer.data_ptr().as_ptr() as usize,
                buffer.capacity().saturating_sub(63),
            );
        }
        data.child_data().iter().for_each(|child| add(child, seen));
    }
    let mut seen = HashMap::new();
    for column in batch.data().columns() {
        add(&column.to_data(), &mut seen);
    }
    if let Weights::Column(weights) = batch.weights() {
        add(&weights.to_data(), &mut seen);
    }
    seen.values().sum()
}

#[test]
fn an_encode_and_a_read_hold_no_more_than_they_ask_for() {
    for codec in [SpillCodec::None, SpillCodec::Lz4, SpillCodec::Zstd] {
        let (mut encoder, _) = FrameEncoder::new("x", schema(), &config(codec)).unwrap();
        for batch in batches() {
            let frame = encoder.encode(&batch).unwrap();
            assert!(frame.capacity() <= FrameEncoder::encode_bytes(&batch));
        }
        let (bytes, index) = written(codec);
        for (i, span) in index.frames().iter().enumerate() {
            let held = allocated(&read(&index, i, &bytes).unwrap());
            let asked = span.read_bytes();
            assert!(held <= asked, "{codec:?} frame {i}: {held} > {asked}");
        }
    }
}

#[test]
fn a_batch_of_another_schema_is_refused_and_changes_nothing() {
    let (mut encoder, start) = FrameEncoder::new("x", schema(), &config(SpillCodec::Lz4)).unwrap();
    let other = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let other = RecordBatch::try_new(other, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    let other = Batch::with_weights(other, Weights::Const(1)).unwrap();
    assert!(matches!(
        encoder.encode(&other),
        Err(SpillError::Internal(_))
    ));
    let (footer, index) = encoder.finish();
    assert_eq!(index.num_rows(), 0);
    assert!(index.frames().is_empty());
    assert_eq!(index.bytes(), (start.len() + footer.len()) as u64);
}
