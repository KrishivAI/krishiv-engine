// SPDX-License-Identifier: Apache-2.0
//! Tests of `ipc_admission.rs`.

use std::sync::Arc;

use arrow_array::{ArrayRef, DictionaryArray, Int64Array, RecordBatch, types::Int32Type};
use arrow_ipc::CompressionType;
use arrow_ipc::writer::{
    DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, StreamWriter,
};

use super::*;
use crate::RelationStore;

fn options(compression: Option<CompressionType>) -> IpcWriteOptions {
    IpcWriteOptions::default()
        .try_with_compression(compression)
        .unwrap()
}

/// An encoded IPC message: (header, body).
type Message = (Vec<u8>, Vec<u8>);

/// The messages of the dictionaries and the record batch of `batch`.
fn messages(batch: &RecordBatch, compression: Option<CompressionType>) -> (Vec<Message>, Message) {
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let options = options(compression);
    let _ =
        generator.schema_to_bytes_with_dictionary_tracker(&batch.schema(), &mut tracker, &options);
    let (dictionaries, data) = generator
        .encode(
            batch,
            &mut tracker,
            &options,
            &mut IpcWriteContext::default(),
        )
        .unwrap();
    (
        dictionaries
            .into_iter()
            .map(|d| (d.ipc_message, d.arrow_data))
            .collect(),
        (data.ipc_message, data.arrow_data),
    )
}

fn ints() -> RecordBatch {
    RecordBatch::try_from_iter([
        ("a", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        ("b", Arc::new(Int64Array::from(vec![4, 5, 6])) as ArrayRef),
    ])
    .unwrap()
}

fn dictionary() -> RecordBatch {
    let keys: DictionaryArray<Int32Type> = vec!["a", "b", "a"].into_iter().collect();
    RecordBatch::try_from_iter([("d", Arc::new(keys) as ArrayRef)]).unwrap()
}

fn stream(batch: &RecordBatch, compression: Option<CompressionType>) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer =
        StreamWriter::try_new_with_options(&mut out, &batch.schema(), options(compression))
            .unwrap();
    writer.write(batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    out
}

fn reason(e: &KrishivError) -> String {
    assert_eq!(e.error_class().name(), "KRISHIV_INVALID_ARROW_DATA", "{e}");
    e.to_string()
}

#[test]
fn honest_messages_pass() {
    for batch in [ints(), dictionary()] {
        let (dictionaries, (header, body)) = messages(&batch, None);
        let mut admission = IpcAdmission::new();
        for (h, b) in &dictionaries {
            admission.admit(h, b.len()).unwrap();
        }
        admission.admit(&header, body.len()).unwrap();
        admit_ipc_stream(&stream(&batch, None)).unwrap();
    }
}

#[test]
fn compressed_batches_and_dictionaries_are_refused() {
    for codec in [CompressionType::ZSTD, CompressionType::LZ4_FRAME] {
        let (_, (header, body)) = messages(&ints(), Some(codec));
        let e = IpcAdmission::new().admit(&header, body.len()).unwrap_err();
        assert!(reason(&e).contains("compressed"), "{e}");
        let (dictionaries, _) = messages(&dictionary(), Some(codec));
        let (h, b) = &dictionaries[0];
        let e = IpcAdmission::new().admit(h, b.len()).unwrap_err();
        assert!(reason(&e).contains("compressed"), "{e}");
    }
}

/// The refusal comes before any decoding: a compressed stream whose body is not valid zstd is
/// refused as compressed, not as a decode failure; so is a `LocalRelation`'s.
#[test]
fn a_compressed_stream_is_refused_before_it_is_decoded() {
    let mut ipc = stream(&ints(), Some(CompressionType::ZSTD));
    let end = ipc.len() - 8;
    for b in &mut ipc[end - 16..end] {
        *b = 0xA5;
    }
    let e = admit_ipc_stream(&ipc).unwrap_err();
    assert!(reason(&e).contains("compressed"), "{e}");
    let e = RelationStore::decode_ipc(&ipc).unwrap_err();
    assert!(reason(&e).contains("compressed"), "{e}");
}

/// Every buffer entry of `header` (16 bytes each: offset, length) patched to `(0, len)`.
fn every_buffer_over(header: &[u8], len: usize) -> Vec<u8> {
    let message = arrow_ipc::root_as_message(header).unwrap();
    let batch = message.header_as_record_batch().unwrap();
    let entries: Vec<[u8; 16]> = batch
        .buffers()
        .unwrap()
        .iter()
        .map(|b| {
            let mut e = [0u8; 16];
            e[..8].copy_from_slice(&b.offset().to_le_bytes());
            e[8..].copy_from_slice(&b.length().to_le_bytes());
            e
        })
        .collect();
    // The whole vector, not its first entry: `(0, 0)` is 16 zero bytes, found elsewhere too.
    let vector = entries.concat();
    let mut out = header.to_vec();
    let at = out
        .windows(vector.len())
        .position(|w| w == vector.as_slice())
        .expect("buffer vector in the header");
    let mut patched = [0u8; 16];
    patched[8..].copy_from_slice(&i64::try_from(len).unwrap().to_le_bytes());
    for i in 0..entries.len() {
        out[at + 16 * i..at + 16 * (i + 1)].copy_from_slice(&patched);
    }
    out
}

#[test]
fn buffers_declaring_more_than_the_body_are_refused() {
    let (_, (header, body)) = messages(&ints(), None);
    // Each buffer alone fits the body, together they are several times larger.
    let overlapping = every_buffer_over(&header, body.len());
    let e = IpcAdmission::new()
        .admit(&overlapping, body.len())
        .unwrap_err();
    assert!(
        reason(&e).contains("more bytes than the message body"),
        "{e}"
    );
    // A buffer past the end of the body.
    let e = IpcAdmission::new().admit(&header, 8).unwrap_err();
    assert!(
        reason(&e).contains("more bytes than the message body"),
        "{e}"
    );
}

#[test]
fn a_header_that_is_no_message_is_refused() {
    let e = IpcAdmission::new()
        .admit(b"not a flatbuffer", 0)
        .unwrap_err();
    assert!(reason(&e).contains("not valid"), "{e}");
}

#[test]
fn held_dictionaries_are_bounded() {
    let (dictionaries, _) = messages(&dictionary(), None);
    let (header, body) = &dictionaries[0];
    let big = MAX_HELD_DICTIONARY_BYTES / 2 + 1;
    let mut admission = IpcAdmission::new();
    admission.admit(header, big).unwrap();
    // A replacement of the same id holds the new size only.
    admission.admit(header, big).unwrap();
    admission.admit(header, body.len()).unwrap();
    admission.admit(header, big).unwrap();
    // A second id past the bound is refused, and so is a delta that grows one past it.
    let e = admission.hold(7701, false, big).unwrap_err();
    assert!(reason(&e).contains("dictionaries"), "{e}");
    admission.hold(7701, false, 16).unwrap();
    let e = admission.hold(7701, true, big).unwrap_err();
    assert!(reason(&e).contains("dictionaries"), "{e}");
    // A refused message changes nothing held.
    admission
        .hold(7702, false, MAX_HELD_DICTIONARY_BYTES - big - 16)
        .unwrap();
}
