// SPDX-License-Identifier: Apache-2.0
//! Tests of `encrypted_write.rs`: every stream is read back with the reader of
//! `encrypted_file.rs`, whose format Java's files prove.

use bytes::Bytes;
use iceberg::encryption::{AesKeySize, StandardKeyMetadata};

use super::super::encrypted_file::read_encrypted;
use super::super::table_keys::tests::file_keys;
use super::super::tests::local;
use super::EncryptedStream;

const MIB: usize = 1024 * 1024;

fn text(length: usize) -> Vec<u8> {
    (0..=250).cycle().take(length).collect()
}

/// Empty, one byte, a block, a block and a byte, three blocks: given whole and
/// in uneven pieces, the stream reads back, and its key holds its length.
#[tokio::test]
async fn streams_of_every_size_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let (_sched, reg) = local(dir.path());
    let (io, url) = (reg.file_io(), krishiv_exec::files::file_url(dir.path()));
    for (n, length) in [0, 1, MIB, MIB + 1, 3 * MIB].into_iter().enumerate() {
        for piece in [usize::MAX, 400_001] {
            let plain = text(length);
            let mut stream = EncryptedStream::new(file_keys(32)).unwrap();
            let mut stored = Vec::new();
            for part in plain.chunks(piece.min(length.max(1))) {
                for bytes in stream.push(Bytes::copy_from_slice(part)).await.unwrap() {
                    stored.extend_from_slice(&bytes);
                }
                assert!(stream.held() <= 2 * MIB);
            }
            let (last, key) = stream.finish().await.unwrap();
            for bytes in last {
                stored.extend_from_slice(&bytes);
            }
            let blocks = length.div_ceil(MIB).max(1);
            assert_eq!(stored.len(), 8 + length + 28 * blocks, "{length}");
            assert_eq!(&stored[..4], b"AGS1");
            let decoded = StandardKeyMetadata::decode(key.expose()).unwrap();
            assert_eq!(decoded.file_length(), Some(stored.len() as u64));
            assert_eq!(decoded.encryption_key().as_bytes().len(), 32);

            let path = format!("{url}/{n}-{piece}");
            let output = io.new_output(&path).unwrap();
            output.write(Bytes::from(stored)).await.unwrap();
            let read = read_encrypted(&io, "data file", &path, key.expose(), 1 << 30)
                .await
                .unwrap();
            assert!(read[..] == plain[..], "{length} bytes in pieces of {piece}");
        }
    }
}

/// The writer's buffer keeps its memory when its bytes are gone, so it is given
/// no more than one block at a time, and what it keeps is counted until the file
/// ends.
#[tokio::test]
async fn a_large_write_holds_two_blocks_at_most() {
    let mut stream = EncryptedStream::new(file_keys(16)).unwrap();
    assert_eq!(stream.held(), 0);
    // The header leaves with the first bytes.
    let stored = stream.push(Bytes::from(text(1000))).await.unwrap();
    assert_eq!(stored.iter().map(Bytes::len).sum::<usize>(), 8);
    assert_eq!(stream.held(), 2000);
    let stored = stream.push(Bytes::from(text(40 * MIB))).await.unwrap();
    let stored: usize = stored.iter().map(Bytes::len).sum();
    assert_eq!(stored, 40 * (MIB + 28));
    assert_eq!((stream.waiting, stream.longest), (1000, MIB));
    assert_eq!(stream.held(), 2 * MIB);
    // A block's end frees nothing.
    stream.push(Bytes::from(text(MIB - 1000))).await.unwrap();
    assert_eq!((stream.waiting, stream.held()), (0, 2 * MIB));
}

/// No two files share a key or an AAD prefix.
#[test]
fn each_file_has_a_key_of_its_own() {
    let keys = file_keys(16);
    let (a, b) = (keys.generate().unwrap(), keys.generate().unwrap());
    assert_eq!(
        a.encryption_key().as_bytes().len(),
        AesKeySize::Bits128.key_length()
    );
    assert_ne!(a.encryption_key().as_bytes(), b.encryption_key().as_bytes());
    assert_ne!(a.aad_prefix(), b.aad_prefix());
}
