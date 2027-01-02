// SPDX-License-Identifier: Apache-2.0
//! Tests of [`read_encrypted`]: the files Iceberg Java 1.12.0 wrote
//! (`tests/fixtures/iceberg-1.12.0/encryption/`), and changed files, each of
//! which must fail.

use std::path::{Path, PathBuf};

use iceberg::encryption::{AesGcmCipher, SecureKey, StandardKeyMetadata};
use iceberg::spec::Manifest;
use krishiv_common::error::{ErrorClass, KrishivError};
use serde_json::Value;

use super::super::tests::local;
use super::{Bytes, PLAIN_BLOCK_SIZE, read_encrypted};

pub(in super::super) const KEY: [u8; 16] = [7; 16];
pub(in super::super) const AAD: &[u8] = b"aad-prefix";
pub(in super::super) const BLOCK: usize = PLAIN_BLOCK_SIZE as usize;
/// The encrypted size of a full block: nonce, ciphertext and tag.
pub(in super::super) const CIPHER_BLOCK: usize = 12 + BLOCK + 16;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-1.12.0/encryption/wh")
}

fn expected() -> Value {
    serde_json::from_slice(&std::fs::read(fixtures().join("EXPECTED.json")).unwrap()).unwrap()
}

fn unhex(v: &Value) -> Vec<u8> {
    let s = v.as_str().unwrap();
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

pub(in super::super) fn key_metadata(key: &[u8], aad: &[u8], length: usize) -> Vec<u8> {
    StandardKeyMetadata::try_new(key)
        .unwrap()
        .with_aad_prefix(aad)
        .with_file_length(length as u64)
        .encode()
        .unwrap()
        .into_vec()
}

fn plain(n: usize) -> Vec<u8> {
    (0..n)
        .map(|i| u8::try_from(i * 31 % 251).unwrap())
        .collect()
}

/// `data` as an AGS1 stream, built from the format's description and not with
/// the crate's writer.
pub(in super::super) fn encrypt(data: &[u8]) -> Vec<u8> {
    let cipher = AesGcmCipher::new(SecureKey::new(&KEY).unwrap());
    let mut out = b"AGS1".to_vec();
    out.extend(PLAIN_BLOCK_SIZE.to_le_bytes());
    let mut blocks: Vec<&[u8]> = data.chunks(BLOCK).collect();
    if blocks.is_empty() {
        blocks.push(&[]);
    }
    for (i, block) in blocks.into_iter().enumerate() {
        let mut aad = AAD.to_vec();
        aad.extend(u32::try_from(i).unwrap().to_le_bytes());
        out.extend(cipher.encrypt(block, Some(&aad)).unwrap());
    }
    out
}

async fn read(file: &[u8], key_metadata: &[u8], max: u64) -> Result<Bytes, KrishivError> {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("f"), file).unwrap();
    let (_sched, reg) = local(dir.path());
    let path = format!("{}/f", krishiv_exec::files::file_url(dir.path()));
    read_encrypted(&reg.file_io(), "manifest", &path, key_metadata, max).await
}

async fn assert_fails(file: &[u8], key_metadata: &[u8], reason: &str) {
    let e = read(file, key_metadata, u64::MAX).await.unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergDecryptionFailed,
        "{e}"
    );
    assert!(e.to_string().contains(reason), "{e}");
}

#[tokio::test]
async fn javas_streams_decrypt() {
    let expected = expected();
    let streams = expected["streams"].as_object().unwrap();
    assert_eq!(streams.len(), 3);
    for (n, s) in streams {
        let file = std::fs::read(fixtures().join(format!("ags1/{n}.bin"))).unwrap();
        let key = key_metadata(&unhex(&s["key"]), &unhex(&s["aad_prefix"]), file.len());
        let bytes = read(&file, &key, u64::MAX).await.unwrap();
        assert_eq!(&bytes[..], plain(n.parse().unwrap()), "{n} bytes");
    }
}

/// Every manifest of every fixture table, with keys of 16, 24 and 32 bytes.
#[tokio::test]
async fn javas_manifests_decrypt_and_parse() {
    let expected = expected();
    let mut key_lengths = std::collections::BTreeSet::new();
    for (table, t) in expected["tables"].as_object().unwrap() {
        for (path, f) in t["files"].as_object().unwrap() {
            if f["kind"] != "manifest" {
                continue;
            }
            let file = std::fs::read(fixtures().join(path.strip_prefix("/wh/").unwrap())).unwrap();
            assert_eq!(f["length"], file.len(), "{table} {path}");
            let key = unhex(&f["key"]);
            key_lengths.insert(key.len());
            let key = key_metadata(&key, &unhex(&f["aad_prefix"]), file.len());
            let bytes = read(&file, &key, u64::MAX).await.unwrap();
            let manifest = Manifest::parse_avro(&bytes).unwrap();
            assert!(!manifest.entries().is_empty(), "{table} {path}");
        }
    }
    assert_eq!(key_lengths.into_iter().collect::<Vec<_>>(), [16, 24, 32]);
}

#[tokio::test]
async fn streams_around_the_block_size_decrypt() {
    for n in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 3 * BLOCK] {
        let data = plain(n);
        let file = encrypt(&data);
        let bytes = read(&file, &key_metadata(&KEY, AAD, file.len()), u64::MAX)
            .await
            .unwrap();
        assert!(bytes[..] == data[..], "{n} bytes");
    }
}

#[tokio::test]
async fn a_changed_file_fails() {
    let changed = "it was changed, or was encrypted with another key";
    let file = encrypt(&plain(2 * BLOCK + 10));
    let key = key_metadata(&KEY, AAD, file.len());

    // A byte of the first nonce, of a block's text and of the last tag.
    for at in [8, 8 + CIPHER_BLOCK + 500, file.len() - 1] {
        let mut f = file.clone();
        f[at] ^= 1;
        assert_fails(&f, &key, changed).await;
    }
    // The first two blocks in the other order.
    let mut f = file.clone();
    f[8..8 + 2 * CIPHER_BLOCK].rotate_left(CIPHER_BLOCK);
    assert_fails(&f, &key, changed).await;
    // Another key, and another file's AAD prefix.
    assert_fails(&file, &key_metadata(&[8; 16], AAD, file.len()), changed).await;
    assert_fails(&file, &key_metadata(&KEY, b"other", file.len()), changed).await;
    // An empty stream is authenticated too.
    let mut f = encrypt(&[]);
    f[20] ^= 1;
    assert_fails(&f, &key_metadata(&KEY, AAD, f.len()), changed).await;
}

#[tokio::test]
async fn a_changed_header_or_a_plain_file_fails() {
    let file = encrypt(&plain(100));
    let key = key_metadata(&KEY, AAD, file.len());
    let mut f = file.clone();
    f[3] = b'2';
    assert_fails(&f, &key, "it is not an encrypted file").await;
    assert_fails(&plain(file.len()), &key, "it is not an encrypted file").await;
    let mut f = file.clone();
    f[4] = 1;
    assert_fails(&f, &key, "its block size is not 1 MiB").await;
    assert_fails(&file[..7], &key_metadata(&KEY, AAD, 7), "it is too short").await;
    // The header alone, and a last block too short for its nonce and tag.
    for n in [8, 35] {
        let key = key_metadata(&KEY, AAD, n);
        assert_fails(
            &file[..n],
            &key,
            "its length is not one of an encrypted file",
        )
        .await;
    }
}

/// The blocks left are each genuine: only the recorded length tells.
#[tokio::test]
async fn a_file_cut_or_extended_at_a_block_boundary_fails() {
    let file = encrypt(&plain(2 * BLOCK));
    let cut = &file[..8 + CIPHER_BLOCK];
    let whole = key_metadata(&KEY, AAD, file.len());
    assert!(read(cut, &whole, u64::MAX).await.is_err());
    let short = key_metadata(&KEY, AAD, cut.len());
    assert!(read(&file, &short, u64::MAX).await.is_err());
}

#[tokio::test]
async fn unusable_key_metadata_fails_without_showing_the_key() {
    let file = encrypt(&plain(100));
    let unreadable = "its key metadata cannot be read";
    // Version 1; a 16-byte key; the AAD prefix null; then the length, an
    // optional long, as zigzag varints.
    let with_length = |length: &[u8]| {
        let mut m = vec![1, 32];
        m.extend([b'K'; 16]);
        m.push(0);
        m.extend(length);
        m
    };
    assert_fails(
        &file,
        &with_length(&[0]),
        "its key metadata does not record the length of the file",
    )
    .await;
    // The length -1.
    assert_fails(&file, &with_length(&[2, 1]), unreadable).await;
    let mut other_version = with_length(&[0]);
    other_version[0] = 2;
    let mut key_of_15 = with_length(&[0]);
    key_of_15[1] = 30;
    for m in [&[][..], &[1], &other_version, &key_of_15] {
        let e = read(&file, m, u64::MAX).await.unwrap_err();
        assert!(e.to_string().contains(unreadable), "{e}");
        for shown in ["KKK", "75, 75", "4b4b", "4B4B"] {
            assert!(!format!("{e} {e:?}").contains(shown), "{e:?}");
        }
    }
}

/// The recorded length is checked against the limit before a request: the file
/// does not exist here.
#[tokio::test]
async fn a_recorded_length_over_the_limit_is_refused_before_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let (_sched, reg) = local(dir.path());
    let path = format!("{}/absent", krishiv_exec::files::file_url(dir.path()));
    for length in [101, usize::try_from(i64::MAX).unwrap()] {
        let key = key_metadata(&KEY, AAD, length);
        let e = read_encrypted(&reg.file_io(), "manifest", &path, &key, 100)
            .await
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
    }
}
