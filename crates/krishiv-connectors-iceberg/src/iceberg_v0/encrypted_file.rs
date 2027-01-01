// SPDX-License-Identifier: Apache-2.0
//! Reads a file of an encrypted table that is an AGS1 stream (Iceberg's "AES
//! GCM stream"): manifest lists, manifests, deletion vector Puffin files and
//! Avro data files.
//!
//! - **Length**: the one the key metadata records, never the store's or a
//!   manifest list's. Each block is authenticated by its position alone, so
//!   only this length shows that a file was cut at a block boundary. Key
//!   metadata without it is refused, as Java does.
//! - **Header**: the magic and the block size are checked before any block.
//! - **Blocks**: a data or delete file is read by range ([`EncryptedBlocks`]),
//!   each block proven before any of its bytes are used; the metadata files are
//!   read whole.
//! - **Secrets**: no error carries a byte of the key metadata, which holds the
//!   file's key in plain, or the text of an error of its decoder.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use iceberg::encryption::{AesGcmCipher, AesGcmFileRead, StandardKeyMetadata};
use iceberg::io::{FileIO, FileRead};
use krishiv_common::error::{KrishivError, KrishivIcebergDecryptionFailed};
use krishiv_io::FileDecryptor;

use super::scan::read_whole;

const MAGIC: [u8; 4] = *b"AGS1";
const HEADER_LEN: usize = 8;
/// The only block size Iceberg writes or reads.
const PLAIN_BLOCK_SIZE: u32 = 1024 * 1024;
/// A full block as stored: its nonce, its text and its tag.
const STORED_BLOCK_SIZE: u64 = 12 + PLAIN_BLOCK_SIZE as u64 + 16;

/// The decrypted bytes of the AGS1 file at `location`, whose key metadata is
/// `key_metadata`. `kind` names the file in errors ("manifest"). A file longer
/// than `max_bytes` is refused before any request.
///
/// # Errors
/// `KRISHIV_ICEBERG_DECRYPTION_FAILED` for unusable key metadata and for a
/// file that is not the one encrypted with it, a longer one included; else as
/// [`read_whole`].
pub(crate) async fn read_encrypted(
    io: &FileIO,
    kind: &str,
    location: &str,
    key_metadata: &[u8],
    max_bytes: u64,
) -> Result<Bytes, KrishivError> {
    let file = EncryptedFile::new(kind, location, key_metadata)?;
    let bytes = read_whole(io, kind, location, Some(file.length), max_bytes)
        .await?
        .map_err(|_| file.failed("it is longer than its key metadata records"))?;
    file.decrypt(bytes).await
}

/// An AGS1 file and the key metadata it is opened with.
pub(crate) struct EncryptedFile {
    kind: String,
    location: String,
    key: StandardKeyMetadata,
    /// The recorded length of the encrypted file: exactly what to read of it.
    pub(crate) length: u64,
}

impl EncryptedFile {
    /// # Errors
    /// `KRISHIV_ICEBERG_DECRYPTION_FAILED` for key metadata that cannot be read
    /// or does not record the file's length.
    pub(crate) fn new(
        kind: &str,
        location: &str,
        key_metadata: &[u8],
    ) -> Result<Self, KrishivError> {
        let failed = |reason| decryption_failed(kind, location, reason);
        let key = StandardKeyMetadata::decode(key_metadata)
            .map_err(|_| failed("its key metadata cannot be read"))?;
        let length = key
            .file_length()
            .ok_or_else(|| failed("its key metadata does not record the length of the file"))?;
        Ok(Self {
            kind: kind.to_owned(),
            location: location.to_owned(),
            key,
            length,
        })
    }

    fn failed(&self, reason: &'static str) -> KrishivError {
        decryption_failed(&self.kind, &self.location, reason)
    }

    /// The plain bytes of `bytes`, the first `length` bytes of the file.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_DECRYPTION_FAILED` when they are not the file encrypted
    /// with this key.
    pub(crate) async fn decrypt(&self, bytes: Bytes) -> Result<Bytes, KrishivError> {
        self.check_header(&bytes)?;
        let reader = self.reader(Window { start: 0, bytes })?;
        // An empty stream has one block, whose tag this read checks too.
        self.open(&reader, 0..reader.plaintext_length()).await
    }

    /// Checks the header at the start of `bytes`, the start of the file.
    fn check_header(&self, bytes: &Bytes) -> Result<(), KrishivError> {
        let header = bytes
            .get(..HEADER_LEN)
            .ok_or_else(|| self.failed("it is too short"))?;
        let (magic, block_size) = header.split_at(MAGIC.len());
        if magic != MAGIC {
            return Err(self.failed("it is not an encrypted file"));
        }
        if block_size != PLAIN_BLOCK_SIZE.to_le_bytes() {
            return Err(self.failed("its block size is not 1 MiB"));
        }
        Ok(())
    }

    fn reader(&self, stored: Window) -> Result<AesGcmFileRead, KrishivError> {
        AesGcmFileRead::new(
            Box::new(stored),
            Arc::new(AesGcmCipher::new(self.key.encryption_key().clone())),
            self.key.aad_prefix().unwrap_or_default().into(),
            self.length,
        )
        .map_err(|_| self.failed("its length is not one of an encrypted file"))
    }

    async fn open(
        &self,
        reader: &AesGcmFileRead,
        plain: Range<u64>,
    ) -> Result<Bytes, KrishivError> {
        reader
            .read(plain)
            .await
            .map_err(|_| self.failed("it was changed, or was encrypted with another key"))
    }
}

/// An AGS1 file read by range: how an Avro data or delete file is read.
pub(crate) struct EncryptedBlocks {
    file: EncryptedFile,
    plain_size: u64,
}

impl EncryptedBlocks {
    /// # Errors
    /// `KRISHIV_ICEBERG_DECRYPTION_FAILED` for a recorded length no encrypted
    /// file has.
    pub(crate) fn new(file: EncryptedFile) -> Result<Self, KrishivError> {
        let nothing = Window {
            start: 0,
            bytes: Bytes::new(),
        };
        let plain_size = file.reader(nothing)?.plaintext_length();
        Ok(Self { file, plain_size })
    }
}

/// The start of block `index` in the stored file.
fn stored_start(index: u64) -> u64 {
    HEADER_LEN as u64 + index * STORED_BLOCK_SIZE
}

impl FileDecryptor for EncryptedBlocks {
    fn stored_size(&self) -> u64 {
        self.file.length
    }

    fn plain_size(&self) -> u64 {
        self.plain_size
    }

    fn whole_blocks(&self, plain: &Range<u64>) -> Range<u64> {
        let block = u64::from(PLAIN_BLOCK_SIZE);
        let end = plain.end.div_ceil(block).saturating_mul(block);
        plain.start / block * block..end.min(self.plain_size)
    }

    /// With the header before the first block, which [`Self::decrypt`] checks.
    fn stored_range(&self, blocks: &Range<u64>) -> Range<u64> {
        let block = u64::from(PLAIN_BLOCK_SIZE);
        let start = match blocks.start / block {
            0 => 0,
            index => stored_start(index),
        };
        start..stored_start(blocks.end.div_ceil(block)).min(self.file.length)
    }

    fn decrypt(
        &self,
        blocks: Range<u64>,
        stored: Bytes,
    ) -> BoxFuture<'_, Result<Bytes, KrishivError>> {
        Box::pin(async move {
            if blocks.start == 0 {
                self.file.check_header(&stored)?;
            }
            let start = self.stored_range(&blocks).start;
            let window = Window {
                start,
                bytes: stored,
            };
            self.file.open(&self.file.reader(window)?, blocks).await
        })
    }
}

/// `KRISHIV_ICEBERG_DECRYPTION_FAILED` for the file at `path`; `reason` is a
/// fixed text, never one that comes from the key metadata.
pub(crate) fn decryption_failed(kind: &str, path: &str, reason: &'static str) -> KrishivError {
    KrishivIcebergDecryptionFailed {
        kind: kind.to_owned(),
        path: path.to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

/// The bytes of the stored file from `start` on, for the crate's decrypting
/// reader.
struct Window {
    start: u64,
    bytes: Bytes,
}

#[async_trait::async_trait]
impl FileRead for Window {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        let at = |offset: u64| usize::try_from(offset.checked_sub(self.start)?).ok();
        let part = at(range.start)
            .zip(at(range.end))
            .filter(|(start, end)| start <= end && *end <= self.bytes.len());
        match part {
            Some((start, end)) => Ok(self.bytes.slice(start..end)),
            None => Err(iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                "a range outside the bytes read",
            )),
        }
    }
}

#[cfg(test)]
#[path = "encrypted_file_tests.rs"]
pub(super) mod tests;
