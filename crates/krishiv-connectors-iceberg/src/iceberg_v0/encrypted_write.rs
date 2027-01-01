// SPDX-License-Identifier: Apache-2.0
//! Encrypts a data file as it is written: Iceberg's AGS1 stream between an
//! encoder and the upload, a block (1 MiB) at a time.
//!
//! `krishiv-io`'s `Upload` is no iceberg-rust `FileWrite`, so the crate's
//! encrypting writer writes into a queue here, which the caller ships. At most
//! one plain block waits for the rest of it ([`EncryptedStream::held`]).
//!
//! Files written whole (manifests, deletion vectors) use
//! [`FileKeys::write`](super::table_keys::FileKeys::write).

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use iceberg::encryption::{AesGcmCipher, AesGcmFileWrite, StandardKeyMetadata};
use iceberg::io::{FileMetadata, FileWrite};
use krishiv_common::error::KrishivError;

use super::storage::from_iceberg;
use super::table_keys::{FileKeys, encode};
use crate::plan::KeyMetadata;

/// The stored bytes not shipped yet, and how many there were in all.
#[derive(Default)]
struct Queue {
    chunks: Vec<Bytes>,
    length: u64,
}

/// The queue's writing end.
struct Sink(Arc<Mutex<Queue>>);

fn lock(queue: &Mutex<Queue>) -> MutexGuard<'_, Queue> {
    queue.lock().unwrap_or_else(PoisonError::into_inner)
}

#[async_trait::async_trait]
impl FileWrite for Sink {
    async fn write(&mut self, bytes: Bytes) -> iceberg::Result<()> {
        let mut queue = lock(&self.0);
        queue.length += bytes.len() as u64;
        queue.chunks.push(bytes);
        Ok(())
    }

    async fn close(&mut self) -> iceberg::Result<FileMetadata> {
        Ok(FileMetadata {
            size: lock(&self.0).length,
        })
    }
}

/// One data file's encryption, with a key of its own.
pub(super) struct EncryptedStream {
    writer: AesGcmFileWrite,
    queue: Arc<Mutex<Queue>>,
    key: StandardKeyMetadata,
    /// The plain bytes given.
    plain: u64,
}

impl EncryptedStream {
    /// # Errors
    /// As [`FileKeys::generate`].
    pub(super) fn new(keys: FileKeys) -> Result<Self, KrishivError> {
        let key = keys.generate()?;
        let queue = Arc::new(Mutex::new(Queue::default()));
        let writer = AesGcmFileWrite::new(
            Box::new(Sink(Arc::clone(&queue))),
            Arc::new(AesGcmCipher::new(key.encryption_key().clone())),
            key.aad_prefix().unwrap_or_default(),
        );
        Ok(Self {
            writer,
            queue,
            key,
            plain: 0,
        })
    }

    /// The bytes to store for `plain`, the file's next bytes: those of the
    /// blocks it completes.
    ///
    /// # Errors
    /// The cipher's.
    pub(super) async fn push(&mut self, plain: Bytes) -> Result<Vec<Bytes>, KrishivError> {
        self.plain += plain.len() as u64;
        self.writer.write(plain).await.map_err(from_iceberg)?;
        Ok(self.take())
    }

    /// Ends the file: its last bytes, and the key metadata it is read with.
    ///
    /// # Errors
    /// The cipher's.
    pub(super) async fn finish(mut self) -> Result<(Vec<Bytes>, KeyMetadata), KrishivError> {
        let stored = self.writer.close().await.map_err(from_iceberg)?;
        let key = encode(&self.key.clone().with_file_length(stored.size))?;
        Ok((self.take(), key))
    }

    fn take(&self) -> Vec<Bytes> {
        std::mem::take(&mut lock(&self.queue).chunks)
    }

    /// The plain bytes waiting for the rest of their block.
    pub(super) fn held(&self) -> usize {
        usize::try_from(self.plain % (1024 * 1024)).unwrap_or(usize::MAX)
    }
}

#[cfg(test)]
#[path = "encrypted_write_tests.rs"]
mod tests;
