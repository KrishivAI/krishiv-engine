// SPDX-License-Identifier: Apache-2.0
//! Files stored encrypted in blocks and read as their plain bytes
//! ([`FileDecryptor`], [`IoContext::with_decryptors`]).
//!
//! The context of a scan carries one decryptor per encrypted file. To a format
//! such a file looks like a plain one: [`FileRef::size`] is the plain size and
//! every range is one of plain bytes. The reads here widen each range to the
//! whole blocks that hold it, fetch those as they are stored (the same
//! requests, version check, retries and read budget as any read) and decrypt
//! them. A decryptor proves each block it opens; a block that is not genuine
//! fails the read, and none of its bytes are returned.
//!
//! **Nothing plain is shared.** The block cache lies below the decryption and
//! holds stored bytes. The metadata of an encrypted file never enters the
//! scheduler's metadata cache, which every query of the process can look into:
//! it is kept with the file's decryptor and ends with the contexts that hold
//! the key. [`infer_schema_cached`](super::infer_schema_cached) stores nothing
//! for such a file either.

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::{BoxFuture, try_join_all};
use object_store::path::Path;
use tokio::sync::Mutex;

use super::{
    Coalesced, FileRef, IoContext, MetadataPins, StoreId, VersionToken, Waste, coalesce_with,
};
use crate::error::{Result, internal, read_failed};
use crate::format::{FileFormat, FileMetadata, MetadataNeeds};
use crate::options::FormatOptions;

/// Opens the blocks of one encrypted file. It holds the file's key, so its
/// errors must not show it (and there is no `Debug` to do so).
pub trait FileDecryptor: Send + Sync {
    /// The size of the file as stored. A file of another size is not read.
    fn stored_size(&self) -> u64;

    /// The size of the plain bytes.
    fn plain_size(&self) -> u64;

    /// The plain bytes of the whole blocks that hold the plain range `plain`.
    fn whole_blocks(&self, plain: &Range<u64>) -> Range<u64>;

    /// Where the blocks with the plain bytes `blocks`
    /// ([`Self::whole_blocks`]) are in the stored file.
    fn stored_range(&self, blocks: &Range<u64>) -> Range<u64>;

    /// The plain bytes `blocks` from `stored`, the bytes of
    /// [`Self::stored_range`]: all of them, each block proven, or an error.
    fn decrypt(&self, blocks: Range<u64>, stored: Bytes) -> BoxFuture<'_, Result<Bytes>>;
}

/// The decryptors of a scan's encrypted files, by store and path.
#[derive(Default)]
pub struct FileDecryptors {
    files: HashMap<(StoreId, Path), Encrypted>,
}

impl FileDecryptors {
    /// Reads `file` with `decryptor`, and makes its size the plain one.
    pub fn insert(&mut self, file: &mut FileRef, decryptor: Arc<dyn FileDecryptor>) {
        file.size = decryptor.plain_size();
        let entry = Encrypted {
            decryptor,
            metadata: Mutex::default(),
        };
        self.files
            .insert((file.store.clone(), file.path.clone()), entry);
    }
}

impl fmt::Debug for FileDecryptors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileDecryptors")
            .field("files", &self.files.len())
            .finish()
    }
}

/// An encrypted file of a context.
pub(super) struct Encrypted {
    decryptor: Arc<dyn FileDecryptor>,
    /// Its metadata, once read; the lock makes concurrent splits read it once.
    metadata: Mutex<Option<KeptMetadata>>,
}

/// Metadata kept for the splits of one scan.
struct KeptMetadata {
    /// The file it was read from: another one may be at its path later.
    version: VersionToken,
    size: u64,
    format: &'static str,
    options: FormatOptions,
    meta: Arc<dyn FileMetadata>,
    /// Accounts for `meta`.
    _pins: MetadataPins,
}

impl KeptMetadata {
    fn serves(
        &self,
        file: &FileRef,
        format: &str,
        needs: MetadataNeeds,
        options: &FormatOptions,
    ) -> bool {
        self.version == file.version
            && self.size == file.size
            && self.format == format
            && self.options.same_read(options)
            && self.meta.needs().covers(&needs)
    }
}

impl Encrypted {
    /// The file as the store has it.
    fn stored(&self, file: &FileRef) -> FileRef {
        FileRef {
            size: self.decryptor.stored_size(),
            ..file.clone()
        }
    }

    /// The runs of whole blocks to read for `ranges`, in plain bytes.
    fn plan(&self, io: &IoContext, ranges: &[Range<u64>]) -> Coalesced {
        let blocks: Vec<Range<u64>> = ranges
            .iter()
            .filter(|r| r.start < r.end)
            .map(|r| self.decryptor.whole_blocks(r))
            .collect();
        // No gaps: a block nobody asked for is not decrypted.
        let waste = Waste {
            floor: 0,
            divisor: u64::MAX,
        };
        coalesce_with(&blocks, 0, io.config().max_request_bytes, waste)
    }

    /// The memory a read of `ranges` takes: the stored blocks and the plain ones.
    pub(super) fn request_bytes(&self, io: &IoContext, ranges: &[Range<u64>]) -> u64 {
        let runs = self.plan(io, ranges).requests;
        runs.iter()
            .map(|r| {
                let stored = self.decryptor.stored_range(r);
                (r.end - r.start).saturating_add(stored.end.saturating_sub(stored.start))
            })
            .fold(0, u64::saturating_add)
    }

    /// The plain bytes of each of `ranges`, which lie within the file.
    pub(super) async fn get_ranges(
        &self,
        io: &IoContext,
        file: &FileRef,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>> {
        if file.size != self.decryptor.plain_size() {
            return Err(internal("an encrypted file without its plain size"));
        }
        let stored_file = self.stored(file);
        let Coalesced {
            requests, owner, ..
        } = self.plan(io, ranges);
        let runs = try_join_all(requests.iter().map(|run| async {
            let stored = self.decryptor.stored_range(run);
            let bytes = io.get_one(&stored_file, stored).await?;
            let plain = self.decryptor.decrypt(run.clone(), bytes).await?;
            if plain.len() as u64 != run.end - run.start {
                return Err(read_failed(&file.display_path(), "a short decrypted block"));
            }
            Ok(plain)
        }))
        .await?;
        let mut owner = owner.into_iter();
        ranges
            .iter()
            .map(|r| {
                if r.start >= r.end {
                    return Ok(Bytes::new());
                }
                let at = owner
                    .next()
                    .ok_or_else(|| internal("range without a request"))?;
                let (run, plain) = (&requests[at], &runs[at]);
                if r == run {
                    return Ok(plain.clone());
                }
                let part = usize::try_from(r.start - run.start)
                    .ok()
                    .zip(usize::try_from(r.end - run.start).ok())
                    .and_then(|(a, b)| plain.get(a..b))
                    .ok_or_else(|| internal("range outside its blocks"))?;
                // Copied: the caller holds its ranges, not the whole blocks.
                Ok(Bytes::copy_from_slice(part))
            })
            .collect()
    }

    /// [`IoContext::read_metadata`] for this file, past the shared cache.
    pub(super) async fn read_metadata<F: FileFormat + ?Sized>(
        &self,
        io: &IoContext,
        format: &F,
        file: &FileRef,
        needs: MetadataNeeds,
        options: &FormatOptions,
    ) -> Result<Arc<dyn FileMetadata>> {
        let mut kept = self.metadata.lock().await;
        if let Some(k) = kept
            .as_ref()
            .filter(|k| k.serves(file, format.name(), needs, options))
        {
            io.count(|c| &c.cache_hits, 1);
            return Ok(Arc::clone(&k.meta));
        }
        io.count(|c| &c.cache_misses, 1);
        let meta = format
            .read_metadata(io, file, needs, options)
            .await
            .map_err(|e| e.into_error(&file.display_path()))?;
        if let Some(budget) = io.read_budget().filter(|_| meta.whole_file().is_some()) {
            budget.read_whole(file);
        }
        // What the pins have no room for is read again by the next split.
        let mut pins = io.metadata_pins();
        *kept = pins.pin(&meta).then(|| KeptMetadata {
            version: file.version.clone(),
            size: file.size,
            format: format.name(),
            options: options.clone(),
            meta: Arc::clone(&meta),
            _pins: pins,
        });
        Ok(meta)
    }

    /// [`IoContext::cached_metadata`] for this file.
    pub(super) fn cached_metadata(
        &self,
        file: &FileRef,
        format: &str,
        needs: MetadataNeeds,
        options: &FormatOptions,
    ) -> Option<Arc<dyn FileMetadata>> {
        let kept = self.metadata.try_lock().ok()?;
        kept.as_ref()
            .filter(|k| k.serves(file, format, needs, options))
            .map(|k| Arc::clone(&k.meta))
    }
}

impl IoContext {
    /// A clone of this context that reads the files of `decryptors` as their
    /// plain bytes, instead of those this context had decryptors for.
    /// Everything else is shared with this context.
    #[must_use]
    pub fn with_decryptors(&self, decryptors: FileDecryptors) -> IoContext {
        IoContext {
            decryptors: (!decryptors.files.is_empty()).then(|| Arc::new(decryptors)),
            ..self.clone()
        }
    }

    /// `file` when this context decrypts it.
    pub(super) fn encrypted(&self, file: &FileRef) -> Option<&Encrypted> {
        let files = &self.decryptors.as_ref()?.files;
        files.get(&(file.store.clone(), file.path.clone()))
    }

    /// Whether this context decrypts `file`: then nothing learnt from it may
    /// enter a cache other queries share.
    #[must_use]
    pub fn is_encrypted(&self, file: &FileRef) -> bool {
        self.encrypted(file).is_some()
    }

    /// `file` with the size the store has it in, to compare with a `head`.
    pub(crate) fn as_stored(&self, file: &FileRef) -> FileRef {
        match self.encrypted(file) {
            Some(e) if file.size == e.decryptor.plain_size() => e.stored(file),
            _ => file.clone(),
        }
    }

    /// What a read of `range` has to read: the whole blocks of an encrypted
    /// file, `range` itself of any other. A reader of many small ranges keeps
    /// these bytes instead of decrypting a block for each.
    pub(crate) fn blocks_around(&self, file: &FileRef, range: Range<u64>) -> Range<u64> {
        match self.encrypted(file) {
            Some(e) if range.start < range.end => e.decryptor.whole_blocks(&range),
            _ => range,
        }
    }
}

#[cfg(test)]
#[path = "decrypt_tests.rs"]
mod tests;
