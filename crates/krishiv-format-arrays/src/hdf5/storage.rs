// SPDX-License-Identifier: Apache-2.0
//! The bytes of the file, from an async [`ReadAt`] to the blocking reads of
//! `hdf5-reader`, and its errors back.

use std::sync::{Arc, Mutex, PoisonError};

use futures::executor::block_on;
use hdf5_reader::error::Error;
use hdf5_reader::storage::DynStorage;
use hdf5_reader::{
    BlockCacheStorage, ExternalFileResolver, ExternalLinkResolver, Hdf5File as RawFile, Storage,
    StorageBuffer,
};
use krishiv_io::{FormatError, ReadAt};

use crate::error::{bad_chunk, bad_metadata, clean, printable, too_large, unsupported};

/// Metadata is many reads of a few bytes, close together: they are answered
/// from blocks of this size.
const BLOCK: usize = 256 * 1024;
const BLOCKS: usize = 64;
/// Names of linked files kept to report: how many, how long one may be, and
/// their bytes together. More are left out of the report.
const MAX_LINKED_FILES: usize = 1024;
const MAX_LINKED_NAME: usize = 4096;
const MAX_LINKED_BYTES: usize = 256 * 1024;

/// `ReadAt`, waited for on the calling thread. No read is longer than `max`.
struct Direct {
    source: Arc<dyn ReadAt>,
    max: usize,
}

impl Storage for Direct {
    fn len(&self) -> u64 {
        self.source.size()
    }

    fn read_range(&self, offset: u64, len: usize) -> hdf5_reader::error::Result<StorageBuffer> {
        // Checked here, so a damaged address is not sent to the store.
        let end = u64::try_from(len).ok().and_then(|n| offset.checked_add(n));
        let Some(end) = end.filter(|end| *end <= self.len()) else {
            return Err(Error::OffsetOutOfBounds(offset));
        };
        if len > self.max {
            return Err(raise(too_large("HDF5 read", self.max)));
        }
        if len == 0 {
            return Ok(StorageBuffer::from_vec(Vec::new()));
        }
        let bytes = block_on(self.source.read_at(offset..end)).map_err(raise)?;
        if bytes.len() != len {
            return Err(raise(bad_chunk("a read of an HDF5 file came back short")));
        }
        StorageBuffer::from_shared_owner(Arc::new(bytes), 0, len)
    }
}

/// Small reads through the block cache, large ones (chunks, contiguous data)
/// as one request each.
struct Split {
    direct: DynStorage,
    cached: BlockCacheStorage,
}

impl Storage for Split {
    fn len(&self) -> u64 {
        self.direct.len()
    }

    fn read_range(&self, offset: u64, len: usize) -> hdf5_reader::error::Result<StorageBuffer> {
        if len >= BLOCK {
            self.direct.read_range(offset, len)
        } else {
            self.cached.read_range(offset, len)
        }
    }
}

/// The storage of `source`, for a file whose largest value is `largest` bytes.
pub(super) fn storage(source: Arc<dyn ReadAt>, largest: usize) -> DynStorage {
    // A block is read for any small value, and a compressed chunk can be a
    // little larger than what it holds.
    let max = largest.saturating_add(BLOCK);
    let direct: DynStorage = Arc::new(Direct { source, max });
    let cached = BlockCacheStorage::new(Arc::clone(&direct), BLOCK, BLOCKS);
    Arc::new(Split { direct, cached })
}

/// Refuses datasets whose data is in other files.
pub(super) struct NoExternalFiles;

impl ExternalFileResolver for NoExternalFiles {
    fn resolve_external_file(
        &self,
        filename: &str,
    ) -> hdf5_reader::error::Result<Option<DynStorage>> {
        Err(raise(unsupported(format!(
            "HDF5 data in the external file '{}'",
            printable(filename)
        ))))
    }
}

/// Follows no link to another file, and remembers the files.
#[derive(Default)]
pub(super) struct LinkedFiles(Mutex<Vec<String>>);

impl LinkedFiles {
    pub(super) fn names(&self) -> Vec<String> {
        (self.0.lock().unwrap_or_else(PoisonError::into_inner)).clone()
    }
}

impl ExternalLinkResolver for LinkedFiles {
    fn resolve_external_link(&self, filename: &str) -> hdf5_reader::error::Result<Option<RawFile>> {
        let mut names = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let bytes: usize = names.iter().map(String::len).sum();
        if names.len() < MAX_LINKED_FILES
            && filename.len() <= MAX_LINKED_NAME
            && bytes.saturating_add(filename.len()) <= MAX_LINKED_BYTES
            && names.iter().all(|n| n != filename)
        {
            names.push(filename.to_owned());
        }
        Ok(None)
    }
}

/// `e`, carried through `hdf5-reader`; [`lower`] takes it out again.
pub(super) fn raise(e: FormatError) -> Error {
    Error::Io(std::io::Error::other(e))
}

/// The error of `hdf5-reader` as one of ours.
pub(super) fn lower(e: Error) -> FormatError {
    match e {
        // The path is the caller's; the inner error says what is wrong.
        Error::Context { source, .. } => lower(*source),
        Error::Io(e) => match e.downcast::<FormatError>() {
            Ok(e) => e,
            Err(e) => bad_chunk(format!("an HDF5 file cannot be read: {e}")),
        },
        Error::UnsupportedLayoutClass(3) => unsupported("HDF5 virtual datasets"),
        Error::UnsupportedLayoutClass(n) => unsupported(format!("HDF5 layout class {n}")),
        Error::UnsupportedFilter(what) => unsupported(format!("HDF5 {}", clean(&what))),
        // More than a limit allows: valid perhaps, and not read.
        Error::ResourceLimit(what) => over_limit(&what),
        e @ (Error::UnsupportedSuperblockVersion(_)
        | Error::UnsupportedObjectHeaderVersion(_)
        | Error::UnsupportedBTreeVersion(_)
        | Error::UnsupportedSymbolTableNodeVersion(_)
        | Error::UnsupportedLocalHeapVersion(_)) => {
            unsupported(format!("HDF5: {}", clean(&e.to_string())))
        }
        e @ (Error::DecompressionError(_) | Error::FilterError(_)) => bad_chunk(format!(
            "an HDF5 chunk is damaged: {}",
            clean(&e.to_string())
        )),
        e => bad_metadata(format!("HDF5: {}", clean(&e.to_string()))),
    }
}

/// `ChunkTooLarge` for a limit that `hdf5-reader` met. Its message names the
/// limit: "... exceeds the 100 byte read limit".
fn over_limit(what: &str) -> FormatError {
    let limit = (what.rsplit_once(" byte "))
        .and_then(|(head, _)| head.rsplit(' ').next())
        .and_then(|n| n.parse().ok());
    match limit {
        Some(limit) => too_large("HDF5", limit),
        None => unsupported(format!("an HDF5 file this large ({})", clean(what))),
    }
}

#[cfg(test)]
mod tests {
    use hdf5_reader::error::Error;
    use krishiv_io::FormatError;

    use super::lower;

    #[test]
    fn limits_of_the_parser_are_limit_errors() {
        for what in [
            "object header exceeds the 7 byte header limit",
            "read of 9 elements (90 bytes) exceeds the 7 byte read limit",
            "decoded chunk of 9 bytes exceeds the 7 byte chunk limit",
        ] {
            let e = lower(Error::ResourceLimit(what.into()));
            assert!(
                matches!(e, FormatError::ChunkTooLarge { limit: 7, .. }),
                "{e:?}"
            );
        }
        let e = lower(Error::InvalidData("a\u{1b}[2J".into()));
        assert!(!e.to_string().contains('\u{1b}'), "{e}");
    }
}
