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

use crate::error::{bad_chunk, bad_metadata, printable, unsupported};

/// Metadata is many reads of a few bytes, close together: they are answered
/// from blocks of this size.
const BLOCK: usize = 256 * 1024;
const BLOCKS: usize = 64;
/// Names of linked files kept to report.
const MAX_LINKED_FILES: usize = 1024;

/// `ReadAt`, waited for on the calling thread.
struct Direct(Arc<dyn ReadAt>);

impl Storage for Direct {
    fn len(&self) -> u64 {
        self.0.size()
    }

    fn read_range(&self, offset: u64, len: usize) -> hdf5_reader::error::Result<StorageBuffer> {
        // Checked here, so a damaged address is not sent to the store.
        let end = u64::try_from(len).ok().and_then(|n| offset.checked_add(n));
        let Some(end) = end.filter(|end| *end <= self.len()) else {
            return Err(Error::OffsetOutOfBounds(offset));
        };
        if len == 0 {
            return Ok(StorageBuffer::from_vec(Vec::new()));
        }
        let bytes = block_on(self.0.read_at(offset..end)).map_err(raise)?;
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

pub(super) fn storage(source: Arc<dyn ReadAt>) -> DynStorage {
    let direct: DynStorage = Arc::new(Direct(source));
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
        if names.len() < MAX_LINKED_FILES && names.iter().all(|n| n != filename) {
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
        Error::UnsupportedFilter(what) => unsupported(format!("HDF5 {what}")),
        // More than a limit allows: valid perhaps, and not read.
        Error::ResourceLimit(what) => unsupported(format!("an HDF5 file this large ({what})")),
        e @ (Error::UnsupportedSuperblockVersion(_)
        | Error::UnsupportedObjectHeaderVersion(_)
        | Error::UnsupportedBTreeVersion(_)
        | Error::UnsupportedSymbolTableNodeVersion(_)
        | Error::UnsupportedLocalHeapVersion(_)) => unsupported(format!("HDF5: {e}")),
        e @ (Error::DecompressionError(_) | Error::FilterError(_)) => {
            bad_chunk(format!("an HDF5 chunk is damaged: {e}"))
        }
        e => bad_metadata(format!("HDF5: {e}")),
    }
}
