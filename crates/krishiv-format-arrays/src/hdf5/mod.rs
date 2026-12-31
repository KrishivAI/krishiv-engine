// SPDX-License-Identifier: Apache-2.0
//! Reads the datasets of an HDF5 file, `NetCDF-4` files included.
//!
//! `hdf5-reader` parses the file; this module brings the bytes, the missing
//! filters, the limits and the types. Every call here can wait for a read on
//! the calling thread, so call it where blocking is allowed. The
//! [`ReadAt`] must make progress without this thread: the one of
//! [`IoContext::reader`](krishiv_io::IoContext::reader) does, the one inside
//! a push decoder does not.
//!
//! Refused by name: virtual datasets, data in external files, references,
//! values of variable length inside other values, and unknown filters. Links
//! to other files are left out and listed by [`Hdf5File::linked_files`].

mod dataset;
mod filters;
mod layout;
mod storage;
mod types;

use std::collections::HashSet;
use std::sync::Arc;

use hdf5_reader::OpenOptions;
use krishiv_io::{FormatResult, ReadAt};

pub use dataset::{Hdf5Chunk, Hdf5Column, Hdf5Dataset};
pub use types::{Hdf5Type, Padding};

use crate::error::{bad_metadata, too_large, unsupported};
use storage::{LinkedFiles, NoExternalFiles, lower};

/// Groups inside each other that [`Hdf5File::dataset_paths`] follows, at most.
const MAX_GROUP_DEPTH: usize = 1024;

/// What a file may take in memory. A file that needs more is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// A decoded chunk.
    pub chunk_bytes: usize,
    /// The header of an object, with its attributes.
    pub header_bytes: usize,
    /// What one call returns: a dataset read whole, or the columns of a chunk.
    pub read_bytes: usize,
    /// Groups and datasets that [`Hdf5File::dataset_paths`] visits.
    pub objects: usize,
}

impl Default for Limits {
    /// 256 MiB a chunk, 64 MiB a header, 1 GiB a read, a million objects.
    fn default() -> Self {
        Self {
            chunk_bytes: 256 << 20,
            header_bytes: 64 << 20,
            read_bytes: 1 << 30,
            objects: 1_000_000,
        }
    }
}

/// An open HDF5 file.
pub struct Hdf5File {
    raw: hdf5_reader::Hdf5File,
    linked: Arc<LinkedFiles>,
    limits: Limits,
}

impl std::fmt::Debug for Hdf5File {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hdf5File")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl Hdf5File {
    /// Opens the file behind `source`.
    ///
    /// # Errors
    /// When a read fails, or the file is not HDF5 or is damaged.
    pub fn open(source: Arc<dyn ReadAt>, limits: Limits) -> FormatResult<Self> {
        let linked = Arc::new(LinkedFiles::default());
        let options = OpenOptions::default()
            // Callers read each chunk once.
            .with_chunk_cache_bytes(0)
            .with_max_chunk_bytes(limits.chunk_bytes)
            .with_max_read_bytes(limits.read_bytes)
            .with_max_object_header_bytes(limits.header_bytes)
            .with_filter_registry(filters::registry(limits.chunk_bytes))
            .with_external_file_resolver(Arc::new(NoExternalFiles))
            .with_external_link_resolver(Arc::clone(&linked) as _);
        // The largest single read a file within the limits can ask for.
        let largest = (limits.read_bytes)
            .max(limits.chunk_bytes)
            .max(limits.header_bytes);
        let storage = storage::storage(source, largest);
        let raw =
            hdf5_reader::Hdf5File::from_storage_with_options(storage, options).map_err(lower)?;
        Ok(Self {
            raw,
            linked,
            limits,
        })
    }

    /// The paths of all datasets, sorted. A group that several links lead to
    /// is listed under one of them, so links that form a loop end.
    ///
    /// # Errors
    /// When a group is damaged, there are more than [`Limits::objects`], the
    /// paths take more than [`Limits::read_bytes`], groups are nested more
    /// than 1024 deep or a link name holds a `/`.
    pub fn dataset_paths(&self) -> FormatResult<Vec<String>> {
        let root = self.raw.root_group().map_err(lower)?;
        let mut seen = HashSet::from([root.address()]);
        let mut open = vec![(String::new(), 0, root)];
        let mut paths = Vec::new();
        let mut objects = 0_usize;
        // Bytes of every path made: long names add up in deep groups.
        let mut room = self.limits.read_bytes;
        while let Some((path, depth, group)) = open.pop() {
            let (groups, datasets) = group.member_names().map_err(lower)?;
            objects = objects.saturating_add(groups.len() + datasets.len());
            if objects > self.limits.objects {
                return Err(unsupported(format!(
                    "HDF5 files of more than {} objects",
                    self.limits.objects
                )));
            }
            for name in &datasets {
                paths.push(child_path(&path, name, &mut room, self.limits)?);
            }
            for name in groups {
                let child_path = child_path(&path, &name, &mut room, self.limits)?;
                let child = group.group(&name).map_err(lower)?;
                if seen.insert(child.address()) {
                    if depth >= MAX_GROUP_DEPTH {
                        return Err(unsupported(format!(
                            "HDF5 groups nested more than {MAX_GROUP_DEPTH} deep"
                        )));
                    }
                    open.push((child_path, depth + 1, child));
                }
            }
        }
        paths.sort_unstable();
        Ok(paths)
    }

    /// The other files that links met so far lead to. What is behind those
    /// links is not read.
    #[must_use]
    pub fn linked_files(&self) -> Vec<String> {
        self.linked.names()
    }

    /// The dataset at `path`, its parts separated by `/`.
    ///
    /// # Errors
    /// When there is none, it is damaged, or it uses something unsupported.
    pub fn dataset(&self, path: &str) -> FormatResult<Hdf5Dataset> {
        let raw = self.raw.dataset(path).map_err(lower)?;
        let name = path.rsplit('/').next().unwrap_or(path);
        Hdf5Dataset::new(raw, name, self.limits)
    }
}

/// The path of the member `name` of the group at `parent`, taken from `room`.
fn child_path(parent: &str, name: &str, room: &mut usize, limits: Limits) -> FormatResult<String> {
    if name.contains('/') {
        return Err(bad_metadata("an HDF5 link name holds a '/'"));
    }
    *room = room
        .checked_sub(parent.len() + 1 + name.len())
        .ok_or_else(|| too_large("HDF5 paths", limits.read_bytes))?;
    Ok(format!("{parent}/{name}"))
}

#[cfg(test)]
mod tests {
    use super::{Limits, child_path};

    #[test]
    fn paths_are_bounded() {
        let limits = Limits::default();
        let mut room = 10;
        assert_eq!(child_path("/a", "bc", &mut room, limits).unwrap(), "/a/bc");
        assert_eq!(room, 5);
        assert!(child_path("/a/bc", "d", &mut room, limits).is_err());
        assert!(child_path("", "a/b", &mut 100, limits).is_err());
    }
}
