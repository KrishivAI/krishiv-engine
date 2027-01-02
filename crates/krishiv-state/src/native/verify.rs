// SPDX-License-Identifier: Apache-2.0
//! The check of the data files before a start uses them, and the pins that keep files from being deleted while
//! something still reads them.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use futures::stream::{self, StreamExt, TryStreamExt};
use krishiv_common::error::{CannotLoadStateStoreUnexpectedVersion, KrishivError};

use super::budget::Stop;
use super::file::reader::AHEAD_BYTES;
use super::files::StoreError;
use super::read::{Reader, permit};
use super::types::FileEntry;
use crate::backend::internal;
use crate::verify::{VerifyDepth, VerifyError};

/// Files checked at a time: half of the requests, so that a check in the background leaves the rest to the readers.
const MAX_FILES: usize = 8;
/// What one of them takes at most, about: three times [`AHEAD_BYTES`] and the index.
const FILE_BYTES: usize = 7 << 20;

impl From<StoreError> for VerifyError {
    fn from(e: StoreError) -> Self {
        let text = e.to_string();
        match e {
            StoreError::Damaged { file, cause } => Self::Damaged {
                file: file.to_string(),
                cause,
            },
            StoreError::Missing { file } => Self::Missing {
                file: file.to_string(),
            },
            // Intact, so a start must not discard it for an older checkpoint.
            StoreError::Version { version, .. } => Self::Store(
                KrishivError::from(CannotLoadStateStoreUnexpectedVersion {
                    version: version.to_string(),
                })
                .with_cause(internal(text)),
            ),
            StoreError::Exists { .. } => Self::Store(internal(text)),
            StoreError::Store(e) => Self::Store(e),
        }
    }
}

/// Whether two manifests say the same of the file they both name. Its level and its valid part are the manifest's
/// own business.
fn same_file(a: &FileEntry, b: &FileEntry) -> bool {
    let b = FileEntry {
        level: a.level,
        valid: a.valid.clone(),
        ..b.clone()
    };
    *a == b
}

/// An error and the place of its file in the order of the check.
type Found = (usize, StoreError);

/// Checks the files of `entries`, each once however many manifests name it, and returns the first error in their
/// order: a file of a newer version, which a start must not fall back from, is not hidden by a damaged one after it.
/// `Structure`: size, footer and index, and the index stays in the cache. `Full`: also every other byte. It always
/// reads the storage, never the cache. The caller keeps the files [pinned](Pins) until this ends.
pub(crate) async fn verify(
    reader: &Reader,
    entries: impl IntoIterator<Item = Arc<FileEntry>>,
    depth: VerifyDepth,
) -> Result<(), StoreError> {
    let mut seen: HashMap<Arc<str>, Arc<FileEntry>> = HashMap::new();
    let (mut files, mut large) = (Vec::new(), Vec::new());
    let mut first: Option<Found> = None;
    for (at, entry) in entries.into_iter().enumerate() {
        if let Some(other) = seen.get(&entry.name) {
            if same_file(other, &entry) {
                continue;
            }
            // The files before it are still checked, those after it cannot have the first error.
            let error = StoreError::Damaged {
                file: Arc::clone(&entry.name),
                cause: "two manifests describe it differently".to_owned(),
            };
            first = Some((at, error));
            break;
        }
        seen.insert(Arc::clone(&entry.name), Arc::clone(&entry));
        // A block of one large row is read whole: such files go one by one, or eight rows would be in memory.
        if depth == VerifyDepth::Full && u64::from(entry.largest_block) > AHEAD_BYTES {
            large.push((at, entry));
        } else {
            files.push((at, entry));
        }
    }
    let mut charge = reader.budget().charge();
    let small = if files.len() > 1 && charge.grow(FILE_BYTES * files.len().min(MAX_FILES)).is_ok() {
        check_all(reader, files, depth).await
    } else {
        check_alone(reader, files, depth).await
    };
    drop(charge);
    if let Err(found) = small {
        first = Some(found);
    }
    // Only a large file before the error found so far can have an earlier one.
    if let Some((at, _)) = &first {
        large.retain(|(n, _)| n < at);
    }
    if let Err(found) = check_alone(reader, large, depth).await {
        first = Some(found);
    }
    first.map_or(Ok(()), |(_, error)| Err(error))
}

/// Checks file by file in the reserve of the narrow reads, which get it in between.
async fn check_alone(
    reader: &Reader,
    entries: Vec<(usize, Arc<FileEntry>)>,
    depth: VerifyDepth,
) -> Result<(), Found> {
    let budget = reader.budget();
    for (at, entry) in entries {
        let _reserve = budget.narrow().await;
        let mut largest = budget.must(FILE_BYTES);
        if depth == VerifyDepth::Full {
            let bytes = usize::try_from(entry.largest_block).unwrap_or(usize::MAX);
            let grown = largest.grow(bytes).map_err(Stop::from);
            grown.map_err(|e| (at, e.into()))?;
        }
        let checked = check_file(reader, &entry, depth).await;
        checked.map_err(|e| (at, e))?;
    }
    Ok(())
}

async fn check_all(
    reader: &Reader,
    entries: Vec<(usize, Arc<FileEntry>)>,
    depth: VerifyDepth,
) -> Result<(), Found> {
    stream::iter(entries)
        .map(|(at, entry)| async move {
            let checked = check_file(reader, &entry, depth).await;
            checked.map_err(|e| (at, e))
        })
        .buffered(MAX_FILES)
        .try_collect()
        .await
}

async fn check_file(
    reader: &Reader,
    entry: &FileEntry,
    depth: VerifyDepth,
) -> Result<(), StoreError> {
    let _permit = permit().await?;
    let size = reader.files().size(&entry.name).await?;
    if size != entry.size {
        return Err(StoreError::Damaged {
            file: Arc::clone(&entry.name),
            cause: format!("it has {size} bytes instead of {}", entry.size),
        });
    }
    let file = reader.load(entry).await?;
    match depth {
        VerifyDepth::Structure => Ok(()),
        VerifyDepth::Full => file.check(reader.files(), entry).await,
    }
}

/// The files in use, by name: a reader, a merge or a check pins its files, and nobody deletes a pinned one.
#[derive(Debug, Clone, Default)]
pub(crate) struct Pins(Arc<Mutex<HashMap<Arc<str>, usize>>>);

impl Pins {
    /// Pins `files` until the answer is dropped. The caller makes sure that none of them is being deleted: it pins
    /// while a version or a manifest it holds still names them.
    pub(crate) fn pin(&self, files: impl IntoIterator<Item = Arc<str>>) -> Pinned {
        let files: Vec<_> = files.into_iter().collect();
        let mut pins = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for file in &files {
            *pins.entry(Arc::clone(file)).or_default() += 1;
        }
        drop(pins);
        Pinned {
            pins: self.clone(),
            files,
        }
    }

    /// Whether something uses `file`.
    pub(crate) fn has(&self, file: &str) -> bool {
        let pins = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        pins.contains_key(file)
    }
}

/// Files that stay until this is dropped.
#[derive(Debug)]
pub(crate) struct Pinned {
    pins: Pins,
    files: Vec<Arc<str>>,
}

impl Drop for Pinned {
    fn drop(&mut self) {
        let mut pins = self.pins.0.lock().unwrap_or_else(PoisonError::into_inner);
        for file in &self.files {
            if let Some(count) = pins.get_mut(file) {
                *count -= 1;
                if *count == 0 {
                    pins.remove(file);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
