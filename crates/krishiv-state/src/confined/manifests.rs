// SPDX-License-Identifier: Apache-2.0
//! What this process knows about the manifests of its SlateDB instances.
//!
//! SlateDB decodes a manifest that it reads back without a checksum of our own, and takes the newest number that
//! a listing shows. A changed manifest that still decodes, or a listing without the newest one, would lead it to
//! an older or made-up state. So the adapter remembers length and checksum of each manifest that this process
//! has written, compares them when it is read again, and refuses a listing that lacks the newest one.
//!
//! A write whose outcome is unknown is not remembered: what lies under that name may be another writer's.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt as _};
use krishiv_common::checksum::crc32c;
use object_store::path::Path;
use object_store::{Error, ObjectMeta, PutPayload, Result};

/// The newest manifests of an instance that are remembered. Older ones are read without a comparison.
const KEPT: usize = 64;

/// Digits of a manifest's number in its file name.
const DIGITS: usize = 20;

/// Length and checksum of a manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Note {
    pub(crate) len: u64,
    pub(crate) crc: u32,
}

impl Note {
    pub(super) fn of(bytes: &[u8]) -> Self {
        Self {
            len: bytes.len() as u64,
            crc: crc32c(bytes),
        }
    }

    pub(super) fn of_payload(payload: &PutPayload) -> Self {
        Self::of(&Bytes::from(payload.clone()))
    }
}

/// A manifest is not the one that this process wrote.
#[derive(Debug, thiserror::Error)]
enum Changed {
    #[error(
        "{path} is not the file that was written: it has {} bytes and checksum {:08x}, not {} and {:08x}",
        .found.len, .found.crc, .written.len, .written.crc
    )]
    Bytes {
        path: Path,
        found: Note,
        written: Note,
    },
    #[error(
        "the listing of {dir} ends at {found:?}, but this process has written number {written}"
    )]
    Listing {
        dir: Path,
        found: Option<u64>,
        written: u64,
    },
}

impl From<Changed> for Error {
    /// `NotSupported`, because SlateDB does not try such an error again.
    fn from(e: Changed) -> Self {
        Self::NotSupported {
            source: Box::new(e),
        }
    }
}

/// Whether `e` says that a manifest is not the one that was written.
pub(crate) fn is_changed(e: &Error) -> bool {
    matches!(e, Error::NotSupported { source } if source.is::<Changed>())
}

/// The directory and number of a manifest, or `None` for any other file.
fn number(path: &Path) -> Option<(Path, u64)> {
    let mut parts: Vec<_> = path.parts().collect();
    let name = parts.pop()?;
    if parts.last()?.as_ref() != "manifest" {
        return None;
    }
    let digits = name.as_ref().strip_suffix(".manifest")?;
    if digits.len() != DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((parts.into_iter().collect(), digits.parse().ok()?))
}

type ByDir = HashMap<Path, BTreeMap<u64, Note>>;

/// The manifests that this process has written, by directory and number. Clones share them.
#[derive(Debug, Clone, Default)]
pub(super) struct Manifests(Arc<Mutex<ByDir>>);

impl Manifests {
    fn notes(&self) -> MutexGuard<'_, ByDir> {
        // Every change is complete before the lock is released, so a panic elsewhere leaves nothing half done.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `path` is the name of a manifest.
    pub(super) fn is_manifest(path: &Path) -> bool {
        number(path).is_some()
    }

    /// Remembers the manifest at `path`.
    pub(super) fn note(&self, path: &Path, note: Note) {
        let Some((dir, number)) = number(path) else {
            return;
        };
        let mut notes = self.notes();
        let of_dir = notes.entry(dir).or_default();
        of_dir.insert(number, note);
        while of_dir.len() > KEPT {
            of_dir.pop_first();
        }
    }

    /// Forgets `path`: it is about to be deleted or replaced.
    pub(super) fn forget(&self, path: &Path) {
        let Some((dir, number)) = number(path) else {
            return;
        };
        let mut notes = self.notes();
        if let Some(of_dir) = notes.get_mut(&dir) {
            of_dir.remove(&number);
            if of_dir.is_empty() {
                notes.remove(&dir);
            }
        }
    }

    /// What this process wrote at `path`, if it remembers.
    pub(super) fn get(&self, path: &Path) -> Option<Note> {
        let (dir, number) = number(path)?;
        self.notes().get(&dir)?.get(&number).copied()
    }

    /// Fails unless `bytes` are what `written` says.
    pub(super) fn compare(path: &Path, bytes: &[u8], written: Note) -> Result<()> {
        let found = Note::of(bytes);
        if found == written {
            return Ok(());
        }
        Err(Changed::Bytes {
            path: path.clone(),
            found,
            written,
        }
        .into())
    }

    /// `listed`, the listing of `dir`, with an error at its end if the newest manifest that this process had
    /// written when the listing began is missing and has not been deleted meanwhile.
    pub(super) fn check_listing(
        &self,
        dir: &Path,
        listed: BoxStream<'static, Result<ObjectMeta>>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let newest = self
            .notes()
            .get(dir)
            .and_then(|of_dir| of_dir.last_key_value())
            .map(|(number, _)| *number);
        let Some(written) = newest else {
            return listed;
        };
        let (manifests, dir) = (self.clone(), dir.clone());
        let state = (listed, None::<u64>, false);
        stream::unfold(state, move |(mut listed, mut found, ended)| {
            let (manifests, dir) = (manifests.clone(), dir.clone());
            async move {
                if ended {
                    return None;
                }
                match listed.next().await {
                    Some(Ok(meta)) => {
                        let of_dir = number(&meta.location).filter(|(at, _)| *at == dir);
                        found = found.max(of_dir.map(|(_, number)| number));
                        Some((Ok(meta), (listed, found, false)))
                    }
                    // The caller stops at an error, so the listing is not judged after one.
                    Some(Err(e)) => Some((Err(e), (listed, found, true))),
                    None => {
                        let still = manifests
                            .notes()
                            .get(&dir)
                            .is_some_and(|of_dir| of_dir.contains_key(&written));
                        // A trimmed note also counts as gone, which only skips the check.
                        if !still || found >= Some(written) {
                            return None;
                        }
                        let e = Changed::Listing {
                            dir,
                            found,
                            written,
                        };
                        Some((Err(e.into()), (listed, found, true)))
                    }
                }
            }
        })
        .boxed()
    }
}

#[cfg(test)]
mod tests;
