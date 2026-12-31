// SPDX-License-Identifier: Apache-2.0
//! The directory of a durable pipeline catalog, on a local disk or in an object store: files are created once and
//! never replaced. Local files and directories are the owner's alone and synced, because a definition can hold a
//! secret and a commit must outlive a crash of the machine.

use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use krishiv_common::error::{KrishivError, KrishivPipelineCatalogUnavailable};
use krishiv_io::{IoContext, PutIfAbsent, StoreId};
use object_store::path::Path as ObjectPath;

/// One file of a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Listed {
    /// Below the catalog's directory, with `/` between the parts.
    pub(super) path: String,
    /// Milliseconds since the Unix epoch.
    pub(super) modified: i64,
}

#[derive(Clone)]
enum Place {
    Local(PathBuf),
    Remote {
        io: IoContext,
        store: StoreId,
        root: ObjectPath,
    },
}

/// The directory of one catalog. Paths are relative to it.
#[derive(Clone)]
pub(crate) struct Files {
    place: Place,
    #[cfg(test)]
    pub(in crate::pipelines) faults: std::sync::Arc<super::tests::Faults>,
}

/// Without the location, which can be private.
#[cfg(test)]
impl std::fmt::Debug for Files {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Files").finish_non_exhaustive()
    }
}

/// A store that did not do what was asked. The cause goes to the server's log: it can name the location.
fn unavailable(action: &str, path: &str, cause: &dyn std::fmt::Display) -> KrishivError {
    tracing::warn!("the pipeline catalog could not {action} {path}: {cause}");
    KrishivPipelineCatalogUnavailable {
        reason: format!("it could not {action} {path}"),
    }
    .into()
}

/// The error of a start that other servers kept overtaking.
pub(super) fn busy() -> KrishivError {
    KrishivPipelineCatalogUnavailable {
        reason: "other servers keep writing to it".to_owned(),
    }
    .into()
}

impl Files {
    fn new(place: Place) -> Self {
        Self {
            place,
            #[cfg(test)]
            faults: std::sync::Arc::default(),
        }
    }

    /// The local directory `root`, which is made when it is first written to.
    pub(crate) fn local(root: PathBuf) -> Self {
        Self::new(Place::Local(root))
    }

    /// The directory `root` of `store`.
    pub(crate) fn remote(io: IoContext, store: StoreId, root: ObjectPath) -> Self {
        Self::new(Place::Remote { io, store, root })
    }

    /// Refuses a store that lets two writers create one file.
    pub(super) async fn require_exclusive_create(&self) -> Result<(), KrishivError> {
        match &self.place {
            Place::Local(_) => Ok(()),
            Place::Remote { io, store, root } => io.require_exclusive_create(store, root).await,
        }
    }

    /// Creates `path`; `false` when there is one already. After an error the file may exist.
    pub(super) async fn create(&self, path: &str, bytes: Vec<u8>) -> Result<bool, KrishivError> {
        const ACTION: &str = "write";
        #[cfg(test)]
        self.faults.before_create(path)?;
        let created = match &self.place {
            Place::Local(root) => {
                let target = root.join(path);
                let written = blocking(move || {
                    if let Some(dir) = target.parent() {
                        crate::durable_file::create_dir(dir)?;
                    }
                    crate::durable_file::create_whole(&target, &bytes)
                })
                .await;
                match written {
                    Ok(()) => true,
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => false,
                    Err(e) => return Err(unavailable(ACTION, path, &e)),
                }
            }
            Place::Remote { io, store, root } => {
                let answer = io
                    .put_if_absent(store, &below(root, path), bytes.into())
                    .await
                    .map_err(|e| unavailable(ACTION, path, &e))?;
                match answer {
                    PutIfAbsent::Created => true,
                    PutIfAbsent::Exists => false,
                    PutIfAbsent::Unsupported => {
                        let cause = "the store cannot create a file exclusively";
                        return Err(unavailable(ACTION, path, &cause));
                    }
                }
            }
        };
        #[cfg(test)]
        self.faults.after_create(path)?;
        Ok(created)
    }

    /// The content of `path`, or `None` when there is no such file.
    pub(super) async fn read(&self, path: &str) -> Result<Option<Vec<u8>>, KrishivError> {
        const ACTION: &str = "read";
        match &self.place {
            Place::Local(root) => {
                let target = root.join(path);
                match blocking(move || std::fs::read(target)).await {
                    Ok(bytes) => Ok(Some(bytes)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(unavailable(ACTION, path, &e)),
                }
            }
            Place::Remote { io, store, root } => io
                .get_object(store, &below(root, path))
                .await
                .map(|found| found.map(Into::into))
                .map_err(|e| unavailable(ACTION, path, &e)),
        }
    }

    /// Every file under the directory `dir`, at any depth, in no order.
    pub(super) async fn list(&self, dir: &str) -> Result<Vec<Listed>, KrishivError> {
        const ACTION: &str = "list";
        match &self.place {
            Place::Local(root) => {
                let (root, start) = (root.clone(), root.join(dir));
                blocking(move || {
                    let mut found = Vec::new();
                    walk(&root, &start, &mut found)?;
                    Ok(found)
                })
                .await
                .map_err(|e| unavailable(ACTION, dir, &e))
            }
            Place::Remote { io, store, root } => {
                let listed = io
                    .list(store, &below(root, dir))
                    .await
                    .map_err(|e| unavailable(ACTION, dir, &e))?;
                Ok(listed
                    .into_iter()
                    .filter_map(|meta| {
                        let parts = meta.location.prefix_match(root)?;
                        let parts: Vec<_> = parts.map(|part| part.as_ref().to_owned()).collect();
                        Some(Listed {
                            path: parts.join("/"),
                            modified: meta.last_modified.timestamp_millis(),
                        })
                    })
                    .collect())
            }
        }
    }

    /// Deletes `path`; one that is gone already counts as deleted.
    pub(super) async fn delete(&self, path: &str) -> Result<(), KrishivError> {
        const ACTION: &str = "delete";
        match &self.place {
            Place::Local(root) => {
                let target = root.join(path);
                match blocking(move || std::fs::remove_file(target)).await {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                        Err(unavailable(ACTION, path, &e))
                    }
                    _ => Ok(()),
                }
            }
            Place::Remote { io, store, root } => io
                .delete(store, &below(root, path))
                .await
                .map_err(|e| unavailable(ACTION, path, &e)),
        }
    }
}

/// `path` below `root`. The parts are names this module's callers made or checked, so none is escaped.
fn below(root: &ObjectPath, path: &str) -> ObjectPath {
    path.split('/').fold(root.clone(), ObjectPath::join)
}

/// Runs file system calls, which block, off the async workers.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or_else(|e| Err(std::io::Error::other(e)))
}

/// Adds the files under `dir` to `found`. What disappears meanwhile is left out.
fn walk(root: &Path, dir: &Path, found: &mut Vec<Listed>) -> std::io::Result<()> {
    let gone = |e: &std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
    let entries = match std::fs::read_dir(dir) {
        Err(e) if gone(&e) => return Ok(()),
        entries => entries?,
    };
    for entry in entries {
        let entry = entry?;
        // Of the entry itself: a link is not followed.
        let meta = match entry.metadata() {
            Err(e) if gone(&e) => continue,
            meta => meta?,
        };
        let path = entry.path();
        if meta.is_dir() {
            walk(root, &path, found)?;
            continue;
        }
        let Ok(relative) = path.strip_prefix(root) else {
            continue;
        };
        let parts: Vec<_> = relative
            .components()
            .map(|part| part.as_os_str().to_string_lossy())
            .collect();
        let modified = meta.modified()?.duration_since(UNIX_EPOCH);
        found.push(Listed {
            path: parts.join("/"),
            modified: modified
                .ok()
                .and_then(|since| i64::try_from(since.as_millis()).ok())
                .unwrap_or(0),
        });
    }
    Ok(())
}
