// SPDX-License-Identifier: Apache-2.0
//! The files of an SDK source in an object store: its state as checkpoint files, its spool as plain ones.

use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{
    BoxFuture, ConnectorError, ConnectorErrorKind, SpoolFile, SpoolStore, StateFiles, StateRecord,
};
use krishiv_exec::connector::sdk_error;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::io::AsyncWriteExt;

use crate::WriterId;
use crate::checkpoint_file::{self, CheckpointFileError};
use crate::checkpoint_root::CheckpointRoot;

/// The bytes of one part of an upload.
const UPLOAD_PART: usize = 5 * 1024 * 1024;
/// Deletes that run at once.
const AT_ONCE: usize = 8;

type Result<T> = std::result::Result<T, ConnectorError>;

/// State files under a checkpoint root, in the checkpoint envelope (kind, version, checksum, writer).
#[derive(Debug)]
pub struct CheckpointState {
    root: CheckpointRoot,
    writer: WriterId,
}

impl CheckpointState {
    /// The files directly under `root`, written as a new writer.
    #[must_use]
    pub fn new(root: CheckpointRoot) -> Self {
        Self {
            root,
            writer: WriterId::random(),
        }
    }
}

fn file_error(e: CheckpointFileError) -> ConnectorError {
    sdk_error(&KrishivError::from(e))
}

impl StateFiles for CheckpointState {
    fn create<'a>(
        &'a self,
        name: &'a str,
        kind: &'static str,
        version: u16,
        json: String,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let bytes = checkpoint_file::encode_json(kind, version, self.writer, json.as_bytes())
                .map_err(file_error)?;
            let created = self.root.create(name, bytes).await;
            created.map_err(|e| sdk_error(&e))
        })
    }

    fn get<'a>(
        &'a self,
        name: &'a str,
        kind: &'static str,
        max_version: u16,
    ) -> BoxFuture<'a, Result<Option<StateRecord>>> {
        Box::pin(async move {
            // A store that cannot be read is `Io`, apart from a file that cannot be decoded.
            let read = self.root.get(name).await.map_err(|e| {
                let mut e = sdk_error(&e);
                e.kind = ConnectorErrorKind::Io;
                e
            })?;
            let Some(bytes) = read else {
                return Ok(None);
            };
            let (version, body) =
                checkpoint_file::decode_json(kind, 1..=max_version, &bytes).map_err(file_error)?;
            let json = std::str::from_utf8(body).map_err(|e| {
                file_error(CheckpointFileError::Body {
                    kind,
                    message: e.to_string(),
                    written_by: None,
                })
            })?;
            Ok(Some(StateRecord::new(version, json.to_owned())))
        })
    }

    fn list(&self) -> BoxFuture<'_, Result<Vec<String>>> {
        Box::pin(async move { self.root.list("").await.map_err(|e| sdk_error(&e)) })
    }

    fn location(&self) -> String {
        self.root.location()
    }
}

/// Spool files under a path of a store.
#[derive(Debug)]
pub struct ObjectSpool {
    store: Arc<dyn ObjectStore>,
    root: Path,
}

impl ObjectSpool {
    /// `root` must be new for every run of the source: a task of an earlier run may still read its files, and
    /// one of its uploads may still arrive.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, root: Path) -> Self {
        Self { store, root }
    }

    async fn delete_all(&self, paths: impl Stream<Item = Result<Path>> + Send) -> Result<()> {
        paths
            .map(|path| async move {
                let path = path?;
                match self.store.delete(&path).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                    Err(e) => Err(store_error("delete", &path, e)),
                }
            })
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await
    }
}

fn store_error(
    op: &str,
    path: &Path,
    e: impl std::error::Error + Send + Sync + 'static,
) -> ConnectorError {
    ConnectorError::io(format!("cannot {op} the temporary file {path}: {e}")).with_source(e)
}

impl SpoolStore for ObjectSpool {
    fn create(&self, name: &str) -> Result<Box<dyn SpoolFile>> {
        let path = self.root.clone().join(name);
        let upload = BufWriter::with_capacity(Arc::clone(&self.store), path.clone(), UPLOAD_PART)
            .with_max_concurrency(1);
        Ok(Box::new(Upload {
            path,
            upload: Mutex::new(upload),
            size: 0,
            largest: 0,
        }))
    }

    fn read<'a>(&'a self, name: &'a str, range: Range<u64>) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let path = self.root.clone().join(name);
            let wanted = range.end.saturating_sub(range.start);
            let bytes = self.store.get_range(&path, range).await.map_err(|e| {
                if matches!(e, object_store::Error::NotFound { .. }) {
                    ConnectorError::not_found(format!("the temporary file {path} is gone"))
                        .with_source(e)
                } else {
                    store_error("read", &path, e)
                }
            })?;
            // A store cuts a range that goes past the end of the file.
            if bytes.len() as u64 != wanted {
                return Err(ConnectorError::io(format!(
                    "the temporary file {path} is shorter than it was"
                )));
            }
            Ok(Vec::from(bytes))
        })
    }

    fn delete(&self, names: Vec<String>) -> BoxFuture<'_, Result<()>> {
        let paths = names
            .into_iter()
            .map(|name| Ok(self.root.clone().join(name)));
        let paths = paths.collect::<Vec<_>>();
        Box::pin(self.delete_all(stream::iter(paths)))
    }

    fn clear(&self) -> BoxFuture<'_, Result<()>> {
        let files = self.store.list(Some(&self.root));
        Box::pin(self.delete_all(files.map(|file| match file {
            Ok(file) => Ok(file.location),
            Err(e) => Err(store_error("list", &self.root, e)),
        })))
    }
}

struct Upload {
    path: Path,
    /// Never locked: a [`SpoolFile`] is `Sync` and the store's writer is not.
    upload: Mutex<BufWriter>,
    size: u64,
    /// The largest piece given to `upload`.
    largest: usize,
}

/// The writer in `upload`, without a lock.
fn writer(upload: &mut Mutex<BufWriter>) -> &mut BufWriter {
    upload.get_mut().unwrap_or_else(PoisonError::into_inner)
}

impl std::fmt::Debug for Upload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Upload")
            .field("path", &self.path)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl SpoolFile for Upload {
    fn write(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.size = self.size.checked_add(bytes.len() as u64).ok_or_else(|| {
                ConnectorError::io(format!(
                    "the temporary file {} is past the largest size",
                    self.path
                ))
            })?;
            self.largest = self.largest.max(bytes.len());
            let put = writer(&mut self.upload).put(Bytes::from(bytes)).await;
            put.map_err(|e| store_error("write", &self.path, e))
        })
    }

    fn finish(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let shut = writer(&mut self.upload).shutdown().await;
            shut.map_err(|e| store_error("write", &self.path, e))
        })
    }

    /// What a store keeps of an upload that cannot be stopped is for its own clean-up rule.
    fn abort(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move { drop(writer(&mut self.upload).abort().await) })
    }

    /// At most one part waits, one is on its way, and the last piece can be over the size of a part.
    fn held(&self) -> usize {
        usize::try_from(self.size)
            .unwrap_or(usize::MAX)
            .min(2 * UPLOAD_PART + self.largest)
    }
}

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
