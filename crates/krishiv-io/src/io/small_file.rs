// SPDX-License-Identifier: Apache-2.0
//! A small file read whole within a size cap (a protobuf descriptor set).

use bytes::Bytes;
use object_store::path::Path;
use object_store::{GetOptions, ObjectStore};

use super::{IoContext, Result, ScheduledRequest, StoreId, is_refusal, transient};

/// What [`IoContext::small_file`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SmallFile {
    /// The whole content.
    Bytes(Bytes),
    /// No file has that name.
    Missing,
    /// It is not a regular file, is larger than the cap or cannot be read.
    Unreadable,
}

impl IoContext {
    /// The content of the file at `path` when it is a regular file of at most `max` bytes.
    ///
    /// # Errors
    /// `KRISHIV_INSUFFICIENT_PERMISSIONS` when the store refuses the path, and a transient failure
    /// that outlasted its retries.
    pub async fn small_file(&self, store: &StoreId, path: &Path, max: u64) -> Result<SmallFile> {
        let (s, lane) = self.sched.store(store)?;
        self.metadata_request(&lane, store, path, || async {
            let options = GetOptions {
                extensions: ScheduledRequest.into_extensions(),
                ..GetOptions::default()
            };
            let read = async {
                let found = s.get_opts(path, options).await?;
                if found.meta.size > max {
                    return Ok(None);
                }
                found.bytes().await.map(Some)
            }
            .await;
            match read {
                Ok(Some(b)) if b.len() as u64 <= max => Ok(SmallFile::Bytes(b)),
                Err(e) if is_refusal(&e) || transient(&e).is_some() => Err(e),
                // A directory or a pipe is `NotFound` too, with another I/O error inside.
                Err(object_store::Error::NotFound { source, .. })
                    if source
                        .downcast_ref::<std::io::Error>()
                        .is_none_or(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    Ok(SmallFile::Missing)
                }
                Ok(_) | Err(_) => Ok(SmallFile::Unreadable),
            }
        })
        .await
    }
}
