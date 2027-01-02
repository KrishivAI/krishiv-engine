// SPDX-License-Identifier: Apache-2.0
//! The object store of a local directory: an access that is refused fails at once.
//!
//! SlateDB repeats a failed store operation without end, unless the error says that a repeat cannot help. It counts
//! `PermissionDenied` among the errors that may pass, which holds for a service whose credentials are renewed. In a
//! local directory it means missing rights: the query would wait for ever and never say why. A store anchored at an open
//! directory gets the same from `confined.rs`, through [`SyncFile::is_final`](crate::confined::SyncFile::is_final).

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt as _};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use slatedb_common::retry::NonRetryable;

/// A local store whose `PermissionDenied` ends SlateDB's retries.
#[derive(Debug)]
pub(super) struct LocalStore {
    inner: Arc<dyn ObjectStore>,
}

impl LocalStore {
    pub(super) fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self { inner }
    }
}

impl fmt::Display for LocalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.inner)
    }
}

/// Marks a refused access as final; the text and the source stay.
fn refused(e: Error) -> Error {
    match e {
        e @ Error::PermissionDenied { .. } => Error::Generic {
            store: "LocalStore",
            source: Box::new(NonRetryable(Box::new(e))),
        },
        e => e,
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner
            .put_opts(location, payload, opts)
            .await
            .map_err(refused)
    }

    // The parts and the end of an upload work on files that are open by then.
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner
            .put_multipart_opts(location, opts)
            .await
            .map_err(refused)
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner
            .get_opts(location, options)
            .await
            .map_err(refused)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner
            .get_ranges(location, ranges)
            .await
            .map_err(refused)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner
            .delete_stream(locations)
            .map(|r| r.map_err(refused))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix).map(|r| r.map_err(refused)).boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner
            .list_with_offset(prefix, offset)
            .map(|r| r.map_err(refused))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner
            .list_with_delimiter(prefix)
            .await
            .map_err(refused)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner
            .copy_opts(from, to, options)
            .await
            .map_err(refused)
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner
            .rename_opts(from, to, options)
            .await
            .map_err(refused)
    }
}

#[cfg(test)]
mod tests {
    use slatedb_common::retry::should_retry;

    use super::*;

    #[test]
    fn a_refused_access_is_final_and_keeps_its_text() {
        let denied = || Error::PermissionDenied {
            path: "q/state".to_owned(),
            source: "a symbolic link is on the path".into(),
        };
        assert!(should_retry(&denied()), "SlateDB repeats it by itself");
        let e = refused(denied());
        assert!(!should_retry(&e));
        assert!(e.to_string().contains("a symbolic link is on the path"));
    }

    #[test]
    fn other_errors_stay_as_they_are() {
        let missing = refused(Error::NotFound {
            path: "a".to_owned(),
            source: "missing".into(),
        });
        assert!(matches!(missing, Error::NotFound { .. }));
        let busy = refused(Error::Generic {
            store: "test",
            source: "busy".into(),
        });
        assert!(should_retry(&busy));
    }
}
