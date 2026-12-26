// SPDX-License-Identifier: Apache-2.0
//! The object store an instance's compactor uses: it stops reading input while its output waits to be uploaded.
//!
//! SlateDB writes each compaction output through an object_store `BufWriter` with 10 MiB parts and up to 8 parts in
//! flight, and has no setting for either. A store slower than the merge then holds up to 80 MiB per output file, for
//! every key range compacted at once. A part cannot be refused (`MultipartUpload::put_part` is not async, and the
//! part it is given is already in memory), so the limit is on the reads that produce the next parts: they wait while
//! more than [`UPLOAD_BYTES`] of parts are not yet uploaded. The uploads are tasks of their own (`BufWriter` spawns
//! them), so they finish whether or not the merge reads on, and the reads continue after them.
//!
//! An output smaller than one part is written by a single `put` when it is closed; its bytes count in the same way.
//!
//! What the reads already in memory still turn into parts comes on top: at most the compactor's read-ahead.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::FutureExt as _;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result, UploadPart,
};
use tokio::sync::watch;

/// Bytes of compaction output being uploaded above which the compactor reads no further input.
pub(super) const UPLOAD_BYTES: usize = 16 << 20;

/// The compactor's view of the backend's object store, one per instance.
#[derive(Debug)]
pub(super) struct CompactionStore {
    inner: Arc<dyn ObjectStore>,
    in_flight: InFlight,
}

/// Bytes of the parts handed over and not yet uploaded (or given up).
#[derive(Debug, Clone)]
struct InFlight(Arc<watch::Sender<usize>>);

impl InFlight {
    fn add(&self, bytes: usize) -> Part {
        self.0.send_modify(|n| *n = n.saturating_add(bytes));
        Part {
            in_flight: self.clone(),
            bytes,
        }
    }

    /// Resolves once at most [`UPLOAD_BYTES`] are in flight.
    async fn room(&self) {
        // An error means the sender is gone; `self` holds it.
        let _ = self.0.subscribe().wait_for(|n| *n <= UPLOAD_BYTES).await;
    }
}

/// One part's bytes, given back on drop: a finished, failed and cancelled upload all end there.
struct Part {
    in_flight: InFlight,
    bytes: usize,
}

impl Drop for Part {
    fn drop(&mut self) {
        let bytes = self.bytes;
        self.in_flight
            .0
            .send_modify(|n| *n = n.saturating_sub(bytes));
    }
}

impl CompactionStore {
    pub(super) fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            in_flight: InFlight(Arc::new(watch::Sender::new(0))),
        }
    }
}

impl fmt::Display for CompactionStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CompactionStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CompactionStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let _part = self.in_flight.add(payload.content_length());
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(CompactionUpload {
            inner: self.inner.put_multipart_opts(location, opts).await?,
            in_flight: self.in_flight.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.in_flight.room().await;
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.in_flight.room().await;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// An upload whose parts count as in flight until they end.
#[derive(Debug)]
struct CompactionUpload {
    inner: Box<dyn MultipartUpload>,
    in_flight: InFlight,
}

#[async_trait]
impl MultipartUpload for CompactionUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.in_flight.add(data.content_length());
        let upload = self.inner.put_part(data);
        async move {
            let _part = part;
            upload.await
        }
        .boxed()
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.inner.complete().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use object_store::ObjectStoreExt as _;
    use object_store::memory::InMemory;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    use super::*;

    const PART: usize = 10 << 20;

    fn part() -> PutPayload {
        PutPayload::from(vec![0_u8; PART])
    }

    async fn store() -> (CompactionStore, Path) {
        let s = CompactionStore::new(Arc::new(InMemory::new()));
        let input = Path::from("input");
        s.put(&input, PutPayload::from_static(b"rows"))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        (s, input)
    }

    /// Whether a read of `input` gets through while the parts in flight stay as they are.
    async fn reads(s: &CompactionStore, input: &Path) -> bool {
        let whole = tokio::time::timeout(Duration::from_millis(50), async {
            s.get(input).await?.bytes().await
        })
        .await;
        let ranges = tokio::time::timeout(
            Duration::from_millis(50),
            s.get_ranges(input, &[0..2, 2..4]),
        )
        .await;
        assert_eq!(whole.is_ok(), ranges.is_ok(), "both reads follow one limit");
        let (Ok(whole), Ok(ranges)) = (whole, ranges) else {
            return false;
        };
        assert_eq!(whole.unwrap_or_else(|e| panic!("{e}")), "rows");
        assert_eq!(ranges.unwrap_or_else(|e| panic!("{e}")), ["ro", "ws"]);
        true
    }

    #[tokio::test]
    async fn reads_wait_for_uploads_above_the_limit() {
        let (s, input) = store().await;
        let mut up = s
            .put_multipart(&Path::from("output"))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let first = up.put_part(part());
        assert!(reads(&s, &input).await, "10 MiB in flight is under 16");
        let second = up.put_part(part());
        assert!(!reads(&s, &input).await, "20 MiB in flight is over 16");

        // A read that already waits goes on when a part is uploaded.
        let (got, uploaded) = tokio::join!(s.get(&input), first);
        uploaded.unwrap_or_else(|e| panic!("{e}"));
        got.unwrap_or_else(|e| panic!("{e}"));
        second.await.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(*s.in_flight.0.borrow(), 0);
        up.complete().await.unwrap_or_else(|e| panic!("{e}"));
        let meta = s.head(&Path::from("output")).await;
        assert_eq!(meta.map(|m| m.size).ok(), Some(2 * PART as u64));
    }

    /// A cancelled compaction drops its uploads; their bytes must not hold back the next one's reads.
    #[tokio::test]
    async fn dropped_parts_are_given_back() {
        let (s, input) = store().await;
        let mut up = s
            .put_multipart(&Path::from("output"))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let parts = [up.put_part(part()), up.put_part(part())];
        assert!(!reads(&s, &input).await);
        drop(parts);
        assert!(reads(&s, &input).await);
        up.abort().await.unwrap_or_else(|e| panic!("{e}"));
    }

    /// An output under one part is a single `put`; it holds the reads back until it is stored or cancelled.
    #[tokio::test]
    async fn whole_puts_count_until_they_end() {
        let slow = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_put_per_call: Duration::from_secs(3600),
                ..ThrottleConfig::default()
            },
        );
        let input = Path::from("input");
        let s = CompactionStore::new(Arc::new(slow));
        let output = Path::from("output");
        let mut put = Box::pin(s.put(&output, vec![0; UPLOAD_BYTES + 1].into()));
        assert!(put.as_mut().now_or_never().is_none());
        assert_eq!(*s.in_flight.0.borrow(), UPLOAD_BYTES + 1);
        let waiting = tokio::time::timeout(Duration::from_millis(50), s.get(&input)).await;
        assert!(waiting.is_err(), "a read went ahead of the put");
        drop(put);
        assert_eq!(*s.in_flight.0.borrow(), 0);
        let read = tokio::time::timeout(Duration::from_millis(50), s.get(&input)).await;
        assert!(read.is_ok(), "the read still waits");
    }
}
