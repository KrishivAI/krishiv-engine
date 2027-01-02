// SPDX-License-Identifier: Apache-2.0
//! A fault-injecting store wrapper (tests and deterministic simulation):
//! transient failures with `Retry-After`, latency, and request accounting
//! that flags any request not issued by the [`IoScheduler`](super::IoScheduler).

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
pub use krishiv_store::TransientError;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result as StoreResult, UploadPart,
};

/// Marker the scheduler puts in the extensions of every request it issues.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduledRequest;

/// Counters of a [`FaultStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FaultStats {
    /// GET requests (including failed ones).
    pub gets: u64,
    /// Bytes returned by successful GETs.
    pub bytes: u64,
    /// GETs that asked for the end of the file (`GetRange::Suffix` or a
    /// bounded range ending at the size).
    pub tail_gets: u64,
    /// PUTs (single-part).
    pub puts: u64,
    /// Recursive listings (`list`), failed ones included.
    pub lists: u64,
    /// Listings of one directory level (`list_with_delimiter`).
    pub level_lists: u64,
    /// Multipart uploads started, completed and aborted.
    pub uploads_started: u64,
    /// Multipart uploads completed.
    pub uploads_completed: u64,
    /// Multipart uploads aborted.
    pub uploads_aborted: u64,
    /// Requests that did not come from the scheduler.
    pub unscheduled: u64,
    /// Parts that completed after their upload was aborted (leaked storage).
    pub parts_after_abort: u64,
}

#[derive(Debug, Default)]
struct FaultState {
    fail_gets: u32,
    fail_puts: u32,
    fail_lists: u32,
    fail_deletes: u32,
    ignore_create: bool,
    retry_after: Option<Duration>,
    latency: Duration,
    list_latency: Duration,
    stats: FaultStats,
    get_threads: Vec<Option<String>>,
    get_log: Vec<GetRecord>,
    markers: Vec<Path>,
    empty_dirs: Vec<Path>,
    deny_level_lists: bool,
}

/// One GET a [`FaultStore`] received ([`FaultStore::take_get_log`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetRecord {
    /// The object's path.
    pub path: Path,
    /// The range asked for (`None`: the whole object).
    pub range: Option<GetRange>,
    /// A HEAD (`GetOptions::head`): metadata only.
    pub head: bool,
}

/// Wraps a store with injected faults and request accounting.
pub struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    state: Arc<Mutex<FaultState>>,
}

impl fmt::Debug for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultStore({})", self.inner)
    }
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultStore({})", self.inner)
    }
}

fn lock(state: &Mutex<FaultState>) -> MutexGuard<'_, FaultState> {
    // Critical sections only update counters and cannot panic.
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn transient(retry_after: Option<Duration>) -> object_store::Error {
    object_store::Error::Generic {
        store: "FaultStore",
        source: Box::new(TransientError { retry_after }),
    }
}

impl FaultStore {
    /// Wraps `inner`.
    #[must_use]
    pub fn new(inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            state: Arc::new(Mutex::new(FaultState::default())),
        })
    }

    /// The next `n` GETs fail transiently, with `retry_after`.
    pub fn fail_next_gets(&self, n: u32, retry_after: Option<Duration>) {
        let mut st = lock(&self.state);
        st.fail_gets = n;
        st.retry_after = retry_after;
    }

    /// Whether a conditional create overwrites instead, as on a store that ignores
    /// `If-None-Match`.
    pub fn ignore_create(&self, ignore: bool) {
        lock(&self.state).ignore_create = ignore;
    }

    /// The next `n` PUTs or parts fail transiently.
    pub fn fail_next_puts(&self, n: u32) {
        lock(&self.state).fail_puts = n;
    }

    /// The next `n` listings fail transiently after their first object.
    pub fn fail_next_lists(&self, n: u32) {
        lock(&self.state).fail_lists = n;
    }

    /// The next `n` deletes fail transiently.
    pub fn fail_next_deletes(&self, n: u32) {
        lock(&self.state).fail_deletes = n;
    }

    /// Every GET and upload part waits `latency` first (Tokio time).
    pub fn set_latency(&self, latency: Duration) {
        lock(&self.state).latency = latency;
    }

    /// Every listing waits `latency` before its first object (Tokio time).
    pub fn set_list_latency(&self, latency: Duration) {
        lock(&self.state).list_latency = latency;
    }

    /// Counters so far.
    #[must_use]
    pub fn stats(&self) -> FaultStats {
        lock(&self.state).stats
    }

    /// The names of the threads that issued each GET so far, in order
    /// (`None` for an unnamed thread), and forgets them.
    pub fn take_get_threads(&self) -> Vec<Option<String>> {
        std::mem::take(&mut lock(&self.state).get_threads)
    }

    /// Every GET (and HEAD) so far, in order, and forgets them.
    pub fn take_get_log(&self) -> Vec<GetRecord> {
        std::mem::take(&mut lock(&self.state).get_log)
    }

    /// The object `path` stands for a directory (`dir/` in a bucket): listings name it, and
    /// asking for `path` itself finds nothing.
    pub fn set_directory_marker(&self, path: Path) {
        lock(&self.state).markers.push(path);
    }

    /// Every `list_with_delimiter` fails with `PermissionDenied`, as for a principal that may
    /// not list a directory.
    pub fn deny_level_lists(&self) {
        lock(&self.state).deny_level_lists = true;
    }

    /// `path` is an empty directory of a store with real directories (Azure Data Lake Storage
    /// Gen2, HDFS): the listing of its parent names it, its own listing is empty, and a read of
    /// it says it is a directory.
    pub fn set_empty_directory(&self, path: Path) {
        lock(&self.state).empty_dirs.push(path);
    }

    fn check_scheduled(&self, scheduled: bool) {
        if !scheduled {
            lock(&self.state).stats.unscheduled += 1;
        }
    }
}

fn is_tail(range: Option<&GetRange>, size: u64) -> bool {
    match range {
        Some(GetRange::Suffix(_)) => true,
        Some(GetRange::Bounded(r)) => r.end == size,
        _ => false,
    }
}

#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.check_scheduled(opts.extensions.get::<ScheduledRequest>().is_some());
        {
            let mut st = lock(&self.state);
            st.stats.puts += 1;
            if st.fail_puts > 0 {
                st.fail_puts -= 1;
                return Err(transient(None));
            }
            if st.ignore_create {
                opts.mode = PutMode::Overwrite;
            }
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.check_scheduled(opts.extensions.get::<ScheduledRequest>().is_some());
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        lock(&self.state).stats.uploads_started += 1;
        Ok(Box::new(FaultUpload {
            inner,
            state: Arc::clone(&self.state),
            aborted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.check_scheduled(options.extensions.get::<ScheduledRequest>().is_some());
        let latency = {
            let mut st = lock(&self.state);
            st.stats.gets += 1;
            st.get_threads
                .push(std::thread::current().name().map(str::to_owned));
            st.get_log.push(GetRecord {
                path: location.clone(),
                range: options.range.clone(),
                head: options.head,
            });
            if st.fail_gets > 0 {
                st.fail_gets -= 1;
                return Err(transient(st.retry_after));
            }
            if st.empty_dirs.contains(location) {
                return Err(object_store::Error::NotFound {
                    path: location.to_string(),
                    source: Box::new(krishiv_store::IsDirectory),
                });
            }
            if st.markers.contains(location) {
                return Err(object_store::Error::NotFound {
                    path: location.to_string(),
                    source: "a directory marker".into(),
                });
            }
            st.latency
        };
        if !latency.is_zero() {
            tokio::time::sleep(latency).await;
        }
        let range = options.range.clone();
        let result = self.inner.get_opts(location, options).await?;
        let mut st = lock(&self.state);
        st.stats.bytes += result.range.end - result.range.start;
        if is_tail(range.as_ref(), result.meta.size) {
            st.stats.tail_gets += 1;
        }
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> StoreResult<Vec<bytes::Bytes>> {
        // Not used by the scheduler (it coalesces itself).
        self.check_scheduled(false);
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        // A failure is injected before the path reaches the inner store, so a
        // delete reported as failed leaves the object in place.
        let state = Arc::clone(&self.state);
        let inner = Arc::clone(&self.inner);
        Box::pin(futures::StreamExt::flat_map(locations, move |location| {
            let fail = {
                let mut st = lock(&state);
                let fail = st.fail_deletes > 0;
                st.fail_deletes = st.fail_deletes.saturating_sub(1);
                fail
            };
            if fail {
                futures::StreamExt::boxed(futures::stream::once(async { Err(transient(None)) }))
            } else {
                inner.delete_stream(futures::StreamExt::boxed(futures::stream::once(async {
                    location
                })))
            }
        }))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let (fail, latency) = {
            let mut st = lock(&self.state);
            st.stats.lists += 1;
            let fail = st.fail_lists > 0;
            st.fail_lists = st.fail_lists.saturating_sub(1);
            (fail, st.list_latency)
        };
        let inner = self.inner.list(prefix);
        let listing: BoxStream<'static, StoreResult<ObjectMeta>> = if fail {
            // One object, then a transient failure mid-listing.
            Box::pin(futures::StreamExt::chain(
                futures::StreamExt::take(inner, 1),
                futures::stream::once(std::future::ready(Err(transient(None)))),
            ))
        } else {
            inner
        };
        if latency.is_zero() {
            return listing;
        }
        let wait = futures::stream::once(tokio::time::sleep(latency));
        let wait = futures::StreamExt::filter_map(wait, |()| std::future::ready(None));
        Box::pin(futures::StreamExt::chain(wait, listing))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        let empty_dirs = {
            let mut st = lock(&self.state);
            st.stats.level_lists += 1;
            if st.deny_level_lists {
                return Err(object_store::Error::PermissionDenied {
                    path: prefix.map(ToString::to_string).unwrap_or_default(),
                    source: "level lists are denied".into(),
                });
            }
            st.empty_dirs.clone()
        };
        let mut listed = self.inner.list_with_delimiter(prefix).await?;
        let parent = prefix.map_or("", |p| p.as_ref());
        listed.common_prefixes.extend(
            empty_dirs
                .into_iter()
                .filter(|d| d.as_ref().rsplit_once('/').map_or("", |(up, _)| up) == parent),
        );
        Ok(listed)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.check_scheduled(false);
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(Debug)]
struct FaultUpload {
    inner: Box<dyn MultipartUpload>,
    state: Arc<Mutex<FaultState>>,
    aborted: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl MultipartUpload for FaultUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let latency = {
            let mut st = lock(&self.state);
            if st.fail_puts > 0 {
                st.fail_puts -= 1;
                return Box::pin(async { Err(transient(None)) });
            }
            st.latency
        };
        let part = self.inner.put_part(data);
        let (aborted, state) = (Arc::clone(&self.aborted), Arc::clone(&self.state));
        Box::pin(async move {
            if !latency.is_zero() {
                tokio::time::sleep(latency).await;
            }
            part.await?;
            if aborted.load(std::sync::atomic::Ordering::Acquire) {
                lock(&state).stats.parts_after_abort += 1;
            }
            Ok(())
        })
    }

    async fn complete(&mut self) -> StoreResult<PutResult> {
        let r = self.inner.complete().await?;
        lock(&self.state).stats.uploads_completed += 1;
        Ok(r)
    }

    async fn abort(&mut self) -> StoreResult<()> {
        self.aborted
            .store(true, std::sync::atomic::Ordering::Release);
        lock(&self.state).stats.uploads_aborted += 1;
        self.inner.abort().await
    }
}
