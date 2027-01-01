// SPDX-License-Identifier: Apache-2.0
//! The object store under the soak: every request is counted by kind and path class and, with a latency model,
//! delayed like an S3 request (per request only, no bytes-per-second term).

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};

use super::mix;
use super::reads::{Out, Reads};

/// Request kinds, in the order of [`Counts::requests`].
pub(crate) const KINDS: [&str; 7] = ["put", "get", "range_get", "head", "list", "delete", "copy"];
/// Path classes, in the order of [`Counts::put_bytes`].
pub(crate) const CLASSES: [&str; 4] = ["wal", "compacted", "manifest", "other"];

const PUT: usize = 0;
const GET: usize = 1;
const RANGE: usize = 2;
const HEAD: usize = 3;
const LIST: usize = 4;
const DELETE: usize = 5;
const COPY: usize = 6;

/// The class of a path. The native store's `f/` and `m/` hold what SlateDB has in `compacted/` and `manifest/`.
pub(crate) fn class_of(path: &str) -> usize {
    if path.contains("state/shared/") {
        let of = |dir: &str| path.split('/').any(|p| p == dir);
        return if of("f") {
            1
        } else if of("m") {
            2
        } else {
            3
        };
    }
    CLASSES
        .iter()
        .take(3)
        .position(|c| path.split('/').any(|p| p == *c))
        .unwrap_or(3)
}

/// The data files that the native store's manifest at `path` names, as paths of this store, with their levels. None
/// for any other object.
fn manifest_files(path: &str, bytes: &Bytes) -> Vec<(String, u8)> {
    let Some(at) = path.find("state/shared/") else {
        return Vec::new();
    };
    let (root, name) = path.split_at(at);
    (krishiv_state::native::manifest_levels(name, bytes).into_iter())
        .map(|(file, level)| (format!("{root}{file}"), level))
        .collect()
}

/// A snapshot of the counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    /// Requests by [`KINDS`].
    pub(crate) requests: [u64; 7],
    /// Bytes written by [`CLASSES`].
    pub(crate) put_bytes: [u64; 4],
    /// Bytes read.
    pub(crate) get_bytes: u64,
    /// Bytes of deleted objects that this process wrote.
    pub(crate) freed_bytes: u64,
    /// Objects written under `compacted/` (SSTs).
    pub(crate) ssts: u64,
}

impl Counts {
    /// `self - earlier`.
    pub(crate) fn since(&self, earlier: &Self) -> Self {
        Self {
            requests: std::array::from_fn(|i| self.requests[i] - earlier.requests[i]),
            put_bytes: std::array::from_fn(|i| self.put_bytes[i] - earlier.put_bytes[i]),
            get_bytes: self.get_bytes - earlier.get_bytes,
            freed_bytes: self.freed_bytes - earlier.freed_bytes,
            ssts: self.ssts - earlier.ssts,
        }
    }

    /// `self + other`.
    pub(crate) fn plus(&self, other: &Self) -> Self {
        Self {
            requests: std::array::from_fn(|i| self.requests[i] + other.requests[i]),
            put_bytes: std::array::from_fn(|i| self.put_bytes[i] + other.put_bytes[i]),
            get_bytes: self.get_bytes + other.get_bytes,
            freed_bytes: self.freed_bytes + other.freed_bytes,
            ssts: self.ssts + other.ssts,
        }
    }

    /// The request cost in USD at S3 Standard list prices (deletes are free).
    pub(crate) fn cost_usd(&self) -> f64 {
        #[expect(clippy::cast_precision_loss, reason = "request counts")]
        let sum = |kinds: &[usize]| kinds.iter().map(|k| self.requests[*k]).sum::<u64>() as f64;
        sum(&[PUT, LIST, COPY]) * 0.005 / 1_000.0 + sum(&[GET, RANGE, HEAD]) * 0.0004 / 1_000.0
    }
}

/// The counters and the written sizes, shared by a store and its uploads.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    /// q5's and everything else, then q8's (the state path names the operator).
    counts: Mutex<[Counts; 2]>,
    sizes: Mutex<HashMap<String, u64>>,
    /// The range reads of data files.
    pub(crate) reads: Arc<Reads>,
}

impl Counters {
    /// The counts so far.
    pub(crate) fn counts(&self) -> Counts {
        let [a, b] = *self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        a.plus(&b)
    }

    /// The counts so far of q5 (`false`) or q8.
    pub(crate) fn counts_of(&self, q8: bool) -> Counts {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)[usize::from(q8)]
    }

    fn add(&self, path: &str, f: impl FnOnce(&mut Counts)) {
        let q8 = path.contains("state/8/") || path.contains("state/9/");
        f(&mut self.counts.lock().unwrap_or_else(PoisonError::into_inner)[usize::from(q8)]);
    }

    fn wrote(&self, path: &str, bytes: u64) {
        if class_of(path) == 1 {
            self.add(path, |c| c.ssts += 1);
        }
        self.sizes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.to_owned(), bytes);
    }

    /// The read of `range` of the data file `path`, out until the result is dropped. `None` for any other object.
    fn read(&self, path: &str, range: Option<&GetRange>) -> Option<Out> {
        if class_of(path) != 1 {
            return None;
        }
        let size = *(self.sizes.lock())
            .unwrap_or_else(PoisonError::into_inner)
            .get(path)?;
        let at = match range? {
            GetRange::Bounded(r) => r.start.min(size)..r.end.min(size),
            GetRange::Offset(from) => (*from).min(size)..size,
            GetRange::Suffix(n) => size.saturating_sub(*n)..size,
        };
        (at.start < at.end).then(|| self.reads.start(path, at))
    }

    fn deleted(&self, path: &str) {
        self.reads.deleted(path);
        let size = self
            .sizes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path)
            .unwrap_or(0);
        self.add(path, |c| {
            c.requests[DELETE] += 1;
            c.freed_bytes += size;
        });
    }
}

/// The pre-registered S3-like model: GET first byte p50 15 ms / p99 60 ms, PUT p50 30 ms / p99 120 ms (also
/// DELETE and COPY; HEAD as GET), LIST 30 ms; `scale` 0 is off, 2 doubles it.
#[derive(Debug, Default)]
pub(crate) struct Latency {
    scale: f64,
    draws: AtomicU64,
}

impl Latency {
    /// The model at `scale`.
    pub(crate) fn new(scale: f64) -> Self {
        Self {
            scale,
            draws: AtomicU64::new(0),
        }
    }

    /// The next delay of a request of `kind` (lognormal with the model's p50 and p99).
    pub(crate) fn sample(&self, kind: usize) -> Duration {
        let (p50, p99): (f64, f64) = match kind {
            GET | RANGE | HEAD => (15.0, 60.0),
            LIST => (30.0, 30.0),
            _ => (30.0, 120.0),
        };
        let draw = self.draws.fetch_add(1, Ordering::Relaxed);
        #[expect(clippy::cast_precision_loss, reason = "53 random bits")]
        let unit = |x: u64| ((x >> 11) as f64 + 0.5) / (1_u64 << 53) as f64;
        // Box-Muller: a standard normal from two uniforms.
        let z =
            (-2.0 * unit(mix(draw)).ln()).sqrt() * (std::f64::consts::TAU * unit(mix(!draw))).cos();
        let sigma = (p99 / p50).ln() / 2.326;
        Duration::from_secs_f64(p50 * (sigma * z).exp() * self.scale / 1_000.0)
    }

    async fn wait(&self, kind: usize) {
        if self.scale > 0.0 {
            tokio::time::sleep(self.sample(kind)).await;
        }
    }
}

/// `inner` with counting and the latency model.
#[derive(Debug, Clone)]
pub(crate) struct SoakStore {
    inner: Arc<dyn ObjectStore>,
    counters: Arc<Counters>,
    latency: Arc<Latency>,
}

impl SoakStore {
    /// Wraps `inner`.
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, latency: Latency) -> Self {
        Self {
            inner,
            counters: Arc::default(),
            latency: Arc::new(latency),
        }
    }

    /// The counters.
    pub(crate) fn counters(&self) -> Arc<Counters> {
        Arc::clone(&self.counters)
    }

    async fn request(&self, kind: usize, path: &str) {
        self.counters.add(path, |c| c.requests[kind] += 1);
        self.latency.wait(kind).await;
    }
}

impl fmt::Display for SoakStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SoakStore({})", self.inner)
    }
}

#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    store: SoakStore,
    path: String,
    bytes: u64,
}

#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let n = data.content_length() as u64;
        self.bytes += n;
        let path = self.path.clone();
        let store = self.store.clone();
        let part = self.inner.put_part(data);
        Box::pin(async move {
            store.request(PUT, &path).await;
            store
                .counters
                .add(&path, |c| c.put_bytes[class_of(&path)] += n);
            part.await
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.store.request(PUT, &self.path).await;
        let done = self.inner.complete().await?;
        self.store.counters.wrote(&self.path, self.bytes);
        Ok(done)
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for SoakStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let n = payload.content_length() as u64;
        let named = if class_of(location.as_ref()) == 2 {
            manifest_files(location.as_ref(), &Bytes::from(payload.clone()))
        } else {
            Vec::new()
        };
        self.request(PUT, location.as_ref()).await;
        let done = self.inner.put_opts(location, payload, opts).await?;
        let path = location.as_ref();
        self.counters
            .add(path, |c| c.put_bytes[class_of(path)] += n);
        self.counters.wrote(path, n);
        for (file, level) in named {
            self.counters.reads.named(file, level);
        }
        Ok(done)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.request(PUT, location.as_ref()).await;
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(Upload {
            inner,
            store: self.clone(),
            path: location.as_ref().to_owned(),
            bytes: 0,
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let kind = if options.head {
            HEAD
        } else if options.range.is_some() {
            RANGE
        } else {
            GET
        };
        let out = self
            .counters
            .read(location.as_ref(), options.range.as_ref());
        self.request(kind, location.as_ref()).await;
        let found = self.inner.get_opts(location, options).await?;
        if let Some(out) = out {
            out.done();
        }
        if kind != HEAD {
            let n = found.range.end - found.range.start;
            self.counters.add(location.as_ref(), |c| c.get_bytes += n);
        }
        Ok(found)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let latency = Arc::clone(&self.latency);
        let counters = Arc::clone(&self.counters);
        let delayed = locations
            .then(move |path| {
                let latency = Arc::clone(&latency);
                async move {
                    latency.wait(DELETE).await;
                    path
                }
            })
            .boxed();
        self.inner
            .delete_stream(delayed)
            .inspect(move |done| {
                if let Ok(path) = done {
                    counters.deleted(path.as_ref());
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let store = self.clone();
        let prefix = prefix.cloned();
        stream::once(async move {
            let path = prefix.as_ref().map_or("", |p| p.as_ref());
            store.request(LIST, path).await;
            store.inner.list(prefix.as_ref())
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.request(LIST, prefix.map_or("", |p| p.as_ref())).await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.request(COPY, to.as_ref()).await;
        self.inner.copy_opts(from, to, options).await
    }
}
