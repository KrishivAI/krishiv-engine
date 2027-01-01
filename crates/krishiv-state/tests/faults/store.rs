// SPDX-License-Identifier: Apache-2.0
//! An object store, in memory unless a test says otherwise, whose requests fail, wait or lose their answer, as
//! [`Faulty::set`] says.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt as _};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use tokio::sync::Notify;

/// SplitMix64.
pub(crate) fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// `len` bytes that no compression makes smaller.
pub(crate) fn incompressible(seed: u64, len: usize) -> Bytes {
    let mut x = mix(seed);
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        x = mix(x);
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(len);
    Bytes::from(out)
}

/// What the store does with requests from now on. "Nth" counts from the call of [`Faulty::set`], from 1.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Mode {
    Healthy,
    /// Every request fails and changes nothing.
    Outage,
    /// This many of 1,000 requests fail, half of them after they took effect.
    Errors(u64),
    /// The nth write takes effect and answers with an error.
    LostAnswer(u64),
    /// The nth step of uploads in parts fails; it took effect if `applied`. Steps are the begin, each part and the end.
    UploadStep {
        nth: u64,
        applied: bool,
    },
    /// No space from the nth write on: writes fail, reads and deletes work.
    FullFrom(u64),
    /// Every request takes `each`, and every `long_every`th one 60 s.
    Slow {
        each: Duration,
        long_every: u64,
    },
    /// The process dies at the nth request, which took effect if `applied`; no request is answered from there on.
    DiesAt {
        nth: u64,
        applied: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    Before(&'static str),
    After,
    /// Never answers.
    Dead {
        applied: bool,
    },
}

#[derive(Debug)]
struct Inner {
    mode: Mode,
    requests: u64,
    writes: u64,
    upload_steps: u64,
    seed: u64,
    seen: Seen,
}

/// What the store has done since it was made.
#[derive(Debug, Clone, Default)]
pub(crate) struct Seen {
    /// Requests that got an error from the mode.
    pub(crate) faults: u64,
    /// The same, for writes only, by the name of the directory written to.
    pub(crate) failed_writes: BTreeMap<String, u64>,
    /// The writes, by the name of the directory written to.
    pub(crate) writes: BTreeMap<String, u64>,
    /// The steps of uploads in parts.
    pub(crate) upload_steps: u64,
    in_flight: usize,
    /// The most bytes of writes that waited for the store at once.
    pub(crate) peak_in_flight: usize,
}

/// The store, and the switch of its faults.
#[derive(Debug, Clone)]
pub(crate) struct Faulty {
    data: Arc<dyn ObjectStore>,
    inner: Arc<Mutex<Inner>>,
    died: Arc<Notify>,
}

impl fmt::Display for Faulty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Faulty({})", self.data)
    }
}

/// The error a full local disk gives through `object_store`: ENOSPC, in the system's own words.
fn no_space() -> Error {
    Error::Generic {
        store: "LocalFileSystem",
        source: Box::new(std::io::Error::from_raw_os_error(28)),
    }
}

fn failed(why: &'static str) -> Error {
    Error::Generic {
        store: "faulty",
        source: why.into(),
    }
}

impl Faulty {
    pub(crate) fn new(seed: u64) -> Self {
        Self::over(Arc::new(InMemory::new()), seed)
    }

    pub(crate) fn over(data: Arc<dyn ObjectStore>, seed: u64) -> Self {
        Self {
            data,
            inner: Arc::new(Mutex::new(Inner {
                mode: Mode::Healthy,
                requests: 0,
                writes: 0,
                upload_steps: 0,
                seed,
                seen: Seen::default(),
            })),
            died: Arc::new(Notify::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set(&self, mode: Mode) {
        let mut inner = self.lock();
        inner.mode = mode;
        inner.requests = 0;
        inner.writes = 0;
    }

    /// The same objects through another client.
    pub(crate) fn reconnect(&mut self, data: Arc<dyn ObjectStore>) {
        self.data = data;
    }

    /// Forgets the death of the process before.
    pub(crate) fn revive(&mut self) {
        self.died = Arc::new(Notify::new());
    }

    /// Waits for the request of [`Mode::DiesAt`].
    pub(crate) async fn died(&self) {
        self.died.notified().await;
    }

    pub(crate) fn seen(&self) -> Seen {
        self.lock().seen.clone()
    }

    /// Requests since the mode was set.
    pub(crate) fn requests(&self) -> u64 {
        self.lock().requests
    }

    /// Counts a request; the directory is that of a write. Returns its delay and its fault.
    fn count(&self, write_to: Option<&Path>, in_parts: bool) -> (Duration, Option<Fault>) {
        let mut guard = self.lock();
        let inner = &mut *guard;
        inner.requests += 1;
        let dir = write_to.map(|p| {
            let mut parts: Vec<_> = p.parts().collect();
            parts.pop();
            parts
                .pop()
                .map_or_else(String::new, |d| d.as_ref().to_owned())
        });
        if let Some(dir) = &dir {
            inner.writes += 1;
            *inner.seen.writes.entry(dir.clone()).or_default() += 1;
        }
        if in_parts {
            inner.upload_steps += 1;
            inner.seen.upload_steps += 1;
        }
        let (n, w, step) = (inner.requests, inner.writes, inner.upload_steps);
        let mut delay = Duration::ZERO;
        let fault = match inner.mode {
            Mode::Healthy => None,
            Mode::Outage => Some(Fault::Before("the store is down")),
            Mode::Errors(per_mille) => {
                inner.seed = mix(inner.seed);
                let r = inner.seed;
                (r % 1_000 < per_mille).then_some(if (r >> 32).is_multiple_of(2) {
                    Fault::After
                } else {
                    Fault::Before("a failed request")
                })
            }
            Mode::LostAnswer(at) => (dir.is_some() && w == at).then_some(Fault::After),
            Mode::UploadStep { nth, applied } => (in_parts && step == nth).then_some(if applied {
                Fault::After
            } else {
                Fault::Before("a failed step of an upload")
            }),
            Mode::FullFrom(at) => (dir.is_some() && w >= at).then_some(Fault::Before("full")),
            Mode::DiesAt { nth, applied } => (n >= nth).then_some(Fault::Dead {
                applied: applied && n == nth,
            }),
            Mode::Slow { each, long_every } => {
                delay = if n.is_multiple_of(long_every) {
                    Duration::from_secs(60)
                } else {
                    each
                };
                None
            }
        };
        if fault.is_some() {
            inner.seen.faults += 1;
            if let Some(dir) = dir {
                *inner.seen.failed_writes.entry(dir).or_default() += 1;
            }
        }
        (delay, fault)
    }

    async fn ask<T>(
        &self,
        write_to: Option<&Path>,
        request: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.answer(self.count(write_to, false), request).await
    }

    /// A step of an upload in parts.
    async fn step<T>(&self, to: &Path, request: impl Future<Output = Result<T>>) -> Result<T> {
        self.answer(self.count(Some(to), true), request).await
    }

    async fn answer<T>(
        &self,
        (delay, fault): (Duration, Option<Fault>),
        request: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        match fault {
            None => request.await,
            Some(Fault::Before("full")) => Err(no_space()),
            Some(Fault::Before(why)) => Err(failed(why)),
            Some(Fault::After) => {
                request.await?;
                Err(failed("the answer was lost"))
            }
            Some(Fault::Dead { applied }) => {
                if applied {
                    let _ = request.await;
                }
                self.died.notify_one();
                std::future::pending().await
            }
        }
    }

    fn hold(&self, bytes: usize) -> InFlight {
        let mut inner = self.lock();
        inner.seen.in_flight += bytes;
        inner.seen.peak_in_flight = inner.seen.peak_in_flight.max(inner.seen.in_flight);
        InFlight(self.clone(), bytes)
    }
}

/// The bytes of a write until the store has answered or the caller has given up.
struct InFlight(Faulty, usize);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.lock().seen.in_flight -= self.1;
    }
}

#[async_trait]
impl ObjectStore for Faulty {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let _held = self.hold(payload.content_length());
        self.ask(Some(location), self.data.put_opts(location, payload, opts))
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let inner = self
            .step(location, self.data.put_multipart_opts(location, opts))
            .await?;
        Ok(Box::new(Upload {
            inner,
            store: self.clone(),
            location: location.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.ask(None, self.data.get_opts(location, options)).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.ask(None, self.data.get_ranges(location, ranges)).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let store = self.clone();
        locations
            .then(move |location| {
                let store = store.clone();
                async move {
                    let mut one = store.data.delete_stream(stream::iter([location]).boxed());
                    let deleted = async { one.next().await.unwrap_or_else(|| Err(failed("gone"))) };
                    store.ask(None, deleted).await
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let store = self.clone();
        let found = self.data.list(prefix);
        stream::once(async move { store.ask(None, async { Ok(found) }).await })
            .flat_map(|found| found.unwrap_or_else(|e| stream::iter([Err(e)]).boxed()))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.ask(None, self.data.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.ask(Some(to), self.data.copy_opts(from, to, options))
            .await
    }
}

#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    store: Faulty,
    location: Path,
}

#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let held = self.store.hold(data.content_length());
        let part = self.inner.put_part(data);
        let (store, location) = (self.store.clone(), self.location.clone());
        Box::pin(async move {
            let _held = held;
            store.step(&location, part).await
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let done = self.inner.complete();
        self.store.step(&self.location, done).await
    }

    async fn abort(&mut self) -> Result<()> {
        self.store.ask(None, self.inner.abort()).await
    }
}
