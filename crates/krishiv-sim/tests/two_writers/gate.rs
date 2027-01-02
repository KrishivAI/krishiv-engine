// SPDX-License-Identifier: Apache-2.0
//! A process that falls asleep at a chosen object-store request and wakes when it is told to.

use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult,
};
use tokio::sync::watch;

/// Where in a request the process falls asleep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    /// The store gets the request once the process wakes.
    Before,
    /// The store has answered, and the process hears it once it wakes.
    After,
    /// As `After`, and a listing leaves out what was removed or added while it ran.
    Torn,
}

/// The `n`th request, and where in it.
pub(crate) type Stop = (u64, Side);

tokio::task_local! {
    /// Set while a sweep that may sleep alone is polled.
    static SWEEP: ();
}

/// The sleep of one process.
#[derive(Debug)]
pub(crate) struct Gate {
    at: Option<Stop>,
    /// Only the requests of a sweep count, and only the sweep falls asleep.
    sweep_only: bool,
    requests: AtomicU64,
    /// Whether the request it stopped at was a listing.
    listing: AtomicBool,
    asleep: watch::Sender<bool>,
    sweep_asleep: watch::Sender<bool>,
}

async fn until(asleep: &watch::Sender<bool>, state: bool) {
    // The sender lives as long as the wait.
    let mut changes = asleep.subscribe();
    let _ended = changes.wait_for(|now| *now == state).await;
}

impl Gate {
    fn make(at: Option<Stop>, sweep_only: bool) -> Arc<Self> {
        Arc::new(Self {
            at,
            sweep_only,
            requests: AtomicU64::new(0),
            listing: AtomicBool::new(false),
            asleep: watch::Sender::new(false),
            sweep_asleep: watch::Sender::new(false),
        })
    }

    /// A process that falls asleep at `at`, or never.
    pub(crate) fn new(at: Option<Stop>) -> Arc<Self> {
        Self::make(at, false)
    }

    /// A process whose sweep falls asleep at its request `at`, while the rest goes on.
    pub(crate) fn of_sweep(at: Stop) -> Arc<Self> {
        Self::make(Some(at), true)
    }

    pub(crate) fn stopped_at_listing(&self) -> bool {
        self.listing.load(Ordering::Relaxed)
    }

    pub(crate) fn wake(&self) {
        self.asleep.send_replace(false);
        self.sweep_asleep.send_replace(false);
    }

    /// The whole process falls asleep here.
    pub(crate) async fn sleep(&self) {
        self.asleep.send_replace(true);
        until(&self.asleep, false).await;
    }

    /// Runs `sweep` until it ends (`Some`) or falls asleep.
    pub(crate) async fn sweep<T>(&self, sweep: Pin<&mut impl Future<Output = T>>) -> Option<T> {
        tokio::select! {
            biased;
            done = SWEEP.scope((), sweep) => Some(done),
            () = until(&self.sweep_asleep, true) => None,
        }
    }

    /// Runs the process until it ends (`Some`) or falls asleep.
    pub(crate) async fn run<T>(&self, process: Pin<&mut impl Future<Output = T>>) -> Option<T> {
        tokio::select! {
            biased;
            done = process => Some(done),
            () = until(&self.asleep, true) => None,
        }
    }

    async fn awake(&self) {
        until(&self.asleep, false).await;
        if SWEEP.try_with(|()| ()).is_ok() {
            until(&self.sweep_asleep, false).await;
        }
    }

    fn stop(&self, listing: bool) {
        self.listing.store(listing, Ordering::Relaxed);
        if self.sweep_only {
            self.sweep_asleep.send_replace(true);
        } else {
            self.asleep.send_replace(true);
        }
    }

    /// Passes one request on; whether its answer is the one of a stop, too.
    async fn ask<T>(&self, listing: bool, request: impl Future<Output = T>) -> (T, Option<Side>) {
        let counts = !self.sweep_only || SWEEP.try_with(|()| ()).is_ok();
        let n = if counts {
            self.requests.fetch_add(1, Ordering::Relaxed) + 1
        } else {
            0
        };
        let side = self.at.filter(|at| at.0 == n).map(|at| at.1);
        if side == Some(Side::Before) {
            self.stop(listing);
        }
        self.awake().await;
        let answer = request.await;
        if matches!(side, Some(Side::After | Side::Torn)) {
            self.stop(listing);
        }
        self.awake().await;
        (answer, side)
    }
}

/// The shared store as one process sees it.
#[derive(Debug, Clone)]
pub(crate) struct Gated {
    pub(crate) inner: Arc<InMemory>,
    pub(crate) gate: Arc<Gate>,
}

impl fmt::Display for Gated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Gated({})", self.inner)
    }
}

impl Gated {
    async fn listed(self, prefix: Option<Path>) -> Vec<StoreResult<ObjectMeta>> {
        let all = || self.inner.list(prefix.as_ref()).collect::<Vec<_>>();
        let (mut found, side) = self.gate.ask(true, all()).await;
        if side == Some(Side::Torn) {
            let left = all().await;
            let there = |o: &ObjectMeta| {
                let mut left = left.iter().flatten();
                left.any(|l| l.location == o.location)
            };
            found.retain(|o| o.as_ref().is_ok_and(there));
        }
        found
    }
}

#[async_trait]
impl ObjectStore for Gated {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        let put = self.inner.put_opts(path, payload, opts);
        self.gate.ask(false, put).await.0
    }

    /// No file here is large enough for parts.
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        Err(object_store::Error::NotImplemented {
            operation: "put_multipart_opts".to_owned(),
            implementer: self.to_string(),
        })
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        let get = self.inner.get_opts(path, options);
        self.gate.ask(false, get).await.0
    }

    async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> StoreResult<Vec<Bytes>> {
        let get = self.inner.get_ranges(path, ranges);
        self.gate.ask(false, get).await.0
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let this = self.clone();
        paths
            .then(move |path| {
                let this = this.clone();
                async move {
                    let mut one = this.inner.delete_stream(stream::iter([path]).boxed());
                    let (deleted, _) = this.gate.ask(false, one.next()).await;
                    deleted.unwrap()
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        stream::once(self.clone().listed(prefix.cloned()))
            .flat_map(stream::iter)
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        let list = self.inner.list_with_delimiter(prefix);
        self.gate.ask(false, list).await.0
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        let copy = self.inner.copy_opts(from, to, options);
        self.gate.ask(false, copy).await.0
    }
}
