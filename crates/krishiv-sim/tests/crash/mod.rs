// SPDX-License-Identifier: Apache-2.0
//! A process that dies at a chosen await or object-store request, for the crash sweeps of the state stores.

use std::fmt;
use std::future::{Future, poll_fn};
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::Poll;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use krishiv_common::error::KrishivError;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult, UploadPart,
};
use tokio::sync::Notify;

/// More kill points than any run has: a sweep that gets here does not end.
pub(crate) const MAX_KILL_POINTS: u64 = 5_000;

/// The seed of a pull request's run; the nightly run gives its own in `STATE_CRASH_SEED`.
pub(crate) const DEFAULT_SEED: u64 = 0x5eed_0d51;

/// The seed of this run, printed once so that a failure's output holds the replay line.
#[expect(clippy::print_stderr, reason = "the line that repeats a failing seed")]
pub(crate) fn seed() -> u64 {
    static SEED: OnceLock<u64> = OnceLock::new();
    *SEED.get_or_init(|| {
        let seed = match std::env::var("STATE_CRASH_SEED") {
            Ok(text) => text
                .parse()
                .unwrap_or_else(|e| panic!("STATE_CRASH_SEED={text}: {e}")),
            Err(_) => DEFAULT_SEED,
        };
        eprintln!("replay: STATE_CRASH_SEED={seed}");
        seed
    })
}

/// SplitMix64.
pub(crate) fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

// ---- the store that dies with its process ----

/// Which side of an object-store request the process dies on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    /// The request never reaches the store.
    Before,
    /// The store applies the request and nobody hears the answer.
    After,
}

/// Where a process dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kill {
    Never,
    /// At the `n`th time its main task has to wait.
    Await(u64),
    /// At its `n`th object-store request.
    Request(u64, Side),
}

#[derive(Debug, Default)]
struct Life {
    dead: bool,
    awaits: u64,
    requests: u64,
}

/// One process's life: what it has done so far, and its death.
#[derive(Debug)]
struct Fuse {
    kill: Kill,
    life: Mutex<Life>,
    died: Notify,
}

/// The answer to a request the process did not live to see.
fn dead() -> object_store::Error {
    object_store::Error::Generic {
        store: "crashing",
        source: "the process is dead".into(),
    }
}

impl Fuse {
    fn new(kill: Kill) -> Arc<Self> {
        Arc::new(Self {
            kill,
            life: Mutex::default(),
            died: Notify::new(),
        })
    }

    fn is_dead(&self) -> bool {
        self.life.lock().unwrap().dead
    }

    fn die(&self) {
        self.life.lock().unwrap().dead = true;
        self.died.notify_one();
    }

    /// Counts a wait of the main task; `true` when the process dies here.
    fn at_await(&self) -> bool {
        let n = {
            let mut life = self.life.lock().unwrap();
            life.awaits += 1;
            life.awaits
        };
        let dies = self.kill == Kill::Await(n);
        if dies {
            self.die();
        }
        dies
    }

    /// Counts a request; the answer goes to [`Fuse::answered`] once the store has applied it.
    fn request(&self) -> StoreResult<u64> {
        let n = {
            let mut life = self.life.lock().unwrap_or_else(PoisonError::into_inner);
            if life.dead {
                return Err(dead());
            }
            life.requests += 1;
            life.requests
        };
        if self.kill == Kill::Request(n, Side::Before) {
            self.die();
            return Err(dead());
        }
        Ok(n)
    }

    fn answered(&self, n: u64) -> StoreResult<()> {
        if self.kill == Kill::Request(n, Side::After) {
            self.die();
        }
        if self.is_dead() { Err(dead()) } else { Ok(()) }
    }
}

/// The shared store as one process sees it.
#[derive(Debug)]
struct Crashing {
    inner: Arc<InMemory>,
    fuse: Arc<Fuse>,
}

impl fmt::Display for Crashing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Crashing({})", self.inner)
    }
}

impl Crashing {
    async fn ask<T>(&self, request: impl Future<Output = StoreResult<T>>) -> StoreResult<T> {
        let n = self.fuse.request()?;
        let answer = request.await;
        self.fuse.answered(n)?;
        answer
    }
}

#[async_trait]
impl ObjectStore for Crashing {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.ask(self.inner.put_opts(location, payload, opts)).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        let inner = self
            .ask(self.inner.put_multipart_opts(location, opts))
            .await?;
        Ok(Box::new(CrashingUpload {
            inner,
            fuse: Arc::clone(&self.fuse),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.ask(self.inner.get_opts(location, options)).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> StoreResult<Vec<Bytes>> {
        self.ask(self.inner.get_ranges(location, ranges)).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let (inner, fuse) = (Arc::clone(&self.inner), Arc::clone(&self.fuse));
        locations
            .then(move |location| {
                let (inner, fuse) = (Arc::clone(&inner), Arc::clone(&fuse));
                async move {
                    let n = fuse.request()?;
                    let one = stream::iter([location]).boxed();
                    let deleted = inner.delete_stream(one).next().await.unwrap();
                    fuse.answered(n)?;
                    deleted
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let asked = self.fuse.request().and_then(|n| {
            let answer = self.inner.list(prefix);
            self.fuse.answered(n)?;
            Ok(answer)
        });
        asked.unwrap_or_else(|e| stream::iter([Err(e)]).boxed())
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.ask(self.inner.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.ask(self.inner.copy_opts(from, to, options)).await
    }
}

#[derive(Debug)]
struct CrashingUpload {
    inner: Box<dyn MultipartUpload>,
    fuse: Arc<Fuse>,
}

#[async_trait]
impl MultipartUpload for CrashingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.inner.put_part(data);
        let fuse = Arc::clone(&self.fuse);
        Box::pin(async move {
            let n = fuse.request()?;
            let answer = part.await;
            fuse.answered(n)?;
            answer
        })
    }

    async fn complete(&mut self) -> StoreResult<PutResult> {
        let n = self.fuse.request()?;
        let answer = self.inner.complete().await;
        self.fuse.answered(n)?;
        answer
    }

    async fn abort(&mut self) -> StoreResult<()> {
        let n = self.fuse.request()?;
        let answer = self.inner.abort().await;
        self.fuse.answered(n)?;
        answer
    }
}

// ---- one process ----

/// Runs `work` as one process: its own paused runtime, which goes away with everything still running on it.
pub(crate) fn process<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let out = runtime.block_on(work);
    runtime.shutdown_background();
    out
}

/// How a process that may be killed ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Ended {
    pub(crate) killed: bool,
    pub(crate) awaits: u64,
    pub(crate) requests: u64,
}

/// Runs `work` on `store` in a process that dies at `kill`.
pub(crate) fn run_until(
    store: &Arc<InMemory>,
    kill: Kill,
    work: impl AsyncFnOnce(Arc<dyn ObjectStore>) -> Result<(), KrishivError>,
) -> Ended {
    let fuse = Fuse::new(kill);
    let crashing = Arc::new(Crashing {
        inner: Arc::clone(store),
        fuse: Arc::clone(&fuse),
    });
    let finished = process(async {
        let mut work = Box::pin(work(crashing));
        let counted = poll_fn(|cx| match work.as_mut().poll(cx) {
            Poll::Ready(done) => Poll::Ready(Some(done)),
            Poll::Pending if fuse.at_await() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        });
        // A store may retry failing requests without end, so the death is waited for on its own.
        tokio::select! {
            biased;
            () = fuse.died.notified() => None,
            done = counted => done,
        }
    });
    let life = fuse.life.lock().unwrap();
    match finished {
        Some(Err(e)) if !life.dead => panic!("{kill:?}: a live process failed: {e}"),
        _ => Ended {
            // A death in a background task can come after the last await of the work.
            killed: life.dead,
            awaits: life.awaits,
            requests: life.requests,
        },
    }
}
