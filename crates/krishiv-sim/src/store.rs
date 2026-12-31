// SPDX-License-Identifier: Apache-2.0
//! Object-store faults (P5-T024): [`FlakyStore`] wraps a store and fails
//! chosen requests with the transient error the I/O scheduler retries,
//! before the request took effect or after (the store did it, the reply was
//! lost: what a retried conditional put must survive). Which requests fail
//! follows from the rules, the seed and the order of the requests, so a
//! simulated run reproduces.

use std::fmt;
use std::future::ready;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use futures::stream::{self, BoxStream, StreamExt};
use krishiv_io::io::fault::TransientError;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use serde::{Deserialize, Serialize};

/// A kind of request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    /// A whole-object put, conditional or not.
    Put,
    /// A get or head, ranged or not.
    Get,
    /// A listing.
    List,
    /// The delete of one object.
    Delete,
    /// A copy or a rename's copy.
    Copy,
    /// The start of a multipart upload.
    Start,
    /// One part of a multipart upload.
    Part,
    /// The completion of a multipart upload.
    Complete,
}

/// Which requests of a kind fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Pick {
    /// Those whose number (from 0, per kind) is in the range.
    Nth(u64, u64),
    /// Each with this chance in a thousand.
    PerMille(u16),
}

/// Whether the store did what it was asked before the request failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Moment {
    /// It did not.
    Before,
    /// It did, and the reply was lost. A get's or a listing's reply starts
    /// and breaks off.
    After,
}

/// Fails some requests of one kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rule {
    /// The kind of request.
    pub op: Op,
    /// Which of them.
    pub pick: Pick,
    /// When they fail.
    pub moment: Moment,
}

/// The numbers the choices come from (SplitMix64) and what they led to.
#[derive(Debug)]
struct State {
    rng: u64,
    /// Requests so far, per kind.
    counts: Vec<(Op, u64)>,
    log: Vec<String>,
}

#[derive(Debug)]
struct Faults {
    rules: Vec<Rule>,
    /// The rules apply.
    on: AtomicBool,
    state: Mutex<State>,
}

impl Faults {
    /// Counts a request and says when it fails, if it does: by the first
    /// rule that picks it.
    fn roll(&self, op: Op, path: &str) -> Option<Moment> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let number = match state.counts.iter_mut().find(|(o, _)| *o == op) {
            Some((_, count)) => {
                *count += 1;
                *count - 1
            }
            None => {
                state.counts.push((op, 1));
                0
            }
        };
        let mut hit = None;
        let on = self.on.load(Ordering::Relaxed);
        for rule in self.rules.iter().filter(|r| r.op == op) {
            let picked = match rule.pick {
                Pick::Nth(from, to) => (from..to).contains(&number),
                // Drawn even after a hit: a rule's draws do not depend on
                // the rules before it.
                Pick::PerMille(chance) => next(&mut state.rng) % 1000 < u64::from(chance),
            };
            if picked && hit.is_none() && on {
                hit = Some(rule.moment);
            }
        }
        if let Some(moment) = hit {
            state
                .log
                .push(format!("{op:?} {number} {path}: {moment:?}"));
        }
        hit
    }
}

fn next(rng: &mut u64) -> u64 {
    *rng = rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *rng;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn error() -> object_store::Error {
    object_store::Error::Generic {
        store: "simulated",
        source: Box::new(TransientError { retry_after: None }),
    }
}

/// `request`, failed as `moment` says: not made, or made and its reply
/// lost. The store's own error wins over a lost reply.
async fn faulty<T>(moment: Option<Moment>, request: impl Future<Output = Result<T>>) -> Result<T> {
    match moment {
        None => request.await,
        Some(Moment::Before) => Err(error()),
        Some(Moment::After) => request.await.and(Err(error())),
    }
}

/// A store some of whose requests fail. Clones share the rules' state.
#[derive(Debug, Clone)]
pub struct FlakyStore {
    inner: Arc<dyn ObjectStore>,
    faults: Arc<Faults>,
}

impl FlakyStore {
    /// `inner`, failing requests by `rules`; `seed` decides
    /// [`Pick::PerMille`].
    #[must_use]
    pub fn new(inner: Arc<dyn ObjectStore>, seed: u64, rules: Vec<Rule>) -> Self {
        let state = Mutex::new(State {
            rng: seed,
            counts: Vec::new(),
            log: Vec::new(),
        });
        Self {
            inner,
            faults: Arc::new(Faults {
                rules,
                on: AtomicBool::new(true),
                state,
            }),
        }
    }

    /// Switches the rules off or on again (they start on). Requests are
    /// counted all the time.
    pub fn switch(&self, on: bool) {
        self.faults.on.store(on, Ordering::Relaxed);
    }

    /// How many requests of the kind `op` there were so far.
    #[must_use]
    pub fn requests(&self, op: Op) -> u64 {
        let state = self.faults.state.lock();
        let state = state.unwrap_or_else(PoisonError::into_inner);
        let count = state.counts.iter().find(|(o, _)| *o == op);
        count.map_or(0, |(_, n)| *n)
    }

    /// The faults so far, a line each (`Put 3 a/b: After`).
    #[must_use]
    pub fn log(&self) -> Vec<String> {
        let state = self.faults.state.lock();
        state.unwrap_or_else(PoisonError::into_inner).log.clone()
    }
}

impl fmt::Display for FlakyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FlakyStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for FlakyStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let moment = self.faults.roll(Op::Put, location.as_ref());
        faulty(moment, self.inner.put_opts(location, payload, opts)).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let moment = self.faults.roll(Op::Start, location.as_ref());
        let inner = faulty(moment, self.inner.put_multipart_opts(location, opts)).await?;
        Ok(Box::new(FlakyUpload {
            inner,
            broken: false,
            faults: Arc::clone(&self.faults),
            path: location.to_string(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let moment = self.faults.roll(Op::Get, location.as_ref());
        // A head has no body to break off: its reply is lost whole.
        if moment != Some(Moment::After) || options.head {
            return faulty(moment, self.inner.get_opts(location, options)).await;
        }
        let mut result = self.inner.get_opts(location, options).await?;
        let Range { start, end } = result.range;
        let half = usize::try_from((end - start) / 2).unwrap_or(usize::MAX);
        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let extensions = std::mem::take(&mut result.extensions);
        let bytes = result.bytes().await?;
        let half = bytes.slice(..half.min(bytes.len()));
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::iter([Ok(half), Err(error())]).boxed()),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let this = self.clone();
        locations
            .then(move |location| {
                let this = this.clone();
                async move {
                    let location = location?;
                    let moment = this.faults.roll(Op::Delete, location.as_ref());
                    let one = stream::iter([Ok(location.clone())]).boxed();
                    let mut deleted = this.inner.delete_stream(one);
                    let request = async { deleted.next().await.unwrap_or(Ok(location)) };
                    faulty(moment, request).await
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let path = prefix.map_or("", |p| p.as_ref());
        match self.faults.roll(Op::List, path) {
            None => self.inner.list(prefix),
            Some(Moment::Before) => stream::iter([Err(error())]).boxed(),
            Some(Moment::After) => self
                .inner
                .list(prefix)
                .take(1)
                .chain(stream::iter([Err(error())]))
                .boxed(),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let moment = self
            .faults
            .roll(Op::List, prefix.map_or("", |p| p.as_ref()));
        faulty(moment, self.inner.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let moment = self.faults.roll(Op::Copy, from.as_ref());
        faulty(moment, self.inner.copy_opts(from, to, options)).await
    }
}

/// A multipart upload some of whose requests fail; its abort does not.
///
/// As with `object_store`'s cloud clients, a failed part keeps its place:
/// the same bytes sent again are another part, and the upload can no longer
/// complete.
#[derive(Debug)]
struct FlakyUpload {
    inner: Box<dyn MultipartUpload>,
    /// A part failed.
    broken: bool,
    faults: Arc<Faults>,
    path: String,
}

#[async_trait]
impl MultipartUpload for FlakyUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let moment = self.faults.roll(Op::Part, &self.path);
        self.broken |= moment.is_some();
        // A store may take the part at this call, before the future runs.
        if moment == Some(Moment::Before) {
            return Box::pin(ready(Err(error())));
        }
        Box::pin(faulty(moment, self.inner.put_part(data)))
    }

    async fn complete(&mut self) -> Result<PutResult> {
        if self.broken {
            return Err(object_store::Error::Generic {
                store: "simulated",
                source: "missing part".into(),
            });
        }
        let moment = self.faults.roll(Op::Complete, &self.path);
        faulty(moment, self.inner.complete()).await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use futures::executor::block_on;
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutMode};

    use super::*;

    fn flaky(op: Op, pick: Pick, moment: Moment) -> (Arc<InMemory>, FlakyStore) {
        let inner = Arc::new(InMemory::new());
        let store = Arc::clone(&inner) as Arc<dyn ObjectStore>;
        (
            inner,
            FlakyStore::new(store, 1, vec![Rule { op, pick, moment }]),
        )
    }

    /// The first request of `op` fails.
    fn first(op: Op, moment: Moment) -> (Arc<InMemory>, FlakyStore) {
        flaky(op, Pick::Nth(0, 1), moment)
    }

    fn transient<T: fmt::Debug>(result: Result<T>) {
        let object_store::Error::Generic { source, .. } = result.unwrap_err() else {
            panic!("another error");
        };
        assert!(source.is::<TransientError>());
    }

    const MOMENTS: [Moment; 2] = [Moment::Before, Moment::After];

    #[test]
    fn a_put_whose_reply_is_lost_took_effect() {
        let path = Path::from("a");
        for moment in MOMENTS {
            let (inner, store) = first(Op::Put, moment);
            block_on(async {
                let create = || store.put_opts(&path, "x".into(), PutMode::Create.into());
                transient(create().await);
                assert_eq!(inner.head(&path).await.is_ok(), moment == Moment::After);
                // The blind retry of a conditional put meets its own object.
                assert_eq!(create().await.is_err(), moment == Moment::After);
            });
            assert_eq!(store.log(), [format!("Put 0 a: {moment:?}")]);
        }
    }

    #[test]
    fn a_get_fails_whole_or_breaks_off() {
        let path = Path::from("a");
        for moment in MOMENTS {
            let (inner, store) = first(Op::Get, moment);
            block_on(async {
                inner.put(&path, "abcdef".into()).await.unwrap();
                match (moment, store.get(&path).await) {
                    (Moment::Before, got) => transient(got),
                    (Moment::After, got) => {
                        let mut body = got.unwrap().into_stream();
                        assert_eq!(body.next().await.unwrap().unwrap(), "abc");
                        transient(body.next().await.unwrap());
                    }
                }
                let again = store.get(&path).await.unwrap().bytes().await.unwrap();
                assert_eq!(again, "abcdef");
            });
        }
        let (inner, store) = first(Op::Get, Moment::After);
        block_on(async {
            inner.put(&path, "abcdef".into()).await.unwrap();
            transient(store.head(&path).await);
            assert_eq!(store.head(&path).await.unwrap().size, 6);
        });
    }

    #[test]
    fn listings_deletes_and_copies_fail_before_or_after() {
        let (a, b, c) = (Path::from("a"), Path::from("b"), Path::from("c"));
        for moment in MOMENTS {
            let after = moment == Moment::After;
            block_on(async {
                let (inner, store) = first(Op::List, moment);
                inner.put(&a, "x".into()).await.unwrap();
                inner.put(&b, "x".into()).await.unwrap();
                let got: Vec<_> = store.list(None).collect().await;
                assert_eq!(got.len(), 1 + usize::from(after));
                transient(got.into_iter().next_back().unwrap());
                assert_eq!(
                    store
                        .list(None)
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap()
                        .len(),
                    2
                );

                let (inner, store) = first(Op::Delete, moment);
                inner.put(&a, "x".into()).await.unwrap();
                transient(store.delete(&a).await);
                assert_eq!(inner.head(&a).await.is_err(), after);

                let (inner, store) = first(Op::Copy, moment);
                inner.put(&a, "x".into()).await.unwrap();
                transient(store.copy(&a, &c).await);
                assert_eq!(inner.head(&c).await.is_ok(), after);
            });
        }
    }

    #[test]
    fn multipart_uploads_fail_at_a_part_or_at_the_end() {
        let path = Path::from("a");
        for moment in MOMENTS {
            block_on(async {
                let (inner, store) = first(Op::Part, moment);
                let mut upload = store.put_multipart(&path).await.unwrap();
                transient(upload.put_part("x".into()).await);
                // Sent again, it does not fill the failed part's place.
                upload.put_part("x".into()).await.unwrap();
                let error = upload.complete().await.unwrap_err();
                assert!(error.to_string().contains("missing part"), "{error}");
                assert!(inner.head(&path).await.is_err());
                upload.abort().await.unwrap();

                let (inner, store) = first(Op::Complete, moment);
                let mut upload = store.put_multipart(&path).await.unwrap();
                upload.put_part("x".into()).await.unwrap();
                transient(upload.complete().await);
                assert_eq!(inner.head(&path).await.is_ok(), moment == Moment::After);

                let (_, store) = first(Op::Start, moment);
                transient(store.put_multipart(&path).await);
            });
        }
    }

    #[test]
    fn chances_follow_the_seed() {
        let run = |seed| {
            let rule = Rule {
                op: Op::Get,
                pick: Pick::PerMille(100),
                moment: Moment::Before,
            };
            let store = FlakyStore::new(Arc::new(InMemory::new()), seed, vec![rule]);
            block_on(async {
                for _ in 0..1000 {
                    store.head(&Path::from("a")).await.unwrap_err();
                }
            });
            store.log()
        };
        let log = run(7);
        assert!((60..140).contains(&log.len()), "{}", log.len());
        assert_eq!(log, run(7));
        assert_ne!(log, run(8));
    }
}
