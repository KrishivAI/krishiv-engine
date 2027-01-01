// SPDX-License-Identifier: Apache-2.0
//! What the inbox tests share: a store with faults, a clock that skips its sleeps, a fake broker
//! and rows.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, pending};
use futures::stream::BoxStream;
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use krishiv_memory::{Clock, MemoryConfig, MemoryError, MemoryPool, Reservation, TreePool};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

use super::receive::{InboxLane, InboxLimits, Receiver};
use super::source::{Inbox, InboxSource};
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;
use crate::source::{ReadLimit, SplitEvent, StreamSource};

/// What the next PUTs do.
#[derive(Clone, Copy, Default, PartialEq)]
pub(super) enum Fault {
    #[default]
    None,
    /// The PUT lands, but its response is lost: once.
    LandThenError,
    /// Every PUT fails and nothing lands.
    Fail,
    /// The PUT never returns.
    Hang,
    /// After this many more PUTs, one never returns; it lands or not. A crash at that point.
    HangAfter { puts: u64, land: bool },
}

#[derive(Default)]
pub(super) struct FaultStore {
    pub(super) inner: InMemory,
    fault: Mutex<Fault>,
    pub(super) puts: AtomicU64,
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FaultStore")
    }
}

impl fmt::Debug for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FaultStore")
    }
}

impl FaultStore {
    pub(super) fn set(&self, fault: Fault) {
        *self.fault.lock().unwrap() = fault;
    }
}

fn lost() -> object_store::Error {
    object_store::Error::Generic {
        store: "FaultStore",
        source: "connection reset".into(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        let fault = *self.fault.lock().unwrap();
        match fault {
            Fault::None => self.inner.put_opts(location, payload, opts).await,
            Fault::LandThenError => {
                self.set(Fault::None);
                self.inner.put_opts(location, payload, opts).await?;
                Err(lost())
            }
            Fault::Fail => Err(lost()),
            Fault::Hang => futures::future::pending().await,
            Fault::HangAfter { puts: 0, land } => {
                if land {
                    self.inner.put_opts(location, payload, opts).await?;
                }
                futures::future::pending().await
            }
            Fault::HangAfter { puts, land } => {
                let puts = puts - 1;
                self.set(Fault::HangAfter { puts, land });
                self.inner.put_opts(location, payload, opts).await
            }
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A clock whose sleeps end after one yield and move it to their deadline.
#[derive(Debug)]
pub(super) struct SkipClock {
    start: Instant,
    slept: Arc<Mutex<Duration>>,
}

impl SkipClock {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            start: Instant::now(),
            slept: Arc::default(),
        })
    }

    pub(super) fn slept(&self) -> Duration {
        *self.slept.lock().unwrap()
    }
}

impl Clock for SkipClock {
    fn now(&self) -> Instant {
        self.start + self.slept()
    }

    fn sleep_until(&self, deadline: Instant) -> Result<BoxFuture<'static, ()>, MemoryError> {
        let slept = Arc::clone(&self.slept);
        let until = deadline.saturating_duration_since(self.start);
        Ok(Box::pin(async move {
            tokio::task::yield_now().await;
            let mut slept = slept.lock().unwrap();
            *slept = until.max(*slept);
        }))
    }
}

pub(super) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

pub(super) fn rows(ids: &[i64]) -> Vec<RecordBatch> {
    let ids = Arc::new(Int64Array::from(ids.to_vec()));
    vec![RecordBatch::try_new(schema(), vec![ids]).unwrap()]
}

pub(super) fn assert_data_loss(e: &KrishivError, problem: &str) {
    assert_eq!(e.error_class(), ErrorClass::KrishivStreamInboxDataLoss);
    assert!(e.to_string().contains(problem), "{e}");
}

pub(super) fn ids_of(batch: &RecordBatch) -> Vec<i64> {
    let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
    ids.unwrap().values().to_vec()
}

/// What the broker does at one call of `receive`.
#[derive(Debug, Clone)]
pub(super) enum Step {
    /// It gives these messages.
    Send(Vec<i64>),
    /// It has nothing until the caller gives up.
    Quiet,
}

/// A broker that keeps each message until it is confirmed, and closes the connection when it has
/// nothing left to do.
#[derive(Debug, Default)]
pub(super) struct Broker {
    pub(super) steps: VecDeque<Step>,
    /// Sent and not confirmed.
    pub(super) open: Vec<i64>,
    pub(super) confirmed: Vec<i64>,
    /// After this many more confirmations, one never returns; it counts or not.
    pub(super) hang: Option<(u64, bool)>,
}

impl Broker {
    pub(super) fn new(steps: impl IntoIterator<Item = Step>) -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self {
            steps: steps.into_iter().collect(),
            ..Self::default()
        }))
    }

    /// The client is gone: what it did not confirm is sent again, first.
    pub(super) fn reconnect(&mut self) {
        self.hang = None;
        let open = std::mem::take(&mut self.open);
        if !open.is_empty() {
            // It keeps the connection until the client had time to write them.
            self.steps.push_front(Step::Quiet);
            self.steps.push_front(Step::Send(open));
        }
    }
}

/// A connection to a [`Broker`].
pub(super) struct Client(pub(super) Arc<Mutex<Broker>>);

impl Receiver for Client {
    fn receive(&mut self) -> BoxFuture<'_, krishiv_exec::Result<RecordBatch>> {
        async move {
            let step = self.0.lock().unwrap().steps.pop_front();
            match step {
                Some(Step::Send(ids)) => {
                    self.0.lock().unwrap().open.extend(&ids);
                    Ok(rows(&ids).remove(0))
                }
                Some(Step::Quiet) => pending().await,
                None => Err(closed()),
            }
        }
        .boxed()
    }

    fn confirm(&mut self) -> BoxFuture<'_, krishiv_exec::Result<()>> {
        async move {
            let hang = {
                let mut broker = self.0.lock().unwrap();
                let hang = match &mut broker.hang {
                    Some((0, counts)) => Some(*counts),
                    Some((n, _)) => {
                        *n -= 1;
                        None
                    }
                    None => None,
                };
                if hang != Some(false) {
                    let open = std::mem::take(&mut broker.open);
                    broker.confirmed.extend(open);
                }
                hang.is_some()
            };
            if hang {
                pending::<()>().await;
            }
            Ok(())
        }
        .boxed()
    }
}

fn closed() -> KrishivError {
    let message = "the broker closed the connection".to_owned();
    InternalError { message }.into()
}

/// A reservation in a pool of `limit` bytes.
pub(super) fn memory(limit: usize) -> Reservation {
    let config = MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    };
    let pool: Arc<dyn MemoryPool> = TreePool::new(&config);
    let query = pool.child("q", None);
    let id = query.register("recv", None);
    Reservation::new(query, id)
}

pub(super) type Offsets = BTreeMap<SplitId, SourceOffset>;

/// One inbox over a store that outlives its runs.
pub(super) struct Rig {
    pub(super) store: Arc<FaultStore>,
    pub(super) clock: Arc<SkipClock>,
    pub(super) receivers: u32,
    pub(super) limits: InboxLimits,
    pub(super) generation: u32,
}

impl Rig {
    pub(super) fn new() -> Self {
        Self {
            store: Arc::default(),
            clock: SkipClock::new(),
            receivers: 1,
            limits: InboxLimits::default(),
            generation: 0,
        }
    }

    /// A new run from the manifest's offsets.
    pub(super) async fn open(
        &mut self,
        offsets: &Offsets,
    ) -> krishiv_exec::Result<(InboxSource, Vec<InboxLane>)> {
        self.generation += 1;
        let store = Arc::clone(&self.store) as Arc<dyn ObjectStore>;
        let inbox = Inbox {
            id: SourceId(0),
            schema: schema(),
            root: CheckpointRoot::new(store, Path::from("ckpt/q1")),
            generation: self.generation,
            writer: WriterId([u8::try_from(self.generation).unwrap(); 16]),
            receivers: self.receivers,
            limits: self.limits.clone(),
            clock: Arc::clone(&self.clock) as Arc<dyn Clock>,
            may_lose: false,
            may_duplicate: true,
        };
        inbox.open(offsets).await
    }

    /// The names of a lane's files, as numbers.
    pub(super) async fn files(&self, lane: u32) -> Vec<u64> {
        let dir = Path::from(format!("ckpt/q1/sources/0/inbox/{lane}"));
        let listed = self.store.inner.list_with_delimiter(Some(&dir)).await;
        let mut seqs: Vec<u64> = listed
            .unwrap()
            .objects
            .iter()
            .filter_map(|m| super::parse_segment_name(m.location.filename()?))
            .collect();
        seqs.sort_unstable();
        seqs
    }

    pub(super) fn path(lane: u32, seq: u64) -> Path {
        let paths = super::InboxPaths::new(SourceId(0));
        Path::from(format!("ckpt/q1/{}", paths.segment(lane, seq)))
    }
}

/// The offsets of the next record: new splits start at their first offset.
pub(super) async fn cut(
    source: &InboxSource,
    from: &Offsets,
    limit: &ReadLimit,
) -> krishiv_exec::Result<(Offsets, Offsets)> {
    let mut start = Offsets::new();
    for split in source.splits().await? {
        let offset = match from.get(&split) {
            Some(offset) => offset.clone(),
            None => source.initial_offset(split.clone(), true).await?,
        };
        start.insert(split, offset);
    }
    let end = source.latest_offset(&start, limit).await?;
    Ok((start, end))
}

/// The ids in `[start, end)`; it also checks the readers' positions.
pub(super) async fn read(
    source: &InboxSource,
    start: &Offsets,
    end: &Offsets,
) -> krishiv_exec::Result<Vec<i64>> {
    let mut ids = Vec::new();
    for (split, to) in end {
        let from = start[split].clone();
        let mut at = from.clone();
        for unit in source
            .read_units(split.clone(), from, Some(to.clone()))
            .await?
        {
            let mut reader = source.reader(unit).await?;
            while let SplitEvent::Data(batch) = reader.next().await? {
                ids.extend(ids_of(batch.data()));
            }
            at = reader.position();
        }
        assert_eq!(&at, to);
    }
    Ok(ids)
}
