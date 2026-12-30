// SPDX-License-Identifier: Apache-2.0
//! The metadata store over gRPC: the `store` mode serves a [`FileStore`], and
//! [`StoreClient`] is the [`MetaStore`] of a coordinator. A refusal travels in
//! the reply; every failed or late call is `Unknown`, because the store may
//! have carried it out.

use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::BoxFuture;
use serde_json::json;
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

use crate::events::emit;
use crate::flight::{Peers, RowSender, RowSource, RowTicket, serve};
use crate::messages::{Envelope, Kind, Node, call};
use crate::store::{
    Batch, FileStore, Index, Leadership, LogPart, MetaStore, Snapshot, StoreError, StoreResult,
    Term,
};
use crate::{Result, internal};

/// The limit of a call that a lease depends on; two of them fit in
/// [`crate::store::STEP_DOWN`].
const LEASE_CALL: Duration = Duration::from_millis(900);
/// The limit of a call that carries records.
const LOG_CALL: Duration = Duration::from_secs(5);

/// One call of the store. The term it is made for is the envelope's.
#[derive(Clone, PartialEq, prost::Message)]
pub struct StoreCall {
    /// What to do.
    #[prost(oneof = "Ask", tags = "1, 2, 3, 4, 5, 6")]
    pub ask: Option<Ask>,
}

/// The methods of [`MetaStore`].
#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Ask {
    /// [`MetaStore::campaign`] for this node.
    #[prost(string, tag = "1")]
    Campaign(String),
    /// [`MetaStore::renew`].
    #[prost(message, tag = "2")]
    Renew(()),
    /// [`MetaStore::leader`].
    #[prost(message, tag = "3")]
    Leader(()),
    /// [`MetaStore::append`].
    #[prost(message, tag = "4")]
    Append(Entry),
    /// [`MetaStore::read`] from this index.
    #[prost(uint64, tag = "5")]
    Read(Index),
    /// [`MetaStore::snapshot`].
    #[prost(message, tag = "6")]
    Snapshot(Snapshot),
}

/// A batch and its place in the log.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Entry {
    /// The index.
    #[prost(uint64, tag = "1")]
    pub at: Index,
    /// The batch.
    #[prost(message, required, tag = "2")]
    pub batch: Batch,
}

/// The answer to a [`StoreCall`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct StoreReply {
    /// The result.
    #[prost(oneof = "Answer", tags = "1, 2, 3, 4, 5, 6, 7")]
    pub answer: Option<Answer>,
}

/// The results of [`MetaStore`]'s methods.
#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Answer {
    /// Carried out; nothing to return.
    #[prost(message, tag = "1")]
    Done(()),
    /// The campaign was won.
    #[prost(message, tag = "2")]
    Won(Won),
    /// Who leads.
    #[prost(message, tag = "3")]
    Leader(LeaderIs),
    /// The part of the log asked for.
    #[prost(message, tag = "4")]
    Log(Entries),
    /// Refused.
    #[prost(enumeration = "Refusal", tag = "5")]
    Refused(i32),
    /// [`StoreError::Unknown`], with the reason.
    #[prost(string, tag = "6")]
    Unknown(String),
    /// Nobody's lease is valid.
    #[prost(message, tag = "7")]
    NoLeader(()),
}

/// [`Leadership`] on the wire.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct Won {
    /// The new term.
    #[prost(uint64, tag = "1")]
    pub term: Term,
    /// The index of the next append.
    #[prost(uint64, tag = "2")]
    pub next: Index,
}

/// The holder of the lease.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct LeaderIs {
    /// Its name.
    #[prost(string, tag = "1")]
    pub node: String,
    /// Its term.
    #[prost(uint64, tag = "2")]
    pub term: Term,
}

/// [`LogPart`] on the wire.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Entries {
    /// The snapshot, when it covers the first index asked for.
    #[prost(message, optional, tag = "1")]
    pub snapshot: Option<Snapshot>,
    /// The entries after it.
    #[prost(message, repeated, tag = "2")]
    pub entries: Vec<Entry>,
}

/// The refusals of [`StoreError`]; 0 is none, so that an unset field is not
/// read as one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum Refusal {
    /// Not a refusal.
    None = 0,
    /// [`StoreError::Deposed`].
    Deposed = 1,
    /// [`StoreError::Conflict`].
    Conflict = 2,
    /// [`StoreError::Held`].
    Held = 3,
}

fn refused(error: StoreError) -> Answer {
    let refusal = match error {
        StoreError::Deposed => Refusal::Deposed,
        StoreError::Conflict => Refusal::Conflict,
        StoreError::Held => Refusal::Held,
        StoreError::Unknown(why) => return Answer::Unknown(why),
    };
    Answer::Refused(refusal.into())
}

fn carry_out(store: &mut FileStore, term: Term, ask: Ask, now: Instant) -> StoreResult<Answer> {
    Ok(match ask {
        Ask::Campaign(node) => {
            let Leadership { term, next } = store.campaign(&node, now)?;
            Answer::Won(Won { term, next })
        }
        Ask::Renew(()) => {
            store.renew(term, now)?;
            Answer::Done(())
        }
        Ask::Leader(()) => match store.leader(now)? {
            Some((node, term)) => Answer::Leader(LeaderIs { node, term }),
            None => Answer::NoLeader(()),
        },
        Ask::Append(Entry { at, batch }) => {
            store.append(term, at, batch)?;
            Answer::Done(())
        }
        Ask::Read(from) => {
            let (snapshot, entries) = store.read(from)?;
            let entries = entries
                .into_iter()
                .map(|(at, batch)| Entry { at, batch })
                .collect();
            Answer::Log(Entries { snapshot, entries })
        }
        Ask::Snapshot(Snapshot { upto, state }) => {
            store.snapshot(term, upto, state)?;
            Answer::Done(())
        }
    })
}

/// What the store process is started with.
#[derive(Debug, Clone, clap::Args)]
pub struct StoreArgs {
    /// The file of the log; made when it does not exist.
    #[arg(long)]
    pub file: PathBuf,
    /// Where to serve; port 0 takes a free one.
    #[arg(long, default_value = "127.0.0.1:0")]
    pub listen: SocketAddr,
}

/// Runs the store until `stop` resolves.
///
/// # Errors
/// The file or the address cannot be used.
pub async fn run(args: StoreArgs, stop: impl Future<Output = ()>) -> Result<()> {
    let path = args.file.display().to_string();
    let store = tokio::task::spawn_blocking(move || FileStore::open(&args.file, Instant::now()))
        .await
        .map_err(|e| internal(format!("opening the store: {e}")))?
        .map_err(|e| internal(format!("the store file {path}: {e}")))?;
    let listener = TcpListener::bind(args.listen)
        .await
        .map_err(|e| internal(format!("listening on {}: {e}", args.listen)))?;
    let address = listener
        .local_addr()
        .map_err(|e| internal(format!("the listening address: {e}")))?
        .to_string();
    emit("listening", json!({ "addr": address, "mode": "store" }));
    let service = Service(Arc::new(Mutex::new(store)));
    serve(
        listener,
        service,
        Arc::new(NoRows),
        krishiv_shuffle::stream_flight::StreamInputs::new(),
        stop,
    )
    .await
}

struct Service(Arc<Mutex<FileStore>>);

#[tonic::async_trait]
impl Node for Service {
    async fn call(
        &self,
        request: Request<Envelope>,
    ) -> std::result::Result<Response<Envelope>, Status> {
        let envelope = request.into_inner();
        // The term is not checked here: an old one is answered by `Deposed`.
        envelope.check(0)?;
        if envelope.kind() != Kind::Store {
            return Err(Status::unimplemented("this process is the metadata store"));
        }
        let (term, version) = (envelope.term, envelope.protocol);
        let ask = envelope
            .open::<StoreCall>()?
            .ask
            .ok_or_else(|| Status::invalid_argument("a store call that asks nothing"))?;
        let store = Arc::clone(&self.0);
        // A task of its own, so a caller that gives up does not stop a write half-way.
        let answer = tokio::task::spawn_blocking(move || {
            let mut store = store.lock().unwrap_or_else(PoisonError::into_inner);
            // The time is taken under the lock: a wait for it must not shorten a lease.
            carry_out(&mut store, term, ask, Instant::now()).unwrap_or_else(refused)
        })
        .await
        .map_err(|e| Status::internal(format!("the store call: {e}")))?;
        let reply = StoreReply {
            answer: Some(answer),
        };
        Ok(Response::new(
            Envelope::new(Kind::Store, term, &reply).answering(version),
        ))
    }
}

/// The store has no rows to give.
struct NoRows;

impl RowSource for NoRows {
    fn get(&self, _ticket: RowTicket, tx: RowSender) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            // A reader that has gone needs no answer.
            let _ = tx
                .send(Err(Status::unimplemented("the store has no rows")))
                .await;
        })
    }
}

/// The store behind an address.
#[derive(Debug, Clone)]
pub struct StoreClient {
    channel: Channel,
}

impl StoreClient {
    /// The store at `address` (`host:port`); it is connected to on the first call.
    ///
    /// # Errors
    /// `address` is not one.
    pub fn new(peers: &Peers, address: &str) -> Result<Self> {
        Ok(Self {
            channel: peers.channel(address)?,
        })
    }

    async fn ask(&self, term: Term, ask: Ask, limit: Duration) -> StoreResult<Answer> {
        let body = StoreCall { ask: Some(ask) };
        let sent = call(
            self.channel.clone(),
            Envelope::new(Kind::Store, term, &body),
        );
        let reply = tokio::time::timeout(limit, sent)
            .await
            .map_err(|_| StoreError::Unknown(format!("no answer within {limit:?}")))?
            .and_then(|reply| reply.open::<StoreReply>())
            .map_err(|e| StoreError::Unknown(e.to_string()))?;
        match reply.answer {
            Some(Answer::Refused(refusal)) => Err(match Refusal::try_from(refusal) {
                Ok(Refusal::Deposed) => StoreError::Deposed,
                Ok(Refusal::Conflict) => StoreError::Conflict,
                Ok(Refusal::Held) => StoreError::Held,
                Ok(Refusal::None) | Err(_) => {
                    StoreError::Unknown(format!("refusal {refusal} is not known"))
                }
            }),
            Some(Answer::Unknown(why)) => Err(StoreError::Unknown(why)),
            Some(answer) => Ok(answer),
            None => Err(StoreError::Unknown("an empty answer".to_owned())),
        }
    }

    async fn done(&self, term: Term, ask: Ask, limit: Duration) -> StoreResult<()> {
        match self.ask(term, ask, limit).await? {
            Answer::Done(()) => Ok(()),
            _ => Err(misfit()),
        }
    }
}

fn misfit() -> StoreError {
    StoreError::Unknown("the answer does not fit the call".to_owned())
}

impl MetaStore for StoreClient {
    async fn campaign(&self, node: &str) -> StoreResult<Leadership> {
        let ask = Ask::Campaign(node.to_owned());
        match self.ask(0, ask, LEASE_CALL).await? {
            Answer::Won(Won { term, next }) => Ok(Leadership { term, next }),
            _ => Err(misfit()),
        }
    }

    async fn renew(&self, term: Term) -> StoreResult<()> {
        self.done(term, Ask::Renew(()), LEASE_CALL).await
    }

    async fn leader(&self) -> StoreResult<Option<(String, Term)>> {
        match self.ask(0, Ask::Leader(()), LEASE_CALL).await? {
            Answer::Leader(LeaderIs { node, term }) => Ok(Some((node, term))),
            Answer::NoLeader(()) => Ok(None),
            _ => Err(misfit()),
        }
    }

    async fn append(&self, term: Term, at: Index, batch: Batch) -> StoreResult<()> {
        let ask = Ask::Append(Entry { at, batch });
        self.done(term, ask, LOG_CALL).await
    }

    async fn read(&self, from: Index) -> StoreResult<LogPart> {
        match self.ask(0, Ask::Read(from), LOG_CALL).await? {
            Answer::Log(Entries { snapshot, entries }) => {
                let entries = entries.into_iter().map(|e| (e.at, e.batch)).collect();
                Ok((snapshot, entries))
            }
            _ => Err(misfit()),
        }
    }

    async fn snapshot(&self, term: Term, upto: Index, state: Bytes) -> StoreResult<()> {
        let ask = Ask::Snapshot(Snapshot { upto, state });
        self.done(term, ask, LOG_CALL).await
    }
}

#[cfg(test)]
mod tests {
    use tokio::runtime::Handle;
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;

    use super::*;

    /// A served store, and what stops it.
    async fn start(
        file: PathBuf,
        listen: SocketAddr,
    ) -> (SocketAddr, oneshot::Sender<()>, JoinHandle<()>) {
        let store = FileStore::open(&file, Instant::now()).unwrap();
        let listener = TcpListener::bind(listen).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let service = Service(Arc::new(Mutex::new(store)));
        let served = tokio::spawn(async move {
            let stopped = async { drop(stopped.await) };
            serve(
                listener,
                service,
                Arc::new(NoRows),
                krishiv_shuffle::stream_flight::StreamInputs::new(),
                stopped,
            )
            .await
            .unwrap();
        });
        (address, stop, served)
    }

    fn batch(id: &'static str) -> Batch {
        Batch {
            id: Bytes::from_static(id.as_bytes()),
            records: vec![Bytes::from_static(b"one"), Bytes::new()],
        }
    }

    #[tokio::test]
    async fn every_result_crosses_the_wire() {
        let dir = tempfile::tempdir().unwrap();
        let local = SocketAddr::from(([127, 0, 0, 1], 0));
        let (address, _stop, _served) = start(dir.path().join("log"), local).await;
        let peers = Peers::new(Handle::current());
        let store = StoreClient::new(&peers, &address.to_string()).unwrap();

        assert_eq!(store.leader().await, Ok(None));
        let first = store.campaign("a").await.unwrap();
        assert_eq!(first, Leadership { term: 1, next: 1 });
        assert_eq!(store.leader().await, Ok(Some(("a".to_owned(), 1))));
        assert_eq!(store.campaign("b").await, Err(StoreError::Held));
        assert_eq!(store.renew(1).await, Ok(()));
        assert_eq!(store.append(1, 1, batch("x")).await, Ok(()));
        assert_eq!(store.append(1, 1, batch("x")).await, Ok(()));
        assert_eq!(
            store.append(1, 1, batch("y")).await,
            Err(StoreError::Conflict)
        );
        assert_eq!(store.append(1, 2, batch("y")).await, Ok(()));
        let state = Bytes::from_static(b"state");
        assert_eq!(store.snapshot(1, 1, state.clone()).await, Ok(()));
        let snapshot = Snapshot { upto: 1, state };
        assert_eq!(
            store.read(1).await,
            Ok((Some(snapshot), vec![(2, batch("y"))]))
        );
        assert_eq!(store.read(2).await, Ok((None, vec![(2, batch("y"))])));

        let second = store.campaign("a").await.unwrap();
        assert_eq!(second, Leadership { term: 2, next: 3 });
        assert_eq!(
            store.append(1, 3, batch("z")).await,
            Err(StoreError::Deposed)
        );
        assert_eq!(store.renew(1).await, Err(StoreError::Deposed));
    }

    #[tokio::test]
    async fn a_client_outlives_a_restart_of_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("log");
        let local = SocketAddr::from(([127, 0, 0, 1], 0));
        let (address, stop, served) = start(file.clone(), local).await;
        let peers = Peers::new(Handle::current());
        let store = StoreClient::new(&peers, &address.to_string()).unwrap();
        store.campaign("a").await.unwrap();
        store.append(1, 1, batch("x")).await.unwrap();

        stop.send(()).unwrap();
        served.await.unwrap();
        let lost = store.append(1, 2, batch("y")).await;
        assert!(matches!(lost, Err(StoreError::Unknown(_))), "{lost:?}");

        let (_, _stop, _served) = start(file, address).await;
        assert_eq!(store.append(1, 2, batch("y")).await, Ok(()));
        let (_, entries) = store.read(1).await.unwrap();
        assert_eq!(entries, vec![(1, batch("x")), (2, batch("y"))]);
    }
}
