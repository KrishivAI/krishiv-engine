// SPDX-License-Identifier: Apache-2.0
//! `openraft` opens the log that this crate writes.
//!
//! This is the test that decides the format: 0.5 runs `openraft` on the log
//! of a 0.4 coordinator, and it must find a member that already belongs to a
//! cluster, elect it without `initialize`, and add two members to it. The
//! store here is the part of 0.5 that turns our entries into openraft's; it
//! holds them in memory.
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::io;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::{Stream, StreamExt as _};
use krishiv_metadata::entry::{Batch, Campaign, Entry, MemberId, Membership, Payload};
use krishiv_metadata::{Coordinator, LogView, NODE_ID, read};
use krishiv_plan_codec::task::{LOG_SUPPORTED, Record, decode_record, encode_record};
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{EntryResponder, IOFlushed, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{
    BasicNode, Config, EntryPayload, LogId, LogState, OptionalSend, Raft, RaftLogReader,
    RaftNetworkFactory, RaftNetworkV2, RaftSnapshotBuilder, SnapshotPolicy, StoredMembership, Vote,
};

/// What the log carries besides Raft's own entries: a campaign or a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Data(Payload);

impl fmt::Display for Data {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

openraft::declare_raft_types!(
    /// The types of 0.5's log.
    pub Types:
        D = Data,
        R = (),
        NodeId = u64,
        Node = BasicNode,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
);

type Node = Raft<Types, Machine>;

/// One of our entries as openraft's.
fn to_openraft(entry: &Entry) -> EntryOf<Types> {
    let payload = match &entry.payload {
        Payload::Blank => EntryPayload::Blank,
        Payload::Membership(Membership { configs, nodes }) => {
            let configs = configs
                .iter()
                .map(|ids| ids.iter().copied().collect::<BTreeSet<u64>>())
                .collect();
            let nodes: BTreeMap<u64, BasicNode> = nodes
                .iter()
                .map(|n| (n.id, BasicNode::new(&n.address)))
                .collect();
            EntryPayload::Membership(openraft::Membership::new(configs, nodes).unwrap())
        }
        other => EntryPayload::Normal(Data(other.clone())),
    };
    openraft::impls::Entry {
        log_id: LogId::new_term_index(entry.term, entry.index),
        payload,
    }
}

#[derive(Debug, Default)]
struct Log {
    vote: Option<VoteOf<Types>>,
    entries: BTreeMap<u64, EntryOf<Types>>,
}

/// The log of one member.
#[derive(Debug, Clone, Default)]
struct Store(Arc<Mutex<Log>>);

impl Store {
    /// What the files of a 0.4 coordinator say. The vote in them is always a
    /// committed vote for member 1, the reader refuses another.
    fn of(view: &LogView) -> Self {
        Self(Arc::new(Mutex::new(Log {
            vote: Some(Vote::new_committed(view.vote_term, NODE_ID)),
            entries: view
                .entries
                .iter()
                .map(|e| (e.index, to_openraft(e)))
                .collect(),
        })))
    }

    fn log(&self) -> MutexGuard<'_, Log> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn entries(&self) -> Vec<String> {
        self.log()
            .entries
            .values()
            .map(|e| format!("{e:?}"))
            .collect()
    }
}

impl RaftLogReader<Types> for Store {
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> io::Result<Vec<EntryOf<Types>>>
    where
        RB: RangeBounds<u64> + Clone + fmt::Debug + OptionalSend,
    {
        Ok(self
            .log()
            .entries
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<Types>>> {
        Ok(self.log().vote)
    }
}

impl RaftLogStorage<Types> for Store {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<Types>> {
        Ok(LogState {
            last_purged_log_id: None,
            last_log_id: self.log().entries.values().next_back().map(|e| e.log_id),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<Types>) -> io::Result<()> {
        self.log().vote = Some(*vote);
        Ok(())
    }

    // `read_committed` stays the default, `None`: the files of 0.4 do not
    // say what is committed. A log with one voter is committed to its end.

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Types>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<Types>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        self.log()
            .entries
            .extend(entries.into_iter().map(|e| (e.log_id.index, e)));
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<Types>>) -> io::Result<()> {
        let keep = last.map_or(0, |id| id.index + 1);
        self.log().entries.split_off(&keep);
        Ok(())
    }

    async fn purge(&mut self, _: LogIdOf<Types>) -> io::Result<()> {
        Err(io::Error::other("nothing is purged in this test"))
    }
}

/// What the records of the log say, read without the crate's own `State`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Facts {
    origin: Option<([u8; 16], u64)>,
    protocol: Option<u32>,
    leader: Option<(u64, MemberId)>,
    next_at: u64,
}

impl Facts {
    fn apply(&mut self, payload: &Payload) {
        match payload {
            Payload::Campaign(c) => self.next_at = c.next_at,
            Payload::Batch(b) => {
                assert_eq!(b.at, self.next_at, "a batch takes the next `at`");
                self.next_at = b.at + 1;
                for bytes in &b.records {
                    let stored = decode_record(bytes, LOG_SUPPORTED).unwrap();
                    assert_eq!(stored.term, b.term);
                    match stored.record {
                        Record::ClusterVersion { protocol } => self.protocol = Some(protocol),
                        Record::TermStart { member, .. } => self.leader = Some((b.term, member)),
                        Record::ClusterOrigin {
                            cluster_id,
                            incarnation,
                        } => self.origin = Some((cluster_id, incarnation)),
                        other => panic!("not a record of 0.4: {other:?}"),
                    }
                }
            }
            other => panic!("not application data: {other:?}"),
        }
    }
}

#[derive(Debug, Default)]
struct Applied {
    last: Option<LogIdOf<Types>>,
    membership: StoredMembershipOf<Types>,
    facts: Facts,
}

#[derive(Debug, Clone, Default)]
struct Machine(Arc<Mutex<Applied>>);

impl Machine {
    fn applied(&self) -> MutexGuard<'_, Applied> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn facts(&self) -> Facts {
        self.applied().facts.clone()
    }
}

/// 0.5 makes no snapshot of a log this short.
struct NoSnapshot;

fn no_snapshot() -> io::Error {
    io::Error::other("no snapshots in this test")
}

impl RaftSnapshotBuilder<Types> for NoSnapshot {
    type SnapshotData = ();

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, ()>> {
        Err(no_snapshot())
    }
}

impl RaftStateMachine<Types> for Machine {
    type SnapshotData = ();
    type SnapshotBuilder = NoSnapshot;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<Types>>, StoredMembershipOf<Types>)> {
        let applied = self.applied();
        Ok((applied.last, applied.membership.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            {
                let mut applied = self.applied();
                applied.last = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => {}
                    EntryPayload::Normal(Data(payload)) => applied.facts.apply(&payload),
                    EntryPayload::Membership(m) => {
                        applied.membership = StoredMembership::new(Some(entry.log_id), m);
                    }
                }
            }
            if let Some(responder) = responder {
                responder.send(());
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> NoSnapshot {
        NoSnapshot
    }

    async fn install_snapshot(&mut self, _: &SnapshotMetaOf<Types>, (): ()) -> io::Result<()> {
        Err(no_snapshot())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, ()>>> {
        Ok(None)
    }
}

/// The members of the test, reached by a call instead of a socket.
#[derive(Clone, Default)]
struct Network(Arc<Mutex<BTreeMap<u64, Node>>>);

impl Network {
    fn node(&self, id: u64) -> Result<Node, Unreachable<Types>> {
        let nodes = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        nodes
            .get(&id)
            .cloned()
            .ok_or_else(|| Unreachable::new(&io::Error::other(format!("no member {id}"))))
    }
}

struct Peer {
    network: Network,
    id: u64,
}

impl RaftNetworkFactory<Types> for Network {
    type Network = Peer;

    async fn new_client(&mut self, target: u64, _: &BasicNode) -> Peer {
        Peer {
            network: self.clone(),
            id: target,
        }
    }
}

impl RaftNetworkV2<Types> for Peer {
    type SnapshotData = ();

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Types>,
        _: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        let node = self.network.node(self.id)?;
        Ok(node
            .append_entries(rpc)
            .await
            .map_err(|e| Unreachable::new(&e))?)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Types>,
        _: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        let node = self.network.node(self.id)?;
        Ok(node.vote(rpc).await.map_err(|e| Unreachable::new(&e))?)
    }

    async fn full_snapshot(
        &mut self,
        _: VoteOf<Types>,
        _: SnapshotOf<Types, ()>,
        _: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        Err(StreamingError::Unreachable(
            Unreachable::new(&no_snapshot()),
        ))
    }
}

const WAIT: Option<Duration> = Some(Duration::from_secs(20));

async fn member(network: &Network, id: u64, store: Store, machine: Machine) -> Node {
    let config = Config {
        cluster_name: "krishiv".to_owned(),
        heartbeat_interval: 50,
        election_timeout_min: 200,
        election_timeout_max: 400,
        snapshot_policy: SnapshotPolicy::Never,
        ..Config::default()
    };
    // The default is on: a member whose vote is committed and its own takes
    // the lead again at once, in a higher term.
    assert_ne!(config.enable_leader_restore, Some(false));
    let config = Arc::new(config.validate().unwrap());
    let node = Raft::new(id, config, network.clone(), store, machine)
        .await
        .unwrap();
    let mut nodes = network.0.lock().unwrap_or_else(PoisonError::into_inner);
    nodes.insert(id, node.clone());
    node
}

/// Opens the log with openraft, as 0.5 will, and grows it to three members.
async fn opens(view: &LogView) {
    let before = view.last;
    let network = Network::default();
    let (store, machine) = (Store::of(view), Machine::default());
    let old = store.entries();
    let node = member(&network, NODE_ID, store.clone(), machine.clone()).await;
    assert!(
        node.is_initialized().await.unwrap(),
        "the log already belongs to a cluster; `initialize` is not called"
    );

    // It elects itself, in a term that 0.4 has not used.
    let metrics = node
        .wait(WAIT)
        .current_leader(NODE_ID, "it leads again")
        .await
        .unwrap();
    assert!(metrics.current_term > view.vote_term);
    // openraft writes a blank entry at the start of its term.
    node.wait(WAIT)
        .applied_index_at_least(Some(before.0 + 1), "the whole log is applied")
        .await
        .unwrap();

    // Our own reader and the one above agree on the cluster.
    let facts = machine.facts();
    assert_eq!(
        facts,
        Facts {
            origin: view.state.origin,
            protocol: view.state.protocol,
            leader: view.state.leader,
            next_at: view.state.next_at,
        }
    );
    assert!(facts.origin.is_some() && facts.protocol.is_some());

    // It appends: a campaign and a batch, as 0.5's leader does.
    let term = metrics.current_term;
    let leader = MemberId {
        node_id: NODE_ID,
        process_start: 7,
    };
    let start = Record::TermStart {
        member: leader,
        binary_version: "0.5.0".to_owned(),
    };
    for payload in [
        Payload::Campaign(Campaign {
            member: leader,
            term,
            next_at: facts.next_at,
        }),
        Payload::Batch(Batch {
            term,
            at: facts.next_at,
            id: [9; 16],
            records: vec![encode_record(&start, facts.protocol.unwrap(), term).unwrap()],
        }),
    ] {
        node.client_write(Data(payload)).await.unwrap();
    }
    let facts = Facts {
        leader: Some((term, leader)),
        next_at: facts.next_at + 1,
        ..facts
    };
    assert_eq!(machine.facts(), facts);

    // It adds two empty members, which get the log from its first entry.
    let mut others = Vec::new();
    for id in [2, 3] {
        let (store, machine) = (Store::default(), Machine::default());
        let raft = member(&network, id, store.clone(), machine.clone()).await;
        node.add_learner(id, BasicNode::new(format!("node-{id}")), true)
            .await
            .unwrap();
        others.push((raft, store, machine));
    }
    node.change_membership(BTreeSet::from([1, 2, 3]), false)
        .await
        .unwrap();
    let last = node
        .client_write(Data(Payload::Campaign(Campaign {
            member: leader,
            term,
            next_at: facts.next_at,
        })))
        .await
        .unwrap()
        .log_id
        .index;
    for (raft, other, machine) in &others {
        raft.wait(WAIT)
            .applied_index_at_least(Some(last), "a new member has the whole log")
            .await
            .unwrap();
        assert_eq!(machine.facts(), facts);
        assert_eq!(other.entries(), store.entries());
        assert_eq!(
            machine
                .applied()
                .membership
                .voter_ids()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([1, 2, 3])
        );
    }
    assert_eq!(
        store.entries().get(..old.len()),
        Some(old.as_slice()),
        "openraft changes no entry of 0.4"
    );

    for (raft, ..) in others {
        raft.shutdown().await.unwrap();
    }
    node.shutdown().await.unwrap();
}

fn after_starts(dir: &Path, starts: u64) -> LogView {
    for n in 1..=starts {
        let started = Coordinator::open(dir, "0.4.0").unwrap();
        assert_eq!(started.term(), n);
    }
    let view = read(dir).unwrap().unwrap();
    assert_eq!(view.vote_term, starts);
    view
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opens_the_log_of_one_start() {
    let dir = tempfile::tempdir().unwrap();
    opens(&after_starts(dir.path(), 1)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opens_the_log_of_fifty_starts() {
    let dir = tempfile::tempdir().unwrap();
    opens(&after_starts(dir.path(), 50)).await;
}

/// A start that stopped after its vote: the vote is one above the last entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opens_a_log_whose_vote_is_ahead() {
    let dir = tempfile::tempdir().unwrap();
    let mut view = after_starts(dir.path(), 3);
    view.vote_term += 1;
    opens(&view).await;
}

/// A start whose last write reached the disk only up to its campaign.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opens_a_log_with_a_term_of_only_a_campaign() {
    let dir = tempfile::tempdir().unwrap();
    let mut view = after_starts(dir.path(), 3);
    let batch = view.entries.pop().unwrap();
    assert!(matches!(batch.payload, Payload::Batch(_)));
    let campaign = view.entries.last().unwrap();
    assert!(matches!(campaign.payload, Payload::Campaign(_)));
    assert_eq!(campaign.term, 3);
    view.last = (campaign.index, campaign.term);
    // What the batch of term 3 had said is gone with it.
    let Some(Payload::Batch(before)) = view.entries.iter().rev().nth(1).map(|e| &e.payload) else {
        panic!("term 2 ends with a batch");
    };
    let leader =
        before
            .records
            .iter()
            .find_map(|r| match decode_record(r, LOG_SUPPORTED).unwrap().record {
                Record::TermStart { member, .. } => Some((before.term, member)),
                _ => None,
            });
    assert!(leader.is_some());
    view.state.leader = leader;
    view.state.next_at = before.at + 1;
    opens(&view).await;
}
