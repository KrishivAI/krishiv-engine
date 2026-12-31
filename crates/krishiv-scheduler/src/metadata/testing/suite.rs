// SPDX-License-Identifier: Apache-2.0
//! [`check_store`]: leaders that come, go and never learn the fate of their
//! calls, over any [`MetaStore`], with an observer that knows everything.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

use super::{Defect, Events, Faulty, MemoryStore, Rng, StateReplica};
use crate::metadata::{
    Batch, BatchId, ClusterState, Index, Ledger, MemberId, MetaStore, StoreError, StoreResult, Term,
};

/// The store under test, with one handle per coordinator.
pub trait Cluster {
    /// The store.
    type Store: MetaStore;

    /// The handle of a coordinator.
    fn store(&self, member: usize) -> &Self::Store;

    /// Stops a coordinator's store and starts it again from what it saved.
    fn restart(&mut self, member: usize) -> impl Future<Output = StoreResult<()>>;

    /// The state in a snapshot, `None` if it cannot be read.
    fn state(&self, snapshot: &[u8]) -> Option<ClusterState>;
}

/// What a leader does after an append without an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Driver {
    /// What [`MetaStore`] demands: it sends the same batch again.
    Resends,
    /// A mistake: it takes the append as failed and tells its clients so.
    GivesUp,
}

/// A rule that was broken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Violation {
    /// A confirmed batch is not in the log, or not where it was.
    Lost(Index),
    /// A batch is in the log twice.
    Twice(Index),
    /// Nobody sent this batch.
    Invented(Index),
    /// A batch of an older term came after a newer leader had begun.
    OldTerm(Index),
    /// Two campaigns gave one term, or an old leader was confirmed.
    TwoLeaders(Term),
    /// A leader told its clients that a batch failed, and it is in the log.
    FalseFailure(Index),
    /// Two copies of the state differ, though they hold the same batches.
    Diverged(Index),
    /// The store gave up.
    Failed(String),
}

struct Leader {
    term: Term,
    next: Index,
    ledger: Ledger,
}

/// Knows every batch that was sent and every batch in the log.
#[derive(Default)]
struct Observer {
    sent: BTreeMap<BatchId, (Term, Batch)>,
    confirmed: BTreeMap<Index, BatchId>,
    given_up: BTreeSet<BatchId>,
    log: BTreeMap<Index, BatchId>,
    last: Index,
    /// The state after `last`.
    state: ClusterState,
    /// The newest term whose leader has begun.
    term: Term,
}

impl Observer {
    /// Reads what is new in the log.
    async fn look<C: Cluster>(&mut self, cluster: &C, store: &C::Store) -> Result<(), Violation> {
        let failed = |e: StoreError| Violation::Failed(e.to_string());
        loop {
            let new = match store.read(self.last + 1, 10_000).await {
                Ok(new) => new,
                // It looks after every step, so only indexes that the store
                // used for itself can be gone before it has seen them. The
                // snapshot then holds nothing that it does not know.
                Err(StoreError::Purged { .. }) => match store.snapshot().await.map_err(failed)? {
                    Some((last, bytes))
                        if last > self.last
                            && cluster.state(&bytes).as_ref() == Some(&self.state) =>
                    {
                        self.last = last;
                        continue;
                    }
                    _ => return Err(Violation::Lost(self.last + 1)),
                },
                Err(e) => return Err(failed(e)),
            };
            if new.is_empty() {
                break;
            }
            for (at, batch) in new {
                self.take(at, &batch)?;
            }
        }
        match self
            .confirmed
            .iter()
            .find(|(at, id)| self.log.get(at) != Some(id))
        {
            Some((at, _)) => Err(Violation::Lost(*at)),
            None => Ok(()),
        }
    }

    fn take(&mut self, at: Index, batch: &Batch) -> Result<(), Violation> {
        self.last = at;
        if batch.records.is_empty() {
            return Ok(());
        }
        let Some((term, sent)) = self.sent.get(&batch.id) else {
            return Err(Violation::Invented(at));
        };
        if sent != batch {
            return Err(Violation::Invented(at));
        }
        if self.log.values().any(|id| *id == batch.id) {
            return Err(Violation::Twice(at));
        }
        if *term < self.term {
            return Err(Violation::OldTerm(at));
        }
        if self.given_up.contains(&batch.id) {
            return Err(Violation::FalseFailure(at));
        }
        self.log.insert(at, batch.id);
        for record in &batch.records {
            self.state
                .apply(record)
                .map_err(|e| Violation::Failed(e.to_string()))?;
        }
        Ok(())
    }
}

/// Reads the whole state, as a new leader does. `Ok(None)` when a call got no
/// answer.
async fn load<C: Cluster>(
    cluster: &C,
    store: &impl MetaStore,
    rng: &mut Rng,
) -> Result<Option<(Index, ClusterState)>, Violation> {
    let failed = |e: StoreError| match e {
        StoreError::Unknown(_) => Ok(None),
        e => Err(Violation::Failed(e.to_string())),
    };
    let (mut last, mut state) = match store.snapshot().await {
        Ok(None) => (0, ClusterState::default()),
        Ok(Some((last, bytes))) => match cluster.state(&bytes) {
            Some(state) => (last, state),
            None => return Err(Violation::Diverged(last)),
        },
        Err(e) => return failed(e),
    };
    loop {
        let size = rng.below(2_000) as usize;
        let batches = match store.read(last + 1, size).await {
            Ok(batches) => batches,
            Err(e) => return failed(e),
        };
        if batches.is_empty() {
            return Ok(Some((last, state)));
        }
        for (at, batch) in batches {
            last = at;
            for record in &batch.records {
                state
                    .apply(record)
                    .map_err(|e| Violation::Failed(e.to_string()))?;
            }
        }
    }
}

struct Run<'a, C: Cluster> {
    cluster: &'a mut C,
    links: Vec<Faulty<C::Store>>,
    members: Vec<MemberId>,
    leaders: Vec<Option<Leader>>,
    observer: Observer,
    events: Events,
    rng: Rng,
    driver: Driver,
}

/// Runs `steps` random steps of three coordinators over a new cluster and
/// checks the log after each. The same seed gives the same run.
///
/// # Errors
/// The first rule that was broken.
pub async fn check_store<C>(
    cluster: &mut C,
    seed: u64,
    steps: u32,
    driver: Driver,
) -> Result<(), Violation>
where
    C: Cluster,
    C::Store: Clone,
{
    let mut rng = Rng::new(seed);
    let links = (0..3)
        .map(|m| Faulty::new(cluster.store(m).clone(), rng.number()))
        .collect();
    let mut run = Run {
        links,
        members: (1..=3)
            .map(|node_id| MemberId {
                node_id,
                process_start: 1,
            })
            .collect(),
        leaders: vec![None, None, None],
        observer: Observer::default(),
        events: Events::new(rng.number()),
        rng,
        driver,
        cluster,
    };
    for _ in 0..steps {
        run.step().await?;
    }
    run.finish().await
}

impl<C> Run<'_, C>
where
    C: Cluster,
    C::Store: Clone,
{
    async fn step(&mut self) -> Result<(), Violation> {
        let m = self.rng.below(3) as usize;
        match self.rng.below(100) {
            0..4 => self.restart(m).await?,
            4..14 => self.links[m].deliver_late().await,
            14..20 => self.snapshot(m).await?,
            20..26 => self.confirm(m).await?,
            26..32 => self.campaign(m).await?,
            _ if self.leaders[m].is_some() => self.append(m).await?,
            // A coordinator without a leadership mostly waits.
            _ if self.rng.chance(20) => self.campaign(m).await?,
            _ => {}
        }
        self.observer
            .look(&*self.cluster, self.links[m].inner())
            .await
    }

    async fn restart(&mut self, m: usize) -> Result<(), Violation> {
        self.leaders[m] = None;
        self.members[m].process_start += 1;
        self.cluster
            .restart(m)
            .await
            .map_err(|e| Violation::Failed(e.to_string()))?;
        self.links[m] = Faulty::new(self.cluster.store(m).clone(), self.rng.number());
        Ok(())
    }

    async fn campaign(&mut self, m: usize) -> Result<(), Violation> {
        self.leaders[m] = None;
        let won = match self.links[m].campaign(self.members[m]).await {
            Ok(won) => won,
            Err(StoreError::Unknown(_) | StoreError::Deposed) => return Ok(()),
            Err(e) => return Err(Violation::Failed(e.to_string())),
        };
        if won.term <= self.observer.term {
            return Err(Violation::TwoLeaders(won.term));
        }
        // What is in the log now was there before the new term.
        self.observer
            .look(&*self.cluster, self.links[m].inner())
            .await?;
        self.observer.term = won.term;
        let Some((last, state)) = load(self.cluster, &self.links[m], &mut self.rng).await? else {
            return Ok(());
        };
        if state != self.observer.state {
            return Err(Violation::Diverged(last));
        }
        let mut ledger = Ledger::new(state);
        for record in self.events.begin(ledger.ahead(), won.term, self.members[m]) {
            ledger
                .propose(record)
                .map_err(|e| Violation::Failed(e.to_string()))?;
        }
        self.leaders[m] = Some(Leader {
            term: won.term,
            next: won.next,
            ledger,
        });
        Ok(())
    }

    async fn append(&mut self, m: usize) -> Result<(), Violation> {
        let Some(leader) = self.leaders[m].as_mut() else {
            return Ok(());
        };
        for _ in 0..self.rng.below(4) {
            // Refused records are the ordinary races.
            let record = self.events.next(leader.ledger.ahead());
            let _race = leader.ledger.propose(record);
        }
        if leader.ledger.in_flight().is_none() {
            let id = BatchId(self.rng.bytes16());
            let Some(batch) = leader.ledger.next_batch(id) else {
                return Ok(());
            };
            self.observer.sent.insert(id, (leader.term, batch.clone()));
        }
        let Some(batch) = leader.ledger.in_flight().cloned() else {
            return Ok(());
        };
        match self.links[m].append(leader.term, leader.next, &batch).await {
            Ok(()) => {
                self.observer.confirmed.insert(leader.next, batch.id);
                leader.next += 1;
                leader
                    .ledger
                    .acknowledged()
                    .map_err(|e| Violation::Failed(e.to_string()))?;
                self.observer
                    .look(&*self.cluster, self.links[m].inner())
                    .await?;
                // A leader that was replaced can still learn that an early
                // batch was saved; its state is then an older one.
                if leader.term == self.observer.term
                    && *leader.ledger.saved() != self.observer.state
                {
                    return Err(Violation::Diverged(leader.next - 1));
                }
            }
            Err(StoreError::Unknown(_)) => {
                if self.driver == Driver::GivesUp {
                    self.observer.given_up.insert(batch.id);
                    self.leaders[m] = None;
                }
            }
            Err(StoreError::Deposed | StoreError::Conflict) => self.leaders[m] = None,
            Err(e) => return Err(Violation::Failed(e.to_string())),
        }
        Ok(())
    }

    async fn confirm(&mut self, m: usize) -> Result<(), Violation> {
        let Some(leader) = &self.leaders[m] else {
            return Ok(());
        };
        match self.links[m].confirm(leader.term).await {
            Ok(_) if leader.term < self.observer.term => Err(Violation::TwoLeaders(leader.term)),
            Ok(last) if last < self.observer.last => Err(Violation::Lost(self.observer.last)),
            Ok(_) | Err(StoreError::Unknown(_)) => Ok(()),
            Err(StoreError::Deposed) => {
                self.leaders[m] = None;
                Ok(())
            }
            Err(e) => Err(Violation::Failed(e.to_string())),
        }
    }

    async fn snapshot(&mut self, m: usize) -> Result<(), Violation> {
        // A batch without an answer has to be settled first.
        match &self.leaders[m] {
            Some(leader) if leader.ledger.in_flight().is_none() => {}
            _ => return Ok(()),
        }
        self.observer
            .look(&*self.cluster, self.links[m].inner())
            .await?;
        match self.links[m].make_snapshot().await {
            Ok(_) => self.check_snapshot(m).await,
            Err(StoreError::Unknown(_)) => Ok(()),
            Err(e) => Err(Violation::Failed(e.to_string())),
        }
    }

    async fn check_snapshot(&mut self, m: usize) -> Result<(), Violation> {
        let failed = |e: StoreError| Violation::Failed(e.to_string());
        let snapshot = self.links[m].inner().snapshot().await.map_err(failed)?;
        let Some((last, bytes)) = snapshot else {
            return Err(Violation::Lost(self.observer.last));
        };
        // Nothing was appended since the last look, so it holds everything.
        let state = self.cluster.state(&bytes);
        if state.as_ref() != Some(&self.observer.state) || last < self.observer.last {
            return Err(Violation::Diverged(last));
        }
        if self.links[m].inner().read(last + 1, 1).await.is_err() {
            return Err(Violation::Diverged(last));
        }
        Ok(())
    }

    /// Ends the faults and lets everything late arrive. Then a new leader
    /// has to find every confirmed batch.
    async fn finish(&mut self) -> Result<(), Violation> {
        for m in 0..3 {
            self.restart(m).await?;
            self.links[m].heal();
        }
        self.campaign(0).await?;
        for _ in 0..3 {
            self.append(0).await?;
        }
        self.observer
            .look(&*self.cluster, self.links[0].inner())
            .await?;
        if self.leaders[0].is_none() {
            return Err(Violation::Failed("no leader without faults".to_owned()));
        }
        Ok(())
    }
}

/// [`MemoryStore`] as a [`Cluster`].
#[derive(Debug)]
pub struct MemoryCluster {
    store: MemoryStore<StateReplica>,
    replica: StateReplica,
}

impl MemoryCluster {
    /// An empty one.
    #[must_use]
    pub fn new(gaps: bool, defect: Option<Defect>) -> Self {
        let replica = StateReplica::default();
        Self {
            store: MemoryStore::new(replica.clone(), gaps, defect),
            replica,
        }
    }
}

impl Cluster for MemoryCluster {
    type Store = MemoryStore<StateReplica>;

    fn store(&self, _member: usize) -> &Self::Store {
        &self.store
    }

    async fn restart(&mut self, _member: usize) -> StoreResult<()> {
        self.store.restart(self.replica.empty())
    }

    fn state(&self, snapshot: &[u8]) -> Option<ClusterState> {
        self.replica.read(snapshot)
    }
}
