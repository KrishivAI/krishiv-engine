// SPDX-License-Identifier: Apache-2.0
//! What a leader keeps in the metadata store, and the one writer that saves
//! it. The leader hands over the records of each step with a number and does
//! what depends on them only after [`write`] says that the number is saved.
//! Everything that waits while an append runs goes into the next one, so
//! there is one append per round and never one per task. The log is never cut
//! (no snapshots): PRE-5 measures queries, not months.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use bytes::Bytes;
use prost::Message;
use tokio::sync::mpsc;

use crate::commit::{Committed, Intent};
use crate::messages::Submit;
use crate::store::{Batch, Index, Leadership, MetaStore, StoreError, StoreResult};
use crate::{Result, internal, version};

/// The wait before an append or a read with an unknown outcome is sent again.
const RETRY: Duration = Duration::from_millis(100);
/// How many steps one append carries at most.
const MAX_STEPS: usize = 1024;

/// One record of the log.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Entry {
    /// The version it is written in (see [`version`]).
    #[prost(uint32, tag = "1")]
    pub version: u32,
    /// The record.
    #[prost(oneof = "Record", tags = "2, 3, 4, 5, 6, 7, 8, 9")]
    pub record: Option<Record>,
}

/// What an [`Entry`] says.
#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Record {
    /// A leader starts; always its first record.
    #[prost(message, tag = "2")]
    Leader(LeaderStart),
    /// A query was accepted; saved before its client hears so.
    #[prost(message, tag = "3")]
    Query(QueryRecord),
    /// A new leader runs a query on; saved before its first task.
    #[prost(message, tag = "4")]
    Takeover(Takeover),
    /// A map partition's output; saved before a reader is told of it.
    #[prost(message, tag = "5")]
    Output(OutputRecord),
    /// The query with this id sends its first row; saved before that row
    /// leaves the leader.
    #[prost(uint64, tag = "6")]
    Released(u64),
    /// The query with this id is over; saved before its outputs are dropped.
    #[prost(uint64, tag = "7")]
    Ended(u64),
    /// A write is about to be committed; saved before every attempt on another version of its target.
    #[prost(message, tag = "8")]
    Intent(Intent),
    /// A write is in its target; saved before its client hears so.
    #[prost(message, tag = "9")]
    Committed(Committed),
}

impl From<Record> for Entry {
    fn from(record: Record) -> Self {
        Self {
            version: version::active(),
            record: Some(record),
        }
    }
}

/// A leader and its term.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct LeaderStart {
    /// Its term.
    #[prost(uint64, tag = "1")]
    pub term: u64,
    /// Its name.
    #[prost(string, tag = "2")]
    pub node: String,
}

/// An accepted query: enough to prepare it again.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct QueryRecord {
    /// Its id.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// What the client sent.
    #[prost(message, optional, tag = "2")]
    pub submit: Option<Submit>,
    /// The client's trace.
    #[prost(string, tag = "3")]
    pub traceparent: String,
}

/// A query's next leader.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct Takeover {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// How many leaders the query had before this one.
    #[prost(uint32, tag = "2")]
    pub k: u32,
}

/// Where the output of one map partition is. A later record for the same
/// partition takes the place of an earlier one.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct OutputRecord {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The stage.
    #[prost(uint32, tag = "2")]
    pub stage: u32,
    /// The stage attempt that wrote it.
    #[prost(uint32, tag = "3")]
    pub stage_attempt: u32,
    /// The map partition.
    #[prost(uint32, tag = "4")]
    pub map: u32,
    /// The task attempt that committed it.
    #[prost(uint32, tag = "5")]
    pub attempt: u32,
    /// The worker that keeps it.
    #[prost(uint64, tag = "6")]
    pub worker: u64,
    /// That worker's address.
    #[prost(string, tag = "7")]
    pub address: String,
    /// The parts of runtime filters its task built.
    #[prost(bytes = "vec", tag = "8")]
    pub partials: Vec<u8>,
    /// The bytes its scans read.
    #[prost(uint64, tag = "9")]
    pub bytes_read: u64,
}

/// A query that no leader has ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveQuery {
    /// How it was accepted.
    pub record: QueryRecord,
    /// The number of its latest leader; the first is 0.
    pub k: u32,
    /// Its outputs by stage and map partition.
    pub outputs: BTreeMap<(u32, u32), OutputRecord>,
    /// Whether a row may have reached the client.
    pub released: bool,
    /// Its latest intent to commit, if it is a write.
    pub intent: Option<Intent>,
    /// Its commit.
    pub committed: Option<Committed>,
}

/// What the log says to a new leader.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct State {
    /// The queries to run on, by id.
    pub live: BTreeMap<u64, LiveQuery>,
    /// Every query's id by its client's key, ended ones too: a key that is
    /// sent again must not start a second run.
    pub keys: HashMap<String, u64>,
    /// The commits of all writes by their client's key, for a client that asks again.
    pub commits: HashMap<String, Committed>,
}

impl State {
    fn find(&mut self, query: u64) -> Result<&mut LiveQuery> {
        self.live
            .get_mut(&query)
            .ok_or_else(|| internal(format!("the log names query {query}, which is not live")))
    }

    /// Follows one record.
    ///
    /// # Errors
    /// It was written by a newer version, or names an unknown query.
    pub fn apply(&mut self, entry: Entry) -> Result<()> {
        version::readable("a record of the log", entry.version).map_err(internal)?;
        match entry.record {
            None => return Err(internal("the log has a record of an unknown kind")),
            Some(Record::Leader(_)) => {}
            Some(Record::Query(record)) => {
                let key = record.submit.as_ref().map(|s| s.key.clone());
                self.keys.insert(key.unwrap_or_default(), record.query);
                let query = LiveQuery {
                    record,
                    k: 0,
                    outputs: BTreeMap::new(),
                    released: false,
                    intent: None,
                    committed: None,
                };
                self.live.insert(query.record.query, query);
            }
            Some(Record::Takeover(t)) => self.find(t.query)?.k = t.k,
            Some(Record::Output(o)) => {
                self.find(o.query)?.outputs.insert((o.stage, o.map), o);
            }
            Some(Record::Released(query)) => self.find(query)?.released = true,
            Some(Record::Intent(intent)) => {
                let live = self.find(intent.query)?;
                live.intent = Some(intent);
            }
            Some(Record::Committed(done)) => {
                let live = self.find(done.query)?;
                live.committed = Some(done);
                let key = live.record.submit.as_ref().map(|s| s.key.clone());
                self.commits.insert(key.unwrap_or_default(), done);
            }
            Some(Record::Ended(query)) => {
                self.find(query)?;
                self.live.remove(&query);
            }
        }
        Ok(())
    }
}

/// Reads the whole log. Call it after a successful campaign: from then on no
/// older leader can add to it.
///
/// # Errors
/// The log holds something this version cannot read.
pub async fn replay<S: MetaStore>(store: &S) -> Result<State> {
    let (snapshot, batches) = settled(|| store.read(1))
        .await
        .map_err(|e| internal(format!("reading the log: {e:?}")))?;
    if snapshot.is_some() {
        return Err(internal(
            "the log has a snapshot, which no leader here writes",
        ));
    }
    let mut state = State::default();
    for (at, batch) in batches {
        for record in batch.records {
            let entry = Entry::decode(record)
                .map_err(|e| internal(format!("the log's batch {at}: {e}")))?;
            state.apply(entry)?;
        }
    }
    Ok(state)
}

/// Asks until the outcome is known. The caller ends the wait: a leader that
/// cannot reach the store steps down on its own clock.
async fn settled<T, F: Future<Output = StoreResult<T>>>(ask: impl Fn() -> F) -> StoreResult<T> {
    loop {
        match ask().await {
            Err(StoreError::Unknown(_)) => tokio::time::sleep(RETRY).await,
            known => return known,
        }
    }
}

/// Appends one batch and returns when it is known to be in the log.
///
/// # Errors
/// Never `Unknown`: `Deposed` when another leader wrote there or has a newer
/// term.
async fn append<S: MetaStore>(
    store: &S,
    term: u64,
    at: Index,
    records: Vec<Bytes>,
) -> StoreResult<()> {
    // A term belongs to one leadership, which writes each index once.
    let id = Bytes::from(format!("{term}-{at}"));
    let batch = Batch {
        id: id.clone(),
        records,
    };
    match settled(|| store.append(term, at, batch.clone())).await {
        Err(StoreError::Conflict) => {}
        known => return known,
    }
    let (_, found) = settled(|| store.read(at)).await?;
    match found.first() {
        Some((index, batch)) if *index == at && batch.id == id => Ok(()),
        _ => Err(StoreError::Deposed),
    }
}

/// Saves the leader's start and then the records of its steps, one append at
/// a time, and tells `saved` the number of the last step in each. A step
/// without records only waits for those before it. Returns when `steps`
/// closes.
///
/// # Errors
/// The leader was deposed; nothing after the last number told is known to be
/// saved.
pub async fn write<S: MetaStore>(
    store: &S,
    leadership: Leadership,
    node: &str,
    mut steps: mpsc::UnboundedReceiver<(u64, Vec<Entry>)>,
    mut saved: impl FnMut(u64),
) -> StoreResult<()> {
    let Leadership { term, next: mut at } = leadership;
    let start = Record::Leader(LeaderStart {
        term,
        node: node.to_owned(),
    });
    let start = Entry::from(start).encode_to_vec();
    append(store, term, at, vec![start.into()]).await?;
    at += 1;
    let mut round = Vec::new();
    while steps.recv_many(&mut round, MAX_STEPS).await > 0 {
        let last = round.last().map_or(0, |(step, _)| *step);
        let records: Vec<Bytes> = round
            .drain(..)
            .flat_map(|(_, entries)| entries)
            .map(|e| e.encode_to_vec().into())
            .collect();
        if !records.is_empty() {
            append(store, term, at, records).await?;
            at += 1;
        }
        saved(last);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::store::{LogPart, Term};

    /// A log in memory that loses the answers of chosen calls.
    #[derive(Default)]
    struct Fake {
        log: Mutex<Vec<Batch>>,
        /// For each append in turn: whether it lands, and whether the answer
        /// arrives.
        faults: Mutex<Vec<(bool, bool)>>,
        term: Mutex<Term>,
    }

    impl MetaStore for Fake {
        async fn campaign(&self, _: &str) -> StoreResult<Leadership> {
            let mut term = self.term.lock().unwrap();
            *term += 1;
            Ok(Leadership {
                term: *term,
                next: self.log.lock().unwrap().len() as u64 + 1,
            })
        }
        async fn renew(&self, _: Term) -> StoreResult<()> {
            Ok(())
        }
        async fn leader(&self) -> StoreResult<Option<(String, Term)>> {
            Ok(None)
        }
        async fn append(&self, term: Term, at: Index, batch: Batch) -> StoreResult<()> {
            let (lands, answers) = self.faults.lock().unwrap().pop().unwrap_or((true, true));
            let mut log = self.log.lock().unwrap();
            let outcome = if term != *self.term.lock().unwrap() {
                Err(StoreError::Deposed)
            } else if at != log.len() as u64 + 1 {
                Err(StoreError::Conflict)
            } else {
                if lands {
                    log.push(batch);
                }
                Ok(())
            };
            if answers {
                outcome
            } else {
                Err(StoreError::Unknown("lost".into()))
            }
        }
        async fn read(&self, from: Index) -> StoreResult<LogPart> {
            let log = self.log.lock().unwrap();
            let all = (1..).zip(log.iter().cloned());
            Ok((None, all.filter(|(at, _)| *at >= from).collect()))
        }
        async fn snapshot(&self, _: Term, _: Index, _: Bytes) -> StoreResult<()> {
            Ok(())
        }
    }

    fn query(id: u64) -> Entry {
        let submit = Submit {
            key: format!("key {id}"),
            ..Submit::default()
        };
        Entry::from(Record::Query(QueryRecord {
            query: id,
            submit: Some(submit),
            traceparent: String::new(),
        }))
    }

    fn output(query: u64, map: u32, stage_attempt: u32, worker: u64) -> Entry {
        Entry::from(Record::Output(OutputRecord {
            query,
            map,
            stage_attempt,
            worker,
            ..OutputRecord::default()
        }))
    }

    async fn save(store: &Fake, steps: Vec<Vec<Entry>>) -> (StoreResult<()>, Vec<u64>) {
        let leadership = store.campaign("a").await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        for step in (1..).zip(steps) {
            tx.send(step).unwrap();
        }
        drop(tx);
        let mut told = Vec::new();
        let end = write(store, leadership, "a", rx, |step| told.push(step)).await;
        (end, told)
    }

    #[tokio::test]
    async fn waiting_steps_share_one_append_and_are_replayed() {
        let store = Fake::default();
        let steps = vec![
            vec![query(1), query(2)],
            vec![],
            vec![output(1, 0, 0, 7), output(1, 1, 0, 7)],
            vec![output(1, 1, 1, 8), Record::Ended(2).into()],
        ];
        assert_eq!(save(&store, steps).await, (Ok(()), vec![4]));
        assert_eq!(
            store.log.lock().unwrap().len(),
            2,
            "the start and one round"
        );

        let state = replay(&store).await.unwrap();
        assert_eq!(state.live.keys().collect::<Vec<_>>(), [&1]);
        assert_eq!(state.keys["key 2"], 2);
        let live = &state.live[&1];
        assert_eq!(live.outputs[&(0, 0)].worker, 7);
        assert_eq!(live.outputs[&(0, 1)].worker, 8, "the later record counts");
        assert!(!live.released);

        let steps = vec![vec![
            Record::Takeover(Takeover { query: 1, k: 1 }).into(),
            Record::Released(1).into(),
        ]];
        save(&store, steps).await.0.unwrap();
        let live = replay(&store).await.unwrap().live.remove(&1).unwrap();
        assert!(live.released);
        assert_eq!(live.k, 1);
    }

    #[tokio::test]
    async fn a_commit_is_known_after_its_query_ended() {
        let store = Fake::default();
        let intent = |base| {
            Entry::from(Record::Intent(Intent {
                query: 1,
                base,
                ..Intent::default()
            }))
        };
        let done = Committed {
            query: 1,
            version: 4,
            rows: 9,
        };
        save(
            &store,
            vec![vec![query(1)], vec![intent(2)], vec![intent(3)]],
        )
        .await
        .0
        .unwrap();
        let live = replay(&store).await.unwrap().live.remove(&1).unwrap();
        assert_eq!(live.intent.unwrap().base, 3, "the latest counts");
        assert_eq!(live.committed, None);
        let steps = vec![vec![
            Record::Committed(done).into(),
            Record::Ended(1).into(),
        ]];
        save(&store, steps).await.0.unwrap();
        let state = replay(&store).await.unwrap();
        assert!(state.live.is_empty());
        assert_eq!(state.commits["key 1"], done);
    }

    #[tokio::test]
    async fn a_lost_answer_is_settled_before_the_step_counts() {
        // Taken from the end: the start is fine, then one append lands without an answer and
        // is refused when it is sent again; another never lands and is sent again.
        for faults in [
            vec![(true, false), (true, true)],
            vec![(false, false), (true, true)],
        ] {
            let store = Fake::default();
            *store.faults.lock().unwrap() = faults;
            let (end, told) = save(&store, vec![vec![query(1)]]).await;
            assert_eq!((end, told), (Ok(()), vec![1]));
            assert_eq!(store.log.lock().unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn a_deposed_leader_saves_nothing_more() {
        let store = Fake::default();
        let old = store.campaign("a").await.unwrap();
        save(&store, vec![vec![query(1)]]).await.0.unwrap();
        let (_tx, rx) = mpsc::unbounded_channel();
        let end = write(&store, old, "a", rx, |_| {}).await;
        assert_eq!(end, Err(StoreError::Deposed));
        // The same place in the log, taken by another id.
        *store.term.lock().unwrap() = 9;
        let end = append(&store, 9, 1, vec![]).await;
        assert_eq!(end, Err(StoreError::Deposed));
    }

    #[test]
    fn a_record_of_a_newer_version_is_refused() {
        let mut entry = query(1);
        entry.version = version::own() + 1;
        let error = State::default().apply(entry).unwrap_err().to_string();
        assert!(error.contains(version::MISMATCH), "{error}");
    }
}
