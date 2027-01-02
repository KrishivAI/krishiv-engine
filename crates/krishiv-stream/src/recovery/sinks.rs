// SPDX-License-Identifier: Apache-2.0
//! The exactly-once sinks of one query run (S0 §5.3, §5.4 steps 4 and 5): what a restart commits
//! before the first epoch, the `sinks` part of every manifest, and the live group commits.
//!
//! [`SinkLedger::open`] runs step 4: every group the restored manifest lists without a valid
//! marker is committed again, and its open transactions close into a group of their own. A
//! commit is idempotent by the sink's mark, so it does not matter how far the run before got.
//!
//! [`StreamSink::recover`] deletes what the runs before staged and no manifest holds. It must wait
//! until this generation won a manifest (§5.4 step 5): until then an old coordinator that is still
//! alive may commit that data. The first [`SinkLedger::commit`] calls it, before it commits: a
//! live commit always follows its manifest. It deletes only what writers of this root staged
//! ([`CheckpointLog::start_writers`]); the rest is counted in [`SinkLedger::left_staged`].
//!
//! A generation can die between its first manifest and the end of that cleanup. So until the cleanup
//! ended, its manifests repeat the restored manifest's groups and `committed_through` as they were:
//! the next start then has the same bound and the same transactions to keep, and deletes what this
//! one did not. A repeated group has its marker, so that start does not commit it again.
//!
//! Not here: the transaction files under `sinks/*/txns/`, which nothing writes yet.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use super::Started;
use crate::ack::BarrierAck;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_log::CheckpointLog;
use crate::coordinator::io::Offsets;
use crate::log_view::LogView;
use crate::manifest::{Manifest, SinkGroup, SinkManifest};
use crate::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamSink, TxnPayload,
};

/// The exactly-once sinks of a plan, by id.
pub type PlanSinks = BTreeMap<SinkId, Arc<dyn StreamSink>>;

/// The transactions one query run holds for its exactly-once sinks.
#[derive(Debug)]
pub struct SinkLedger {
    query_id: QueryId,
    generation: u32,
    commit_every: Option<u32>,
    sinks: PlanSinks,
    /// Step 5's arguments. The first live commit takes a sink out once it has cleaned, so a
    /// repeated call goes on with the sinks that are left.
    cleanup: Mutex<Option<Cleanup>>,
    /// The epoch of the first live commit call, which may be repeated after an error.
    first: Mutex<Option<EpochId>>,
    /// What that cleanup left because another root's writer staged it.
    left: Mutex<BTreeMap<SinkId, LeftStaged>>,
    /// The highest epoch that had a manifest at a start that fell back.
    b_max: Option<EpochId>,
    committed: Option<EpochId>,
    state: Mutex<State>,
}

#[derive(Debug)]
struct Cleanup {
    writers: BTreeSet<WriterId>,
    floor: Option<(u32, EpochId)>,
    /// Per sink, the restored manifest's `committed_through`, which no marker raised (a lower bound
    /// only lists more, and `keep` has every transaction above it), and its transactions.
    sinks: BTreeMap<SinkId, (Option<EpochId>, Vec<PreparedTxn>)>,
}

/// What the restored manifest said of a sink, its open transactions closed into a group.
#[derive(Debug)]
struct Restored {
    committed_through: Option<EpochId>,
    groups: Vec<SinkGroup>,
}

#[derive(Debug, Default)]
struct State {
    sinks: BTreeMap<SinkId, SinkManifest>,
    /// The newest epoch whose transactions are held; an ended task's ack is carried into later
    /// manifests and must not add its transactions again.
    noted: Option<EpochId>,
    /// Manifests since the last closed group.
    open_manifests: u32,
    floor: Option<(u32, EpochId)>,
    /// Per sink, what every manifest repeats until the cleanup ended.
    uncleaned: BTreeMap<SinkId, Restored>,
}

impl SinkLedger {
    /// Commits what the restored manifest left (S0 §5.4 step 4) and returns the ledger the run
    /// goes on with. `sinks` are the plan's sinks; at-least-once ones are left out, as they have
    /// nothing to commit. With `commit_every` a manifest lists its group as closed at every that
    /// many checkpoints, as the epoch-batched loop commits them; `None` (the continuous loop,
    /// which groups by time) leaves the transactions open until [`commit`](Self::commit).
    ///
    /// After a fall-back the restored manifest's open transactions stay open: the first manifest
    /// above every existing one closes them.
    ///
    /// # Errors
    /// A sink's commit error, or the store's error. Nothing is lost: the next start commits again.
    pub async fn open(
        log: &CheckpointLog,
        started: &Started,
        query_id: QueryId,
        mut sinks: PlanSinks,
        commit_every: Option<u32>,
    ) -> Result<Self, KrishivError> {
        sinks.retain(|_, sink| sink.delivery() == Delivery::ExactlyOnce);
        let restored = started.restored.as_ref();
        let fall_back = started.fall_back.as_ref();
        let floor = floor(log, started).await?;

        let mut entries = restored.map_or_else(BTreeMap::new, |m| m.sinks.clone());
        for (id, entry) in &mut entries {
            if !sinks.contains_key(id) {
                entry.removed = true;
            }
            if entry.removed {
                entry.groups.clear();
                entry.open.clear();
            }
        }
        let keep: BTreeMap<SinkId, Vec<PreparedTxn>> = entries
            .iter()
            .map(|(id, e)| {
                let listed = e.groups.iter().flat_map(|g| &g.txns).chain(&e.open);
                (id.clone(), listed.cloned().collect())
            })
            .collect();

        // The groups M lists, and the one its open transactions close into.
        if let (Some(m), None) = (restored, fall_back) {
            let closed = entries
                .values()
                .any(|e| e.groups.iter().any(|g| g.c == m.epoch));
            for entry in entries.values_mut().filter(|e| !e.removed) {
                let txns = std::mem::take(&mut entry.open);
                if !closed || !txns.is_empty() {
                    entry.groups.push(SinkGroup { c: m.epoch, txns });
                }
            }
        }
        let uncleaned: BTreeMap<SinkId, Restored> = entries
            .iter()
            .filter(|(_, e)| !e.removed)
            .map(|(id, e)| {
                let restored = Restored {
                    committed_through: e.committed_through,
                    groups: e.groups.clone(),
                };
                (id.clone(), restored)
            })
            .collect();
        let mut epochs: BTreeSet<EpochId> = entries
            .values()
            .flat_map(|e| e.groups.iter().map(|g| g.c))
            .collect();
        if let (Some(m), None) = (restored, fall_back) {
            epochs.insert(m.epoch);
        }
        let mut pending = Vec::new();
        // After a rollback the checkpoint's markers do not count: the tables were put back, so each
        // sink is asked again. The marker itself stays.
        let rolled_back =
            restored.is_some_and(|m| started.start_header.rollback_epoch == Some(m.epoch.0));
        for c in epochs {
            match log.marker(c).await? {
                Some(Ok(_)) if rolled_back => pending.push((c, true)),
                Some(Ok(_)) => settle(&mut entries, c),
                // A damaged marker counts as absent and is left as it is.
                damaged_or_none => pending.push((c, damaged_or_none.is_some())),
            }
        }

        let writers = if sinks.is_empty() {
            BTreeSet::new()
        } else {
            log.start_writers().await?
        };
        let cleanup = Cleanup {
            writers,
            floor,
            sinks: sinks
                .keys()
                .map(|id| {
                    let through = uncleaned.get(id).and_then(|r| r.committed_through);
                    let keep = keep.get(id).cloned().unwrap_or_default();
                    (id.clone(), (through, keep))
                })
                .collect(),
        };
        let has_files: BTreeSet<SinkId> = entries
            .iter()
            .filter(|(_, e)| e.groups.iter().any(|g| any_files(&g.txns)))
            .map(|(id, _)| id.clone())
            .collect();
        for id in sinks.keys() {
            entries.entry(id.clone()).or_default().removed = false;
        }
        let ledger = Self {
            query_id,
            generation: started.generation,
            commit_every,
            sinks,
            cleanup: Mutex::new(Some(cleanup)),
            first: Mutex::default(),
            left: Mutex::default(),
            b_max: fall_back.map(|f| EpochId(f.b_max)),
            committed: match (restored, fall_back) {
                (Some(m), None) => Some(m.epoch),
                _ => None,
            },
            state: Mutex::new(State {
                sinks: entries,
                noted: restored.map(|m| m.epoch),
                open_manifests: 0,
                floor,
                uncleaned,
            }),
        };
        for (c, damaged) in pending {
            ledger
                .commit_group(c, |id, _| (true, has_files.contains(id)))
                .await?;
            if !damaged {
                log.create_marker(c).await?;
            }
        }
        Ok(ledger)
    }

    /// The newest group known committed at this start, for the loop's
    /// [`Resume::committed`](crate::coordinator::run::Resume::committed): the restored manifest's epoch,
    /// as step 4 committed all it holds. `None` for a fresh query and after a fall-back.
    #[must_use]
    pub fn committed(&self) -> Option<EpochId> {
        self.committed
    }

    /// The `sinks` of the manifest of `epoch`, with the transactions of its acks added.
    ///
    /// # Errors
    /// A transaction of a sink the plan does not have, or an epoch whose manifest existed
    /// before a fall-back.
    pub fn manifest_sinks(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
    ) -> Result<BTreeMap<SinkId, SinkManifest>, KrishivError> {
        if self.b_max.is_some_and(|b| epoch <= b) {
            return Err(internal(format!(
                "epoch {} had a manifest before the fall-back and gets no other",
                epoch.0
            )));
        }
        let mut state = lock(&self.state);
        let noted = state.noted;
        for txn in acks.iter().flat_map(|a| &a.prepared) {
            if matches!(txn.payload, TxnPayload::None) || Some(txn.epoch) <= noted {
                continue;
            }
            match state.sinks.get_mut(&txn.sink_id) {
                Some(entry) if !entry.removed => entry.open.push(txn.clone()),
                _ => {
                    return Err(internal(format!(
                        "epoch {} prepared a transaction of a sink the plan does not have: {:?}",
                        epoch.0, txn.sink_id
                    )));
                }
            }
        }
        state.noted = Some(epoch);
        state.open_manifests = state.open_manifests.saturating_add(1);
        let first_after_fall_back = self.b_max.is_some() && lock(&self.first).is_none();
        if first_after_fall_back
            || self
                .commit_every
                .is_some_and(|every| state.open_manifests >= every.max(1))
        {
            state.close(epoch);
        }
        let mut sinks = state.sinks.clone();
        for (id, restored) in &state.uncleaned {
            let Some(entry) = sinks.get_mut(id) else {
                continue;
            };
            entry.committed_through = restored.committed_through;
            let listed: BTreeSet<EpochId> = entry.groups.iter().map(|g| g.c).collect();
            let again = restored.groups.iter().filter(|g| !listed.contains(&g.c));
            entry.groups.extend(again.cloned());
            entry.groups.sort_by_key(|g| g.c);
        }
        Ok(sinks)
    }

    /// The manifest's `staged_cleanup_floor`: kept until every sink's mark has passed it and the
    /// cleanup ended.
    #[must_use]
    pub fn staged_cleanup_floor(&self) -> Option<(u32, EpochId)> {
        let state = lock(&self.state);
        state.floor.filter(|(_, through)| {
            !state.uncleaned.is_empty()
                || state
                    .sinks
                    .values()
                    .any(|e| !e.removed && e.committed_through < Some(*through))
        })
    }

    /// Commits every transaction prepared through `epoch`, whose manifest is durable
    /// ([`CheckpointWriter::commit`](crate::coordinator::io::CheckpointWriter::commit)). The caller
    /// writes the marker. The first call deletes what earlier generations left staged.
    ///
    /// # Errors
    /// A sink's error. The call may be repeated with the same epoch: it goes on where the failed
    /// one stopped, and the sinks that are done are not called again. After a fall-back also an
    /// epoch that had a manifest before it, refused before any sink is called: S0 §5.4 step 3a
    /// allows no group and no marker there.
    pub async fn commit(&self, epoch: EpochId) -> Result<(), KrishivError> {
        if self.b_max.is_some_and(|b| epoch <= b) {
            return Err(internal(format!(
                "epoch {} had a manifest before the fall-back and closes no commit group",
                epoch.0
            )));
        }
        let first = *lock(&self.first).get_or_insert(epoch);
        self.clean().await?;
        let epochs: BTreeSet<EpochId> = {
            let mut state = lock(&self.state);
            state.close(epoch);
            state
                .sinks
                .values()
                .flat_map(|e| e.groups.iter().map(|g| g.c))
                .filter(|c| *c <= epoch)
                .collect()
        };
        for c in epochs {
            self.commit_group(c, |_, txns| {
                let after_fall_back = self.b_max.is_some() && c <= first;
                let recovered =
                    after_fall_back || txns.iter().any(|t| t.generation < self.generation);
                (recovered, recovered && any_files(txns))
            })
            .await?;
        }
        Ok(())
    }

    /// S0 §5.4 step 5: each sink deletes what earlier generations left staged, once.
    async fn clean(&self) -> Result<(), KrishivError> {
        loop {
            // Cloned: no lock is held across the wait.
            let next = lock(&self.cleanup).as_ref().and_then(|c| {
                let (id, (through, keep)) = c.sinks.first_key_value()?;
                let args = (c.writers.clone(), c.floor, *through, keep.clone());
                Some((id.clone(), args))
            });
            let Some((id, (writers, floor, committed_through, keep))) = next else {
                *lock(&self.cleanup) = None;
                lock(&self.state).uncleaned.clear();
                return Ok(());
            };
            if let Some(sink) = self.sinks.get(&id) {
                let cleanup = StagedCleanup {
                    generation: self.generation,
                    committed_through,
                    floor,
                    keep: &keep,
                    writers: &writers,
                };
                let left = sink.recover(self.query_id, &id, cleanup).await?;
                if left.files > 0 {
                    lock(&self.left).insert(id.clone(), left);
                }
            }
            if let Some(c) = lock(&self.cleanup).as_mut() {
                c.sinks.remove(&id);
            }
        }
    }

    /// Per sink, the staged files the first [`commit`](Self::commit) left alone because no writer
    /// of this root staged them; empty before it. The run driver warns with
    /// [`left_staged_warning`](Self::left_staged_warning).
    pub fn left_staged(&self) -> BTreeMap<SinkId, LeftStaged> {
        lock(&self.left).clone()
    }

    /// The WARN text for [`left_staged`](Self::left_staged), `None` when nothing was left.
    pub fn left_staged_warning(&self) -> Option<String> {
        left_staged_warning(&lock(&self.left))
    }

    /// Commits group `c` on every sink that lists it and drops it from the ledger. `recovery`
    /// gives a commit's `recovered` and `recovered_set_has_files`.
    async fn commit_group(
        &self,
        c: EpochId,
        recovery: impl Fn(&SinkId, &[PreparedTxn]) -> (bool, bool),
    ) -> Result<(), KrishivError> {
        for (id, sink) in &self.sinks {
            let found = {
                let state = lock(&self.state);
                state.sinks.get(id).and_then(|e| {
                    let group = e.groups.iter().find(|g| g.c == c)?;
                    Some((e.committed_through, group.txns.clone()))
                })
            };
            let Some((committed_through, txns)) = found else {
                continue;
            };
            let (recovered, recovered_set_has_files) = recovery(id, &txns);
            let key = StreamCommit {
                query_id: self.query_id,
                sink_id: id.clone(),
                c,
                committed_through,
                recovered,
                recovered_set_has_files,
            };
            let outcome = sink.commit(key, txns).await?;
            if let Some(entry) = lock(&self.state).sinks.get_mut(id) {
                entry.groups.retain(|g| g.c != c);
                if outcome.advances_mark() {
                    entry.committed_through = entry.committed_through.max(Some(c));
                }
            }
        }
        Ok(())
    }
}

impl State {
    /// Closes the open transactions through `c` into group `c`, unless it is closed already.
    fn close(&mut self, c: EpochId) {
        if self
            .sinks
            .values()
            .any(|e| e.groups.iter().any(|g| g.c >= c))
        {
            return;
        }
        for entry in self.sinks.values_mut().filter(|e| !e.removed) {
            let (txns, open) = std::mem::take(&mut entry.open)
                .into_iter()
                .partition(|t| t.epoch <= c);
            entry.open = open;
            entry.groups.push(SinkGroup { c, txns });
        }
        self.open_manifests = 0;
    }
}

/// What a restart tells the loop about the manifests it may still report to a source: the
/// positions of each one through `through`, without those that do not read.
///
/// # Errors
/// `CONCURRENT_STREAM_LOG_UPDATE` when another run changes the log meanwhile, or the store's error.
pub async fn manifest_offsets(
    log: &CheckpointLog,
    through: EpochId,
) -> Result<BTreeMap<EpochId, Offsets>, KrishivError> {
    let mut view = LogView::new(log.slots(None).await?, None);
    while log.read_next(&mut view).await? {}
    Ok(view
        .candidates()
        .filter_map(|c| c.manifest.ok())
        .filter(|m| m.epoch <= through)
        .map(|m| (m.epoch, m.source_offsets.clone()))
        .collect())
}

/// Group `c` has its marker: a sink whose group has file actions has its mark (S0 §5.4 step 4).
fn settle(entries: &mut BTreeMap<SinkId, SinkManifest>, c: EpochId) {
    for entry in entries.values_mut() {
        if entry.groups.iter().any(|g| g.c == c && any_files(&g.txns)) {
            entry.committed_through = entry.committed_through.max(Some(c));
        }
        entry.groups.retain(|g| g.c != c);
    }
}

fn any_files(txns: &[PreparedTxn]) -> bool {
    txns.iter().any(|t| t.has_file_actions)
}

/// The restored manifest's cleanup floor, widened by every fall-back after it (S0 §5.4 step 3a
/// (e)): the generation before the one that fell back, through the highest manifest it saw.
async fn floor(
    log: &CheckpointLog,
    started: &Started,
) -> Result<Option<(u32, EpochId)>, KrishivError> {
    let restored = started.restored.as_ref();
    let mut floor: Option<(u32, EpochId)> =
        restored.and_then(|m: &Manifest| m.staged_cleanup_floor);
    for files in log.generations(restored.map(|m| m.generation)).await? {
        if !files.restored {
            continue;
        }
        let Some(restore) = log.restore(files.generation).await? else {
            continue;
        };
        // A damaged record would hide a floor, and data would be deleted that must stay.
        let restore = restore.map_err(|e| {
            internal(format!(
                "the restore record of generation {} is damaged: {e}",
                files.generation
            ))
        })?;
        if let Some(f) = restore.fall_back {
            let (g, e) = floor.unwrap_or((0, EpochId(0)));
            floor = Some((
                g.max(files.generation.saturating_sub(1)),
                e.max(EpochId(f.b_max)),
            ));
        }
    }
    Ok(floor)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The WARN text for the staged files that a start left in place, by sink; `None` when there are
/// none.
pub(crate) fn left_staged_warning(left: &BTreeMap<SinkId, LeftStaged>) -> Option<String> {
    let sinks: Vec<String> = left
        .iter()
        .filter(|(_, l)| l.files > 0)
        .map(|(id, l)| format!("sink {id}: {} files, {} bytes", l.files, l.bytes))
        .collect();
    (!sinks.is_empty()).then(|| {
        format!(
            "Staged files of writers that never started in this checkpoint location were left in \
             place ({}). Another checkpoint location may still need them.",
            sinks.join("; ")
        )
    })
}

#[cfg(test)]
mod tests;
