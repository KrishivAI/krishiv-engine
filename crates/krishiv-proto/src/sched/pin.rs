// SPDX-License-Identifier: Apache-2.0
//! One query runs on workers of one version: they read each other's rows. While a cluster is upgraded a query keeps
//! the version it began with as long as a worker of that version is there.

use std::collections::BTreeMap;

use super::{Action, Record, Sched};

#[cfg(test)]
mod tests;

impl Sched {
    /// The version of `worker`; workers that did not say are all alike.
    fn version(&self, worker: u64) -> u32 {
        self.versions.get(&worker).copied().unwrap_or(0)
    }

    /// Whether `worker` may get new tasks of `query`.
    pub(super) fn eligible(&self, query: u64, worker: u64) -> bool {
        let pinned = self.queries.get(&query).and_then(|q| q.version);
        !self.slow.excludes(worker) && pinned.is_none_or(|v| v == self.version(worker))
    }

    /// Whether some worker may get new tasks of `query`.
    pub(super) fn has_worker(&self, query: u64) -> bool {
        self.workers.keys().any(|&w| self.eligible(query, w))
    }

    /// The task slots by version of the workers that may get tasks.
    fn by_version(&self) -> BTreeMap<u32, u64> {
        let mut slots = BTreeMap::new();
        for (&id, w) in &self.workers {
            if !self.slow.excludes(id) {
                *slots.entry(self.version(id)).or_default() += w.slots as u64;
            }
        }
        slots
    }

    /// The most task slots a query can get: those of one version.
    #[must_use]
    pub fn slots(&self) -> u64 {
        self.by_version().into_values().max().unwrap_or(0)
    }

    /// Chooses the version of the workers of `query` if it has none, or none is left of it: the version of the workers
    /// that hold something of it, else the one with the most slots, the newer of two equal ones.
    pub(super) fn pin(&mut self, query: u64, out: &mut Vec<Action>) {
        let Some(q) = self.queries.get(&query) else {
            return;
        };
        if (q.version).is_some_and(|v| self.workers.keys().any(|&w| self.version(w) == v)) {
            return;
        }
        let holds = q.used.iter().find(|w| self.workers.contains_key(w));
        let most = || {
            let slots = self.by_version().into_iter();
            slots.max_by_key(|&(v, slots)| (slots, v)).map(|(v, _)| v)
        };
        let Some(version) = holds.map(|&w| self.version(w)).or_else(most) else {
            return;
        };
        if let Some(q) = self.queries.get_mut(&query) {
            q.version = Some(version);
            out.push(Action::Record(Record::Pinned { query, version }));
        }
    }

    /// Whether `worker` is one of those without which a query has no worker of its version at all.
    pub(super) fn needed(&self, worker: u64) -> bool {
        let version = self.version(worker);
        self.queries
            .iter()
            .any(|(&id, q)| q.version == Some(version) && !self.has_worker(id))
    }
}
