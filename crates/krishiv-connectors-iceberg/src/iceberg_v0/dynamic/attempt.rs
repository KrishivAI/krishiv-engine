// SPDX-License-Identifier: Apache-2.0
//! Commits one table's sections exactly once.
//!
//! [`commit_table`] loads the table, walks its branch ([`super::decide`]), writes the intent and
//! sends one snapshot that only lands on the head that it walked from. When that is refused, or
//! nobody knows whether it landed, it never sends the same request again: it loads and walks
//! again, as a restarted query does. An earlier request that lands late moves the head. Then the
//! new request is refused, and the next walk finds the mark.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::decide::{Action, End, Known, Node, Section, Walk, walk};
use super::defer::{Batch, Deferred, Files, join};
use super::group::Failure;
use super::intent::{Floor, IntentId, Landed, TableIntent};

/// The branch's history in a loaded table.
pub(crate) trait History {
    /// The branch's newest snapshot.
    fn head(&self) -> Option<i64>;
    /// A snapshot; `None` when the table no longer has it.
    fn node(&self, id: i64) -> Option<Node>;
}

/// Why a snapshot is not known to be in the table.
#[derive(Debug)]
pub(crate) enum Refused<E> {
    /// The catalog said that the branch moved. The snapshot can still be in: the answer may be to
    /// the second copy of a request.
    Conflict(E),
    /// No answer, or one that does not say.
    Unknown(E),
    /// It is not in the table and never will be.
    Failed(Failure<E>),
}

/// What a commit needs from a table, its catalog and the sink's records.
pub(crate) trait Table: Sync {
    /// A data file.
    type File: Send + Sync;
    /// The table's state. One is kept for each table in use, so it holds no more of the history
    /// than a walk needs.
    type Loaded: History + Send + Sync;
    /// An error.
    type Error: Send;

    /// Loads the table. It fails when the uuid is another one, or when the branch is missing in a
    /// table that has snapshots.
    fn load(&self) -> impl Future<Output = Result<Self::Loaded, Failure<Self::Error>>> + Send;

    /// Whether the marker of `group` exists.
    fn closed(&self, group: u64)
    -> impl Future<Output = Result<bool, Failure<Self::Error>>> + Send;

    /// Fails with [`Failure::Undecided`] when a file is gone.
    fn check_files(
        &self,
        sections: &[&Files<Self::File>],
    ) -> impl Future<Output = Result<(), Failure<Self::Error>>> + Send;

    /// Writes the intent for `group`.
    fn write_intent(
        &self,
        group: u64,
        intent: TableIntent,
    ) -> impl Future<Output = Result<IntentId, Failure<Self::Error>>> + Send;

    /// Sends one snapshot with the files and the mark, on condition that the table's uuid and the
    /// branch's head are still those of `on`. No sections: a snapshot with only the mark. It gives
    /// the table with the snapshot.
    fn append(
        &self,
        on: &Self::Loaded,
        mark: u64,
        sections: &[Files<Self::File>],
    ) -> impl Future<Output = Result<Self::Loaded, Refused<Self::Error>>> + Send;

    /// Waits before the next attempt, after `attempts` of them. `false`: there were enough.
    fn wait(&self, on: &Self::Loaded, attempts: u32) -> impl Future<Output = bool> + Send;

    /// The error for epochs of which nothing says whether they are in the table.
    fn lost_mark(&self, epochs: &BTreeSet<u64>) -> Self::Error;

    /// Makes later intents of this task get numbers above `n`, the number of an intent that another
    /// task wrote.
    fn number_above(&self, _n: u64) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// What the coordinator remembers about a table while it runs.
#[derive(Debug)]
pub(crate) struct TableState<L> {
    /// The table's newest intent.
    pub(crate) intent: Option<(IntentId, TableIntent)>,
    /// The table as our own last commit left it. It saves the load and most of the walk.
    pub(crate) current: Option<L>,
}

impl<L> Default for TableState<L> {
    fn default() -> Self {
        Self {
            intent: None,
            current: None,
        }
    }
}

/// The option `onLostCommitMark`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum OnLost {
    /// Fail the query.
    Fail,
    /// Commit the sections, also if that writes them twice.
    Commit,
    /// Leave the sections out, also if that loses them.
    Skip,
}

/// What a commit is told besides the sections.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Order<'a> {
    /// The table's uuid.
    pub(crate) uuid: &'a str,
    /// The branch that the sink writes.
    pub(crate) branch: &'a str,
    /// The floor of the intents, if it proves anything.
    pub(crate) floor: Option<Floor>,
    /// Whether the group was prepared by this run and not taken over from an earlier one.
    pub(crate) fresh: bool,
    /// What happens to sections whose commit mark is lost.
    pub(crate) on_lost: OnLost,
}

/// Commits the `deferred` sections of a table, by group, and those of `group`, in one snapshot.
///
/// It gives the groups whose deferred files are now of no use. It may be dropped at any await:
/// `state` then holds nothing that is not true.
pub(crate) async fn commit_table<T: Table>(
    table: &T,
    state: &mut TableState<T::Loaded>,
    order: Order<'_>,
    deferred: BTreeMap<u64, Deferred<T::File>>,
    group: Option<(u64, Vec<Files<T::File>>)>,
) -> Result<Vec<u64>, Failure<T::Error>> {
    let waited: BTreeSet<u64> = deferred
        .values()
        .flat_map(|d| d.sections.iter().map(|s| s.epoch))
        .collect();
    // An intent for the group means that this run tried it before.
    let first_try = order.fresh
        && group.as_ref().is_some_and(|(number, _)| {
            state
                .intent
                .as_ref()
                .is_none_or(|(id, _)| id.group < *number)
        });
    let Some(Batch {
        mark,
        mut sections,
        taken,
    }) = join(deferred, group)
    else {
        return Ok(Vec::new());
    };
    let is_new = |epoch: u64| first_try && !waited.contains(&epoch);

    // Whether the newest intent was written here. Its group is then not closed by it, also when a
    // marker from before a fall-back exists.
    let mut own_intent = false;
    let mut checked = false;
    let mut skipped = false;
    let mut attempts = 0_u32;
    loop {
        // Taken out: after a request the state is no longer known to be the newest.
        let current = match state.current.take() {
            Some(current) => current,
            None => table.load().await?,
        };
        let newest = state.intent.as_ref().map(|(id, intent)| (*id, intent));
        let head = current.head();
        let walked = walk(head, newest.map(|(_, intent)| intent), |id| {
            current.node(id)
        });
        // Only the intent's own group counts: another one that waits says nothing about it.
        let intent_deferred = newest.is_some_and(|(id, _)| taken.contains(&id.group));
        let known = Known {
            intent: newest,
            floor: order.floor,
            closed: match newest {
                Some((id, _)) if !own_intent && !intent_deferred && at_or_behind_base(walked) => {
                    table.closed(id.group).await?
                }
                _ => false,
            },
            deferred: intent_deferred,
        };

        let action = |epoch: u64| {
            let unsent = !own_intent && is_new(epoch);
            known.decide(walked, Section { epoch, unsent })
        };
        let lost: BTreeSet<u64> = sections
            .iter()
            .map(|s| s.epoch)
            .filter(|e| action(*e) == Action::LostMark)
            .collect();
        if !lost.is_empty() && order.on_lost == OnLost::Fail {
            state.current = Some(current);
            return Err(Failure::Undecided(table.lost_mark(&lost)));
        }
        let skip_lost = order.on_lost == OnLost::Skip;
        skipped |= skip_lost && !lost.is_empty();
        sections.retain(|s| match action(s.epoch) {
            Action::Drop => false,
            Action::Commit => true,
            Action::LostMark => !skip_lost,
        });
        let marked = matches!(walked.landed, Landed::Epoch(l) if l >= mark);
        if sections.is_empty() && (marked || !skipped) {
            state.current = Some(current);
            return Ok(taken);
        }

        if !checked {
            // Files that were written just now need no look.
            let old: Vec<_> = sections.iter().filter(|s| !is_new(s.epoch)).collect();
            if !old.is_empty() {
                table.check_files(&old).await?;
            }
            checked = true;
        }

        let landed_through = if lost.is_empty() || skip_lost {
            known.landed_through(walked)
        } else {
            // Not that the group is decided: these sections are about to go in again.
            walked.landed
        };
        let intent = TableIntent {
            uuid: order.uuid.to_owned(),
            branch: order.branch.to_owned(),
            base: head,
            landed_through,
            // Without sections, no epoch of the group counts as tried by this attempt.
            first: sections
                .iter()
                .map(|s| s.epoch)
                .min()
                .unwrap_or_else(|| mark.saturating_add(1)),
        };
        let id = table.write_intent(mark, intent.clone()).await?;
        state.intent = Some((id, intent));
        own_intent = true;

        let error = match table.append(&current, mark, &sections).await {
            Ok(committed) => {
                state.current = Some(committed);
                return Ok(taken);
            }
            Err(Refused::Failed(failure)) => return Err(failure),
            Err(Refused::Conflict(error) | Refused::Unknown(error)) => error,
        };
        attempts = attempts.saturating_add(1);
        if !table.wait(&current, attempts).await {
            return Err(Failure::Passing {
                denied: false,
                error,
            });
        }
    }
}

fn at_or_behind_base(walked: Walk) -> bool {
    matches!(walked.end, End::Base | End::BehindBase)
}

#[cfg(test)]
mod tests;
