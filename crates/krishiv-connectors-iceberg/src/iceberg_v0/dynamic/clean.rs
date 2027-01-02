// SPDX-License-Identifier: Apache-2.0
//! What a sink may delete: files that a dead attempt left in the tables, and its own records.
//!
//! A crash inside an epoch leaves files that no transaction names, in tables that no manifest
//! names. So before a task opens its first file in a table, it writes a [`Touched`] record,
//! `touched/g<generation>/<task>-<attempt>-<n>` in the sink's checkpoint folder. A later
//! generation lists only the folders in those records and deletes the [`orphans`]. A record goes
//! once every folder in it is clean ([`Touched::is_done`]).
//!
//! [`plan_intents`] does the same for the intent records ([`super::intent`]).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;

use krishiv_stream::checkpoint_file::WriterId;
use serde::{Deserialize, Serialize};

use super::intent::{Floor, IntentId, TableIntent, number};

/// The folder that a task's files of one table go to.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Folder {
    /// The table's uuid.
    pub(crate) uuid: String,
    /// The sink's folder in the table, with its `/`. The files are below
    /// `g<generation>-<writer id>/e<epoch>/` in it.
    pub(crate) prefix: String,
    /// The table's namespace, for loading it and for messages.
    pub(crate) namespace: Vec<String>,
    /// Its name there.
    pub(crate) table: String,
}

/// The tables that a task is about to write for the first time in its generation. Written and
/// read with [`super::defer::serialize`] and [`super::defer::parse`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Touched {
    /// The folders; one input batch can bring several new tables.
    pub(crate) folders: Vec<Folder>,
}

impl Touched {
    /// Whether the record can go: each of its folders was cleaned, or its table was dropped.
    pub(crate) fn is_done(&self, cleaned: &BTreeSet<Folder>) -> bool {
        self.folders.iter().all(|folder| cleaned.contains(folder))
    }
}

/// The place of a [`Touched`] record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct TouchedId {
    /// The coordinator's generation.
    pub(crate) generation: u64,
    /// The task.
    pub(crate) task: u64,
    /// The task's attempt.
    pub(crate) attempt: u64,
    /// The number among the attempt's records.
    pub(crate) n: u64,
}

impl fmt::Display for TouchedId {
    /// The path below `touched/`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            generation,
            task,
            attempt,
            n,
        } = self;
        write!(f, "g{generation}/{task}-{attempt}-{n}")
    }
}

impl TouchedId {
    /// Reads a path below `touched/`; `None` for any other file.
    pub(crate) fn parse(path: &str) -> Option<Self> {
        let (generation, name) = path.strip_prefix('g')?.split_once('/')?;
        let (task, rest) = name.split_once('-')?;
        let (attempt, n) = rest.split_once('-')?;
        Some(Self {
            generation: number(generation)?,
            task: number(task)?,
            attempt: number(attempt)?,
            n: number(n)?,
        })
    }
}

/// Which epochs of which generations recovery may clean. The table's own marks play no part:
/// they can be lost or rolled back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Bounds {
    /// The generation that recovers. Only older ones are cleaned.
    pub(crate) generation: u64,
    /// The last epoch that the checkpoint knows as committed; `None`: none is.
    pub(crate) committed_through: Option<u64>,
    /// After a fall-back to an older checkpoint: files of a generation up to the first number at
    /// an epoch up to the second may be in a table although the checkpoint does not say so.
    pub(crate) floor: Option<(u64, u64)>,
}

impl Bounds {
    /// Whether files of this generation and epoch are orphans unless something names them.
    fn cover(&self, generation: u64, epoch: u64) -> bool {
        let committed = self.committed_through.is_some_and(|c| epoch <= c);
        let protected = self
            .floor
            .is_some_and(|(g, e)| generation <= g && epoch <= e);
        generation < self.generation && !committed && !protected
    }
}

/// The uncommitted files of older generations in a listing ([`orphans`]).
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Orphans<'a> {
    /// Files of this checkpoint root, which can be deleted.
    pub(crate) own: Vec<&'a str>,
    /// Files whose writer never started in this root. They stay: the root that they belong to may
    /// commit them, or has done so.
    pub(crate) foreign: Vec<&'a str>,
}

/// The files of `listed` that no transaction needs. `listed` are full paths, from a listing of
/// `prefix`. `keep` are the paths in the open transactions and in the deferred records, spelled
/// as in the listing. `writers` are the writers that started in this root. A path that the sink
/// did not make is in neither list.
pub(crate) fn orphans<'a>(
    bounds: Bounds,
    prefix: &str,
    listed: impl IntoIterator<Item = &'a str>,
    keep: &HashSet<String>,
    writers: &BTreeSet<WriterId>,
) -> Orphans<'a> {
    let mut found = Orphans::default();
    // Without its `/`, the prefix would also match the folder of a sink with a longer id.
    if prefix.len() < 2 || !prefix.ends_with('/') {
        return found;
    }
    let writers: HashSet<String> = writers.iter().map(|writer| writer.hex()).collect();
    // The writer of a file that the bounds cover.
    let covered = |path: &'a str| {
        let (generation, rest) = path
            .strip_prefix(prefix)?
            .strip_prefix('g')?
            .split_once('-')?;
        let (writer, rest) = rest.split_once("/e")?;
        let (epoch, name) = rest.split_once('/')?;
        let is_writer = writer.len() == 32 && writer.bytes().all(|b| b.is_ascii_hexdigit());
        (is_writer && !name.is_empty()).then_some(())?;
        bounds
            .cover(number(generation)?, number(epoch)?)
            .then_some(writer)
    };
    for path in listed {
        match covered(path) {
            Some(_) if keep.contains(path) => {}
            Some(writer) if writers.contains(writer) => found.own.push(path),
            Some(_) => found.foreign.push(path),
            None => {}
        }
    }
    found
}

/// What can happen to the intent records. The steps are done in the order of the fields: a crash
/// between them loses nothing.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct IntentPlan {
    /// Records to delete first: each of their tables has a newer one.
    pub(crate) superseded: Vec<IntentId>,
    /// The floor to write next. If that fails, `expired` must stay.
    pub(crate) floor: Option<Floor>,
    /// Records to delete once the floor is durable.
    pub(crate) expired: Vec<IntentId>,
}

/// Plans the cleanup of the intents, after `commits/<committed>` was written.
///
/// `intents` are the records that can be read; the others stay. `oldest_manifest` is the epoch of
/// the oldest manifest that is kept: a fall-back cannot go behind it. `deferred` are the uuids of
/// the tables that have a deferred record. `floor` is what [`super::intent::floor`] gave.
pub(crate) fn plan_intents(
    intents: &BTreeMap<IntentId, Vec<TableIntent>>,
    oldest_manifest: u64,
    deferred: &HashSet<String>,
    floor: Option<Floor>,
    committed: u64,
) -> IntentPlan {
    let mut newest = HashMap::<(&str, &str), IntentId>::new();
    // In ascending order, so the last one stays.
    for (id, tables) in intents {
        for table in tables {
            newest.insert((&table.uuid, &table.branch), *id);
        }
    }
    let mut plan = IntentPlan::default();
    for (id, tables) in intents {
        let has_newer = |t: &TableIntent| {
            newest
                .get(&(t.uuid.as_str(), t.branch.as_str()))
                .is_some_and(|newest| newest > id)
        };
        if tables.iter().all(has_newer) {
            plan.superseded.push(*id);
        } else if id.group < oldest_manifest && !tables.iter().any(|t| deferred.contains(&t.uuid)) {
            plan.expired.push(*id);
        }
    }
    let expired = plan.expired.iter().map(|id| id.group).max();
    let tried = intents.keys().map(|id| id.group).max();
    plan.floor = match floor {
        Some(floor) => expired.map(Floor::Group).filter(|group| *group > floor),
        // Intents may be missing without a trace, up to the last group that was tried. A lower
        // floor would claim that the later ones are all there.
        None => Some(Floor::Group(
            expired.into_iter().chain(tried).fold(committed, u64::max),
        )),
    };
    plan
}

/// The floor files below `intents/` that a higher one replaces.
pub(crate) fn old_floors<'a>(paths: &[&'a str]) -> Vec<&'a str> {
    let highest = super::intent::floor(paths.iter().copied());
    paths
        .iter()
        .copied()
        .filter(|path| super::intent::floor([*path]).is_some_and(|floor| Some(floor) < highest))
        .collect()
}

#[cfg(test)]
mod tests;
