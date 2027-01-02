// SPDX-License-Identifier: Apache-2.0
//! The sink's own records in storage: `sinks/<sink id>/` below the checkpoint root.
//!
//! `intents/` ([`super::intent`]), `deferred/` and `skipped/` ([`super::defer`]) and `touched/`
//! ([`super::clean`]). Every record is created only if absent and never changed. It is deleted by
//! its name, never with its folder: another coordinator may have added a file since the listing.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Display;

use futures::{StreamExt, TryStreamExt};
use krishiv_common::error::KrishivError;
use krishiv_exec::files::{LocatedPath, PathLocator};
use krishiv_io::{IoContext, PutIfAbsent};
use serde::{Serialize, de::DeserializeOwned};

use super::clean::{IntentPlan, Touched, TouchedId, old_floors};
use super::defer::{self, DeferError, Deferred, Skipped};
use super::intent::{self, Floor, IntentError, IntentId, TableIntent};

/// Requests in flight for one call.
pub(crate) const PARALLEL: usize = 64;

/// How many numbers a record tries when its name is taken.
const NUMBERS: u64 = 16;

/// How often the intents are listed again when they change while they are read.
const LISTINGS: usize = 4;

/// Why a record could not be written or read.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RecordsError {
    /// The storage failed.
    #[error(transparent)]
    Storage(#[from] KrishivError),
    /// The storage cannot create a file only if it is absent.
    #[error("the storage of {0} cannot create a file only if it is absent")]
    Unsupported(String),
    /// Files with other contents have the record's name.
    #[error("{0} exists with other contents")]
    Taken(String),
    /// A record that must be read cannot be.
    #[error("{path}: {reason}")]
    Unreadable {
        /// The file.
        path: String,
        /// What is wrong with it.
        reason: String,
    },
    /// An intent that cannot be written.
    #[error(transparent)]
    Intent(#[from] IntentError),
    /// Another record that cannot be written.
    #[error(transparent)]
    Record(#[from] DeferError),
}

type Result<T, E = RecordsError> = std::result::Result<T, E>;

/// What `intents/` holds.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Intents {
    /// The records that can be read.
    pub(crate) records: BTreeMap<IntentId, Vec<TableIntent>>,
    /// The records that cannot be read, by their paths below `intents/`. They are never deleted.
    pub(crate) unreadable: Vec<String>,
    /// The floor in the files, for [`super::clean::plan_intents`].
    pub(crate) floor: Option<Floor>,
    /// The floor files, by their paths below `intents/`.
    floor_files: Vec<String>,
    /// Whether two listings around the reads agreed.
    stable: bool,
}

impl Intents {
    /// The floor that [`super::decide`] may use. `None` when an intent may be missing: then no
    /// section counts as "not tried".
    pub(crate) fn proven_floor(&self) -> Option<Floor> {
        self.floor
            .filter(|_| self.stable && self.unreadable.is_empty())
    }
}

/// The records of older generations below `touched/`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct TouchedRecords {
    /// The records that can be read.
    pub(crate) records: BTreeMap<TouchedId, Touched>,
    /// The paths below `touched/` of those that cannot be read. They stay.
    pub(crate) unreadable: Vec<String>,
}

/// The folder of one sink.
#[derive(Clone)]
pub(crate) struct Records {
    io: IoContext,
    root: LocatedPath,
}

impl Records {
    /// The records in the folder `root`, `sinks/<sink id>` below the checkpoint root.
    pub(crate) fn new(io: IoContext, root: LocatedPath) -> Self {
        Self { io, root }
    }

    /// The file or folder with this path below the root.
    fn at(&self, name: &str) -> LocatedPath {
        let mut at = self.root.clone();
        for part in name.split('/') {
            at.path = at.path.join(part);
        }
        at.display = format!("{}/{name}", self.root.display.trim_end_matches('/'));
        at
    }

    /// Creates a file. `false`: there is one with other contents. One with the same contents is
    /// this file: the answer to an earlier request got lost.
    async fn create(&self, name: &str, bytes: Vec<u8>) -> Result<bool> {
        let at = self.at(name);
        let put = self
            .io
            .put_if_absent(&at.store, &at.path, bytes.clone().into())
            .await?;
        match put {
            PutIfAbsent::Created => Ok(true),
            PutIfAbsent::Exists => {
                let found = self.io.get_object(&at.store, &at.path).await?;
                Ok(found.is_some_and(|found| found[..] == bytes[..]))
            }
            PutIfAbsent::Unsupported => Err(RecordsError::Unsupported(at.display)),
        }
    }

    /// Creates a file under the first free name from the number `n` on, and returns its id.
    async fn create_numbered<I: Display>(
        &self,
        folder: &str,
        n: u64,
        id: impl Fn(u64) -> I,
        bytes: Vec<u8>,
    ) -> Result<I> {
        for n in n..n.saturating_add(NUMBERS) {
            let id = id(n);
            if self
                .create(&format!("{folder}/{id}"), bytes.clone())
                .await?
            {
                return Ok(id);
            }
        }
        let first = self.at(&format!("{folder}/{}", id(n)));
        Err(RecordsError::Taken(first.display))
    }

    /// Creates a file, or keeps the one that is there if it `covers` the record. Returns what the
    /// file holds.
    async fn create_or_keep<T: Serialize + DeserializeOwned>(
        &self,
        name: &str,
        record: T,
        covers: impl Fn(&T, &T) -> bool,
    ) -> Result<T> {
        if self.create(name, defer::serialize(&record)?).await? {
            return Ok(record);
        }
        let path = || self.at(name).display;
        // `None`: it was deleted since. The next try can create it.
        let Some(bytes) = self.read(name).await? else {
            return Err(RecordsError::Taken(path()));
        };
        let found: T = defer::parse(&bytes).map_err(|e| RecordsError::Unreadable {
            path: path(),
            reason: e.to_string(),
        })?;
        if covers(&found, &record) {
            Ok(found)
        } else {
            Err(RecordsError::Taken(path()))
        }
    }

    async fn read(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let at = self.at(name);
        let bytes = self.io.get_object(&at.store, &at.path).await?;
        Ok(bytes.map(|bytes| bytes.to_vec()))
    }

    /// Reads files of `folder`. One that is gone by now is left out.
    async fn read_all<K>(
        &self,
        folder: &str,
        names: impl IntoIterator<Item = (K, String)>,
    ) -> Result<Vec<(K, String, Vec<u8>)>> {
        let read = |(key, name): (K, String)| async move {
            let bytes = self.read(&format!("{folder}/{name}")).await?;
            Ok::<_, RecordsError>(bytes.map(|bytes| (key, name, bytes)))
        };
        let read: Vec<_> = futures::stream::iter(names)
            .map(read)
            .buffer_unordered(PARALLEL)
            .try_collect()
            .await?;
        Ok(read.into_iter().flatten().collect())
    }

    /// The paths of all files below `folder`, relative to it.
    async fn list(&self, folder: &str) -> Result<BTreeSet<String>> {
        let at = self.at(folder);
        let files = self.io.list(&at.store, &at.path).await?;
        Ok(files
            .iter()
            .filter_map(|file| {
                let parts = file.location.prefix_match(&at.path)?;
                let parts: Vec<_> = parts.map(|part| part.as_ref().to_owned()).collect();
                Some(parts.join("/"))
            })
            .collect())
    }

    /// Deletes files of `folder`. Tries all of them, then returns the first error. A file that is
    /// gone counts as deleted.
    async fn delete(&self, folder: &str, names: impl IntoIterator<Item = String>) -> Result<()> {
        let delete = |name: String| async move {
            let at = self.at(&format!("{folder}/{name}"));
            self.io.delete(&at.store, &at.path).await
        };
        let done: Vec<_> = futures::stream::iter(names)
            .map(delete)
            .buffer_unordered(PARALLEL)
            .collect()
            .await;
        Ok(done.into_iter().collect::<Result<(), KrishivError>>()?)
    }

    /// Writes an intent of up to [`intent::MAX_TABLES`] tables. `n` is a number that this
    /// generation has not used for the group, as far as the caller knows.
    pub(crate) async fn write_intent(
        &self,
        group: u64,
        generation: u64,
        n: u64,
        tables: Vec<TableIntent>,
    ) -> Result<IntentId> {
        let id = |n| IntentId {
            group,
            generation,
            n,
        };
        let bytes = intent::serialize(tables)?;
        self.create_numbered("intents", n, id, bytes).await
    }

    /// Reads all intents. Another coordinator may add and delete some meanwhile, so the floor
    /// counts as proof only if a second listing after the reads gives the same files.
    pub(crate) async fn intents(&self) -> Result<Intents> {
        let mut names = self.list("intents").await?;
        let mut tries = 1;
        loop {
            let mut intents = self.read_intents(&names).await?;
            let after = self.list("intents").await?;
            intents.stable = names == after;
            if intents.stable || tries == LISTINGS {
                return Ok(intents);
            }
            names = after;
            tries += 1;
        }
    }

    async fn read_intents(&self, names: &BTreeSet<String>) -> Result<Intents> {
        // Collected: a lazy iterator over references would make the future not `Send`.
        let ids: Vec<_> = names
            .iter()
            .filter_map(|name| Some((IntentId::parse(name)?, name.clone())))
            .collect();
        let mut intents = Intents {
            floor: intent::floor(names.iter().map(String::as_str)),
            floor_files: names
                .iter()
                .filter(|name| intent::floor([name.as_str()]).is_some())
                .cloned()
                .collect(),
            ..Intents::default()
        };
        for (id, name, bytes) in self.read_all("intents", ids).await? {
            match intent::parse(&bytes) {
                Ok(tables) => {
                    intents.records.insert(id, tables);
                }
                Err(e) => {
                    tracing::warn!(path = self.at(&format!("intents/{name}")).display, error = %e,
                        "an intent record of the dynamic Iceberg sink cannot be read");
                    intents.unreadable.push(name);
                }
            }
        }
        intents.unreadable.sort();
        Ok(intents)
    }

    /// Raises the floor. Only a first start, when no manifest names the sink, writes
    /// [`Floor::Start`]. In any other start a missing floor means that intents may be missing.
    pub(crate) async fn write_floor(&self, floor: Floor, generation: u64) -> Result<()> {
        let name = format!("intents/{}", intent::floor_path(floor, generation));
        // Only the name counts. Not empty: a listing may take an empty object for a folder's marker.
        self.create(&name, br#"{"version":1}"#.to_vec()).await?;
        Ok(())
    }

    /// Does what [`super::clean::plan_intents`] planned for `intents`. An error leaves the later
    /// steps undone: the next cleanup plans them again.
    pub(crate) async fn clean_intents(
        &self,
        intents: &Intents,
        plan: &IntentPlan,
        generation: u64,
    ) -> Result<()> {
        let names = |ids: &[IntentId]| ids.iter().map(IntentId::to_string).collect::<Vec<_>>();
        self.delete("intents", names(&plan.superseded)).await?;
        let mut floors = intents.floor_files.clone();
        if let Some(floor) = plan.floor {
            self.write_floor(floor, generation).await?;
            floors.push(intent::floor_path(floor, generation));
        }
        self.delete("intents", names(&plan.expired)).await?;
        let floors: Vec<&str> = floors.iter().map(String::as_str).collect();
        let old: Vec<_> = old_floors(&floors).into_iter().map(str::to_owned).collect();
        self.delete("intents", old).await
    }

    /// Stores the sections of `group` that a table could not take. Only then may the group count
    /// as committed. Returns the record that is in storage: after a fall-back to an older
    /// checkpoint an earlier one may be there, and its files are the ones to commit.
    ///
    /// The caller leaves out epochs that a deferred record of another group has. `key` is the
    /// [`defer::table_key`] of the record's table and branch.
    ///
    /// # Errors
    /// [`RecordsError::Taken`] if the earlier record lacks an epoch of this one.
    pub(crate) async fn write_deferred<F: Serialize + DeserializeOwned>(
        &self,
        key: &str,
        group: u64,
        record: Deferred<F>,
    ) -> Result<Deferred<F>> {
        let covers = |found: &Deferred<F>, new: &Deferred<F>| {
            let epochs: HashSet<u64> = found.sections.iter().map(|s| s.epoch).collect();
            found.branch == new.branch && new.sections.iter().all(|s| epochs.contains(&s.epoch))
        };
        let name = format!("deferred/{}", defer::path(key, group));
        self.create_or_keep(&name, record, covers).await
    }

    /// All deferred records, by [`defer::table_key`] and group. A record that is gone since the listing
    /// is left out: its sections are in the table.
    ///
    /// # Errors
    /// A record that cannot be read is an error, since its rows are in no table yet.
    pub(crate) async fn deferred<F: DeserializeOwned>(
        &self,
    ) -> Result<BTreeMap<String, BTreeMap<u64, Deferred<F>>>> {
        let names = self.list("deferred").await?;
        let keys = names.into_iter().filter_map(|name| {
            let (key, group) = defer::parse_path(&name)?;
            Some(((key.to_owned(), group), name))
        });
        let mut tables = BTreeMap::<_, BTreeMap<_, _>>::new();
        for ((key, group), name, bytes) in self.read_all("deferred", keys).await? {
            let record = defer::parse(&bytes).map_err(|e| RecordsError::Unreadable {
                path: self.at(&format!("deferred/{name}")).display,
                reason: e.to_string(),
            })?;
            tables.entry(key).or_default().insert(group, record);
        }
        Ok(tables)
    }

    /// Deletes a table's deferred records of these groups, once their sections are in the table
    /// ([`defer::Batch::taken`]) or their [`Skipped`] record is written.
    pub(crate) async fn delete_deferred(&self, key: &str, groups: &[u64]) -> Result<()> {
        let names: Vec<_> = groups
            .iter()
            .map(|group| defer::path(key, *group))
            .collect();
        self.delete("deferred", names).await
    }

    /// Stores which rows of `group` never go into a table. Returns the record that is in storage.
    ///
    /// # Errors
    /// [`RecordsError::Taken`] if an earlier record lacks an epoch of this one.
    pub(crate) async fn write_skipped(
        &self,
        key: &str,
        group: u64,
        record: Skipped,
    ) -> Result<Skipped> {
        let covers = |found: &Skipped, new: &Skipped| {
            new.rows.keys().all(|epoch| found.rows.contains_key(epoch))
        };
        let name = format!("skipped/{}", defer::path(key, group));
        self.create_or_keep(&name, record, covers).await
    }

    /// Stores a prepared transaction that is too large for the manifest. `name` is its path below
    /// `txns/`, whose files only the coordinator deletes.
    pub(crate) async fn write_txn(&self, name: &str, bytes: Vec<u8>) -> Result<()> {
        let name = format!("txns/{name}");
        if self.create(&name, bytes).await? {
            Ok(())
        } else {
            Err(RecordsError::Taken(self.at(&name).display))
        }
    }

    /// Reads a file of `txns/`; `None` when it is gone.
    pub(crate) async fn read_txn(&self, name: &str) -> Result<Option<Vec<u8>>> {
        self.read(&format!("txns/{name}")).await
    }

    /// Stores the folders that a task is about to write to for the first time. It opens no file
    /// in them before this returned. `id.n` is the first number to try.
    pub(crate) async fn write_touched(&self, id: TouchedId, record: &Touched) -> Result<TouchedId> {
        let bytes = defer::serialize(record)?;
        self.create_numbered("touched", id.n, |n| TouchedId { n, ..id }, bytes)
            .await
    }

    /// The touched records of the generations before `generation`.
    pub(crate) async fn touched_before(&self, generation: u64) -> Result<TouchedRecords> {
        let names = self.list("touched").await?;
        let ids = names.into_iter().filter_map(|name| {
            let id = TouchedId::parse(&name).filter(|id| id.generation < generation)?;
            Some((id, name))
        });
        let mut touched = TouchedRecords::default();
        for (id, name, bytes) in self.read_all("touched", ids).await? {
            match defer::parse(&bytes) {
                Ok(record) => {
                    touched.records.insert(id, record);
                }
                Err(e) => {
                    tracing::warn!(path = self.at(&format!("touched/{name}")).display, error = %e,
                        "a touched record of the dynamic Iceberg sink cannot be read");
                    touched.unreadable.push(name);
                }
            }
        }
        touched.unreadable.sort();
        Ok(touched)
    }

    /// Deletes touched records whose folders are clean ([`Touched::is_done`]).
    pub(crate) async fn delete_touched(&self, ids: &[TouchedId]) -> Result<()> {
        let names: Vec<_> = ids.iter().map(TouchedId::to_string).collect();
        self.delete("touched", names).await
    }
}

/// Those of the data files `urls` that are not in storage any more, each once, in order. Asked
/// before every commit of deferred sections: another engine's orphan cleanup may have deleted
/// files that no snapshot names.
pub(crate) async fn missing_files<'a>(
    io: &IoContext,
    paths: &dyn PathLocator,
    urls: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<String>> {
    let mut files = Vec::new();
    for url in urls.into_iter().collect::<BTreeSet<_>>() {
        files.push((url.to_owned(), paths.locate(url)?));
    }
    let head = |(url, at): (String, LocatedPath)| async move {
        let found = io.head(&at.store, &at.path).await?;
        Ok::<_, RecordsError>(found.is_none().then_some(url))
    };
    let missing: Vec<_> = futures::stream::iter(files)
        .map(head)
        .buffered(PARALLEL)
        .try_collect()
        .await?;
    Ok(missing.into_iter().flatten().collect())
}

#[cfg(test)]
pub(super) mod tests;
