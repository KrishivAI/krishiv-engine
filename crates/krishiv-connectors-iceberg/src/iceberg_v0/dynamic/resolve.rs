// SPDX-License-Identifier: Apache-2.0
//! The tables that a task writes to, and how each type of row fits them.
//!
//! A [`Resolver`] turns a table name and a row type into the loaded table and the way to write the
//! rows. It keeps the tables by uuid, so two names of one table share an entry, and for each table
//! the answers for the last few row types. When rows do not fit what is kept, the table is loaded
//! again; when they still do not fit, the [`Changer`] creates or changes the table and it is loaded
//! once more. What is kept never decides a commit: the committer loads the table itself.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use iceberg::spec::StructType as TableStruct;
use krishiv_common::error::KrishivError;
use krishiv_types::StructType;

use super::evolve::{Column, Conflict, Fit, Rules, created, fit};
use super::requests::{Changer, Refusal};
use super::route::Target;
use super::tables::table_failed;

/// The row types that are kept per table.
const MAX_ROW_TYPES: usize = 10;

/// How often one request changes a table. More than one change is needed only when another writer
/// changes the table at the same time.
const MAX_CHANGES: usize = 4;

/// A table as the catalog has it now.
#[derive(Debug, Clone)]
pub(crate) struct Found<T> {
    pub(crate) uuid: String,
    /// The current schema.
    pub(crate) schema: TableStruct,
    /// Why the sink may not write the table, whatever the rows are.
    pub(crate) refused: Option<KrishivError>,
    /// What the writer needs: location, partition spec, write properties and credentials.
    pub(crate) table: T,
}

/// Loads tables from the catalog.
#[async_trait::async_trait]
pub(crate) trait Loader: Send + Sync {
    type Table: Send + Sync;

    /// Loads a table; `None` when the catalog proves that there is none.
    async fn load(&self, name: &Target) -> Result<Option<Found<Self::Table>>, KrishivError>;
}

/// A table and the way to write rows of one type to it.
#[derive(Debug)]
pub(crate) struct Resolved<T> {
    pub(crate) uuid: Arc<str>,
    pub(crate) table: Arc<T>,
    /// The table's columns, in its order.
    pub(crate) columns: Arc<[Column]>,
}

/// The answer for one row type.
type Answer = Result<Arc<[Column]>, KrishivError>;

struct Entry<T> {
    uuid: Arc<str>,
    schema: TableStruct,
    refused: Option<KrishivError>,
    table: Arc<T>,
    loaded: Instant,
    /// The oldest first.
    answers: VecDeque<(Arc<StructType>, Answer)>,
}

impl<T> Entry<T> {
    fn resolved(&self, columns: &Arc<[Column]>) -> Resolved<T> {
        Resolved {
            uuid: Arc::clone(&self.uuid),
            table: Arc::clone(&self.table),
            columns: Arc::clone(columns),
        }
    }

    /// Keeps the answer for a row type, in place of the one used longest ago when there are many.
    fn keep(&mut self, rows: &Arc<StructType>, answer: Answer) {
        self.answers.retain(|(r, _)| r != rows);
        if self.answers.len() >= MAX_ROW_TYPES {
            self.answers.pop_front();
        }
        self.answers.push_back((Arc::clone(rows), answer));
    }

    /// The kept answer for a row type.
    fn answer(&mut self, rows: &Arc<StructType>) -> Option<Answer> {
        let at = self.answers.iter().position(|(r, _)| r == rows)?;
        let used = self.answers.remove(at)?;
        let answer = used.1.clone();
        self.answers.push_back(used);
        Some(answer)
    }
}

struct Kept<T> {
    uuids: HashMap<Target, Arc<str>>,
    tables: HashMap<Arc<str>, Entry<T>>,
    /// Held by the one request per name that talks to the catalog.
    turns: HashMap<Target, Arc<tokio::sync::Mutex<()>>>,
    /// When the epoch started.
    epoch: Instant,
}

impl<T> Kept<T> {
    fn entry(&mut self, name: &Target) -> Option<&mut Entry<T>> {
        self.tables.get_mut(self.uuids.get(name)?)
    }
}

/// What to do for rows without a kept answer.
enum Next<T> {
    Done(Resolved<T>),
    /// The table must be created or changed first.
    Change,
    /// The kept table may be too old to say.
    Load,
}

/// Finds the table for a name and makes it fit the rows.
pub(crate) struct Resolver<L: Loader, C> {
    loader: L,
    changer: C,
    rules: Rules,
    /// The table for refused rows, which has its own rules.
    dead_letter: Option<Target>,
    /// How old a kept table can be when an epoch starts.
    refresh: Duration,
    kept: Mutex<Kept<L::Table>>,
}

impl<L: Loader, C: Changer> Resolver<L, C> {
    /// `refresh` is the option `dynamicTableRefresh`.
    pub(crate) fn new(
        loader: L,
        changer: C,
        rules: Rules,
        dead_letter: Option<Target>,
        refresh: Duration,
    ) -> Self {
        Self {
            loader,
            changer,
            rules,
            dead_letter,
            refresh,
            kept: Mutex::new(Kept {
                uuids: HashMap::new(),
                tables: HashMap::new(),
                turns: HashMap::new(),
                epoch: Instant::now(),
            }),
        }
    }

    /// Starts an epoch: tables that were loaded too long ago are loaded again when rows need them.
    pub(crate) fn start_epoch(&self, now: Instant) {
        let mut kept = lock(&self.kept);
        let Kept {
            uuids,
            tables,
            turns,
            epoch,
        } = &mut *kept;
        *epoch = now;
        tables.retain(|_, t| now.saturating_duration_since(t.loaded) < self.refresh);
        // A refusal holds for one epoch: the table may have been changed to fit since.
        for table in tables.values_mut() {
            table.answers.retain(|(_, answer)| answer.is_ok());
        }
        uuids.retain(|_, uuid| tables.contains_key(uuid));
        turns.retain(|_, turn| Arc::strong_count(turn) > 1);
    }

    /// The table `name` and the way to write rows of type `rows` to it. Creates or changes the
    /// table when the rows need it.
    ///
    /// # Errors
    /// [`Refusal::Conflict`] when these rows cannot go to the table; rows of other types still can.
    /// [`Refusal::Failed`] when the catalog failed.
    pub(crate) async fn resolve(
        &self,
        name: &Target,
        rows: &Arc<StructType>,
    ) -> Result<Resolved<L::Table>, Refusal> {
        if let Some(answer) = self.known(name, rows) {
            return answer;
        }
        let turn = Arc::clone(lock(&self.kept).turns.entry(name.clone()).or_default());
        let _turn = turn.lock().await;
        // The request before this one may have had the same rows.
        if let Some(answer) = self.known(name, rows) {
            return answer;
        }
        let mut loaded = false;
        let mut changes = 0;
        loop {
            match self.next(name, rows, loaded)? {
                Next::Done(resolved) => return Ok(resolved),
                Next::Load => {}
                Next::Change if changes == MAX_CHANGES => {
                    let reason = format!(
                        "after {MAX_CHANGES} changes it still does not have the columns of the rows"
                    );
                    return Err(Refusal::Failed(table_failed(&full_name(name), &reason)));
                }
                Next::Change => {
                    changes += 1;
                    let changed = self.changer.change(name, rows).await;
                    if let Err(Refusal::Conflict(error)) = &changed {
                        // Rows of this type come again, and must not ask each time.
                        if let Some(entry) = lock(&self.kept).entry(name) {
                            entry.keep(rows, Err(error.clone()));
                        }
                    }
                    changed?;
                }
            }
            self.load(name).await?;
            loaded = true;
        }
    }

    /// The kept answer.
    fn known(
        &self,
        name: &Target,
        rows: &Arc<StructType>,
    ) -> Option<Result<Resolved<L::Table>, Refusal>> {
        let mut kept = lock(&self.kept);
        let entry = kept.entry(name)?;
        Some(match entry.answer(rows)? {
            Ok(columns) => Ok(entry.resolved(&columns)),
            Err(conflict) => Err(Refusal::Conflict(conflict)),
        })
    }

    /// Compares the rows with the kept table. `loaded` says whether this request loaded it.
    fn next(
        &self,
        name: &Target,
        rows: &Arc<StructType>,
        loaded: bool,
    ) -> Result<Next<L::Table>, Refusal> {
        let conflict = |c: Conflict| c.into_error(&full_name(name));
        let rules = if self.dead_letter.as_ref() == Some(name) {
            self.rules.for_dead_letter()
        } else {
            self.rules
        };
        let mut kept = lock(&self.kept);
        let epoch = kept.epoch;
        let Some(entry) = kept.entry(name) else {
            if !loaded {
                return Ok(Next::Load);
            }
            // There is no table. Rows that no table can have need no call.
            return match created(rows, rules) {
                Ok(_) => Ok(Next::Change),
                Err(c) => Err(Refusal::Conflict(conflict(c))),
            };
        };
        if let Some(error) = &entry.refused {
            // As for rows that do not fit: one look per epoch, and the answer is kept.
            if !loaded && entry.loaded < epoch {
                return Ok(Next::Load);
            }
            let error = error.clone();
            entry.keep(rows, Err(error.clone()));
            return Err(Refusal::Conflict(error));
        }
        match fit(&entry.schema, rows, rules) {
            Ok(Fit::Ready(columns)) => {
                let columns: Arc<[Column]> = columns.into();
                entry.keep(rows, Ok(Arc::clone(&columns)));
                Ok(Next::Done(entry.resolved(&columns)))
            }
            // Another task often made the change already.
            Ok(Fit::Evolve(_)) if !loaded => Ok(Next::Load),
            Ok(Fit::Evolve(_)) => Ok(Next::Change),
            // The table may have been replaced; one look per epoch is enough, so that many types
            // of bad rows do not load the table for each batch.
            Err(_) if !loaded && entry.loaded < epoch => Ok(Next::Load),
            Err(c) => {
                let error = conflict(c);
                entry.keep(rows, Err(error.clone()));
                Err(Refusal::Conflict(error))
            }
        }
    }

    /// Loads the table and keeps it in place of what was kept.
    async fn load(&self, name: &Target) -> Result<(), Refusal> {
        // Taken before the call: the answer is at least this new.
        let asked = Instant::now();
        let found = self.loader.load(name).await.map_err(Refusal::Failed)?;
        let mut kept = lock(&self.kept);
        let before = kept.uuids.remove(name);
        let same = before.as_deref() == found.as_ref().map(|f| f.uuid.as_str());
        if let Some(found) = found {
            let uuid: Arc<str> = found.uuid.into();
            kept.uuids.insert(name.clone(), Arc::clone(&uuid));
            let entry = Entry {
                uuid: Arc::clone(&uuid),
                schema: found.schema,
                refused: found.refused,
                table: Arc::new(found.table),
                loaded: asked,
                answers: VecDeque::new(),
            };
            kept.tables.insert(uuid, entry);
        }
        if before.is_some() && !same {
            // A table that was dropped or replaced has no name any more.
            let Kept { uuids, tables, .. } = &mut *kept;
            let named: HashSet<&Arc<str>> = uuids.values().collect();
            tables.retain(|uuid, _| named.contains(uuid));
        }
        Ok(())
    }
}

/// The name as messages show it.
pub(crate) fn full_name(name: &Target) -> String {
    let mut parts: Vec<&str> = name.namespace.iter().map(String::as_str).collect();
    parts.push(&name.table);
    parts.join(".")
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing panics while a lock is held, and each change under it is complete.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests;
