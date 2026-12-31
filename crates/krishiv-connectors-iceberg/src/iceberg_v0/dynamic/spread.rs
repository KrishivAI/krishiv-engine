// SPDX-License-Identifier: Apache-2.0
//! Spreading the rows of large tables over several tasks.
//!
//! The sink's input is exchanged by hash of (table name, salt), so a table's rows meet in one task
//! as long as its salt is 0, and small tables give one file per epoch. A table that wrote more than
//! its target file size in the last epoch gets `ceil(bytes / target)` salts, at most one per task,
//! and its rows are dealt to them in turn. Two salts of a table may hash to one task, so the number
//! of its tasks is at most the number of its salts.
//!
//! The salts may differ between two runs of an epoch: each run writes its own files, and only the
//! files of the run that is committed count.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::KrishivError;

use super::payload::arrow;
use super::route::{Router, Target};
use super::task::{column, text};

/// The name of the salt column. Nothing looks it up: it is the last column of the exchange's input.
const SALT: &str = "__krishiv_salt";

/// `schema` with the salt as its last column.
pub(crate) fn salted(schema: &Schema) -> SchemaRef {
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(Field::new(SALT, DataType::Int32, false)));
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// What a table wrote in the last epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Volume {
    /// The bytes of all its data files.
    pub(crate) bytes: u64,
    /// Its target file size.
    pub(crate) target: u64,
}

/// The tables whose rows go to more than one task in the coming epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Spread(HashMap<Target, u32>);

impl Spread {
    /// The spread that follows from what each table wrote in the last epoch, over `tasks` tasks.
    pub(crate) fn after(last: impl IntoIterator<Item = (Target, Volume)>, tasks: u32) -> Self {
        let wide = last.into_iter().filter_map(|(table, volume)| {
            let files = volume.bytes.div_ceil(volume.target.max(1));
            let salts = u32::try_from(files).unwrap_or(u32::MAX).min(tasks);
            (salts > 1).then_some((table, salts))
        });
        Self(wide.collect())
    }

    /// How many salts `table` has.
    pub(crate) fn of(&self, table: &Target) -> u32 {
        self.0.get(table).copied().unwrap_or(1)
    }

    /// Whether every salt is 0.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// The most table-name spellings a salter remembers before it starts over.
const MAX_NAMES: usize = 4096;

/// Where one spread table stands: its number of salts and the next one.
#[derive(Debug, Clone, Copy)]
struct Turn {
    salts: u32,
    next: u32,
}

/// Gives each row of one producer its salt.
#[derive(Debug)]
pub(crate) struct Salter {
    router: Arc<Router>,
    spread: Arc<Spread>,
    /// The first salt dealt for a table, so that producers with few rows do not all start at 0.
    offset: u32,
    /// The spread table each name stands for, `None` when it gets salt 0.
    names: HashMap<String, Option<Target>>,
    /// One turn for each spread table, however its name is spelled.
    turns: HashMap<Target, Turn>,
}

impl Salter {
    /// A salter for the producer with this partition index.
    pub(crate) fn new(router: Arc<Router>, spread: Arc<Spread>, producer: u32) -> Self {
        Self {
            router,
            spread,
            offset: producer,
            names: HashMap::new(),
            turns: HashMap::new(),
        }
    }

    /// `batch` with the salt of each row as its last column, an INT without nulls. `name` is the column
    /// of the table names.
    ///
    /// The exchange hashes `name` and this column. The other columns keep their places, so the task's
    /// `Input`, made from the schema without the salt, reads the new batch and never writes the salt.
    pub(crate) fn append(
        &mut self,
        batch: &RecordBatch,
        name: usize,
    ) -> Result<RecordBatch, KrishivError> {
        let names = text(column(batch, name)?)?;
        let salts = self.salts(names.as_string::<i32>());
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(Int32Array::from(salts)));
        RecordBatch::try_new(salted(&batch.schema()), columns).map_err(arrow)
    }

    /// The salts of the rows with these table names, in order.
    ///
    /// A name that does not resolve gets salt 0: the task that receives the row reports it.
    pub(crate) fn salts<'n>(
        &mut self,
        names: impl IntoIterator<Item = Option<&'n str>>,
    ) -> Vec<i32> {
        let names = names.into_iter();
        if self.spread.is_empty() {
            return names.map(|_| 0).collect();
        }
        names
            .map(|name| name.map_or(0, |name| self.salt(name)))
            .collect()
    }

    fn salt(&mut self, name: &str) -> i32 {
        let salt = match self.names.get(name) {
            Some(table) => table
                .as_ref()
                .and_then(|table| self.turns.get_mut(table))
                .map_or(0, Turn::deal),
            None => self.meet(name),
        };
        i32::try_from(salt).unwrap_or(0)
    }

    /// Resolves a name not in the cache and deals its first salt.
    fn meet(&mut self, name: &str) -> u32 {
        let spread = self
            .router
            .resolve(Some(name))
            .ok()
            .map(|table| (self.spread.of(&table), table))
            .filter(|(salts, _)| *salts > 1);
        let (salt, table) = match spread {
            Some((salts, table)) => {
                let next = self.offset.checked_rem(salts).unwrap_or(0);
                let turn = self.turns.entry(table.clone());
                (turn.or_insert(Turn { salts, next }).deal(), Some(table))
            }
            None => (0, None),
        };
        if self.names.len() >= MAX_NAMES {
            self.names.clear();
        }
        self.names.insert(name.to_owned(), table);
        salt
    }
}

impl Turn {
    fn deal(&mut self) -> u32 {
        let salt = self.next;
        let next = salt.saturating_add(1);
        self.next = if next < self.salts { next } else { 0 };
        salt
    }
}

#[cfg(test)]
mod tests;
