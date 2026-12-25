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
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::KrishivError;

use super::payload::arrow;
use super::route::{Router, Target};
use super::task::{column, text};

/// The name of the salt column. Nothing looks it up: it is the last column of the exchange's input.
const SALT: &str = "__krishiv_salt";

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

/// Where one spelling of a table name stands: its number of salts and the next one.
#[derive(Debug, Clone, Copy)]
struct Turn {
    salts: u32,
    next: u32,
}

/// Gives each row of one producer its salt.
#[derive(Debug)]
pub(crate) struct Salter<'a> {
    router: &'a Router,
    spread: &'a Spread,
    /// The first salt dealt for a table, so that producers with few rows do not all start at 0.
    offset: u32,
    turns: HashMap<String, Turn>,
}

impl<'a> Salter<'a> {
    /// A salter for the producer with this partition index.
    pub(crate) fn new(router: &'a Router, spread: &'a Spread, producer: u32) -> Self {
        Self {
            router,
            spread,
            offset: producer,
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
        let old = batch.schema();
        let mut fields = old.fields().to_vec();
        fields.push(Arc::new(Field::new(SALT, DataType::Int32, false)));
        let schema = Schema::new_with_metadata(fields, old.metadata().clone());
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(Int32Array::from(salts)));
        RecordBatch::try_new(Arc::new(schema), columns).map_err(arrow)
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
        let salt = match self.turns.get_mut(name) {
            Some(turn) => turn.deal(),
            None => {
                let salts = self
                    .router
                    .resolve(Some(name))
                    .map_or(1, |table| self.spread.of(&table));
                let mut turn = Turn {
                    salts,
                    next: self.offset.checked_rem(salts).unwrap_or(0),
                };
                let salt = turn.deal();
                self.turns.insert(name.to_owned(), turn);
                salt
            }
        };
        i32::try_from(salt).unwrap_or(0)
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
