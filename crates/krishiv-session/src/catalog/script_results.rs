// SPDX-License-Identifier: Apache-2.0
//! The hidden tables that hold a SQL script's result (P2b row 15, R4): a frame reads one by a name no
//! SQL text spells, and it goes once nothing but the catalog holds it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use krishiv_exec::planner::{MemoryTable, TableProvider};
use krishiv_plan::analyzer::TableColumn;

use super::{SessionCatalog, TempTable, is_hidden_name};

/// The start (in lower case) of the hidden names of script results: a kind of [`HIDDEN_PREFIX`] name
/// that no view pins and that lives as long as a frame reads it.
pub(super) const SCRIPT_RESULT_PREFIX: &str = "__krishiv_snapshot_r";

impl SessionCatalog {
    /// Adds the hidden in-memory table `table` and returns its name, which no SQL text spells. It
    /// is removed once nothing but the catalog holds it ([`Self::collect_garbage`]), at the next
    /// change of the catalog.
    pub(crate) fn put_hidden_memory(
        &self,
        columns: Vec<TableColumn>,
        table: Arc<MemoryTable>,
    ) -> (String, Arc<TempTable>) {
        let name = format!(
            "{SCRIPT_RESULT_PREFIX}{}",
            self.hidden.fetch_add(1, Ordering::AcqRel)
        );
        let entry = Arc::new(TempTable::Memory { columns, table });
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        tables.insert(
            krishiv_types::fold_name(&name),
            (name.clone(), Arc::clone(&entry)),
        );
        // The caller's reference keeps the new entry through this collection.
        let dropped = Self::collect_garbage(&mut tables);
        self.epoch.fetch_add(1, Ordering::AcqRel);
        drop(tables);
        drop(dropped);
        (name, entry)
    }
}

impl SessionCatalog {
    /// Adds the hidden table `table`, read through its provider, and returns its name, which no SQL
    /// text spells: a row-level statement's target at the version the statement read. Like a
    /// script result it goes once nothing but the catalog holds the returned entry.
    pub(crate) fn put_hidden_provider(
        &self,
        columns: Vec<TableColumn>,
        table: Arc<dyn TableProvider>,
    ) -> (String, Arc<TempTable>) {
        let name = format!(
            "{SCRIPT_RESULT_PREFIX}{}",
            self.hidden.fetch_add(1, Ordering::AcqRel)
        );
        let entry = Arc::new(TempTable::Provider {
            columns,
            table,
            code: super::SourceCode::Engine,
        });
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        tables.insert(
            krishiv_types::fold_name(&name),
            (name.clone(), Arc::clone(&entry)),
        );
        let dropped = Self::collect_garbage(&mut tables);
        self.epoch.fetch_add(1, Ordering::AcqRel);
        drop(tables);
        drop(dropped);
        (name, entry)
    }

    /// Removes the hidden entries nothing but the catalog holds now, at once (a statement's
    /// hidden tables, such as a `MERGE` source's spill file, go when the statement ends).
    pub(crate) fn sweep_hidden(&self) {
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        let dropped = Self::collect_garbage(&mut tables);
        self.epoch.fetch_add(1, Ordering::AcqRel);
        drop(tables);
        drop(dropped);
    }
}

/// Whether `key` is a script result or a frame's hidden copy that nothing but the catalog holds.
pub(super) fn is_unheld(key: &str, table: &Arc<TempTable>) -> bool {
    key.starts_with(SCRIPT_RESULT_PREFIX) && Arc::strong_count(table) == 1
}

/// Takes out the hidden entries nothing needs: those no live view pins (`live`) and, of the script
/// results, those nothing but the catalog holds: a result frame, and every frame derived from it
/// (`DataFrame::keep`), owns its table. The caller drops what comes back once it has released the map's
/// lock: a dropped entry can run arbitrary drops.
#[must_use = "drop the entries after releasing the map's lock"]
pub(super) fn retain(
    tables: &mut BTreeMap<String, (String, Arc<TempTable>)>,
    live: &BTreeSet<String>,
) -> Vec<(String, Arc<TempTable>)> {
    let mut dropped = Vec::new();
    let all = std::mem::take(tables);
    for (key, entry) in all {
        if !is_hidden_name(&key)
            || live.contains(&key)
            || (key.starts_with(SCRIPT_RESULT_PREFIX) && Arc::strong_count(&entry.1) > 1)
        {
            tables.insert(key, entry);
        } else {
            dropped.push(entry);
        }
    }
    dropped
}

/// Drops the script results no view in `tables` pins (a copy of another catalog's map): the copy
/// has no frame that reads them, and keeping them would hold each result alive in both catalogs.
pub(super) fn leave_out(tables: &mut BTreeMap<String, (String, Arc<TempTable>)>) {
    let mut live = BTreeSet::new();
    for (_, table) in tables.values() {
        if let TempTable::View { pins, .. } = &**table {
            live.extend(pins.iter().cloned());
        }
    }
    tables.retain(|key, _| !key.starts_with(SCRIPT_RESULT_PREFIX) || live.contains(key));
    // A kept result gets a handle of the copy's own (the batches stay shared): `retain` counts
    // handles, so a handle shared with the source would keep the entry in both catalogs after each
    // drops the view that pins it.
    for (key, (_, table)) in tables.iter_mut() {
        if key.starts_with(SCRIPT_RESULT_PREFIX)
            && let TempTable::Memory {
                columns,
                table: data,
            } = &**table
        {
            *table = Arc::new(TempTable::Memory {
                columns: columns.clone(),
                table: Arc::clone(data),
            });
        }
    }
}
