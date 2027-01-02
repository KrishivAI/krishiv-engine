// SPDX-License-Identifier: Apache-2.0
//! `SessionCatalog`'s methods: temporary tables and views, the current catalog, namespace and SQL path.

use std::borrow::Cow;

use super::*;
use crate::python_sources::is_python_source_name;

/// What renaming a temporary entry did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TempRename {
    /// Renamed.
    Renamed,
    /// There is no entry of the old name.
    Missing,
    /// The new name is taken.
    Taken,
}

/// The key of a temporary view or table named `name`, as Spark's `SessionCatalog.formatTableName`:
/// the name as written when `case_sensitive`, else lower-cased. Entries are found by exact key and
/// listed by it, so what a name reaches depends on the setting at both the create and the lookup
/// (Spark 4.2.0 run, `tests/temp_view_case.rs`). Each entry also keeps the name it was created
/// with ([`SessionCatalog::registered_name`]).
pub(crate) fn key_of(name: &str, case_sensitive: bool) -> Cow<'_, str> {
    if case_sensitive {
        Cow::Borrowed(name)
    } else {
        Cow::Owned(krishiv_types::fold_name(name))
    }
}

/// Entries taken out of a map, for the caller to drop once it holds no lock.
type Garbage = Vec<(String, Arc<TempTable>)>;

/// What a create of a temporary view did ([`SessionCatalog::put_view`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Put {
    /// The view is kept.
    Done,
    /// Nothing changed: the name exists.
    Exists,
    /// Nothing changed: the session holds as many views as it may.
    Full,
}

impl SessionCatalog {
    /// A session's catalog over the runtime's permanent `store` and
    /// `warehouse`, with its principal's `global` temporary views.
    pub(crate) fn over(
        store: Arc<InMemoryCatalogStore>,
        warehouse: Arc<Warehouse>,
        global: Arc<GlobalViews>,
    ) -> Self {
        Self {
            tables: RwLock::default(),
            sources: std::sync::Mutex::default(),
            frozen: std::sync::Mutex::default(),
            epoch: AtomicU64::new(0),
            hidden: AtomicU64::new(0),
            global,
            store,
            warehouse,
            position: RwLock::default(),
            path: RwLock::default(),
            temp_loads: tokio::sync::Mutex::new(()),
        }
    }

    /// A catalog over the same permanent store and warehouse holding this
    /// one's temporary tables and views, current catalog, namespace and
    /// path; later changes to either do not reach the other. Script
    /// results no copied view pins are left out: their frames belong to
    /// this catalog's session. The global temporary views are shared, not
    /// copied, as Spark's `cloneSession` shares them.
    pub(crate) fn copy(&self) -> Self {
        let mut tables = self
            .tables
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        script_results::leave_out(&mut tables);
        // The operations that hold a source's derived name are this session's; a copied view reads
        // the source through its own pin.
        tables.retain(|key, _| !is_python_source_name(key));
        let position = self
            .position
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let path = self
            .path
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Self {
            tables: RwLock::new(tables),
            sources: std::sync::Mutex::default(),
            frozen: std::sync::Mutex::default(),
            epoch: AtomicU64::new(0),
            hidden: AtomicU64::new(self.hidden.load(Ordering::Acquire)),
            global: Arc::clone(&self.global),
            store: Arc::clone(&self.store),
            warehouse: Arc::clone(&self.warehouse),
            position: RwLock::new(position),
            path: RwLock::new(path),
            temp_loads: tokio::sync::Mutex::new(()),
        }
    }

    /// Hands each temporary table over a source, and each view's pin of one, to `host`
    /// ([`TableProvider::rebound`](krishiv_exec::TableProvider::rebound)). Entries of one table stay entries
    /// of one table, so views over one load keep sharing its partitions. The global temporary views are
    /// shared with other sessions and keep theirs. The tables' own code runs with no lock held, since it may
    /// ask this catalog; an entry replaced meanwhile stays as it is.
    pub(crate) fn rebind_sources(&self, host: &dyn std::any::Any) {
        // Dropped after the lock, as are the replaced entries: an old table may release what it holds
        // elsewhere.
        let entries: Vec<(String, Arc<TempTable>)> = self
            .tables
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(key, (_, entry))| (key.clone(), Arc::clone(entry)))
            .collect();
        // By the address of the old table, which `entries` keeps alive.
        let mut by_table = std::collections::HashMap::new();
        let mut rebound = Vec::new();
        for (key, old) in &entries {
            let TempTable::Provider {
                columns,
                table,
                code: code @ (SourceCode::Client | SourceCode::Embedder),
            } = &**old
            else {
                continue;
            };
            let new = by_table
                .entry(Arc::as_ptr(table).cast::<()>())
                .or_insert_with(|| table.rebound(host));
            if let Some(new) = new {
                let new = Arc::new(TempTable::Provider {
                    columns: columns.clone(),
                    table: Arc::clone(new),
                    code: *code,
                });
                rebound.push((key, old, new));
            }
        }
        let mut changed = false;
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        for (key, old, new) in rebound {
            if let Some((_, entry)) = tables.get_mut(key)
                && Arc::ptr_eq(entry, old)
            {
                *entry = new;
                changed = true;
            }
        }
        if changed {
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
        drop(tables);
    }

    /// Adds or replaces `name`, removing the snapshot pins the old entry
    /// owned that no other live view still owns.
    pub(crate) fn put(&self, name: &str, table: TempTable, case_sensitive: bool) {
        self.put_with_pins(name, table, Vec::new(), false, case_sensitive);
    }

    /// The map and epoch `name` lives in: the shared global views for a global key or a global
    /// view's pin, else the session's own.
    fn map_of(&self, name: &str) -> (&RwLock<super::global_views::Entries>, &AtomicU64) {
        if is_shared_name(name) {
            (&self.global.tables, &self.global.epoch)
        } else {
            (&self.tables, &self.epoch)
        }
    }

    /// Adds `table` as `name`, or replaces it unless `only_new`. With a `limit`, a new name that
    /// would be one more than that many views ([`names`](Self::names)) is not added; the count and
    /// the insert share one critical section, so concurrent creates cannot pass it together.
    pub(crate) fn put_view(
        &self,
        name: &str,
        table: TempTable,
        only_new: bool,
        limit: Option<usize>,
        case_sensitive: bool,
    ) -> Put {
        let (put, dropped) =
            self.put_collecting(name, table, Vec::new(), only_new, limit, case_sensitive);
        drop(dropped);
        put
    }

    /// Adds or replaces `name`, inserting `new_pins` (the hidden entries a view pins) in the
    /// same critical section: no concurrent `put` or `drop_table` can collect a new pin between
    /// its insert and the view's, which would leave the view reading a missing entry. With
    /// `only_new`, an existing `name` is kept and the answer is false; the test and the insert
    /// share that critical section, so of two creates one fails.
    /// A global view goes into the shared map with its pins, which are global pins
    /// ([`pin_temp_tables`] with `global`).
    pub(crate) fn put_with_pins(
        &self,
        name: &str,
        table: TempTable,
        new_pins: Vec<(String, Arc<TempTable>)>,
        only_new: bool,
        case_sensitive: bool,
    ) -> bool {
        let (put, dropped) =
            self.put_collecting(name, table, new_pins, only_new, None, case_sensitive);
        drop(dropped);
        put == Put::Done
    }

    /// [`put_with_pins`](Self::put_with_pins) that hands back what the inserts displaced and the collection
    /// removed instead of dropping it: a caller holding another lock drops it after releasing that one.
    #[must_use = "drop the entries after releasing every lock"]
    fn put_collecting(
        &self,
        name: &str,
        table: TempTable,
        new_pins: Vec<(String, Arc<TempTable>)>,
        only_new: bool,
        limit: Option<usize>,
        case_sensitive: bool,
    ) -> (Put, Garbage) {
        let (map, epoch) = self.map_of(name);
        let mut tables = map.write().unwrap_or_else(PoisonError::into_inner);
        let held = Self::holds(&tables, name, case_sensitive);
        if only_new && held {
            return (Put::Exists, Vec::new());
        }
        if limit.is_some_and(|most| !held && Self::listed(&tables).count() >= most) {
            return (Put::Full, Vec::new());
        }
        // What the inserts displace and the collection removes is dropped after the lock goes: a dropped
        // entry can run arbitrary drops (a Python source's closure owns the guards of the sources it reads,
        // whose drop takes this lock again).
        let mut dropped = Vec::new();
        for (hidden, table) in new_pins {
            dropped.extend(tables.insert(hidden.clone(), (hidden, table)));
        }
        let key = key_of(name, case_sensitive).into_owned();
        dropped.extend(tables.insert(key, (name.to_owned(), Arc::new(table))));
        dropped.extend(Self::collect_garbage(&mut tables));
        epoch.fetch_add(1, Ordering::AcqRel);
        drop(tables);
        (Put::Done, dropped)
    }

    /// [`exists`](Self::exists) under a lock the caller holds.
    fn holds(
        tables: &BTreeMap<String, (String, Arc<TempTable>)>,
        name: &str,
        case_sensitive: bool,
    ) -> bool {
        !is_hidden_name(name) && tables.contains_key(key_of(name, case_sensitive).as_ref())
    }

    /// Takes out the hidden entries nothing needs; the caller holds the write lock, bumps the epoch, and
    /// drops what comes back after releasing the lock.
    #[must_use = "drop the entries after releasing the map's lock"]
    pub(super) fn collect_garbage(
        tables: &mut BTreeMap<String, (String, Arc<TempTable>)>,
    ) -> Vec<(String, Arc<TempTable>)> {
        let mut live = BTreeSet::new();
        // A hidden copy no frame holds goes now, and its pins with it, unless a view pins it.
        let mut unheld = Vec::new();
        for (key, (_, table)) in tables.iter() {
            if let TempTable::View { pins, .. } = &**table {
                if script_results::is_unheld(key, table) {
                    unheld.push((key, pins));
                } else {
                    live.extend(pins.iter().cloned());
                }
            }
        }
        while let Some(at) = unheld.iter().position(|(key, _)| live.contains(*key)) {
            live.extend(unheld.swap_remove(at).1.iter().cloned());
        }
        script_results::retain(tables, &live)
    }

    /// Hands out the next hidden name snapshot pins use: no SQL text
    /// spells it, so snapshot views read it however the session's names
    /// change afterwards. The caller inserts the entry with
    /// [`SessionCatalog::put_with_pins`], which stores the pins and the owning
    /// view atomically. A `global` view's pins take names of the shared set's
    /// counter, so two sessions never hand out the same one.
    pub(super) fn next_hidden_name(&self, global: bool) -> String {
        if global {
            return self.global.next_pin_name();
        }
        format!(
            "{HIDDEN_PREFIX}{}",
            self.hidden.fetch_add(1, Ordering::AcqRel)
        )
    }

    /// Removes `name` (and the snapshot pins it owned that no other live
    /// view still owns); whether it existed. Hidden names are never
    /// removed this way: dropping one behaves as if it did not exist. Nor is a Python data source's
    /// derived name, which goes with its last holder ([`Self::release_source`]).
    pub(crate) fn drop_table(&self, name: &str, case_sensitive: bool) -> bool {
        if is_hidden_name(name) || is_python_source_name(name) {
            return false;
        }
        let (removed, dropped) = self.remove_entry(name, case_sensitive);
        drop(dropped);
        removed.is_some()
    }

    /// Takes a hold on the derived name `name` of a Python data source, putting the entry `table`
    /// gives when nothing holds it yet: the holders share the first one's entry.
    pub(crate) fn hold_source(&self, name: &str, table: TempTable) {
        let mut sources = self.sources.lock().unwrap_or_else(PoisonError::into_inner);
        let held = sources.entry(krishiv_types::fold_name(name)).or_insert(0);
        *held += 1;
        let dropped = if *held == 1 {
            self.put_collecting(name, table, Vec::new(), false, None, false)
                .1
        } else {
            Vec::new()
        };
        // Dropped after `sources` is released: a displaced entry's drop can be a `release_source`.
        drop(sources);
        drop(dropped);
    }

    /// Gives one hold of [`Self::hold_source`] back; the entry goes with the last.
    pub(crate) fn release_source(&self, name: &str) {
        let key = krishiv_types::fold_name(name);
        let (removed, dropped) = {
            let mut sources = self.sources.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(held) = sources.get_mut(&key) else {
                return;
            };
            *held -= 1;
            if *held != 0 {
                return;
            }
            sources.remove(&key);
            // Removed under the lock, so a racing `hold_source` of the name never loses its new entry.
            self.remove_entry(name, false)
        };
        // Dropped with no lock held: the entry's source may own a guard of another derived name, whose drop
        // is a `release_source` that takes `sources` (and the table map) again.
        drop(removed);
        drop(dropped);
    }

    /// The derived names held now: tests only.
    #[cfg(test)]
    pub(crate) fn sources_held(&self) -> usize {
        self.sources
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Removes the entry `name`, whatever it is, and hands it back (`None` when there was none). The caller
    /// drops it: a dropped entry can run arbitrary drops (a Python source's closure owns the guards of the
    /// sources it reads), which must not run while this map's lock is held.
    /// The garbage the removal collected comes back too, for the caller to drop under no lock.
    #[must_use = "drop the entries after releasing every lock"]
    fn remove_entry(&self, name: &str, case_sensitive: bool) -> (Option<Arc<TempTable>>, Garbage) {
        let (map, epoch) = self.map_of(name);
        let mut tables = map.write().unwrap_or_else(PoisonError::into_inner);
        let removed = tables.remove(key_of(name, case_sensitive).as_ref());
        let mut dropped = Vec::new();
        if removed.is_some() {
            dropped = Self::collect_garbage(&mut tables);
            epoch.fetch_add(1, Ordering::AcqRel);
        }
        drop(tables);
        (removed.map(|(_, table)| table), dropped)
    }

    /// Renames the temporary entry `from` to `to` (`SessionCatalog.renameTempView`): the entry keeps its
    /// definition and pins; nothing changes unless it is [`TempRename::Renamed`]. Hidden names never exist for
    /// this call, nor does a Python data source's derived name.
    pub(crate) fn rename_table(&self, from: &str, to: &str, case_sensitive: bool) -> TempRename {
        // A global view moves within the shared set and a local one within the session's: an entry never
        // crosses between them.
        if [from, to]
            .iter()
            .any(|n| is_hidden_name(n) || is_python_source_name(n))
            || is_shared_name(from) != is_shared_name(to)
        {
            return TempRename::Missing;
        }
        let (map, epoch) = self.map_of(from);
        let mut tables = map.write().unwrap_or_else(PoisonError::into_inner);
        if !Self::holds(&tables, from, case_sensitive) {
            return TempRename::Missing;
        }
        if Self::holds(&tables, to, case_sensitive) {
            return TempRename::Taken;
        }
        let Some(entry) = tables.remove(key_of(from, case_sensitive).as_ref()) else {
            // `holds` said it exists and the write lock is held: unreachable, but the honest answer.
            return TempRename::Missing;
        };
        tables.insert(key_of(to, case_sensitive).into_owned(), entry);
        epoch.fetch_add(1, Ordering::AcqRel);
        TempRename::Renamed
    }

    /// The names the views are listed by ([`key_of`]), in order, without snapshot pins and Python
    /// data sources' derived names.
    pub(crate) fn names(&self) -> Vec<String> {
        Self::listed(&self.tables.read().unwrap_or_else(PoisonError::into_inner))
            .cloned()
            .collect()
    }

    /// The listed names of [`names`](Self::names) in a map the caller holds locked.
    fn listed(tables: &super::global_views::Entries) -> impl Iterator<Item = &String> {
        tables
            .keys()
            .filter(|n| !n.starts_with(HIDDEN_PREFIX) && !is_python_source_name(n))
    }

    /// The names the global temporary views are listed by, in order: the principal's, made
    /// in any of its sessions.
    pub(crate) fn global_names(&self) -> Vec<String> {
        self.global
            .tables
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .filter_map(|n| n.strip_prefix(GLOBAL_PREFIX).map(str::to_owned))
            .collect()
    }

    /// The namespace bare table names resolve in.
    pub(crate) fn current_namespace(&self) -> String {
        self.position_pair().1
    }

    /// The current catalog's canonical name and namespace, read together.
    pub(crate) fn position_pair(&self) -> (String, String) {
        let p = self.position.read().unwrap_or_else(PoisonError::into_inner);
        let catalog = if p.0.is_empty() { CATALOG } else { &p.0 };
        let namespace = if p.1.is_empty() { NAMESPACE } else { &p.1 };
        (catalog.to_owned(), namespace.to_owned())
    }

    /// The current catalog's canonical name and its namespace as parts, read together: none for
    /// `system`, the current database for `spark_catalog`, and for a declared catalog the
    /// namespace `USE` named in it (none after `USE <catalog>`, as Spark 4.1 shows `''`).
    pub(crate) fn position_parts(&self) -> (String, Vec<String>) {
        let p = self.position.read().unwrap_or_else(PoisonError::into_inner);
        if p.0.is_empty() || p.0 == CATALOG {
            let namespace = if p.1.is_empty() { NAMESPACE } else { &p.1 };
            (CATALOG.to_owned(), vec![namespace.to_owned()])
        } else if crate::system::is_system(&p.0) {
            (p.0.clone(), Vec::new())
        } else {
            (p.0.clone(), p.2.clone())
        }
    }

    /// [`Self::position_pair`] and the declared namespace's parts (none unless the current
    /// catalog is a declared one), read together so a concurrent `USE` cannot split them.
    pub(crate) fn position_with_declared(&self) -> (String, String, Vec<String>) {
        let p = self.position.read().unwrap_or_else(PoisonError::into_inner);
        let catalog = if p.0.is_empty() { CATALOG } else { &p.0 };
        let namespace = if p.1.is_empty() { NAMESPACE } else { &p.1 };
        let declared = if catalog == CATALOG || crate::system::is_system(&p.0) {
            Vec::new()
        } else {
            p.2.clone()
        };
        (catalog.to_owned(), namespace.to_owned(), declared)
    }

    /// The stored path entries, `None` for the default.
    pub(crate) fn stored_path(&self) -> Option<Vec<crate::sql_path::Entry>> {
        self.path
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// `SET PATH`: stores the expanded entries.
    pub(crate) fn set_path(&self, entries: Vec<crate::sql_path::Entry>) {
        *self.path.write().unwrap_or_else(PoisonError::into_inner) = Some(entries);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// The SQL path as parts, `CURRENT_SCHEMA` resolved; `default_conf` is
    /// `krishiv.sql.defaultPath`, read when no `SET PATH` ran.
    pub(crate) fn sql_path(&self, default_conf: &str) -> Vec<Vec<String>> {
        let entries = self
            .stored_path()
            .unwrap_or_else(|| crate::sql_path::default_entries(default_conf));
        let current = self.current_position();
        entries.iter().map(|e| e.parts(&current)).collect()
    }

    /// The current catalog and namespace as path parts: `[spark_catalog,
    /// db]`, or `[system]`.
    pub(crate) fn current_position(&self) -> Vec<String> {
        let (catalog, namespace) = self.position_parts();
        std::iter::once(catalog).chain(namespace).collect()
    }

    /// The current catalog's canonical name.
    pub(crate) fn current_catalog(&self) -> String {
        self.position_pair().0
    }

    /// `USE <catalog>`: a no-op when `catalog` is current, else its default
    /// namespace (the default database for `spark_catalog`, none for `system`).
    pub(crate) fn use_catalog(&self, catalog: &str) {
        {
            let mut p = self
                .position
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let current = if p.0.is_empty() {
                CATALOG
            } else {
                p.0.as_str()
            };
            if current == catalog {
                return;
            }
            *p = (catalog.to_owned(), String::new(), Vec::new());
        }
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// `USE namespace`.
    pub(crate) fn use_namespace(&self, namespace: &str) {
        namespace.clone_into(
            &mut self
                .position
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .1,
        );
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// What a cached analysis depends on: temporary views, global ones
    /// (another session's change too) and permanent tables all bump it.
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
            + self.global.epoch.load(Ordering::Acquire)
            + self.store.epoch()
    }

    /// The entry `name` ([`key_of`]). Unlike [`exists`](Self::exists),
    /// hidden names resolve here: snapshot views read their pins through
    /// this. User input never reaches a pin: [`expand_temp_views`]
    /// reports a read of one as a missing table before analysis loads
    /// anything, and creating or dropping one behaves as missing too.
    pub(crate) fn get(&self, name: &str, case_sensitive: bool) -> Option<Arc<TempTable>> {
        let tables = self
            .map_of(name)
            .0
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        tables
            .get(key_of(name, case_sensitive).as_ref())
            .map(|(_, table)| Arc::clone(table))
    }

    /// Whether an entry `name` exists ([`key_of`]). Hidden
    /// names never exist for user input, however they are spelled.
    pub(crate) fn exists(&self, name: &str, case_sensitive: bool) -> bool {
        let tables = self
            .map_of(name)
            .0
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        Self::holds(&tables, name, case_sensitive)
    }

    /// The name the entry `name` finds was created with, when it [`exists`](Self::exists): what
    /// errors call it, as Spark's view description does. A rename keeps it.
    pub(crate) fn registered_name(&self, name: &str, case_sensitive: bool) -> Option<String> {
        let tables = self
            .map_of(name)
            .0
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if !Self::holds(&tables, name, case_sensitive) {
            return None;
        }
        tables
            .get(key_of(name, case_sensitive).as_ref())
            .map(|(n, _)| n.clone())
    }

    /// The number of catalog entries, snapshot pins included: tests only.
    /// [`names`](Self::names) stays the user-visible count.
    #[cfg(test)]
    pub(crate) fn entry_count(&self) -> usize {
        // Dropped frames' hidden copies go at the next change: make that change.
        self.sweep_hidden();
        // One lock at a time: the session's map, then the shared one.
        let own = self
            .tables
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        let shared = self
            .global
            .tables
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        own + shared
    }
}
