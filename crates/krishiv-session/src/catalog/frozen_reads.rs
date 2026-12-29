// SPDX-License-Identifier: Apache-2.0
//! A `DataFrame` keeps the temporary views it was made from, as Spark's eager analysis does: after
//! `createOrReplaceTempView` or `dropTempView` of a name, a frame made before still reads what the
//! name meant then (Spark 4.2.0 run).
//!
//! The plan stays unresolved and keeps its names, so nothing changes while the names do. Each read
//! of a temporary view takes a hidden copy of the entry when the frame is made; an analysis reads
//! the copy only when the name no longer means the same entry.

use std::any::Any;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock, PoisonError, Weak};

use krishiv_common::error::KrishivError;
use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode, ReadSource};

use super::{
    GLOBAL_NAMESPACE, SessionCatalog, TempTable, ViewBinding, ViewKeeps, global_key,
    is_hidden_name, pin_temp_tables, same_name, script_results::SCRIPT_RESULT_PREFIX,
    session_view_name,
};
use crate::cache::is_cache_name;

/// The first part of a read of a hidden copy: it holds a control character and a number of this
/// process, so that no query, and no client's plan, can spell it.
fn marker() -> &'static str {
    static MARKER: LazyLock<String> = LazyLock::new(|| {
        let secret = RandomState::new().hash_one(0_u8);
        format!("\u{1}krishiv_frozen_{secret:016x}")
    });
    &MARKER
}

/// The bare read of a hidden copy that `plan` asks for, when it is one [`thaw`] wrote.
pub(super) fn frozen_target(plan: &Arc<LogicalPlan>) -> Option<Arc<LogicalPlan>> {
    let PlanNode::Read(ReadSource::Table {
        name,
        options,
        time_travel,
    }) = &plan.node
    else {
        return None;
    };
    let [first, hidden] = name.as_slice() else {
        return None;
    };
    (first == marker()).then(|| {
        let read = ReadSource::Table {
            name: vec![hidden.clone()],
            options: options.clone(),
            time_travel: time_travel.clone(),
        };
        Arc::new(LogicalPlan::new(PlanNode::Read(read)).with_origin(plan.origin))
    })
}

/// What a frame keeps for one read of a temporary view ([`crate::DataFrame`]'s `keep`).
#[derive(Debug)]
pub(crate) struct FrozenRead {
    /// The read in the frame's plan, found again by identity.
    read: Arc<LogicalPlan>,
    /// The name the read is known by, the alias its columns keep.
    alias: String,
    entry: Arc<FrozenEntry>,
}

/// A hidden copy of an entry, shared by the frames made while its names meant the same.
#[derive(Debug)]
pub(crate) struct FrozenEntry {
    /// The entry and, for a SQL view, every temporary view it follows: (catalog key, entry).
    deps: Vec<(String, Arc<TempTable>)>,
    hidden: String,
    /// Holds the copy in the catalog ([`super::script_results::retain`]).
    _copy: Arc<TempTable>,
}

impl FrozenEntry {
    /// Whether every name still means the entry it meant.
    fn is_current(&self, catalog: &SessionCatalog, case_sensitive: bool) -> bool {
        self.deps.iter().all(|(key, table)| {
            catalog
                .get(key, case_sensitive)
                .is_some_and(|now| Arc::ptr_eq(&now, table))
        })
    }
}

/// The reads of temporary views `plan` holds, each with a hidden copy of what it reads now.
/// `session_qualifier`: whether the session's Spark version reads `session.v` as a view.
pub(crate) fn freeze_reads(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    session_qualifier: bool,
) -> Result<Vec<Arc<FrozenRead>>, KrishivError> {
    let mut freezer = Freezer {
        catalog,
        case_sensitive,
        session_qualifier,
        stack: Vec::new(),
        binding: None,
    };
    freezer.reads(plan)
}

/// `plan` with each read in `reads` whose name no longer means what it did read from its copy.
pub(crate) fn thaw(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    reads: &[&FrozenRead],
    case_sensitive: bool,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let stale: Vec<&FrozenRead> = reads
        .iter()
        .copied()
        .filter(|r| !r.entry.is_current(catalog, case_sensitive))
        .collect();
    if stale.is_empty() {
        return Ok(Arc::clone(plan));
    }
    replace(plan, &stale)
}

/// `plan` with each of `reads` read from its hidden copy, under the name it had.
fn replace(
    plan: &Arc<LogicalPlan>,
    reads: &[&FrozenRead],
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if let Some(found) = reads.iter().find(|r| Arc::ptr_eq(&r.read, plan))
        && let PlanNode::Read(ReadSource::Table {
            options,
            time_travel,
            ..
        }) = &plan.node
    {
        let read = ReadSource::Table {
            name: vec![marker().to_owned(), found.entry.hidden.clone()],
            options: options.clone(),
            time_travel: time_travel.clone(),
        };
        return Ok(Arc::new(
            LogicalPlan::new(PlanNode::SubqueryAlias {
                input: Arc::new(LogicalPlan::new(PlanNode::Read(read))),
                alias: found.alias.clone(),
                columns: Vec::new(),
            })
            .with_origin(plan.origin),
        ));
    }
    let plan = Arc::clone(plan).map_children(|child| replace(&child, reads))?;
    plan.map_expressions(|expr| replace_in(&expr, reads))
}

fn replace_in(expr: &Arc<Expr>, reads: &[&FrozenRead]) -> Result<Arc<Expr>, KrishivError> {
    let expr = Arc::clone(expr).map_children(|child| replace_in(&child, reads))?;
    if let ExprNode::Subquery { kind, plan } = &expr.node {
        let replaced = replace(plan, reads)?;
        if !Arc::ptr_eq(&replaced, plan) {
            return Ok(Arc::new(Expr {
                node: ExprNode::Subquery {
                    kind: kind.clone(),
                    plan: replaced,
                },
                origin: expr.origin,
            }));
        }
    }
    Ok(expr)
}

struct Freezer<'a> {
    catalog: &'a SessionCatalog,
    case_sensitive: bool,
    /// Whether `session.v` names a temporary view (Spark 4.2); before, it is a table.
    session_qualifier: bool,
    /// The keys of the views whose copies are being made.
    stack: Vec<String>,
    /// The binding of the SQL view whose text is walked: which bare names in it are temporary.
    binding: Option<Arc<ViewBinding>>,
}

impl Freezer<'_> {
    fn reads(&mut self, plan: &Arc<LogicalPlan>) -> Result<Vec<Arc<FrozenRead>>, KrishivError> {
        let mut found = Vec::new();
        self.walk(plan, &mut Vec::new(), &mut found)?;
        Ok(found)
    }

    /// `scope` holds the names the enclosing `WITH` clauses define here: such a bare name is that
    /// definition, not a view.
    fn walk(
        &mut self,
        plan: &Arc<LogicalPlan>,
        scope: &mut Vec<String>,
        found: &mut Vec<Arc<FrozenRead>>,
    ) -> Result<(), KrishivError> {
        if let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node
            && let Some((key, alias)) = self.key_and_alias(name, scope)
            && let Some(entry) = self.freeze(&key)?
        {
            found.push(Arc::new(FrozenRead {
                read: Arc::clone(plan),
                alias,
                entry,
            }));
            return Ok(());
        }
        if let PlanNode::WithCte { input, ctes } = &plan.node {
            // Each definition sees only the ones before it, as when views are expanded
            // (`Expander::go_with_cte`): a body still reads a view of its own name.
            let outer = scope.len();
            for cte in ctes {
                self.walk(&cte.plan, scope, found)?;
                scope.push(cte.name.clone());
            }
            self.walk(input, scope, found)?;
            scope.truncate(outer);
            return Ok(());
        }
        let mut result = Ok(());
        plan.for_each_child(&mut |child| {
            if result.is_ok() {
                result = self.walk(child, scope, found);
            }
        });
        plan.for_each_expr(&mut |expr| {
            if result.is_ok() {
                result = self.walk_expr(expr, scope, found);
            }
        });
        result
    }

    fn walk_expr(
        &mut self,
        expr: &Arc<Expr>,
        scope: &mut Vec<String>,
        found: &mut Vec<Arc<FrozenRead>>,
    ) -> Result<(), KrishivError> {
        if let ExprNode::Subquery { plan, .. } = &expr.node {
            self.walk(plan, scope, found)?;
        }
        let mut result = Ok(());
        expr.for_each_child(&mut |child| {
            if result.is_ok() {
                result = self.walk_expr(child, scope, found);
            }
        });
        result
    }

    /// The catalog key and the column qualifier of a read of `name`, when it can name a temporary
    /// view: `v`, `session.v` or `global_temp.v`.
    fn key_and_alias(&self, name: &[String], scope: &[String]) -> Option<(String, String)> {
        let (key, alias) = match name {
            [view] => {
                if scope
                    .iter()
                    .any(|c| same_name(c, view, self.case_sensitive))
                {
                    return None;
                }
                // A name the view's text did not bind to a temporary object reads a table.
                if let Some(binding) = &self.binding
                    && !binding.reads_temp(self.catalog, view, self.case_sensitive)
                {
                    return None;
                }
                (view.clone(), view.clone())
            }
            [namespace, view] if namespace.eq_ignore_ascii_case(GLOBAL_NAMESPACE) => (
                global_key(view),
                format!("{GLOBAL_NAMESPACE}{}{view}", krishiv_plan::ALIAS_PART_SEP),
            ),
            _ => {
                let view = session_view_name(name).filter(|_| self.session_qualifier)?;
                (view.to_owned(), view.to_owned())
            }
        };
        (!is_hidden_name(&key) && !is_cache_name(&key)).then_some((key, alias))
    }

    /// The hidden copy of the entry `key`, or `None` when there is no such entry.
    fn freeze(&mut self, key: &str) -> Result<Option<Arc<FrozenEntry>>, KrishivError> {
        let Some(table) = self.catalog.get(key, self.case_sensitive) else {
            return Ok(None);
        };
        // Only views are kept. A table the host registered (`Session::register_batches`) is data
        // under a name, not a view: a frame follows it.
        if matches!(
            *table,
            TempTable::Memory { .. } | TempTable::Provider { .. }
        ) {
            return Ok(None);
        }
        if self.stack.iter().any(|k| k == key) {
            return Ok(None);
        }
        if let Some(entry) = self.catalog.frozen_copy_of(&table, self.case_sensitive) {
            return Ok(Some(entry));
        }
        let mut deps = vec![(key.to_owned(), Arc::clone(&table))];
        let mut new_pins = Vec::new();
        let copy = match &*table {
            TempTable::Memory { .. } | TempTable::Provider { .. } => return Ok(None),
            TempTable::Files {
                source,
                columns,
                known,
                permanent,
                partitions,
            } => TempTable::Files {
                source: source.clone(),
                columns: columns.clone(),
                known: *known,
                permanent: *permanent,
                partitions: partitions.clone(),
            },
            TempTable::View {
                plan,
                columns,
                pins,
                text,
                keeps,
                binding,
                collation,
                ansi,
            } => {
                // A SQL view follows the views it reads: its copy reads copies of them.
                self.stack.push(key.to_owned());
                let outer = std::mem::replace(&mut self.binding, binding.clone());
                let inner = self.reads(plan);
                self.binding = outer;
                self.stack.pop();
                let inner = inner?;
                for read in &inner {
                    deps.extend(read.entry.deps.iter().cloned());
                }
                let inner: Vec<&FrozenRead> = inner.iter().map(Arc::as_ref).collect();
                let mut plan = replace(plan, &inner)?;
                let mut pins = pins.clone();
                pins.extend(inner.iter().map(|r| r.entry.hidden.clone()));
                // A global view's pins live with the shared views and go when it does: the copy,
                // which is the session's, pins them again.
                if super::global_views::is_shared_name(key) {
                    let (repinned, owned, added) =
                        pin_temp_tables(self.catalog, &plan, self.case_sensitive, false)?;
                    plan = repinned;
                    pins = owned;
                    pins.extend(inner.iter().map(|r| r.entry.hidden.clone()));
                    new_pins = added;
                }
                TempTable::View {
                    ansi: *ansi,
                    plan,
                    columns: columns.clone(),
                    pins,
                    text: text.clone(),
                    keeps: ViewKeeps(keeps.0.clone()),
                    binding: binding.clone(),
                    collation: *collation,
                }
            }
        };
        Ok(Some(self.catalog.put_frozen(deps, copy, new_pins)))
    }
}

impl SessionCatalog {
    /// The copy already made of `table`, while its names mean what they did.
    fn frozen_copy_of(
        &self,
        table: &Arc<TempTable>,
        case_sensitive: bool,
    ) -> Option<Arc<FrozenEntry>> {
        let mut frozen = self.frozen.lock().unwrap_or_else(PoisonError::into_inner);
        frozen.retain(|entry| entry.strong_count() > 0);
        let candidates: Vec<Arc<FrozenEntry>> = frozen.iter().filter_map(Weak::upgrade).collect();
        drop(frozen);
        candidates.into_iter().find(|entry| {
            entry
                .deps
                .first()
                .is_some_and(|(_, t)| Arc::ptr_eq(t, table))
                && entry.is_current(self, case_sensitive)
        })
    }

    /// Adds the hidden copy `table` (and the pins it takes) to the session's map. It goes, like a
    /// script result, once no frame holds it. No name anything reads changes, so the epoch stays.
    fn put_frozen(
        &self,
        deps: Vec<(String, Arc<TempTable>)>,
        table: TempTable,
        new_pins: Vec<(String, Arc<TempTable>)>,
    ) -> Arc<FrozenEntry> {
        let hidden = format!(
            "{SCRIPT_RESULT_PREFIX}{}",
            self.hidden.fetch_add(1, Ordering::AcqRel)
        );
        let copy = Arc::new(table);
        let entry = Arc::new(FrozenEntry {
            deps,
            hidden: hidden.clone(),
            _copy: Arc::clone(&copy),
        });
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        for (name, table) in new_pins {
            tables.insert(name.clone(), (name, table));
        }
        tables.insert(hidden.clone(), (hidden, copy));
        // Copies no frame holds any more go now, so repeated reads do not pile them up.
        let dropped = Self::collect_garbage(&mut tables);
        drop(tables);
        drop(dropped);
        self.frozen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::downgrade(&entry));
        entry
    }
}

/// The reads a frame keeps, among what it keeps.
pub(crate) fn frozen_reads(keep: &[Arc<dyn Any + Send + Sync>]) -> Vec<&FrozenRead> {
    keep.iter()
        .filter_map(|k| k.downcast_ref::<FrozenRead>())
        .collect()
}
