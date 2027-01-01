// SPDX-License-Identifier: Apache-2.0
//! Pins the temporary tables a view's plan reads under hidden names, so the view keeps the
//! tables it was made from.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode, ReadSource, Scan};

use super::global_views::is_global_pin;
use super::{NAMESPACE, SessionCatalog, TempTable, is_hidden_name, key_of};
use crate::cache::is_cache_name;
use crate::store::CatalogStore;

/// The pinned plan, the hidden names it reads (the new view owns them,
/// see [`TempTable::View`]) and the hidden entries to store with it.
type PinnedPlan = (Arc<LogicalPlan>, Vec<String>, Vec<(String, Arc<TempTable>)>);

/// A handle of its own on `table`'s data: a script result is kept while anything but its
/// catalog holds its entry ([`script_results::retain`](super::script_results::retain)), so the shared map must not hold the
/// session's handle, or the session would keep the result after its frames are gone.
fn own_handle(table: &Arc<TempTable>) -> Arc<TempTable> {
    match &**table {
        TempTable::Memory { columns, table } => Arc::new(TempTable::Memory {
            columns: columns.clone(),
            table: Arc::clone(table),
        }),
        TempTable::Provider {
            columns,
            table,
            user_code,
        } => Arc::new(TempTable::Provider {
            columns: columns.clone(),
            table: Arc::clone(table),
            user_code: *user_code,
        }),
        _ => Arc::clone(table),
    }
}

/// Snapshots the temporary tables the analyzed `plan` reads: pins each
/// memory or file-backed entry under a hidden name and rewrites its scans
/// to it, so the plan stays bound to the tables it was analyzed against
/// however the session's names change afterwards (a view built from itself
/// reads the old definition; a view over a file-backed view survives its
/// replacement or removal). Reads by path are self-contained and need no
/// pinning.
///
/// A scan that already reads a pin (inlined from another view) reuses it,
/// so views over views share the pin instead of stacking a new one per
/// view. Returns the pinned plan, the hidden names it reads (the new view
/// owns them, see [`TempTable::View`]) and the hidden entries to store
/// with it: the caller inserts both atomically with
/// [`SessionCatalog::put_with_pins`].
///
/// A `global` view is read by other sessions of the principal, which do not
/// hold this session's entries: every hidden entry it reads (another view's
/// pin, a script result, a checkpoint) is pinned again under a global pin
/// name, and its new pins take global names, so all of them live in the
/// shared map beside the view. A session view over a global view does the
/// mirror: each global pin it reads is pinned again under a session name, so
/// dropping or replacing the global view leaves it its data.
///
/// # Errors
/// `INTERNAL_ERROR` for a scan of a temporary view that was not inlined.
pub(crate) fn pin_temp_tables(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    global: bool,
) -> Result<PinnedPlan, KrishivError> {
    let mut pinner = Pinner {
        catalog,
        case_sensitive,
        global,
        pins: HashMap::new(),
        owned: BTreeSet::new(),
        new_pins: Vec::new(),
    };
    let plan = crate::run_site::detach_sources(pinner.run(plan)?);
    Ok((plan, pinner.owned.into_iter().collect(), pinner.new_pins))
}

/// [`pin_temp_tables`]: the pins handed out so far, by lower-case table
/// name, every hidden name the pinned plan reads, and the hidden entries
/// to store with the owning view.
struct Pinner<'a> {
    catalog: &'a SessionCatalog,
    case_sensitive: bool,
    /// The view is global: every pin goes to the shared map.
    global: bool,
    pins: HashMap<String, String>,
    owned: BTreeSet<String>,
    new_pins: Vec<(String, Arc<TempTable>)>,
}

impl Pinner<'_> {
    fn run(&mut self, plan: &Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, KrishivError> {
        if let PlanNode::Scan(scan) = &plan.node
            && let ReadSource::Table { name, .. } = &scan.source
            && let Some(last) = name.last()
        {
            // A hidden entry of the other map (a session entry under a global view, a global
            // pin under a session view) is pinned again in the view's own map, so the view
            // owns everything it reads whatever happens to the view that pinned it first.
            if is_hidden_name(last) && is_global_pin(last) != self.global {
                return Ok(self.repin(plan, scan, last));
            }
            if is_hidden_name(last) || is_cache_name(last) {
                self.owned.insert(krishiv_types::fold_name(last));
                return Ok(Arc::clone(plan));
            }
            // A `system` table is the engine's, whatever the session names
            // its own tables: it is read as it is when the view is queried.
            if crate::system::is_system_table(name) {
                return Ok(Arc::clone(plan));
            }
            // Only a scan of a temporary table is pinned. `default.t` beside a temporary `t`
            // is the stored table: a temporary table of a stored name is analyzed under the
            // shadowing namespace.
            if let [.., namespace, _] = name.as_slice()
                && namespace != krishiv_plan::SHADOWING_TEMPORARY_NAMESPACE
                && (namespace != NAMESPACE
                    || self
                        .catalog
                        .store
                        .table(NAMESPACE, &key_of(last, self.case_sensitive))
                        .is_some())
            {
                return Ok(Arc::clone(plan));
            }
            let key = key_of(last, self.case_sensitive).into_owned();
            if !self.pins.contains_key(&key) {
                let pin = match self.catalog.get(last, self.case_sensitive) {
                    Some(table)
                        if matches!(
                            &*table,
                            TempTable::Memory { .. }
                                | TempTable::Files { .. }
                                | TempTable::Provider { .. }
                        ) =>
                    {
                        let hidden = self.catalog.next_hidden_name(self.global);
                        self.owned.insert(hidden.clone());
                        self.new_pins.push((hidden.clone(), table));
                        hidden
                    }
                    _ => String::new(),
                };
                self.pins.insert(key.clone(), pin);
            }
            if let Some(hidden) = self.pins.get(&key).filter(|h| !h.is_empty()) {
                let mut pinned = scan.clone();
                if let ReadSource::Table { name, .. } = &mut pinned.source {
                    *name = vec![hidden.clone()];
                }
                return Ok(Arc::new(
                    LogicalPlan::new(PlanNode::Scan(pinned)).with_origin(plan.origin),
                ));
            }
            return Ok(Arc::clone(plan));
        }
        let plan = Arc::clone(plan).map_children(|child| self.run(&child))?;
        plan.map_expressions(|expr| self.run_expr(&expr))
    }

    /// The scan `plan` of the hidden entry `last` of the other map, read instead through a pin
    /// of the same entry in the view's own map: a global view's pins all live in the shared
    /// map, a session view's in the session's (the shared map's collector counts only its own
    /// views' pins). An entry no longer held keeps its name, read as missing as before.
    fn repin(&mut self, plan: &Arc<LogicalPlan>, scan: &Scan, last: &str) -> Arc<LogicalPlan> {
        let key = krishiv_types::fold_name(last);
        if !self.pins.contains_key(&key) {
            let pin = match self.catalog.get(last, false) {
                Some(table) => {
                    let hidden = self.catalog.next_hidden_name(self.global);
                    self.owned.insert(hidden.clone());
                    self.new_pins.push((hidden.clone(), own_handle(&table)));
                    hidden
                }
                None => String::new(),
            };
            self.pins.insert(key.clone(), pin);
        }
        let Some(hidden) = self.pins.get(&key).filter(|h| !h.is_empty()) else {
            self.owned.insert(key);
            return Arc::clone(plan);
        };
        let mut pinned = scan.clone();
        if let ReadSource::Table { name, .. } = &mut pinned.source {
            *name = vec![hidden.clone()];
        }
        Arc::new(LogicalPlan::new(PlanNode::Scan(pinned)).with_origin(plan.origin))
    }

    /// `expr` with the scans read by the subquery plans inside it pinned.
    fn run_expr(&mut self, expr: &Arc<Expr>) -> Result<Arc<Expr>, KrishivError> {
        let expr = Arc::clone(expr).map_children(|child| self.run_expr(&child))?;
        if let ExprNode::Subquery { kind, plan } = &expr.node {
            let pinned = self.run(plan)?;
            if !Arc::ptr_eq(&pinned, plan) {
                return Ok(Arc::new(Expr {
                    node: ExprNode::Subquery {
                        kind: kind.clone(),
                        plan: pinned,
                    },
                    origin: expr.origin,
                }));
            }
        }
        Ok(expr)
    }
}
