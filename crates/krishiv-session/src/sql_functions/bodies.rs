// SPDX-License-Identifier: Apache-2.0
//! SQL function bodies with the views they read inlined, and the schema binding checks of those views.
//!
//! [`QueryFunctions::prepare_bodies`] expands the bodies the query can reach that read a relation,
//! before the query is analyzed, `Session::prepare_function_bodies` checks the stored views they read,
//! and [`QueryFunctions::finish_body`] keeps the outcome until the analyzer first asks for the
//! function: a function the query never calls records no read and reports no failure.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::views::{MetricSource, ViewExpansion};
use krishiv_plan::analyzer::{SparkProfile, SqlFunction};
use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode};

use super::{
    BodyReads, CallRule, QueryFunctions, ViewSource, cache_key, is_time_travel_refusal,
    one_row_project, reads_relation,
};
use crate::catalog::{Keep, StoredViews, expand_views_in};
use crate::store::CatalogTable;
use crate::view_schema::{StoredRead, StoredViewChecks, apply_renames_keeping};

/// A stored view as found, and as its new schema (`WITH SCHEMA EVOLUTION`) has it.
type EvolvedView = (Arc<CatalogTable>, CatalogTable);

/// The bodies expanded ahead of the analysis, by [`cache_key`].
#[derive(Default)]
pub(super) struct Preparation {
    /// The views of the bodies are being checked: what those analyses ask for is not recorded as read.
    checking: bool,
    bodies: HashMap<String, Prepared>,
}

struct Prepared {
    core: Core,
    /// The views whose stored schema changes when the function is called.
    evolved: Vec<EvolvedView>,
}

/// A body with its views inlined, before its calls are qualified.
#[derive(Default)]
struct Core {
    /// The one-row projection of the body; `None` keeps the body as written.
    plan: Option<Arc<LogicalPlan>>,
    record: Option<BodyReads>,
    views: Vec<ViewExpansion>,
    metrics: Vec<MetricSource>,
    keeps: Vec<Keep>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl QueryFunctions {
    /// `def` with the views its body reads inlined: the temporary ones for
    /// a temporary function, and the permanent ones of its namespace for a
    /// stored one (which sees no temporary view: it could not have been
    /// created reading one).
    ///
    /// A stored function's bare function names resolve in its own
    /// namespace, not the caller's, so no temporary function or session
    /// UDF of the same name shadows them.
    pub(super) fn expanded(
        &self,
        def: &Arc<SqlFunction>,
        profile: SparkProfile,
    ) -> Arc<SqlFunction> {
        let mut cache = lock(&self.bodies.expanded);
        let key = cache_key(def);
        if let Some(hit) = cache.get(&key) {
            return Arc::clone(hit);
        }
        if def.qualifier.get(1).is_some() && self.views.is_none() {
            let out = self.qualified(def, profile);
            cache.insert(key, Arc::clone(&out));
            return out;
        }
        let mut preparation = lock(&self.bodies.prepared);
        if preparation.checking {
            let plan = preparation.bodies.get(&key).map(|b| b.core.plan.clone());
            drop(preparation);
            let plan = plan.unwrap_or_else(|| self.expand_core(def, false, profile).0.plan);
            return self.built(def, plan.as_ref(), profile);
        }
        let prepared = preparation.bodies.remove(&key);
        drop(preparation);
        let core = match prepared {
            Some(Prepared { core, evolved }) => {
                lock(&self.bodies.evolved).extend(evolved);
                core
            }
            None => self.expand_core(def, false, profile).0,
        };
        lock(&self.bodies.reads).extend(core.record);
        lock(&self.bodies.views_read).extend(core.views);
        lock(&self.bodies.metrics_read).extend(core.metrics);
        lock(&self.bodies.keeps_read).extend(core.keeps);
        let out = self.built(def, core.plan.as_ref(), profile);
        cache.insert(key, Arc::clone(&out));
        out
    }

    /// Expands the bodies `plan` can reach and returns the stored views they read, by function, for the
    /// schema binding checks. Every returned key goes to [`Self::finish_body`], then
    /// [`Self::bodies_checked`] ends it.
    pub(crate) fn prepare_bodies(
        &self,
        plan: &LogicalPlan,
        binding: bool,
        profile: SparkProfile,
    ) -> Vec<(String, Vec<StoredRead>)> {
        if self.views.is_none() {
            return Vec::new();
        }
        let mut calls = CalledNames::default();
        calls.add_plan(plan);
        let mut to_check = Vec::new();
        let mut waiting: Vec<&Arc<SqlFunction>> = self
            .map
            .entries
            .values()
            .map(|e| &e.def)
            .chain(self.stored.iter().map(|f| &f.entry.def))
            .collect();
        loop {
            let (reached, rest): (Vec<_>, Vec<_>) =
                waiting.into_iter().partition(|d| calls.may_call(d));
            if reached.is_empty() {
                break;
            }
            waiting = rest;
            for def in reached {
                calls.add_function(def);
                if reads_relation(&def.body, self.case_sensitive) {
                    to_check.extend(self.prepare_body(def, &mut calls, binding, profile));
                }
            }
        }
        lock(&self.bodies.prepared).checking = !to_check.is_empty();
        to_check
    }

    /// Expands one body, adds what its views call to `calls`, and returns the stored views it reads.
    fn prepare_body(
        &self,
        def: &Arc<SqlFunction>,
        calls: &mut CalledNames,
        binding: bool,
        profile: SparkProfile,
    ) -> Option<(String, Vec<StoredRead>)> {
        let key = cache_key(def);
        if lock(&self.bodies.expanded).contains_key(&key) {
            // Only the built body is kept, not what its views call.
            calls.any = true;
            return None;
        }
        if let Some(body) = lock(&self.bodies.prepared).bodies.get(&key) {
            if let Some(plan) = &body.core.plan {
                calls.add_plan(plan);
            }
            return None;
        }
        let (core, stored_reads) = self.expand_core(def, binding, profile);
        if let Some(plan) = &core.plan {
            calls.add_plan(plan);
        }
        // Kept without a stored view too: the call then takes this expansion.
        let prepared = Prepared {
            core,
            evolved: Vec::new(),
        };
        lock(&self.bodies.prepared)
            .bodies
            .insert(key.clone(), prepared);
        (!stored_reads.is_empty()).then_some((key, stored_reads))
    }

    /// Keeps the outcome of the checks of one body's views for the function's first call.
    pub(crate) fn finish_body(
        &self,
        key: &str,
        checks: Result<StoredViewChecks, (KrishivError, bool)>,
    ) {
        let mut preparation = lock(&self.bodies.prepared);
        let Some(prepared) = preparation.bodies.get_mut(key) else {
            return;
        };
        match checks {
            Ok((evolved, renames)) => {
                prepared.evolved = evolved;
                if !renames.is_empty()
                    && let Some(plan) = &mut prepared.core.plan
                {
                    *plan = apply_renames_keeping(plan, &renames, &[]).0;
                }
            }
            Err(failure) => {
                if let Some(record) = &mut prepared.core.record {
                    record.deferred.get_or_insert(failure);
                }
            }
        }
    }

    /// Ends the checks [`Self::prepare_bodies`] started: from here on a call records what its body reads.
    pub(crate) fn bodies_checked(&self) {
        lock(&self.bodies.prepared).checking = false;
    }

    /// The views read by the bodies of called functions whose stored schema changes with this query.
    pub(crate) fn take_evolved(&self) -> Vec<EvolvedView> {
        std::mem::take(&mut *lock(&self.bodies.evolved))
    }

    /// `def` with the body of `plan`, its calls qualified.
    fn built(
        &self,
        def: &Arc<SqlFunction>,
        plan: Option<&Arc<LogicalPlan>>,
        profile: SparkProfile,
    ) -> Arc<SqlFunction> {
        let body = plan.and_then(|plan| match &plan.node {
            PlanNode::Project { exprs, .. } => exprs.first().cloned(),
            _ => None,
        });
        match body {
            Some(body) if !Arc::ptr_eq(&body, &def.body) => self.qualified(
                &Arc::new(SqlFunction {
                    body,
                    ..(**def).clone()
                }),
                profile,
            ),
            _ => self.qualified(def, profile),
        }
    }

    /// Inlines the views the body of `def` reads. `binding` is whether views have schema binding modes; the
    /// stored views returned are those to check.
    fn expand_core(
        &self,
        def: &Arc<SqlFunction>,
        binding: bool,
        profile: SparkProfile,
    ) -> (Core, Vec<StoredRead>) {
        let stored_in = def.qualifier.get(1).cloned();
        let wrapper = one_row_project(vec![Arc::clone(&def.body)]);
        let next_source = |views: &ViewSource| (views.next_source)();
        // The calls of a view a body reads resolve as in any stored view's text (review r5 Z1), and a
        // stored body's own calls, at every level, through its frozen path or namespace (r7 R7-1).
        let qualify = |e: &Arc<Expr>, namespace: &str, path: &[Vec<String>], rule: CallRule<'_>| {
            self.qualify_calls(e, namespace, path, profile, rule)
        };
        let qualify_table =
            |name: &str, namespace: &str, path: &[Vec<String>], rule: CallRule<'_>| {
                self.qualify_table_call(name, namespace, path, profile, rule)
            };
        // Whether the body names an Iceberg path that is refused: said as it is, not as a missing table.
        let mut path_refused = false;
        let expansion = match &self.views {
            Some(views) => {
                let qualify_path = views
                    .iceberg_paths
                    .as_ref()
                    .map(|qualify| |path: &str| qualify(path));
                let iceberg_paths = qualify_path
                    .as_ref()
                    .map(|q| q as &crate::iceberg_paths::QualifyPath<'_>);
                let wrapper = match iceberg_paths {
                    Some(qualify) => crate::iceberg_paths::rewrite(&wrapper, qualify),
                    None => Ok(Arc::clone(&wrapper)),
                };
                path_refused = wrapper.is_err();
                let stored = StoredViews {
                    // A temporary function reads the session's temporary views, a stored one never.
                    session_qualifier: stored_in.is_none() && profile >= SparkProfile::V4_2,
                    parser: views.parser,
                    binding_enabled: binding,
                    outside_session: self.outside_session,
                    // A body's definer views are not trusted by identity (no `DefinerTexts`).
                    cte_precedence: krishiv_plan::analyzer::CtePrecedencePolicy::Corrected,
                    path: if def.path.is_empty() {
                        self.path.clone()
                    } else {
                        def.path.clone()
                    },
                    next_source: &|| next_source(views),
                    qualify: Some(&qualify),
                    qualify_table: Some(&qualify_table),
                    // A body does not read a declared catalog's views.
                    catalog_views: None,
                    stored_body: stored_in.is_some(),
                    declared: None,
                    file_format: None,
                    iceberg_paths,
                    namespace: stored_in
                        .clone()
                        .unwrap_or_else(|| self.catalog.current_namespace()),
                };
                wrapper.and_then(|wrapper| {
                    expand_views_in(
                        &self.catalog,
                        &wrapper,
                        self.case_sensitive,
                        Some(&stored),
                        stored_in.clone(),
                        (!def.path.is_empty()).then(|| def.path.clone()),
                    )
                })
            }
            None => expand_views_in(
                &self.catalog,
                &wrapper,
                self.case_sensitive,
                None,
                None,
                None,
            ),
        };
        let key = cache_key(def);
        match expansion {
            Ok(expansion) => {
                // A definer view read by a body is read as an invoker one (fails closed): the lookups of
                // its text are the caller's too (P3-T062 §2.4).
                let record = BodyReads {
                    key,
                    function: stored_in.map(|ns| (ns, def.name.clone())),
                    reads: expansion.reads,
                    definer_reads: expansion
                        .definers
                        .into_iter()
                        .flat_map(|d| d.reads)
                        .collect(),
                    deferred: expansion
                        .deferred
                        .map(|e| (e, expansion.deferred_in_definer)),
                    views: expansion.reached,
                };
                let core = Core {
                    plan: Some(expansion.plan),
                    record: Some(record),
                    views: expansion.views,
                    metrics: expansion.metrics,
                    keeps: expansion.keeps,
                };
                (core, expansion.stored_reads)
            }
            // Time travel on a temporary relation is refused where the query's reads are checked: the body
            // as written would bind to a database table `session`.`v` instead.
            Err(e) if path_refused || (stored_in.is_none() && is_time_travel_refusal(&e)) => {
                let record = BodyReads {
                    key,
                    function: stored_in.as_ref().map(|ns| (ns.clone(), def.name.clone())),
                    deferred: Some((e, false)),
                    ..BodyReads::default()
                };
                (
                    Core {
                        record: Some(record),
                        ..Core::default()
                    },
                    Vec::new(),
                )
            }
            // A body no view expansion can read (a snapshot name, a cycle) stays as written: the analyzer
            // then reports the table missing.
            Err(_) => (Core::default(), Vec::new()),
        }
    }
}

/// The functions a plan may call, by the last part of the name in lower case: a call may resolve to any
/// function of that name, so this can hold too many functions but never misses one.
#[derive(Default)]
struct CalledNames {
    names: HashSet<String>,
    /// A text that is not parsed yet may call any function.
    any: bool,
}

impl CalledNames {
    fn may_call(&self, def: &SqlFunction) -> bool {
        self.any || self.names.contains(&def.name.to_lowercase())
    }

    fn add_function(&mut self, def: &SqlFunction) {
        let defaults = def.params.iter().filter_map(|p| p.default.as_ref());
        self.walk(Vec::new(), defaults.chain([&def.body]).collect());
    }

    fn add_plan(&mut self, plan: &LogicalPlan) {
        self.walk(vec![plan], Vec::new());
    }

    fn walk<'a>(&mut self, mut plans: Vec<&'a LogicalPlan>, mut exprs: Vec<&'a Arc<Expr>>) {
        loop {
            while let Some(e) = exprs.pop() {
                match &e.node {
                    ExprNode::Function(call) => {
                        self.names.insert(call.name.to_lowercase());
                    }
                    ExprNode::Subquery { plan, .. } => plans.push(plan),
                    _ => {}
                }
                e.for_each_child(&mut |c| exprs.push(c));
            }
            let Some(p) = plans.pop() else { return };
            match &p.node {
                PlanNode::Sql { .. } => self.any = true,
                PlanNode::TableFunction { name, .. } => {
                    let last = name.rsplit(krishiv_plan::TABLE_FUNCTION_NAME_SEP).next();
                    self.names.extend(last.map(str::to_lowercase));
                }
                _ => {}
            }
            p.for_each_expr(&mut |e| exprs.push(e));
            p.for_each_child(&mut |c| plans.push(c));
        }
    }
}
