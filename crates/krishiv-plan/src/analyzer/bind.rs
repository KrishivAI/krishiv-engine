// SPDX-License-Identifier: Apache-2.0
//! Stage 1, Bind: SQL text, functions, tables, pins and access decisions.

mod descriptors;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use krishiv_common::error::{
    ErrorClass, KrishivCatalogFailure, KrishivUnsupportedFeature, NamedParametersNotSupported,
    NotAScalarFunction, RequiresSinglePartNamespace, TableOrViewNotFound, UnresolvedRoutine,
    UnsupportedDatasourceForDirectQuery, UnsupportedFeatureTimeTravel,
};
use krishiv_common::redact::RedactedSql;
use krishiv_common::secret::OptionValue;

use super::catalog::quoted;

/// Spark's session catalog (`CatalogManager.SESSION_CATALOG_NAME`).
const SESSION_CATALOG: &str = "spark_catalog";
use super::catalog::PinKey;
use super::selected::{Selected, Tables};
use super::time_window;
use super::{
    AnalysisContext, AnalysisError, Catalog, FunctionLookup, NameForm, Privilege, Securable,
    SourceKind, SparkProfile, TableColumn, TableIdent, TableKind, TableMeta,
};
use crate::walk::{self, Node};
use crate::{
    BoundColumn, Canonical, ExprNode, LogicalPlan, Origin, Plan, PlanNode, ReadSource, SourceId,
    SqlArgs, TableRead, TimeTravel,
};

/// A table name as written in the plan, resolved.
#[derive(Debug, Clone)]
pub(super) enum BoundTable {
    /// Loaded; `securable` indexes [`Bindings::securables`].
    Found {
        meta: Arc<TableMeta>,
        securable: usize,
    },
    /// No such table, but `` format.`path` `` names files: the index of
    /// their [`Bindings::files`] entry.
    Files(usize),
    /// No such table.
    Missing,
}

/// A read by path and the columns its files have (nullable).
#[derive(Debug)]
pub(super) struct BoundFiles {
    /// The read as the plan states it.
    pub(super) source: ReadSource,
    /// The read as scanned: format in lower case, paths qualified.
    pub(super) read: ReadSource,
    pub(super) columns: Vec<TableColumn>,
}

/// A read through a connector and the columns it reported (IE-11d).
#[derive(Debug)]
pub(super) struct BoundConnector {
    /// The read as the plan states it.
    pub(super) source: ReadSource,
    pub(super) columns: Vec<TableColumn>,
}

/// What Bind found: the input of Resolve besides the plan and context.
#[derive(Debug, Default)]
pub(super) struct Bindings {
    /// Tables by name parts as written and the version read.
    pub(super) tables: Tables,
    /// Reads by path, each once.
    pub(super) files: Vec<BoundFiles>,
    /// Reads through a connector, each once.
    pub(super) connectors: Vec<BoundConnector>,
    /// Whether the plan reads files by path.
    pub(super) reads_files: bool,
    /// The protobuf descriptor files the plan names, by path as written: their bytes, read after the access check, or why they
    /// could not be read (`bind/descriptors.rs`).
    pub(super) descriptors: HashMap<String, Result<Vec<u8>, krishiv_common::error::KrishivError>>,
    /// Securables of already-resolved scans, by name parts.
    pub(super) scans: HashMap<Vec<String>, usize>,
    /// The declared `CHAR`/`VARCHAR` types of the columns of already-resolved scans (a DataFrame's stored
    /// plan), by name parts, then column name: the resolved plan holds the types, not the declarations.
    pub(super) scan_declared: HashMap<Vec<String>, HashMap<String, Arc<str>>>,
    /// The column comments of already-resolved scans, by name parts, then column name (as `scan_declared`).
    pub(super) scan_comments: HashMap<Vec<String>, HashMap<String, Arc<str>>>,
    /// The lowered plan of each `PlanNode::Sql`, by node address.
    pub(super) sql: HashMap<usize, Arc<LogicalPlan>>,
    pub(super) pins: BTreeMap<PinKey, crate::Pin>,
    pub(super) epochs: BTreeMap<String, u64>,
    pub(super) securables: Vec<(Securable, Privilege)>,
    /// The row filter and column masks of a [`Self::securables`] entry (a catalog table read
    /// with `Select`) that the policy answered `AllowWith` (E14): Resolve places a
    /// [`crate::PlanNode::SecurityBarrier`] over every read of it.
    pub(super) policies: HashMap<usize, Arc<super::catalog::RowColumnPolicy>>,
    /// The [`Self::securables`] read only under a `SQL SECURITY DEFINER` view's text
    /// ([`AnalysisContext::definer_texts`]): authorized for the view's owner, never asked of the
    /// principal here, so the column pass skips them and the analysis does not report them.
    pub(super) definer_only: std::collections::BTreeSet<usize>,
    /// Whether the read being bound is under a definer view's text (see [`Self::definer_only`]).
    pub(super) under_definer: bool,
    pub(super) query_text: Option<RedactedSql>,
    /// Spark's search path, for `TABLE_OR_VIEW_NOT_FOUND` and
    /// `UNRESOLVED_ROUTINE`.
    pub(super) search_path: String,
}

impl Bindings {
    /// The tables and views the catalogs have, less those only a definer view's text reads.
    pub(super) fn found(&self) -> BTreeSet<TableIdent> {
        let tables = self.tables.values().filter_map(|t| match t {
            BoundTable::Found { securable, .. } => Some(securable),
            BoundTable::Files(_) | BoundTable::Missing => None,
        });
        tables
            .chain(self.scans.values())
            .filter(|i| !self.definer_only.contains(i))
            .filter_map(|&i| match self.securables.get(i) {
                Some((Securable::Table(t) | Securable::View(t), _)) => Some(t.clone()),
                _ => None,
            })
            .collect()
    }
}

pub(super) fn addr<T: ?Sized>(p: &T) -> usize {
    std::ptr::from_ref(p).cast::<u8>() as usize
}

/// Said after a refusal that comes from an ICU collation in a build without `collations-icu`
/// (every Python wheel): Krishiv-only text, not Spark-observable.
pub(super) const NO_ICU: &str = " (this build has no ICU collations, feature `collations-icu`; the `krishiv` binary and the Docker image have them)";

/// `feature`, with [`NO_ICU`] after it when `icu` (the refused leaf is an ICU collation) and the
/// `collations-icu` feature is off.
pub(super) fn icu_note(feature: &str, icu: bool) -> String {
    if icu && !cfg!(feature = "collations-icu") {
        format!("{feature}{NO_ICU}")
    } else {
        feature.to_owned()
    }
}

pub(super) fn unsupported(feature: impl Into<String>, origin: Origin) -> AnalysisError {
    AnalysisError::new(
        KrishivUnsupportedFeature {
            feature: feature.into(),
        },
        origin,
    )
}

/// Whether `a` and `b` name the same thing: Java's `equalsIgnoreCase`
/// unless `case_sensitive` (the one implementation field names of nested
/// types use too).
pub(super) fn same(a: &str, b: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        return a == b;
    }
    krishiv_types::equals_ignore_case(a, b)
}

pub(super) async fn bind(
    plan: &Plan,
    ctx: &AnalysisContext,
    first_source: u32,
) -> Result<Bindings, AnalysisError> {
    let mut b = Bindings {
        search_path: search_path(ctx),
        ..Bindings::default()
    };
    // SQL text first: its parse errors come before anything else.
    let mut sql = Vec::new();
    let _ = walk::visit_distinct(Node::Plan(plan.root()), |node| {
        if let Node::Plan(p) = node
            && let PlanNode::Sql { query, args } = &p.node
        {
            sql.push((p, query, args));
        }
        ControlFlow::Continue(())
    });
    let mut roots = vec![Arc::clone(plan.root())];
    // The texts whose window keys took an input of unknown columns to have none called like a select item.
    let mut guarded = Vec::new();
    for (p, query, args) in sql {
        let count = u32::try_from(b.sql.len()).unwrap_or(u32::MAX);
        let source = SourceId(count.saturating_add(first_source));
        let (root, guards) = lower_sql_guarded(ctx, query, args, p.origin, source, true)?;
        if !guards.is_empty() {
            guarded.push((addr(p), query, args, p.origin, source, guards));
        }
        if std::ptr::eq(p, &**plan.root()) {
            // The text the spans index: the one the arguments are bound into.
            b.query_text = ctx.sql.as_ref().map(|f| match args {
                SqlArgs::None => f.redact(query),
                _ => f
                    .bind(query, args)
                    .map_or_else(|_| f.redact(query), |t| f.redact(&t)),
            });
        }
        b.sql.insert(addr(p), Arc::clone(&root));
        roots.push(root);
    }
    // Per root: whether it is only under definer views' texts (a body only they call).
    let mut root_under = vec![false; roots.len()];
    // Per root: whether it is a stored function's body (resolved like a stored view's text).
    let mut root_stored = vec![false; roots.len()];
    sql_function_roots(ctx, &mut roots, &mut root_under, &mut root_stored)?;
    let mut found = Vec::new();
    // Per `found` entry: whether it is under a definer view's text.
    let mut definer = Vec::new();
    let mut seen = HashSet::new();
    // Every CTE scope stays alive for the walk, so no scope address is
    // reused while `seen` holds it.
    let mut scopes: Vec<Arc<[String]>> = vec![Arc::from(Vec::new())];
    for ((root, &root_under), &root_stored) in roots.iter().zip(&root_under).zip(&root_stored) {
        let mut stack = vec![(
            Node::Plan(root),
            Arc::clone(&scopes[0]),
            root_under,
            root_stored,
        )];
        while let Some((node, env, under, in_view)) = stack.pop() {
            if !seen.insert((node.key() as usize, addr(&*env), under, in_view)) {
                continue;
            }
            let under = under || matches!(node, Node::Plan(p) if ctx.definer_texts.contains(p));
            let in_view =
                in_view || matches!(node, Node::Plan(p) if ctx.stored_view_texts.contains(p));
            if in_view {
                check_in_stored_view(ctx, node)?;
            }
            let mut next = Vec::new();
            visit(node, &env, ctx, &mut next, &mut found)?;
            definer.resize(found.len(), under);
            scopes.extend(next.iter().map(|(_, e)| Arc::clone(e)));
            stack.extend(next.into_iter().rev().map(|(n, e)| (n, e, under, in_view)));
        }
    }
    // The principal's own reads first, then those only a definer view's text makes: a name both
    // read is bound (and asked) as the principal's, never served from the owner's check.
    let (own, owner): (Vec<_>, Vec<_>) = found
        .into_iter()
        .zip(definer)
        .partition(|(_, under)| !*under);
    load(ctx, &mut b, own.into_iter().map(|(f, _)| f).collect()).await?;
    b.under_definer = true;
    load(ctx, &mut b, owner.into_iter().map(|(f, _)| f).collect()).await?;
    b.under_definer = false;
    // Now the tables' columns are known: a text whose input has a column called like the alias or `all`
    // lowers again without the guess (the column comes first, so the key is no select item).
    for (key, query, args, origin, source, guards) in guarded {
        let shadowed = time_window::shadowed(&guards, &b, ctx.conf.case_sensitive);
        if shadowed {
            let (root, _) = lower_sql_guarded(ctx, query, args, origin, source, false)?;
            b.sql.insert(key, root);
        }
    }
    Ok(b)
}

/// The refusal of a time-travel clause on `relation`, which reads no older version.
fn no_time_travel(relation_id: String, origin: Origin) -> AnalysisError {
    AnalysisError::new(UnsupportedFeatureTimeTravel { relation_id }, origin)
}

enum Found<'a> {
    /// A read of a table: its name, time-travel clause and options.
    Table(
        &'a [String],
        Option<&'a TimeTravel>,
        &'a BTreeMap<String, OptionValue>,
        Origin,
    ),
    /// An already-resolved scan: its name, clause, pin and columns.
    Scan(
        &'a [String],
        Option<&'a TimeTravel>,
        Option<crate::Pin>,
        &'a [BoundColumn],
        Origin,
    ),
    /// A streaming read of a table: its name and columns.
    StreamTable(&'a [String], &'a [BoundColumn], Origin),
    /// The paths, secrets and store options of a streaming source.
    StreamPaths(&'a ReadSource, Origin),
    /// A read by path.
    Files(&'a ReadSource, Origin),
    /// A read through a connector.
    Connector(&'a ReadSource, Origin),
    /// An already-resolved scan of files.
    FileScan(&'a ReadSource, &'a [BoundColumn], Origin),
    /// The scopes of the secret references in a table read's options (E12).
    Secrets(Vec<String>, Origin),
    /// A table read whose options (`FROM t WITH (...)`) hold a server-scoped store key.
    StoreOptions(Origin),
    /// The descriptor file path of a `from_protobuf` / `to_protobuf` call.
    Descriptor(&'a str, Origin),
}

/// Whether read `options` hold a server-scoped store key (`krishiv_io::is_server_scoped_option`).
fn server_scoped(options: &BTreeMap<String, OptionValue>) -> bool {
    options
        .keys()
        .any(|k| krishiv_io::is_server_scoped_option(k))
}

/// `Manage` on the cluster, for a read whose options hold a server-scoped store key (an
/// endpoint, region, account or key file could point the store, and the server's credentials,
/// at another host; P3-T067b), asked before anything is listed.
async fn authorize_store_options(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    origin: Origin,
) -> Result<(), AnalysisError> {
    let cluster = Securable::System("cluster".to_owned());
    authorize_as(ctx, b, checked, cluster, Privilege::Manage, origin)
        .await
        .map(|_| ())
}

/// One node of the walk: reports what it reads, checks its functions, and
/// queues its children with their CTE scope.
fn visit<'a>(
    node: Node<'a>,
    env: &Arc<[String]>,
    ctx: &AnalysisContext,
    next: &mut Vec<(Node<'a>, Arc<[String]>)>,
    found: &mut Vec<Found<'a>>,
) -> Result<(), AnalysisError> {
    let cs = ctx.conf.case_sensitive;
    match node {
        Node::Plan(p) => {
            match &p.node {
                PlanNode::Read(ReadSource::Table {
                    time_travel,
                    name,
                    options,
                }) => {
                    let scopes = super::access::secret_scopes(options.values());
                    if !scopes.is_empty() {
                        found.push(Found::Secrets(scopes, p.origin));
                    }
                    if server_scoped(options) {
                        found.push(Found::StoreOptions(p.origin));
                    }
                    let shadowed = name.len() == 1 && env.iter().any(|c| same(c, &name[0], cs));
                    if !shadowed {
                        found.push(Found::Table(name, time_travel.as_ref(), options, p.origin));
                    }
                }
                PlanNode::Read(source @ ReadSource::Files { .. }) => {
                    found.push(Found::Files(source, p.origin));
                }
                PlanNode::Read(source @ ReadSource::Connector { .. }) => {
                    found.push(Found::Connector(source, p.origin));
                }
                // `Read(Local)` falls to the wildcard below on purpose:
                // content-addressed data in the session's store has nothing
                // to load and no securable to check.
                // A plan resolved elsewhere is checked like a fresh one.
                PlanNode::Scan(s) => match &s.source {
                    ReadSource::Table {
                        time_travel,
                        name,
                        options,
                    } => {
                        let scopes = super::access::secret_scopes(options.values());
                        if !scopes.is_empty() {
                            found.push(Found::Secrets(scopes, p.origin));
                        }
                        if server_scoped(options) {
                            found.push(Found::StoreOptions(p.origin));
                        }
                        let travel = time_travel.as_ref();
                        found.push(Found::Scan(name, travel, s.version, &s.output, p.origin));
                    }
                    source @ ReadSource::Files { .. } => {
                        found.push(Found::FileScan(source, &s.output, p.origin));
                    }
                    // A connector scan (a stored view's plan) is checked like a fresh read:
                    // a secret needs `USAGE` on its scope and a server-scoped option `Manage`, on
                    // every analysis. Its columns stay as resolved.
                    ReadSource::Connector { options, .. } => {
                        let scopes = super::access::secret_scopes(options.values());
                        if !scopes.is_empty() {
                            found.push(Found::Secrets(scopes, p.origin));
                        }
                        if server_scoped(options) {
                            found.push(Found::StoreOptions(p.origin));
                        }
                    }
                    ReadSource::Local(_) => {}
                },
                PlanNode::StreamScan(s) => match &s.source {
                    ReadSource::Table { name, options, .. } => {
                        let scopes = super::access::secret_scopes(options.values());
                        if !scopes.is_empty() {
                            found.push(Found::Secrets(scopes, p.origin));
                        }
                        if server_scoped(options) {
                            found.push(Found::StoreOptions(p.origin));
                        }
                        found.push(Found::StreamTable(name, &s.output, p.origin));
                    }
                    source @ ReadSource::Files { .. } => {
                        found.push(Found::StreamPaths(source, p.origin));
                    }
                    // Checked as the batch scan of a connector is.
                    ReadSource::Connector { options, .. } => {
                        let scopes = super::access::secret_scopes(options.values());
                        if !scopes.is_empty() {
                            found.push(Found::Secrets(scopes, p.origin));
                        }
                        if server_scoped(options) {
                            found.push(Found::StoreOptions(p.origin));
                        }
                    }
                    ReadSource::Local(_) => {}
                },
                PlanNode::WithCte { input, ctes } => {
                    p.for_each_expr(&mut |e| next.push((Node::Expr(e), Arc::clone(env))));
                    let mut scope = env.to_vec();
                    for c in ctes {
                        next.push((Node::Plan(&c.plan), Arc::from(scope.clone())));
                        scope.push(c.name.clone());
                    }
                    next.push((Node::Plan(input), Arc::from(scope)));
                    return Ok(());
                }
                // Row calls are checked by the Resolve stage, not here: an
                // unknown routine is `UNRESOLVED_ROUTINE` there, and a call
                // Spark cannot evaluate in an inline table is
                // `INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE`.
                // Subquery plans are still entered, so their tables load.
                PlanNode::InlineTable { .. } => {
                    // Expressions are DAGs: a shared subexpression is
                    // visited once, so the walk is linear in distinct
                    // nodes (as `check_inline_cell` does).
                    let mut seen = HashSet::new();
                    let mut stack = Vec::new();
                    walk::children(Node::Plan(p), &mut stack);
                    while let Some(node) = stack.pop() {
                        if !seen.insert(node.key()) {
                            continue;
                        }
                        match node {
                            Node::Plan(q) => next.push((Node::Plan(q), Arc::clone(env))),
                            Node::Expr(e) => {
                                if let Some(path) = descriptors::descriptor_path(e, ctx.profile) {
                                    found.push(Found::Descriptor(path, e.origin));
                                }
                                walk::children(Node::Expr(e), &mut stack);
                            }
                        }
                    }
                    return Ok(());
                }
                _ => {}
            }
            p.for_each_expr(&mut |e| next.push((Node::Expr(e), Arc::clone(env))));
            p.for_each_child(&mut |c| next.push((Node::Plan(c), Arc::clone(env))));
        }
        Node::Expr(e) => {
            if let ExprNode::Function(f) = &e.node {
                check_function(ctx, f, e.origin)?;
            }
            if let Some(path) = descriptors::descriptor_path(e, ctx.profile) {
                found.push(Found::Descriptor(path, e.origin));
            }
            if let ExprNode::Subquery { plan, .. } = &e.node {
                next.push((Node::Plan(plan), Arc::clone(env)));
            }
            e.for_each_child(&mut |c| next.push((Node::Expr(c), Arc::clone(env))));
        }
    }
    Ok(())
}

/// Adds to `roots` a plan holding the body and the defaults of every
/// SQL-bodied function the plans in `roots` call, and of those they call
/// in turn, so that the walk below binds the tables and functions they read
/// like the query's own. A function is added once, however often it is
/// called; `under` (one flag per root) holds whether a root is reached only
/// under definer views' texts ([`AnalysisContext::definer_texts`]): such a
/// body reads as the view's definer, who was asked about it (review r6 M8). A
/// body also called outside them is added (again) as the principal's.
/// `stored` (one flag per root) holds whether a root is a stored function's
/// body: like a stored view's text, nothing of the reading session answers in
/// it (review r7 R7-1). A temporary function's body is never the definer's:
/// one reached under a definer view's text is refused (fails closed).
fn sql_function_roots(
    ctx: &AnalysisContext,
    roots: &mut Vec<Arc<LogicalPlan>>,
    under: &mut Vec<bool>,
    stored: &mut Vec<bool>,
) -> Result<(), AnalysisError> {
    // Each function added, and whether only as reached under a definer's text.
    let mut known: HashMap<String, bool> = HashMap::new();
    let mut next = 0;
    while next < roots.len() {
        let mut defs = Vec::new();
        let mut seen: HashSet<(usize, bool)> = HashSet::new();
        let mut stack = vec![(Node::Plan(&roots[next]), under[next])];
        let mut children = Vec::new();
        while let Some((node, below)) = stack.pop() {
            let below = below || matches!(node, Node::Plan(p) if ctx.definer_texts.contains(p));
            if !seen.insert((node.key() as usize, below)) {
                continue;
            }
            if let Some(def) = called_sql_function(ctx, node) {
                defs.push((def, below));
            }
            walk::children(node, &mut children);
            stack.extend(children.drain(..).rev().map(|c| (c, below)));
        }
        next += 1;
        for (def, below) in defs {
            if below && def.qualifier.is_empty() {
                return Err(AnalysisError::new(
                    UnresolvedRoutine {
                        routine_name: def.routine_name(),
                        search_path: search_path(ctx),
                    },
                    roots[0].origin,
                ));
            }
            match known.get(&def.routine_name()) {
                Some(&only_under) if !only_under || below => continue,
                _ => {}
            }
            known.insert(def.routine_name(), below);
            if known.len() > crate::MAX_DEPTH {
                return Err(AnalysisError::new(
                    krishiv_common::error::FailedToParseTooComplex {},
                    roots[0].origin,
                ));
            }
            let exprs = std::iter::once(&def.body)
                .chain(def.params.iter().filter_map(|p| p.default.as_ref()))
                .cloned()
                .collect();
            roots.push(Arc::new(LogicalPlan::new(PlanNode::Project {
                input: Arc::new(LogicalPlan::new(PlanNode::OneRowRelation)),
                exprs,
            })));
            under.push(below);
            stored.push(!def.qualifier.is_empty());
        }
    }
    Ok(())
}

/// The SQL-bodied function `node` calls, if any (a table function or a registry call).
fn called_sql_function(ctx: &AnalysisContext, node: Node<'_>) -> Option<Arc<super::SqlFunction>> {
    match node {
        Node::Plan(p) => match &p.node {
            PlanNode::TableFunction { name, .. } => sql_table_function(ctx, name),
            _ => None,
        },
        Node::Expr(e) => match &e.node {
            ExprNode::Function(f) => sql_call(ctx, f),
            _ => None,
        },
    }
}

/// A node of a permanent view's text ([`AnalysisContext::stored_view_texts`], review r5 Z1): no
/// function of the reading session answers in it. The session qualified every call a stored
/// function of the view's path answers when it inlined the view, so a call still bare that no
/// built-in answers, or one qualified `session.` / `system.session.`, is an unresolved routine
/// (Spark v4.2.0 `SessionCatalog.scala` lines 2427-2441: while a permanent view resolves no
/// temporary function answers); a table function of that shape that is no built-in one is
/// unresolvable.
fn check_in_stored_view(ctx: &AnalysisContext, node: Node<'_>) -> Result<(), AnalysisError> {
    let builtin = |name: &str| {
        let parts = ["system".to_owned(), "builtin".to_owned(), name.to_owned()];
        !matches!(
            ctx.functions.lookup(&parts, ctx.profile),
            FunctionLookup::NotFound
        )
    };
    match node {
        Node::Expr(e) => {
            let ExprNode::Function(f) = &e.node else {
                return Ok(());
            };
            let session = is_session_qualifier(&f.qualifier);
            let bare = f.qualifier.is_empty()
                && is_registry_call(&f.name)
                && !super::ops::is_qualify_wrapper(&f.name)
                && !f.name.eq_ignore_ascii_case("stack")
                && !is_unnest_call(&f.name)
                && !is_grammar_unit_call(&f.name)
                && !builtin(&f.name);
            if session || bare {
                let mut parts = f.qualifier.clone();
                parts.push(f.name.clone());
                return Err(AnalysisError::new(
                    UnresolvedRoutine {
                        routine_name: quoted(&parts),
                        search_path: search_path(ctx),
                    },
                    e.origin,
                ));
            }
        }
        Node::Plan(p) => {
            let PlanNode::TableFunction { name, .. } = &p.node else {
                return Ok(());
            };
            let parts: Vec<String> = name
                .split(crate::TABLE_FUNCTION_NAME_SEP)
                .map(str::to_owned)
                .collect();
            let session = parts.len() > 1 && is_session_qualifier(&parts[..parts.len() - 1]);
            let builtin_table = name.eq_ignore_ascii_case("json_tuple")
                || matches!(
                    ctx.table_functions.lookup(name, ctx.profile),
                    super::TableFunctionLookup::Found(_)
                );
            if (session || parts.len() == 1) && !builtin_table {
                return Err(AnalysisError::new(
                    krishiv_common::error::UnresolvableTableValuedFunction {
                        name: quoted(&parts),
                    },
                    p.origin,
                ));
            }
        }
    }
    Ok(())
}

/// The SQL-bodied table function `name` (a `FROM f(..)` table function name, parts joined by
/// [`crate::TABLE_FUNCTION_NAME_SEP`]), if it is one.
pub(super) fn sql_table_function(
    ctx: &AnalysisContext,
    name: &str,
) -> Option<Arc<super::SqlFunction>> {
    let parts: Vec<String> = name
        .split(crate::TABLE_FUNCTION_NAME_SEP)
        .map(str::to_owned)
        .collect();
    match ctx.functions.lookup(&parts, ctx.profile) {
        FunctionLookup::Sql(def) => Some(def),
        _ => None,
    }
}

/// The SQL-bodied function an unresolved call `f` calls, if it calls one (a `builtin.` call never does).
pub(super) fn sql_call(
    ctx: &AnalysisContext,
    f: &crate::FunctionCall,
) -> Option<Arc<super::SqlFunction>> {
    if !is_registry_call(&f.name) || is_builtin_qualifier(&f.qualifier, ctx.profile) {
        return None;
    }
    let parts = if f.qualifier.is_empty() {
        vec![f.name.clone()]
    } else {
        let mut parts = f.qualifier.clone();
        parts.push(f.name.clone());
        parts
    };
    match ctx.functions.lookup(&parts, ctx.profile) {
        FunctionLookup::Sql(def) => Some(def),
        _ => None,
    }
}

/// Whether a call of `name` is for the function registry to answer: not a
/// canonical operator or a grouping function.
fn is_registry_call(name: &str) -> bool {
    crate::Builtin::from_name(name).is_none_or(crate::Builtin::is_analyzer_internal)
        && super::analytics::GroupingFn::from_name(name).is_none()
}

/// Whether `name` is `TIMESTAMPADD` or `TIMESTAMPDIFF` (any case): the
/// functions only Spark's grammar builds, from a keyword unit.
fn is_grammar_unit_call(name: &str) -> bool {
    name.eq_ignore_ascii_case("timestampadd") || name.eq_ignore_ascii_case("timestampdiff")
}

/// A function name of three or more parts in the session catalog
/// (`a.b.c.d()`, `spark_catalog.a.b.c()`) has a namespace of several parts,
/// which the session catalog's functions cannot have (Spark's
/// `asFunctionIdentifier`): `REQUIRES_SINGLE_PART_NAMESPACE`.
pub(super) fn check_function_namespace(
    ctx: &AnalysisContext,
    f: &crate::FunctionCall,
    origin: Origin,
) -> Result<(), AnalysisError> {
    if f.qualifier.len() < 2
        || is_session_qualifier(&f.qualifier)
        || is_builtin_qualifier(&f.qualifier, ctx.profile)
    {
        return Ok(());
    }
    // Before 4.2 `system.builtin` names no catalog (Krishiv's own `system` catalog
    // included): the name falls to the current catalog as a two-part namespace (Spark 3.5.7,
    // 4.0.0 and 4.1.0 runs), as `system.builtin.f` of no built-in does from 4.2 on.
    if names_builtin(&f.qualifier) {
        let mut parts = f.qualifier.clone();
        parts.push(f.name.clone());
        return Err(builtin_miss(ctx, &parts, &search_path(ctx), origin));
    }
    let mut named = f.qualifier.clone();
    named.push(f.name.clone());
    if let Some((catalog, ident)) = locate(ctx, &named)
        && catalog.single_part_namespace()
        && ident.namespace.len() != 1
    {
        let mut parts = ident.namespace;
        parts.push(ident.name);
        return Err(AnalysisError::new(
            RequiresSinglePartNamespace {
                session_catalog: catalog.name().to_owned(),
                identifier: quoted(&parts),
            },
            origin,
        ));
    }
    Ok(())
}

/// The call lowering gives `UNNEST(..)` in `FROM`, which `generate_node` expands.
fn is_unnest_call(name: &str) -> bool {
    name == crate::UNNEST_FUNCTION || name == crate::UNNEST_ORDINALITY_FUNCTION
}

fn check_function(
    ctx: &AnalysisContext,
    f: &crate::FunctionCall,
    origin: Origin,
) -> Result<(), AnalysisError> {
    // A generator's `stack` argument is rewritten by Resolve; anywhere else
    // Resolve still refuses the call.
    if f.qualifier.is_empty() && (f.name.eq_ignore_ascii_case("stack") || is_unnest_call(&f.name)) {
        return Ok(());
    }
    // `builtin.f` / `system.builtin.f` (case-insensitively) resolve to the
    // builtin function; `session.f` / `system.session.f` reach a session
    // UDF only; any other qualifier is an unresolved routine.
    // A function stored in a namespace of the session's catalog is named by
    // its qualifier.
    // Spark 3.5 has neither the `builtin` nor the `session` namespace: there such a qualifier is
    // a name like any other (a Spark 3.5.9 run). `builtin` qualifies built-ins from 4.2 only
    // (`is_builtin_qualifier`); on 4.0 and 4.1 it is an ordinary namespace.
    let system_qualifier = is_session_qualifier(&f.qualifier) || names_builtin(&f.qualifier);
    let pre_4_0 = ctx.profile < SparkProfile::V4_0;
    if !f.qualifier.is_empty()
        && (pre_4_0
            || !(is_session_qualifier(&f.qualifier)
                || is_builtin_qualifier(&f.qualifier, ctx.profile)))
    {
        let mut named = f.qualifier.clone();
        named.push(f.name.clone());
        if matches!(
            ctx.functions.lookup(&named, ctx.profile),
            FunctionLookup::Sql(_)
        ) {
            return Ok(());
        }
    }
    // An unregistered Python UDF call is `session.<NUL-marked name>`, built by the DataFrame
    // API, not written in SQL: it keeps its session namespace on every profile.
    let internal_udf = is_session_qualifier(&f.qualifier) && f.name.starts_with('\u{0}');
    if pre_4_0 && system_qualifier && !internal_udf {
        return Err(unresolved_as_written(ctx, f, origin));
    }
    check_function_namespace(ctx, f, origin)?;
    let (parts, builtin) = qualified_parts(f, ctx.profile, &search_path(ctx), origin)?;
    // A session-qualified call resolves through the full parts (UDFs only).
    if is_session_qualifier(&f.qualifier) {
        let named = f.arg_names.iter().any(Option::is_some);
        let registry = ctx.functions.lookup(&parts, ctx.profile);
        if matches!(registry, FunctionLookup::Sql(_)) {
            return Ok(());
        }
        if matches!(registry, FunctionLookup::NotFound) {
            return Err(AnalysisError::new(
                UnresolvedRoutine {
                    routine_name: quoted(&parts),
                    search_path: search_path(ctx),
                },
                origin,
            ));
        }
        if named
            && super::builtins::named_signature(&f.name).is_none()
            && !super::exprs::passes_names(&registry, ctx.profile)
        {
            return Err(AnalysisError::new(
                NamedParametersNotSupported {
                    function_name: quoted(&parts),
                },
                origin,
            ));
        }
        return match registry {
            FunctionLookup::KnownUnsupported => {
                Err(unsupported(format!("function {}", parts.join(".")), origin))
            }
            _ => Ok(()),
        };
    }
    let name = builtin.as_deref().unwrap_or(&f.name);
    // `TIMESTAMPADD` and `TIMESTAMPDIFF` are grammar, not catalog functions:
    // only the keyword-unit form (lowered to a string literal unit) builds
    // one. Any other spelling (`TIMESTAMPADD(IDENTIFIER('YEAR'), ...)`,
    // `timestampdiff(col, a, b)`) is a plain call Spark's catalog lacks,
    // refused before its arguments resolve.
    if is_grammar_unit_call(name)
        && !f
            .args
            .first()
            .is_some_and(|a| matches!(a.node, crate::ExprNode::Literal(crate::Literal::String(_))))
    {
        return Err(unresolved_as_written(ctx, f, origin));
    }
    let named = f.arg_names.iter().any(Option::is_some);
    // The canonical operators exist in every profile; the analyzer types
    // them itself.
    let builtin_op = crate::Builtin::from_name(name).is_some_and(|b| !b.is_analyzer_internal());
    // `grouping` and `grouping_id` are the analyzer's too (grouping sets).
    // `qualify` is lowering's marker for a `QUALIFY` predicate, resolved
    // (and stripped) by the analyzer's filter path, never a routine.
    let grouping = super::analytics::GroupingFn::from_name(name).is_some()
        || super::ops::is_qualify_wrapper(name);
    let registry = if builtin_op || grouping {
        None
    } else {
        Some(
            ctx.functions
                .lookup(std::slice::from_ref(&name.to_owned()), ctx.profile),
        )
    };
    // A builtin-qualified call (`builtin.f`, `system.builtin.f`) reaches
    // built-ins only: a session function of the same name (a Rust or Python
    // UDF, a temporary SQL function) stays unresolved.
    let session_function = matches!(
        &registry,
        Some(FunctionLookup::Found(entry))
            if matches!(
                entry.id,
                crate::FunctionId::Udf { .. } | crate::FunctionId::PythonUdf { .. }
            )
    ) || matches!(&registry, Some(FunctionLookup::Sql(_)));
    let unresolved = matches!(&registry, Some(FunctionLookup::NotFound) | None);
    // On Spark 3.5 the built-in `percentile_cont` / `percentile_disc` exist only as the
    // bare `WITHIN GROUP` grammar form: a plain or qualified call is a routine its catalog
    // lacks (a session function of that name still answers).
    let grammar_only = super::builtins::is_grammar_percentile(name, ctx.profile)
        && (f.within_group.is_empty() || builtin.is_some())
        && matches!(
            &registry,
            Some(FunctionLookup::Found(entry)) if matches!(entry.id, crate::FunctionId::Registry { .. })
        );
    // A built-in Spark registers as a table function only is, wherever an
    // expression is, `NOT_A_SCALAR_FUNCTION` from 4.2 (`LookupFunctions`) and
    // `UNRESOLVED_ROUTINE` before, ahead of its arguments; a session function
    // of the name wins (Spark 3.5.7, 4.0.1, 4.1.0 and 4.2.0 runs).
    if !builtin_op && !grouping && !session_function && is_table_function_only(name) {
        if ctx.profile < SparkProfile::V4_2 {
            return Err(AnalysisError::new(
                UnresolvedRoutine {
                    routine_name: quoted(&parts),
                    search_path: search_path(ctx),
                },
                origin,
            ));
        }
        let mut written = f.qualifier.clone();
        written.push(f.name.clone());
        return Err(AnalysisError::new(
            NotAScalarFunction {
                function_name: quoted(&written),
            },
            origin,
        ));
    }
    // Unknown functions fail before any named-argument check (Spark never
    // reaches a builder for them).
    if !builtin_op
        && !grouping
        && (unresolved || (builtin.is_some() && session_function) || grammar_only)
    {
        if builtin.is_some() {
            return Err(builtin_miss(ctx, &parts, &search_path(ctx), origin));
        }
        return Err(AnalysisError::new(
            UnresolvedRoutine {
                routine_name: quoted(&parts),
                search_path: search_path(ctx),
            },
            origin,
        ));
    }
    // A SQL-bodied function takes named arguments by its own parameters;
    // the call is checked when it is inlined.
    if matches!(registry, Some(FunctionLookup::Sql(_))) {
        return Ok(());
    }
    // A named call of a function without a named-parameter signature is
    // rejected before the function itself is (as Spark's builders do); a
    // call with a signature is checked during resolution, which rearranges
    // first.
    if named {
        let python = registry
            .as_ref()
            .is_some_and(|found| super::exprs::passes_names(found, ctx.profile));
        if super::builtins::named_signature(name).is_none() && !python {
            return Err(AnalysisError::new(
                NamedParametersNotSupported {
                    function_name: quoted(&parts),
                },
                origin,
            ));
        }
        return Ok(());
    }
    match registry {
        Some(FunctionLookup::KnownUnsupported) => {
            Err(unsupported(format!("function {}", parts.join(".")), origin))
        }
        _ => Ok(()),
    }
}

/// The error of a qualified call no catalog holds, naming the function as written: `a.b.f` is
/// looked up in the session catalog (a namespace of two parts), `a.f` is not found.
fn unresolved_as_written(
    ctx: &AnalysisContext,
    f: &crate::FunctionCall,
    origin: Origin,
) -> AnalysisError {
    let mut parts = f.qualifier.clone();
    parts.push(f.name.clone());
    // Spark 3.5 has no `system` catalog, so `system.builtin.f` is looked up in the current
    // catalog under the namespace `system`.`builtin`. The session catalog refuses a namespace of
    // two parts and names it without the function (`spark_catalog requires a single-part
    // namespace, but got `system`.`builtin`.`, a Spark 3.5.9 run); Krishiv renders 4.x's
    // template, whose text has the word `identifier` before the name. Any other current catalog
    // answers for itself (a JDBC catalog: `IDENTIFIER_TOO_MANY_NAME_PARTS`, a Spark 3.5.9 run);
    // one without the function is `UNRESOLVED_ROUTINE`, below.
    if ctx.profile < SparkProfile::V4_0 && f.qualifier.len() >= 2 {
        let (catalog, namespace) = if f.qualifier[0].eq_ignore_ascii_case("system") {
            let current = ctx.catalogs.current_catalog();
            let session = current.eq_ignore_ascii_case(SESSION_CATALOG);
            (
                session.then(|| ctx.catalogs.catalog(current)).flatten(),
                &f.qualifier[..],
            )
        } else {
            let catalog = locate(ctx, &parts).map(|(c, _)| c);
            let namespace = if ctx.catalogs.catalog(&f.qualifier[0]).is_none() {
                &f.qualifier[..]
            } else {
                &f.qualifier[1..]
            };
            (catalog, namespace)
        };
        if let Some(catalog) = catalog {
            return AnalysisError::new(
                RequiresSinglePartNamespace {
                    session_catalog: catalog.name().to_owned(),
                    identifier: quoted(namespace),
                },
                origin,
            );
        }
        if f.qualifier[0].eq_ignore_ascii_case("system") {
            return AnalysisError::new(
                UnresolvedRoutine {
                    routine_name: quoted(&parts),
                    search_path: search_path(ctx),
                },
                origin,
            );
        }
    }
    if f.qualifier.len() >= 2
        && let Some((catalog, _)) = locate(ctx, &parts)
    {
        return AnalysisError::new(
            RequiresSinglePartNamespace {
                session_catalog: catalog.name().to_owned(),
                identifier: quoted(&parts),
            },
            origin,
        );
    }
    AnalysisError::new(
        UnresolvedRoutine {
            routine_name: quoted(&parts),
            search_path: search_path(ctx),
        },
        origin,
    )
}

/// Whether `qualifier` names the built-in catalog (`builtin` or
/// `system.builtin`, case-insensitively) under `profile`: such a call reaches
/// built-ins only. The qualified forms are Spark 4.2's; before it (3.5.7,
/// 4.0.0, 4.1.0 runs) `builtin` is a namespace like any other, so `builtin.abs`
/// is an unresolved routine and `system.builtin.abs` a two-part namespace of
/// the session catalog (`REQUIRES_SINGLE_PART_NAMESPACE`).
pub(crate) fn is_builtin_qualifier(qualifier: &[String], profile: super::SparkProfile) -> bool {
    profile >= super::SparkProfile::V4_2 && names_builtin(qualifier)
}

/// Whether `qualifier` is spelled `builtin` or `system.builtin`
/// (case-insensitively), whatever the profile: for shape checks made where no
/// profile is known, or only on 4.2+ constructs, whose call is resolved (and
/// refused before 4.2) later.
pub(crate) fn names_builtin(qualifier: &[String]) -> bool {
    matches!(qualifier, [q] if q.eq_ignore_ascii_case("builtin"))
        || matches!(qualifier, [s, b]
        if s.eq_ignore_ascii_case("system") && b.eq_ignore_ascii_case("builtin"))
}

/// The error of a builtin-qualified call (`builtin.f`, `system.builtin.f`)
/// no built-in answers, a session function of that name included (Spark
/// 3.5.7, 4.1.0, 4.2.0 and 4.3.0 runs): `builtin.f` is an unresolved routine;
/// `system.builtin.f` falls to the current catalog (`system` names no function
/// catalog there) as a two-part namespace, so in the session catalog it is
/// `REQUIRES_SINGLE_PART_NAMESPACE`. Before 4.2 Spark's parameter is the
/// namespace alone (`system`.`builtin`, Spark 3.5.7, 4.0.0 and 4.1.0 runs); from
/// 4.2 it is the whole identifier, the function included (Spark 4.2.0 run).
pub(super) fn builtin_miss(
    ctx: &AnalysisContext,
    parts: &[String],
    search_path: &str,
    origin: Origin,
) -> AnalysisError {
    if parts.len() == 3
        && let Some(catalog) = ctx.catalogs.catalog(ctx.catalogs.current_catalog())
        && catalog.single_part_namespace()
    {
        let named = if ctx.profile < SparkProfile::V4_2 {
            &parts[..2]
        } else {
            parts
        };
        return AnalysisError::new(
            RequiresSinglePartNamespace {
                session_catalog: catalog.name().to_owned(),
                identifier: quoted(named),
            },
            origin,
        );
    }
    AnalysisError::new(
        UnresolvedRoutine {
            routine_name: quoted(parts),
            search_path: search_path.to_owned(),
        },
        origin,
    )
}

/// Whether `qualifier` names a session UDF catalog (`session` or
/// `system.session`, case-insensitively): such a call reaches UDFs only.
pub(super) fn is_session_qualifier(qualifier: &[String]) -> bool {
    matches!(qualifier, [q] if q.eq_ignore_ascii_case("session"))
        || matches!(qualifier, [s, q]
        if s.eq_ignore_ascii_case("system") && q.eq_ignore_ascii_case("session"))
}

/// The routine a call names: every part as written (`parts`), and the
/// builtin name when the qualifier is `builtin` or `system.builtin`
/// (case-insensitively). A session qualifier (`session`, `system.session`)
/// carries no builtin name; any other qualifier is `UNRESOLVED_ROUTINE`.
pub(super) fn qualified_parts(
    f: &crate::FunctionCall,
    profile: super::SparkProfile,
    search_path: &str,
    origin: Origin,
) -> Result<(Vec<String>, Option<String>), AnalysisError> {
    let mut parts = f.qualifier.clone();
    parts.push(f.name.clone());
    if f.qualifier.is_empty() {
        return Ok((parts, None));
    }
    if is_session_qualifier(&f.qualifier) {
        return Ok((parts, None));
    }
    if !is_builtin_qualifier(&f.qualifier, profile) {
        return Err(AnalysisError::new(
            UnresolvedRoutine {
                routine_name: quoted(&parts),
                search_path: search_path.to_owned(),
            },
            origin,
        ));
    }
    Ok((parts, Some(f.name.clone())))
}

pub(super) fn search_path(ctx: &AnalysisContext) -> String {
    let entries: Vec<String> = ctx.catalogs.sql_path().iter().map(|e| quoted(e)).collect();
    format!("[{}]", entries.join(", "))
}

pub(super) fn lower_sql(
    ctx: &AnalysisContext,
    query: &str,
    args: &SqlArgs,
    origin: Origin,
    source: SourceId,
) -> Result<Arc<LogicalPlan>, AnalysisError> {
    lower_sql_guarded(ctx, query, args, origin, source, false).map(|(root, _)| root)
}

/// [`lower_sql`]; with `optimistic`, the window keys that rest on an input of unknown columns are returned
/// as guards for Bind to check against the loaded tables.
fn lower_sql_guarded(
    ctx: &AnalysisContext,
    query: &str,
    args: &SqlArgs,
    origin: Origin,
    source: SourceId,
    optimistic: bool,
) -> Result<(Arc<LogicalPlan>, Vec<time_window::Guard>), AnalysisError> {
    let Some(frontend) = &ctx.sql else {
        return Err(unsupported("SQL text without a SQL front end", origin));
    };
    let bound;
    let query = if matches!(args, SqlArgs::None) {
        query
    } else {
        bound = frontend
            .bind(query, args)
            .map_err(|e| AnalysisError::new(e, origin))?;
        &bound
    };
    let names = time_window::Names::of(&ctx.conf);
    let (lowered, guards) = time_window::rewrite_guarded(
        Arc::clone(frontend.lower(query, source)?.root()),
        if optimistic {
            names.optimistic()
        } else {
            names
        },
    )?;
    // SQL text follows the session's CTE precedence like the plan around it.
    let policy = super::legacy::CtePolicy {
        precedence: ctx.conf.cte_precedence,
        case_sensitive: ctx.conf.case_sensitive,
    };
    let lowered = match policy.precedence {
        super::CtePrecedencePolicy::Corrected => lowered,
        super::CtePrecedencePolicy::Exception => {
            if let Some(conflict) = super::legacy::nested_conflict(&lowered, policy)? {
                return Err(conflict);
            }
            lowered
        }
        super::CtePrecedencePolicy::Legacy => {
            super::legacy::eliminate(&lowered, policy).map_err(|e| AnalysisError::new(e, origin))?
        }
    };
    Ok((lowered, guards))
}

/// Where name `parts` live: the catalog and the identity to load.
pub(super) fn locate(
    ctx: &AnalysisContext,
    parts: &[String],
) -> Option<(Arc<dyn Catalog>, TableIdent)> {
    let (last, init) = parts.split_last()?;
    let named = (parts.len() > 1)
        .then(|| ctx.catalogs.catalog(&parts[0]))
        .flatten();
    let (catalog, namespace) = match named {
        Some(c) => (c, init[1..].to_vec()),
        None => {
            let c = ctx.catalogs.catalog(ctx.catalogs.current_catalog())?;
            let ns = if init.is_empty() {
                ctx.catalogs.current_namespace().to_vec()
            } else {
                init.to_vec()
            };
            (c, ns)
        }
    };
    let ident = TableIdent {
        catalog: catalog.name().to_owned(),
        namespace,
        name: last.clone(),
    };
    Some((catalog, ident))
}

/// How the name `parts` was written, for the catalog that loads it.
fn form(parts: &[String], case_sensitive: bool, temporary_only: bool) -> NameForm {
    NameForm {
        case_sensitive,
        qualified: parts.len() > 1,
        temporary_only,
    }
}

/// The name a table is authorized under. A catalog names a temporary table that shadows a stored
/// one in the [`crate::SHADOWING_TEMPORARY_NAMESPACE`] to tell their scans apart; rules are
/// written for the name a user knows, in the session catalog's `default` namespace.
fn securable_ident(ident: &TableIdent) -> TableIdent {
    let mut ident = ident.clone();
    if ident.catalog == "spark_catalog" && ident.namespace == [crate::SHADOWING_TEMPORARY_NAMESPACE]
    {
        ident.namespace = vec!["default".to_owned()];
    }
    ident
}

/// `ident` as a catalog resolving case-insensitively sees it.
fn fold(ident: &TableIdent, case_sensitive: bool) -> TableIdent {
    if case_sensitive {
        return ident.clone();
    }
    TableIdent {
        catalog: ident.catalog.clone(),
        namespace: ident
            .namespace
            .iter()
            .map(|s| krishiv_types::fold_name(s))
            .collect(),
        name: krishiv_types::fold_name(&ident.name),
    }
}

/// Asks the policy about the read of `securable` (a catalog table or view) once per query, as the
/// analysis' [`AnalysisMode::read_privilege`](super::AnalysisMode::read_privilege) (`Select`, or
/// `Browse` for a metadata analysis; paths always ask `Select`, see [`bind_files`]); a denial or
/// any policy error fails closed, without the policy's reason or error text, and row filters and
/// column masks on a `Select` are rejected until they can be applied.
async fn authorize(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    securable: Securable,
    origin: Origin,
) -> Result<usize, AnalysisError> {
    authorize_as(
        ctx,
        b,
        checked,
        securable,
        ctx.mode.read_privilege(),
        origin,
    )
    .await
}

/// Whether [`authorize`] would let `securable` be read, asked without telling the policy of a refusal.
async fn reads(ctx: &AnalysisContext, b: &Bindings, securable: &Securable) -> bool {
    let asked = asked_privilege(ctx, securable, ctx.mode.read_privilege());
    b.under_definer || super::access::allowed(&*ctx.policy, &ctx.principal, securable, asked).await
}

/// [`reads`] of the table `ident`, as written and folded.
async fn reads_table(ctx: &AnalysisContext, b: &Bindings, ident: &TableIdent) -> bool {
    let folded = fold(ident, ctx.conf.case_sensitive);
    reads(ctx, b, &Securable::Table(securable_ident(ident))).await
        && reads(ctx, b, &Securable::Table(securable_ident(&folded))).await
}

/// `USAGE` on each secret scope in `scopes` (E12).
async fn authorize_usage(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    scopes: &[String],
    origin: Origin,
) -> Result<(), AnalysisError> {
    for scope in scopes {
        let securable = Securable::Secret {
            scope: scope.clone(),
        };
        authorize_as(ctx, b, checked, securable, Privilege::Usage, origin).await?;
    }
    Ok(())
}

/// [`authorize`] for `privilege`.
async fn authorize_as(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    securable: Securable,
    privilege: Privilege,
    origin: Origin,
) -> Result<usize, AnalysisError> {
    if let Some((_, i)) = checked
        .iter()
        .find(|(s, i)| *s == securable && b.securables[*i].1 == privilege)
    {
        return Ok(*i);
    }
    // A catalog table or view read under a definer view's text was asked of the view's owner
    // (paths, secret scopes and store options are still the principal's).
    if b.under_definer
        && matches!(securable, Securable::Table(_) | Securable::View(_))
        && matches!(privilege, Privilege::Select | Privilege::Browse)
    {
        b.securables.push((securable.clone(), privilege));
        let i = b.securables.len() - 1;
        b.definer_only.insert(i);
        checked.push((securable, i));
        return Ok(i);
    }
    // A policy that decides columns is asked only whether the schema may be seen here; the rows
    // are asked per referenced column once the query is resolved (`authorize_columns`).
    let asked = asked_privilege(ctx, &securable, privilege);
    let policy =
        super::access::authorize_read(&*ctx.policy, &ctx.principal, &securable, asked, privilege)
            .await
            .map_err(|e| AnalysisError::new(e, origin))?;
    b.securables.push((securable.clone(), privilege));
    let i = b.securables.len() - 1;
    if let Some(policy) = policy {
        b.policies.insert(i, Arc::new(policy));
    }
    checked.push((securable, i));
    Ok(i)
}

/// The privilege [`authorize_as`] asks for `privilege` on `securable`: `Browse` for a table or
/// view read under a policy that decides columns.
fn asked_privilege(
    ctx: &AnalysisContext,
    securable: &Securable,
    privilege: Privilege,
) -> Privilege {
    if privilege == Privilege::Select
        && matches!(securable, Securable::Table(_) | Securable::View(_))
        && ctx.policy.column_level()
    {
        Privilege::Browse
    } else {
        privilege
    }
}

/// Tells the policy the table reads [`load`] is about to ask (ADR 0049 §3), so a remote provider
/// decides them in one call: each catalog read's name as located, as written and folded. A hint
/// ([`AccessPolicy::prefetch`]): the names a bare read finds on the SQL path, the catalog's own
/// identifier and the view kind are asked as they come.
async fn prefetch_reads(ctx: &AnalysisContext, b: &Bindings, found: &[Found<'_>]) {
    if b.under_definer {
        return;
    }
    let cs = ctx.conf.case_sensitive;
    let mut items: Vec<(Securable, Privilege)> = Vec::new();
    for f in found {
        let name = match f {
            Found::Table(name, ..) | Found::Scan(name, ..) | Found::StreamTable(name, ..) => *name,
            _ => continue,
        };
        let Some((catalog, ident)) = locate(ctx, crate::table_parts(name)) else {
            continue;
        };
        let base = catalog.base_table(&ident);
        let names = [Some(ident), base].into_iter().flatten();
        for ident in names.flat_map(|i| [fold(&i, cs), i]) {
            let securable = Securable::Table(ident);
            let privilege = asked_privilege(ctx, &securable, ctx.mode.read_privilege());
            let item = (securable, privilege);
            if !items.contains(&item) {
                items.push(item);
            }
        }
    }
    if !items.is_empty() {
        ctx.policy.prefetch(&ctx.principal, &items).await;
    }
}

/// For every table a plan reads (`Read` or an already-resolved `Scan`): asks
/// the policy about the name as located, before any metadata is read (so a
/// denied principal learns nothing about existence); loads the table once,
/// pinning one version per table and selector; and asks the policy again under the
/// catalog's own identifier when it differs. A scan must name a table that
/// exists, at the pinned version, with columns the table has.
async fn load(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    found: Vec<Found<'_>>,
) -> Result<(), AnalysisError> {
    let cs = ctx.conf.case_sensitive;
    let mut checked: Vec<(Securable, usize)> = Vec::new();
    super::time_travel::evaluate(
        ctx,
        b,
        found.iter().filter_map(|f| match f {
            Found::Table(_, travel, ..) => *travel,
            _ => None,
        }),
    );
    prefetch_reads(ctx, b, &found).await;
    // Scans already validated, by table: a scan of one table may differ from
    // another in version and columns, and each is checked on its own.
    type Seen<'a> = (bool, Option<crate::Pin>, Canonical, &'a [BoundColumn]);
    let mut validated: HashMap<&[String], Vec<Seen<'_>>> = HashMap::new();
    for f in found {
        let (name, travel, version, columns, origin, options, stream) = match f {
            Found::Connector(source, origin) => {
                bind_connector(ctx, b, &mut checked, source, origin).await?;
                continue;
            }
            Found::Files(source, origin) => {
                if origin.sql.is_some()
                    && let ReadSource::Files { format, paths, .. } = source
                {
                    sql_on_files(ctx, b, format, paths, origin)?;
                }
                bind_files(ctx, b, &mut checked, source, origin).await?;
                continue;
            }
            Found::FileScan(source, columns, origin) => {
                let i = bind_files(ctx, b, &mut checked, source, origin).await?;
                let known = columns.iter().all(|c| {
                    b.files[i]
                        .columns
                        .iter()
                        .any(|m| m.name == c.name && m.data_type == c.data_type)
                });
                if !known {
                    return Err(unsupported("a scan that does not match its files", origin));
                }
                continue;
            }
            Found::Secrets(scopes, origin) => {
                authorize_usage(ctx, b, &mut checked, &scopes, origin).await?;
                continue;
            }
            Found::StreamPaths(source, origin) => {
                authorize_stream(ctx, b, &mut checked, source, origin).await?;
                continue;
            }
            Found::StoreOptions(origin) => {
                authorize_store_options(ctx, b, &mut checked, origin).await?;
                continue;
            }
            Found::Descriptor(path, origin) => {
                descriptors::bind_descriptor(ctx, b, &mut checked, path, origin).await?;
                continue;
            }
            Found::Table(name, travel, options, origin) => {
                (name, travel, None, &[][..], origin, Some(options), false)
            }
            Found::Scan(name, travel, version, columns, origin) => {
                (name, travel, version, columns, origin, None, false)
            }
            Found::StreamTable(name, columns, origin) => {
                (name, None, None, columns, origin, None, true)
            }
        };
        // A read names a version of its table; a resolved scan holds the one it was resolved to.
        let scan = options.is_none();
        let (selected, canonical) = if let Some(options) = options {
            (b.tables.selected(travel, options), Canonical::Current)
        } else {
            let Some(canonical) = Canonical::of_scan(travel) else {
                return Err(unsupported("a scan that does not match its table", origin));
            };
            (Selected::Current, canonical)
        };
        let read = match (&selected, version) {
            (Selected::Spec(spec), _) => TableRead::Spec(spec.clone()),
            (_, Some(pin)) => TableRead::Pinned(pin),
            _ => match &ctx.wap_branch {
                Some(branch) if !scan => TableRead::SessionBranch(Arc::clone(branch)),
                _ => TableRead::Current,
            },
        };
        if !scan && b.tables.get(name, &selected).is_some()
            || scan
                && validated.get(name).is_some_and(|v| {
                    v.iter().any(|(s, ver, c, cols)| {
                        *s == stream && *ver == version && *c == canonical && *cols == columns
                    })
                })
        {
            continue;
        }
        // A temporary table named past a `WITH` definition is bound as its bare name, keyed by the
        // parts the plan holds.
        let (parts, temporary) = match name {
            [mark, bare] if mark == crate::TEMPORARY_TABLE_PART => {
                (std::slice::from_ref(bare), true)
            }
            _ => (crate::table_parts(name), false),
        };
        // What a table the catalog lacks may name as files: the name as written.
        let written = match name {
            [mark, _] if mark == crate::TEMPORARY_TABLE_PART => parts,
            _ => crate::written_parts(name),
        };
        let search_path = b.search_path.clone();
        let not_found = || {
            AnalysisError::new(
                TableOrViewNotFound {
                    relation_name: quoted(written),
                    search_path: search_path.clone(),
                },
                origin,
            )
        };
        let Some((catalog, ident)) = locate(ctx, parts) else {
            if scan {
                return Err(not_found());
            }
            let bound = path_read(ctx, b, &mut checked, written, origin).await?;
            if selected != Selected::Current && matches!(bound, BoundTable::Files(_)) {
                return Err(no_time_travel(quoted(written), origin));
            }
            b.tables.insert(name, selected, bound);
            continue;
        };
        if catalog.single_part_namespace() && ident.namespace.len() != 1 {
            let mut parts = ident.namespace.clone();
            parts.push(ident.name.clone());
            return Err(AnalysisError::new(
                RequiresSinglePartNamespace {
                    session_catalog: catalog.name().to_owned(),
                    identifier: quoted(&parts),
                },
                origin,
            ));
        }
        // A bare name tries each schema of the SQL path in order, in the catalog of its entry (the
        // current namespace when the path names none of this catalog's).
        let mut candidates: Vec<(Arc<dyn Catalog>, TableIdent)> = Vec::new();
        if parts.len() == 1 && !scan && !temporary {
            for entry in ctx.catalogs.sql_path() {
                let (c, namespace) = match entry.as_slice() {
                    // `system.builtin` and `system.session` hold functions, never tables: not candidates.
                    [c, n]
                        if !(c.eq_ignore_ascii_case("system")
                            && (n.eq_ignore_ascii_case("builtin")
                                || n.eq_ignore_ascii_case("session"))) =>
                    {
                        (c, vec![n.clone()])
                    }
                    // A catalog with an empty namespace (`USE system`).
                    [c] => (c, Vec::new()),
                    _ => continue,
                };
                let Some(entry_catalog) = ctx.catalogs.catalog(c) else {
                    continue;
                };
                let ident = TableIdent {
                    catalog: entry_catalog.name().to_owned(),
                    namespace,
                    name: ident.name.clone(),
                };
                candidates.push((entry_catalog, ident));
            }
        }
        let mut temporary_only = temporary;
        if temporary {
            candidates.push((Arc::clone(&catalog), ident.clone()));
        } else if candidates.is_empty() {
            // A path with no schema of this catalog finds a bare name only
            // among the session's temporary views.
            let session = |e: &Vec<String>| {
                matches!(e.as_slice(), [s, q]
                    if s.eq_ignore_ascii_case("system") && q.eq_ignore_ascii_case("session"))
            };
            if parts.len() > 1 || scan || ctx.catalogs.sql_path().iter().any(session) {
                temporary_only = parts.len() == 1 && !scan;
                candidates.push((Arc::clone(&catalog), ident.clone()));
            }
        }
        let mut meta = None;
        // The securables asked for the name as written: a row filter or column mask answered
        // for one of them must be the one the table's own name gets (E14), or the read fails.
        let mut spellings = Vec::new();
        for (catalog, ident) in candidates {
            // Asked as written, and folded the way a case-insensitive catalog
            // folds, so no spelling of a name dodges a rule on another (the
            // catalog's own identifier is asked below once the table is loaded).
            // A name that may select a version of another table (`t.branch_x`) is that table's to
            // decide: refused as written, it is loaded when the policy lets `t` be read, and the
            // refusal is raised unless `t` is what the catalog found.
            let base = catalog.base_table(&ident);
            let mut refused = None;
            for first in [securable_ident(&ident), securable_ident(&fold(&ident, cs))] {
                let first = Securable::Table(first);
                if let Some(base) = &base
                    && !reads(ctx, b, &first).await
                    && reads_table(ctx, b, base).await
                {
                    refused.get_or_insert(first);
                } else {
                    spellings.push(authorize(ctx, b, &mut checked, first, origin).await?);
                }
            }
            let failed = |e: krishiv_common::error::KrishivError| {
                // A delegated catalog's refusal, a catalog limit (P3-T067 §3.3) and a table the
                // catalog serves in a form Krishiv refuses (`KRISHIV_CATALOG_TABLE_UNSUPPORTED`:
                // read restrictions, server-side planning, a metadata table, §4.1) are Krishiv's
                // own text, never the provider's, and tell the user what to do: they stay as they
                // are, as does a catalog's own `KRISHIV_CATALOG_FAILURE` (it carries its reason) and a
                // refused location, `UNSUPPORTED_FEATURE.TIME_TRAVEL`, which names only the table, and
                // `KRISHIV_TIME_TRAVEL_NOT_FOUND`, which names the version the query asked for.
                // Any other class, `KRISHIV_UNSUPPORTED_FEATURE` included, may carry the provider's
                // text and is hidden; the failure names only its class.
                if matches!(
                    e.error_class(),
                    ErrorClass::KrishivCatalogDelegationUnavailable
                        | ErrorClass::KrishivCatalogLimitExceeded
                        | ErrorClass::KrishivCatalogTableUnsupported
                        | ErrorClass::KrishivCatalogFailure
                        | ErrorClass::KrishivCatalogLocationRefused
                        | ErrorClass::UnsupportedFeatureTimeTravel
                        | ErrorClass::KrishivTimeTravelNotFound
                ) {
                    return AnalysisError::new(e, origin);
                }
                AnalysisError::new(
                    KrishivCatalogFailure {
                        catalog: quoted(std::slice::from_ref(&ident.catalog)),
                        relation_name: quoted(parts),
                        reason: format!(
                            "the catalog's answer ({}) is not shown; the server log has the detail",
                            e.error_class().name()
                        ),
                    },
                    origin,
                )
            };
            b.epochs.insert(catalog.name().to_owned(), catalog.epoch());
            let loaded = catalog
                .load_table(&ident, read.clone(), form(parts, cs, temporary_only))
                .await;
            let of_base = match &loaded {
                Ok(Some(m)) => m.ident.namespace.len() < ident.namespace.len(),
                Ok(None) => false,
                // Names what the table lacks: only for who may read the table.
                Err(e) => e.error_class() == ErrorClass::KrishivTimeTravelNotFound,
            };
            if let Some(refused) = refused.take_if(|_| !of_base) {
                authorize(ctx, b, &mut checked, refused, origin).await?;
            }
            // An answer without a table still tells of `t`: that it lacks a version (an older Spark's missing
            // tag is no table at all), or that it exists.
            if !matches!(loaded, Ok(Some(_)))
                && let Some(base) = base
            {
                let base = Securable::Table(securable_ident(&base));
                authorize(ctx, b, &mut checked, base, origin).await?;
            }
            meta = loaded.map_err(failed)?;
            // The catalog answers a pin without knowing which selector chose it.
            if scan && let Some(m) = &mut meta {
                m.canonical = canonical.clone();
            }
            if let Some(m) = &meta
                && let Some(&pinned) = b.pins.get(&m.pin_key())
                && m.pin != Some(pinned)
            {
                if version.is_some() {
                    return Err(unsupported("two versions of one table in a query", origin));
                }
                // Another spelling of a table and version already pinned: read the pin.
                let canonical = m.canonical.clone();
                let read = TableRead::Pinned(pinned);
                meta = catalog
                    .load_table(&ident, read, form(parts, cs, temporary_only))
                    .await
                    .map_err(failed)?;
                if let Some(m) = &mut meta {
                    m.canonical = canonical;
                }
            }
            if meta.is_some() {
                break;
            }
        }
        let Some(meta) = meta else {
            if scan {
                return Err(not_found());
            }
            let bound = path_read(ctx, b, &mut checked, written, origin).await?;
            if selected != Selected::Current && matches!(bound, BoundTable::Files(_)) {
                return Err(no_time_travel(quoted(written), origin));
            }
            b.tables.insert(name, selected, bound);
            continue;
        };
        let securable = match meta.kind {
            TableKind::Table => Securable::Table(securable_ident(&meta.ident)),
            TableKind::View => Securable::View(securable_ident(&meta.ident)),
        };
        let securable = authorize(ctx, b, &mut checked, securable, origin).await?;
        let guarded = b.policies.get(&securable);
        if spellings.iter().any(|i| b.policies.get(i) != guarded) {
            let (refused, privilege) = &b.securables[securable];
            return Err(AnalysisError::new(
                super::access::insufficient_permissions(&ctx.principal, refused, *privilege),
                origin,
            ));
        }
        // Told only to who may read the table, as the clause of a table that is missing is not told.
        if selected == Selected::Unevaluated {
            return Err(no_time_travel(meta.ident.to_string(), origin));
        }
        if let Some(pin) = meta.pin {
            b.pins.entry(meta.pin_key()).or_insert(pin);
        }
        if scan {
            let known = columns.iter().all(|c| {
                meta.columns
                    .iter()
                    .any(|m| m.name == c.name && m.data_type == c.data_type)
            });
            // A stream reads the table's versions as they come, so it pins none.
            if !known || (!stream && version != meta.pin) {
                return Err(unsupported("a scan that does not match its table", origin));
            }
            // A scan resolved before this analysis carries no barrier: a filtered or masked
            // reader must read the table by name, which Resolve guards (E14). Fail closed.
            if b.policies.contains_key(&securable) {
                let (refused, privilege) = &b.securables[securable];
                return Err(AnalysisError::new(
                    super::access::insufficient_permissions(&ctx.principal, refused, *privilege),
                    origin,
                ));
            }
            b.scans.insert(name.to_vec(), securable);
            let declared: HashMap<String, Arc<str>> = meta
                .columns
                .iter()
                .filter_map(|m| Some((m.name.clone(), Arc::from(m.char_varchar.as_deref()?))))
                .collect();
            if !declared.is_empty() {
                b.scan_declared.insert(name.to_vec(), declared);
            }
            if !meta.column_comments.is_empty() {
                let comments = meta
                    .column_comments
                    .iter()
                    .map(|(c, t)| (c.clone(), Arc::from(t.as_str())))
                    .collect();
                b.scan_comments.insert(name.to_vec(), comments);
            }
            validated
                .entry(name)
                .or_default()
                .push((stream, version, canonical, columns));
        } else {
            b.tables.insert(
                name,
                selected,
                BoundTable::Found {
                    meta: Arc::new(meta),
                    securable,
                },
            );
        }
    }
    Ok(())
}

/// A table name no catalog has: Spark's `ResolveSQLOnFile` reads
/// `` format.`path` `` as files when `spark.sql.runSQLOnFiles` is on and
/// `format` is a file source; a data source that reads no files is
/// `UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY`; anything else stays missing.
async fn path_read(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    name: &[String],
    origin: Origin,
) -> Result<BoundTable, AnalysisError> {
    let ([format, path], Some(files)) = (name, &ctx.files) else {
        return Ok(BoundTable::Missing);
    };
    if !ctx.conf.run_sql_on_files {
        return Ok(BoundTable::Missing);
    }
    match files.source_kind(format) {
        SourceKind::File => {}
        SourceKind::Other => {
            return Err(AnalysisError::new(
                UnsupportedDatasourceForDirectQuery {
                    data_source_type: format.clone(),
                },
                origin,
            ));
        }
        SourceKind::Unknown => return Ok(BoundTable::Missing),
    }
    let source = ReadSource::files(
        format.clone(),
        vec![OptionValue::from_user("path", path)],
        BTreeMap::new(),
    );
    Ok(BoundTable::Files(
        bind_files(ctx, b, checked, &source, origin).await?,
    ))
}

/// A read by path written in SQL (`` format.`a/path` ``, which lowering
/// keeps typed): Spark's `ResolveSQLOnFile` reads files only when
/// `spark.sql.runSQLOnFiles` is on and `format` is a file source; otherwise
/// the name is a missing table, or `UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY`
/// for a data source that reads no files.
fn sql_on_files(
    ctx: &AnalysisContext,
    b: &Bindings,
    format: &str,
    paths: &[OptionValue],
    origin: Origin,
) -> Result<(), AnalysisError> {
    let kind = match (&ctx.files, ctx.conf.run_sql_on_files) {
        (Some(f), true) => f.source_kind(format),
        // Without a resolver, `bind_files` reports the read unsupported.
        (None, true) => return Ok(()),
        (_, false) => SourceKind::Unknown,
    };
    match kind {
        SourceKind::File => Ok(()),
        SourceKind::Other => Err(AnalysisError::new(
            UnsupportedDatasourceForDirectQuery {
                data_source_type: format.to_owned(),
            },
            origin,
        )),
        SourceKind::Unknown => {
            let mut name = vec![format.to_owned()];
            name.extend(paths.iter().map(ToString::to_string));
            Err(AnalysisError::new(
                TableOrViewNotFound {
                    relation_name: quoted(&name),
                    search_path: b.search_path.clone(),
                },
                origin,
            ))
        }
    }
}

/// Asks the policy about a streaming source: every qualified path, the scopes of the secrets its options name, and its
/// server-scoped store options. Nothing is listed or inferred: the source carries its schema.
async fn authorize_stream(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    source: &ReadSource,
    origin: Origin,
) -> Result<(), AnalysisError> {
    let ReadSource::Files { paths, options, .. } = source else {
        return Ok(());
    };
    let qualified = match &ctx.files {
        Some(files) => paths
            .iter()
            .map(|p| files.qualify(p))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| AnalysisError::new(e, origin))?,
        None if paths.is_empty() => Vec::new(),
        None => return Err(unsupported("reading files by path", origin)),
    };
    b.reads_files |= !qualified.is_empty();
    for path in &qualified {
        authorize_as(
            ctx,
            b,
            checked,
            Securable::Path(path.clone()),
            Privilege::Select,
            origin,
        )
        .await?;
    }
    let scopes = super::access::secret_scopes(options.values().chain(&qualified));
    authorize_usage(ctx, b, checked, &scopes, origin).await?;
    if server_scoped(options) {
        authorize_store_options(ctx, b, checked, origin).await?;
    }
    Ok(())
}

/// Binds the read by path `source` once per query: qualifies its paths
/// (the form the read uses), asks the policy about each qualified path
/// before anything is listed, then infers the columns. Returns the
/// [`Bindings::files`] index.
async fn bind_files(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    source: &ReadSource,
    origin: Origin,
) -> Result<usize, AnalysisError> {
    b.reads_files = true;
    if let Some(i) = b.files.iter().position(|f| f.source == *source) {
        return Ok(i);
    }
    let (
        ReadSource::Files {
            time_travel,
            format,
            paths,
            options,
            schema,
        },
        Some(files),
    ) = (source, &ctx.files)
    else {
        return Err(unsupported("reading files by path", origin));
    };
    let fail = |e| AnalysisError::new(e, origin);
    let qualified = paths
        .iter()
        .map(|p| files.qualify(p))
        .collect::<Result<Vec<_>, _>>()
        .map_err(fail)?;
    // `Select`, even in a metadata analysis: a path has no stored schema, and inferring one reads
    // the files' contents (with CSV `header=true` the column names are the first line of the file;
    // JSON keys and inferred types are content too), so `Browse` on a path would show a viewer the
    // first line of any file under the allowed roots. Only catalog tables and views get `Browse`.
    for path in &qualified {
        let path = Securable::Path(path.clone());
        authorize_as(ctx, b, checked, path, Privilege::Select, origin).await?;
    }
    for reached in files.also_reads(format, options).map_err(fail)? {
        let reached = Securable::Path(reached);
        authorize_as(ctx, b, checked, reached, Privilege::Select, origin).await?;
    }
    // A `secret('scope', 'key')` reference in the options (or a path) is
    // resolved for the principal only with USAGE on its scope (E12), checked
    // before anything is listed or inferred.
    let scopes = super::access::secret_scopes(options.values().chain(&qualified));
    authorize_usage(ctx, b, checked, &scopes, origin).await?;
    // A server-scoped store option (endpoint, region, account, key file) could point the store,
    // and the server's credentials, at another host: `Manage` on the cluster (admin in server
    // mode, P3-T067b), before anything is listed.
    if server_scoped(options) {
        authorize_store_options(ctx, b, checked, origin).await?;
    }
    // A user schema is never checked against inference: the files are read
    // as it says (Spark's `userSpecifiedSchema`). Either way every file
    // column is nullable, nested elements, values and fields too
    // (`HadoopFsRelation` over `dataSchema.asNullable`), as the scan's rows
    // are typed.
    // A table format that declares its schema keeps it (`keeps_nullability`).
    let keeps = files.keeps_nullability(format);
    let columns = match schema {
        Some(schema) => files.with_schema(format, &qualified, options, schema).await,
        None => files.infer(format, &qualified, options).await,
    }
    .map_err(fail)?
    .into_iter()
    .map(|c| {
        if keeps {
            c
        } else {
            TableColumn {
                nullable: true,
                data_type: c.data_type.as_nullable(),
                ..c
            }
        }
    })
    .collect();
    b.files.push(BoundFiles {
        source: source.clone(),
        read: ReadSource::Files {
            time_travel: time_travel.clone(),
            format: format.to_lowercase(),
            paths: qualified,
            options: options.clone(),
            schema: schema.clone(),
        },
        columns,
    });
    Ok(b.files.len() - 1)
}

/// Asks the connector registry for the columns of a read through a connector, once per read
/// (the analyzer never names a connector's data to the policy: the session's resolver checks
/// the experimental key). A secret in the options needs `USAGE` on its scope first.
async fn bind_connector(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    source: &ReadSource,
    origin: Origin,
) -> Result<(), AnalysisError> {
    b.reads_files = true;
    if b.connectors.iter().any(|c| c.source == *source) {
        return Ok(());
    }
    let (
        ReadSource::Connector {
            name,
            options,
            user_schema,
        },
        Some(connectors),
    ) = (source, &ctx.connectors)
    else {
        return Err(unsupported("reading through a connector", origin));
    };
    let scopes = super::access::secret_scopes(options.values());
    authorize_usage(ctx, b, checked, &scopes, origin).await?;
    if server_scoped(options) {
        authorize_store_options(ctx, b, checked, origin).await?;
    }
    let columns = connectors
        .schema(name, options, user_schema.as_ref())
        .await
        .map_err(|e| AnalysisError::new(e, origin))?;
    b.connectors.push(BoundConnector {
        source: source.clone(),
        columns,
    });
    Ok(())
}

/// Whether `name` is a built-in Spark 4.2 registers as a table function only
/// (its `TableFunctionRegistry` alone; function matrix `registry: table_function`).
pub(crate) fn is_table_function_only(name: &str) -> bool {
    [
        "collations",
        "python_worker_logs",
        "range",
        "sql_keywords",
        "variant_explode",
        "variant_explode_outer",
    ]
    .iter()
    .any(|n| n.eq_ignore_ascii_case(name))
}
