// SPDX-License-Identifier: Apache-2.0
//! The view side table (P3-T063, design `P3-T063-analyze-api.md` §4, review m4): permanent and temporary views
//! are inlined before binding, so there is no IR node for a view read. View inlining records each one it
//! inlines ([`ViewExpansion`]), and [`locate_views`] finds where each landed in the resolved plan. The column
//! lineage pass reads the table: it expands through a view whose base tables were checked against the caller,
//! and shows any other view as a leaf.
//!
//! A view read is identified by the `SubqueryAlias` the inlining built: its alias and its origin (the read's,
//! which resolution keeps). Each expansion has its own entry. Two reads of one view through one shared
//! DataFrame (`df.join(df)`) are inlined twice with the same (alias, origin); the analyzer may resolve the two
//! equal subtrees to one node (the second side under a `Shift`), so a key can have more entries than nodes (only
//! the first entry gets ids), and a consumer matches a node by (alias, origin), never by ids. A view whose query
//! repeats a column name is inlined with a rename by position inside it, a second `SubqueryAlias` of the same
//! key: it is not a read of its own, and only the outer node is located.

use std::collections::{HashMap, HashSet};

use super::TableIdent;
use crate::plan::{LogicalPlan, PlanNode, ReadSource};
use crate::walk::{Node, PtrSet, children};
use crate::{AttrId, Origin, SourceId};

/// The inlined queries of the `SQL SECURITY DEFINER` views of one plan whose reads were authorized
/// for the views' owners (`AnalysisContext::definer_texts`, P3-T062 §2.4). They are trusted by node
/// identity: a node is under a definer text only when it is (or descends from) one of these very
/// nodes, which the session built while inlining the views and holds here, so their addresses are
/// never reused while the set lives. Nothing a caller writes into a plan (an origin, a SQL source
/// number, embedded SQL text) can make a node one of them (review B1).
#[derive(Clone, Default)]
pub struct DefinerTexts {
    roots: std::sync::Arc<[std::sync::Arc<LogicalPlan>]>,
}

/// What the text of a view resolves under in place of the session's settings; `None` is the enclosing text's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ViewScope {
    /// The collation string literals and plain string casts take.
    pub collation: Option<krishiv_types::Collation>,
    /// `spark.sql.ansi.enabled`, for the resolution of the text and for its run.
    pub ansi: Option<bool>,
    /// Whether `spark.sql.timestampType` is `TIMESTAMP_NTZ`: the type of a bare `TIMESTAMP`.
    pub timestamp_ntz: Option<bool>,
}

impl ViewScope {
    /// This scope inside `outer`.
    #[must_use]
    pub fn within(self, outer: Self) -> Self {
        Self {
            collation: self.collation.or(outer.collation),
            ansi: self.ansi.or(outer.ansi),
            timestamp_ntz: self.timestamp_ntz.or(outer.timestamp_ntz),
        }
    }
}

impl DefinerTexts {
    /// The set of the inlined queries `roots`.
    #[must_use]
    pub fn new(roots: Vec<std::sync::Arc<LogicalPlan>>) -> Self {
        Self {
            roots: std::sync::Arc::from(roots),
        }
    }

    /// Whether the set is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.roots.is_empty()
    }

    /// The inlined queries.
    pub(crate) fn roots(&self) -> &[std::sync::Arc<LogicalPlan>] {
        &self.roots
    }

    /// Whether `node` is one of the inlined queries (by address, never by content).
    #[must_use]
    pub fn contains(&self, node: &LogicalPlan) -> bool {
        self.roots.iter().any(|r| std::ptr::eq(&**r, node))
    }

    /// The set without `root` (the query an analysis of the view itself starts from: its own
    /// reads are what that analysis asks).
    #[must_use]
    pub fn without(&self, root: &LogicalPlan) -> Self {
        Self::new(
            self.roots
                .iter()
                .filter(|r| !std::ptr::eq(&***r, root))
                .cloned()
                .collect(),
        )
    }
}

impl std::fmt::Debug for DefinerTexts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DefinerTexts({})", self.roots.len())
    }
}

/// How a view's base tables are authorized (P3-T062 §2.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum ViewSecurity {
    /// A temporary view: its query is the caller's.
    Temporary,
    /// `SQL SECURITY INVOKER`: base tables are checked against the caller.
    Invoker,
    /// `SQL SECURITY DEFINER`: base tables are checked against the view's owner.
    Definer,
}

/// One view read the inlining expanded (one entry per expansion, see the module doc).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ViewExpansion {
    /// The view's name parts.
    pub name: Vec<String>,
    /// The alias of the `SubqueryAlias` the inlining built.
    pub alias: String,
    /// That node's origin (the read's), which resolution keeps.
    pub origin: Origin,
    /// How its base tables are authorized.
    pub security: ViewSecurity,
    /// Whether its base securables were authorized for the caller.
    pub bases_authorized: bool,
    /// The output attributes of this expansion's node in the resolved plan; `None` until located, or when
    /// resolution left no node for it.
    pub output: Option<Vec<AttrId>>,
    /// For a [`ViewSecurity::Definer`] view: what its query reads, as authorized for its owner (the
    /// securables of that analysis, and `Select` on each view its text inlines). A caller shown the
    /// view's query (an `EXPLAIN`, a query profile) is asked them too, as an invoker would be.
    /// Empty otherwise.
    pub owner_reads: Vec<super::SecurableUse>,
}

impl ViewExpansion {
    /// A view read inlined as `SubqueryAlias alias` at `origin`, not located yet.
    #[must_use]
    pub fn new(
        name: Vec<String>,
        alias: String,
        origin: Origin,
        security: ViewSecurity,
        bases_authorized: bool,
    ) -> Self {
        Self {
            name,
            alias,
            origin,
            security,
            bases_authorized,
            output: None,
            owner_reads: Vec::new(),
        }
    }

    /// Whether the view's query may be shown: only a view whose base tables were checked against the
    /// caller (temporary and `INVOKER` views), never a `DEFINER` view.
    #[must_use]
    pub fn expands(&self) -> bool {
        match self.security {
            ViewSecurity::Temporary | ViewSecurity::Invoker => self.bases_authorized,
            ViewSecurity::Definer => false,
        }
    }

    /// Whether the resolved node `alias` at `origin` is a read of this view.
    #[must_use]
    pub fn is_at(&self, alias: &str, origin: Origin) -> bool {
        self.alias == alias && self.origin == origin
    }
}

/// `views` with their [`output`](ViewExpansion::output) set from the resolved plan `root`: the `SubqueryAlias`
/// nodes with an entry's (alias, origin), in plan order, go to that key's entries in recording order, one node
/// each. A node nested under a node of the same key is not another read: it is the rename by position the
/// inlining adds inside a view whose query repeats a column name, so it gets no entry. An entry with no node
/// left keeps `None`: when no entry of its key is located either, no node carries the view (a consumer that
/// must not show a view's query fails closed on it). A node with no entry left (a function body inlined at two
/// call sites) stays a read of the key's views.
#[must_use]
pub fn locate_views(root: &LogicalPlan, mut views: Vec<ViewExpansion>) -> Vec<ViewExpansion> {
    if views.is_empty() {
        return views;
    }
    // The pre-order walk of `walk::visit_distinct`, each node carrying its innermost enclosing view node (an
    // index into `enclosing`, whose entries chain to their own enclosing node).
    let mut enclosing: Vec<(&str, Origin, Option<usize>)> = Vec::new();
    let mut seen: PtrSet<*const ()> = PtrSet::default();
    let mut stack = vec![(Node::Plan(root), None)];
    let mut next = Vec::new();
    while let Some((node, outer)) = stack.pop() {
        if !seen.insert(node.key()) {
            continue;
        }
        let mut inner = outer;
        if let Node::Plan(p) = node
            && let PlanNode::SubqueryAlias { alias, .. } = &p.node
            && views.iter().any(|v| v.is_at(alias, p.origin))
        {
            if !nested(&enclosing, outer, alias, p.origin)
                && let Some(v) = views
                    .iter_mut()
                    .find(|v| v.output.is_none() && v.is_at(alias, p.origin))
            {
                v.output = p
                    .resolved_output()
                    .map(|out| out.into_iter().map(|c| c.id).collect());
            }
            enclosing.push((alias, p.origin, outer));
            inner = Some(enclosing.len() - 1);
        }
        children(node, &mut next);
        stack.extend(next.drain(..).rev().map(|c| (c, inner)));
    }
    views
}

/// Whether the view node chain from `at` up holds a node `alias` at `origin`.
fn nested(
    enclosing: &[(&str, Origin, Option<usize>)],
    mut at: Option<usize>,
    alias: &str,
    origin: Origin,
) -> bool {
    while let Some(&(a, o, up)) = at.and_then(|i| enclosing.get(i)) {
        if a == alias && o == origin {
            return true;
        }
        at = up;
    }
    false
}

/// A base table a query reads through one or more views (ADR 0075).
///
/// It can name a table behind a `SQL SECURITY DEFINER` view, which the caller may not be allowed to see, so its
/// `Debug` output hides every name, and nothing shows one to the caller.
#[derive(Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct ViewRead {
    /// The table, named as in [`Securable::Table`](super::Securable::Table).
    pub table: TableIdent,
    /// The views it is read through, outermost first. A temporary view has a name only: its catalog and
    /// namespace are empty (so a global temporary view looks like a session one of the same name).
    pub via: Vec<TableIdent>,
    /// Whether any view of [`Self::via`] is a `SQL SECURITY DEFINER` view.
    pub definer: bool,
}

impl std::fmt::Debug for ViewRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ViewRead").finish_non_exhaustive()
    }
}

/// A metric view the inlining expanded. The read has no `SubqueryAlias` of its own (an aggregate over it is
/// rewritten over its source), so it is no [`ViewExpansion`]; the nodes of its source are known by the SQL
/// source number the source was lowered under, which is new for each read.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricSource {
    /// The metric view's name parts.
    pub name: Vec<String>,
    /// The number of its source's SQL text.
    pub source: SourceId,
}

impl MetricSource {
    /// The metric view `name`, its source lowered as `source`.
    #[must_use]
    pub fn new(name: Vec<String>, source: SourceId) -> Self {
        Self { name, source }
    }
}

/// A step of a path of views.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Step {
    /// The view of the first entry of its (alias, origin).
    View(usize),
    /// The metric view of an entry.
    Metric(usize),
}

/// The base tables the resolved plan `root` reads through the views `views` and the metric views `metrics`:
/// one entry per table and path, in plan order.
///
/// A subtree shared by several views is reported under each. A file read by its path has no table name and is
/// not reported; nor is a view read only in a `WITH` definition nothing uses, which leaves no node.
#[must_use]
pub fn view_reads(
    root: &LogicalPlan,
    views: &[ViewExpansion],
    metrics: &[MetricSource],
) -> Vec<ViewRead> {
    if views.is_empty() && metrics.is_empty() {
        return Vec::new();
    }
    let mut paths = Paths::default();
    // A node is visited once per path, not once: a shared subtree belongs to every view that reads it.
    let mut seen: HashSet<(*const (), Option<usize>)> = HashSet::new();
    let mut found: HashSet<ViewRead> = HashSet::new();
    let mut out = Vec::new();
    let mut stack = vec![(Node::Plan(root), None)];
    let mut next = Vec::new();
    while let Some((node, mut path)) = stack.pop() {
        if !seen.insert((node.key(), path)) {
            continue;
        }
        if let Node::Plan(p) = node {
            // First the metric view: it encloses the views its source reads.
            if let Some((source, _)) = p.origin.sql
                && let Some(i) = metrics.iter().position(|m| m.source == source)
            {
                path = paths.enter(path, Step::Metric(i));
            }
            match &p.node {
                PlanNode::SubqueryAlias { alias, .. } => {
                    if let Some(i) = views.iter().position(|v| v.is_at(alias, p.origin)) {
                        path = paths.enter(path, Step::View(i));
                    }
                }
                PlanNode::Scan(s) => {
                    if path.is_some()
                        && let ReadSource::Table { name, .. } = &s.source
                        && let Some(table) = table_ident(name)
                    {
                        let read =
                            paths.read(super::bind::securable_ident(&table), path, views, metrics);
                        if found.insert(read.clone()) {
                            out.push(read);
                        }
                    }
                }
                _ => {}
            }
        }
        children(node, &mut next);
        stack.extend(next.drain(..).rev().map(|c| (c, path)));
    }
    out
}

/// The paths of views met, each a step below another one.
#[derive(Default)]
struct Paths {
    steps: Vec<(Option<usize>, Step)>,
    ids: HashMap<(Option<usize>, Step), usize>,
}

impl Paths {
    /// `path` with `step` below it; `path` itself when it holds the step already (the rename by position inside
    /// a view, or a further node of a metric view's source).
    fn enter(&mut self, path: Option<usize>, step: Step) -> Option<usize> {
        if self.up(path).any(|s| s == step) {
            return path;
        }
        let steps = &mut self.steps;
        Some(*self.ids.entry((path, step)).or_insert_with(|| {
            steps.push((path, step));
            steps.len() - 1
        }))
    }

    /// The steps of `path`, innermost first.
    fn up(&self, path: Option<usize>) -> impl Iterator<Item = Step> + '_ {
        let get = |at: Option<usize>| at.and_then(|i| self.steps.get(i));
        std::iter::successors(get(path), move |(outer, _)| get(*outer)).map(|(_, step)| *step)
    }

    /// The read of `table` under `path`.
    fn read(
        &self,
        table: TableIdent,
        path: Option<usize>,
        views: &[ViewExpansion],
        metrics: &[MetricSource],
    ) -> ViewRead {
        let mut via = Vec::new();
        let mut definer = false;
        for step in self.up(path) {
            match step {
                Step::View(i) => {
                    let Some(view) = views.get(i) else { continue };
                    // Entries of one key are reads of one view; if they ever differ, the careful answer.
                    definer |= views.iter().any(|v| {
                        v.security == ViewSecurity::Definer && v.is_at(&view.alias, view.origin)
                    });
                    via.push(match view.security {
                        ViewSecurity::Temporary => bare_ident(&view.name),
                        ViewSecurity::Invoker | ViewSecurity::Definer => {
                            table_ident(&view.name).unwrap_or_else(|| bare_ident(&view.name))
                        }
                    });
                }
                Step::Metric(i) => {
                    let Some(view) = metrics.get(i) else { continue };
                    via.push(table_ident(&view.name).unwrap_or_else(|| bare_ident(&view.name)));
                }
            }
        }
        via.reverse();
        ViewRead {
            table,
            via,
            definer,
        }
    }
}

/// The identifier of the full name `parts` (catalog, namespace, name).
fn table_ident(parts: &[String]) -> Option<TableIdent> {
    let [catalog, namespace @ .., name] = parts else {
        return None;
    };
    Some(TableIdent {
        catalog: catalog.clone(),
        namespace: namespace.to_vec(),
        name: name.clone(),
    })
}

/// The last of the name `parts`, with no catalog or namespace.
fn bare_ident(parts: &[String]) -> TableIdent {
    TableIdent {
        catalog: String::new(),
        namespace: Vec::new(),
        name: parts.last().cloned().unwrap_or_default(),
    }
}
