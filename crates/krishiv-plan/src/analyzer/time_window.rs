// SPDX-License-Identifier: Apache-2.0
//! SQL `window(...)` and `session_window(...)`: Spark's `TimeWindowing` and `SessionWindowing` rules
//! (`ResolveTimeWindows.scala`, `TimeWindowResolution.scala`), as a rewrite of the lowered SQL plan before
//! Bind checks its functions.
//!
//! A single-input node (project, filter, aggregate, sort) whose expressions hold one distinct window call
//! gets a new input and reads the window as the column `window` (`session_window`):
//!
//! * `window(ts, window[, slide[, start]])`: `Generate[explode(__time_windows(ts, ..))] AS window` over the input. The
//!   call (see `krishiv-functions` `scalar/time_window.rs`) holds the windows of `ts` that contain it, so a
//!   NULL time and a time in no window leave no row, as Spark's `IS NOT NULL` / `start <= ts < end` filters
//!   do. Durations are parsed here, as `TimeWindow.parseExpression` does, and checked as
//!   `TimeWindow.checkInputDataTypes` does.
//! * Both forms of `session_window` read the time through `__session_time(ts)`, which casts a string or a date
//!   to `TIMESTAMP`, as Spark's `SessionWindow` does.
//! * `session_window(ts, gap)` as a grouping key of a plain `GROUP BY`: Spark merges the rows whose
//!   `[ts, ts + gap)` ranges touch (`MergingSessionsExec`). Here: the rows with a NULL time or a gap of zero
//!   or less are filtered; a running maximum of the earlier ranges' ends, per the other grouping keys,
//!   numbers the sessions (a new session starts when `ts` is past that end); the session's start and end
//!   are the minimum and maximum over its rows; the aggregate groups by that struct.
//! * `session_window` anywhere else (a `WHERE`, a select item, inside a grouping expression): one range per
//!   row, `named_struct('start', ts, 'end', ts + gap)`, with the same filter. Spark merges such a column
//!   when a later grouping or `DISTINCT` takes it; that is refused here ([`SESSION_RANGE`]).
//!
//! A grouping key that stands for the select item (a position, `ALL`, the item's alias) is replaced by the
//! call first ([`written_session_keys`]), so it merges too.
//!
//! More than one distinct window call in one node is `_LEGACY_ERROR_TEMP_1039`; a window call in a
//! `HAVING` or `ORDER BY` over an aggregate cannot find its input there
//! (`MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT`). A window call whose time column is itself
//! a window (a nested call, or a column a derived table took from an inner `window(..)`), `window_time(..)` over
//! anything else and the DataFrame form stay unsupported.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use krishiv_types::equals_ignore_case;

use krishiv_common::error::{
    CannotParseInterval, DatatypeMismatchParameterConstraintViolation,
    DatatypeMismatchValueOutOfRange, InternalError, LegacyErrorTemp1006, LegacyErrorTemp1039,
    LegacyErrorTemp1207, LegacyErrorTemp3231, MissingAggregation,
    MissingAttributesResolvedAttributeMissingFromInput, UnresolvedColumnWithSuggestion,
    WrongNumArgsWithoutSuggestion,
};
use krishiv_types::DataType;
use krishiv_types::interval_parse::parse_string;

use super::AnalysisError;
use super::bind::unsupported;
use super::exprs::SPARK_DOC_ROOT;
use crate::walk::{Node, visit_distinct};
use crate::{
    Builtin, CastMode, Cte, Expr, ExprNode, FrameBound, FrameUnits, FunctionCall, GeneratorKind,
    Grouping, Literal, LogicalPlan, NullOrdering, Plan, PlanNode, SortDirection, SortOrder, Star,
    WindowExpr, WindowFrame, WindowSpec, WindowSpecRef,
};

const WINDOW: &str = "window";
const SESSION: &str = "session_window";
/// The alias a per-row session range is written under, inside the `session_window` column: the resolver
/// marks that column, and what takes it over by name, as one that grouping must not split into rows
/// ([`super::Resolver`]'s `refuse_session_range`).
pub(super) const SESSION_RANGE: &str = "__session_range";
/// The column the inner window of `window(window(..), ..)` is read from.
const INNER: &str = "__tw_inner";
/// The added window column's name when the input has a column `window` that must stay readable.
const OUTER: &str = "__tw_outer";
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Whether `e` is an unqualified call of `name` (`window` or `session_window`).
fn call_of<'a>(e: &'a Expr, name: &str) -> Option<&'a FunctionCall> {
    match &e.node {
        ExprNode::Function(f) if f.qualifier.is_empty() && f.name.eq_ignore_ascii_case(name) => {
            Some(f)
        }
        _ => None,
    }
}

/// Whether `e` calls a function Spark analyzes as nondeterministic (rand, uuid, uniform, randstr, ..;
/// by name from the registry: the call is not bound yet).
fn calls_random(e: &Expr) -> bool {
    let registry = krishiv_functions::registry::builtins();
    visit_distinct(Node::Expr(e), |n| match n {
        Node::Expr(x)
            if matches!(&x.node, ExprNode::Function(f)
                if registry
                    .spark_function(&f.name.to_ascii_lowercase())
                    .is_some_and(|s| s.deterministic == Some(false))) =>
        {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

fn is_window_call(e: &Expr) -> bool {
    call_of(e, WINDOW).is_some() || call_of(e, SESSION).is_some()
}

/// Spark's `window_time` is registered as the scalar `__window_time` (the catalog's row is an aggregate).
const WINDOW_TIME: &str = "window_time";
const WINDOW_TIME_SCALAR: &str = "__window_time";

/// Whether anything under `root` (subqueries included) calls `window` or `session_window`.
fn has_calls(root: &Arc<LogicalPlan>) -> bool {
    visit_distinct(Node::Plan(root), |n| match n {
        Node::Expr(e) if is_window_call(e) || call_of(e, WINDOW_TIME).is_some() => {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// The expressions a walk has entered, so one shared by several parents is walked once. The pointers stay
/// valid keys because the walked tree stays alive for the whole walk.
type Seen = std::collections::HashSet<*const Expr>;

/// The window calls in `e`, outside subqueries, outermost first.
fn collect(e: &Arc<Expr>, seen: &mut Seen, out: &mut Vec<Arc<Expr>>) {
    if !seen.insert(Arc::as_ptr(e)) {
        return;
    }
    if is_window_call(e) {
        out.push(Arc::clone(e));
    }
    e.for_each_child(&mut |c| collect(c, seen, out));
}

/// The window calls in the expressions of `p`; see [`collect`].
fn window_calls(p: &LogicalPlan) -> Vec<Arc<Expr>> {
    let mut found = Vec::new();
    let mut seen = Seen::new();
    p.for_each_expr(&mut |e| collect(e, &mut seen, &mut found));
    found
}

/// The structural identity of an expression (origins excluded).
fn key(e: &Arc<Expr>, origin: crate::Origin) -> Result<crate::StructuralHash, AnalysisError> {
    let plan = LogicalPlan::new(PlanNode::OneRowRelation).project(vec![(**e).clone()]);
    Plan::try_new(plan)
        .map(|p| p.structural_hash())
        .map_err(|err| AnalysisError::new(err, origin))
}

/// How a `GROUP BY` names select items (the session's configuration).
#[derive(Clone, Copy)]
pub(super) struct Names {
    /// `spark.sql.groupByOrdinal`.
    pub(super) ordinals: bool,
    /// `spark.sql.groupByAliases`.
    pub(super) aliases: bool,
    /// `spark.sql.caseSensitive`.
    pub(super) case_sensitive: bool,
    /// Whether an input whose column names are not known yet (a table, a join, a `*`) is taken to have no
    /// column called like a select item's alias or `all`: Bind checks that against the tables it loads
    /// ([`Guard`]) and lowers the text again with this off when the input does have one.
    pub(super) optimistic: bool,
}

/// A grouping key that [`rewrite_guarded`] took for a select item, taking its input to have no column of
/// that name, which only the bound tables can tell.
pub(super) struct Guard {
    /// The aggregate's input.
    pub(super) input: Arc<LogicalPlan>,
    /// The names (an alias, or `all`) the rewrite relied on.
    pub(super) names: Vec<String>,
    /// The `WITH` definitions of the rewritten plan, for an input that reads one by name.
    pub(super) ctes: Vec<Cte>,
}

impl Names {
    pub(super) fn of(conf: &super::ResolutionConf) -> Self {
        Self {
            ordinals: conf.group_by_ordinal,
            aliases: conf.group_by_aliases,
            case_sensitive: conf.case_sensitive,
            optimistic: false,
        }
    }

    /// As `self`, taking an input of unknown columns to have none called like a select item.
    pub(super) fn optimistic(self) -> Self {
        Self {
            optimistic: true,
            ..self
        }
    }
}

/// Rewrites the lowered plan `root` (see the module documentation); a plan with no window call is returned
/// as it is.
pub(super) fn rewrite(
    root: Arc<LogicalPlan>,
    names: Names,
) -> Result<Arc<LogicalPlan>, AnalysisError> {
    rewrite_guarded(root, names).map(|(root, _)| root)
}

/// [`rewrite`], with the keys it took for select items on the word of an input whose columns are not known.
pub(super) fn rewrite_guarded(
    root: Arc<LogicalPlan>,
    names: Names,
) -> Result<(Arc<LogicalPlan>, Vec<Guard>), AnalysisError> {
    if !has_calls(&root) {
        return Ok((root, Vec::new()));
    }
    let (rewritten, mut guards) = rewrite_plan(Arc::clone(&root), names)?;
    if !guards.is_empty() {
        let ctes = definitions(&root);
        for g in &mut guards {
            g.ctes.clone_from(&ctes);
        }
    }
    Ok((rewritten, guards))
}

/// Every `WITH` definition under `root`, whatever its scope.
fn definitions(root: &Arc<LogicalPlan>) -> Vec<Cte> {
    let mut found = Vec::new();
    let _ = visit_distinct(Node::Plan(root), |n| {
        if let Node::Plan(p) = n
            && let PlanNode::WithCte { ctes, .. } = &p.node
        {
            found.extend(ctes.iter().cloned());
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

fn rewrite_plan(
    root: Arc<LogicalPlan>,
    names: Names,
) -> Result<(Arc<LogicalPlan>, Vec<Guard>), AnalysisError> {
    // Checked before the rewrite: it replaces the nested window call the check looks for.
    let mut refused = Ok(());
    let _ = visit_distinct(Node::Plan(&root), |n| {
        if let Node::Plan(p) = n
            && let Err(e) = refuse_inner_window_above_nested(p)
        {
            refused = Err(e);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    refused?;
    let mut guards = Vec::new();
    let root = root.transform_up(&mut |p| {
        let p = p.map_expressions(|e| rewrite_subqueries(e, names))?;
        let p = rename_window_time(p)?;
        node(written_session_keys(p, names, &mut guards)?)
    })?;
    Ok((root, guards))
}

/// `e` without its alias.
fn unaliased(e: &Arc<Expr>) -> &Arc<Expr> {
    match &e.node {
        ExprNode::Alias { expr, .. } => expr,
        _ => e,
    }
}

/// Whether two grouping keys are the same expression, written where it may (the two `c` of
/// `GROUP BY c, w GROUPING SETS ((c, w))` have different origins).
fn same_key(a: &Arc<Expr>, b: &Arc<Expr>) -> bool {
    let (a, b) = (unaliased(a), unaliased(b));
    a == b || super::subquery::without_origins(a) == super::subquery::without_origins(b)
}

/// Whether `e` calls a built-in aggregate function.
fn calls_aggregate(e: &Arc<Expr>) -> bool {
    visit_distinct(Node::Expr(e), |n| match n {
        Node::Expr(e)
            if matches!(&e.node, ExprNode::Function(f)
                if super::BuiltinFunctions::is_aggregate(&f.name)) =>
        {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// Whether `e` calls `session_window` as itself, under an alias or not.
fn is_session_item(e: &Arc<Expr>) -> bool {
    call_of(unaliased(e), SESSION).is_some()
}

/// Whether the arguments of `call` name the column `name`.
fn reads_column(call: &Arc<Expr>, name: &str, case_sensitive: bool) -> bool {
    visit_distinct(Node::Expr(call), |n| match n {
        Node::Expr(e)
            if matches!(&e.node, ExprNode::Column(c)
                if c.name.last().is_some_and(|n| same_name(n, name, case_sensitive))) =>
        {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

fn same_name(a: &str, b: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        a == b
    } else {
        equals_ignore_case(a, b)
    }
}

/// An aggregate that groups by its `session_window` select item through a position, `ALL` or the item's alias,
/// with the grouping keys written out as the items they name: Spark resolves those before it merges the
/// sessions. Any other node, and an aggregate whose keys do not come to the call, is returned as it is.
fn written_session_keys(
    p: Arc<LogicalPlan>,
    names: Names,
    guards: &mut Vec<Guard>,
) -> Result<Arc<LogicalPlan>, AnalysisError> {
    let PlanNode::Aggregate {
        input,
        grouping,
        aggregates,
    } = &p.node
    else {
        return Ok(p);
    };
    // A `*` hides how many columns come before a position.
    if !aggregates.iter().any(is_session_item)
        || aggregates
            .iter()
            .any(|e| matches!(e.node, ExprNode::Star(_)))
    {
        return Ok(p);
    }
    let keys = match grouping {
        Grouping::GroupBy(keys) | Grouping::Rollup(keys) | Grouping::Cube(keys) => keys,
        Grouping::GroupingSets { exprs, .. } => exprs,
    };
    // The input's column names, when they are known (a table, a view, a join or a `*` hides them: the
    // resolver then decides what a written name is, as an input column comes before an alias).
    let input_names = known_names(input);
    let relied_on = std::cell::RefCell::new(Vec::<String>::new());
    let not_in_input = |name: &str| match &input_names {
        Some(ns) => !ns.iter().any(|n| same_name(n, name, names.case_sensitive)),
        None if names.optimistic => {
            relied_on.borrow_mut().push(name.to_owned());
            true
        }
        None => false,
    };
    let alias_of = |item: &Arc<Expr>, name: &str| {
        matches!(&item.node, ExprNode::Alias { name: n, .. }
            if same_name(n, name, names.case_sensitive))
    };
    // `GROUP BY ALL` in SQL, unless a column or an alias is called `all`.
    let all = matches!(grouping, Grouping::GroupBy(_))
        && p.origin.sql.is_some()
        && super::ops::is_bare_all(keys)
        && not_in_input("all")
        && !(names.aliases && aggregates.iter().any(|a| alias_of(a, "all")));
    // The expression a written key stands for: a select item's, or its own.
    let random_alias = std::cell::Cell::new(false);
    let item_of = |k: &Arc<Expr>| -> Arc<Expr> {
        let item = match &k.node {
            ExprNode::Literal(Literal::Integer(n)) if names.ordinals => usize::try_from(*n)
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|at| aggregates.get(at))
                .filter(|a| !calls_aggregate(a)),
            // An input column of the name comes first. Any item's alias is written out, not only the
            // session's: the keys beside it also partition the sessions, below the select list. A name
            // two items share is left for the resolver.
            ExprNode::Column(c) if names.aliases && c.name.len() == 1 => {
                let name = &c.name[0];
                let mut named = aggregates.iter().filter(|a| alias_of(a, name));
                named.next().filter(|a| {
                    named.next().is_none()
                        && !calls_aggregate(a)
                        && not_in_input(name)
                        && !reads_column(unaliased(a), name, names.case_sensitive)
                        // Each stage would bind its own `rand()` seed: the key cannot be expanded.
                        && !(calls_random(a) && {
                            random_alias.set(true);
                            true
                        })
                })
            }
            _ => None,
        };
        Arc::clone(item.map_or_else(|| unaliased(k), unaliased))
    };
    let written: Vec<Arc<Expr>> = if all {
        aggregates
            .iter()
            .filter(|a| !calls_aggregate(a))
            .map(|a| Arc::clone(unaliased(a)))
            .collect()
    } else {
        keys.iter().map(item_of).collect()
    };
    if !written.iter().any(|k| call_of(k, SESSION).is_some()) {
        return Ok(p);
    }
    if random_alias.get() {
        // Spark answers it; the session stage and the select list would each draw their own values.
        return Err(unsupported(
            "a session window grouped beside an alias that calls a nondeterministic function",
            p.origin,
        ));
    }
    let relied_on = relied_on.take();
    if !relied_on.is_empty() {
        guards.push(Guard {
            input: Arc::clone(input),
            names: relied_on,
            ctes: Vec::new(),
        });
    }
    let grouping = match grouping {
        Grouping::Rollup(_) => Grouping::Rollup(written),
        Grouping::Cube(_) => Grouping::Cube(written),
        Grouping::GroupingSets { sets, .. } => Grouping::GroupingSets {
            exprs: written,
            sets: sets
                .iter()
                .map(|set| set.iter().map(item_of).collect())
                .collect(),
        },
        Grouping::GroupBy(_) => {
            // The call named twice is one key.
            let mut once: Vec<Arc<Expr>> = Vec::with_capacity(written.len());
            for k in written {
                if call_of(&k, SESSION).is_none() || !once.contains(&k) {
                    once.push(k);
                }
            }
            Grouping::GroupBy(once)
        }
    };
    Ok(Arc::new(
        LogicalPlan::new(PlanNode::Aggregate {
            input: Arc::clone(input),
            grouping,
            aggregates: aggregates.clone(),
        })
        .with_origin(p.origin),
    ))
}

/// `p` with its `window_time(w)` calls renamed to the scalar, a select item that is one named as Spark
/// names it (`window_time(window)`).
fn rename_window_time(p: Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, AnalysisError> {
    let mut any = false;
    let mut seen = Seen::new();
    p.for_each_expr(&mut |e| any = any || has_window_time(e, &mut seen));
    if !any {
        return Ok(p);
    }
    // Only the select items take a name: a grouping expression with one would no longer be the item's.
    let items: Vec<Option<String>> = match &p.node {
        PlanNode::Project { exprs, .. } => exprs.iter().map(window_time_name).collect(),
        PlanNode::Aggregate { aggregates, .. } => aggregates.iter().map(window_time_name).collect(),
        _ => Vec::new(),
    };
    let renamed = p.map_expressions(|e| {
        e.transform_up(&mut |x| match &x.node {
            ExprNode::Function(f)
                if f.qualifier.is_empty() && f.name.eq_ignore_ascii_case(WINDOW_TIME) =>
            {
                let mut f = f.clone();
                WINDOW_TIME_SCALAR.clone_into(&mut f.name);
                Ok::<_, AnalysisError>(Arc::new(
                    Expr::new(ExprNode::Function(f)).with_origin(x.origin),
                ))
            }
            _ => Ok(x),
        })
    })?;
    if items.iter().all(Option::is_none) {
        return Ok(renamed);
    }
    let name = |exprs: &[Arc<Expr>]| -> Vec<Arc<Expr>> {
        exprs
            .iter()
            .zip(&items)
            .map(|(e, n)| match n {
                Some(n) => alias(Expr::clone(e), n, e.origin),
                None => Arc::clone(e),
            })
            .collect()
    };
    let node = match &renamed.node {
        PlanNode::Project { input, exprs } => PlanNode::Project {
            input: Arc::clone(input),
            exprs: name(exprs),
        },
        PlanNode::Aggregate {
            input,
            grouping,
            aggregates,
        } => PlanNode::Aggregate {
            input: Arc::clone(input),
            grouping: grouping.clone(),
            aggregates: name(aggregates),
        },
        _ => return Ok(renamed),
    };
    Ok(Arc::new(LogicalPlan::new(node).with_origin(renamed.origin)))
}

/// The name Spark gives a select item that is `window_time(column)`.
fn window_time_name(e: &Arc<Expr>) -> Option<String> {
    match &call_of(e, WINDOW_TIME)?.args.first()?.node {
        ExprNode::Column(c) => Some(format!("{WINDOW_TIME}({})", c.name.join("."))),
        _ => None,
    }
}

fn has_window_time(e: &Arc<Expr>, seen: &mut Seen) -> bool {
    if !seen.insert(Arc::as_ptr(e)) {
        return false;
    }
    call_of(e, WINDOW_TIME).is_some() || {
        let mut any = false;
        e.for_each_child(&mut |c| any = any || has_window_time(c, seen));
        any
    }
}

/// `e` with the plans of its subqueries rewritten.
fn rewrite_subqueries(e: Arc<Expr>, names: Names) -> Result<Arc<Expr>, AnalysisError> {
    e.transform_up(&mut |x| match &x.node {
        ExprNode::Subquery { kind, plan } if has_calls(plan) => {
            // A subquery's guesses would go unchecked: its keys are only taken as select items when known.
            let plan = rewrite_plan(
                Arc::clone(plan),
                Names {
                    optimistic: false,
                    ..names
                },
            )?
            .0;
            Ok(Arc::new(
                Expr::new(ExprNode::Subquery {
                    kind: kind.clone(),
                    plan,
                })
                .with_origin(x.origin),
            ))
        }
        _ => Ok(x),
    })
}

fn col(name: &str, origin: crate::Origin) -> Arc<Expr> {
    Arc::new(Expr::column([name]).with_origin(origin))
}

fn lit_long(v: i64) -> Expr {
    Expr::literal(Literal::Long(v))
}

fn alias(e: Expr, name: &str, origin: crate::Origin) -> Arc<Expr> {
    Arc::new(
        Expr::new(ExprNode::Alias {
            expr: Arc::new(e),
            name: name.to_owned(),
        })
        .with_origin(origin),
    )
}

fn star(origin: crate::Origin) -> Arc<Expr> {
    Arc::new(
        Expr::new(ExprNode::Star(Star {
            qualifier: Vec::new(),
            except: Vec::new(),
            replace: Vec::new(),
            position: None,
            regex: None,
            plan_id: None,
        }))
        .with_origin(origin),
    )
}

fn project(
    input: Arc<LogicalPlan>,
    exprs: Vec<Arc<Expr>>,
    origin: crate::Origin,
) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan::new(PlanNode::Project { input, exprs }).with_origin(origin))
}

/// Whether `p` is the `QUALIFY` filter lowering builds: the wrapped predicate over the select list's
/// projection.
fn qualify_over_project(p: &LogicalPlan) -> Option<(&Arc<LogicalPlan>, &Arc<Expr>)> {
    match &p.node {
        PlanNode::Filter { input, predicate }
            if call_of(predicate, "qualify").is_some()
                && matches!(input.node, PlanNode::Project { .. }) =>
        {
            Some((input, predicate))
        }
        _ => None,
    }
}

/// Whether `e` calls `window_time` (renamed) outside any aggregate function (outside subqueries): inside
/// `max(window_time(window))` the call reads the group's window, so it is no error.
fn calls_window_time(e: &Arc<Expr>, seen: &mut Seen) -> bool {
    if !seen.insert(Arc::as_ptr(e)) {
        return false;
    }
    if let ExprNode::Function(f) = &e.node
        && f.qualifier.is_empty()
        && super::BuiltinFunctions::is_aggregate(&f.name)
    {
        return false;
    }
    call_of(e, WINDOW_TIME_SCALAR).is_some_and(|f| f.args.len() == 1) || {
        let mut any = false;
        e.for_each_child(&mut |c| any = any || calls_window_time(c, seen));
        any
    }
}

/// The inner window's column as a reference names it: the bare `window`, or one of its fields
/// (`window.start`, `window.end`). A table qualifier called `window` (`window.ts`) is not the column, and with a
/// relation aliased `window` in scope the two-part forms are that relation's columns.
fn inner_window_ref(parts: &[String], alias_window: bool) -> Option<&[String]> {
    let is_window = |p: &String| p.eq_ignore_ascii_case(WINDOW);
    match parts {
        [w] if is_window(w) => Some(parts),
        [w, field]
            if !alias_window
                && is_window(w)
                && (field.eq_ignore_ascii_case("start") || field.eq_ignore_ascii_case("end")) =>
        {
            Some(parts)
        }
        _ => None,
    }
}

/// Whether `e` is a lambda with a variable called `window`: in its body `window` is that variable, not the
/// column.
fn shadows_window(e: &Expr) -> bool {
    matches!(&e.node, ExprNode::Lambda { params, .. }
        if params.iter().any(|p| equals_ignore_case(&p.name, WINDOW)))
}

/// Whether `e` names the inner window's `window` column outside any aggregate call: an aggregate's
/// arguments are covered (`count(window)`, `any_value(window)`), as in `calls_window_time`. The function of an
/// `OVER` clause is not a group aggregate, so `count(window) OVER ()` reads `window` bare (Spark 4.3.0).
/// `seen` holds the expressions already scanned without a match, so a shared one is walked once.
fn bare_window(e: &Arc<Expr>, alias_window: bool, seen: &mut Seen) -> bool {
    if shadows_window(e) {
        return false;
    }
    if let ExprNode::Function(f) = &e.node
        && f.qualifier.is_empty()
        && super::BuiltinFunctions::is_aggregate(&f.name)
    {
        return false;
    }
    if matches!(&e.node, ExprNode::Column(c) if inner_window_ref(&c.name, alias_window).is_some()) {
        return true;
    }
    // The pointer is the key: `e` stays alive for the whole scan, so no address is reused.
    if !seen.insert(Arc::as_ptr(e)) {
        return false;
    }
    let mut any = false;
    if let ExprNode::Window(w) = &e.node {
        w.function
            .for_each_child(&mut |c| any = any || bare_window(c, alias_window, seen));
    }
    e.for_each_child(&mut |c| any = any || bare_window(c, alias_window, seen));
    any
}

/// In a grouped `window(window(ts, ..), ..)`, a `window` (or `window.start` / `window.end`) inside an aggregate's
/// arguments is the inner window (Spark's inner expansion), not the outer window column that grouping adds:
/// `any_value(window)` is the inner struct and `max(window.start)` its latest start. The reference is read from
/// `__tw_inner`; the aggregate keeps the name Spark gives it (`any_value(window)`).
fn inner_window_in_aggregates(
    e: &Arc<Expr>,
    alias_window: bool,
) -> Result<Arc<Expr>, AnalysisError> {
    let rewritten = Arc::clone(e).transform_up(&mut |x| {
        let is_aggregate = matches!(&x.node, ExprNode::Function(f)
            if f.qualifier.is_empty() && super::BuiltinFunctions::is_aggregate(&f.name));
        if !is_aggregate {
            return Ok(x);
        }
        read_inner_window(x, alias_window, &mut Rewritten::new())
    })?;
    if matches!(&e.node, ExprNode::Alias { .. }) || *rewritten == **e {
        return Ok(rewritten);
    }
    Ok(alias(
        (*rewritten).clone(),
        &crate::display::identity_string(e),
        e.origin,
    ))
}

/// Each expression a rewrite has been through, with its result. The entry holds the source too, so its
/// address is not reused while it is a key.
type Rewritten = std::collections::HashMap<*const Expr, (Arc<Expr>, Arc<Expr>)>;

/// `e` with its references to the inner window's column read from [`INNER`], except under a lambda that
/// shadows `window`. A shared expression is rewritten once.
fn read_inner_window(
    e: Arc<Expr>,
    alias_window: bool,
    done: &mut Rewritten,
) -> Result<Arc<Expr>, AnalysisError> {
    if shadows_window(&e) {
        return Ok(e);
    }
    if let ExprNode::Column(c) = &e.node
        && inner_window_ref(&c.name, alias_window).is_some()
    {
        let mut parts = c.name.clone();
        INNER.clone_into(&mut parts[0]);
        return Ok(Arc::new(Expr::column(parts).with_origin(e.origin)));
    }
    if let Some((_, out)) = done.get(&Arc::as_ptr(&e)) {
        return Ok(Arc::clone(out));
    }
    let out = Arc::clone(&e).map_children(|c| read_inner_window(c, alias_window, done))?;
    done.insert(Arc::as_ptr(&e), (e, Arc::clone(&out)));
    Ok(out)
}

/// The distinct window calls of `found` that are not the time column of another: the operator's windows.
fn outermost(
    found: &[Arc<Expr>],
    origin: crate::Origin,
) -> Result<(Vec<Arc<Expr>>, Vec<crate::StructuralHash>), AnalysisError> {
    let mut inner = Vec::new();
    for c in found {
        if let Some(f) = call_of(c, WINDOW)
            && let Some(a) = f.args.first()
            && call_of(a, WINDOW).is_some()
        {
            inner.push(key(a, origin)?);
        }
    }
    let mut keys = Vec::new();
    let mut calls = Vec::new();
    for c in found {
        let k = key(c, origin)?;
        if !keys.contains(&k) && !inner.contains(&k) {
            keys.push(k);
            calls.push(Arc::clone(c));
        }
    }
    Ok((calls, keys))
}

/// Whether `agg` is an aggregate that groups by `window(window(ts, ..), ..)`.
fn is_nested_grouped_window(agg: &LogicalPlan) -> bool {
    if !matches!(agg.node, PlanNode::Aggregate { .. }) {
        return false;
    }
    window_calls(agg).iter().any(|c| {
        call_of(c, WINDOW)
            .and_then(|f| f.args.first())
            .is_some_and(|a| call_of(a, WINDOW).is_some())
    })
}

/// In a `HAVING` or `ORDER BY` over an aggregate grouped by a nested window, `window`, `window.start` and
/// `window.end` inside an aggregate do not resolve (Spark 4.3: `UNRESOLVED_COLUMN.WITH_SUGGESTION`, where the
/// select list reads the inner window). The proposal is the aggregate's output names, closest first. An aggregate
/// whose own list reads the window outside an aggregate is left to the `MISSING_AGGREGATION` check, which Spark
/// raises first.
///
/// The plan shapes the analyzer produces over the aggregate are `Filter` (HAVING), `Sort` and `Sort -> Filter`
/// (ORDER BY with HAVING); a `Project` between them is not produced.
fn refuse_inner_window_above_nested(p: &LogicalPlan) -> Result<(), AnalysisError> {
    fn through_filter(input: &Arc<LogicalPlan>) -> &LogicalPlan {
        match &input.node {
            PlanNode::Filter { input, .. } => input,
            _ => input,
        }
    }
    let below: &LogicalPlan = match &p.node {
        PlanNode::Filter { input, .. } => input,
        PlanNode::Sort { input, .. } => through_filter(input),
        _ => return Ok(()),
    };
    let PlanNode::Aggregate {
        input, aggregates, ..
    } = &below.node
    else {
        return Ok(());
    };
    if !is_nested_grouped_window(below) {
        return Ok(());
    }
    let alias_window = matches!(&input.node, PlanNode::SubqueryAlias { alias, .. }
        if alias.eq_ignore_ascii_case(WINDOW));
    let mut seen = std::collections::HashSet::new();
    if aggregates
        .iter()
        .any(|e| bare_window(e, alias_window, &mut seen))
    {
        return Ok(());
    }
    let mut hit: Option<(Vec<String>, crate::Origin)> = None;
    p.for_each_expr(&mut |e| {
        visit_aggregate_args(e, &mut |c, o| {
            if hit.is_none() && inner_window_ref(c, alias_window).is_some() {
                hit = Some((c.to_vec(), o));
            }
        });
    });
    let Some((name, origin)) = hit else {
        return Ok(());
    };
    let outputs = aggregates
        .iter()
        .map(|e| match &e.node {
            ExprNode::Alias { name, .. } => vec![name.clone()],
            ExprNode::Column(c) => vec![c.name.last().cloned().unwrap_or_default()],
            _ => vec![super::exprs::pretty(&count_star_as_one(e), None)],
        })
        .collect();
    let proposal = super::suggest::closest(&name.join("."), outputs)
        .iter()
        .map(|n| super::catalog::quoted(n))
        .collect::<Vec<_>>()
        .join(", ");
    Err(AnalysisError::new(
        UnresolvedColumnWithSuggestion {
            object_name: super::catalog::quoted(&name),
            proposal,
        },
        origin,
    ))
}

/// `e` with a plain `count(*)` as `count(1)`, which is how Spark names it (the star is still unresolved here).
fn count_star_as_one(e: &Arc<Expr>) -> Arc<Expr> {
    match &e.node {
        ExprNode::Function(f)
            if !f.distinct
                && call_of(e, "count").is_some()
                && matches!(&f.args[..], [a] if matches!(&a.node, ExprNode::Star(s) if s.qualifier.is_empty())) =>
        {
            let mut f = f.clone();
            f.args = vec![Arc::new(Expr::literal(Literal::Integer(1)))];
            Arc::new(Expr {
                node: ExprNode::Function(f),
                ..(**e).clone()
            })
        }
        _ => Arc::clone(e),
    }
}

/// Calls `f` with every column reference inside an aggregate call of `e`.
fn visit_aggregate_args(e: &Arc<Expr>, f: &mut dyn FnMut(&[String], crate::Origin)) {
    let mut seen = std::collections::HashSet::new();
    fn go(
        e: &Arc<Expr>,
        in_agg: bool,
        seen: &mut std::collections::HashSet<(*const Expr, bool)>,
        f: &mut dyn FnMut(&[String], crate::Origin),
    ) {
        if shadows_window(e) || !seen.insert((Arc::as_ptr(e), in_agg)) {
            return;
        }
        let agg = in_agg
            || matches!(&e.node, ExprNode::Function(c)
                if c.qualifier.is_empty() && super::BuiltinFunctions::is_aggregate(&c.name));
        if agg && let ExprNode::Column(c) = &e.node {
            f(&c.name, e.origin);
        }
        e.for_each_child(&mut |c| go(c, agg, seen, f));
    }
    go(e, false, &mut seen, f);
}

/// `p` with its window calls read from a new input (see the module documentation).
fn node(p: Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, AnalysisError> {
    if !matches!(
        p.node,
        PlanNode::Project { .. }
            | PlanNode::Filter { .. }
            | PlanNode::Aggregate { .. }
            | PlanNode::Sort { .. }
            | PlanNode::Pivot { .. }
    ) {
        return Ok(p);
    }
    let found = window_calls(&p);
    if found.is_empty() {
        return Ok(p);
    }
    let origin = p.origin;
    // A window call as a pivot's aggregate is no aggregate.
    if matches!(p.node, PlanNode::Pivot { .. }) {
        let name = call_of(&found[0], WINDOW).map_or(SESSION, |_| WINDOW);
        return Err(AnalysisError::new(
            LegacyErrorTemp1006 {
                sql: name.to_owned(),
            },
            origin,
        ));
    }
    let (calls, keys) = outermost(&found, origin)?;
    if calls.len() > 1 {
        return Err(AnalysisError::new(LegacyErrorTemp1039 {}, origin));
    }
    let call = Arc::clone(&calls[0]);
    let wkey = keys[0];
    let Some(f) = call_of(&call, WINDOW).or_else(|| call_of(&call, SESSION)) else {
        return Ok(p);
    };
    if f.distinct || f.filter.is_some() || !f.within_group.is_empty() || !f.arg_names.is_empty() {
        return Err(unsupported("a modified window call", origin));
    }
    // `window_time(window)` of a grouped window is not a grouping key or an aggregate.
    let mut grouped_window_time = false;
    if let PlanNode::Aggregate { aggregates, .. } = &p.node {
        let mut seen = Seen::new();
        grouped_window_time = aggregates.iter().any(|a| calls_window_time(a, &mut seen));
    }
    if grouped_window_time {
        return Err(AnalysisError::new(
            MissingAggregation {
                expression: "\"window_time(window)\"".to_owned(),
                expression_any_value: "\"any_value(window_time(window))\"".to_owned(),
            },
            origin,
        ));
    }
    // A window call in a `HAVING` or `ORDER BY` over an aggregate: the rewrite adds the window below the
    // operator, where the aggregate's input is not visible.
    let over_aggregate = |input: &Arc<LogicalPlan>| match &input.node {
        PlanNode::Aggregate { .. } => true,
        PlanNode::Filter { input, .. } => matches!(input.node, PlanNode::Aggregate { .. }),
        _ => false,
    };
    let reads_aggregate = match &p.node {
        PlanNode::Filter { input, .. } => matches!(input.node, PlanNode::Aggregate { .. }),
        PlanNode::Sort { input, .. } => over_aggregate(input),
        _ => false,
    };
    if reads_aggregate {
        let time = f.args.first().map_or_else(String::new, |a| match &a.node {
            ExprNode::Column(c) => c.name.join("."),
            _ => String::new(),
        });
        return Err(AnalysisError::new(
            MissingAttributesResolvedAttributeMissingFromInput {
                missing_attributes: format!("\"{time}\""),
                input: String::new(),
                operator: "Project".to_owned(),
            },
            origin,
        ));
    }
    let is_time = call_of(&call, WINDOW).is_some();
    // The relation the window is added to: the `QUALIFY` filter's window goes below the select list's
    // projection (Spark adds it below the filter, and the projection's outputs follow it).
    let qualify = qualify_over_project(&p).map(|(project, _)| Arc::clone(project));
    let base = match &qualify {
        Some(project) => only_input(project),
        None => only_input(&p),
    }
    .ok_or_else(|| unsupported("a window over several inputs", origin))?;
    // Spark tells the two `window` columns apart by attribute id; names are all there is here.
    let clash = is_time
        && qualify.is_none()
        && forwarded_window(base, f).is_some()
        && output_names(base)
            .iter()
            .any(|n| n.eq_ignore_ascii_case(WINDOW));
    let name = match (is_time, clash) {
        (true, true) => OUTER,
        (true, false) => WINDOW,
        (false, _) => SESSION,
    };
    let replace = |e: Arc<Expr>| -> Result<Arc<Expr>, AnalysisError> {
        e.transform_up(&mut |x| {
            if is_window_call(&x) && key(&x, origin)? == wkey {
                Ok(col(name, x.origin))
            } else {
                Ok(x)
            }
        })
    };
    let (input, inner_added) = if is_time {
        time_window_input(base, f, name, origin)?
    } else {
        (session_input(&p, base, f, wkey, origin)?, false)
    };
    // The columns the rewrite adds, which a bare `*` does not stand for.
    let added: &[&str] = if inner_added { &[name, INNER] } else { &[name] };
    // `window(window(ts, ..), ..)` grouped: a bare `window` in the select list names the inner window's
    // column (Spark's inner expansion), which the outer grouping does not cover. Inside an aggregate it reads the
    // inner window.
    let alias_window = matches!(&base.node, PlanNode::SubqueryAlias { alias, .. }
        if alias.eq_ignore_ascii_case(WINDOW));
    let mut p = if clash {
        name_selected_window(&p, wkey, origin)?
    } else {
        p
    };
    if let PlanNode::Aggregate { aggregates, .. } = &p.node
        && call_of(&call, WINDOW)
            .is_some_and(|w| w.args.first().is_some_and(|a| call_of(a, WINDOW).is_some()))
    {
        let mut seen = std::collections::HashSet::new();
        if aggregates
            .iter()
            .any(|a| bare_window(a, alias_window, &mut seen))
        {
            return Err(AnalysisError::new(
                MissingAggregation {
                    expression: "\"window\"".to_owned(),
                    expression_any_value: "\"any_value(window)\"".to_owned(),
                },
                origin,
            ));
        }
        if let PlanNode::Aggregate {
            input: agg_input,
            grouping,
            aggregates,
        } = &p.node
        {
            let rewritten = aggregates
                .iter()
                .map(|a| inner_window_in_aggregates(a, alias_window))
                .collect::<Result<Vec<_>, _>>()?;
            if rewritten
                .iter()
                .zip(aggregates)
                .any(|(r, a)| !Arc::ptr_eq(r, a))
            {
                p = Arc::new(
                    LogicalPlan::new(PlanNode::Aggregate {
                        input: Arc::clone(agg_input),
                        grouping: grouping.clone(),
                        aggregates: rewritten,
                    })
                    .with_origin(p.origin),
                );
            }
        }
    }
    let Some(project) = qualify else {
        let with_input = p.map_children(|_| Ok::<_, AnalysisError>(Arc::clone(&input)))?;
        let with_input = except_added_columns(with_input, added);
        return with_input.map_expressions(replace);
    };
    let PlanNode::Project { exprs, .. } = &project.node else {
        return Ok(p);
    };
    let mut selected = vec![col(name, origin)];
    selected.extend(exprs.iter().map(|e| except_star(e, added)));
    let widened = Arc::new(
        LogicalPlan::new(PlanNode::Project {
            input,
            exprs: selected,
        })
        .with_origin(project.origin),
    );
    let with_input = p.map_children(|_| Ok::<_, AnalysisError>(Arc::clone(&widened)))?;
    with_input.map_expressions(replace)
}

/// A select list's bare `*` stands for the input's columns as the query wrote them: Spark expands it before
/// it adds the window column, so `SELECT *, window(ts, ..)` has `window` once. A table that has a column of
/// the same name makes the reference ambiguous.
fn except_added_columns(p: Arc<LogicalPlan>, added: &[&str]) -> Arc<LogicalPlan> {
    let PlanNode::Project { input, exprs } = &p.node else {
        return p;
    };
    let exprs = exprs.iter().map(|e| except_star(e, added)).collect();
    Arc::new(
        LogicalPlan::new(PlanNode::Project {
            input: Arc::clone(input),
            exprs,
        })
        .with_origin(p.origin),
    )
}

/// `e`, a bare `*`, without the columns the rewrite added; any other expression as it is.
fn except_star(e: &Arc<Expr>, added: &[&str]) -> Arc<Expr> {
    match &e.node {
        ExprNode::Star(s)
            if s.qualifier.is_empty() && s.regex.is_none() && s.position.is_none() =>
        {
            let mut s = s.clone();
            s.except
                .extend(added.iter().map(|name| vec![(*name).to_owned()]));
            Arc::new(Expr::new(ExprNode::Star(s)).with_origin(e.origin))
        }
        _ => Arc::clone(e),
    }
}

/// The only input of `p`.
fn only_input(p: &LogicalPlan) -> Option<&Arc<LogicalPlan>> {
    let mut kids = Vec::new();
    p.for_each_child(&mut |c| kids.push(c));
    match kids.as_slice() {
        [one] => Some(one),
        _ => None,
    }
}

/// The text of an argument for an error's `sqlExpr`.
fn shown(f: &FunctionCall) -> String {
    format!("\"{}(..)\"", f.name)
}

/// One duration argument as microseconds (`TimeWindow.parseExpression`).
fn duration(e: &Expr, origin: crate::Origin) -> Result<i64, AnalysisError> {
    match &e.node {
        ExprNode::Literal(Literal::String(s)) => {
            let (cal, _) = parse_string(s).map_err(|_| {
                AnalysisError::new(
                    CannotParseInterval {
                        interval_string: format!("'{s}'"),
                    },
                    origin,
                )
            })?;
            if cal.months != 0 {
                return Err(AnalysisError::new(
                    LegacyErrorTemp3231 {
                        interval: s.clone(),
                    },
                    origin,
                ));
            }
            i64::from(cal.days)
                .checked_mul(MICROS_PER_DAY)
                .and_then(|d| d.checked_add(cal.micros))
                .ok_or_else(|| {
                    AnalysisError::new(
                        InternalError {
                            message: "arithmetic overflow".to_owned(),
                        },
                        origin,
                    )
                })
        }
        ExprNode::Literal(Literal::Integer(i)) => Ok(i64::from(*i)),
        ExprNode::Literal(Literal::Long(l)) => Ok(*l),
        _ => Err(AnalysisError::new(LegacyErrorTemp1207 {}, origin)),
    }
}

/// `LATERAL VIEW explode(__time_windows(ts, window, slide, start)) t AS window` over `base`, for the
/// window call `f`. The flag says whether the input also holds the column [`INNER`].
fn time_window_input(
    base: &Arc<LogicalPlan>,
    f: &FunctionCall,
    output: &str,
    origin: crate::Origin,
) -> Result<(Arc<LogicalPlan>, bool), AnalysisError> {
    if !(2..=4).contains(&f.args.len()) {
        return Err(AnalysisError::new(
            WrongNumArgsWithoutSuggestion {
                function_name: "`window`".to_owned(),
                expected_num: "[2, 3, 4]".to_owned(),
                actual_num: f.args.len().to_string(),
                docroot: SPARK_DOC_ROOT.to_owned(),
            },
            origin,
        ));
    }
    // `window(window(ts, ..), ..)`: the outer window reads the inner one's `window_time`.
    if let Some(inner) = call_of(&f.args[0], WINDOW) {
        // An inner `window()` with no arguments gets the arity error of `single_window`.
        let inner_time = match inner.args.first() {
            Some(t) => (**t).clone(),
            None => {
                return Err(AnalysisError::new(
                    WrongNumArgsWithoutSuggestion {
                        function_name: "`window`".to_owned(),
                        expected_num: "[2, 3, 4]".to_owned(),
                        actual_num: "0".to_owned(),
                        docroot: SPARK_DOC_ROOT.to_owned(),
                    },
                    origin,
                ));
            }
        };
        let inner_input = single_window(base, inner, INNER, inner_time, origin)?;
        let time = Expr::function(WINDOW_TIME_SCALAR, vec![Expr::column([INNER])]);
        return Ok((single_window(&inner_input, f, output, time, origin)?, true));
    }
    // `window(w, ..)` where `w` is a column a derived table took from an inner `window(..)`: Spark reads the
    // window's `window_time`, as for the nested call above.
    if let Some(name) = forwarded_window(base, f) {
        // The column is read under the name the `window_time` check accepts for a window column.
        let renamed = project(
            Arc::clone(base),
            vec![star(origin), alias(Expr::column([name]), INNER, origin)],
            origin,
        );
        let time = Expr::function(WINDOW_TIME_SCALAR, vec![Expr::column([INNER])]);
        return Ok((single_window(&renamed, f, output, time, origin)?, true));
    }
    let input = single_window(base, f, output, (*f.args[0]).clone(), origin)?;
    Ok((input, false))
}

/// The column the window call `f` reads, when it is a derived table's window column.
fn forwarded_window<'a>(base: &Arc<LogicalPlan>, f: &'a FunctionCall) -> Option<&'a str> {
    let ExprNode::Column(c) = &f.args.first()?.node else {
        return None;
    };
    derived_column_name(base, &c.name).filter(|name| is_window_column(base, name))
}

/// `p` with each select item that is the window call itself named `window`, as Spark names it.
fn name_selected_window(
    p: &Arc<LogicalPlan>,
    wkey: crate::StructuralHash,
    origin: crate::Origin,
) -> Result<Arc<LogicalPlan>, AnalysisError> {
    let named = |exprs: &[Arc<Expr>]| -> Result<Vec<Arc<Expr>>, AnalysisError> {
        exprs
            .iter()
            .map(|e| {
                Ok(if is_window_call(e) && key(e, origin)? == wkey {
                    alias((**e).clone(), WINDOW, e.origin)
                } else {
                    Arc::clone(e)
                })
            })
            .collect()
    };
    let node = match &p.node {
        PlanNode::Project { input, exprs } => PlanNode::Project {
            input: Arc::clone(input),
            exprs: named(exprs)?,
        },
        PlanNode::Aggregate {
            input,
            grouping,
            aggregates,
        } => PlanNode::Aggregate {
            input: Arc::clone(input),
            grouping: grouping.clone(),
            aggregates: named(aggregates)?,
        },
        _ => return Ok(Arc::clone(p)),
    };
    Ok(Arc::new(LogicalPlan::new(node).with_origin(p.origin)))
}

/// The input of a node whose output has its input's columns, with the same names, in the same places.
fn kept_columns_input(node: &PlanNode) -> Option<&Arc<LogicalPlan>> {
    match node {
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Offset { input, .. }
        | PlanNode::Tail { input, .. }
        | PlanNode::Distinct { input }
        | PlanNode::Hint { input, .. }
        | PlanNode::JoinHint { input, .. }
        | PlanNode::Repartition { input, .. }
        | PlanNode::Sample { input, .. } => Some(input),
        _ => None,
    }
}

/// The column name of a one-part reference, or of a two-part one whose qualifier is the derived table's alias.
fn derived_column_name<'a>(base: &Arc<LogicalPlan>, parts: &'a [String]) -> Option<&'a str> {
    // A `WHERE` or an `ORDER BY` over the derived table leaves its alias in scope.
    let mut under = base;
    while let Some(input) = kept_columns_input(&under.node) {
        under = input;
    }
    match parts {
        [name] => Some(name),
        [qualifier, name] if matches!(&under.node, PlanNode::SubqueryAlias { alias, .. } if equals_ignore_case(alias, qualifier)) => {
            Some(name)
        }
        _ => None,
    }
}

/// Whether the output column `name` of `p` is the window column an inner `window(..)` added.
fn is_window_column(p: &Arc<LogicalPlan>, name: &str) -> bool {
    if let Some(input) = kept_columns_input(&p.node) {
        return is_window_column(input, name);
    }
    match &p.node {
        PlanNode::SubqueryAlias { input, columns, .. } if columns.is_empty() => {
            is_window_column(input, name)
        }
        PlanNode::Project { input, exprs }
        | PlanNode::Aggregate {
            input,
            aggregates: exprs,
            ..
        } => match output_names(p)
            .iter()
            .position(|n| equals_ignore_case(n, name))
        {
            Some(at) => exprs.get(at).is_some_and(|e| is_window_item(input, e)),
            // No item is written with the name: it comes through a `*`.
            None => {
                exprs.iter().any(|e| matches!(e.node, ExprNode::Star(_)))
                    && is_window_column(input, name)
            }
        },
        // A renamed column list names its columns by position.
        _ => output_names(p)
            .iter()
            .position(|n| equals_ignore_case(n, name))
            .is_some_and(|at| is_window_output(p, at)),
    }
}

/// Whether the output column at `at` of `p` is that window column: `window`, under any alias, over the
/// time-window generator. By position, since two output columns may share a name.
fn is_window_output(p: &Arc<LogicalPlan>, at: usize) -> bool {
    if let Some(input) = kept_columns_input(&p.node) {
        return is_window_output(input, at);
    }
    match &p.node {
        // A derived table may rename its columns; they keep their places.
        PlanNode::SubqueryAlias { input, .. } => is_window_output(input, at),
        PlanNode::Project { input, exprs }
        | PlanNode::Aggregate {
            input,
            aggregates: exprs,
            ..
        } => {
            // A `*` at or before `at` stands for an unknown number of columns.
            let Some(upto) = exprs.get(..=at) else {
                return false;
            };
            if upto.iter().any(|e| matches!(e.node, ExprNode::Star(_))) {
                return false;
            }
            is_window_item(input, &exprs[at])
        }
        _ => false,
    }
}

/// Whether the select item `e` over `input` is that window column.
fn is_window_item(input: &Arc<LogicalPlan>, e: &Expr) -> bool {
    let read = match &e.node {
        ExprNode::Alias { expr, .. } => &expr.node,
        node => node,
    };
    let ExprNode::Column(c) = read else {
        return false;
    };
    let over_generator = matches!(
        &input.node,
        PlanNode::Generate { names, arg, .. }
            if matches!(names.as_slice(), [n] if n == WINDOW || n == OUTER)
                && call_of(arg, "__time_windows").is_some()
    );
    if over_generator {
        return c.name == [WINDOW] || c.name == [OUTER];
    }
    // A projection that forwards a column (`SELECT a.iw AS w FROM (..) a`). The whole reference
    // counts: `a.payload.iw` is a struct field, not the column `iw`.
    derived_column_name(input, &c.name).is_some_and(|inner| is_window_column(input, inner))
}

/// [`output_names`] when they are all known: `None` for a node that does not list its columns (a table or view
/// reference, a join, a set operation) and for a projection or aggregate holding a `*`.
fn known_names(p: &Arc<LogicalPlan>) -> Option<Vec<String>> {
    if let Some(input) = kept_columns_input(&p.node) {
        return known_names(input);
    }
    match &p.node {
        PlanNode::SubqueryAlias { input, columns, .. } if columns.is_empty() => known_names(input),
        PlanNode::SubqueryAlias { columns, .. } => Some(columns.clone()),
        PlanNode::Project { exprs, .. }
        | PlanNode::Aggregate {
            aggregates: exprs, ..
        } if !exprs.iter().any(|e| matches!(e.node, ExprNode::Star(_))) => Some(output_names(p)),
        _ => None,
    }
}

/// Whether the guess behind `guards` may be wrong: what Bind loaded gives an input a column the rewrite took
/// it not to have, or an input's columns cannot be listed (a generator, a recursive definition), so nothing
/// checked the guess. The plan is then rewritten again without it.
pub(super) fn shadowed(
    guards: &[Guard],
    bound: &super::bind::Bindings,
    case_sensitive: bool,
) -> bool {
    guards.iter().any(|g| {
        let listing = Listing {
            bound,
            ctes: &g.ctes,
            case_sensitive,
            entered: std::cell::Cell::new(0),
            deep: std::cell::Cell::new(0),
        };
        listing.columns(&g.input, &mut Vec::new()).is_none_or(|ns| {
            g.names
                .iter()
                .any(|n| ns.iter().any(|c| same_name(c, n, case_sensitive)))
        })
    })
}

/// How deep [`Listing::columns`] follows definitions that read definitions.
const MAX_DEPTH: usize = 16;
/// How many plan nodes deep [`Listing::columns`] goes, definitions included: as deep as one plan may be, so
/// chained definitions do not multiply the stack it takes.
const MAX_NODES_DEEP: usize = 1000;
/// How many definitions one [`Listing`] enters in all: definitions of one name read each other, so the paths
/// through them grow far faster than their number.
const MAX_ENTERED: usize = 256;

/// What lists a plan's columns after Bind: the loaded tables and files, and the `WITH` definitions.
struct Listing<'a> {
    bound: &'a super::bind::Bindings,
    ctes: &'a [Cte],
    case_sensitive: bool,
    entered: std::cell::Cell<usize>,
    deep: std::cell::Cell<usize>,
}

impl Listing<'_> {
    /// The column names `p` may have, for [`Guard::names`]: `None` for what lists none. A name read by one
    /// part takes the columns of every definition of that name and of a loaded table of it, whichever the
    /// scope picks: a name too many only keeps the key as written. `open` holds the definitions being
    /// listed, which their own text does not see.
    fn columns(&self, p: &Arc<LogicalPlan>, open: &mut Vec<usize>) -> Option<Vec<String>> {
        if self.deep.get() == MAX_NODES_DEEP {
            return None;
        }
        self.deep.set(self.deep.get() + 1);
        let columns = self.node_columns(p, open);
        self.deep.set(self.deep.get() - 1);
        columns
    }

    /// [`Self::columns`] of the node `p` itself.
    fn node_columns(&self, p: &Arc<LogicalPlan>, open: &mut Vec<usize>) -> Option<Vec<String>> {
        if let Some(input) = kept_columns_input(&p.node) {
            return self.columns(input, open);
        }
        match &p.node {
            PlanNode::Read(source @ crate::ReadSource::Files { .. }) => self
                .bound
                .files
                .iter()
                .find(|f| f.source == *source)
                .map(|f| f.columns.iter().map(|c| c.name.clone()).collect()),
            PlanNode::Read(crate::ReadSource::Table { name, .. }) => self.named(name, open),
            PlanNode::SubqueryAlias { input, columns, .. } if columns.is_empty() => {
                self.columns(input, open)
            }
            PlanNode::SubqueryAlias { columns, .. } => Some(columns.clone()),
            PlanNode::WithCte { input, .. } => self.columns(input, open),
            PlanNode::Join { left, right, .. } => {
                let mut all = self.columns(left, open)?;
                all.extend(self.columns(right, open)?);
                Some(all)
            }
            PlanNode::Project {
                input,
                exprs: items,
            }
            | PlanNode::Aggregate {
                input,
                aggregates: items,
                ..
            } => {
                let mut all = Vec::new();
                for e in items {
                    match &e.node {
                        ExprNode::Star(_) => all.extend(self.columns(input, open)?),
                        ExprNode::Alias { name, .. } => all.push(name.clone()),
                        ExprNode::Column(c) => all.push(c.name.last().cloned().unwrap_or_default()),
                        _ => all.push(String::new()),
                    }
                }
                Some(all)
            }
            _ => None,
        }
    }

    /// [`Self::columns`] of a read of `name`.
    fn named(&self, name: &[String], open: &mut Vec<usize>) -> Option<Vec<String>> {
        let mut all = Vec::new();
        let mut listed = false;
        if let Some(super::bind::BoundTable::Found { meta, .. }) = self.bound.tables.get(name) {
            all.extend(meta.columns.iter().map(|c| c.name.clone()));
            listed = true;
        }
        if let [one] = name {
            for (at, cte) in self.ctes.iter().enumerate() {
                if open.contains(&at) || !same_name(&cte.name, one, self.case_sensitive) {
                    continue;
                }
                if open.len() == MAX_DEPTH || self.entered.get() == MAX_ENTERED {
                    return None;
                }
                self.entered.set(self.entered.get() + 1);
                open.push(at);
                let columns = self.columns(&cte.plan, open);
                open.pop();
                all.extend(columns?);
                listed = true;
            }
        }
        listed.then_some(all)
    }
}

/// The output column names of a projection or aggregate (an alias, or a bare column's own name; `""` for an
/// expression with neither), seen through derived-table aliases; empty for any other node.
fn output_names(p: &Arc<LogicalPlan>) -> Vec<String> {
    if let Some(input) = kept_columns_input(&p.node) {
        return output_names(input);
    }
    match &p.node {
        PlanNode::SubqueryAlias { input, columns, .. } if columns.is_empty() => output_names(input),
        PlanNode::SubqueryAlias { columns, .. } => columns.clone(),
        PlanNode::Project { exprs, .. }
        | PlanNode::Aggregate {
            aggregates: exprs, ..
        } => exprs
            .iter()
            .map(|e| match &e.node {
                ExprNode::Alias { name, .. } => name.clone(),
                ExprNode::Column(c) => c.name.last().cloned().unwrap_or_default(),
                _ => String::new(),
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// One window column `name` over `base`: the windows of `time` under the durations of `f`.
fn single_window(
    base: &Arc<LogicalPlan>,
    f: &FunctionCall,
    name: &str,
    time: Expr,
    origin: crate::Origin,
) -> Result<Arc<LogicalPlan>, AnalysisError> {
    if !(2..=4).contains(&f.args.len()) {
        return Err(AnalysisError::new(
            WrongNumArgsWithoutSuggestion {
                function_name: "`window`".to_owned(),
                expected_num: "[2, 3, 4]".to_owned(),
                actual_num: f.args.len().to_string(),
                docroot: SPARK_DOC_ROOT.to_owned(),
            },
            origin,
        ));
    }
    if call_of(&time, WINDOW).is_some() {
        return Err(unsupported("windows nested more than one level", origin));
    }
    let window = duration(&f.args[1], origin)?;
    let slide = match f.args.get(2) {
        Some(a) => duration(a, origin)?,
        None => window,
    };
    let start = match f.args.get(3) {
        Some(a) => duration(a, origin)?,
        None => 0,
    };
    let expr = shown(f);
    let range = |name: &str, value: i64| {
        AnalysisError::new(
            DatatypeMismatchValueOutOfRange {
                expr_name: format!("`{name}`"),
                value_range: format!("(0, {}]", i64::MAX),
                current_value: format!("{value}L"),
                sql_expr: expr.clone(),
            },
            origin,
        )
    };
    let constraint = |l: (&str, i64), op: &str, r: (&str, i64)| {
        AnalysisError::new(
            DatatypeMismatchParameterConstraintViolation {
                left_expr_name: format!("`{}`", l.0),
                left_expr_value: format!("{}L", l.1),
                constraint: op.to_owned(),
                right_expr_name: format!("`{}`", r.0),
                right_expr_value: format!("{}L", r.1),
                sql_expr: expr.clone(),
            },
            origin,
        )
    };
    if window <= 0 {
        return Err(range("window_duration", window));
    }
    if slide <= 0 {
        return Err(range("slide_duration", slide));
    }
    if slide > window {
        return Err(constraint(
            ("slide_duration", slide),
            "<=",
            ("window_duration", window),
        ));
    }
    if start.unsigned_abs() >= slide.unsigned_abs() {
        return Err(constraint(
            ("abs(start_time)", start.saturating_abs()),
            "<",
            ("slide_duration", slide),
        ));
    }
    let windows = Expr::function(
        "__time_windows",
        vec![time, lit_long(window), lit_long(slide), lit_long(start)],
    )
    .with_origin(origin);
    Ok(Arc::new(
        LogicalPlan::new(PlanNode::Generate {
            input: Arc::clone(base),
            kind: GeneratorKind::Explode,
            outer: false,
            arg: Arc::new(windows),
            output: Vec::new(),
            names: vec![name.to_owned()],
            qualifier: None,
        })
        .with_origin(origin),
    ))
}

/// The last name part of every column the expressions of `p` (not its
/// input) mention. Each shared expression node is visited once (expressions are DAGs).
fn column_names(p: &LogicalPlan) -> Vec<String> {
    fn visit(e: &Arc<Expr>, seen: &mut HashSet<*const Expr>, out: &mut Vec<String>) {
        if !seen.insert(Arc::as_ptr(e)) {
            return;
        }
        if let ExprNode::Column(c) = &e.node
            && let Some(last) = c.name.last()
        {
            out.push(last.clone());
        }
        e.for_each_child(&mut |c| visit(c, seen, out));
    }
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    p.for_each_expr(&mut |e| visit(e, &mut seen, &mut out));
    out
}

/// Every column name the plan below an aggregate spells out: the names of a
/// derived table (`t(a, b)`), the aliases and the columns its expressions read.
/// A catalog table's own columns are not known before binding. Each shared plan
/// and expression node is visited once (`df.union(&df)` repeated shares its inputs).
fn input_names(p: &Arc<LogicalPlan>) -> Vec<String> {
    fn visit(e: &Arc<Expr>, seen: &mut HashSet<*const Expr>, out: &mut Vec<String>) {
        if !seen.insert(Arc::as_ptr(e)) {
            return;
        }
        match &e.node {
            ExprNode::Column(c) => out.extend(c.name.last().cloned()),
            ExprNode::Alias { name, .. } => out.push(name.clone()),
            _ => {}
        }
        e.for_each_child(&mut |c| visit(c, seen, out));
    }
    fn walk(
        p: &Arc<LogicalPlan>,
        plans: &mut HashSet<*const LogicalPlan>,
        exprs: &mut HashSet<*const Expr>,
        out: &mut Vec<String>,
    ) {
        if !plans.insert(Arc::as_ptr(p)) {
            return;
        }
        if let PlanNode::SubqueryAlias { columns, .. } = &p.node {
            out.extend(columns.iter().cloned());
        }
        p.for_each_expr(&mut |e| visit(e, exprs, out));
        p.for_each_child(&mut |c| walk(c, plans, exprs, out));
    }
    let mut out = Vec::new();
    walk(p, &mut HashSet::new(), &mut HashSet::new(), &mut out);
    out
}

/// The input of `p` with the session window: see the module documentation.
fn session_input(
    p: &Arc<LogicalPlan>,
    input: &Arc<LogicalPlan>,
    f: &FunctionCall,
    wkey: crate::StructuralHash,
    origin: crate::Origin,
) -> Result<Arc<LogicalPlan>, AnalysisError> {
    if f.args.len() != 2 {
        return Err(AnalysisError::new(
            WrongNumArgsWithoutSuggestion {
                function_name: "`session_window`".to_owned(),
                expected_num: "2".to_owned(),
                actual_num: f.args.len().to_string(),
                docroot: SPARK_DOC_ROOT.to_owned(),
            },
            origin,
        ));
    }
    let time = Expr::function(
        "__session_time",
        vec![Arc::unwrap_or_clone(Arc::clone(&f.args[0]))],
    )
    .with_origin(origin);
    let gap = Expr::new(ExprNode::Cast {
        expr: Arc::clone(&f.args[1]),
        to: DataType::CalendarInterval,
        mode: CastMode::Default,
    })
    .with_origin(origin);
    let end = Expr::function(Builtin::Add.name(), vec![time.clone(), gap]).with_origin(origin);
    // The grouping key that is the session window itself merges the rows' ranges.
    let direct = match &p.node {
        PlanNode::Aggregate { grouping, .. } => {
            let exprs: &[Arc<Expr>] = match grouping {
                Grouping::GroupBy(e) | Grouping::Rollup(e) | Grouping::Cube(e) => e,
                Grouping::GroupingSets { exprs, .. } => exprs,
            };
            // A DataFrame's `groupBy(session_window(..).alias(..))` writes the key under its alias.
            let at = exprs
                .iter()
                .map(unaliased)
                .position(|e| is_window_call(e) && key(e, origin).is_ok_and(|k| k == wkey));
            at.map(|i| (i, grouping))
        }
        _ => None,
    };
    let Some((at, grouping)) = direct else {
        // One range per row.
        let range = Expr::function(
            "named_struct",
            vec![
                Expr::literal(Literal::String("start".to_owned())),
                time.clone(),
                Expr::literal(Literal::String("end".to_owned())),
                end,
            ],
        )
        .with_origin(origin);
        let marked = Expr::new(ExprNode::Alias {
            expr: Arc::new(range),
            name: SESSION_RANGE.to_owned(),
        })
        .with_origin(origin);
        let with = project(
            Arc::clone(input),
            vec![alias(marked, SESSION, origin), star(origin)],
            origin,
        );
        let s = |f: &str| Expr::column([SESSION, f]);
        let keep = Expr::function(
            Builtin::And.name(),
            vec![
                Expr::function(Builtin::IsNotNull.name(), vec![time]),
                Expr::function(Builtin::Gt.name(), vec![s("end"), s("start")]),
            ],
        )
        .with_origin(origin);
        return Ok(Arc::new(
            LogicalPlan::new(PlanNode::Filter {
                input: with,
                predicate: Arc::new(keep),
            })
            .with_origin(origin),
        ));
    };
    let exprs = match grouping {
        Grouping::GroupBy(exprs) => exprs,
        // Spark merges under grouping sets that all hold the window. One set with every key is a plain
        // grouping; several are not written here yet.
        Grouping::GroupingSets { exprs, sets }
            if sets
                .iter()
                .all(|set| set.iter().any(|k| same_key(k, &exprs[at]))) =>
        {
            let [set] = sets.as_slice() else {
                return Err(unsupported(
                    "session_window with several grouping sets",
                    origin,
                ));
            };
            // Both ways: a key only the set holds (`GROUP BY w GROUPING SETS ((w, c))`) would be grouped on
            // after the sessions merged without it.
            // The session key named twice would reach the stages twice.
            let repeated = exprs.iter().enumerate().any(|(i, e)| {
                call_of(e, SESSION).is_some() && exprs[..i].iter().any(|f| same_key(f, e))
            });
            if repeated
                || !exprs.iter().all(|e| set.iter().any(|k| same_key(k, e)))
                || !set.iter().all(|k| exprs.iter().any(|e| same_key(k, e)))
            {
                return Err(unsupported(
                    "session_window with a grouping set that differs from the grouping keys",
                    origin,
                ));
            }
            exprs
        }
        // A set without the window has no session: Spark fails the query.
        _ => {
            return Err(AnalysisError::new(
                InternalError {
                    message: "Grouping Session should not be null.".to_owned(),
                },
                origin,
            ));
        }
    };
    let others: Vec<Arc<Expr>> = exprs
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != at)
        .map(|(_, e)| Arc::clone(e))
        .collect();
    if others.iter().any(|e| match &e.node {
        ExprNode::Literal(_) => true,
        ExprNode::Column(c) => c.name.len() == 1 && c.name[0].eq_ignore_ascii_case("all"),
        _ => false,
    }) {
        return Err(unsupported(
            "session_window with a positional or ALL grouping key",
            origin,
        ));
    }
    // Names no column of the query already uses (a user column may be called
    // `__sw_start`): each gets `_` until the aggregate reads none of that name.
    let mut used = column_names(p);
    used.extend(input_names(input));
    let fresh_name = |base: &str| {
        let mut name = base.to_owned();
        while used.iter().any(|u| u.eq_ignore_ascii_case(&name)) {
            name.push('_');
        }
        name
    };
    let (start, end_col, prev, id) = (
        fresh_name("__sw_start"),
        fresh_name("__sw_end"),
        fresh_name("__sw_prev"),
        fresh_name("__sw_id"),
    );
    let (start, end_col, prev, id) = (start.as_str(), end_col.as_str(), prev.as_str(), id.as_str());
    let ordered = vec![SortOrder {
        expr: col(start, origin),
        direction: SortDirection::Ascending,
        nulls: NullOrdering::NullsFirst,
    }];
    let over = |function: Expr, partition: Vec<Arc<Expr>>, order: Vec<SortOrder>, frame| {
        Expr::new(ExprNode::Window(WindowExpr {
            function: Arc::new(function),
            window: WindowSpecRef::Spec(WindowSpec {
                partition_by: partition,
                order_by: order,
                frame,
            }),
        }))
        .with_origin(origin)
    };
    let seen = Some(WindowFrame {
        units: FrameUnits::Rows,
        lower: FrameBound::UnboundedPreceding,
        upper: FrameBound::Offset(Arc::new(Expr::function(
            Builtin::Negative.name(),
            vec![Expr::literal(Literal::Integer(1))],
        ))),
    });
    let running = Some(WindowFrame::running(FrameUnits::Rows));
    // Rows with a time and a positive range.
    let ranged = project(
        Arc::clone(input),
        vec![
            star(origin),
            alias(time, start, origin),
            alias(end, end_col, origin),
        ],
        origin,
    );
    let keep = Expr::function(
        Builtin::And.name(),
        vec![
            Expr::function(Builtin::IsNotNull.name(), vec![Expr::column([start])]),
            Expr::function(
                Builtin::Gt.name(),
                vec![Expr::column([end_col]), Expr::column([start])],
            ),
        ],
    )
    .with_origin(origin);
    let kept = Arc::new(
        LogicalPlan::new(PlanNode::Filter {
            input: ranged,
            predicate: Arc::new(keep),
        })
        .with_origin(origin),
    );
    // The latest end of the earlier rows of the partition.
    let before = project(
        kept,
        vec![
            star(origin),
            alias(
                over(
                    Expr::function("max", vec![Expr::column([end_col])]),
                    others.clone(),
                    ordered.clone(),
                    seen,
                ),
                prev,
                origin,
            ),
        ],
        origin,
    );
    // The session number: the sessions started so far.
    let fresh = Expr::function(
        "when",
        vec![
            Expr::function(
                Builtin::Or.name(),
                vec![
                    Expr::function(Builtin::IsNull.name(), vec![Expr::column([prev])]),
                    Expr::function(
                        Builtin::Gt.name(),
                        vec![Expr::column([start]), Expr::column([prev])],
                    ),
                ],
            ),
            Expr::literal(Literal::Integer(1)),
            Expr::literal(Literal::Integer(0)),
        ],
    );
    let numbered = project(
        before,
        vec![
            star(origin),
            alias(
                over(
                    Expr::function("sum", vec![fresh]),
                    others.clone(),
                    ordered,
                    running,
                ),
                id,
                origin,
            ),
        ],
        origin,
    );
    // The session's range: its first start and its last end.
    let mut by_session = others;
    by_session.push(col(id, origin));
    let range = Expr::function(
        "named_struct",
        vec![
            Expr::literal(Literal::String("start".to_owned())),
            over(
                Expr::function("min", vec![Expr::column([start])]),
                by_session.clone(),
                Vec::new(),
                None,
            ),
            Expr::literal(Literal::String("end".to_owned())),
            over(
                Expr::function("max", vec![Expr::column([end_col])]),
                by_session,
                Vec::new(),
                None,
            ),
        ],
    )
    .with_origin(origin);
    Ok(project(
        numbered,
        vec![alias(range, SESSION, origin), star(origin)],
        origin,
    ))
}

#[cfg(test)]
mod shared_walk_tests;
