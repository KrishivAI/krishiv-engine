// SPDX-License-Identifier: Apache-2.0
//! Which rows reach a model call (`ai_complete` and the like), as a boolean expression: its guard.
//!
//! A model call runs in a node below the expression that holds it, as a Python UDF does. Unlike a
//! Python UDF it costs money on every row, so the node asks the model only for the rows the
//! expression would have evaluated the call on. [`next_steps`] walks expressions from the root and
//! collects, for each call, the conditions on the way down:
//!
//! | Parent | What the child's guard adds |
//! |---|---|
//! | `CASE WHEN c1 THEN v1 WHEN c2 THEN v2 ELSE e` | `c2`: `c1` is not true; `v2`: that, and `c2` is true; `e`: no condition is true |
//! | `l AND r`, `l OR r` | `r`: `l` is not false, `l` is not true |
//! | `coalesce(a, b)` | `b`: `a` is NULL |
//! | anything else | nothing |
//!
//! The analyzer writes `if`, `nvl2`, `nvl` and `ifnull` as the first and third. Other operators skip
//! an argument on some rows too (`nullif`, `nanvl`, an operator with a NULL left side); a call there
//! runs on more rows than it has to, with the same answer.
//!
//! - A guard is one `CASE`, never an `AND`: each condition runs only on the rows that reach it, so a
//!   condition that divides by a column an outer one has checked does not raise.
//! - A call two places share (one `Arc`) runs where either place reaches it. Equal calls that are
//!   not shared stay apart.
//! - A condition that is not deterministic (`rand() < 0.5`) must be evaluated once: the guard and the
//!   `CASE` would each draw their own number, and a row could take a branch whose call never ran.
//!   Such a condition is a step of its own, computed into a column that both then read.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use krishiv_plan::{
    BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, ResolvedExpr,
    ResolvedFunction, ai_call, is_deterministic,
};
use krishiv_types::DataType;

use super::build::unsupported;
use super::python_udf::has_python_udf;
use crate::error::Result;

/// The places one expression keeps apart, after complementary branches are
/// joined. An expression reached by more is refused: widening its guard to a
/// place the branches share would call the model on rows that no branch reaches.
const MAX_PLACES: usize = 16;

/// An expression to compute into a column of its own before the ones that read it.
#[derive(Clone, Debug)]
pub(crate) struct Step {
    /// The model call, or a condition on the way to one that must be evaluated once. It is the node
    /// itself: [`replaced`] finds it by its address.
    pub(crate) expr: Arc<Expr>,
    /// The ANSI mode a SQL function body around it sets (`None`: the query's).
    pub(crate) ansi: Option<bool>,
    /// True on the rows that reach it (`None`: every row).
    pub(crate) guard: Option<Arc<Expr>>,
}

impl Step {
    /// `condition`, this step's expression of `data_type` (the first argument of `coalesce` is a
    /// condition of any type), evaluated only on the rows that reach it and NULL on the others: an
    /// outer condition can be what keeps it from raising.
    pub(crate) fn where_reached(&self, condition: Arc<Expr>, data_type: DataType) -> Arc<Expr> {
        match &self.guard {
            None => condition,
            Some(guard) => call(
                Builtin::When,
                vec![Arc::clone(guard), condition],
                data_type,
                true,
            ),
        }
    }
}

/// What must hold of a condition for a row to go on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Test {
    True,
    NotTrue,
    NotFalse,
    Null,
}

/// One condition on the way down; `parent` is the way to the condition itself.
#[derive(Debug)]
struct Link {
    parent: Path,
    on: Arc<Expr>,
    test: Test,
    ansi: Option<bool>,
}

/// The way from a root to a node: `None` where every row gets.
type Path = Option<Arc<Link>>;

/// Whether every row that takes `path` passes `at`, by construction of the two.
fn passes(path: &Path, at: &Path) -> bool {
    let Some(at) = at else {
        return true;
    };
    let mut link = path.as_ref();
    while let Some(l) = link {
        if Arc::ptr_eq(l, at) {
            return true;
        }
        link = l.parent.as_ref();
    }
    false
}

/// Adds a path to the paths of one expression: a path that passes a stored one
/// adds nothing, and two complementary branches of one condition join into the
/// path of their parent. No other paths are joined.
fn add_path(paths: &mut Vec<Path>, mut new: Path) -> Result<()> {
    if paths.iter().any(|p| passes(&new, p)) {
        return Ok(());
    }
    while let Some(link) = new.clone() {
        let other = paths.iter().position(|p| {
            p.as_ref().is_some_and(|o| {
                complements(o.test, link.test)
                    && o.ansi == link.ansi
                    && Arc::ptr_eq(&o.on, &link.on)
                    && o.parent.as_ref().map(Arc::as_ptr) == link.parent.as_ref().map(Arc::as_ptr)
            })
        });
        let Some(other) = other else { break };
        paths.remove(other);
        new.clone_from(&link.parent);
    }
    paths.retain(|p| !passes(p, &new));
    if paths.len() >= MAX_PLACES {
        return Err(unsupported(
            "an AI function shared by more than 16 conditional branches (compute it once in a \
             column of its own, or use fewer branches)",
        ));
    }
    paths.push(new);
    Ok(())
}

/// Whether the two tests of one condition hold for every row between them.
fn complements(a: Test, b: Test) -> bool {
    matches!(
        (a, b),
        (Test::True | Test::NotFalse, Test::NotTrue) | (Test::NotTrue, Test::True | Test::NotFalse)
    )
}

type Key = *const Expr;

/// An expression under the ANSI mode that reaches it.
type Node = (Arc<Expr>, Option<bool>);

/// An expression's child, the mode that reaches it and the branches it adds.
type Edge = (Arc<Expr>, Option<bool>, Path);

/// What one shared link is keyed by: parent, expression, test and ANSI mode.
type LinkKey = (Option<*const Link>, Key, Test, Option<bool>);

/// One walk over expressions for the nodes `target` accepts.
struct Walk<'a> {
    target: &'a dyn Fn(&Expr) -> bool,
    holds: HashMap<Key, bool>,
    links: HashMap<LinkKey, Arc<Link>>,
    /// The paths each node is reached by, none passing another.
    entered: HashMap<(Key, Option<bool>), Vec<Path>>,
    /// The targets that hold no other, in the order first seen.
    found: Vec<Node>,
}

impl<'a> Walk<'a> {
    /// Orders the nodes so that each comes after all its parents, then gives
    /// each node its paths once: shared subexpressions stay linear.
    fn over(exprs: &[Arc<Expr>], target: &'a dyn Fn(&Expr) -> bool) -> Result<Self> {
        let mut walk = Self {
            target,
            holds: HashMap::new(),
            links: HashMap::new(),
            entered: HashMap::new(),
            found: Vec::new(),
        };
        let mut seen = HashSet::new();
        let mut order = Vec::new();
        for e in exprs {
            walk.visit(e, None, &mut seen, &mut order)?;
        }
        for e in exprs {
            if walk.holds(e) {
                add_path(
                    walk.entered.entry((Arc::as_ptr(e), None)).or_default(),
                    None,
                )?;
            }
        }
        for (e, ansi) in order.iter().rev() {
            if walk.is_found(e) {
                continue;
            }
            for path in walk.paths(e, *ansi).to_vec() {
                for (child, ansi, path) in walk.edges(e, *ansi, &path)? {
                    if walk.holds(&child) {
                        let key = (Arc::as_ptr(&child), ansi);
                        add_path(walk.entered.entry(key).or_default(), path)?;
                    }
                }
            }
        }
        Ok(walk)
    }

    fn holds(&mut self, e: &Expr) -> bool {
        let key: Key = e;
        if let Some(holds) = self.holds.get(&key) {
            return *holds;
        }
        let holds = (self.target)(e) || self.below(e);
        self.holds.insert(key, holds);
        holds
    }

    fn below(&mut self, e: &Expr) -> bool {
        let mut any = false;
        e.for_each_child(&mut |c| any = self.holds(c) || any);
        any
    }

    fn is_found(&mut self, e: &Expr) -> bool {
        (self.target)(e) && !self.below(e)
    }

    /// Appends the nodes under `e` that hold a target to `order`, children first.
    fn visit(
        &mut self,
        e: &Arc<Expr>,
        ansi: Option<bool>,
        seen: &mut HashSet<(Key, Option<bool>)>,
        order: &mut Vec<Node>,
    ) -> Result<()> {
        if !self.holds(e) || !seen.insert((Arc::as_ptr(e), ansi)) {
            return Ok(());
        }
        if self.is_found(e) {
            self.found.push((Arc::clone(e), ansi));
        } else {
            for (child, ansi, _) in self.edges(e, ansi, &None)? {
                self.visit(&child, ansi, seen, order)?;
            }
        }
        order.push((Arc::clone(e), ansi));
        Ok(())
    }

    fn link(&mut self, parent: &Path, on: &Arc<Expr>, test: Test, ansi: Option<bool>) -> Path {
        let key = (
            parent.as_ref().map(Arc::as_ptr),
            Arc::as_ptr(on),
            test,
            ansi,
        );
        let link = self.links.entry(key).or_insert_with(|| {
            Arc::new(Link {
                parent: parent.clone(),
                on: Arc::clone(on),
                test,
                ansi,
            })
        });
        Some(Arc::clone(link))
    }

    /// The children of `e`, reached by `path`. Which children and modes they
    /// are does not depend on the path.
    fn edges(&mut self, e: &Expr, ansi: Option<bool>, path: &Path) -> Result<Vec<Edge>> {
        let mut edges = Vec::new();
        match &e.node {
            ExprNode::Lambda { .. } => {
                return Err(unsupported(
                    "an AI function inside a lambda (call it over a column, or explode the array first)",
                ));
            }
            ExprNode::Resolved(ResolvedExpr::EvalMode {
                ansi: mode, expr, ..
            }) => edges.push((Arc::clone(expr), Some(*mode), path.clone())),
            ExprNode::Resolved(ResolvedExpr::Function(f))
                if f.id == FunctionId::Builtin(Builtin::When) =>
            {
                let mut path = path.clone();
                for branch in f.args.chunks(2) {
                    match branch {
                        [c, v] => {
                            edges.push((Arc::clone(c), ansi, path.clone()));
                            let then = self.link(&path, c, Test::True, ansi);
                            edges.push((Arc::clone(v), ansi, then));
                            path = self.link(&path, c, Test::NotTrue, ansi);
                        }
                        rest => {
                            edges.extend(rest.iter().map(|a| (Arc::clone(a), ansi, path.clone())));
                        }
                    }
                }
            }
            ExprNode::Resolved(ResolvedExpr::Function(f)) => {
                let after = match &f.id {
                    FunctionId::Builtin(Builtin::And) => Some(Test::NotFalse),
                    FunctionId::Builtin(Builtin::Or) => Some(Test::NotTrue),
                    FunctionId::Registry { name, .. } if name == "coalesce" => Some(Test::Null),
                    _ => None,
                };
                let mut path = path.clone();
                for a in &f.args {
                    edges.push((Arc::clone(a), ansi, path.clone()));
                    if let Some(test) = after {
                        path = self.link(&path, a, test, ansi);
                    }
                }
            }
            _ => e.for_each_child(&mut |c| edges.push((Arc::clone(c), ansi, path.clone()))),
        }
        Ok(edges)
    }

    /// The paths to `e`, one of the nodes found.
    fn paths(&self, e: &Arc<Expr>, ansi: Option<bool>) -> &[Path] {
        self.entered
            .get(&(Arc::as_ptr(e), ansi))
            .map_or(&[], Vec::as_slice)
    }
}

/// Whether `e` holds a call that a node below must compute first.
pub(crate) fn holds_call(e: &Expr) -> bool {
    has_ai_call(e) || has_python_udf(e)
}

/// Whether `e` holds a model call (not inside subqueries, which are planned on their own).
pub(crate) fn has_ai_call(e: &Expr) -> bool {
    fn within(e: &Expr, seen: &mut HashSet<Key>) -> bool {
        if ai_call(e).is_some() {
            return true;
        }
        if !seen.insert(std::ptr::from_ref(e)) {
            return false;
        }
        let mut found = false;
        e.for_each_child(&mut |c| found = found || within(c, seen));
        found
    }
    within(e, &mut HashSet::new())
}

/// What the conditions of some paths wait for.
#[derive(Default)]
struct Conditions {
    /// Whether a condition holds a call, and whether it is deterministic.
    known: HashMap<Key, (bool, bool)>,
}

impl Conditions {
    /// Whether every condition of `paths` can be read as it is. The conditions that must first be
    /// evaluated into a column are added to `once`.
    fn ready(&mut self, paths: &[Path], once: &mut HashSet<Key>) -> bool {
        let mut ready = true;
        for path in paths {
            let mut link = path.as_ref();
            while let Some(l) = link {
                let key = Arc::as_ptr(&l.on);
                let (call, fixed) = *self
                    .known
                    .entry(key)
                    .or_insert_with(|| (holds_call(&l.on), is_deterministic(&l.on)));
                if !call && !fixed {
                    once.insert(key);
                }
                ready &= !call && fixed;
                link = l.parent.as_ref();
            }
        }
        ready
    }
}

/// What can be computed now of the model calls in `exprs`: each call whose arguments and guard hold
/// no other call, and each condition in the way of one that must be evaluated once. The caller
/// computes the steps in a node below, replaces them ([`replaced`]) and asks again.
///
/// Empty when `exprs` hold no model call, and when each one waits for a Python UDF call, or two
/// shared calls each stand in the way of the other.
///
/// # Errors
/// A call inside a lambda, or one shared by a SQL function body and an expression of the other ANSI
/// mode.
pub(crate) fn next_steps(exprs: &[Arc<Expr>]) -> Result<Vec<Step>> {
    let calls = Walk::over(exprs, &|e| ai_call(e).is_some())?;
    let mut conditions = Conditions::default();
    let mut once = HashSet::new();
    let mut steps = Vec::new();
    let mut add = |walk: &Walk<'_>, once: &mut HashSet<Key>, steps: &mut Vec<Step>| -> Result<()> {
        for (i, (e, ansi)) in walk.found.iter().enumerate() {
            if walk.found[..i].iter().any(|(f, _)| Arc::ptr_eq(f, e)) {
                return Err(unsupported("an AI function shared by two ANSI modes"));
            }
            let paths = walk.paths(e, *ansi);
            let mut waits = false;
            e.for_each_child(&mut |c| waits = waits || holds_call(c));
            if conditions.ready(paths, once) && !waits {
                steps.push(Step {
                    expr: Arc::clone(e),
                    ansi: *ansi,
                    guard: guard(paths),
                });
            }
        }
        Ok(())
    };
    add(&calls, &mut once, &mut steps)?;
    // The way to a condition can hold another one: until no walk finds more.
    let mut known = 0;
    let mut first = Vec::new();
    while once.len() > known {
        known = once.len();
        first.clear();
        let targets = once.clone();
        let is_target = |e: &Expr| targets.contains(&std::ptr::from_ref(e));
        let walk = Walk::over(exprs, &is_target)?;
        add(&walk, &mut once, &mut first)?;
    }
    first.append(&mut steps);
    Ok(first)
}

/// `exprs` with each node of `columns` replaced by a read of its column. A node the expressions
/// share stays shared, also between two of them: two copies of a call would be two requests.
pub(crate) fn replaced(
    exprs: &[Arc<Expr>],
    columns: &[(Arc<Expr>, BoundColumn)],
) -> Result<Vec<Arc<Expr>>> {
    fn within(e: Arc<Expr>, done: &mut HashMap<Key, Arc<Expr>>) -> Result<Arc<Expr>> {
        let key = Arc::as_ptr(&e);
        if let Some(out) = done.get(&key) {
            return Ok(Arc::clone(out));
        }
        let out = e.map_children(|c| within(c, done))?;
        done.insert(key, Arc::clone(&out));
        Ok(out)
    }
    let mut done = columns
        .iter()
        .map(|(e, column)| {
            let read = ExprNode::Resolved(ResolvedExpr::Column(column.clone()));
            (Arc::as_ptr(e), Arc::new(Expr::new(read)))
        })
        .collect();
    // `exprs` keeps every node alive, so an address names one node throughout.
    exprs
        .iter()
        .map(|e| within(Arc::clone(e), &mut done))
        .collect()
}

fn boolean(value: bool) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Literal(Literal::Boolean(value))))
}

fn predicate(op: Builtin, args: Vec<Arc<Expr>>) -> Arc<Expr> {
    // A `CASE` of a guard ends in a literal, and `IS NOT NULL` is never NULL.
    boolean_call(op, args, op == Builtin::Not)
}

pub(super) fn boolean_call(op: Builtin, args: Vec<Arc<Expr>>, nullable: bool) -> Arc<Expr> {
    call(op, args, DataType::Boolean, nullable)
}

fn call(op: Builtin, args: Vec<Arc<Expr>>, data_type: DataType, nullable: bool) -> Arc<Expr> {
    let deterministic = args.iter().all(|e| is_deterministic(e));
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Builtin(op),
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable,
            deterministic,
        },
    ))))
}

/// The condition of `l` as a boolean expression, and whether a row goes on where it is true (`true`)
/// or where it is not (`false`).
fn condition(l: &Link) -> (Arc<Expr>, bool) {
    let on = Arc::clone(&l.on);
    let (e, on_true) = match l.test {
        Test::True => (on, true),
        Test::NotTrue => (on, false),
        Test::NotFalse => (predicate(Builtin::Not, vec![on]), false),
        Test::Null => (predicate(Builtin::IsNotNull, vec![on]), false),
    };
    let e = match l.ansi {
        None => e,
        Some(ansi) => Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::EvalMode {
            ansi,
            expr: e,
            data_type: DataType::Boolean,
            nullable: true,
        }))),
    };
    (e, on_true)
}

/// The arguments of the `CASE` that is true on the rows that take `path`.
fn branches(path: &Arc<Link>) -> VecDeque<Arc<Expr>> {
    let mut args: VecDeque<Arc<Expr>> = VecDeque::new();
    let mut link = Some(path);
    while let Some(l) = link {
        let (c, on_true) = condition(l);
        if on_true {
            let rest = if args.is_empty() {
                boolean(true)
            } else {
                predicate(Builtin::When, std::mem::take(&mut args).into())
            };
            args.extend([c, rest, boolean(false)]);
        } else {
            if args.is_empty() {
                args.push_back(boolean(true));
            }
            args.push_front(boolean(false));
            args.push_front(c);
        }
        link = l.parent.as_ref();
    }
    args
}

/// The expression that is true on the rows that take one of `paths`; `None` if every row does.
fn guard(paths: &[Path]) -> Option<Arc<Expr>> {
    let (last, others) = paths.split_last()?;
    let mut args = branches(last.as_ref()?);
    for path in others.iter().rev() {
        let one = predicate(Builtin::When, branches(path.as_ref()?).into());
        args.push_front(boolean(true));
        args.push_front(one);
    }
    Some(predicate(Builtin::When, args.into()))
}

#[cfg(test)]
mod tests;
