// SPDX-License-Identifier: Apache-2.0
//! The event time of a streaming plan: [`watermark_delay_ms`] reads the delay of `withWatermark(column, delay)`, and
//! [`EventTimes`] says which columns of each relation carry a watermark.
//!
//! Spark keeps the watermark of a column in the column's metadata (`spark.watermarkDelayMs`), which an alias, a time
//! window over the column and the operators that pass a column on keep, and any other expression drops. This plan's
//! columns have no metadata, so the marks are computed from the plan. The expected marks come from real Spark runs
//! (`tests/spark-golden/streaming/watermark/columns-*.json`).
//!
//! Known difference: a mark does not travel through a struct a query builds. Spark keeps it in
//! `select(struct(ts) AS st).select(st.ts)`; here the column has none, so an append aggregate over it is refused.

use std::rc::Rc;

use krishiv_common::error::{
    CannotParseInterval, InternalError, KrishivError, KrishivWatermarkDelayNegative,
};
use krishiv_types::interval_parse::parse_string;

use crate::walk::PtrMap;
use crate::{
    AttrId, Expr, ExprNode, FunctionId, Literal, LogicalPlan, PlanNode, ResolvedExpr,
    ResolvedFunction,
};

const MICROS_PER_DAY: i64 = 86_400_000_000;
/// Spark counts a month of a watermark delay as 31 days.
const DAYS_PER_MONTH: i64 = 31;

/// The delay of `withWatermark(column, delay)` in milliseconds, a fraction of a millisecond dropped.
///
/// Spark reads the delay when the method is called, before it looks at the column or at whether the input streams.
///
/// # Errors
/// `CANNOT_PARSE_INTERVAL` when `delay` is no interval, `KRISHIV_WATERMARK_DELAY_NEGATIVE` when it is below zero in
/// total (Spark's `IllegalArgumentException` without a class).
pub fn watermark_delay_ms(delay: &str) -> Result<i64, KrishivError> {
    let (cal, _) = parse_string(delay).map_err(|_| CannotParseInterval {
        interval_string: format!("'{delay}'"),
    })?;
    let micros = i64::from(cal.months)
        .checked_mul(DAYS_PER_MONTH)
        .and_then(|d| d.checked_add(i64::from(cal.days)))
        .and_then(|d| d.checked_mul(MICROS_PER_DAY))
        .and_then(|m| m.checked_add(cal.micros))
        .ok_or_else(|| InternalError {
            message: "arithmetic overflow".to_owned(),
        })?;
    if micros < 0 {
        return Err(KrishivWatermarkDelayNegative {
            delay: delay.to_owned(),
        }
        .into());
    }
    Ok(micros / 1000)
}

/// What a marked column holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// The event time itself or a window of it: the columns Spark marks.
    EventTime,
    /// The array of windows the analyzer explodes for `window(ts, ..)`.
    Windows,
    /// The time of a row in the steps of `session_window(ts, ..)`.
    SessionTime,
    /// The start of a row's session in the same steps.
    SessionStart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mark {
    id: AttrId,
    delay_ms: i64,
    kind: Kind,
}

/// The marks of one relation's output; a handful at most.
type Marks = Rc<Vec<Mark>>;

/// The columns that carry a watermark, for every relation of a resolved plan.
#[derive(Debug)]
pub struct EventTimes {
    of: PtrMap<*const LogicalPlan, Marks>,
}

impl EventTimes {
    /// The marks of `root` and of every relation below it. The answers are for these nodes, by address: keep `root`
    /// alive and unchanged while asking.
    #[must_use]
    pub fn of(root: &LogicalPlan) -> Self {
        let mut times = Self {
            of: PtrMap::default(),
        };
        let mut ctes: Vec<&LogicalPlan> = Vec::new();
        let mut stack = vec![(root, false)];
        while let Some((p, done)) = stack.pop() {
            if times.of.contains_key(&std::ptr::from_ref(p)) {
                continue;
            }
            if done {
                let marks = times.compute(p, &ctes);
                times.of.insert(std::ptr::from_ref(p), marks);
                continue;
            }
            stack.push((p, true));
            if let PlanNode::WithCte { ctes: defs, .. } = &p.node {
                ctes.extend(defs.iter().map(|d| &*d.plan));
            }
            // Children in order, so a definition comes before its uses.
            let first = stack.len();
            p.for_each_child(&mut |c| stack.push((&**c, false)));
            stack[first..].reverse();
        }
        times
    }

    /// The watermark delay of the output column `id` of `p`, a relation of the plan these were computed for; `None`
    /// when the column carries no watermark.
    #[must_use]
    pub fn delay_ms(&self, p: &LogicalPlan, id: AttrId) -> Option<i64> {
        self.marks(p)
            .iter()
            .find(|m| m.id == id && m.kind == Kind::EventTime)
            .map(|m| m.delay_ms)
    }

    /// Whether the value of `e` over the rows of `p` carries a watermark, as a grouping key does.
    #[must_use]
    pub fn marks_expr(&self, p: &LogicalPlan, e: &Expr) -> bool {
        mark_of(e, &self.marks(p)).is_some_and(|(_, kind)| kind == Kind::EventTime)
    }

    fn marks(&self, p: &LogicalPlan) -> Marks {
        self.of
            .get(&std::ptr::from_ref(p))
            .cloned()
            .unwrap_or_default()
    }

    fn compute(&self, p: &LogicalPlan, ctes: &[&LogicalPlan]) -> Marks {
        match &p.node {
            PlanNode::EventTimeWatermark {
                column, delay_ms, ..
            } => match &column.node {
                // The node replaces the watermark of every other column.
                ExprNode::Resolved(ResolvedExpr::Column(c)) => Rc::new(vec![Mark {
                    id: c.id,
                    delay_ms: *delay_ms,
                    kind: Kind::EventTime,
                }]),
                _ => Marks::default(),
            },
            PlanNode::Filter { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Offset { input, .. }
            | PlanNode::Tail { input, .. }
            | PlanNode::Distinct { input, .. }
            | PlanNode::StreamDeduplicate { input, .. }
            | PlanNode::Repartition { input, .. }
            | PlanNode::CollectMetrics { input, .. }
            | PlanNode::JoinHint { input, .. }
            | PlanNode::SecurityBarrier { input, .. }
            | PlanNode::Sample { input, .. } => self.marks(input),
            PlanNode::Project { input, exprs } => outputs(exprs, &self.marks(input)),
            PlanNode::Aggregate {
                input, aggregates, ..
            } => outputs(aggregates, &self.marks(input)),
            PlanNode::Window { input, exprs, .. } => {
                let below = self.marks(input);
                let mut marks = below.to_vec();
                marks.extend(exprs.iter().filter_map(|e| output(e, &below)));
                Rc::new(marks)
            }
            PlanNode::Expand {
                input,
                projections,
                output,
            } => {
                let below = self.marks(input);
                let marked = |i: usize| {
                    let mut all = projections
                        .iter()
                        .map(|p| p.get(i).and_then(|e| mark_of(e, &below)));
                    let first = all.next()??;
                    all.all(|m| m == Some(first)).then_some(first)
                };
                let marks = output.iter().enumerate().filter_map(|(i, c)| {
                    marked(i).map(|(delay_ms, kind)| Mark {
                        id: c.id,
                        delay_ms,
                        kind,
                    })
                });
                Rc::new(marks.collect())
            }
            PlanNode::Generate {
                input, arg, output, ..
            } => {
                let below = self.marks(input);
                let mut marks = below.to_vec();
                // Exploding the windows of the event time gives its window; no other generated column is marked.
                if let Some((delay_ms, Kind::Windows)) = mark_of(arg, &below) {
                    marks.extend(output.iter().map(|c| Mark {
                        id: c.id,
                        delay_ms,
                        kind: Kind::EventTime,
                    }));
                }
                restrict(p, marks)
            }
            PlanNode::Shift { input, offset } => {
                let below = self.marks(input);
                let shifted = below.iter().filter_map(|m| {
                    Some(Mark {
                        id: AttrId(m.id.0.checked_add(*offset)?),
                        ..*m
                    })
                });
                Rc::new(shifted.collect())
            }
            PlanNode::CteRef(r) => {
                let def = ctes.iter().rev().find(|d| {
                    d.resolved_output()
                        .is_some_and(|out| out.iter().map(|c| &c.id).eq(&r.source))
                });
                let Some(def) = def else {
                    return Marks::default();
                };
                let below = self.marks(def);
                let marks = r.source.iter().zip(&r.output).filter_map(|(from, to)| {
                    let m = below.iter().find(|m| m.id == *from)?;
                    Some(Mark { id: to.id, ..*m })
                });
                Rc::new(marks.collect())
            }
            // The columns of a union are its first input's (Spark's `Union.mergeChildOutputs` keeps their metadata).
            PlanNode::Union { inputs, .. } => {
                inputs.first().map(|i| self.marks(i)).unwrap_or_default()
            }
            PlanNode::SetOp { left, .. } => self.marks(left),
            // A join, a relation without inputs, and every node with a new output: what still is a column of an input.
            _ => {
                let mut marks = Vec::new();
                p.for_each_child(&mut |c| marks.extend(self.marks(c).iter().copied()));
                restrict(p, marks)
            }
        }
    }
}

/// Those of `marks` whose column `p` still outputs.
fn restrict(p: &LogicalPlan, mut marks: Vec<Mark>) -> Marks {
    if !marks.is_empty() {
        let out = p.resolved_output().unwrap_or_default();
        marks.retain(|m| out.iter().any(|c| c.id == m.id));
    }
    Rc::new(marks)
}

/// The marks of a select list over an input with the marks `below`.
fn outputs(exprs: &[std::sync::Arc<Expr>], below: &[Mark]) -> Marks {
    if below.is_empty() {
        return Marks::default();
    }
    Rc::new(exprs.iter().filter_map(|e| output(e, below)).collect())
}

/// The mark of the output column the select item `e` makes.
fn output(e: &Expr, below: &[Mark]) -> Option<Mark> {
    let ExprNode::Resolved(r) = &e.node else {
        return None;
    };
    let id = match r {
        ResolvedExpr::Column(c) => c.id,
        ResolvedExpr::Alias { output, .. } => output.id,
        _ => return None,
    };
    mark_of(e, below).map(|(delay_ms, kind)| Mark { id, delay_ms, kind })
}

/// The mark of the value of `e` over an input with the marks `below`: a marked column under any aliases, or one of the
/// calls the analyzer writes for `window`, `window_time` and `session_window` over one.
fn mark_of(e: &Expr, below: &[Mark]) -> Option<(i64, Kind)> {
    if below.is_empty() {
        return None;
    }
    let mut e = e;
    loop {
        match &e.node {
            ExprNode::Resolved(
                ResolvedExpr::Alias { expr, .. } | ResolvedExpr::EvalMode { expr, .. },
            ) => e = expr,
            ExprNode::Resolved(ResolvedExpr::Column(c)) => {
                return below
                    .iter()
                    .find(|m| m.id == c.id)
                    .map(|m| (m.delay_ms, m.kind));
            }
            ExprNode::Resolved(ResolvedExpr::Function(f)) => return call_mark(f, below),
            // The step of `session_window` that gives each row the start of its session.
            ExprNode::Window(w) => {
                let ExprNode::Resolved(ResolvedExpr::Function(f)) = &w.function.node else {
                    return None;
                };
                let (name, [arg]) = (builtin(f), f.args.as_slice()) else {
                    return None;
                };
                return match mark_of(arg, below) {
                    Some((delay, Kind::SessionTime)) if name == "min" => {
                        Some((delay, Kind::SessionStart))
                    }
                    _ => None,
                };
            }
            _ => return None,
        }
    }
}

fn call_mark(f: &ResolvedFunction, below: &[Mark]) -> Option<(i64, Kind)> {
    let arg = |i: usize| f.args.get(i).and_then(|a| mark_of(a, below));
    match (builtin(f), arg(0)) {
        ("__time_windows", Some((d, Kind::EventTime))) => Some((d, Kind::Windows)),
        ("__window_time", Some((d, Kind::EventTime))) => Some((d, Kind::EventTime)),
        ("__session_time", Some((d, Kind::EventTime))) => Some((d, Kind::SessionTime)),
        ("named_struct", None)
            if matches!(
                f.args.first().map(|a| &a.node),
                Some(ExprNode::Literal(Literal::String(s))) if s == "start"
            ) =>
        {
            match arg(1) {
                Some((d, Kind::SessionStart | Kind::SessionTime)) => Some((d, Kind::EventTime)),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The name of a built-in; empty for a user's function, which may have any name.
fn builtin(f: &ResolvedFunction) -> &str {
    match f.id {
        FunctionId::Udf { .. } => "",
        _ => f.id.name(),
    }
}
