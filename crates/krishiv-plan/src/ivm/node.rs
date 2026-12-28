// SPDX-License-Identifier: Apache-2.0
//! The logical IVM plan: ΔQ, the weighted change plan one incremental refresh runs (design
//! `0.4-M1-incrementalization.md` §1-§2).
//!
//! An [`IvmPlan`] is its own tree, not a set of new [`crate::PlanNode`] variants: every node names the analysed
//! relation it maintains (`of`, which gives its output schema and expressions) and the Δ plans of its inputs. The
//! batch planner, the analyzer and the optimizer passes never see it; `incrementalize` (krishiv-optimizer) builds it
//! and the krishiv-stream operators run it.
//!
//! Operator ids ([`IvmPlan::operator_ids`]) are pre-order positions from 1; id 0 is reserved for the
//! [`IvmOp::ServeIndex`] slot whether the plan has one or not (design §2.1), so adding the serving index (M5) renumbers
//! nothing. A new build rebuilds the plan from an unchanged definition, so a change of shape between builds can still
//! renumber operators: the restore check refuses a renumbered plan (S0 §4) and the refresh recomputes fully with
//! `missing_operator_state` (ADR 0018 update item 5(c)).

use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError};

use crate::display::NodeLine;
use crate::ivm::reason::RecomputeCause;
use crate::{Expr, JoinKind, LogicalPlan, PlanNode, TableVersion};

/// The operator id of the [`IvmOp::ServeIndex`] slot, reserved in every plan; the other operators number from 1.
pub const SERVE_INDEX_ID: u32 = 0;

/// What one node of ΔQ does with its inputs' change batches (design §2, the operator rule table).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum IvmOp {
    /// The change feed of a source scan between two versions (Delta CDF, Iceberg diff): `(from, to]`.
    /// `from = None` reads the whole table at `to` (epoch 0); `to = None` reads up to the latest version.
    DeltaScan {
        /// The last version already folded into the view (exclusive).
        from: Option<TableVersion>,
        /// The version this refresh reads up to (inclusive).
        to: Option<TableVersion>,
    },
    /// A constant relation (`VALUES`, `range`, a `SELECT` without `FROM`, a deterministic Python table
    /// function in `FROM`; see [`is_constant_relation`]): its rows at epoch 0, an empty Δ at every
    /// later epoch.
    Constant,
    /// A stateless operator applied to its inputs' Δ unchanged: deterministic filter and project, `UNION ALL`,
    /// generate/explode, Expand, aliases. `of` is the analysed node; its children are replaced by the inputs, in order.
    Linear,
    /// Integrates its input's Δ into an arrangement keyed by `keys` (one per delta-join input).
    Arrange {
        /// The equi-join key expressions over the input's output, in the join's key order.
        keys: Vec<Arc<Expr>>,
    },
    /// The n-way inner equi-join delta rule over arranged inputs (design §2 "Delta join"); `of` is the top join of
    /// the flattened inner-join tree, the inputs are its leaves in order, each an [`IvmOp::Arrange`].
    DeltaJoin,
    /// An aggregate of invertible accumulators (COUNT, SUM, AVG over integral and decimal) emitting retract/insert
    /// pairs per touched group; `of` is the analysed aggregate.
    IncAggregate,
    /// Weight count per row, emitting on zero crossings (`SELECT DISTINCT`, `UNION`, DISTINCT aggregate arguments).
    IncDistinct,
    /// Recomputes every touched group from its stored input multiset; `of` is the analysed aggregate, or the
    /// analysed window, whose groups are its partitions (one output row per input row).
    RecomputeGroups(RecomputeCause),
    /// Keeps the rows of a global sort in order and emits the changes of the range `[offset, offset + limit)`; `of` is
    /// the analysed `Sort`, whose order the optimizer's `ivm::total_order` made total.
    TopN {
        /// The rows skipped from the start of the order.
        offset: u64,
        /// The rows kept after them; `None` keeps the rest.
        limit: Option<u64>,
    },
    /// Keeps both sides of an as-of join in match order and emits the left rows whose match changed; `of` is the
    /// analysed as-of join and the inputs are its left Δ, then its right Δ.
    DeltaAsOf,
    /// Keeps both sides of an inner or cross join with no equality key and joins each Δ with the other side; `of` is
    /// the join and the inputs are its left Δ, then its right Δ.
    DeltaThetaJoin,
    /// Keeps, per row of an outer, semi, anti or existence join's preserved side, how many rows of the other side
    /// match it, and emits a row's output when that count leaves or reaches zero; `of` is the join and the inputs
    /// are its two [`Arrange`](Self::Arrange)d sides, left then right. A join with no equality arranges both sides
    /// by no key.
    DeltaMatchJoin,
    /// Keeps the rows of each round of a recursive CTE and applies the recursive term to each
    /// round's changes; `of` is the `UnionLoop`, the inputs are the anchor's Δ, then the term's.
    DeltaLoop,
    /// The changes of the round before, read inside the recursive term; `of` is the
    /// `UnionLoopRef`, with no inputs.
    LoopDelta,
    /// Maintains a `PRIMARY KEY` MV's serving index (M5, design §2.1); reserved in M1, never built before M5.
    ServeIndex {
        /// The output columns of the key, from `IncrementalPlan::output_key()`.
        pk: Vec<usize>,
    },
}

impl IvmOp {
    /// The operator's name in `EXPLAIN INCREMENTAL` and in metrics.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::DeltaScan { .. } => "DeltaScan",
            Self::Constant => "Constant",
            Self::Linear => "Linear",
            Self::Arrange { .. } => "Arrange",
            Self::DeltaJoin => "DeltaJoin",
            Self::IncAggregate => "IncAggregate",
            Self::IncDistinct => "IncDistinct",
            Self::RecomputeGroups(_) => "RecomputeGroups",
            Self::TopN { .. } => "TopN",
            Self::DeltaAsOf => "DeltaAsOf",
            Self::DeltaThetaJoin => "DeltaThetaJoin",
            Self::DeltaMatchJoin => "DeltaMatchJoin",
            Self::DeltaLoop => "DeltaLoop",
            Self::LoopDelta => "LoopDelta",
            Self::ServeIndex { .. } => "ServeIndex",
        }
    }

    /// Whether the operator keeps state between refreshes (it owns an operator id in the checkpoint root).
    #[must_use]
    pub fn is_stateful(&self) -> bool {
        matches!(
            self,
            Self::Arrange { .. }
                | Self::IncAggregate
                | Self::IncDistinct
                | Self::RecomputeGroups(_)
                | Self::TopN { .. }
                | Self::DeltaAsOf
                | Self::DeltaThetaJoin
                | Self::DeltaMatchJoin
                | Self::DeltaLoop
                | Self::ServeIndex { .. }
        )
    }
}

/// Whether a join of `kind` is maintained by [`IvmOp::DeltaMatchJoin`]: its output depends on whether a row has a
/// match. A [`JoinKind::Single`] is not one: it raises on a second match, which a match count does not do.
#[must_use]
pub fn counts_matches(kind: JoinKind) -> bool {
    matches!(
        kind,
        JoinKind::LeftOuter
            | JoinKind::RightOuter
            | JoinKind::FullOuter
            | JoinKind::LeftSemi
            | JoinKind::LeftAnti
            | JoinKind::Existence(_)
    )
}

/// One node of ΔQ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IvmPlan {
    op: IvmOp,
    of: Arc<LogicalPlan>,
    inputs: Vec<IvmPlan>,
}

/// Whether `node` is a relation whose rows never change: it reads no table and gives the same rows every time.
///
/// A Python table function in a `FROM` is one when its handler is declared deterministic. With a `LATERAL` input or a
/// `TABLE` argument it is not: one handler instance sees many rows, so a change of one input row can change the rows
/// of the others. The arguments are expressions the caller checks as it checks any other node's.
#[must_use]
pub fn is_constant_relation(node: &PlanNode) -> bool {
    match node {
        PlanNode::OneRowRelation | PlanNode::InlineTable { .. } | PlanNode::Range { .. } => true,
        PlanNode::PythonTableFunction {
            table_arg: None,
            lateral: None,
            udf,
            ..
        } => udf.deterministic,
        _ => false,
    }
}

impl IvmPlan {
    /// A node of `op` maintaining `of` over the Δ plans `inputs`.
    ///
    /// # Errors
    /// An internal error when the shape is not one the operator takes: a `DeltaScan` of anything but a scan or with
    /// inputs, a `Constant` of anything but a constant relation or with inputs, a `Linear` over a node design §2
    /// does not call linear or whose input count differs from `of`'s child count, a `DeltaJoin` of anything but an
    /// inner or cross join, with fewer than two inputs or an input that is not an `Arrange`, an aggregate operator
    /// over a non-aggregate, a `TopN` over anything but a global sort, a `DeltaAsOf` of anything but an as-of join of
    /// two inputs, a `DeltaThetaJoin` of anything but an inner or cross join of two inputs, a
    /// `DeltaMatchJoin` of anything but an outer, semi, anti or existence join of two `Arrange` inputs, a
    /// `DeltaLoop` of anything but a recursive CTE of two inputs, a `LoopDelta` of anything but
    /// its reference or with inputs, a unary operator with other than one input, or a
    /// `ServeIndex` below another node (it is only ever the root).
    pub fn try_new(
        op: IvmOp,
        of: Arc<LogicalPlan>,
        inputs: Vec<Self>,
    ) -> Result<Self, KrishivError> {
        let unary = |what: &str| {
            if inputs.len() == 1 {
                Ok(())
            } else {
                Err(shape(format!(
                    "{what} takes one input, got {}",
                    inputs.len()
                )))
            }
        };
        if inputs
            .iter()
            .any(|i| matches!(i.op, IvmOp::ServeIndex { .. }))
        {
            return Err(shape("ServeIndex is only the root"));
        }
        match &op {
            IvmOp::Constant => {
                if !is_constant_relation(&of.node) || !inputs.is_empty() {
                    return Err(shape(
                        "Constant maintains a constant relation and has no inputs",
                    ));
                }
            }
            IvmOp::DeltaScan { .. } => {
                if !matches!(of.node, PlanNode::Scan(_)) || !inputs.is_empty() {
                    return Err(shape(
                        "DeltaScan maintains a scan and has no inputs".to_owned(),
                    ));
                }
            }
            IvmOp::Linear => {
                if !is_linear(&of.node) {
                    return Err(shape("Linear maintains a linear node (design §2)"));
                }
                let mut children = 0;
                of.for_each_child(&mut |_| children += 1);
                if children == 0 || children != inputs.len() {
                    return Err(shape(format!(
                        "Linear over a node of {children} children has {} inputs",
                        inputs.len()
                    )));
                }
            }
            IvmOp::DeltaJoin => {
                if !matches!(
                    of.node,
                    PlanNode::Join {
                        kind: JoinKind::Inner | JoinKind::Cross,
                        ..
                    }
                ) || inputs.len() < 2
                {
                    return Err(shape(
                        "DeltaJoin maintains an inner join of two or more inputs".to_owned(),
                    ));
                }
                if inputs
                    .iter()
                    .any(|i| !matches!(i.op, IvmOp::Arrange { .. }))
                {
                    return Err(shape("every DeltaJoin input is an Arrange"));
                }
            }
            IvmOp::TopN { .. } => {
                if !matches!(of.node, PlanNode::Sort { global: true, .. }) {
                    return Err(shape("TopN maintains a global sort"));
                }
                unary(op.name())?;
            }
            IvmOp::DeltaAsOf => {
                if !matches!(of.node, PlanNode::AsOfJoin { .. }) || inputs.len() != 2 {
                    return Err(shape("DeltaAsOf maintains an as-of join of two inputs"));
                }
            }
            IvmOp::DeltaThetaJoin => {
                let inner = matches!(
                    of.node,
                    PlanNode::Join {
                        kind: JoinKind::Inner | JoinKind::Cross,
                        ..
                    }
                );
                if !inner || inputs.len() != 2 {
                    return Err(shape(
                        "DeltaThetaJoin maintains an inner or cross join of two inputs",
                    ));
                }
            }
            IvmOp::DeltaMatchJoin => {
                let counted =
                    matches!(&of.node, PlanNode::Join { kind, .. } if counts_matches(*kind));
                if !counted || inputs.len() != 2 {
                    return Err(shape(
                        "DeltaMatchJoin maintains an outer, semi, anti or existence join of two inputs",
                    ));
                }
                if inputs
                    .iter()
                    .any(|i| !matches!(i.op, IvmOp::Arrange { .. }))
                {
                    return Err(shape("every DeltaMatchJoin input is an Arrange"));
                }
            }
            IvmOp::DeltaLoop => {
                if !matches!(of.node, PlanNode::UnionLoop { .. }) || inputs.len() != 2 {
                    return Err(shape("DeltaLoop maintains a recursive CTE of two inputs"));
                }
            }
            IvmOp::LoopDelta => {
                if !matches!(of.node, PlanNode::UnionLoopRef { .. }) || !inputs.is_empty() {
                    return Err(shape(
                        "LoopDelta reads a recursive CTE's reference and has no inputs",
                    ));
                }
            }
            IvmOp::RecomputeGroups(RecomputeCause::WindowPartition) => {
                if !matches!(of.node, PlanNode::Window { .. }) {
                    return Err(shape("a window_partition recompute maintains a window"));
                }
                unary(op.name())?;
            }
            IvmOp::RecomputeGroups(RecomputeCause::GroupedMap) => {
                if !matches!(of.node, PlanNode::GroupMap { .. }) {
                    return Err(shape("a grouped_map recompute maintains a grouped map"));
                }
                unary(op.name())?;
            }
            IvmOp::IncAggregate | IvmOp::RecomputeGroups(_) => {
                if !matches!(of.node, PlanNode::Aggregate { .. }) {
                    return Err(shape(format!("{} maintains an aggregate", op.name())));
                }
                unary(op.name())?;
            }
            IvmOp::Arrange { .. } | IvmOp::IncDistinct | IvmOp::ServeIndex { .. } => {
                unary(op.name())?;
            }
        }
        Ok(Self { op, of, inputs })
    }

    /// What this node does.
    #[must_use]
    pub const fn op(&self) -> &IvmOp {
        &self.op
    }

    /// The analysed relation this node maintains.
    #[must_use]
    pub const fn of(&self) -> &Arc<LogicalPlan> {
        &self.of
    }

    /// The Δ plans of the inputs, in order.
    #[must_use]
    pub fn inputs(&self) -> &[Self] {
        &self.inputs
    }

    /// Every node in pre-order (a node before its inputs, inputs left to right), without recursion.
    pub fn walk<'a>(&'a self, f: &mut impl FnMut(&'a Self)) {
        let mut stack = vec![self];
        while let Some(node) = stack.pop() {
            f(node);
            stack.extend(node.inputs.iter().rev());
        }
    }

    /// The operator id of every node, in [`IvmPlan::walk`] order: [`SERVE_INDEX_ID`] for the `ServeIndex` slot, else
    /// the node's pre-order position among the other nodes, from 1.
    ///
    /// # Errors
    /// An internal error for a plan of more than `u32::MAX - 1` nodes.
    pub fn operator_ids(&self) -> Result<Vec<(u32, &Self)>, KrishivError> {
        let mut out = Vec::new();
        let mut ids = Ids::default();
        let mut overflow = false;
        self.walk(&mut |node| match ids.next(node) {
            Some(id) => out.push((id, node)),
            None => overflow = true,
        });
        if overflow {
            return Err(shape("more operators than ids"));
        }
        Ok(out)
    }
}

/// Hands out operator ids in pre-order: `SERVE_INDEX_ID` to the `ServeIndex` slot, the others from 1.
#[derive(Default)]
struct Ids {
    last: u32,
}

impl Ids {
    fn next(&mut self, node: &IvmPlan) -> Option<u32> {
        if matches!(node.op, IvmOp::ServeIndex { .. }) {
            return Some(SERVE_INDEX_ID);
        }
        self.last = self.last.checked_add(1)?;
        Some(self.last)
    }
}

/// Whether design §2 maintains `node` by applying it to its inputs' Δ unchanged, as an [`IvmOp::Linear`] (a sort
/// without a limit is dropped: a table has no order).
#[must_use]
pub fn is_linear(node: &PlanNode) -> bool {
    matches!(
        node,
        PlanNode::Filter { .. }
            | PlanNode::Project { .. }
            | PlanNode::Union { .. }
            | PlanNode::Generate { .. }
            | PlanNode::Expand { .. }
            | PlanNode::ReplicateRows { .. }
            | PlanNode::Sort { .. }
            | PlanNode::SubqueryAlias { .. }
            | PlanNode::Shift { .. }
            | PlanNode::Hint { .. }
            | PlanNode::JoinHint { .. }
            | PlanNode::ColumnNames { .. }
            | PlanNode::Repartition { .. }
            | PlanNode::SecurityBarrier { .. }
    )
}

fn shape(message: impl fmt::Display) -> KrishivError {
    InternalError {
        message: format!("IVM plan shape: {message}"),
    }
    .into()
}

/// The plan as `EXPLAIN INCREMENTAL` prints it: one line per node, `<op> #<id>[ <args>]: <the maintained node>`,
/// inputs below on the same rails as the batch plan printer.
impl Display for IvmPlan {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut ids = Ids::default();
        let mut stack: Vec<(&Self, String, String)> = vec![(self, String::new(), String::new())];
        while let Some((node, first, rest)) = stack.pop() {
            let id = ids.next(node).ok_or(fmt::Error)?;
            write!(f, "{first}{} #{id}", node.op.name())?;
            match &node.op {
                IvmOp::DeltaScan { from, to } => {
                    let v = |v: &Option<TableVersion>| {
                        v.map_or_else(|| "-".to_owned(), |v| v.0.to_string())
                    };
                    write!(f, " ({}, {}]", v(from), v(to))?;
                }
                IvmOp::Arrange { keys } => {
                    f.write_str(" [")?;
                    for (i, k) in keys.iter().enumerate() {
                        write!(f, "{}{k}", if i == 0 { "" } else { ", " })?;
                    }
                    f.write_str("]")?;
                }
                IvmOp::RecomputeGroups(cause) => write!(f, " ({})", cause.as_str())?,
                IvmOp::TopN { offset, limit } => {
                    write!(f, " offset={offset}")?;
                    if let Some(limit) = limit {
                        write!(f, " limit={limit}")?;
                    }
                }
                IvmOp::ServeIndex { pk } => write!(f, " pk={pk:?}")?,
                IvmOp::Constant
                | IvmOp::Linear
                | IvmOp::DeltaJoin
                | IvmOp::DeltaAsOf
                | IvmOp::DeltaThetaJoin
                | IvmOp::DeltaMatchJoin
                | IvmOp::DeltaLoop
                | IvmOp::LoopDelta
                | IvmOp::IncAggregate
                | IvmOp::IncDistinct => {}
            }
            writeln!(f, ": {}", NodeLine(&node.of))?;
            let last = node.inputs.len().saturating_sub(1);
            for (i, input) in node.inputs.iter().enumerate().rev() {
                let (head, tail) = if i == last {
                    ("+- ", "   ")
                } else {
                    (":- ", ":  ")
                };
                stack.push((input, format!("{rest}{head}"), format!("{rest}{tail}")));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
