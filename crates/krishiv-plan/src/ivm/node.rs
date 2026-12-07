// SPDX-License-Identifier: Apache-2.0
//! The logical IVM plan: ΔQ, the weighted change plan one incremental refresh runs (design
//! `0.4-M1-incrementalization.md` §1-§2).
//!
//! An [`IvmPlan`] is its own tree, not a set of new [`crate::PlanNode`] variants: every node names the analysed
//! relation it maintains (`of`, which gives its output schema and expressions) and the Δ plans of its inputs. The
//! batch planner, the analyzer and the optimizer passes never see it; `incrementalize` (krishiv-optimizer) builds it
//! and the krishiv-stream operators run it.
//!
//! Operator ids are pre-order positions ([`IvmPlan::operator_ids`]); a plan is rebuilt only from a changed definition,
//! which refreshes fully into a new checkpoint root, so the ids never have to survive a change of shape.

use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError};

use crate::display::NodeLine;
use crate::ivm::reason::RecomputeCause;
use crate::{Expr, LogicalPlan, PlanNode, TableVersion};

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
    /// Recomputes every touched group from its stored input multiset; `of` is the analysed aggregate.
    RecomputeGroups(RecomputeCause),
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
            Self::Linear => "Linear",
            Self::Arrange { .. } => "Arrange",
            Self::DeltaJoin => "DeltaJoin",
            Self::IncAggregate => "IncAggregate",
            Self::IncDistinct => "IncDistinct",
            Self::RecomputeGroups(_) => "RecomputeGroups",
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
                | Self::ServeIndex { .. }
        )
    }
}

/// One node of ΔQ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IvmPlan {
    op: IvmOp,
    of: Arc<LogicalPlan>,
    inputs: Vec<IvmPlan>,
}

impl IvmPlan {
    /// A node of `op` maintaining `of` over the Δ plans `inputs`.
    ///
    /// # Errors
    /// An internal error when the shape is not one the operator takes: a `DeltaScan` of anything but a scan or with
    /// inputs, a `Linear` whose input count differs from `of`'s child count, a `DeltaJoin` with fewer than two inputs
    /// or an input that is not an `Arrange`, an aggregate operator over a non-aggregate, or a unary operator with
    /// other than one input.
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
        match &op {
            IvmOp::DeltaScan { .. } => {
                if !matches!(of.node, PlanNode::Scan(_)) || !inputs.is_empty() {
                    return Err(shape(
                        "DeltaScan maintains a scan and has no inputs".to_owned(),
                    ));
                }
            }
            IvmOp::Linear => {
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
                if !matches!(of.node, PlanNode::Join { .. }) || inputs.len() < 2 {
                    return Err(shape(
                        "DeltaJoin maintains a join of two or more inputs".to_owned(),
                    ));
                }
                if inputs
                    .iter()
                    .any(|i| !matches!(i.op, IvmOp::Arrange { .. }))
                {
                    return Err(shape("every DeltaJoin input is an Arrange"));
                }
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

    /// The operator id of every node: its pre-order position, in [`IvmPlan::walk`] order.
    #[must_use]
    pub fn operator_ids(&self) -> Vec<(u32, &Self)> {
        let mut out = Vec::new();
        self.walk(&mut |node| {
            let id = u32::try_from(out.len()).unwrap_or(u32::MAX);
            out.push((id, node));
        });
        out
    }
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
        let mut id = 0_u32;
        let mut stack: Vec<(&Self, String, String)> = vec![(self, String::new(), String::new())];
        while let Some((node, first, rest)) = stack.pop() {
            write!(f, "{first}{} #{id}", node.op.name())?;
            id = id.saturating_add(1);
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
                IvmOp::ServeIndex { pk } => write!(f, " pk={pk:?}")?,
                IvmOp::Linear | IvmOp::DeltaJoin | IvmOp::IncAggregate | IvmOp::IncDistinct => {}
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
