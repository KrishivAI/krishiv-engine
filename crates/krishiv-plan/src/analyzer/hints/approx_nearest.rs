// SPDX-License-Identifier: Apache-2.0
//! The `APPROX_NEAREST(<table>[, recall])` hint (ADR 0047): the scans of the
//! named relations may answer a nearest-neighbour top-k from an approximate
//! index. It is Krishiv's own hint, spelled like Spark's join hints.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_common::error::FailedToParseTooComplex;
use krishiv_common::stack::{STEP, on_big_stack};

use super::{AnalysisError, Hints, R, alias_parts, bad_parameter, relation_name};
use crate::analyzer::bind::addr;
use crate::plan::{ApproxNearest, Scan};
use crate::{Expr, ExprNode, Literal, LogicalPlan, PlanNode, ReadSource};

/// The hint's name; matched without regard to case.
pub(super) const NAME: &str = "APPROX_NEAREST";

impl Hints {
    /// `input` with the scans `params` name marked. Without a name (as in
    /// `df.hint("approx_nearest")`) every scan of `input` is.
    pub(super) fn approx_nearest(
        &mut self,
        input: &Arc<LogicalPlan>,
        params: &[Arc<Expr>],
        shown: &str,
    ) -> R<Arc<LogicalPlan>> {
        let (names, hint) = match params.split_last() {
            Some((last, names)) => match number(last) {
                Some(recall) => (names, ApproxNearest::with_recall(recall)),
                None => (params, Some(ApproxNearest::default())),
            },
            None => (params, Some(ApproxNearest::default())),
        };
        let names = names
            .iter()
            .map(|e| relation_name(e).ok_or_else(|| bad_parameter(e)))
            .collect::<R<Vec<_>>>()?;
        let Some(hint) = hint else {
            self.warnings.push(format!(
                "Hint {shown} has no effect: the recall must be greater than 0 and at most 1."
            ));
            return Ok(Arc::clone(input));
        };
        let mut marker = Marker {
            hint,
            done: HashMap::new(),
            depth: 0,
            ctes: Vec::new(),
            too_deep: false,
            named_done: HashMap::new(),
        };
        let mut matched = vec![false; names.len()];
        let out = if names.is_empty() {
            marker.scans(input)
        } else {
            self.named(input, &names, &mut matched, &mut marker, 0)
        };
        if marker.too_deep {
            return Err(AnalysisError::new(FailedToParseTooComplex {}, input.origin));
        }
        for cte in marker.ctes {
            self.warnings.push(format!(
                "Hint {shown} has no effect on '{cte}': give the hint inside its WITH query."
            ));
        }
        for (n, m) in names.iter().zip(matched) {
            if !m {
                self.warnings.push(format!(
                    "Count not find relation '{}' specified in hint '{shown}'.",
                    n.join(".")
                ));
            }
        }
        Ok(out)
    }

    /// `p` with the scans of the relations `names` match marked.
    fn named(
        &self,
        p: &Arc<LogicalPlan>,
        names: &[Vec<String>],
        matched: &mut [bool],
        marker: &mut Marker,
        depth: usize,
    ) -> Arc<LogicalPlan> {
        // A shared subtree is walked once: nested self-joins double the paths to it.
        if let Some((_, out)) = marker.named_done.get(&addr(&**p)) {
            return Arc::clone(out);
        }
        let depth = depth + 1;
        let out = if depth.is_multiple_of(STEP) {
            on_big_stack(|| self.named_here(p, names, matched, marker, depth)).unwrap_or_else(
                || {
                    marker.too_deep = true;
                    Arc::clone(p)
                },
            )
        } else {
            self.named_here(p, names, matched, marker, depth)
        };
        marker
            .named_done
            .insert(addr(&**p), (Arc::clone(p), Arc::clone(&out)));
        out
    }

    fn named_here(
        &self,
        p: &Arc<LogicalPlan>,
        names: &[Vec<String>],
        matched: &mut [bool],
        marker: &mut Marker,
        depth: usize,
    ) -> Arc<LogicalPlan> {
        let ident = match &p.node {
            PlanNode::SubqueryAlias { alias, .. } => alias_parts(alias),
            PlanNode::Scan(s) => match &s.source {
                ReadSource::Table { name, .. } => name.clone(),
                // Neither a file read nor a local relation has a table name.
                ReadSource::Files { .. } | ReadSource::Local(_) | ReadSource::Connector { .. } => {
                    Vec::new()
                }
            },
            PlanNode::CteRef(r) => vec![r.name.clone()],
            PlanNode::WithCte { .. } => return Arc::clone(p),
            _ => {
                return Arc::clone(p)
                    .map_children(|c| {
                        Ok::<_, Infallible>(self.named(&c, names, matched, marker, depth))
                    })
                    .unwrap_or_else(|never| match never {});
            }
        };
        if self.mark(&ident, names, matched) {
            marker.scans(p)
        } else {
            Arc::clone(p)
        }
    }
}

/// Marks every scan of a subtree, each shared node once.
struct Marker {
    hint: ApproxNearest,
    done: HashMap<usize, (Arc<LogicalPlan>, Arc<LogicalPlan>)>,
    depth: usize,
    /// The `WITH` definitions reached by reference, which stay as they are.
    ctes: Vec<String>,
    /// Whether no thread could start to go deeper.
    too_deep: bool,
    /// The nodes the walk for named relations has left, by address, with what became of them.
    named_done: HashMap<usize, (Arc<LogicalPlan>, Arc<LogicalPlan>)>,
}

impl Marker {
    fn scans(&mut self, p: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        if let Some((_, out)) = self.done.get(&addr(&**p)) {
            return Arc::clone(out);
        }
        self.depth += 1;
        let out = if self.depth.is_multiple_of(STEP) {
            // Without a thread to go deeper, the rest stays exact.
            on_big_stack(|| self.scans_here(p)).unwrap_or_else(|| Arc::clone(p))
        } else {
            self.scans_here(p)
        };
        self.depth -= 1;
        self.done
            .insert(addr(&**p), (Arc::clone(p), Arc::clone(&out)));
        out
    }

    fn scans_here(&mut self, p: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        match &p.node {
            PlanNode::Scan(s) => Arc::new(
                LogicalPlan::new(PlanNode::Scan(Scan {
                    approx_nearest: Some(self.hint),
                    ..s.clone()
                }))
                .with_origin(p.origin),
            ),
            PlanNode::CteRef(r) => {
                if !self.ctes.contains(&r.name) {
                    self.ctes.push(r.name.clone());
                }
                Arc::clone(p)
            }
            _ => Arc::clone(p)
                .map_children(|c| Ok::<_, Infallible>(self.scans(&c)))
                .unwrap_or_else(|never| match never {}),
        }
    }
}

/// The value of a numeric literal: the hint's recall.
#[expect(
    clippy::cast_precision_loss,
    reason = "a recall is a fraction of a few digits"
)]
fn number(e: &Expr) -> Option<f64> {
    let ExprNode::Literal(l) = &e.node else {
        return None;
    };
    match l {
        Literal::Integer(v) => Some(f64::from(*v)),
        Literal::Long(v) => Some(*v as f64),
        Literal::Float(v) => Some(f64::from(*v)),
        Literal::Double(v) => Some(*v),
        Literal::Decimal {
            unscaled,
            data_type,
        } => Some(*unscaled as f64 / 10f64.powi(i32::from(data_type.scale()))),
        _ => None,
    }
}
