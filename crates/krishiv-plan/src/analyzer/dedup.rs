// SPDX-License-Identifier: Apache-2.0
//! Resolves `dropDuplicates` and `dropDuplicatesWithinWatermark` over a stream into [`PlanNode::StreamDeduplicate`]:
//! Spark's `ResolveDeduplicate`, whose keys are every column with a given name.

use std::sync::Arc;

use krishiv_common::error::UnresolvedColumnAmongFieldNames;

use super::AnalysisError;
use super::ops::col_expr;
use super::resolve::{Env, Rel, Resolver};
use super::setops::no_map_columns;
use crate::{BoundColumn, Expr, LogicalPlan, Origin, PlanNode};

const OPERATOR: &str = "Deduplicate";

/// The columns of `c` named by `names`, each once, in the order of the names. A name takes every column that has it,
/// so the two sides of a join are both keys.
pub(super) fn dedup_keys(
    c: &Rel,
    names: &[String],
    case_sensitive: bool,
    origin: Origin,
) -> Result<Vec<BoundColumn>, AnalysisError> {
    let mut keys: Vec<BoundColumn> = Vec::new();
    for name in names {
        let mut found = false;
        for a in c.out.iter() {
            if super::bind::same(&a.col.name, name, case_sensitive) {
                found = true;
                if !keys.iter().any(|k| k.id == a.col.id) {
                    keys.push(a.col.clone());
                }
            }
        }
        if !found {
            let fields: Vec<&str> = c.out.iter().map(|a| a.col.name.as_str()).collect();
            return Err(AnalysisError::new(
                UnresolvedColumnAmongFieldNames {
                    col_name: name.clone(),
                    field_names: fields.join(", "),
                },
                origin,
            ));
        }
    }
    Ok(keys)
}

/// Every column of `c`: the keys when no name is given.
pub(super) fn all_columns(c: &Rel) -> Vec<BoundColumn> {
    c.out.iter().map(|a| a.col.clone()).collect()
}

impl Resolver<'_> {
    /// The first row of each of `keys` over `c`. Spark refuses a map in the keys of the plain form only.
    pub(super) fn stream_dedup_rel(
        &mut self,
        origin: Origin,
        c: &Rel,
        keys: &[BoundColumn],
        within_watermark: bool,
    ) -> Result<Rel, AnalysisError> {
        if !within_watermark {
            no_map_columns(&keys.iter(), origin)?;
        }
        let keys = keys.iter().map(|k| col_expr(k, Origin::UNKNOWN)).collect();
        Ok(self.dedup_node(origin, c, keys, within_watermark))
    }

    /// A [`PlanNode::StreamDeduplicate`] analyzed again.
    pub(super) fn stream_deduplicate(
        &mut self,
        p: &LogicalPlan,
        input: &Arc<LogicalPlan>,
        keys: &[Arc<Expr>],
        within_watermark: bool,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let c = self.child(input, env)?;
        let mut bound = Vec::with_capacity(keys.len());
        for k in keys {
            let b = self.bind(k, &Self::cx(&c.out, &[&c], env, OPERATOR))?;
            bound.push(Arc::clone(&b.expr));
        }
        Ok(self.dedup_node(p.origin, &c, bound, within_watermark))
    }

    fn dedup_node(
        &mut self,
        origin: Origin,
        c: &Rel,
        keys: Vec<Arc<Expr>>,
        within_watermark: bool,
    ) -> Rel {
        let node = PlanNode::StreamDeduplicate {
            input: Arc::clone(&c.plan),
            keys,
            within_watermark,
        };
        let mut r = self.make(origin, node, c.out.to_vec(), &[c]);
        r.hidden = Arc::clone(&c.hidden);
        r
    }
}
