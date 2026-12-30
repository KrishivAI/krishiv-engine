// SPDX-License-Identifier: Apache-2.0
//! What the rows and columns of a streaming query are, as hashes: the lineage and detail that a
//! checkpoint keeps of each stateful operator (D1, `plan_check.rs`).
//!
//! A column's hash follows it from its source through the projections, so an operator's hashes do
//! not depend on column order, on names, on columns nothing reads or on attribute ids. The hashes
//! are stored: a change of what is written here needs a new
//! [`LINEAGE_VERSION`](crate::plan_check::LINEAGE_VERSION). `definition/tests.rs` pins values.

use std::collections::HashMap;

use arrow_schema::Schema;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::physical::{AggregatePlan, PhysNode, ProjectItemPlan};
use krishiv_plan::{AttrId, DefinitionHasher, Expr};
use krishiv_types::DataType;
use krishiv_types::stream::SourceId;

use crate::plan_check::OperatorHashes;

/// What a stage's rows are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Definition {
    /// Which rows: the source and every filter and stateful operator since.
    rows: u128,
    /// What each column holds.
    columns: Vec<u128>,
}

impl Definition {
    /// The rows of the source `id`, read as the columns of `schema`.
    pub(crate) fn source(id: SourceId, schema: &Schema) -> Result<Self, KrishivError> {
        let id = u64::from(id.0);
        let columns = (schema.fields().iter())
            .map(|field| {
                Ok(DefinitionHasher::new("source-column")
                    .number(id)
                    .bytes(field.name().as_bytes())
                    .data_type(&DataType::from_arrow_field(field)?)
                    .finish())
            })
            .collect::<Result<_, KrishivError>>()?;
        Ok(Self {
            rows: DefinitionHasher::new("source").number(id).finish(),
            columns,
        })
    }

    /// The rows after the filters and projections from `top` down to the first other node, whose
    /// rows `self` is.
    pub(crate) fn above(&self, top: &PhysNode) -> Result<Self, KrishivError> {
        let mut nodes = Vec::new();
        let mut node = top;
        while let PhysNode::Filter { input, .. } | PhysNode::Project { input, .. } = node {
            nodes.push(node);
            node = input;
        }
        let mut below = self.clone();
        for node in nodes.into_iter().rev() {
            match node {
                PhysNode::Filter {
                    layout, predicate, ..
                } => {
                    let kept = expr_hash(predicate, &below.by_id(layout)?)?;
                    below.rows = DefinitionHasher::new("filter")
                        .hash(below.rows)
                        .hash(kept)
                        .finish();
                }
                PhysNode::Project { layout, items, .. } => {
                    let by_id = below.by_id(layout)?;
                    below.columns = (items.iter())
                        .map(|item| match item {
                            ProjectItemPlan::Column { index, .. } => below.column(*index),
                            ProjectItemPlan::Expr { expr, .. } => expr_hash(expr, &by_id),
                            ProjectItemPlan::NullOf { index, .. } => {
                                Ok(DefinitionHasher::new("null-of")
                                    .hash(below.column(*index)?)
                                    .finish())
                            }
                        })
                        .collect::<Result<_, _>>()?;
                }
                _ => {}
            }
        }
        Ok(below)
    }

    /// The hashes of the aggregate `plan` over these rows, and its own rows: the keys, then the
    /// aggregates. The session's settings are in neither hash.
    pub(crate) fn aggregate(
        &self,
        plan: &AggregatePlan,
    ) -> Result<(OperatorHashes, Self), KrishivError> {
        let keys = (plan.group_by.iter())
            .map(|&at| self.column(at))
            .collect::<Result<Vec<_>, _>>()?;
        let mut lineage = DefinitionHasher::new("aggregate")
            .hash(self.rows)
            .number(keys.len() as u64);
        for key in &keys {
            lineage = lineage.hash(*key);
        }
        let lineage = lineage.finish();

        let calls = (plan.aggregates.iter().enumerate())
            .map(|(at, call)| {
                let distinct = plan.distinct.get(at).is_some_and(|d| *d);
                let function = krishiv_plan_codec::aggregate_definition(call).map_err(|e| {
                    e.krishiv_error()
                        .unwrap_or_else(|| internal(&format!("an aggregate: {e}")))
                })?;
                let mut hasher = DefinitionHasher::new("aggregate-call")
                    .bytes(&function)
                    .number(u64::from(distinct))
                    .number(call.args.len() as u64);
                for &at in &call.args {
                    hasher = hasher.hash(self.column(at)?);
                }
                if let Some(at) = call.mask {
                    hasher = hasher.hash(self.column(at)?);
                }
                Ok(hasher.finish())
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let mut detail = DefinitionHasher::new("aggregate-calls").number(calls.len() as u64);
        for call in &calls {
            detail = detail.hash(*call);
        }
        let hashes = OperatorHashes {
            lineage: low(lineage),
            detail: low(detail.finish()),
        };

        // A result holds its call over the rows of this operator.
        let results = calls.iter().map(|call| {
            DefinitionHasher::new("aggregate-result")
                .hash(lineage)
                .hash(*call)
                .finish()
        });
        let columns = keys.iter().copied().chain(results).collect();
        let rows = lineage;
        Ok((hashes, Self { rows, columns }))
    }

    fn column(&self, at: usize) -> Result<u128, KrishivError> {
        (self.columns.get(at).copied())
            .ok_or_else(|| internal(&format!("column {at} of a streaming operator's input")))
    }

    fn by_id(&self, layout: &[AttrId]) -> Result<HashMap<AttrId, u128>, KrishivError> {
        if layout.len() != self.columns.len() {
            return Err(internal(&format!(
                "{} columns for the {} of a streaming operator's input",
                layout.len(),
                self.columns.len()
            )));
        }
        Ok((layout.iter().copied())
            .zip(self.columns.iter().copied())
            .collect())
    }
}

/// The hash of `e` over `columns`.
fn expr_hash(e: &Expr, columns: &HashMap<AttrId, u128>) -> Result<u128, KrishivError> {
    DefinitionHasher::expr(e, columns)
        .ok_or_else(|| internal("an expression over a column its input lacks"))
}

/// The 64 bits a checkpoint stores.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a hash cut to the stored width"
)]
fn low(hash: u128) -> u64 {
    hash as u64
}

fn internal(what: &str) -> KrishivError {
    let message = format!("the definition of a streaming query: {what}");
    InternalError { message }.into()
}

#[cfg(test)]
mod tests;
