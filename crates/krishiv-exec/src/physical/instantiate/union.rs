// SPDX-License-Identifier: Apache-2.0
//! The instantiation of a [`PhysNode::Union`](crate::physical::PhysNode::Union): every input
//! built, their columns compared by physical type, and an input whose fields differ from the
//! first only in labels relabelled to the union's (`UnionRelabel`).

use std::sync::Arc;

use arrow_schema::SchemaRef;

use super::{Built, Instantiation, operator};
use crate::error::{Result, internal};
use crate::operator::Operator;
use crate::operators::union::UnionRelabel;
use crate::physical::PhysNode;
use crate::planner::nodes::FanInNode;

/// The operator that gives a union's input with the columns of `input` the labels of `union`, the columns of its
/// first input; `None` when they have the same.
///
/// # Errors
/// `INTERNAL_ERROR` when the two differ in more than labels.
pub fn union_relabel(union: &SchemaRef, input: &SchemaRef) -> Result<Option<Arc<dyn Operator>>> {
    if !crate::physical::same_columns(union, input) {
        return Err(internal(crate::physical::union_mismatch(union, input)));
    }
    Ok((union.fields() != input.fields())
        .then(|| UnionRelabel::new(Arc::clone(union)) as Arc<dyn Operator>))
}

impl Instantiation<'_> {
    /// A [`PhysNode::Union`] of `inputs`: one fan-in over the built inputs, with the first
    /// input's schema.
    pub(super) fn union(&mut self, inputs: &[PhysNode]) -> Result<Built> {
        let mut nodes = Vec::with_capacity(inputs.len());
        let mut schema: Option<SchemaRef> = None;
        for i in inputs {
            let mut built = self.node(i)?;
            match &schema {
                None => schema = Some(Arc::clone(&built.schema)),
                Some(s) => {
                    if let Some(relabel) = union_relabel(s, &built.schema)? {
                        built = operator(built, relabel);
                    }
                }
            }
            nodes.push(built.node);
        }
        Ok(Built {
            schema: schema.ok_or_else(|| internal("a union without inputs".to_owned()))?,
            node: Arc::new(FanInNode { inputs: nodes }),
        })
    }
}
