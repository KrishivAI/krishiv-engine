// SPDX-License-Identifier: Apache-2.0
//! What the state of a recursive CTE means: the rows per level, and the rows each join of its term keeps.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_exec::Result;
use krishiv_exec::ivm::arrangement::{Arrangement, JoinKey};
use krishiv_exec::physical::{
    PhysNode, StreamDeltaJoinPlan, StreamDeltaLoopPlan, change_operators_over,
};
use krishiv_plan::DefinitionHasher;
use krishiv_types::{DataType, StructField};

use super::{Input, Rows, all, descriptor, fields, internal, join, schemas};
use crate::delta_loop::lower::loop_schema;
use crate::delta_loop::{LEVELS, join_state};
use crate::ivm::{IvmEnv, joined_schema};
use crate::plan_check::{OperatorDescriptor, OperatorKind, StateSchemas};

/// The descriptor of a recursive CTE and the rows it returns. Its lineage has the inputs in their order and the
/// joins of the term in the order the operator numbers them, which names their states. The bounds of the recursion
/// are no part: they only decide when it is refused.
///
/// # Errors
/// An internal error when the recursive term is not one that [`delta_loop_spec`](crate::delta_loop::lower::delta_loop_spec)
/// takes; those of compiling its expressions.
pub(in crate::refresh) fn describe_loop(
    plan: &StreamDeltaLoopPlan,
    inputs: &[Input],
    env: &IvmEnv<'_>,
) -> Result<(OperatorDescriptor, Rows)> {
    let read: Vec<SchemaRef> = (inputs.iter())
        .map(|input| Arc::clone(&input.schema))
        .collect();
    let schema = loop_schema(plan, &read)?;
    let anchor = inputs
        .first()
        .ok_or_else(|| internal("a refresh's recursion has no anchor"))?;
    let level = all(
        DefinitionHasher::new("loop-level").hash(anchor.rows.rows),
        &anchor.rows.columns,
    )
    .finish();
    let columns = (0_u64..)
        .zip(&anchor.rows.columns)
        .map(|(at, _)| {
            DefinitionHasher::new("loop-column")
                .hash(level)
                .number(at)
                .finish()
        })
        .collect();
    let mut term = Term {
        plan,
        inputs,
        level: Input {
            rows: Rows {
                rows: level,
                columns,
            },
            schema,
        },
        env,
        joins: Vec::new(),
        states: BTreeMap::new(),
    };
    let result = term.node(&plan.term)?;
    let Term {
        joins, mut states, ..
    } = term;
    states.insert(
        LEVELS.to_owned(),
        schemas(
            vec![StructField::new("level", DataType::Integer, false)],
            vec![StructField::new("rows", DataType::Long, false)],
        ),
    );

    let mut lineage = DefinitionHasher::new("loop").number(inputs.len() as u64);
    for input in inputs {
        lineage = all(lineage.hash(input.rows.rows), &input.rows.columns);
    }
    let lineage = all(lineage.number(joins.len() as u64), &joins).finish();
    let detail = all(
        DefinitionHasher::new("loop-term").hash(result.rows.rows),
        &result.rows.columns,
    )
    .finish();
    let rows = DefinitionHasher::new("loop-rows")
        .hash(lineage)
        .hash(detail)
        .finish();
    let columns = (0_u64..)
        .zip(&plan.layout)
        .map(|(at, _)| {
            DefinitionHasher::new("loop-column")
                .hash(rows)
                .number(at)
                .finish()
        })
        .collect();
    let kind = OperatorKind::SymmetricHashJoin;
    Ok((
        descriptor(kind, lineage, detail, states),
        Rows { rows, columns },
    ))
}

struct Term<'a> {
    plan: &'a StreamDeltaLoopPlan,
    inputs: &'a [Input],
    /// The previous level.
    level: Input,
    env: &'a IvmEnv<'a>,
    /// What each join's state and output mean, in the order the operator numbers the joins.
    joins: Vec<u128>,
    states: BTreeMap<String, StateSchemas>,
}

impl Term<'_> {
    fn node(&mut self, node: &PhysNode) -> Result<Input> {
        let env = self.env;
        let mut below = None;
        let chain = change_operators_over(node, env.expr, env.worker, |leaf| {
            let input = self.leaf(leaf)?;
            let schema = Arc::clone(&input.schema);
            below = Some(input);
            Ok(schema)
        })?;
        let below = match below {
            Some(below) => below,
            None => self.leaf(chain.input)?,
        };
        let Some(last) = chain.operators.last() else {
            return Ok(below);
        };
        let schema = last.schema();
        let widths: Vec<usize> = (chain.operators.iter())
            .map(|operator| operator.schema().fields().len())
            .collect();
        Ok(Input {
            rows: below.rows.above(node, &widths)?,
            schema,
        })
    }

    fn leaf(&mut self, node: &PhysNode) -> Result<Input> {
        match node {
            PhysNode::LoopRef { id: 0, .. } => Ok(self.level.clone()),
            PhysNode::LoopRef { id, .. } => usize::try_from(*id)
                .ok()
                .and_then(|at| self.inputs.get(at))
                .cloned()
                .ok_or_else(|| internal(format!("a recursive term reads input {id}"))),
            PhysNode::Union { inputs } => {
                let branches = (inputs.iter())
                    .map(|input| self.node(input))
                    .collect::<Result<Vec<_>>>()?;
                let schema = (branches.first())
                    .map(|branch| Arc::clone(&branch.schema))
                    .ok_or_else(|| internal("a recursive term's union has no input"))?;
                let rows: Vec<Rows> = branches.into_iter().map(|branch| branch.rows).collect();
                Ok(Input {
                    rows: Rows::union(&rows)?,
                    schema,
                })
            }
            PhysNode::StreamDeltaJoin(plan) => self.join(plan),
            _ => Err(internal(
                "a refresh's recursive term has an operator it cannot run",
            )),
        }
    }

    fn join(&mut self, plan: &StreamDeltaJoinPlan) -> Result<Input> {
        let sides = (plan.inputs.iter())
            .map(|side| self.node(&side.input))
            .collect::<Result<Vec<_>>>()?;
        let number = self.joins.len();
        for (at, (side, input)) in plan.inputs.iter().zip(&sides).enumerate() {
            let key = fields(&input.schema, &side.keys)?;
            let keys: Vec<JoinKey> = (key.iter().zip(&plan.null_safe))
                .map(|(field, &null_safe)| JoinKey {
                    data_type: field.data_type().clone(),
                    null_safe,
                })
                .collect();
            let kept = Arrangement::new(self.plan.operator_id.0, at, 0, &keys)?;
            self.states.insert(
                join_state(number, kept.state_name()),
                schemas(key, fields(&input.schema, &side.projection)?),
            );
        }
        let schemas: Vec<SchemaRef> = (sides.iter())
            .map(|side| Arc::clone(&side.schema))
            .collect();
        let schema = joined_schema(&plan.inputs, &schemas)?;
        let (_, rows) = join(
            plan.operator_id,
            &plan.inputs,
            &plan.null_safe,
            plan.residual.as_ref(),
            None,
            &sides,
        )?;
        self.joins.push(rows.rows);
        Ok(Input { rows, schema })
    }
}
