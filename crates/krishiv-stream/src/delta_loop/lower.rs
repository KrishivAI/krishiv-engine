// SPDX-License-Identifier: Apache-2.0
//! From a stream delta loop's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_exec::ivm::fixpoint::LoopBounds;
use krishiv_exec::physical::{
    PhysNode, StreamDeltaJoinPlan, StreamDeltaLoopPlan, change_operators_over, delta_join_residual,
    union_relabel,
};
use krishiv_exec::{Operator, Result};
use krishiv_state::StateOperatorId;

use super::{StreamDeltaLoopSpec, Term, TermJoin, TermSide, internal, state_names};
use crate::delta_join::StreamDeltaJoin;
use crate::delta_join::lower::delta_join_spec;
use crate::ivm::{IvmEnv, joined_schema};

/// The spec of the operator that runs `plan`, whose inputs have the schemas `inputs`. Its state is
/// `env`'s for the operator.
///
/// # Errors
/// An internal error when `inputs` has another length than the plan's inputs or when the recursive term is not made
/// of stateless operators, unions and delta joins over the loop; those of compiling its expressions.
pub fn delta_loop_spec(
    plan: &StreamDeltaLoopPlan,
    inputs: Vec<SchemaRef>,
    env: &IvmEnv<'_>,
) -> Result<StreamDeltaLoopSpec> {
    if plan.inputs.len() != inputs.len() {
        return Err(internal(
            "a stream delta loop needs a schema for each of its inputs",
        ));
    }
    if plan.limits.pushed_limit.is_some() {
        return Err(internal("a stream delta loop has no limit on its rows"));
    }
    let schema = loop_schema(plan, &inputs)?;
    let mut lower = Lower {
        plan,
        inputs: &inputs,
        schema: &schema,
        env,
        joins: Vec::new(),
        chains: Vec::new(),
    };
    let term = lower.node(&plan.term)?;
    if term.schema.fields().len() != schema.fields().len() || !term.looped {
        return Err(internal(
            "the recursive term of a stream delta loop is no term over its columns",
        ));
    }
    let Lower { joins, chains, .. } = lower;
    let state = env.join_state(plan.operator_id);
    Ok(StreamDeltaLoopSpec {
        operator: StateOperatorId(plan.operator_id.0),
        schema,
        bounds: LoopBounds {
            level: plan.limits.level,
            rows: plan.limits.rows,
        },
        backend: state.backend,
        layout: state.layout,
        restore: state.restore,
        term: term.term,
        joins,
        chains,
        inputs,
    })
}

/// The loop's columns: the anchor's, each nullable when the anchor's or the recursive term's is.
pub(crate) fn loop_schema(plan: &StreamDeltaLoopPlan, inputs: &[SchemaRef]) -> Result<SchemaRef> {
    let anchor = (inputs.first())
        .ok_or_else(|| internal("a stream delta loop has no anchor"))?
        .fields();
    if anchor.len() != plan.nullable.len() || anchor.len() != plan.layout.len() {
        return Err(internal(
            "the anchor of a stream delta loop has another number of columns than the loop",
        ));
    }
    let fields: Vec<_> = (anchor.iter().zip(&plan.nullable))
        .map(|(field, &nullable)| field.as_ref().clone().with_nullable(nullable))
        .collect();
    Ok(Arc::new(Schema::new(fields)))
}

struct Lowered {
    term: Term,
    schema: SchemaRef,
    /// Whether it reads the loop.
    looped: bool,
}

struct Lower<'a> {
    plan: &'a StreamDeltaLoopPlan,
    inputs: &'a [SchemaRef],
    schema: &'a SchemaRef,
    env: &'a IvmEnv<'a>,
    joins: Vec<TermJoin>,
    chains: Vec<Vec<Arc<dyn Operator>>>,
}

impl Lower<'_> {
    fn node(&mut self, node: &PhysNode) -> Result<Lowered> {
        let env = self.env;
        let mut below = None;
        let chain = change_operators_over(node, env.expr, env.worker, |leaf| {
            let lowered = self.leaf(leaf)?;
            let schema = Arc::clone(&lowered.schema);
            below = Some(lowered);
            Ok(schema)
        })?;
        let below = match below {
            Some(below) => below,
            None => self.leaf(chain.input)?,
        };
        Ok(self.chain(below, chain.operators))
    }

    fn chain(&mut self, below: Lowered, operators: Vec<Arc<dyn Operator>>) -> Lowered {
        let Some(last) = operators.last() else {
            return below;
        };
        let schema = last.schema();
        let at = self.chains.len();
        self.chains.push(operators);
        Lowered {
            term: Term::Chain(at, Box::new(below.term)),
            schema,
            looped: below.looped,
        }
    }

    fn leaf(&mut self, node: &PhysNode) -> Result<Lowered> {
        match node {
            PhysNode::LoopRef { id, layout } => {
                let at = usize::try_from(*id).map_err(|e| internal(e.to_string()))?;
                let schema = if at == 0 {
                    self.schema
                } else {
                    (self.inputs.get(at))
                        .ok_or_else(|| internal(format!("a recursive term reads input {at}")))?
                };
                if layout.len() != schema.fields().len() {
                    return Err(internal("a recursive term reads another number of columns"));
                }
                Ok(Lowered {
                    term: Term::Input(at),
                    schema: Arc::clone(schema),
                    looped: at == 0,
                })
            }
            PhysNode::Union { inputs } => self.union(inputs),
            PhysNode::StreamDeltaJoin(join) => self.join(join),
            _ => Err(internal(
                "the recursive term of a stream delta loop has an operator it cannot run",
            )),
        }
    }

    fn union(&mut self, inputs: &[PhysNode]) -> Result<Lowered> {
        let mut branches = Vec::with_capacity(inputs.len());
        let mut schema: Option<SchemaRef> = None;
        for input in inputs {
            let branch = self.node(input)?;
            // A branch that does not change from level to level would be added at each of them.
            if !branch.looped {
                return Err(internal(
                    "a branch of a recursive term does not read the loop",
                ));
            }
            let schema = schema.get_or_insert_with(|| Arc::clone(&branch.schema));
            let relabel = union_relabel(schema, &branch.schema)?;
            branches.push(self.chain(branch, relabel.into_iter().collect()).term);
        }
        Ok(Lowered {
            term: Term::Union(branches),
            schema: schema.ok_or_else(|| internal("a recursive term's union has no input"))?,
            looped: true,
        })
    }

    fn join(&mut self, plan: &StreamDeltaJoinPlan) -> Result<Lowered> {
        let mut sides = Vec::with_capacity(plan.inputs.len());
        let mut schemas = Vec::with_capacity(plan.inputs.len());
        for side in &plan.inputs {
            let Lowered {
                term,
                schema,
                looped,
            } = self.node(&side.input)?;
            sides.push(TermSide { term, looped });
            schemas.push(schema);
        }
        // A join over other inputs alone is one of the loop's inputs, where it runs once and not at every level.
        if sides.iter().all(|side| !side.looped) {
            return Err(internal(
                "a join of a recursive term does not read the loop",
            ));
        }
        let schema = joined_schema(&plan.inputs, &schemas)?;
        let env = self.env;
        let residual = delta_join_residual(plan, &schema, env.expr, env.worker)?;
        let mut spec = delta_join_spec(
            plan,
            schemas,
            residual,
            Arc::clone(&schema),
            env.late,
            env.join_state(self.plan.operator_id),
        )?;
        // The loop keeps its joins' state, under names of its own.
        spec.operator = StateOperatorId(self.plan.operator_id.0);
        let at = self.joins.len();
        self.joins.push(TermJoin {
            join: Arc::new(StreamDeltaJoin::over(spec)?),
            sides,
        });
        Ok(Lowered {
            term: Term::Join(at),
            schema,
            looped: true,
        })
    }
}

/// The names of the states of the operator that runs `plan` over inputs of the schemas `inputs`. They follow from the
/// joins of its term, so the term is lowered.
///
/// # Errors
/// As [`delta_loop_spec`].
pub fn delta_loop_state_names(
    plan: &StreamDeltaLoopPlan,
    inputs: &[SchemaRef],
    env: &IvmEnv<'_>,
) -> Result<Vec<String>> {
    state_names(&delta_loop_spec(plan, inputs.to_vec(), env)?.joins)
}
