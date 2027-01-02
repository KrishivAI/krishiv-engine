// SPDX-License-Identifier: Apache-2.0
//! What the state of a refresh's operators means: the descriptors its checkpoints keep, and the ids a plan's
//! operators take from them.
//!
//! The planner may order the inputs of a join in another way for the next refresh, and it numbers the operators and
//! the sources of each plan anew. So a hash here follows a column from its table's name, never from a source id, an
//! attribute id or a place in the plan: state is read again only by an operator over the same rows. The hashes are
//! stored: a change of what is written here needs a new
//! [`LINEAGE_VERSION`](crate::plan_check::LINEAGE_VERSION). `state/tests.rs` pins values.

use std::collections::{BTreeMap, HashMap};

use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_common::error::KrishivError;
use krishiv_exec::ivm::arrangement::{Arrangement, JoinKey};
use krishiv_exec::ivm::distinct::DistinctRows;
use krishiv_exec::ivm::match_count::MatchCounts;
use krishiv_exec::ivm::recompute::RecomputeGroups;
use krishiv_exec::ivm::variants::{KeyVariants, VariantsState};
use krishiv_exec::physical::{
    AggregatePlan, DeltaJoinInput, OperatorId, PhysNode, PhysicalPlan, ProjectItemPlan, Residual,
    ScanNode, StreamDistinctPlan, StreamMatchJoinPlan,
};
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_exec::{JoinType, Result};
use krishiv_plan::{AttrId, DefinitionHasher, Expr, ReadSource};
use krishiv_state::StateOperatorId;
use krishiv_types::{DataType, StructField};

use super::lower::unsupported;
use crate::ivm_state::internal;
use crate::plan_check::{OperatorDescriptor, OperatorKind, StateSchemas};

#[cfg(test)]
mod tests;

/// What the rows of a part of the plan are, as hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Rows {
    /// Which rows: the table and every filter and stateful operator since.
    rows: u128,
    /// What each column holds.
    columns: Vec<u128>,
}

/// The name of the table that `source` reads.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a source whose changes a refresh does not follow.
pub(super) fn table_name(source: &ReadSource) -> Result<&[String]> {
    let ReadSource::Table {
        name,
        options,
        time_travel: None,
    } = source
    else {
        return Err(unsupported(
            "an incremental refresh from a source that is not a table at its current version",
        ));
    };
    if !options.is_empty() {
        // Two scans of one table may differ in them alone.
        return Err(unsupported(
            "an incremental refresh from a table read with options",
        ));
    }
    Ok(name)
}

/// An input of a stateful operator.
pub(super) struct Input {
    pub(super) rows: Rows,
    pub(super) schema: SchemaRef,
}

impl Rows {
    /// The changes `scan` reads, as the columns of `schema`.
    pub(super) fn scan(scan: &ScanNode, schema: &Schema) -> Result<Self> {
        let name = table_name(&scan.scan.source)?;
        let path = |tag, parts: &[String]| {
            let hasher = DefinitionHasher::new(tag).number(parts.len() as u64);
            (parts.iter()).fold(hasher, |hasher, part| hasher.bytes(part.as_bytes()))
        };
        let table = path("table", name).finish();
        let column = |parts: &[String], data_type: &DataType| {
            path("table-column", parts)
                .hash(table)
                .data_type(data_type)
                .finish()
        };
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (at, field) in schema.fields().iter().enumerate() {
            let data_type = DataType::from_arrow_field(field)?;
            columns.push(match scan.projection.get(at) {
                Some(read) => column(&read.0, &data_type),
                None => column(std::slice::from_ref(field.name()), &data_type),
            });
        }
        let mut rows = table;
        // A filter that is not exact is above the scan as well.
        if let Some(filter) = scan.filter.as_ref().filter(|filter| filter.exact) {
            let by_id = (scan.scan.output.iter())
                .map(|c| (c.id, column(std::slice::from_ref(&c.name), &c.data_type)))
                .collect();
            rows = filtered(rows, expr_hash(&filter.predicate, &by_id)?);
        }
        Ok(Self { rows, columns })
    }

    /// The rows after the filters and projections from `top` down to the first other node, whose rows these are.
    pub(super) fn above(self, top: &PhysNode) -> Result<Self> {
        let mut steps = Vec::new();
        let mut node = top;
        while let PhysNode::Filter { input, .. } | PhysNode::Project { input, .. } = node {
            steps.push(node);
            node = input;
        }
        let mut below = self;
        for step in steps.into_iter().rev() {
            match step {
                PhysNode::Filter {
                    layout, predicate, ..
                } => {
                    let kept = expr_hash(predicate, &by_id(layout, &below.columns)?)?;
                    below.rows = filtered(below.rows, kept);
                }
                PhysNode::Project { layout, items, .. } => {
                    let by_id = by_id(layout, &below.columns)?;
                    below.columns = (items.iter())
                        .map(|item| match item {
                            ProjectItemPlan::Column { index, .. } => below.column(*index),
                            ProjectItemPlan::Expr { expr, .. } => expr_hash(expr, &by_id),
                            ProjectItemPlan::NullOf { index, .. } => {
                                let of = below.column(*index)?;
                                Ok(DefinitionHasher::new("null-of").hash(of).finish())
                            }
                        })
                        .collect::<Result<_>>()?;
                }
                _ => {}
            }
        }
        Ok(below)
    }

    fn column(&self, at: usize) -> Result<u128> {
        (self.columns.get(at).copied()).ok_or_else(|| {
            internal(format!(
                "a refresh's operator reads column {at} of its input"
            ))
        })
    }

    fn columns(&self, at: &[usize]) -> Result<Vec<u128>> {
        at.iter().map(|&at| self.column(at)).collect()
    }
}

fn filtered(rows: u128, kept: u128) -> u128 {
    DefinitionHasher::new("filter")
        .hash(rows)
        .hash(kept)
        .finish()
}

/// Adds how many `hashes` there are, then each.
fn all(hasher: DefinitionHasher, hashes: &[u128]) -> DefinitionHasher {
    let hasher = hasher.number(hashes.len() as u64);
    hashes
        .iter()
        .fold(hasher, |hasher, hash| hasher.hash(*hash))
}

fn by_id(layout: &[AttrId], columns: &[u128]) -> Result<HashMap<AttrId, u128>> {
    if layout.len() != columns.len() {
        return Err(internal(format!(
            "a refresh's expression over {} columns reads {}",
            layout.len(),
            columns.len()
        )));
    }
    Ok(layout
        .iter()
        .copied()
        .zip(columns.iter().copied())
        .collect())
}

fn expr_hash(e: &Expr, columns: &HashMap<AttrId, u128>) -> Result<u128> {
    DefinitionHasher::expr(e, columns)
        .ok_or_else(|| internal("a refresh's expression reads a column its input does not have"))
}

/// The 64 bits a checkpoint stores.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a hash cut to the stored width"
)]
fn low(hash: u128) -> u64 {
    hash as u64
}

/// The descriptor of the stateful operator `node` over `inputs`, whose rows have the columns of `output`, and what
/// those rows are.
pub(super) fn describe(
    node: &PhysNode,
    inputs: &[Input],
    output: &Schema,
) -> Result<(OperatorDescriptor, Rows)> {
    match node {
        PhysNode::StreamDeltaJoin(plan) => join(
            plan.operator_id,
            &plan.inputs,
            &plan.null_safe,
            plan.residual.as_ref(),
            None,
            inputs,
        ),
        PhysNode::StreamMatchJoin(plan) => join(
            plan.operator_id,
            &plan.inputs,
            &plan.null_safe,
            plan.residual.as_ref(),
            Some(plan.join_type),
            inputs,
        ),
        PhysNode::StreamIncAggregate(plan) => aggregate(
            plan.operator_id,
            &plan.aggregate,
            false,
            one(inputs)?,
            output,
        ),
        PhysNode::StreamRecomputeGroups(plan) => aggregate(
            plan.operator_id,
            &plan.aggregate,
            true,
            one(inputs)?,
            output,
        ),
        PhysNode::StreamDistinct(plan) => distinct(plan, one(inputs)?),
        _ => Err(internal("a refresh describes an operator without state")),
    }
}

fn one(inputs: &[Input]) -> Result<&Input> {
    match inputs {
        [input] => Ok(input),
        _ => Err(internal(format!(
            "an operator of a refresh has {} inputs, not one",
            inputs.len()
        ))),
    }
}

const fn join_name(join_type: Option<JoinType>) -> &'static str {
    match join_type {
        None | Some(JoinType::Inner) => "inner",
        Some(JoinType::LeftOuter) => "left-outer",
        Some(JoinType::RightOuter) => "right-outer",
        Some(JoinType::FullOuter) => "full-outer",
        Some(JoinType::LeftSemi) => "left-semi",
        Some(JoinType::LeftAnti) => "left-anti",
        Some(JoinType::Existence) => "existence",
        Some(JoinType::NullAwareAnti) => "null-aware-anti",
        Some(JoinType::RightSemi) => "right-semi",
        Some(JoinType::RightAnti) => "right-anti",
    }
}

/// A delta join, or with a `join_type` a match join. Its lineage has the inputs in their order, since the name of an
/// input's state is its place.
fn join(
    operator: OperatorId,
    sides: &[DeltaJoinInput],
    null_safe: &[bool],
    residual: Option<&Residual>,
    join_type: Option<JoinType>,
    inputs: &[Input],
) -> Result<(OperatorDescriptor, Rows)> {
    if sides.len() != inputs.len() {
        return Err(internal("a refresh's join was lowered without an input"));
    }
    let mut lineage = DefinitionHasher::new("join")
        .bytes(join_name(join_type).as_bytes())
        .number(null_safe.len() as u64);
    for &null_safe in null_safe {
        lineage = lineage.number(u64::from(null_safe));
    }
    lineage = lineage.number(sides.len() as u64);
    // The rows a side keeps are its projection; the condition reads all of them, in the order of the sides.
    let mut kept = Vec::new();
    let mut detail = DefinitionHasher::new("join-output");
    let mut states = BTreeMap::new();
    let mut arrangements = Vec::with_capacity(sides.len());
    for (at, (side, input)) in sides.iter().zip(inputs).enumerate() {
        lineage = all(
            lineage.hash(input.rows.rows),
            &input.rows.columns(&side.keys)?,
        );
        let columns = input.rows.columns(&side.projection)?;
        detail = all(detail, &columns);
        let key = fields(&input.schema, &side.keys)?;
        let keys: Vec<JoinKey> = (key.iter().zip(null_safe))
            .map(|(field, &null_safe)| JoinKey {
                data_type: field.data_type().clone(),
                null_safe,
            })
            .collect();
        let arrangement = Arrangement::new(operator.0, at, 0, &keys)?;
        let value = fields(&input.schema, &side.projection)?;
        states.insert(
            arrangement.state_name().to_owned(),
            schemas(key.clone(), value.clone()),
        );
        arrangements.push((arrangement, key, value));
        kept.push(columns);
    }
    let lineage = lineage.finish();
    if let Some(residual) = residual {
        let by_id = by_id(&residual.layout, &kept.concat())?;
        let conjuncts = (residual.conjuncts.iter())
            .map(|conjunct| expr_hash(conjunct, &by_id))
            .collect::<Result<Vec<_>>>()?;
        detail = all(detail, &conjuncts);
        // The matches of a row are counted only when its key alone does not tell them.
        let counted = join_type.and_then(StreamMatchJoinPlan::preserves);
        for &at in counted.unwrap_or_default() {
            let (arrangement, key, row) = (arrangements.get(at))
                .ok_or_else(|| internal("a refresh's join keeps the rows of a side it lacks"))?;
            let name = MatchCounts::new(arrangement, at).state_name().to_owned();
            states.insert(name, schemas(key.clone(), row.clone()));
        }
    }
    let detail = detail.finish();

    let rows = DefinitionHasher::new("joined")
        .hash(lineage)
        .hash(detail)
        .finish();
    let one_sided = matches!(
        join_type,
        Some(JoinType::LeftSemi | JoinType::LeftAnti | JoinType::Existence)
    );
    if one_sided {
        kept.truncate(1);
    }
    let mut columns = kept.concat();
    if join_type == Some(JoinType::Existence) {
        columns.push(DefinitionHasher::new("has-match").hash(rows).finish());
    }
    let descriptor = descriptor(OperatorKind::SymmetricHashJoin, lineage, detail, states);
    Ok((descriptor, Rows { rows, columns }))
}

/// An aggregate, by its calls' own states or, with `recompute`, from the rows of each group.
fn aggregate(
    operator: OperatorId,
    plan: &AggregatePlan,
    recompute: bool,
    input: &Input,
    output: &Schema,
) -> Result<(OperatorDescriptor, Rows)> {
    let keys = input.rows.columns(&plan.group_by)?;
    let tag = if recompute {
        "recomputed-groups"
    } else {
        "aggregate"
    };
    let lineage = all(DefinitionHasher::new(tag).hash(input.rows.rows), &keys).finish();
    let calls = (plan.aggregates.iter().enumerate())
        .map(|(at, call)| {
            let function = krishiv_plan_codec::aggregate_definition(call).map_err(|e| {
                (e.krishiv_error()).unwrap_or_else(|| internal(format!("an aggregate: {e}")))
            })?;
            let distinct = plan.distinct.get(at).is_some_and(|distinct| *distinct);
            let mask: Vec<usize> = call.mask.into_iter().collect();
            let hasher = DefinitionHasher::new("aggregate-call")
                .bytes(&function)
                .number(u64::from(distinct));
            let hasher = all(hasher, &input.rows.columns(&call.args)?);
            Ok(all(hasher, &input.rows.columns(&mask)?).finish())
        })
        .collect::<Result<Vec<_>>>()?;
    let detail = all(DefinitionHasher::new("aggregate-calls"), &calls).finish();

    let key = fields(&input.schema, &plan.group_by)?;
    let types: Vec<DataType> = key.iter().map(|field| field.data_type().clone()).collect();
    let row = output.fields().iter().map(|field| struct_field(field));
    let row = row.collect::<Result<Vec<_>>>()?;
    let mut states = BTreeMap::new();
    if recompute {
        let names = RecomputeGroups::new(operator.0, &types)?;
        // The rows of a group: its columns, then each column a call reads, once.
        let mut read = Vec::new();
        for call in &plan.aggregates {
            for &column in call.args.iter().chain(call.mask.as_ref()) {
                if !read.contains(&column) {
                    read.push(column);
                }
            }
        }
        let mut rows = key.clone();
        rows.extend(fields(&input.schema, &read)?);
        states.insert(
            names.groups_state_name().to_owned(),
            schemas(key.clone(), rows),
        );
        states.insert(names.out_state_name().to_owned(), schemas(key, row));
    } else {
        let encoder = NormKeyEncoder::new(&types)?;
        if encoder.collated() {
            let variants = KeyVariants::new(operator.0, &types, VariantsState::AggKeys)?;
            states.insert(
                variants.state_name().to_owned(),
                schemas(key.clone(), key.clone()),
            );
        }
        // How a call keeps its state follows from the call, which is in `detail`.
        let results = row.into_iter().skip(key.len()).collect();
        states.insert(encoder.state_name("agg"), schemas(key, results));
    }

    let results = calls.iter().map(|call| {
        DefinitionHasher::new("aggregate-result")
            .hash(lineage)
            .hash(*call)
            .finish()
    });
    let rows = Rows {
        rows: lineage,
        columns: keys.iter().copied().chain(results).collect(),
    };
    Ok((
        descriptor(OperatorKind::StateStoreSave, lineage, detail, states),
        rows,
    ))
}

fn distinct(plan: &StreamDistinctPlan, input: &Input) -> Result<(OperatorDescriptor, Rows)> {
    let keys = input.rows.columns(&plan.keys)?;
    let args = input.rows.columns(&plan.args)?;
    let hasher = all(
        DefinitionHasher::new("distinct").hash(input.rows.rows),
        &keys,
    );
    let lineage = all(hasher, &args).finish();
    let read = [&plan.keys[..], &plan.args[..]].concat();
    let row = fields(&input.schema, &read)?;
    let types: Vec<DataType> = row.iter().map(|field| field.data_type().clone()).collect();
    let names = DistinctRows::new(plan.operator_id.0, &types)?;
    let states = [names.distinct_state_name(), names.rep_state_name()]
        .map(|name| (name.to_owned(), schemas(row.clone(), row.clone())));
    let rows = Rows {
        rows: lineage,
        columns: [keys, args].concat(),
    };
    let detail = DefinitionHasher::new("distinct-rows").finish();
    Ok((
        descriptor(OperatorKind::Dedupe, lineage, detail, states.into()),
        rows,
    ))
}

fn descriptor(
    kind: OperatorKind,
    lineage: u128,
    detail: u128,
    states: BTreeMap<String, StateSchemas>,
) -> OperatorDescriptor {
    OperatorDescriptor {
        kind,
        lineage: low(lineage),
        detail: low(detail),
        name: None,
        previous: None,
        states,
    }
}

fn schemas(key: Vec<StructField>, value: Vec<StructField>) -> StateSchemas {
    StateSchemas {
        key,
        value,
        value_encoding_version: 1,
    }
}

fn fields(schema: &Schema, columns: &[usize]) -> Result<Vec<StructField>> {
    (columns.iter())
        .map(|&at| {
            let field = schema.fields().get(at).ok_or_else(|| {
                internal(format!(
                    "the state of a refresh keeps column {at} of its input"
                ))
            })?;
            struct_field(field)
        })
        .collect()
}

fn struct_field(field: &Field) -> Result<StructField> {
    let data_type = DataType::from_arrow_field(field)?;
    Ok(StructField::new(
        field.name(),
        data_type,
        field.is_nullable(),
    ))
}

/// `plan` with `ids` as the ids of its stateful operators, in the order of
/// [`LoweredRefresh::operators`](super::lower::LoweredRefresh::operators): those a checkpoint knows their state by.
///
/// # Errors
/// `INTERNAL_ERROR` when `ids` has another number of operators than the plan.
pub fn with_state_ids(plan: &PhysicalPlan, ids: &[StateOperatorId]) -> Result<PhysicalPlan> {
    fn assign(
        node: &mut PhysNode,
        ids: &mut dyn Iterator<Item = StateOperatorId>,
    ) -> std::result::Result<(), ()> {
        let id = match node {
            PhysNode::StreamDeltaJoin(plan) => Some(&mut plan.operator_id),
            PhysNode::StreamMatchJoin(plan) => Some(&mut plan.operator_id),
            PhysNode::StreamIncAggregate(plan) | PhysNode::StreamRecomputeGroups(plan) => {
                Some(&mut plan.operator_id)
            }
            PhysNode::StreamDistinct(plan) => Some(&mut plan.operator_id),
            _ => None,
        };
        if let Some(id) = id {
            *id = OperatorId(ids.next().ok_or(())?.0);
        }
        (node.children_mut().into_iter()).try_for_each(|child| assign(child, ids))
    }
    let wrong = || -> KrishivError {
        internal(format!(
            "a refresh was given the state of {} operators, not of those it has",
            ids.len()
        ))
    };
    let mut root = plan.root().clone();
    let mut left = ids.iter().copied();
    assign(&mut root, &mut left).map_err(|()| wrong())?;
    if left.next().is_some() {
        return Err(wrong());
    }
    let schema = std::sync::Arc::clone(plan.schema());
    let numbered = PhysicalPlan::new(root, schema, plan.explain().clone(), plan.env().clone());
    Ok(numbered.with_guarded_of(plan))
}
