// SPDX-License-Identifier: Apache-2.0
//! What the state of a refresh's operators means: the descriptors its checkpoints keep, and the ids a plan's
//! operators take from them.
//!
//! The planner may order the inputs of a join in another way for the next refresh, and it numbers the operators and
//! the sources of each plan anew. So a hash here follows a column from its table's name, never from a source id, an
//! attribute id or a place in the plan: state is read again only by an operator over the same rows. The hashes are
//! stored: a change of what is written here needs a new
//! [`LINEAGE_VERSION`](crate::plan_check::LINEAGE_VERSION). `state/tests.rs` pins values.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_common::error::KrishivError;
use krishiv_exec::aggregate::distinct_arguments;
use krishiv_exec::ivm::arrangement::{Arrangement, JoinKey};
use krishiv_exec::ivm::distinct::DistinctRows;
use krishiv_exec::ivm::match_count::MatchCounts;
use krishiv_exec::ivm::ordered::{AsOf, AsOfOptions};
use krishiv_exec::ivm::recompute::RecomputeGroups;
use krishiv_exec::ivm::variants::{KeyVariants, VariantsState};
use krishiv_exec::physical::{
    AggregatePlan, DeltaJoinInput, OperatorId, PhysNode, PhysicalPlan, ProjectItemPlan, Residual,
    ScanNode, StreamAsOfJoinPlan, StreamDedupKey, StreamDistinctPlan, StreamMatchJoinPlan,
    StreamTopNPlan, StreamWindowPlan,
};
use krishiv_exec::rows::norm_key::{NormKeyEncoder, state_name};
use krishiv_exec::{JoinType, Result, SortKey};
use krishiv_plan::{AttrId, DefinitionHasher, Expr, ReadSource, generator_arg};
use krishiv_state::StateOperatorId;
use krishiv_types::{DataType, StructField};

use super::constant::Constant;
use super::lower::unsupported;
use crate::ivm_state::internal;
use crate::plan_check::{OperatorDescriptor, OperatorKind, StateSchemas};
use crate::{topn, window};

mod recursion;
#[cfg(test)]
mod tests;

pub(super) use recursion::describe_loop;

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
#[derive(Clone)]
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

    /// The rows of a constant relation with `width` columns.
    pub(super) fn constant(constant: Constant, width: usize) -> Self {
        let rows = constant.hash();
        let column = |at| {
            let column = DefinitionHasher::new("constant-column").hash(rows);
            column.number(at as u64).finish()
        };
        Self {
            rows,
            columns: (0..width).map(column).collect(),
        }
    }

    /// The rows of `inputs` together, in the order a `UNION ALL` has them.
    pub(super) fn union(inputs: &[Self]) -> Result<Self> {
        let width = inputs.first().map_or(0, |input| input.columns.len());
        if inputs.iter().any(|input| input.columns.len() != width) {
            return Err(internal("the inputs of a refresh's union differ in width"));
        }
        // A column of one input may hold what another has in another column: the rows are told apart by all of them.
        let hasher = DefinitionHasher::new("union").number(inputs.len() as u64);
        let rows = (inputs.iter())
            .fold(hasher, |hasher, input| {
                all(hasher.hash(input.rows), &input.columns)
            })
            .finish();
        let columns = (0..width)
            .map(|at| {
                let of: Vec<u128> = (inputs.iter())
                    .map(|input| input.column(at))
                    .collect::<Result<_>>()?;
                Ok(all(DefinitionHasher::new("union-column"), &of).finish())
            })
            .collect::<Result<_>>()?;
        Ok(Self { rows, columns })
    }

    /// The rows after the stateless nodes from `top` down to [`below_stateless`], whose rows these are. `widths` has
    /// the number of columns each of them gives, the lowest first.
    pub(super) fn above(self, top: &PhysNode, widths: &[usize]) -> Result<Self> {
        let mut steps = Vec::new();
        let mut node = top;
        while let Some(input) = stateless_input(node) {
            steps.push(node);
            node = input;
        }
        if steps.len() != widths.len() {
            return Err(internal(format!(
                "a refresh runs {} operators for {} stateless nodes",
                widths.len(),
                steps.len()
            )));
        }
        let mut below = self;
        for (step, &width) in steps.into_iter().rev().zip(widths) {
            match step {
                PhysNode::Filter {
                    layout, predicate, ..
                } => {
                    let kept = expr_hash(predicate, &by_id(layout, &below.columns)?)?;
                    below.rows = filtered(below.rows, kept);
                }
                PhysNode::Project { layout, items, .. } => {
                    below.columns = below.projected(layout, items)?;
                }
                PhysNode::Generate {
                    layout,
                    kind,
                    outer,
                    arg,
                    ..
                } => {
                    let of = expr_hash(arg, &by_id(layout, &below.columns)?)?;
                    below.rows = DefinitionHasher::new("generate")
                        .hash(below.rows)
                        .bytes(kind.name().as_bytes())
                        .number(u64::from(*outer))
                        .hash(of)
                        .finish();
                    // The argument's column is read, not carried.
                    if let Some(read) = generator_arg(arg)
                        .and_then(|id| layout.iter().position(|column| *column == id))
                    {
                        below.columns.remove(read);
                    }
                    let generated = width.checked_sub(below.columns.len()).ok_or_else(|| {
                        internal("a refresh's generator gives fewer columns than it carries")
                    })?;
                    for at in 0..generated {
                        let column = DefinitionHasher::new("generated").hash(below.rows);
                        below.columns.push(column.number(at as u64).finish());
                    }
                }
                PhysNode::Expand {
                    layout,
                    projections,
                    ..
                } => {
                    let copies = (projections.iter())
                        .map(|items| {
                            let columns = below.projected(layout, items)?;
                            Ok(Self {
                                rows: below.rows,
                                columns,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    below = Self::union(&copies)?;
                }
                _ => {}
            }
        }
        Ok(below)
    }

    /// The columns `items` make of these, whose attributes are `layout`.
    fn projected(&self, layout: &[AttrId], items: &[ProjectItemPlan]) -> Result<Vec<u128>> {
        let by_id = by_id(layout, &self.columns)?;
        (items.iter())
            .map(|item| match item {
                ProjectItemPlan::Column { index, .. } => self.column(*index),
                ProjectItemPlan::Expr { expr, .. } => expr_hash(expr, &by_id),
                ProjectItemPlan::NullOf { index, .. } => {
                    let of = self.column(*index)?;
                    Ok(DefinitionHasher::new("null-of").hash(of).finish())
                }
            })
            .collect()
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

/// The input of a node that runs in the fragment of the one below it.
fn stateless_input(node: &PhysNode) -> Option<&PhysNode> {
    match node {
        PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Generate { input, .. }
        | PhysNode::Expand { input, .. } => Some(input),
        _ => None,
    }
}

/// The first node from `node` down that is not stateless.
pub(super) fn below_stateless(mut node: &PhysNode) -> &PhysNode {
    while let Some(input) = stateless_input(node) {
        node = input;
    }
    node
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
        PhysNode::StreamAsOfJoin(plan) => as_of_join(plan, inputs),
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
        PhysNode::StreamWindow(plan) => window(plan, one(inputs)?),
        PhysNode::StreamTopN(plan) => top_n(plan, one(inputs)?),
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

/// The columns each side of the join of `lineage` returns. A column that two sides have, as in a join of a table with
/// itself, is known by the join and its side too: what reads the one is not what reads the other. The side alone does
/// not do: a join above this one can have the column again, on the same side.
fn told_apart(lineage: u128, sides: Vec<Vec<u128>>) -> Vec<Vec<u128>> {
    let mut of_sides: HashMap<u128, BTreeSet<usize>> = HashMap::new();
    for (at, columns) in sides.iter().enumerate() {
        for &column in columns {
            of_sides.entry(column).or_default().insert(at);
        }
    }
    let shared = |column: &u128| of_sides.get(column).is_some_and(|sides| sides.len() > 1);
    (sides.into_iter().enumerate())
        .map(|(at, columns)| {
            (columns.into_iter())
                .map(|column| {
                    if !shared(&column) {
                        return column;
                    }
                    DefinitionHasher::new("side-column")
                        .hash(lineage)
                        .number(at as u64)
                        .hash(column)
                        .finish()
                })
                .collect()
        })
        .collect()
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
    let mut kept = told_apart(lineage, kept);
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

/// An as-of join. Its state is in the order of the as-of values and of the right rows' ties, so these are part of the
/// lineage; the direction only decides which rows are returned.
fn as_of_join(plan: &StreamAsOfJoinPlan, inputs: &[Input]) -> Result<(OperatorDescriptor, Rows)> {
    let (
        [left, right],
        [
            DeltaJoinInput {
                keys: left_keys,
                projection: left_kept,
                ..
            },
            DeltaJoinInput {
                keys: right_keys,
                projection: right_kept,
                ..
            },
        ],
    ) = (inputs, plan.inputs.as_slice())
    else {
        return Err(internal("a refresh's as-of join has two inputs"));
    };
    let right_sort: Vec<usize> = (std::iter::once(plan.right_value))
        .chain(plan.ties.iter().copied())
        .collect();
    let left_sort = [plan.left_value];
    let sides = [
        (left, left_keys, &left_sort[..], left_kept),
        (right, right_keys, &right_sort[..], right_kept),
    ];

    let types = |schema: &Schema, at: &[usize]| -> Result<Vec<DataType>> {
        (fields(schema, at)?.iter())
            .map(|field| Ok(field.data_type().clone()))
            .collect()
    };
    let keys = types(&left.schema, left_keys)?;
    let ties = types(&right.schema, &plan.ties)?;
    let value = (types(&left.schema, &left_sort)?.pop())
        .ok_or_else(|| internal("a refresh's as-of join has no value"))?;
    let options = AsOfOptions {
        forward: plan.forward,
        allow_exact: plan.allow_exact,
        left_outer: plan.left_outer,
        conditional: plan.residual.is_some(),
    };
    let state = AsOf::new(plan.operator_id.0, &keys, &value, &ties, options)?;

    let mut lineage = DefinitionHasher::new("as-of-join").number(keys.len() as u64);
    let mut detail = DefinitionHasher::new("as-of-output")
        .number(u64::from(plan.forward))
        .number(u64::from(plan.allow_exact))
        .number(u64::from(plan.left_outer));
    let mut kept = Vec::with_capacity(2);
    let mut states = BTreeMap::new();
    for ((input, keys, sort, projection), name) in sides.into_iter().zip(state.state_names()) {
        let ordered_by = [keys.as_slice(), sort].concat();
        lineage = all(
            lineage.hash(input.rows.rows),
            &input.rows.columns(&ordered_by)?,
        );
        let columns = input.rows.columns(projection)?;
        detail = all(detail, &columns);
        kept.push(columns);
        let (key, row) = (
            fields(&input.schema, &ordered_by)?,
            fields(&input.schema, projection)?,
        );
        states.insert(name.to_owned(), schemas(key, row));
    }
    let lineage = lineage.finish();
    let kept = told_apart(lineage, kept);
    if let Some(residual) = &plan.residual {
        let by_id = by_id(&residual.layout, &kept.concat())?;
        let conjuncts = (residual.conjuncts.iter())
            .map(|conjunct| expr_hash(conjunct, &by_id))
            .collect::<Result<Vec<_>>>()?;
        detail = all(detail, &conjuncts);
    }
    let detail = detail.finish();
    let rows = DefinitionHasher::new("joined")
        .hash(lineage)
        .hash(detail)
        .finish();
    let descriptor = descriptor(OperatorKind::SymmetricHashJoin, lineage, detail, states);
    let columns = kept.concat();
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
        // The distinct rows that the `DISTINCT` calls read, kept beside the groups.
        if let Some(arguments) = distinct_arguments(&plan.aggregates, &plan.distinct)? {
            let mut kept = key.clone();
            kept.extend(fields(&input.schema, arguments)?);
            states.extend(distinct_states(operator, &kept)?);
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
    let states = distinct_states(plan.operator_id, &row)?;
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

/// What a window or a top-N keeps: every row of its input, by the partition and then the order.
struct Ordered {
    /// The rows and how they are partitioned.
    lineage: u128,
    /// The order, which the state keys are in.
    order: u128,
    states: BTreeMap<String, StateSchemas>,
}

/// The state `base` of an operator tagged `tag` over `input`. The order is part of its lineage: rows kept in one order
/// cannot be read in another.
fn ordered(
    tag: &'static str,
    base: &str,
    partition_by: &[StreamDedupKey],
    order_by: &[SortKey],
    input: &Input,
) -> Result<Ordered> {
    let at: Vec<usize> = partition_by.iter().map(|key| key.column).collect();
    let mut order = DefinitionHasher::new("order").number(order_by.len() as u64);
    for key in order_by {
        order = order
            .hash(input.rows.column(key.column)?)
            .number(u64::from(key.descending))
            .number(u64::from(key.nulls_first));
    }
    let order = order.finish();
    let hasher = DefinitionHasher::new(tag).hash(input.rows.rows);
    let lineage = all(hasher, &input.rows.columns(&at)?).hash(order).finish();

    let by: Vec<usize> = order_by.iter().map(|key| key.column).collect();
    let key = fields(&input.schema, &at)?;
    let by = fields(&input.schema, &by)?;
    let read = key.iter().chain(&by);
    let types: Vec<DataType> = read.map(|field| field.data_type().clone()).collect();
    let whole: Vec<usize> = (0..input.schema.fields().len()).collect();
    let row = fields(&input.schema, &whole)?;
    let name = state_name(base, NormKeyEncoder::new(&types)?.collated());
    Ok(Ordered {
        lineage,
        order,
        states: BTreeMap::from([(name, schemas(key, row))]),
    })
}

/// The columns of the rows an ordered state keeps, in their order. A state holds whole rows by position, so without
/// this a plan that gives two columns of one type in the other order would read them from each other.
fn kept_columns(input: &Input) -> u128 {
    all(
        DefinitionHasher::new("kept-columns").number(input.rows.columns.len() as u64),
        &input.rows.columns,
    )
    .finish()
}

/// Window functions, whose partitions are computed from the rows kept.
fn window(plan: &StreamWindowPlan, input: &Input) -> Result<(OperatorDescriptor, Rows)> {
    let kept = ordered(
        "window",
        window::STATE_NAME,
        &plan.partition_by,
        &plan.order_by,
        input,
    )?;
    let calls = (plan.functions.iter())
        .map(|call| {
            let function = krishiv_plan_codec::window_function_definition(call).map_err(|e| {
                (e.krishiv_error()).unwrap_or_else(|| internal(format!("a window function: {e}")))
            })?;
            let hasher = DefinitionHasher::new("window-call")
                .bytes(&function)
                .number(u64::from(call.filter.is_some()));
            let read = input.rows.columns(&window::columns_read(call))?;
            Ok(all(hasher, &read).finish())
        })
        .collect::<Result<Vec<_>>>()?;
    // The rows kept hold their last results, so a changed function needs new state.
    let detail = all(DefinitionHasher::new("window-calls"), &calls)
        .hash(kept_columns(input))
        .finish();
    let results = calls.iter().map(|call| {
        DefinitionHasher::new("window-result")
            .hash(kept.lineage)
            .hash(*call)
            .finish()
    });
    // A row comes out as often as it went in.
    let rows = Rows {
        rows: kept.lineage,
        columns: (input.rows.columns.iter().copied())
            .chain(results)
            .collect(),
    };
    let kind = OperatorKind::StateStoreSave;
    Ok((descriptor(kind, kept.lineage, detail, kept.states), rows))
}

/// The first rows of each partition.
fn top_n(plan: &StreamTopNPlan, input: &Input) -> Result<(OperatorDescriptor, Rows)> {
    let kept = ordered(
        "top-n",
        topn::STATE_NAME,
        &plan.partition_by,
        &plan.order_by,
        input,
    )?;
    let rank = DefinitionHasher::new("top-n-rank")
        .bytes(plan.function.name().as_bytes())
        .number(plan.limit)
        .hash(kept.order)
        .finish();
    let detail = DefinitionHasher::new("top-n")
        .hash(rank)
        .hash(kept_columns(input))
        .finish();
    let rows = Rows {
        rows: DefinitionHasher::new("top-n-rows")
            .hash(kept.lineage)
            .hash(rank)
            .finish(),
        columns: input.rows.columns.clone(),
    };
    let kind = OperatorKind::StateStoreSave;
    Ok((descriptor(kind, kept.lineage, detail, kept.states), rows))
}

/// The states that keep the distinct rows of `row`'s columns.
fn distinct_states(
    operator: OperatorId,
    row: &[StructField],
) -> Result<[(String, StateSchemas); 2]> {
    let types: Vec<DataType> = row.iter().map(|field| field.data_type().clone()).collect();
    let names = DistinctRows::new(operator.0, &types)?;
    Ok([names.distinct_state_name(), names.rep_state_name()]
        .map(|name| (name.to_owned(), schemas(row.to_vec(), row.to_vec()))))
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
            // The joins of its term have no state of their own.
            PhysNode::StreamDeltaLoop(plan) => {
                plan.operator_id = OperatorId(ids.next().ok_or(())?.0);
                return (plan.inputs.iter_mut()).try_for_each(|input| assign(input, ids));
            }
            PhysNode::StreamDeltaJoin(plan) => Some(&mut plan.operator_id),
            PhysNode::StreamMatchJoin(plan) => Some(&mut plan.operator_id),
            PhysNode::StreamAsOfJoin(plan) => Some(&mut plan.operator_id),
            PhysNode::StreamIncAggregate(plan) | PhysNode::StreamRecomputeGroups(plan) => {
                Some(&mut plan.operator_id)
            }
            PhysNode::StreamDistinct(plan) => Some(&mut plan.operator_id),
            PhysNode::StreamWindow(plan) => Some(&mut plan.operator_id),
            PhysNode::StreamTopN(plan) => Some(&mut plan.operator_id),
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
