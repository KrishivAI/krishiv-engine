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
use krishiv_exec::physical::{
    AggregatePlan, PhysNode, ProjectItemPlan, PythonStatefulPlan, StreamDedupKind, StreamDedupPlan,
};
use krishiv_plan::{
    AttrId, DefinitionHasher, Expr, ExprNode, GeneratorKind, ResolvedExpr, generator_arg,
};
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

    /// The rows after the filters, projections and generators from `top` down to the first other node, whose
    /// rows `self` is.
    pub(crate) fn above(&self, top: &PhysNode) -> Result<Self, KrishivError> {
        let mut nodes = Vec::new();
        let mut node = top;
        while let PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Generate { input, .. } = node
        {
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
                PhysNode::Generate {
                    layout,
                    kind,
                    outer,
                    arg,
                    ..
                } => below = below.generate(layout, *kind, *outer, arg)?,
                _ => {}
            }
        }
        Ok(below)
    }

    /// The rows of a generator over these: the columns but the one it reads, then what it makes of it.
    fn generate(
        &self,
        layout: &[AttrId],
        kind: GeneratorKind,
        outer: bool,
        arg: &Expr,
    ) -> Result<Self, KrishivError> {
        let made = generated_columns(kind, arg)
            .ok_or_else(|| internal("a generator over an argument that is no such column"))?;
        let read = expr_hash(arg, &self.by_id(layout)?)?;
        let rows = DefinitionHasher::new("generate")
            .hash(self.rows)
            .bytes(generator_name(kind))
            .number(u64::from(outer))
            .hash(read)
            .finish();
        let skip = generator_arg(arg);
        let carried = (layout.iter().zip(&self.columns)).filter(|(id, _)| Some(**id) != skip);
        let made = (0..made as u64).map(|at| {
            DefinitionHasher::new("generated")
                .bytes(generator_name(kind))
                .hash(read)
                .number(at)
                .finish()
        });
        let columns = carried.map(|(_, column)| *column).chain(made).collect();
        Ok(Self { rows, columns })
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

    /// The hashes of the deduplication `plan` over these rows, and its own rows: the same columns.
    /// The delay is in neither: the entries hold when they expire, and Spark takes a new delay.
    pub(crate) fn dedup(
        &self,
        plan: &StreamDedupPlan,
    ) -> Result<(OperatorHashes, Self), KrishivError> {
        let mut lineage = DefinitionHasher::new("dedup")
            .hash(self.rows)
            .number(plan.keys.len() as u64);
        for key in &plan.keys {
            // 0 for the whole column, else one more than its field.
            let field = key.field.map_or(0, |at| at as u64 + 1);
            lineage = lineage.hash(self.column(key.column)?).number(field);
        }
        let rows = lineage.finish();
        let mut detail = DefinitionHasher::new("dedup-time").number(match plan.kind {
            StreamDedupKind::Keys => 0,
            StreamDedupKind::WithinWatermark { .. } => 1,
        });
        if let Some(time) = &plan.time {
            detail = detail.hash(self.column(time.column)?);
        }
        let hashes = OperatorHashes {
            lineage: low(rows),
            detail: low(detail.finish()),
        };
        let columns = self.columns.clone();
        Ok((hashes, Self { rows, columns }))
    }

    /// The hashes of the stateful Python operator `plan` over these rows, and its rows: the declared result. The
    /// user's code is in neither, nor is its result: nothing here can tell whether another version of the code means
    /// the same. `detail` has what the code gets: the columns of its input's frames, by what they are computed from
    /// and not by name, and the event-time column, as that of a deduplication: timers and expiry times are stored
    /// against its watermark. Not the initial state's columns, which only a new query reads. The schema of a group
    /// state is in the descriptor.
    pub(crate) fn stateful(
        &self,
        plan: &PythonStatefulPlan,
    ) -> Result<(OperatorHashes, Self), KrishivError> {
        let mut lineage = DefinitionHasher::new("stateful")
            .hash(self.rows)
            .number(plan.keys.len() as u64);
        for &key in &plan.keys {
            lineage = lineage.hash(self.column(key)?);
        }
        let rows = lineage.finish();
        let mut detail = DefinitionHasher::new("stateful-kind")
            .bytes(plan.kind.name().as_bytes())
            .bytes(plan.kind.time_name().as_bytes());
        // The input's side comes after the initial state's.
        let values = plan.udf.sides.last().map_or(&[][..], |side| &side.columns);
        detail = detail.number(values.len() as u64);
        for &value in values {
            detail = detail.hash(self.column(value)?);
        }
        if let Some(time) = plan.event_time {
            detail = detail.hash(self.column(time)?);
        }
        let columns = (plan.udf.output.iter().enumerate())
            .map(|(at, column)| {
                DefinitionHasher::new("stateful-column")
                    .hash(rows)
                    .number(at as u64)
                    .data_type(&column.data_type)
                    .finish()
            })
            .collect();
        let hashes = OperatorHashes {
            lineage: low(rows),
            detail: low(detail.finish()),
        };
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

/// The name of `kind` in the hashes, which are stored: never the enum's own order or `Debug`.
const fn generator_name(kind: GeneratorKind) -> &'static [u8] {
    match kind {
        GeneratorKind::Explode => b"explode",
        GeneratorKind::PosExplode => b"posexplode",
        GeneratorKind::Inline => b"inline",
        GeneratorKind::VariantExplode => b"variant_explode",
        GeneratorKind::PythonUdtf => b"python_udtf",
    }
}

/// How many columns the generator `kind` makes of `arg`, as `krishiv-exec`'s `Generate` does. `None`
/// for an argument it does not take.
fn generated_columns(kind: GeneratorKind, arg: &Expr) -> Option<usize> {
    let ExprNode::Resolved(ResolvedExpr::Column(column)) = &arg.node else {
        return None;
    };
    let position = usize::from(kind == GeneratorKind::PosExplode);
    match (kind, &column.data_type) {
        (GeneratorKind::Explode | GeneratorKind::PosExplode, DataType::Array(_)) => {
            Some(position + 1)
        }
        (GeneratorKind::Explode | GeneratorKind::PosExplode, DataType::Map(_)) => {
            Some(position + 2)
        }
        (GeneratorKind::Inline, DataType::Array(array)) => match array.element_type() {
            DataType::Struct(fields) => Some(fields.fields().len()),
            _ => None,
        },
        (GeneratorKind::VariantExplode, DataType::Variant) => Some(3),
        _ => None,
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
