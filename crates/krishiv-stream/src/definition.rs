// SPDX-License-Identifier: Apache-2.0
//! What the rows and columns of a streaming query are, as hashes: the lineage and detail that a
//! checkpoint keeps of each stateful operator (D1, `plan_check.rs`).
//!
//! A column's hash follows it from its source through the projections, so an operator's hashes do
//! not depend on column order, on names, on columns nothing reads or on attribute ids. The hashes
//! are stored: a change of what is written here needs a new
//! [`LINEAGE_VERSION`](crate::plan_check::LINEAGE_VERSION). `definition/tests.rs` pins values.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::Schema;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::physical::{
    AggregatePlan, PhysNode, ProjectItemPlan, StreamDedupKind, StreamDedupPlan,
};
use krishiv_plan::{
    AttrId, BoundColumn, DefinitionHasher, Expr, ExprNode, FunctionId, GeneratorKind, Literal,
    ResolvedExpr, generator_arg,
};
use krishiv_types::DataType;
use krishiv_types::stream::SourceId;

use crate::plan_check::OperatorHashes;

/// What a stage's rows are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Definition {
    /// Which rows: the source and every filter, generator and stateful operator since.
    rows: Column,
    /// What each column holds.
    columns: Vec<Column>,
}

/// What a column holds, or which rows there are, as two hashes that differ only below tumbling and session windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Column {
    /// Without the size and start of tumbling windows and the gap of sessions: what Spark's state outlives.
    hash: u128,
    /// With them.
    exact: u128,
}

impl Column {
    /// One hash for both.
    const fn of(hash: u128) -> Self {
        Self { hash, exact: hash }
    }

    /// What `hash` makes of this column.
    fn map(self, hash: impl Fn(u128) -> u128) -> Self {
        Self {
            hash: hash(self.hash),
            exact: hash(self.exact),
        }
    }

    /// What `hash` makes of this and `other`.
    fn with(self, other: Self, hash: impl Fn(u128, u128) -> u128) -> Self {
        Self {
            hash: hash(self.hash, other.hash),
            exact: hash(self.exact, other.exact),
        }
    }
}

/// The columns an expression reads, by id.
type Columns = HashMap<AttrId, Column>;

impl Definition {
    /// The rows of the source `id`, read as the columns of `schema`.
    pub(crate) fn source(id: SourceId, schema: &Schema) -> Result<Self, KrishivError> {
        let id = u64::from(id.0);
        let columns = (schema.fields().iter())
            .map(|field| {
                let column = DefinitionHasher::new("source-column")
                    .number(id)
                    .bytes(field.name().as_bytes())
                    .data_type(&DataType::from_arrow_field(field)?);
                Ok(Column::of(column.finish()))
            })
            .collect::<Result<_, KrishivError>>()?;
        Ok(Self {
            rows: Column::of(DefinitionHasher::new("source").number(id).finish()),
            columns,
        })
    }

    /// The rows after the filters, projections and generators from `top` down to the first other node, whose
    /// rows `self` is. `session` is the column of the rows of `top` that holds each row's own session window, if one
    /// does: how its end is computed is in the exact hashes alone, see [`SessionEnd`].
    pub(crate) fn above(
        &self,
        top: &PhysNode,
        session: Option<usize>,
    ) -> Result<Self, KrishivError> {
        let mut nodes = Vec::new();
        let mut node = top;
        while let PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Generate { input, .. } = node
        {
            nodes.push(node);
            node = input;
        }
        let end = session.and_then(|column| SessionEnd::of(&nodes, column));
        let hash = |e: &Expr, columns| match &end {
            Some(end) => end.expr_hash(e, columns),
            None => expr_hash(e, &columns),
        };
        let mut below = self.clone();
        for node in nodes.into_iter().rev() {
            match node {
                PhysNode::Filter {
                    layout, predicate, ..
                } => {
                    let kept = hash(predicate, below.by_id(layout)?)?;
                    below.rows = below.rows.with(kept, |rows, kept| {
                        DefinitionHasher::new("filter")
                            .hash(rows)
                            .hash(kept)
                            .finish()
                    });
                }
                PhysNode::Project { layout, items, .. } => {
                    let by_id = below.by_id(layout)?;
                    below.columns = (items.iter())
                        .map(|item| match item {
                            ProjectItemPlan::Column { index, .. } => below.column(*index),
                            ProjectItemPlan::Expr { expr, .. } => hash(expr, by_id.clone()),
                            ProjectItemPlan::NullOf { index, .. } => {
                                Ok(below.column(*index)?.map(|column| {
                                    DefinitionHasher::new("null-of").hash(column).finish()
                                }))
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
        let rows = self.rows.with(read, |rows, read| {
            DefinitionHasher::new("generate")
                .hash(rows)
                .bytes(generator_name(kind))
                .number(u64::from(outer))
                .hash(read)
                .finish()
        });
        let skip = generator_arg(arg);
        let carried = (layout.iter().zip(&self.columns)).filter(|(id, _)| Some(**id) != skip);
        let made = (0..made as u64).map(|at| {
            read.map(|read| {
                DefinitionHasher::new("generated")
                    .bytes(generator_name(kind))
                    .hash(read)
                    .number(at)
                    .finish()
            })
        });
        let columns = carried.map(|(_, column)| *column).chain(made).collect();
        Ok(Self { rows, columns })
    }

    /// The hashes of the aggregate `plan` over these rows, and its own rows: the keys, then the
    /// aggregates. The session's settings are in neither hash. The sizes of the tumbling windows and the gaps
    /// of the sessions that the keys, the calls and the filters below read are in the detail alone.
    pub(crate) fn aggregate(
        &self,
        plan: &AggregatePlan,
    ) -> Result<(OperatorHashes, Self), KrishivError> {
        let keys = (plan.group_by.iter())
            .map(|&at| self.column(at))
            .collect::<Result<Vec<_>, _>>()?;
        let mut lineage = DefinitionHasher::new("aggregate")
            .hash(self.rows.hash)
            .number(keys.len() as u64);
        for key in &keys {
            lineage = lineage.hash(key.hash);
        }
        let lineage = lineage.finish();

        let calls = (plan.aggregates.iter().enumerate())
            .map(|(at, call)| {
                let distinct = plan.distinct.get(at).is_some_and(|d| *d);
                let function = krishiv_plan_codec::aggregate_definition(call).map_err(|e| {
                    e.krishiv_error()
                        .unwrap_or_else(|| internal(&format!("an aggregate: {e}")))
                })?;
                let read = (call.args.iter().copied().chain(call.mask))
                    .map(|at| self.column(at))
                    .collect::<Result<Vec<_>, _>>()?;
                let of = |hash: fn(&Column) -> u128| {
                    let hasher = DefinitionHasher::new("aggregate-call")
                        .bytes(&function)
                        .number(u64::from(distinct))
                        .number(call.args.len() as u64);
                    (read.iter().map(hash))
                        .fold(hasher, DefinitionHasher::hash)
                        .finish()
                };
                Ok(Column {
                    hash: of(|column| column.hash),
                    exact: of(|column| column.exact),
                })
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let mut detail = DefinitionHasher::new("aggregate-calls").number(calls.len() as u64);
        for call in &calls {
            detail = detail.hash(call.exact);
        }
        detail = window_sizes(detail, keys.iter().copied().chain([self.rows]));
        let hashes = OperatorHashes {
            lineage: low(lineage),
            detail: low(detail.finish()),
        };

        // A result holds its call over the rows of this operator.
        let results = calls.iter().map(|call| {
            let result = DefinitionHasher::new("aggregate-result")
                .hash(lineage)
                .hash(call.hash);
            Column::of(result.finish())
        });
        // The sizes are told once, by this operator: one above it has its own.
        let told = keys.iter().map(|key| Column::of(key.hash));
        let columns = told.chain(results).collect();
        let rows = Column::of(lineage);
        Ok((hashes, Self { rows, columns }))
    }

    /// The hashes of the deduplication `plan` over these rows, and its own rows: the same columns.
    /// The delay is in neither: the entries hold when they expire, and Spark takes a new delay.
    pub(crate) fn dedup(
        &self,
        plan: &StreamDedupPlan,
    ) -> Result<(OperatorHashes, Self), KrishivError> {
        let mut lineage = DefinitionHasher::new("dedup")
            .hash(self.rows.hash)
            .number(plan.keys.len() as u64);
        let mut exact = Vec::with_capacity(plan.keys.len() + 2);
        for key in &plan.keys {
            // 0 for the whole column, else one more than its field.
            let field = key.field.map_or(0, |at| at as u64 + 1);
            let column = self.column(key.column)?;
            lineage = lineage.hash(column.hash).number(field);
            exact.push(column);
        }
        exact.push(self.rows);
        let lineage = lineage.finish();
        let mut detail = DefinitionHasher::new("dedup-time").number(match plan.kind {
            StreamDedupKind::Keys => 0,
            StreamDedupKind::WithinWatermark { .. } => 1,
        });
        if let Some(time) = &plan.time {
            let time = self.column(time.column)?;
            detail = detail.hash(time.hash);
            exact.push(time);
        }
        detail = window_sizes(detail, exact);
        let hashes = OperatorHashes {
            lineage: low(lineage),
            detail: low(detail.finish()),
        };
        let above = Self {
            rows: Column::of(lineage),
            columns: self.columns.clone(),
        };
        Ok((hashes, above))
    }

    fn column(&self, at: usize) -> Result<Column, KrishivError> {
        (self.columns.get(at).copied())
            .ok_or_else(|| internal(&format!("column {at} of a streaming operator's input")))
    }

    fn by_id(&self, layout: &[AttrId]) -> Result<Columns, KrishivError> {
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

/// How the rows of a session aggregate compute the end of their own window, `time + gap`.
///
/// A query may start on its old state with another gap (golden `restart_session_gap_5s_to_10s`): a stored session
/// holds its own end. So the end counts as "an end", wherever the window and the filter that drops empty windows
/// compute it; the gap is in the exact hash. The time, the other keys and the other filters count as ever.
struct SessionEnd(Expr);

impl SessionEnd {
    /// The column that stands for the end in an expression. The analyzer numbers attributes from 0 up.
    const ID: AttrId = AttrId(u64::MAX);

    /// Follows the window in `column` of the first of `nodes` down to the expression of its end. `None` when the
    /// window is not made there; both its hashes then hold the gap, which refuses more than it must.
    fn of(nodes: &[&PhysNode], mut column: usize) -> Option<Self> {
        let mut in_window = false;
        for node in nodes {
            let PhysNode::Project { layout, items, .. } = node else {
                if matches!(node, PhysNode::Filter { .. }) {
                    continue;
                }
                return None;
            };
            let mut e = match items.get(column)? {
                ProjectItemPlan::Column { index, .. } => {
                    column = *index;
                    continue;
                }
                ProjectItemPlan::Expr { expr, .. } => unaliased(expr),
                ProjectItemPlan::NullOf { .. } => return None,
            };
            if !in_window {
                let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
                    return None;
                };
                let [_, _, _, end] = f.args.as_slice() else {
                    return None;
                };
                if f.id.name() != "named_struct" {
                    return None;
                }
                in_window = true;
                e = unaliased(end);
            }
            let ExprNode::Resolved(ResolvedExpr::Column(c)) = &e.node else {
                return Some(Self(e.clone()));
            };
            column = layout.iter().position(|id| *id == c.id)?;
        }
        None
    }

    /// [`expr_hash`] with the end's expression as one column in the hash that is not exact.
    fn expr_hash(&self, e: &Expr, mut columns: Columns) -> Result<Column, KrishivError> {
        let exact = expr_hash(e, &columns)?.exact;
        let end = DefinitionHasher::new("session-end").finish();
        columns.insert(Self::ID, Column::of(end));
        let e = Arc::new(e.clone()).transform_up(&mut |e: Arc<Expr>| {
            Ok::<_, KrishivError>(if *e == self.0 {
                Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                    BoundColumn {
                        id: Self::ID,
                        name: String::new(),
                        data_type: DataType::Timestamp,
                        nullable: true,
                    },
                ))))
            } else {
                e
            })
        })?;
        let hash = expr_hash(&e, &columns)?.hash;
        Ok(Column { hash, exact })
    }
}

/// `e` without the names around it.
fn unaliased(mut e: &Expr) -> &Expr {
    while let ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) = &e.node {
        e = expr;
    }
    e
}

/// The time column of `e` when it makes the tumbling windows of one.
fn tumbling_time(e: &Expr) -> Option<&Expr> {
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &unaliased(e).node else {
        return None;
    };
    let [time, window, slide, _start] = f.args.as_slice() else {
        return None;
    };
    // The engine's own function, not a user's of the same name.
    let windows = matches!(&f.id, FunctionId::Registry { name, .. } if name == "__time_windows");
    match (&window.node, &slide.node) {
        (ExprNode::Literal(Literal::Long(window)), ExprNode::Literal(Literal::Long(slide)))
            if windows && window == slide =>
        {
            Some(time)
        }
        _ => None,
    }
}

/// The hash of `e` over `columns`.
///
/// Tumbling windows count by their time column alone: Spark starts a query whose window has another size on its old
/// state (golden `restart_tumbling_10s_to_20s`), since a stored window holds its own start and end. Their size and
/// start are in the exact hash. Spark refuses the change to sliding windows, for which both hashes hold the durations.
fn expr_hash(e: &Expr, columns: &Columns) -> Result<Column, KrishivError> {
    let of = |hash: fn(&Column) -> u128| {
        let columns = columns.iter().map(|(id, column)| (*id, hash(column)));
        let columns: HashMap<AttrId, u128> = columns.collect();
        DefinitionHasher::expr(e, &columns)
            .ok_or_else(|| internal("an expression over a column its input lacks"))
    };
    let exact = of(|column| column.exact)?;
    let hash = match tumbling_time(e) {
        Some(time) => DefinitionHasher::new("tumbling-windows")
            .hash(expr_hash(time, columns)?.hash)
            .finish(),
        None => of(|column| column.hash)?,
    };
    Ok(Column { hash, exact })
}

/// `detail` with the sizes of the tumbling windows and sessions that `read`, all an operator reads by place, depends
/// on; the same without any.
fn window_sizes(
    detail: DefinitionHasher,
    read: impl IntoIterator<Item = Column>,
) -> DefinitionHasher {
    (read.into_iter().enumerate())
        .filter(|(_, read)| read.hash != read.exact)
        .fold(detail, |detail, (at, read)| {
            detail.number(at as u64).hash(read.exact)
        })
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
