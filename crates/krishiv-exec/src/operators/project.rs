// SPDX-License-Identifier: Apache-2.0
//! `SELECT` lists: column selection, reordering, renaming and scalar
//! expressions.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_types::batch::Batch;

use super::bad_rows::BadRows;
use super::expr::ScalarExpr;
use super::{RowState, local_mut};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::operator::{LocalState, Operator, OperatorOutput};

/// One output column of a [`Project`].
#[derive(Debug, Clone)]
pub enum ProjectItem {
    /// An input column, optionally renamed. Zero-copy.
    Column {
        /// Index into the input schema (may repeat).
        index: usize,
        /// The output name; the input's by default.
        name: Option<String>,
    },
    /// A computed column.
    Expr {
        /// The output name.
        name: String,
        /// The evaluator (see [`ScalarExpr`]).
        expr: Arc<dyn ScalarExpr>,
    },
}

impl ProjectItem {
    /// The input column `index` under its own name.
    pub fn column(index: usize) -> Self {
        Self::Column { index, name: None }
    }

    /// The input column `index` renamed to `name`.
    pub fn aliased(index: usize, name: impl Into<String>) -> Self {
        Self::Column {
            index,
            name: Some(name.into()),
        }
    }

    /// A computed column.
    pub fn expr(name: impl Into<String>, expr: Arc<dyn ScalarExpr>) -> Self {
        Self::Expr {
            name: name.into(),
            expr,
        }
    }
}

/// Computes a list of output columns from each input batch. Row count and
/// weights pass through unchanged (a projection neither adds nor removes
/// rows); plain columns share the input's buffers.
#[derive(Debug)]
pub struct Project {
    items: Vec<ProjectItem>,
    schema: SchemaRef,
    /// Set for `onBadRecord=skip`.
    bad_rows: Option<BadRows>,
}

impl Project {
    /// A projection of batches of schema `input`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if a column index is out of range.
    pub fn try_new(input: &SchemaRef, items: Vec<ProjectItem>) -> Result<Arc<Self>> {
        let fields = items
            .iter()
            .map(|item| match item {
                ProjectItem::Column { index, name } => {
                    let field = input
                        .fields()
                        .get(*index)
                        .ok_or_else(|| internal(format!("project index {index} out of range")))?;
                    Ok(match name {
                        Some(n) => field.as_ref().clone().with_name(n),
                        None => field.as_ref().clone(),
                    })
                }
                ProjectItem::Expr { name, expr } => {
                    Ok(Field::new(name, expr.data_type(), expr.nullable()))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let schema = Arc::new(Schema::new_with_metadata(fields, input.metadata().clone()));
        Ok(Arc::new(Self {
            items,
            schema,
            bad_rows: None,
        }))
    }

    /// As [`try_new`](Self::try_new), with output column `i` nullable if
    /// `nullable[i]` (the inputs of a union meet at the nullability of
    /// any of them).
    ///
    /// # Errors
    /// As [`try_new`](Self::try_new); `INTERNAL_ERROR` if `nullable` is
    /// not one flag per item.
    pub fn try_new_nullable(
        input: &SchemaRef,
        items: Vec<ProjectItem>,
        nullable: &[bool],
    ) -> Result<Arc<Self>> {
        if nullable.len() != items.len() {
            return Err(internal(
                "one nullability flag per projected column".to_owned(),
            ));
        }
        let p = Self::try_new(input, items)?;
        let fields: Vec<Field> = p
            .schema
            .fields()
            .iter()
            .zip(nullable)
            .map(|(f, n)| f.as_ref().clone().with_nullable(f.is_nullable() || *n))
            .collect();
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            p.schema.metadata().clone(),
        ));
        Ok(Arc::new(Self {
            items: p.items.clone(),
            schema,
            bad_rows: None,
        }))
    }

    /// This operator leaving out the rows its expression fails on
    /// (`onBadRecord=skip`), counted in `bad`.
    pub(crate) fn skipping(&self, bad: BadRows) -> Arc<Self> {
        Arc::new(Self {
            items: self.items.clone(),
            schema: Arc::clone(&self.schema),
            bad_rows: Some(bad),
        })
    }
}

impl Operator for Project {
    fn stream_safe(&self) -> bool {
        true
    }

    fn keeps_partitioning(&self) -> bool {
        true
    }

    fn lane_safe(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "Project"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        self.bad_rows
            .as_ref()
            .map(BadRows::metrics)
            .unwrap_or_default()
    }

    fn local_state(&self, ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(RowState::of(ctx, self.bad_rows.as_ref())?))
    }

    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        if input.num_rows() == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let state = local_mut::<RowState>(local, "Project")?;
        let partition = state.partition.index(input.split());
        Ok(OperatorOutput::NeedMoreInput(match &self.bad_rows {
            None => Some(self.project(input, partition)?),
            Some(bad) => {
                bad.run_batch(input, state.kept.as_deref(), |b| self.project(b, partition))?
            }
        }))
    }
}

impl Project {
    /// The projection of `input`, a batch read by `partition` (no state: for
    /// callers that run a projection outside a driver).
    ///
    /// # Errors
    /// An expression's error.
    pub(crate) fn project(&self, input: &Batch, partition: u32) -> Result<Batch> {
        let rows = input.num_rows();
        let data = input.data();
        let columns = self
            .items
            .iter()
            .map(|item| -> Result<ArrayRef> {
                match item {
                    ProjectItem::Column { index, .. } => data
                        .columns()
                        .get(*index)
                        .map(Arc::clone)
                        .ok_or_else(|| internal(format!("project index {index} out of range"))),
                    ProjectItem::Expr { expr, .. } => expr.evaluate_in(data, partition),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let out = RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)
            .map_err(|e| internal(format!("project produced an invalid batch: {e}")))?;
        Ok(Batch::with_weights(out, input.weights().clone())?.with_split(input.split()))
    }
}
