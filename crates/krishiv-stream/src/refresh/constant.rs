// SPDX-License-Identifier: Apache-2.0
//! The constant relations of a refresh: the one row of a `SELECT` without `FROM`, which is also below `VALUES`, and
//! `range`.
//!
//! Their rows are insertions of the first refresh, and no later one has any. So a constant is a table that stays at
//! its first version: it has an id and an offset in the checkpoint like a change scan, and the offset says whether
//! its rows were given. A refresh after a crash then neither gives them twice nor leaves them out.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::FutureExt as _;
use futures::future::{BoxFuture, ready};
use krishiv_exec::Result;
use krishiv_exec::change_source::{ChangeReader, ChangeSource, ChangeUnit};
use krishiv_exec::physical::{PhysNode, PhysicalPlan};
use krishiv_plan::{DefinitionHasher, TableVersion};
use krishiv_types::batch::Batch;

use crate::ivm_state::internal;

#[cfg(test)]
mod tests;

/// The only version of a constant.
pub(super) const VERSION: TableVersion = TableVersion(0);
const UNIT_VERSION: u16 = 1;
const BATCH_ROWS: usize = 8192;

/// A relation whose rows are in the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Constant {
    /// One row without columns.
    OneRow,
    /// The numbers from `start` to `end`, which is not one of them, `step` apart.
    Range { start: i64, end: i64, step: i64 },
}

impl Constant {
    /// The constant `node` is, if it is one.
    pub(super) fn of(node: &PhysNode) -> Option<Self> {
        match node {
            PhysNode::OneRow => Some(Self::OneRow),
            PhysNode::Range(range) => Some(Self::Range {
                start: range.start,
                end: range.end,
                step: range.step,
            }),
            _ => None,
        }
    }

    /// What a checkpoint knows its offset by. The name of a table starts with a backtick, so this is never one.
    pub(super) fn name(self) -> String {
        match self {
            Self::OneRow => "one row".to_owned(),
            Self::Range { start, end, step } => format!("range({start}, {end}, {step})"),
        }
    }

    /// Hashes which rows it has. It is part of a stored lineage.
    pub(super) fn hash(self) -> u128 {
        DefinitionHasher::new("constant")
            .bytes(self.name().as_bytes())
            .finish()
    }
}

/// The leaves of `plan` that a refresh reads, left to right: change scans and constants.
pub(super) fn leaves(plan: &PhysicalPlan) -> Vec<&PhysNode> {
    fn visit<'p>(node: &'p PhysNode, leaves: &mut Vec<&'p PhysNode>) {
        if matches!(node, PhysNode::StreamDeltaScan(_)) || Constant::of(node).is_some() {
            leaves.push(node);
        }
        for child in node.children() {
            visit(child, leaves);
        }
    }
    let mut leaves = Vec::new();
    visit(plan.root(), &mut leaves);
    leaves
}

impl ChangeSource for Constant {
    fn schema(&self) -> SchemaRef {
        let fields = match self {
            Self::OneRow => Vec::new(),
            Self::Range { .. } => vec![Field::new("id", DataType::Int64, false)],
        };
        Arc::new(Schema::new(fields))
    }

    fn filters_exactly(&self) -> bool {
        // No filter is pushed into a constant.
        false
    }

    fn units(
        &self,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> BoxFuture<'_, Result<Vec<ChangeUnit>>> {
        let units = match (from, to) {
            (None, VERSION) => Ok(vec![ChangeUnit {
                version: UNIT_VERSION,
                descriptor: Arc::default(),
            }]),
            (Some(VERSION), VERSION) => Ok(Vec::new()),
            _ => Err(internal("a constant relation has one version")),
        };
        ready(units).boxed()
    }

    fn reader(&self, unit: ChangeUnit) -> BoxFuture<'_, Result<Box<dyn ChangeReader>>> {
        let reader = if unit.version == UNIT_VERSION && unit.descriptor.is_empty() {
            let (next, end, step) = match *self {
                Self::OneRow => (0, 1, 1),
                Self::Range { start, end, step } => (start, end, step),
            };
            Ok(Box::new(Numbers {
                schema: self.schema(),
                next: i128::from(next),
                end: i128::from(end),
                step: i128::from(step),
            }) as Box<dyn ChangeReader>)
        } else {
            Err(internal("not a read unit of a constant relation"))
        };
        ready(reader).boxed()
    }
}

/// Gives a row for each number left: the number, when `schema` has a column.
struct Numbers {
    schema: SchemaRef,
    next: i128,
    end: i128,
    step: i128,
}

impl Numbers {
    fn read(&mut self) -> Result<Option<Batch>> {
        if self.step == 0 {
            return Err(internal("a range with step 0"));
        }
        let mut numbers = Vec::new();
        while numbers.len() < BATCH_ROWS
            && (if self.step > 0 {
                self.next < self.end
            } else {
                self.next > self.end
            })
        {
            let number = i64::try_from(self.next);
            numbers.push(number.map_err(|_| internal("a range value outside BIGINT"))?);
            self.next += self.step;
        }
        if numbers.is_empty() {
            return Ok(None);
        }
        let rows = RecordBatchOptions::new().with_row_count(Some(numbers.len()));
        let columns = if self.schema.fields().is_empty() {
            Vec::new()
        } else {
            vec![Arc::new(Int64Array::from(numbers)) as _]
        };
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &rows)
            .map_err(|e| internal(e.to_string()))?;
        Ok(Some(Batch::new(batch)))
    }
}

impl ChangeReader for Numbers {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Batch>>> {
        ready(self.read()).boxed()
    }
}
