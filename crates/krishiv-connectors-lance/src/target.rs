// SPDX-License-Identifier: Apache-2.0
//! The tables a write goes to: [`LanceTable::writable`] for one that exists, [`NewLanceTable`] for
//! one that the write makes.

use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_arrow_bridge::schema_59_to_60;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{
    MemoryTable, RowLevelOperation, RowLevelTable, TableCapabilities, TableProvider, WriteMode,
    WriteRequest,
};
use krishiv_exec::{ScanPushdown, Sink};
use krishiv_optimizer::TableStats;
use tokio::runtime::Handle;

use crate::options::LanceWriteOptions;
use crate::row_level::LanceRowLevel;
use crate::sink::{Job, LanceWrite, Target};
use crate::stored::{existing_schema, new_schema};
use crate::table::{LanceLocation, LanceTable};

/// The modes a Lance table takes: rows are added, or all of them replaced.
fn capabilities() -> TableCapabilities {
    let mut capabilities = TableCapabilities::default();
    capabilities.batch_write = true;
    capabilities.truncate = true;
    capabilities
}

/// A table that exists, with the runtime its writes run on.
#[derive(Clone, Debug)]
pub struct WritableLanceTable {
    pub(crate) table: LanceTable,
    pub(crate) handle: Handle,
}

impl LanceTable {
    /// The table as the target of writes, which run as tasks on `handle`.
    ///
    /// Only the newest version of the main branch takes writes: a table opened at a version, a tag
    /// or a branch refuses them, as lance-spark does.
    #[must_use]
    pub fn writable(&self, handle: Handle) -> WritableLanceTable {
        WritableLanceTable {
            table: self.clone(),
            handle,
        }
    }
}

impl TableProvider for WritableLanceTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        self.table.scan()
    }

    fn statistics(&self) -> Option<TableStats> {
        self.table.statistics()
    }

    fn scan_units(&self) -> Option<u64> {
        self.table.scan_units()
    }

    fn pinned(&self) -> bool {
        self.table.pinned()
    }

    fn capabilities(&self) -> TableCapabilities {
        if self.table.inner.latest.is_some() {
            capabilities()
        } else {
            TableCapabilities::default()
        }
    }

    fn writer(&self, request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        self.capabilities()
            .check(&request.mode, &request.table_name)?;
        let inner = &self.table.inner;
        let Some(table) = &inner.latest else {
            return Err(crate::error::internal("a Lance version takes no writes"));
        };
        let rows = &request.input_schema;
        let stored: Schema = schema_59_to_60(&(&inner.stored).into())?;
        let (target, stored) = match request.mode {
            WriteMode::Append => (
                Target::Append(Arc::clone(table)),
                existing_schema(rows, &stored)?,
            ),
            // The table keeps its own types (vectors, NOT NULL) when the rows have its columns.
            _ if same_columns(rows, self.table.schema()) => (
                Target::Overwrite(Arc::clone(table)),
                existing_schema(rows, &stored)?,
            ),
            _ => (
                Target::Overwrite(Arc::clone(table)),
                new_schema(rows, &request.table_name)?,
            ),
        };
        Ok(Arc::new(LanceWrite::new(Job {
            handle: self.handle.clone(),
            session: table.session(),
            uri: table.uri().to_owned(),
            name: request.table_name.clone(),
            target,
            stored,
            options: LanceWriteOptions::parse(&request.options)?,
            idempotency_key: request.idempotency_key(),
        })))
    }

    fn row_level(&self, op: RowLevelOperation) -> Option<Arc<dyn RowLevelTable>> {
        LanceRowLevel::new(&self.table, &self.handle, op).map(|table| Arc::new(table) as _)
    }
}

/// A table that does not exist yet: its first write makes it.
#[derive(Debug)]
pub struct NewLanceTable {
    location: LanceLocation,
    schema: SchemaRef,
    handle: Handle,
}

impl NewLanceTable {
    /// A table with the columns of `schema` at `location`, written by tasks on `handle`.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a column that Lance cannot store.
    pub fn new(
        location: LanceLocation,
        schema: SchemaRef,
        handle: Handle,
    ) -> Result<Self, KrishivError> {
        new_schema(&schema, location.name())?;
        Ok(Self {
            location,
            schema,
            handle,
        })
    }
}

impl TableProvider for NewLanceTable {
    /// No rows.
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        MemoryTable::new(Arc::clone(&self.schema), Vec::new()).scan()
    }

    fn capabilities(&self) -> TableCapabilities {
        capabilities()
    }

    fn writer(&self, request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        self.capabilities()
            .check(&request.mode, &request.table_name)?;
        if !same_columns(&request.input_schema, &self.schema) {
            return Err(crate::error::internal(
                "the rows do not have the columns of the new Lance table",
            ));
        }
        Ok(Arc::new(LanceWrite::new(Job {
            handle: self.handle.clone(),
            session: self.location.session(self.location.io().clone())?.inner,
            uri: self.location.uri().to_owned(),
            name: request.table_name.clone(),
            target: Target::Create,
            // The declared columns, which carry the NOT NULL and the vector lengths.
            stored: new_schema(&self.schema, &request.table_name)?,
            options: LanceWriteOptions::parse(&request.options)?,
            idempotency_key: request.idempotency_key(),
        })))
    }
}

/// Whether two engine schemas have the same column names and types in the same order. Whether nulls
/// are allowed, metadata and the kind of list do not count.
fn same_columns(left: &Schema, right: &Schema) -> bool {
    let (left, right) = (left.fields(), right.fields());
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(l, r)| l.name() == r.name() && same_type(l.data_type(), r.data_type()))
}

fn same_type(left: &ArrowType, right: &ArrowType) -> bool {
    match (left, right) {
        (ArrowType::Struct(l), ArrowType::Struct(r)) => {
            l.len() == r.len()
                && l.iter()
                    .zip(r)
                    .all(|(l, r)| l.name() == r.name() && same_type(l.data_type(), r.data_type()))
        }
        // The names inside a map differ between writers.
        (ArrowType::Map(l, _), ArrowType::Map(r, _)) => match (l.data_type(), r.data_type()) {
            (ArrowType::Struct(l), ArrowType::Struct(r)) => {
                l.len() == r.len()
                    && l.iter()
                        .zip(r)
                        .all(|(l, r)| same_type(l.data_type(), r.data_type()))
            }
            _ => false,
        },
        _ => match (item(left), item(right)) {
            (Some(l), Some(r)) => same_type(l.data_type(), r.data_type()),
            _ => left == right,
        },
    }
}

/// The item of any kind of list.
fn item(list: &ArrowType) -> Option<&Field> {
    match list {
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::FixedSizeList(f, _) => Some(f),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn columns_are_the_same_whatever_the_nulls_and_the_kind_of_list() {
        let list = |nullable| Arc::new(Field::new("item", ArrowType::Float32, nullable));
        let schema = |name: &str, t: ArrowType| Schema::new(vec![Field::new(name, t, true)]);
        let vector = schema("v", ArrowType::FixedSizeList(list(true), 2));
        assert!(same_columns(
            &schema("v", ArrowType::List(list(false))),
            &vector
        ));
        assert!(!same_columns(
            &schema("w", ArrowType::List(list(true))),
            &vector
        ));
        assert!(!same_columns(&schema("v", ArrowType::Float32), &vector));
        let doubles = Arc::new(Field::new("item", ArrowType::Float64, true));
        assert!(!same_columns(
            &schema("v", ArrowType::List(doubles)),
            &vector
        ));
    }
}
