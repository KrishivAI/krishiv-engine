// SPDX-License-Identifier: Apache-2.0
//! The sink's catalog over [`SinkTables`]: where [`super::create`] looks and creates, and where
//! [`super::resolve`] loads the tables that a task writes to.

use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use serde_json::{Value, json};

use super::super::table::IcebergTable;
use super::create::{Catalog, Created, NewTableSpec, Opened};
use super::resolve::{Found, Loader, full_name};
use super::route::Target;
use super::task::OpenTable;
use crate::sink_tables::{CreateOutcome, NamedTable, SinkTables};

/// The catalog of one sink.
#[derive(Debug, Clone)]
pub(crate) struct SinkCatalog {
    tables: Arc<dyn SinkTables>,
    /// The sink's target file size; each table's own property when `None`.
    target_bytes: Option<u64>,
}

impl SinkCatalog {
    pub(crate) fn new(tables: Arc<dyn SinkTables>, target_bytes: Option<u64>) -> Self {
        Self {
            tables,
            target_bytes,
        }
    }
}

#[async_trait::async_trait]
impl Catalog for SinkCatalog {
    async fn open(&self, name: &Target) -> Result<Opened, KrishivError> {
        Ok(
            match self.tables.open(&name.namespace, &name.table).await? {
                NamedTable::Table(table) => match table.committer {
                    Some(committer) => Opened::Table(committer),
                    None => return Err(read_only(name)),
                },
                NamedTable::View => Opened::View,
                NamedTable::Missing => Opened::Missing,
            },
        )
    }

    async fn create_table(
        &self,
        name: &Target,
        table: &NewTableSpec,
    ) -> Result<Created, KrishivError> {
        let request = request(&name.table, table)?;
        let answer = self
            .tables
            .create_table(&name.namespace, &name.table, &request)
            .await?;
        Ok(answer.into())
    }

    async fn create_namespace(&self, namespace: &[String]) -> Result<Created, KrishivError> {
        Ok(self.tables.create_namespace(namespace).await?.into())
    }
}

#[async_trait::async_trait]
impl Loader for SinkCatalog {
    type Table = OpenTable;

    /// A view is no table here: the changer, which is asked next, refuses the name for it.
    async fn load(&self, name: &Target) -> Result<Option<Found<OpenTable>>, KrishivError> {
        match self.tables.open(&name.namespace, &name.table).await? {
            NamedTable::Table(table) if table.committer.is_none() => Err(read_only(name)),
            NamedTable::Table(table) => Ok(Some(found(&table, self.target_bytes))),
            NamedTable::View | NamedTable::Missing => Ok(None),
        }
    }
}

impl From<CreateOutcome> for Created {
    fn from(outcome: CreateOutcome) -> Self {
        match outcome {
            CreateOutcome::Done => Self::Done,
            CreateOutcome::Exists => Self::Exists,
            CreateOutcome::Missing => Self::Missing,
            CreateOutcome::Unknown(reason) => Self::Unknown(reason),
        }
    }
}

fn found(table: &IcebergTable, target: Option<u64>) -> Found<OpenTable> {
    let metadata = table.table.metadata_ref();
    Found {
        uuid: metadata.uuid().to_string(),
        schema: metadata.current_schema().as_struct().clone(),
        table: OpenTable {
            metadata,
            registered: table.registered.clone(),
            target,
        },
    }
}

pub(super) fn read_only(name: &Target) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!(
            "a streaming write to {}: the catalog serves it read-only",
            full_name(name)
        ),
    }
    .into()
}

/// The `createTable` body for `table`.
fn request(name: &str, table: &NewTableSpec) -> Result<Value, KrishivError> {
    let mut partition = json_of(&table.partition)?;
    // Java's parser of the request requires the id, which iceberg-rust leaves out when unset.
    if let Some(spec) = partition.as_object_mut() {
        spec.entry("spec-id").or_insert(json!(0));
    }
    Ok(json!({
        "name": name,
        "schema": json_of(&table.schema)?,
        "partition-spec": partition,
        "properties": table.properties,
        "stage-create": false,
    }))
}

fn json_of<T: serde::Serialize>(value: &T) -> Result<Value, KrishivError> {
    serde_json::to_value(value).map_err(|e| {
        InternalError {
            message: format!("a new Iceberg table that does not serialize: {e}"),
        }
        .into()
    })
}

#[cfg(test)]
mod tests;
