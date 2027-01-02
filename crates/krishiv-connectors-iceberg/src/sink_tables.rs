// SPDX-License-Identifier: Apache-2.0
//! What the dynamic Iceberg sink asks of a catalog (design `0.4-iceberg-dynamic-sink.md`): the
//! table under a name as it is now, a new table and a new namespace. The catalog client
//! implements [`SinkTables`]; the sink decides what to do with each answer.
//!
//! No `iceberg` type crosses this boundary: the request for a new table is the JSON body of the
//! REST specification's `createTable`.

use async_trait::async_trait;
use krishiv_common::error::KrishivError;
use serde_json::Value;

use crate::IcebergTable;

/// What a catalog has under a name.
#[derive(Debug)]
#[non_exhaustive]
pub enum NamedTable {
    /// A table, opened for writing: it commits through the catalog.
    Table(Box<IcebergTable>),
    /// A view, which no rows can be written to.
    View,
    /// The catalog says that there is nothing.
    Missing,
}

/// A catalog's answer to the creation of a table or a namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CreateOutcome {
    /// It was created.
    Done,
    /// Something with this name is there already.
    Exists,
    /// The namespace that should hold it is not there.
    Missing,
    /// The request may have worked or not, for this reason (Krishiv's text).
    Unknown(String),
}

/// The tables of one catalog, for one caller. An `Err` says that the catalog refused the request
/// or did not receive it; a request that may have arrived is [`CreateOutcome::Unknown`].
#[async_trait]
pub trait SinkTables: std::fmt::Debug + Send + Sync {
    /// Asks the catalog for `namespace.name`; the answer never comes from a cache.
    async fn open(&self, namespace: &[String], name: &str) -> Result<NamedTable, KrishivError>;

    /// Creates `namespace.name`. `request` is the body of `createTable`: `name`, `schema`,
    /// `partition-spec`, `properties` and `stage-create`. It is sent once.
    async fn create_table(
        &self,
        namespace: &[String],
        name: &str,
        request: &Value,
    ) -> Result<CreateOutcome, KrishivError>;

    /// Creates `namespace`, whose parent must be there. The request is sent once.
    async fn create_namespace(&self, namespace: &[String]) -> Result<CreateOutcome, KrishivError>;
}
