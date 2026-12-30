// SPDX-License-Identifier: Apache-2.0
//! `postgres-cdc` as a connector of the SDK: streaming reads only.
//!
//! The crate opens no socket (ADR 0068), so the host of the connector gives it the reader of
//! a slot through [`Slots`].

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::{BoxFuture, FutureExt, ready};
use krishiv_connector_sdk::{
    Connector, ConnectorError, ConnectorVersion, OpenRequest, OptionValue, Options, StreamContext,
    StreamSource, Table,
};

use super::create::TableName;
use super::options::{self, SlotOptions};
use super::source::PostgresReader;

const FORMAT: &str = "postgres-cdc";

/// A table that the slot's reader has attached.
#[derive(Debug, Clone)]
pub struct AttachedTable {
    /// The reader of the slot. All tables of one slot share it.
    pub reader: PostgresReader,
    /// The table's number in the slot.
    pub number: u32,
    /// The columns of the table's rows.
    pub rows: SchemaRef,
}

/// The slots of the host.
///
/// The host owns the server connection, its TLS, the address check and the reader's driver.
/// It returns the same reader for all tables of one slot; the connector keeps none.
pub trait Slots: Send + Sync + std::fmt::Debug {
    /// The reader of the slot in `slot`, with `table` attached to it.
    fn open<'a>(
        &'a self,
        slot: &'a SlotOptions,
        table: &'a TableName,
        cx: StreamContext,
    ) -> BoxFuture<'a, Result<AttachedTable, ConnectorError>>;
}

/// The `postgres-cdc` connector over the host's [`Slots`].
#[derive(Debug)]
pub struct PostgresConnector {
    slots: Arc<dyn Slots>,
}

impl PostgresConnector {
    /// A connector whose slots are `slots`.
    #[must_use]
    pub fn new(slots: Arc<dyn Slots>) -> Self {
        Self { slots }
    }
}

impl Connector for PostgresConnector {
    fn name(&self) -> Cow<'_, str> {
        FORMAT.into()
    }

    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(1, 0)
    }

    fn open<'a>(
        &'a self,
        _: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        ready(Err(ConnectorError::unsupported(
            "batch reads of postgres-cdc",
        )))
        .boxed()
    }

    fn open_stream<'a>(
        &'a self,
        req: &'a OpenRequest,
        cx: StreamContext,
    ) -> BoxFuture<'a, Result<Arc<dyn StreamSource>, ConnectorError>> {
        async move {
            let given = plain(&req.options);
            let slot = SlotOptions::parse(&given)?;
            let table = options::table(&given)?;
            let columns = options::columns(&given)?;
            let attached = self.slots.open(&slot, &table, cx).await?;
            let source = attached
                .reader
                .source(attached.number, attached.rows)
                .await?
                .with_columns(columns)?;
            Ok(Arc::new(source) as Arc<dyn StreamSource>)
        }
        .boxed()
    }
}

/// The options as text. The connector declares no options, so the engine treats every value
/// as sensitive.
fn plain(options: &Options) -> BTreeMap<String, String> {
    options
        .keys()
        .filter_map(|key| {
            let value = match options.get(key)? {
                OptionValue::Plain(text) => text.clone(),
                OptionValue::Secret(secret) => secret.expose().to_owned(),
                _ => return None,
            };
            Some((key.to_owned(), value))
        })
        .collect()
}

#[cfg(test)]
#[path = "connector_tests.rs"]
mod tests;
