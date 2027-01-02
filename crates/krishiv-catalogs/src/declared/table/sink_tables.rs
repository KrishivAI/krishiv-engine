// SPDX-License-Identifier: Apache-2.0
//! The tables of a declared REST catalog for the dynamic Iceberg sink: [`SinkTables`] over the
//! catalog's client, for the caller that started the query.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::{CreateOutcome, NamedTable, SinkTables};
use krishiv_session::catalog_registry::{CatalogCaller, ScanInputs};
use serde_json::Value;

use super::{
    RestCatalog, RestProcedureTables, invalidate_table, may_have_landed, off_workers, unsupported,
};
use crate::declared::rest_caller;
use crate::iceberg_rest::types::error_model;
use crate::iceberg_rest::{CommitFailure, CommitReply, RestError, RestLimits};

/// The tables of one catalog as `caller` sees and changes them.
pub(crate) struct RestSinkTables {
    catalog: RestCatalog,
    caller: CatalogCaller,
    inputs: ScanInputs,
}

impl std::fmt::Debug for RestSinkTables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestSinkTables")
            .field("catalog", &self.catalog.name)
            .finish_non_exhaustive()
    }
}

impl RestSinkTables {
    /// The tables of `catalog` for `caller`, their files read and written through `inputs`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a catalog declared read-only.
    pub(crate) fn new(
        catalog: RestCatalog,
        caller: CatalogCaller,
        inputs: ScanInputs,
    ) -> Result<Self, KrishivError> {
        if !catalog.writes {
            return Err(unsupported(format!(
                "a streaming write to the catalog {} (it is declared read-only: set option.write = true)",
                super::quoted(&catalog.name)
            )));
        }
        Ok(Self {
            catalog,
            caller,
            inputs,
        })
    }

    /// The outcome of a creation of `what`.
    fn settled(
        &self,
        what: &str,
        answer: Result<CommitReply, CommitFailure>,
    ) -> Result<CreateOutcome, KrishivError> {
        let refusal =
            |e: RestError| e.into_error(self.catalog.client.name(), what, &RestLimits::default());
        let reply = match answer {
            Ok(reply) => reply,
            Err(f) if f.sent => return Ok(CreateOutcome::Unknown(f.reason)),
            Err(f) => return Err(refusal(RestError::Transport(f.reason))),
        };
        if (200..300).contains(&reply.status) {
            return Ok(CreateOutcome::Done);
        }
        if reply.status >= 500 {
            return Ok(CreateOutcome::Unknown(format!(
                "the catalog answered with HTTP status {}",
                reply.status
            )));
        }
        let (kind, message) = error_model(&reply.body);
        match (reply.status, kind.as_deref()) {
            (409, Some("AlreadyExistsException")) => Ok(CreateOutcome::Exists),
            (404, Some("NoSuchNamespaceException")) => Ok(CreateOutcome::Missing),
            (status, _) => Err(refusal(RestError::Status {
                status,
                kind,
                message,
            })),
        }
    }
}

/// The answer to a creation whose blocking call ended without one: it may have been sent.
fn unfinished() -> CommitFailure {
    CommitFailure {
        sent: true,
        reason: "the create call did not finish".to_owned(),
    }
}

#[async_trait]
impl SinkTables for RestSinkTables {
    async fn open(&self, namespace: &[String], name: &str) -> Result<NamedTable, KrishivError> {
        let catalog = &self.catalog;
        let who = rest_caller(&self.caller);
        let (ns, table) = (namespace.to_vec(), name.to_owned());
        // Read before the request, as in `RestCatalog::loaded`.
        let drops = catalog.vended.drops();
        let found = catalog
            .blocking(move |c| {
                Ok(match c.load_table_as(&who, &ns, &table)? {
                    Some(found) => Ok(found),
                    None => Err(c.is_view_as(&who, &ns, &table)?),
                })
            })
            .await?;
        let found = match found {
            Ok(found) => found,
            Err(true) => return Ok(NamedTable::View),
            Err(false) => return Ok(NamedTable::Missing),
        };
        let loaded = catalog.keep(namespace, name, found, drops, false)?;
        // One per call: it keeps the storage registration of every table that it opens, and a
        // query that runs for months opens its tables again and again. The sink uses the I/O
        // that the table holds, never the registered name.
        let tables = RestProcedureTables {
            catalog: catalog.clone(),
            caller: self.caller.clone(),
            inputs: self.inputs.clone(),
            alters: false,
            registrations: Mutex::default(),
        };
        let table = tables
            .built(namespace.to_vec(), name.to_owned(), &loaded)
            .await?;
        Ok(NamedTable::Table(Box::new(table)))
    }

    async fn create_table(
        &self,
        namespace: &[String],
        name: &str,
        request: &Value,
    ) -> Result<CreateOutcome, KrishivError> {
        let catalog = &self.catalog;
        let client = Arc::clone(&catalog.client);
        let who = rest_caller(&self.caller);
        let (ns, table, body) = (namespace.to_vec(), name.to_owned(), request.clone());
        let (cache, epoch) = (Arc::clone(&catalog.cache), Arc::clone(&catalog.epoch));
        // Invalidated inside the blocking call, as a commit does, so that a query that is
        // cancelled meanwhile leaves no stale answer.
        let answer = off_workers(move || {
            let out = client.post_new_table_as(&who, &ns, &table, &body);
            if may_have_landed(&out) {
                invalidate_table(&cache, &epoch, &ns, &table);
            }
            out
        })
        .await
        .unwrap_or_else(|_| {
            invalidate_table(&catalog.cache, &catalog.epoch, namespace, name);
            Err(unfinished())
        });
        self.settled(&catalog.relation(namespace, name), answer)
    }

    async fn create_namespace(&self, namespace: &[String]) -> Result<CreateOutcome, KrishivError> {
        let client = Arc::clone(&self.catalog.client);
        let who = rest_caller(&self.caller);
        let ns = namespace.to_vec();
        let answer = off_workers(move || client.post_new_namespace_as(&who, &ns))
            .await
            .unwrap_or_else(|_| Err(unfinished()));
        let (last, above) = namespace
            .split_last()
            .map_or(("", namespace), |(l, a)| (l, a));
        self.settled(&self.catalog.relation(above, last), answer)
    }
}

#[cfg(test)]
mod tests;
