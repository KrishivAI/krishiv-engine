// SPDX-License-Identifier: Apache-2.0
//! The connector tables of a query's scans (IE-11d, experimental): opened for execution before
//! planning, as file tables are, because the planner's table lookup is not async.

use std::sync::{Arc, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{OpenMode, OpenRequest};
use krishiv_exec::connector::{
    ConnectorRegistry, ConnectorTable, error_redactions, krishiv_error, open_arguments,
    resolve_references, sdk_options,
};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::{LogicalPlan, ReadSource};

use super::QueryCatalog;
use super::scans::collect_scans;

impl QueryCatalog {
    /// Opens, in execute mode with the schema the analyzer bound, the table of each connector read
    /// of `plan` (subqueries included), once per distinct read.
    ///
    /// # Errors
    /// `DATA_SOURCE_NOT_FOUND`, `KRISHIV_SECRET_*`, `KRISHIV_CONNECTOR_*` from the connector's `open`.
    pub(crate) async fn open_connectors(
        &self,
        plan: &LogicalPlan,
        registry: &ConnectorRegistry,
        enabled: bool,
    ) -> Result<(), KrishivError> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        for scan in scans {
            let source @ ReadSource::Connector { name, options, .. } = &scan.source else {
                continue;
            };
            if self.connector_table(source).is_some() {
                continue;
            }
            // A stored view's plan carries its connector scans as resolved, so the analyzer's
            // check of a fresh read does not see them: the flag is asked here too.
            if !enabled {
                return Err(krishiv_common::error::KrishivExperimentalFeatureDisabled {
                    feature: "the connector SDK".to_owned(),
                    key: krishiv_exec::connector::SDK_KEY.to_owned(),
                }
                .into());
            }
            let connector = registry.get(name)?;
            // The table is registered under `source`, which keeps the references: only the
            // connector sees the values.
            let resolved = resolve_references(options, &self.scans.io).await?;
            let opts = error_redactions(&*connector, sdk_options(name, &resolved)?);
            let schema = Arc::new(arrow_schema::Schema::new(
                scan.output
                    .iter()
                    .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
                    .collect::<Vec<_>>(),
            ));
            let (request_options, paths) = open_arguments(name, &resolved, Vec::new())?;
            let mut req = OpenRequest::analyze(request_options, paths, None);
            req.mode = OpenMode::Execute {
                schema,
                snapshot: None,
            };
            let table = connector
                .open(&req)
                .await
                .map_err(|e| krishiv_error(name, &opts, &e))?;
            self.connector_tables
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((
                    source.clone(),
                    Arc::new(
                        ConnectorTable::new(name.clone(), opts, table)
                            .with_secrets(options, &self.scans.io),
                    ),
                ));
        }
        Ok(())
    }

    /// Registers an opened connector table for `source`, as [`Self::open_connectors`] does for a
    /// scan: the target of a write, which no plan scans.
    pub(crate) fn add_connector_table(&self, source: ReadSource, table: Arc<ConnectorTable>) {
        self.connector_tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((source, table));
    }

    fn connector_table(&self, source: &ReadSource) -> Option<Arc<ConnectorTable>> {
        self.connector_tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(s, _)| s == source)
            .map(|(_, t)| Arc::clone(t))
    }

    /// The table [`Self::open_connectors`] opened for `source`.
    pub(super) fn connector_provider(
        &self,
        source: &ReadSource,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        match self.connector_table(source) {
            Some(t) => Ok(t),
            None => Err(krishiv_common::error::InternalError {
                message: "a scan of a connector that was not opened before planning".to_owned(),
            }
            .into()),
        }
    }
}
