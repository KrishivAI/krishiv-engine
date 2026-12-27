// SPDX-License-Identifier: Apache-2.0
//! The connector tables of a query's scans (IE-11d, experimental): opened for execution before
//! planning, as file tables are, because the planner's table lookup is not async.

use std::sync::{Arc, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{OpenMode, OpenRequest};
use krishiv_exec::connector::{
    ConnectorRegistry, ConnectorTable, krishiv_error, open_arguments, sdk_options,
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
    /// `DATA_SOURCE_NOT_FOUND`, `KRISHIV_CONNECTOR_*` from the connector's `open`.
    pub(crate) async fn open_connectors(
        &self,
        plan: &LogicalPlan,
        registry: &ConnectorRegistry,
        enabled: bool,
    ) -> Result<(), KrishivError> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        for scan in scans {
            let source @ ReadSource::Connector {
                name,
                options,
                version,
                ..
            } = &scan.source
            else {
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
            // A fresh read takes its version from this registry; a stored plan keeps the one it
            // was analyzed with, whose options another major version may read differently.
            let registered = registry.version(name)?.major;
            if let Some(planned) = version.map(|v| v.major)
                && planned != registered
            {
                return Err(krishiv_common::error::KrishivConnectorUnavailable {
                    connector: name.clone(),
                    reason: format!(
                        "the plan was made with major version {planned} of it, and major version \
                         {registered} is registered."
                    ),
                }
                .into());
            }
            let opts = sdk_options(name, options)?;
            let schema = Arc::new(arrow_schema::Schema::new(
                scan.output
                    .iter()
                    .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
                    .collect::<Vec<_>>(),
            ));
            let (request_options, paths) = open_arguments(name, options, Vec::new())?;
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
                    Arc::new(ConnectorTable::new(name.clone(), opts, table)),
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
