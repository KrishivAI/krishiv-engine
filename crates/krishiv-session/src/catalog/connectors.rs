// SPDX-License-Identifier: Apache-2.0
//! The connector tables of a query's scans (IE-11d, experimental): opened for execution before
//! planning, as file tables are, because the planner's table lookup is not async.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};

use krishiv_common::error::{KrishivConnectorUnavailable, KrishivError};
use krishiv_connector_sdk::{Connector, OpenMode, OpenRequest};
use krishiv_exec::connector::{
    ConnectorRegistry, ConnectorTable, krishiv_error, open_arguments, open_options, sdk_options,
};
use krishiv_exec::physical::{
    PhysicalPlan, PlannedConnectorScan, ScanId, ScanSplits, TaskSpec, assign_connector_splits,
    whole_connector_splits,
};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::{ConnectorVersion, LogicalPlan, ReadSource};

use super::QueryCatalog;
use super::scans::collect_scans;

/// The connector a plan reads through, when this process has one the plan can run on: a plan made
/// with version `planned` runs on the same major version, at that minor version or a later one
/// (`KRISHIV_CONNECTOR_UNAVAILABLE` otherwise): an older one may not know an option or an opaque
/// byte the plan carries. A plan that states no version was never analyzed against a connector, so an unknown
/// name in it is `DATA_SOURCE_NOT_FOUND`.
fn usable_connector(
    registry: &ConnectorRegistry,
    name: &str,
    planned: Option<ConnectorVersion>,
) -> Result<Arc<dyn Connector>, KrishivError> {
    let Some(planned) = planned else {
        return registry.get(name);
    };
    let unavailable = |reason: String| -> KrishivError {
        KrishivConnectorUnavailable {
            connector: name.to_owned(),
            reason,
        }
        .into()
    };
    let (Ok(connector), Ok(here)) = (registry.get(name), registry.version(name)) else {
        return Err(unavailable(format!(
            "the plan was made with version {}.{}, and no connector of that name is registered here.",
            planned.major, planned.minor
        )));
    };
    if here.major != planned.major || here.minor < planned.minor {
        return Err(unavailable(format!(
            "the plan was made with version {}.{}, and version {}.{} is registered here.",
            planned.major, planned.minor, here.major, here.minor
        )));
    }
    Ok(connector)
}

/// Gives each task its splits of the `planned` connector scans of `plan`: a scan of the streaming
/// pipeline is shared out, any other (a build side, a subquery) is read whole by every task.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the distributed scheduler is the caller; unit tests cover it until then"
    )
)]
pub(super) fn deal(
    specs: &mut [TaskSpec],
    plan: &PhysicalPlan,
    planned: &BTreeMap<ScanId, PlannedConnectorScan>,
) {
    let whole = whole_connector_splits(plan, planned);
    for spec in specs.iter_mut() {
        spec.scans.extend(whole.clone());
    }
    let tasks = specs.len();
    for scan in super::streaming_leaves(plan.root()).0 {
        let Some(planned) = planned.get(&scan.id) else {
            continue;
        };
        for (spec, splits) in specs
            .iter_mut()
            .zip(assign_connector_splits(planned, tasks))
        {
            spec.scans.insert(scan.id, ScanSplits::Connector(splits));
        }
    }
}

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
            let source @ ReadSource::Connector {
                name,
                options,
                version,
                snapshot,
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
            let connector = usable_connector(registry, name, *version)?;
            // The table is registered under `source`, which keeps the references: only the
            // connector sees the values.
            let resolved = open_options(connector.as_ref(), options, &self.scans.io).await?;
            let opts = sdk_options(name, &resolved.all)?;
            let schema = Arc::new(arrow_schema::Schema::new(
                scan.output
                    .iter()
                    .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
                    .collect::<Vec<_>>(),
            ));
            let (request_options, paths) = open_arguments(name, &resolved.handed, Vec::new())?;
            let mut req = OpenRequest::analyze(request_options, paths, None);
            req.mode = OpenMode::Execute {
                schema,
                snapshot: *snapshot,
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

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::sync::Arc;

    use krishiv_common::error::ErrorClass;
    use krishiv_connector_sdk::{BoxFuture, Connector, ConnectorError, OpenRequest, Table};
    use krishiv_exec::connector::ConnectorRegistry;

    use super::usable_connector;

    struct Named;

    impl Connector for Named {
        fn name(&self) -> Cow<'_, str> {
            Cow::Borrowed("named")
        }
        fn version(&self) -> krishiv_connector_sdk::ConnectorVersion {
            krishiv_connector_sdk::ConnectorVersion::new(2, 3)
        }
        fn open<'a>(
            &'a self,
            _: &'a OpenRequest,
        ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
            Box::pin(async { Err(ConnectorError::unsupported("not opened")) })
        }
    }

    #[test]
    fn a_plan_runs_on_its_connectors_major_version_at_its_minor_or_later() {
        let registry = ConnectorRegistry::new();
        registry.register(Arc::new(Named)).unwrap();
        let version = |major, minor| Some(krishiv_plan::ConnectorVersion { major, minor });
        assert!(usable_connector(&registry, "named", version(2, 0)).is_ok());
        assert!(usable_connector(&registry, "named", version(2, 3)).is_ok());
        let older = usable_connector(&registry, "named", version(2, 4))
            .err()
            .unwrap();
        assert_eq!(older.error_class(), ErrorClass::KrishivConnectorUnavailable);
        assert!(older.to_string().contains("2.4"), "{older}");

        let err = usable_connector(&registry, "named", version(1, 4))
            .err()
            .unwrap();
        assert_eq!(err.error_class(), ErrorClass::KrishivConnectorUnavailable);
        let text = err.to_string();
        assert!(
            ["named", "1.4", "2.3"].iter().all(|s| text.contains(s)),
            "{text}"
        );
    }

    #[test]
    fn a_plan_of_a_connector_not_registered_here_names_it() {
        let err = usable_connector(
            &ConnectorRegistry::new(),
            "gone",
            Some(krishiv_plan::ConnectorVersion { major: 1, minor: 0 }),
        )
        .err()
        .unwrap();
        assert_eq!(err.error_class(), ErrorClass::KrishivConnectorUnavailable);
        assert!(err.to_string().contains("gone"), "{err}");
    }
}
