// SPDX-License-Identifier: Apache-2.0
//! Reads of a table its REST catalog plans (`scan-planning-mode = server`; design `0.4-ice-rest-plan.md` §4): the
//! connector's [`RestPlanTransport`] over the declared catalog's client, for the caller that loaded the table.
//!
//! The plan is asked for each time a query runs, just before it reads, with the filter and the columns of the scan
//! ([`PlannedReads`]), for the snapshot of the metadata already loaded, before any storage is touched. Opening the
//! table and `EXPLAIN` ask nothing. With `storage = vended`, credentials the plan brings are this scan's alone: they are kept in a cache of
//! their own (never the table's, which other scans read) and renewed with `credentials?planId=`; a plan without any
//! is read with the table's. Without vended storage they are dropped, as `loadTable`'s are.
//!
//! Every file location of a plan is checked like the table's own before storage is asked for it.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use krishiv_common::config::{CATALOG_MAX_METADATA_BYTES, Config, ConfigValue};
use krishiv_common::error::{KrishivCatalogFailure, KrishivError};
use krishiv_common::secret::SecretString;
use krishiv_connectors_iceberg::ServerReads;
use krishiv_connectors_iceberg::plan::{TableSnapshot, VersionSpec};
use krishiv_connectors_iceberg::rest_plan::{
    PlanLimits, PlanRequest, RestPlanTransport, ServerPlan,
};
use krishiv_exec::ScanPushdown;
use krishiv_exec::files::PathLocator;
use krishiv_exec::planner::TableProvider;
use krishiv_plan::analyzer::BoxFuture;
use krishiv_session::catalog_registry::ScanInputs;

use super::super::vended::{
    Instance, VendedAnswer, VendedCache, VendedClock, VendedFetch, VendedOp, VendedRead,
    refused_for,
};
use super::{Loaded, RestTable, off_workers, unsupported};
use crate::iceberg_rest::{RestCaller, RestClient};
use crate::location::LocationRule;

/// Bytes of all answers of one plan when the configuration has no usable `krishiv.catalog.maxMetadataBytes`.
const DEFAULT_MAX_BYTES: u64 = 256 << 20;

/// The planning endpoints of one table for the caller that loaded it.
#[derive(Clone)]
pub(super) struct Planner {
    pub(super) client: Arc<RestClient>,
    pub(super) caller: RestCaller,
    pub(super) namespace: Vec<String>,
    pub(super) table: String,
    pub(super) relation: String,
    /// The table's own `token` ([`Loaded::table_token`]), until the catalog refuses it.
    pub(super) token: Arc<Mutex<Option<SecretString>>>,
}

/// The reads of one planned table in one query: each asks the catalog for its files, then opens them.
pub(super) struct PlannedReads {
    pub(super) table: Arc<RestTable>,
    pub(super) inputs: ScanInputs,
}

impl ServerReads for PlannedReads {
    fn read(
        &self,
        request: PlanRequest,
    ) -> BoxFuture<'static, Result<Arc<dyn ScanPushdown>, KrishivError>> {
        let (table, inputs) = (Arc::clone(&self.table), self.inputs.clone());
        Box::pin(async move {
            // The registration ends here: one kept per execution would grow with every run of the query. The
            // scan's I/O keeps the paths, and with them the store of the plan's credentials, until its sources end.
            let (provider, _registration) = table.open_files(&inputs, false, Some(request)).await?;
            provider.scan()
        })
    }
}

impl std::fmt::Debug for Planner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Planner")
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

impl Planner {
    /// Refuses an encrypted `snapshot` before the table is opened for its schemas: that needs the key of the
    /// manifest list, which the metadata alone does not open. [`ServerPlan::fetch`] refuses it too.
    pub(super) fn check_plain(&self, snapshot: &TableSnapshot) -> Result<(), KrishivError> {
        if snapshot.encrypted {
            return Err(self.refuse("the snapshot is encrypted".to_owned()));
        }
        Ok(())
    }

    /// The catalog's answer to `request` for `loaded` at `spec`.
    pub(super) async fn plan(
        &self,
        loaded: &Loaded,
        spec: &VersionSpec,
        request: PlanRequest,
        config: &Config,
    ) -> Result<ServerPlan, KrishivError> {
        let snapshot = loaded.metadata.snapshot(spec)?;
        let max_bytes = config
            .get(&CATALOG_MAX_METADATA_BYTES)
            .and_then(ConfigValue::as_size)
            .unwrap_or(DEFAULT_MAX_BYTES);
        let limits = PlanLimits::new(max_bytes);
        let transport: Arc<dyn RestPlanTransport> = Arc::new(self.clone());
        let fetch = async {
            let plan = ServerPlan::fetch(transport, &snapshot, request, &limits).await?;
            self.call(move |p| {
                p.client
                    .check_plan_locations(&p.namespace, &p.table, plan.locations())?;
                Ok(plan)
            })
            .await
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            return fetch.await;
        }
        // The caller's thread is a blocking one already; the fetch needs a runtime for its waits.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| unsupported(format!("planning a scan at the REST catalog ({e})")))?
            .block_on(fetch)
    }

    /// The paths of a scan with the credentials `planned` brought; `None` when it brought none.
    pub(super) async fn paths(
        &self,
        planned: &mut ServerPlan,
        table: &VendedRead,
        loaded: &Loaded,
        inputs: &ScanInputs,
    ) -> Result<Option<Arc<dyn PathLocator>>, KrishivError> {
        let list = planned.take_credentials();
        if list.is_empty() {
            return Ok(None);
        }
        let credentials = self
            .client
            .plan_credentials(&self.namespace, &self.table, &list)?;
        let cache = Arc::new(VendedCache::with_clock(Arc::clone(table.cache.clock())));
        let instance = Instance::register(&cache);
        let answer = VendedAnswer::at(
            credentials,
            BTreeMap::new(),
            loaded.metadata.location().to_owned(),
            cache.now(),
        );
        let read = VendedRead {
            key: (
                instance.id,
                // The same caller and token as the table's own answer.
                table.key.1.clone(),
                self.namespace.clone(),
                self.table.clone(),
                VendedOp::Read,
            ),
            cache,
            identity: table.identity.clone(),
            delegated: table.delegated,
            refetch: Arc::new(PlanRefetch {
                planner: self.clone(),
                plan_id: planned.plan_id().map(str::to_owned),
                location: loaded.metadata.location().to_owned(),
                _instance: instance,
            }),
        };
        let paths = read
            .paths(
                inputs,
                Some(Arc::new(answer)),
                &loaded.metadata_location,
                &self.relation,
            )
            .await?
            .ok_or_else(|| refused_for(&*read.refetch, LocationRule::NoVendedCredential))?;
        Ok(Some(paths))
    }
}

/// [`VendedFetch`] of one plan's credentials.
#[derive(Debug)]
struct PlanRefetch {
    planner: Planner,
    plan_id: Option<String>,
    location: String,
    /// Keeps the scan's cache answering while a store may still ask it.
    _instance: Arc<Instance>,
}

impl VendedFetch for PlanRefetch {
    fn catalog(&self) -> &str {
        self.planner.client.name()
    }

    fn relation(&self) -> &str {
        &self.planner.relation
    }

    /// The table's own credentials never stand in for the plan's: the catalog may have planned files they do not
    /// open, or given the scan less than the table.
    fn fetch_blocking(
        &self,
        _token: Option<&SecretString>,
        clock: &VendedClock,
    ) -> Result<VendedAnswer, KrishivError> {
        let p = &self.planner;
        let found = match &self.plan_id {
            Some(id) => p.with_token(|token| {
                p.client
                    .load_plan_credentials(&p.caller, token, &p.namespace, &p.table, id)
            })?,
            None => None,
        };
        let credentials =
            found.ok_or_else(|| refused_for(self, LocationRule::NoVendedCredential))?;
        Ok(VendedAnswer::at(
            credentials,
            BTreeMap::new(),
            self.location.clone(),
            clock.now(),
        ))
    }
}

impl Planner {
    /// Runs `call` with the table's own token, and forgets the token when the catalog refused it.
    fn with_token<T>(&self, call: impl FnOnce(&mut Option<&SecretString>) -> T) -> T {
        let held = || self.token.lock().unwrap_or_else(PoisonError::into_inner);
        let own = held().clone();
        let mut token = own.as_ref();
        let out = call(&mut token);
        if own.is_some() && token.is_none() {
            *held() = None;
        }
        out
    }

    /// Runs a client call of this table off the async workers.
    async fn call<T: Send + 'static>(
        &self,
        call: impl FnOnce(&Self) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let this = self.clone();
        off_workers(move || call(&this))
            .await
            .map_err(|_| self.refuse("a scan planning call did not finish".to_owned()))?
    }
}

#[async_trait]
impl RestPlanTransport for Planner {
    fn refuse(&self, reason: String) -> KrishivError {
        KrishivCatalogFailure {
            catalog: crate::declared::quoted(self.client.name()),
            relation_name: self.relation.clone(),
            reason,
        }
        .into()
    }

    async fn plan(&self, body: Vec<u8>) -> Result<Vec<u8>, KrishivError> {
        self.call(move |p| {
            p.with_token(|token| {
                p.client
                    .plan_scan_as(&p.caller, token, &p.namespace, &p.table, &body)
            })
        })
        .await
    }

    async fn plan_status(&self, plan_id: &str) -> Result<Option<Vec<u8>>, KrishivError> {
        let id = plan_id.to_owned();
        self.call(move |p| {
            p.with_token(|token| {
                p.client
                    .plan_status_as(&p.caller, token, &p.namespace, &p.table, &id)
            })
        })
        .await
    }

    async fn tasks(&self, body: Vec<u8>) -> Result<Vec<u8>, KrishivError> {
        self.call(move |p| {
            p.with_token(|token| {
                p.client
                    .scan_tasks_as(&p.caller, token, &p.namespace, &p.table, &body)
            })
        })
        .await
    }

    fn cancel(&self, plan_id: &str) {
        let (this, id) = (self.clone(), plan_id.to_owned());
        let work = move || {
            let done = this.with_token(|token| {
                this.client
                    .cancel_plan_as(&this.caller, token, &this.namespace, &this.table, &id)
            });
            if let Err(e) = done {
                tracing::warn!(target: "krishiv::catalog", table = this.relation.as_str(), error = %e, "a scan plan was not cancelled at the REST catalog");
            }
        };
        // Detached: nothing waits for it.
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => drop(handle.spawn_blocking(work)),
            Err(_) => drop(std::thread::Builder::new().spawn(work)),
        }
    }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "plan_interop_tests.rs"]
mod interop_tests;
