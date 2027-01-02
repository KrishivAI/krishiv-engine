// SPDX-License-Identifier: Apache-2.0
//! Scans a REST catalog plans itself (`design/0.4-ice-rest-plan.md` §4; REST
//! spec 1.12 `planTableScan`, `fetchPlanningResult`, `fetchScanTasks`,
//! `cancelPlanning`): the calls in their order, over a narrow transport the
//! catalog client gives the connector, as [`rest_commit`](crate::rest_commit)
//! does for commits.
//!
//! [`ServerPlan::fetch`] asks for one snapshot with a [`PlanRequest`]: the part
//! of the query's filter the spec can express (`plan/rest_filter.rs`), so that
//! the catalog lists only files that can match, and the columns the scan reads.
//! The filter only leaves out files: Krishiv applies its whole filter itself.
//! The plan is read by
//! [`IcebergTableProvider::open_planned`](crate::IcebergTableProvider::open_planned).
//!
//! A plan the caller stops waiting for (the future is dropped) or that fails
//! half-way is cancelled at the catalog, best effort.

use std::collections::{BTreeSet, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::wipe_bytes;
use krishiv_io::{ColumnPath, PushdownExpr};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::plan::rest_filter::{Atom, SnapshotNames, Tree, rest_filter};
use crate::plan::server_plan::{PlanBuilder, ScanTasks};
use crate::plan::types::SchemaField;
use crate::plan::{DeleteIndex, ScanPlan, TableSnapshot};

/// The longest text of a catalog's own message an error repeats.
const MAX_MESSAGE_CHARS: usize = 500;

/// The scan planning endpoints of one table of a REST catalog, as the catalog
/// client sends them (auth, egress policy, `X-Iceberg-Access-Delegation`, the
/// cap of one answer: the client's). Bodies are JSON bytes.
#[async_trait]
pub trait RestPlanTransport: Send + Sync {
    /// The error of an answer that cannot be used, naming the catalog and the
    /// table; `reason` says what is wrong with it.
    fn refuse(&self, reason: String) -> KrishivError;

    /// `POST .../plan` with `body` (a `PlanTableScanRequest`). A resend after a
    /// lost answer must carry the same `Idempotency-Key`.
    ///
    /// # Errors
    /// No answer, or one with an error status.
    async fn plan(&self, body: Vec<u8>) -> Result<Vec<u8>, KrishivError>;

    /// `GET .../plan/{plan_id}`; `None` when the catalog does not know the plan.
    ///
    /// # Errors
    /// No answer, or one with another error status.
    async fn plan_status(&self, plan_id: &str) -> Result<Option<Vec<u8>>, KrishivError>;

    /// `POST .../tasks` with `body` (a `FetchScanTasksRequest`).
    ///
    /// # Errors
    /// No answer, or one with an error status.
    async fn tasks(&self, body: Vec<u8>) -> Result<Vec<u8>, KrishivError>;

    /// `DELETE .../plan/{plan_id}`, best effort: called from a `Drop`, so it
    /// returns at once, and a failure is only logged.
    fn cancel(&self, plan_id: &str);
}

/// What one planned scan may ask of the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PlanLimits {
    /// `tasks` requests of one scan.
    pub max_requests: usize,
    /// `tasks` requests at the same time.
    pub concurrent: usize,
    /// The bytes of all the answers together.
    pub max_bytes: u64,
    /// The wait before the first poll of a plan that is still running; each
    /// later wait is twice as long, up to `max_wait`.
    pub first_wait: Duration,
    /// The longest wait between two polls.
    pub max_wait: Duration,
}

impl PlanLimits {
    /// The design's limits (100,000 requests, 8 at a time, polls after 100 ms
    /// to 60 s) with `max_bytes` for all the answers together.
    #[must_use]
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_requests: 100_000,
            concurrent: 8,
            max_bytes,
            first_wait: Duration::from_millis(100),
            max_wait: Duration::from_secs(60),
        }
    }
}

/// What one scan asks a catalog to plan, next to the snapshot.
///
/// Made by [`IcebergMetadata::plan_request`](crate::IcebergMetadata::plan_request). The default asks for every
/// file and every column: names are only sent when the schema the catalog resolves them in is known, which
/// is the one recorded with the snapshot. The table's current schema can have moved on since the table was
/// loaded, and a name can be another column in it.
///
/// The filter holds constants of the query's text, which `Debug` leaves out.
#[derive(Clone, Default)]
pub struct PlanRequest {
    names: Option<Arc<SnapshotNames>>,
    /// The columns of the schema recorded with the snapshot, whose types the answer's values have.
    recorded: Arc<[SchemaField]>,
    filter: Option<Tree<Atom>>,
    select: Option<Vec<String>>,
}

impl std::fmt::Debug for PlanRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlanRequest")
            .field("use_snapshot_schema", &self.names.is_some())
            .field("filtered", &self.filter.is_some())
            .field("select", &self.select)
            .finish()
    }
}

impl PlanRequest {
    /// A request for every file of the snapshot and all its columns, in the snapshot's own schema, which
    /// calls the columns read `names` and has the columns `recorded`.
    pub(crate) fn with_names(names: SnapshotNames, recorded: &[SchemaField]) -> Self {
        Self {
            names: Some(Arc::new(names)),
            recorded: recorded.into(),
            filter: None,
            select: None,
        }
    }

    /// Asks only for files that can hold rows of `filters`, all of which must hold. What the spec
    /// cannot express is left out, so the plan can hold more files than match, never fewer.
    #[must_use]
    pub fn with_filters(mut self, snapshot: &TableSnapshot, filters: &[PushdownExpr]) -> Self {
        self.filter = self
            .names
            .as_ref()
            .and_then(|names| rest_filter(filters, &snapshot.fields, names));
        self
    }

    /// Names the columns the scan reads: `columns`, which must hold those that only the query's
    /// filter needs. Equality deletes name their own columns. Nothing is named, which asks for all
    /// columns, when `columns` is empty or the snapshot's schema has no sure name for one of them.
    #[must_use]
    pub fn with_columns(mut self, columns: &[ColumnPath]) -> Self {
        let named: Option<BTreeSet<&str>> = self
            .names
            .as_ref()
            .and_then(|names| columns.iter().map(|c| names.name(c)).collect());
        self.select = named
            .filter(|n| !n.is_empty())
            .map(|n| n.into_iter().map(str::to_owned).collect());
        self
    }

    /// The filter as the spec's `Expression` in JSON text, for `EXPLAIN`.
    #[must_use]
    pub fn filter_text(&self) -> Option<String> {
        self.filter.as_ref().map(|f| f.json().to_string())
    }

    fn body(self, snapshot_id: i64) -> Value {
        let mut body = json!({
            "snapshot-id": snapshot_id,
            "case-sensitive": true,
            "use-snapshot-schema": self.names.is_some(),
        });
        if let Some(filter) = self.filter {
            body["filter"] = filter.json();
        }
        if let Some(select) = self.select {
            body["select"] = Value::from(select);
        }
        body
    }
}

/// A finished plan of a catalog for one snapshot of a table.
pub struct ServerPlan {
    pub(crate) snapshot_id: Option<i64>,
    pub(crate) plan: ScanPlan,
    pub(crate) index: DeleteIndex,
    plan_id: Option<String>,
    credentials: Vec<Value>,
}

impl fmt::Debug for ServerPlan {
    /// Without the credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerPlan")
            .field("snapshot_id", &self.snapshot_id)
            .field("plan_id", &self.plan_id)
            .field("tasks", &self.plan.tasks.len())
            .field("delete_files", &self.plan.delete_files.len())
            .finish_non_exhaustive()
    }
}

/// `PlanTableScanResult` and `FetchPlanningResult`.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Planned {
    status: String,
    plan_id: Option<String>,
    storage_credentials: Option<Vec<Value>>,
    error: Option<PlanError>,
    #[serde(flatten)]
    tasks: ScanTasks,
}

#[derive(Deserialize)]
struct PlanError {
    message: Option<String>,
}

impl ServerPlan {
    /// A plan of `snapshot` that lists no file, for the schemas of a scan the catalog has not planned yet.
    pub(crate) fn without_files(snapshot: &TableSnapshot) -> Self {
        Self {
            snapshot_id: snapshot.snapshot_id,
            plan: ScanPlan::default(),
            index: DeleteIndex::default(),
            plan_id: None,
            credentials: Vec::new(),
        }
    }

    /// The catalog's plan of `request` for `snapshot`. A table without a
    /// snapshot has no rows, and nothing is asked. Nor is it for an encrypted
    /// snapshot, which is refused.
    ///
    /// # Errors
    /// The transport's; [`RestPlanTransport::refuse`] for a plan the catalog
    /// failed, cancelled or forgot, an answer that is not one of the spec's or
    /// that could give wrong rows, and a plan over `limits`.
    pub async fn fetch(
        transport: Arc<dyn RestPlanTransport>,
        snapshot: &TableSnapshot,
        request: PlanRequest,
        limits: &PlanLimits,
    ) -> Result<Self, KrishivError> {
        if snapshot.encrypted {
            return Err(transport.refuse("the snapshot is encrypted".to_owned()));
        }
        let mut builder = PlanBuilder::new(snapshot, &request.recorded, request.filter.clone());
        let Some(snapshot_id) = snapshot.snapshot_id else {
            let (plan, index) = builder.finish();
            return Ok(Self {
                snapshot_id: None,
                plan,
                index,
                plan_id: None,
                credentials: Vec::new(),
            });
        };
        let mut fetch = Fetch {
            running: Running {
                transport: Arc::clone(&transport),
                plan_id: None,
            },
            limits,
            bytes: 0,
        };
        let planned = fetch.planned(request.body(snapshot_id)).await?;
        let plan_id = fetch.running.plan_id.clone();
        let mut asked = HashSet::new();
        let mut waiting = fetch.take(planned.tasks, &mut builder, &mut asked)?;
        let mut calls = FuturesUnordered::new();
        loop {
            while calls.len() < limits.concurrent.max(1)
                && let Some(task) = waiting.pop()
            {
                let transport = Arc::clone(&transport);
                let body = json!({ "plan-task": task }).to_string().into_bytes();
                calls.push(async move { transport.tasks(body).await });
            }
            let Some(answer) = calls.next().await else {
                break;
            };
            let tasks: ScanTasks = fetch.read(answer?).await?;
            waiting.extend(fetch.take(tasks, &mut builder, &mut asked)?);
        }
        // Every task is fetched: there is nothing left to cancel.
        fetch.running.plan_id = None;
        let (plan, index) = builder.finish();
        Ok(Self {
            snapshot_id: Some(snapshot_id),
            plan,
            index,
            plan_id,
            credentials: planned.storage_credentials.unwrap_or_default(),
        })
    }

    /// The plan's id, with which its credentials are renewed (`None`: the
    /// catalog gave none).
    #[must_use]
    pub fn plan_id(&self) -> Option<&str> {
        self.plan_id.as_deref()
    }

    /// The plan's `storage-credentials` as the catalog sent them (empty: the
    /// table's own apply). They hold secrets: never for a message or a log.
    #[must_use]
    pub fn take_credentials(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.credentials)
    }

    /// The locations of every file the plan reads.
    pub fn locations(&self) -> impl Iterator<Item = &str> {
        let data = self.plan.tasks.iter().map(|t| &t.file.file);
        let deletes = self.plan.delete_files.iter().map(|d| &d.entry.file);
        data.chain(deletes).map(|f| f.path.as_str())
    }
}

/// The plan at the catalog: cancelled when dropped with an id.
struct Running {
    transport: Arc<dyn RestPlanTransport>,
    plan_id: Option<String>,
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(id) = &self.plan_id {
            self.transport.cancel(id);
        }
    }
}

/// One scan's requests.
struct Fetch<'a> {
    running: Running,
    limits: &'a PlanLimits,
    bytes: u64,
}

impl Fetch<'_> {
    fn refuse(&self, reason: impl Into<String>) -> KrishivError {
        self.running.transport.refuse(reason.into())
    }

    /// Submits `request` and waits for the completed plan.
    async fn planned(&mut self, request: Value) -> Result<Planned, KrishivError> {
        let transport = Arc::clone(&self.running.transport);
        let answer = transport.plan(request.to_string().into_bytes()).await?;
        let mut planned: Planned = self.read(answer).await?;
        self.running.plan_id = planned.plan_id.take();
        let mut wait = self.limits.first_wait;
        loop {
            match planned.status.as_str() {
                "completed" => return Ok(planned),
                "submitted" => {}
                // A plan that ended needs no cancel.
                "failed" => {
                    self.running.plan_id = None;
                    let message = planned.error.and_then(|e| e.message).unwrap_or_default();
                    // Its text may hold anything, secrets too: for the log only.
                    tracing::warn!(
                        target: "krishiv::catalog",
                        message = quoted(&message),
                        "an Iceberg REST catalog could not plan a scan"
                    );
                    return Err(self.refuse("the catalog could not plan the scan"));
                }
                "cancelled" => {
                    self.running.plan_id = None;
                    return Err(self.refuse("the catalog cancelled the plan of the scan"));
                }
                _ => {
                    return Err(self.refuse("the catalog answered with an unknown plan status"));
                }
            }
            let Some(plan_id) = self.running.plan_id.clone() else {
                return Err(self.refuse("the catalog submitted a plan without a plan id"));
            };
            tokio::time::sleep(wait).await;
            wait = wait.saturating_mul(2).min(self.limits.max_wait);
            let Some(answer) = transport.plan_status(&plan_id).await? else {
                self.running.plan_id = None;
                return Err(self.refuse("the catalog no longer knows the plan of the scan"));
            };
            planned = self.read(answer).await?;
        }
    }

    /// An answer's JSON, off the runtime's workers: it may be many megabytes.
    async fn read<T: DeserializeOwned + Send + 'static>(
        &mut self,
        mut body: Vec<u8>,
    ) -> Result<T, KrishivError> {
        self.bytes = self.bytes.saturating_add(body.len() as u64);
        if self.bytes > self.limits.max_bytes {
            return Err(self.refuse(format!(
                "the plan of the scan is over {} bytes",
                self.limits.max_bytes
            )));
        }
        tokio::task::spawn_blocking(move || {
            let read = serde_json::from_slice(&body);
            // It may hold storage credentials.
            wipe_bytes(&mut body);
            read
        })
        .await
        .map_err(|_| self.refuse("reading the plan of the scan was stopped"))?
        // The position only: serde's text may quote the answer.
        .map_err(|e| {
            self.refuse(format!(
                "a scan planning answer is not what the REST specification says (line {}, \
                     column {})",
                e.line(),
                e.column()
            ))
        })
    }

    /// Adds an answer's files to `builder` and returns the plan tasks to fetch.
    fn take(
        &self,
        tasks: ScanTasks,
        builder: &mut PlanBuilder,
        asked: &mut HashSet<String>,
    ) -> Result<Vec<String>, KrishivError> {
        builder
            .add(
                tasks.delete_files.unwrap_or_default(),
                tasks.file_scan_tasks.unwrap_or_default(),
            )
            .map_err(|e| self.refuse(e))?;
        let next = tasks.plan_tasks.unwrap_or_default();
        for task in &next {
            if !asked.insert(task.clone()) {
                return Err(self.refuse("the catalog named the same plan task twice"));
            }
        }
        if asked.len() > self.limits.max_requests {
            return Err(self.refuse(format!(
                "the plan of the scan has more than {} plan tasks",
                self.limits.max_requests
            )));
        }
        Ok(next)
    }
}

/// A catalog's text, cut and with its control characters escaped.
fn quoted(text: &str) -> String {
    format!(
        "{:?}",
        text.chars().take(MAX_MESSAGE_CHARS).collect::<String>()
    )
}

#[cfg(test)]
#[path = "rest_plan_tests.rs"]
mod tests;
