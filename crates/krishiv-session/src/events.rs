// SPDX-License-Identifier: Apache-2.0
//! The query event stream (P3 E9) and the usage records it carries (E7); design `P3-E9-query-events.md`.
//!
//! Every transition of a `system.queries` row (submitted, queued, started, finished, cancelled, failed after
//! its stream) is turned into one [`QueryEvent`] by `QueryHistory`, the one choke point under `QueryLog`, so no
//! row changes without an event or the reverse. Events go to an [`EventBus`]: per registered [`EventSink`] a
//! bounded queue and one delivery thread. [`EventBus::emit`] never blocks and never fails; a full queue drops
//! events (`Progress` first, then sign-ins, then the oldest non-terminal one) and counts them per sink and kind.
//! With no sink registered the bus is inactive and `QueryHistory` builds no event at all.
//!
//! What is not carried: error messages and credentials (the error *class* only), and statement literals:
//! the text is always masked (`krishiv_sql::mask_literals`), whatever `krishiv.system.queryText.literals`
//! says for `system.queries`, then cut to `krishiv.events.textMaxBytes`.
//!
//! Audit events ([`AuditEvent`], `audit.rs`: sign-ins, impersonation, refused checks, admin actions) go on the
//! same bus as [`EngineEvent::Audit`], with a `seq` from the same counter; [`EventBus::audit`] builds one only
//! while a sink is registered.
//!
//! A running query also sends `Progress` usage samples (EN-B2, the `progress` module).
//!
//! Not built yet (design §6, §4.2): the OTLP logs sink, `profile` on a finished query,
//! store request counters in the usage record.

pub use krishiv_io::LocationBytes;
use std::collections::VecDeque;
use std::fmt;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::thread::JoinHandle;
use std::time::Duration;

use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_plan::analyzer::Securable;
use serde_json::{Value, json};

use crate::progress::LiveUsage;
use crate::system::{QueryRow, now_ms};

mod audit;
pub(crate) mod openlineage;
mod uses;
mod wrote;
pub use audit::{AuditEvent, AuditEventKind};
pub(crate) use uses::{ReadIdentity, RowUses, StatementUses};
pub(crate) use wrote::{COMMITTED, DEDUPLICATED, PENDING, SKIPPED, Written, Wrote};

/// The `schema` member of a serialized event.
pub const SCHEMA_NAME: &str = "krishiv.event.v1";

/// The version of the event schema: additive fields bump `minor`; anything else is a new `major`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SchemaVersion {
    /// Incompatible changes.
    pub major: u32,
    /// Added optional fields and kinds.
    pub minor: u32,
}

/// The version this build writes.
pub const SCHEMA_VERSION: SchemaVersion = SchemaVersion { major: 1, minor: 9 };

/// Who and what a query event is about.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct QueryRef {
    /// The query's id (the caller's operation id when it gave one).
    pub query_id: String,
    /// The session it ran in.
    pub session_id: String,
    /// The principal that ran it.
    pub principal: String,
    /// The service principal acting for `principal`, if any.
    pub delegated_by: Option<String>,
    /// The agent or token that acted for the principal, as the platform named it, if any (MCP-E3).
    pub actor: Option<String>,
    /// The app whose session it is, if any (DP-E1).
    pub acting_app: Option<String>,
    /// `krishiv.compute.id`: what the usage is billed to.
    pub compute_id: String,
    /// The W3C trace id, if the request carried one.
    pub trace_id: Option<String>,
    /// The caller's own W3C trace id, from the `traceparent` of the request or the session; kept
    /// beside `trace_id` so a client's spans can be joined to this query.
    pub client_trace_id: Option<String>,
    /// The caller's span that issued the query, from the same `traceparent`.
    pub client_span_id: Option<String>,
    /// The session's tags and the request's.
    pub tags: Vec<(String, String)>,
    /// The stage the event is about; `None` for an event of the whole query (every event in-process).
    pub stage_id: Option<u32>,
    /// The task (partition) of that stage; `None` as `stage_id`.
    pub task_id: Option<u32>,
    /// The task's attempt; `None` as `stage_id`.
    pub attempt: Option<u32>,
    /// The worker that emitted the event; `None` in-process.
    pub worker_id: Option<String>,
    /// The ownership key of the principal: what decides who sees the query's records. Not readable
    /// outside this crate, so no host sink depends on its form.
    pub(crate) owner: String,
}

/// One event of one query.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct QueryEvent {
    /// The schema version.
    pub version: SchemaVersion,
    /// Bus-wide and increasing: one counter per runtime, so the events of one query are ordered by it but
    /// interleaved queries leave gaps in each other's, and a reused operation id never repeats a `seq`.
    pub seq: u64,
    /// When the event was emitted, milliseconds since the epoch.
    pub emitted_at_ms: i64,
    /// The query.
    pub query: QueryRef,
    /// What happened.
    pub kind: QueryEventKind,
}

/// What happened to a query.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum QueryEventKind {
    /// The statement was recorded (a refused one too: it gets a `Finished` at once).
    Submitted {
        /// `READ`, `WRITE`, `DDL`, `SESSION` or `ADMIN`; `None` when refused before it was classified.
        statement_class: Option<String>,
        /// The masked, cut statement text; `None` when the policy omits it.
        text: Option<String>,
    },
    /// Admission holds the query in its queue.
    Queued,
    /// Admission let it run.
    Started {
        /// The resource group the controller placed it in.
        resource_group: Option<String>,
        /// How long it waited in the queue.
        queued_ns: u64,
    },
    /// Usage so far (not emitted yet: design §6).
    Progress(UsageRecord),
    /// The query ended: finished, failed or denied. A query that failed after its stream (a write whose
    /// commit failed) gets a second `Finished` with a higher `seq` when its history row is still there (a row evicted meanwhile gets none); a consumer keeps the highest.
    Finished(Box<FinishedEvent>),
    /// The query was cancelled.
    Cancelled {
        /// Why: `user`, `timeout`, `admin`, `quota`, `drain`, `client_gone`, `scan_limit` or `result_limit`; `None`
        /// when unknown.
        reason: Option<String>,
        /// What it used before it ended.
        usage: UsageRecord,
        /// The tables, views, functions and paths it read, as [`FinishedEvent::reads`] (minor 6).
        reads: Vec<SecurableRef>,
        /// What it was to write; none of it is in the target unless the entry's `outcome` says so (minor 6).
        writes: Vec<SecurableRef>,
        /// Whether it ran at all: `false` when it was cancelled while it waited (minor 6).
        started: bool,
    },
}

/// The end of a query that was not cancelled.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct FinishedEvent {
    /// `finished`, `failed` or `denied`.
    pub state: String,
    /// The final usage.
    pub usage: UsageRecord,
    /// The error class's name; never the message, which can hold literals.
    pub error_class: Option<String>,
    /// The statement class, when known.
    pub statement_class: Option<String>,
    /// What the query's analysis read (the `SELECT` checks, in first-use order); empty for a query refused
    /// before it was admitted.
    pub reads: Vec<SecurableRef>,
    /// What its statement writes, creates or drops (its target checks); empty for a query no SQL statement
    /// or table writer started (a write by path).
    pub writes: Vec<SecurableRef>,
    /// Answered from the result cache, with no execution.
    pub result_cache_hit: bool,
    /// The fingerprint of the plan's shape, 32 hex digits: the same for runs of one statement with
    /// other constants or newer data. `None` when the query ran no plan.
    pub plan_shape: Option<String>,
    /// Admission refused the query (a full queue, a queue timeout, a quota), so it never
    /// ran.
    pub refused: bool,
}

/// Whether a usage record is a sample or the exact end figure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UsageKind {
    /// A sample while the query runs.
    Progress,
    /// The exact figures at the query's end.
    Final,
}

/// The exactly-once key of a [`UsageRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct UsageRecordId {
    /// The session (a caller's operation id is unique only per session).
    pub session_id: String,
    /// The query.
    pub query_id: String,
    /// The worker whose usage the record counts; `None` in-process, where one record covers the query.
    pub worker_id: Option<String>,
    /// The `seq` of the event that carries the record: the bus-wide counter of the runtime that emitted it (one per
    /// worker once workers report), so `seq`s compare only within one `worker_id`; of the records of one
    /// `(session_id, query_id, worker_id)`, the highest is the latest.
    pub seq: u64,
}

impl UsageRecordId {
    /// A key; `worker_id` starts as `None` (in-process).
    #[must_use]
    pub fn new(session_id: String, query_id: String, seq: u64) -> Self {
        Self {
            session_id,
            query_id,
            worker_id: None,
            seq,
        }
    }

    /// The key with `worker_id` set.
    #[must_use]
    pub fn with_worker(mut self, worker_id: Option<String>) -> Self {
        self.worker_id = worker_id;
        self
    }
}

/// What a query used, cumulative since it started (E7). Fold rule: per `(session_id, query_id, worker_id)` of
/// its `record_id`, keep the record with the highest `seq`, so a lost sample loses nothing. A query's usage then
/// combines those records (one, with `worker_id` `None`, in-process) member by member: the counters `cpu_ns`,
/// `bytes_scanned`, `rows_read`, `files_read`, `bytes_written`, `rows_written`, `files_written`, `spill_bytes`,
/// `spill_files`, `ai_calls`, `ai_tokens_in`, `ai_tokens_out`, `ai_cost` and `ai_cache_hits` are summed; `peak_memory_bytes`, `wall_ns` and `queued_ns` take the maximum (a peak and
/// two times of the whole query, which workers' records overlap); `window_start_ms` takes the minimum and
/// `window_end_ms` the maximum; `record_id` is per record (the query's key is `(session_id, query_id)`), and
/// every other member is the same in all of a query's records. `bytes_by_location` entries with the same
/// `location`, `cloud` and `region` add up (and are folded again past [`krishiv_io::MAX_LOCATIONS`]). A null member counts as absent. The end
/// figures are the usage of a `Finished` event or of a `Cancelled` one, whichever ended the query.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct UsageRecord {
    /// The exactly-once key.
    pub record_id: UsageRecordId,
    /// Sample or final.
    pub kind: UsageKind,
    /// The principal charged.
    pub principal: String,
    /// The service acting for it.
    pub delegated_by: Option<String>,
    /// The agent or token that acted for the principal, as the platform named it, if any (MCP-E3).
    pub actor: Option<String>,
    /// The app whose session it is, if any (DP-E1).
    pub acting_app: Option<String>,
    /// The session.
    pub session_id: String,
    /// What the usage is billed to.
    pub compute_id: String,
    /// `interactive`, `batch` and so on, once the query ran.
    pub workload_class: Option<String>,
    /// The resource group.
    pub resource_group: Option<String>,
    /// The statement class.
    pub statement_class: Option<String>,
    /// The start of the window: the start of the run, the submission for a query that never ran.
    pub window_start_ms: i64,
    /// The end of the window.
    pub window_end_ms: i64,
    /// Execution time, queue excluded (as `system.queries.wall_ns`).
    pub wall_ns: Option<i64>,
    /// Time held in the admission queue.
    pub queued_ns: Option<i64>,
    /// Time spent planning before the run, outside `wall_ns` and the queue (as
    /// `system.queries.planning_ns`); `None` for a query that never ran.
    pub planning_ns: Option<i64>,
    /// Busy time of the query's drivers.
    pub cpu_ns: Option<i64>,
    /// Bytes its scans read.
    pub bytes_scanned: Option<i64>,
    /// Rows its scans produced.
    pub rows_read: Option<i64>,
    /// Files its scans opened.
    pub files_read: Option<i64>,
    /// Bytes it wrote.
    pub bytes_written: Option<i64>,
    /// What `bytes_scanned` and `bytes_written` moved, per storage location; at most
    /// [`krishiv_io::MAX_LOCATIONS`] named entries and one for the rest. Block-cache hits and
    /// shuffle are not included.
    pub bytes_by_location: Vec<LocationBytes>,
    /// Rows its write sinks took.
    pub rows_written: Option<i64>,
    /// Files it wrote.
    pub files_written: Option<i64>,
    /// Bytes spilled.
    pub spill_bytes: Option<i64>,
    /// Spill files.
    pub spill_files: Option<i64>,
    /// Requests it sent to AI models, retries included; `None`, like the other `ai_` members, when it made no AI call.
    pub ai_calls: Option<i64>,
    /// Input tokens of those requests.
    pub ai_tokens_in: Option<i64>,
    /// Output tokens of those requests.
    pub ai_tokens_out: Option<i64>,
    /// Their cost at the prices the models are declared with.
    pub ai_cost: Option<f64>,
    /// Answers it took from the AI cache instead.
    pub ai_cache_hits: Option<i64>,
    /// Peak reserved memory.
    pub peak_memory_bytes: Option<i64>,
    /// Billed as zero compute.
    pub result_cache_hit: bool,
}

/// A securable a query used and the privilege it was checked for.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SecurableRef {
    /// `table`, `view`, `function`, `path`, `namespace`, `system`, `secret`, `connection` or `column`.
    pub kind: String,
    /// Its name as a denial names it: quoted parts, a path with its credentials redacted.
    pub name: String,
    /// `SELECT`, `MODIFY`, `CREATE`, `DROP`, ...
    pub privilege: String,
    /// The columns of a table the query referenced, catalog spelling; empty for anything else and for a
    /// read of whole rows (`count(*)`).
    pub columns: Vec<String>,
    /// The catalog of a table or view.
    pub catalog: Option<String>,
    /// The namespace of a table or view in its catalog: its parts joined by `.`, each quoted as Spark's
    /// `quoteIfNeeded` does.
    pub schema: Option<String>,
    /// The bare name of a table or view.
    pub table: Option<String>,
    /// The table format (`iceberg`, `delta`), when the table has an identity of its own.
    pub format: Option<String>,
    /// The table's own id (Iceberg `table-uuid`, Delta `metaData.id`): it outlives a rename.
    pub table_uuid: Option<String>,
    /// The version read, or the one a write committed: an Iceberg snapshot id or a Delta version, as
    /// decimal text (an Iceberg id does not fit a JSON number). A write that was `skipped` names the
    /// unchanged version.
    pub snapshot_id: Option<String>,
    /// The branch or tag the version was read or written through (`ref` in JSON).
    pub reference: Option<String>,
    /// What a write did: `committed`, `deduplicated` (an earlier attempt with the same key had landed),
    /// `skipped` (nothing to commit) or `pending` (files whose commit is still to come: a later event of
    /// the query says how it went). `None` for a read and for a write that does not report it.
    pub outcome: Option<String>,
    /// The table's root. Never in the JSON: a path can say more than the reader of an event may know.
    pub location: Option<String>,
}

impl SecurableRef {
    /// `securable` checked for `privilege`, with `columns`.
    #[must_use]
    pub fn new(
        securable: &Securable,
        privilege: krishiv_plan::analyzer::Privilege,
        columns: Vec<String>,
    ) -> Self {
        let shown = securable.to_string();
        // The display is `<kind> <name>`; the kind is one word.
        let (kind, name) = shown.split_once(' ').unwrap_or(("", shown.as_str()));
        let ident = match securable {
            Securable::Table(ident) | Securable::View(ident) => Some(ident),
            _ => None,
        };
        Self {
            kind: kind.to_owned(),
            name: name.to_owned(),
            privilege: privilege.to_string(),
            columns,
            catalog: ident.map(|i| i.catalog.clone()),
            schema: ident.map(|i| {
                let parts: Vec<_> = i
                    .namespace
                    .iter()
                    .map(|p| quote_if_needed(p, NameRule::Spark4))
                    .collect();
                parts.join(".")
            }),
            table: ident.map(|i| i.name.clone()),
            format: None,
            table_uuid: None,
            snapshot_id: None,
            reference: None,
            outcome: None,
            location: None,
        }
    }

    /// As JSON. A member that is not known is absent, never `null`; the location is left out.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let mut doc = json!({
            "kind": self.kind,
            "name": self.name,
            "privilege": self.privilege,
            "columns": self.columns,
        });
        if let Some(members) = doc.as_object_mut() {
            for (key, value) in [
                ("catalog", &self.catalog),
                ("schema", &self.schema),
                ("table", &self.table),
                ("format", &self.format),
                ("table_uuid", &self.table_uuid),
                ("snapshot_id", &self.snapshot_id),
                ("ref", &self.reference),
                ("outcome", &self.outcome),
            ] {
                if let Some(value) = value {
                    members.insert(key.to_owned(), Value::String(value.clone()));
                }
            }
        }
        doc
    }
}

/// The kinds of event, for a sink's `accept` filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum EventKindTag {
    /// [`QueryEventKind::Submitted`]
    Submitted,
    /// [`QueryEventKind::Queued`]
    Queued,
    /// [`QueryEventKind::Started`]
    Started,
    /// [`QueryEventKind::Progress`]
    Progress,
    /// [`QueryEventKind::Finished`]
    Finished,
    /// [`QueryEventKind::Cancelled`]
    Cancelled,
    /// [`AuditEventKind::AuthSucceeded`]
    AuthSucceeded,
    /// [`AuditEventKind::AuthFailed`]
    AuthFailed,
    /// [`AuditEventKind::Impersonation`]
    Impersonation,
    /// [`AuditEventKind::AccessDenied`]
    AccessDenied,
    /// [`AuditEventKind::AdminOperation`]
    AdminOperation,
}

impl EventKindTag {
    /// The kind's name as the JSON and the drop counters spell it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Submitted => "submitted",
            Self::Queued => "queued",
            Self::Started => "started",
            Self::Progress => "progress",
            Self::Finished => "finished",
            Self::Cancelled => "cancelled",
            Self::AuthSucceeded => "auth_succeeded",
            Self::AuthFailed => "auth_failed",
            Self::Impersonation => "impersonation",
            Self::AccessDenied => "access_denied",
            Self::AdminOperation => "admin_operation",
        }
    }

    const ALL: [Self; 11] = [
        Self::Submitted,
        Self::Queued,
        Self::Started,
        Self::Progress,
        Self::Finished,
        Self::Cancelled,
        Self::AuthSucceeded,
        Self::AuthFailed,
        Self::Impersonation,
        Self::AccessDenied,
        Self::AdminOperation,
    ];

    /// An event dropped only when nothing else can go: the end of a query, and the audit events that are
    /// records (a refusal, an impersonation decision, an admin action). Sign-in events are not
    /// ([`sign_in`](Self::sign_in)).
    const fn terminal(self) -> bool {
        matches!(
            self,
            Self::Finished
                | Self::Cancelled
                | Self::Impersonation
                | Self::AccessDenied
                | Self::AdminOperation
        )
    }

    /// A sign-in event: it makes room for every event of a query and never takes the place of one, so
    /// any number of refused credentials leaves the query events whole (each refusal is counted in
    /// `krishiv_auth_failed_total`).
    const fn sign_in(self) -> bool {
        matches!(self, Self::AuthSucceeded | Self::AuthFailed)
    }
}

impl QueryEventKind {
    /// The tag of this kind.
    #[must_use]
    pub const fn tag(&self) -> EventKindTag {
        match self {
            Self::Submitted { .. } => EventKindTag::Submitted,
            Self::Queued => EventKindTag::Queued,
            Self::Started { .. } => EventKindTag::Started,
            Self::Progress(_) => EventKindTag::Progress,
            Self::Finished(_) => EventKindTag::Finished,
            Self::Cancelled { .. } => EventKindTag::Cancelled,
        }
    }
}

/// Everything the bus carries.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
#[expect(
    clippy::large_enum_variant,
    reason = "built once per event and moved straight into the `Arc` every sink queue shares; boxing the query \
              variant would add an allocation per query event and change the public pattern"
)]
pub enum EngineEvent {
    /// An event of one query.
    Query(QueryEvent),
    /// An event of no one query: a sign-in, an impersonation, a refused check, an admin action.
    Audit(AuditEvent),
}

impl EngineEvent {
    /// The tag of the event's kind.
    #[must_use]
    pub fn tag(&self) -> EventKindTag {
        match self {
            Self::Query(q) => q.kind.tag(),
            Self::Audit(a) => a.kind.tag(),
        }
    }

    /// The event as the `krishiv.event.v1` JSON document: a stable schema, one object.
    #[must_use]
    pub fn to_json(&self) -> Value {
        match self {
            Self::Query(q) => q.to_json(),
            Self::Audit(a) => a.to_json(),
        }
    }
}

fn opt<T: Into<Value>>(v: Option<T>) -> Value {
    v.map_or(Value::Null, Into::into)
}

impl UsageRecord {
    /// The record as JSON.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "record_id": {
                "session_id": self.record_id.session_id,
                "query_id": self.record_id.query_id,
                "worker_id": self.record_id.worker_id,
                "seq": self.record_id.seq,
            },
            "kind": match self.kind { UsageKind::Progress => "progress", UsageKind::Final => "final" },
            "principal": self.principal,
            "delegated_by": self.delegated_by,
            "actor": self.actor,
            "acting_app": self.acting_app,
            "session_id": self.session_id,
            "compute_id": self.compute_id,
            "workload_class": self.workload_class,
            "resource_group": self.resource_group,
            "statement_class": self.statement_class,
            "window_start_ms": self.window_start_ms,
            "window_end_ms": self.window_end_ms,
            "wall_ns": opt(self.wall_ns),
            "queued_ns": opt(self.queued_ns),
            "planning_ns": opt(self.planning_ns),
            "cpu_ns": opt(self.cpu_ns),
            "bytes_scanned": opt(self.bytes_scanned),
            "rows_read": opt(self.rows_read),
            "files_read": opt(self.files_read),
            "bytes_written": opt(self.bytes_written),
            "bytes_by_location": self.bytes_by_location.iter().map(|e| json!({
                "location": e.location,
                "cloud": e.cloud,
                "region": e.region,
                // Reads are withheld with `bytes_scanned`.
                "bytes_read": self.bytes_scanned.map(|_| e.bytes_read),
                "bytes_written": e.bytes_written,
            })).collect::<Vec<_>>(),
            "rows_written": opt(self.rows_written),
            "files_written": opt(self.files_written),
            "spill_bytes": opt(self.spill_bytes),
            "spill_files": opt(self.spill_files),
            "ai_calls": opt(self.ai_calls),
            "ai_tokens_in": opt(self.ai_tokens_in),
            "ai_tokens_out": opt(self.ai_tokens_out),
            "ai_cost": self.ai_cost,
            "ai_cache_hits": opt(self.ai_cache_hits),
            "peak_memory_bytes": opt(self.peak_memory_bytes),
            "result_cache_hit": self.result_cache_hit,
            "fidelity": match self.kind { UsageKind::Progress => "sampled", UsageKind::Final => "exact" },
        })
    }
}

impl QueryEvent {
    /// The event as the `krishiv.event.v1` JSON document.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let tags: serde_json::Map<String, Value> = self
            .query
            .tags
            .iter()
            .map(|(k, v)| (k.clone(), Value::from(v.clone())))
            .collect();
        let mut doc = json!({
            "schema": SCHEMA_NAME,
            "minor": self.version.minor,
            "seq": self.seq,
            "emitted_at_ms": self.emitted_at_ms,
            "kind": self.kind.tag().name(),
            "query": {
                "query_id": self.query.query_id,
                "session_id": self.query.session_id,
                "principal": self.query.principal,
                "delegated_by": self.query.delegated_by,
                "actor": self.query.actor,
                "acting_app": self.query.acting_app,
                "compute_id": self.query.compute_id,
                "trace_id": self.query.trace_id,
                "client_trace_id": self.query.client_trace_id,
                "client_span_id": self.query.client_span_id,
                "tags": tags,
                "stage_id": self.query.stage_id,
                "task_id": self.query.task_id,
                "attempt": self.query.attempt,
                "worker_id": self.query.worker_id,
            },
        });
        let body = match &self.kind {
            QueryEventKind::Submitted {
                statement_class,
                text,
            } => json!({"statement_class": statement_class, "text": text}),
            QueryEventKind::Queued => json!({}),
            QueryEventKind::Started {
                resource_group,
                queued_ns,
            } => json!({"resource_group": resource_group, "queued_ns": queued_ns}),
            QueryEventKind::Progress(u) => json!({"usage": u.to_json()}),
            QueryEventKind::Finished(f) => json!({
                "state": f.state,
                "usage": f.usage.to_json(),
                "error_class": f.error_class,
                "statement_class": f.statement_class,
                "reads": f.reads.iter().map(SecurableRef::to_json).collect::<Vec<_>>(),
                "writes": f.writes.iter().map(SecurableRef::to_json).collect::<Vec<_>>(),
                "result_cache_hit": f.result_cache_hit,
                "plan_shape": f.plan_shape,
                "refused": f.refused,
            }),
            QueryEventKind::Cancelled {
                reason,
                usage,
                reads,
                writes,
                started,
            } => json!({
                "reason": reason,
                "usage": usage.to_json(),
                "reads": reads.iter().map(SecurableRef::to_json).collect::<Vec<_>>(),
                "writes": writes.iter().map(SecurableRef::to_json).collect::<Vec<_>>(),
                "started": started,
            }),
        };
        if let (Some(doc), Some(body)) = (doc.as_object_mut(), body.as_object()) {
            for (k, v) in body {
                doc.insert(k.clone(), v.clone());
            }
        }
        doc
    }
}

/// A consumer of the event stream: the self-hosted platform links its own, the engine ships a JSON-lines one.
pub trait EventSink: Send + Sync + 'static {
    /// The sink's name, a label of its metrics.
    fn name(&self) -> &str;

    /// Whether the sink wants events of `kind`; the answer for a kind must not change. It is asked once per kind when
    /// the sink starts, so a kind it rejects takes no place in its queue, and again on the sink's own thread before a
    /// delivery, where a panic costs the batch. Keep it cheap.
    fn accept(&self, _kind: EventKindTag) -> bool {
        true
    }

    /// Handles events, in order, on the sink's own thread (never the query's).
    fn deliver(&self, batch: &[Arc<EngineEvent>]);

    /// Writes out anything buffered.
    fn flush(&self) {}

    /// Events this sink accepted but could not deliver (a failed write); counted with the drops.
    fn lost(&self) -> u64 {
        0
    }
}

/// Counted drops of one sink, by kind.
#[derive(Debug, Default)]
struct Drops([AtomicU64; EventKindTag::ALL.len()]);

impl Drops {
    fn add(&self, kind: EventKindTag, n: u64) {
        if let Some(i) = EventKindTag::ALL.iter().position(|k| *k == kind) {
            self.0[i].fetch_add(n, Ordering::Relaxed);
        }
    }

    fn get(&self, kind: EventKindTag) -> u64 {
        EventKindTag::ALL
            .iter()
            .position(|k| *k == kind)
            .map_or(0, |i| self.0[i].load(Ordering::Relaxed))
    }
}

#[derive(Default)]
struct QueueState {
    events: VecDeque<Arc<EngineEvent>>,
    closed: bool,
}

/// One sink's bounded queue.
struct Queue {
    state: Mutex<QueueState>,
    wake: Condvar,
    capacity: usize,
    drops: Drops,
}

impl Queue {
    /// Queues `event`, or drops (and counts) what the capacity does not leave room for: `Progress`
    /// first, then the oldest sign-in, then (unless the new event is a sign-in) the oldest non-terminal
    /// event, and the new event last of all.
    fn push(&self, event: &Arc<EngineEvent>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            self.drops.add(event.tag(), 1);
            return;
        }
        if state.events.len() >= self.capacity {
            let tag = event.tag();
            if tag == EventKindTag::Progress {
                self.drops.add(tag, 1);
                return;
            }
            let oldest =
                |of: fn(EventKindTag) -> bool| state.events.iter().position(|e| of(e.tag()));
            let victim = oldest(|t| t == EventKindTag::Progress)
                .or_else(|| oldest(EventKindTag::sign_in))
                .or_else(|| {
                    if tag.sign_in() {
                        None
                    } else {
                        oldest(|t| !t.terminal())
                    }
                });
            match victim {
                Some(i) => {
                    if let Some(gone) = state.events.remove(i) {
                        self.drops.add(gone.tag(), 1);
                    }
                }
                None => {
                    self.drops.add(tag, 1);
                    // Not for a sign-in: one line per refused credential would flood the log instead.
                    if !tag.sign_in() {
                        tracing::warn!(
                            kind = tag.name(),
                            "event queue full of terminal events: the incoming event was dropped"
                        );
                    }
                    return;
                }
            }
        }
        state.events.push_back(Arc::clone(event));
        drop(state);
        self.wake.notify_one();
    }

    fn depth(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .events
            .len()
    }
}

/// A registered sink with its queue and thread.
struct SinkHandle {
    sink: Arc<dyn EventSink>,
    queue: Arc<Queue>,
    thread: Mutex<Option<JoinHandle<()>>>,
    done: Mutex<mpsc::Receiver<()>>,
    /// One bit per [`EventKindTag`] the sink accepts, read once at the start.
    wanted: u32,
}

/// The most events one delivery call gets.
const BATCH: usize = 256;

impl SinkHandle {
    fn start(sink: Arc<dyn EventSink>, capacity: usize) -> Self {
        let queue = Arc::new(Queue {
            state: Mutex::new(QueueState::default()),
            wake: Condvar::new(),
            capacity: capacity.max(1),
            drops: Drops::default(),
        });
        // Asked once, here, so that a kind the sink ignores never takes a place in its
        // bounded queue and `emit` never runs sink code. A panic keeps the kind.
        let wanted = EventKindTag::ALL.into_iter().fold(0, |mask, tag| {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sink.accept(tag))) {
                Ok(false) => mask,
                _ => mask | 1 << tag as u32,
            }
        });
        let (done_tx, done_rx) = mpsc::channel();
        let worker_queue = Arc::clone(&queue);
        let worker_sink = Arc::clone(&sink);
        let spawned = std::thread::Builder::new()
            .name(format!("krishiv-events-{}", sink.name().replace('\0', "")))
            .spawn(move || {
                loop {
                    let batch: Vec<Arc<EngineEvent>> = {
                        let mut state = worker_queue
                            .state
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        while state.events.is_empty() && !state.closed {
                            state = worker_queue
                                .wake
                                .wait(state)
                                .unwrap_or_else(PoisonError::into_inner);
                        }
                        if state.events.is_empty() {
                            break;
                        }
                        let n = state.events.len().min(BATCH);
                        state.events.drain(..n).collect()
                    };
                    // A panicking sink loses its batch, never the thread's queue or a query.
                    let delivered = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let wanted: Vec<Arc<EngineEvent>> = batch
                            .iter()
                            .filter(|e| worker_sink.accept(e.tag()))
                            .cloned()
                            .collect();
                        if !wanted.is_empty() {
                            worker_sink.deliver(&wanted);
                        }
                    }));
                    if delivered.is_err() {
                        for e in &batch {
                            worker_queue.drops.add(e.tag(), 1);
                        }
                        tracing::warn!(sink = worker_sink.name(), "event sink panicked");
                    }
                }
                worker_sink.flush();
                // The receiver may be gone (the bus detached from a stuck sink).
                done_tx.send(()).ok();
            });
        let thread = match spawned {
            Ok(t) => Some(t),
            Err(e) => {
                tracing::warn!(error = %e, "event sink thread did not start; its events are dropped");
                queue
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .closed = true;
                None
            }
        };
        Self {
            sink,
            queue,
            thread: Mutex::new(thread),
            done: Mutex::new(done_rx),
            wanted,
        }
    }

    /// Stops accepting events, lets the thread drain what is queued and waits up to `bound` for it. What the
    /// thread has not delivered by then is counted as dropped and the thread is left to finish alone.
    fn shutdown(&self, bound: Duration) {
        {
            let mut state = self
                .queue
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
        }
        self.queue.wake.notify_all();
        let Some(thread) = self
            .thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return;
        };
        let finished = self
            .done
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .recv_timeout(bound)
            .is_ok();
        if finished {
            thread.join().ok();
        } else {
            let mut state = self
                .queue
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for e in state.events.drain(..) {
                self.queue.drops.add(e.tag(), 1);
            }
        }
    }
}

/// How long dropping a bus waits for each sink to drain.
pub const SHUTDOWN_FLUSH: Duration = Duration::from_secs(5);

/// The runtime's event bus: sinks, their queues and threads. See the module documentation.
pub struct EventBus {
    sinks: RwLock<Vec<Arc<SinkHandle>>>,
    active: AtomicBool,
    compute_id: String,
    text_max: usize,
    capacity: usize,
    next_seq: AtomicU64,
    /// The counters of the HTTP sender, once one is registered (feature `events-http`).
    http: std::sync::OnceLock<Arc<HttpCounters>>,
}

/// The counters of the HTTP sender of the event file (EN-B1), read as gauges `krishiv_events_http_*`.
#[derive(Debug, Default)]
pub(crate) struct HttpCounters {
    /// Events the receiver accepted.
    pub(crate) sent: AtomicU64,
    /// Single lines skipped because the receiver refused them.
    pub(crate) rejected: AtomicU64,
    /// Segments rotated away before they were sent.
    pub(crate) lost_segments: AtomicU64,
    /// Bytes on disk past the cursor.
    pub(crate) lag_bytes: AtomicU64,
    /// Unix milliseconds of the last accepted batch; 0 for none yet.
    pub(crate) last_success_ms: AtomicU64,
}

impl EventBus {
    /// The HTTP sender's counters, when one runs.
    #[must_use]
    pub(crate) fn http_counters(&self) -> Option<&Arc<HttpCounters>> {
        self.http.get()
    }

    #[cfg(feature = "events-http")]
    pub(crate) fn set_http_counters(&self, counters: Arc<HttpCounters>) {
        self.http.set(counters).ok();
    }
}

impl fmt::Debug for EventBus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventBus")
            .field("active", &self.is_active())
            .field("compute_id", &self.compute_id)
            .finish_non_exhaustive()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new(host_name(), 4096, 10_000)
    }
}

/// The machine's name: the default `krishiv.compute.id`.
pub(crate) fn host_name() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .map(|h| h.trim().to_owned())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "localhost".to_owned())
}

impl EventBus {
    /// A bus with no sink: `compute_id` names what usage is billed to, `text_max` cuts statement text,
    /// `capacity` bounds every sink's queue.
    #[must_use]
    pub fn new(compute_id: String, text_max: usize, capacity: usize) -> Self {
        Self {
            sinks: RwLock::new(Vec::new()),
            active: AtomicBool::new(false),
            compute_id,
            text_max,
            capacity,
            next_seq: AtomicU64::new(0),
            http: std::sync::OnceLock::new(),
        }
    }

    /// Adds a sink, started on its own thread.
    pub fn register(&self, sink: Arc<dyn EventSink>) {
        let handle = Arc::new(SinkHandle::start(sink, self.capacity));
        self.sinks
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push(handle);
        self.active.store(true, Ordering::Release);
    }

    /// Whether any sink is registered: when not, callers build no event.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// The `krishiv.compute.id` of this runtime.
    #[must_use]
    pub fn compute_id(&self) -> &str {
        &self.compute_id
    }

    /// Hands `event` to every sink that accepts its kind. Never blocks on a sink, never fails.
    pub fn emit(&self, event: EngineEvent) {
        let event = Arc::new(event);
        for h in self
            .sinks
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            // The mask was read at the start, so no sink code runs here (this may hold the history
            // lock), and a kind the sink does not accept takes no place in its queue.
            if h.wanted & (1 << event.tag() as u32) != 0 {
                h.queue.push(&event);
            }
        }
    }

    /// Emits the audit event `kind` (a `seq` from the bus's one counter) when a sink is registered; with
    /// none, builds nothing. Never blocks, never fails.
    pub fn audit(&self, kind: AuditEventKind) {
        if !self.is_active() {
            return;
        }
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        self.emit(EngineEvent::Audit(AuditEvent {
            version: SCHEMA_VERSION,
            seq,
            emitted_at_ms: now_ms(),
            compute_id: self.compute_id.clone(),
            kind,
        }));
    }

    /// Events of `kind` the sink named `sink` dropped.
    #[must_use]
    pub fn dropped(&self, sink: &str, kind: EventKindTag) -> u64 {
        self.sinks
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|h| h.sink.name() == sink)
            .map(|h| h.queue.drops.get(kind))
            .sum()
    }

    /// Events dropped by every sink, all kinds (`krishiv_events_dropped`).
    #[must_use]
    pub fn dropped_total(&self) -> u64 {
        self.sinks
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|h| {
                h.sink.lost()
                    + EventKindTag::ALL
                        .iter()
                        .map(|k| h.queue.drops.get(*k))
                        .sum::<u64>()
            })
            .sum()
    }

    /// Events waiting across all sinks (`krishiv_events_queue_depth`).
    #[must_use]
    pub fn queue_depth(&self) -> usize {
        self.sinks
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|h| h.queue.depth())
            .sum()
    }

    /// Stops every sink, each given `bound` to drain.
    pub fn shutdown(&self, bound: Duration) {
        let sinks: Vec<_> = self
            .sinks
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for h in sinks {
            h.shutdown(bound);
        }
    }

    /// The event of `row` for the transition `kind` of query `row`, with its next `seq`.
    pub(crate) fn make(&self, row: &mut QueryRow, kind: Transition) -> EngineEvent {
        let (seq, query) = self.next(row);
        let kind = match kind {
            Transition::Submitted => QueryEventKind::Submitted {
                statement_class: row.statement_class.map(str::to_owned),
                text: row
                    .text
                    .as_deref()
                    .map(|t| cut(&krishiv_sql::mask_literals(t), self.text_max)),
            },
            Transition::Queued => QueryEventKind::Queued,
            Transition::Started => QueryEventKind::Started {
                resource_group: row.resource_group.clone(),
                queued_ns: row
                    .queued_ns
                    .and_then(|n| u64::try_from(n).ok())
                    .unwrap_or(0),
            },
            Transition::Ended if row.state == "cancelled" => QueryEventKind::Cancelled {
                reason: row.cancel_reason.map(str::to_owned),
                usage: self.usage(row, seq),
                reads: row.used.reads.to_vec(),
                writes: row.used.writes.to_vec(),
                started: row.started_ms.is_some(),
            },
            Transition::Ended => QueryEventKind::Finished(Box::new(FinishedEvent {
                state: row.state.to_owned(),
                usage: self.usage(row, seq),
                error_class: row.error_class.clone(),
                statement_class: row.statement_class.map(str::to_owned),
                reads: row.used.reads.to_vec(),
                writes: row.used.writes.to_vec(),
                result_cache_hit: row.result_cache_hit,
                plan_shape: row.plan_shape.map(|s| format!("{s:032x}")),
                refused: row.refused,
            })),
        };
        Self::envelope(seq, query, kind)
    }

    /// The `progress` event of the running query `row`: its usage so far. Rows and files read and
    /// rows written are counted when operators end, so they are not known yet.
    pub(crate) fn progress(&self, row: &mut QueryRow, live: &LiveUsage) -> EngineEvent {
        let (seq, query) = self.next(row);
        let signed = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
        let nanos = |d: Duration| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
        let counters = live.counters;
        let spill = |n: u64| (!live.withheld).then_some(signed(n));
        let usage = UsageRecord {
            kind: UsageKind::Progress,
            workload_class: live.workload_class.map(str::to_owned),
            wall_ns: counters.elapsed.map(nanos),
            cpu_ns: Some(nanos(counters.busy)),
            bytes_scanned: live.bytes_read.map(signed),
            bytes_written: Some(signed(live.bytes_written)),
            bytes_by_location: live.bytes_by_location.clone(),
            files_written: Some(signed(live.files_written)),
            spill_bytes: spill(counters.spill_bytes),
            spill_files: spill(counters.spill_files),
            peak_memory_bytes: Some(signed(counters.peak_memory)),
            ..self.usage(row, seq)
        };
        Self::envelope(seq, query, QueryEventKind::Progress(usage))
    }

    /// The next `seq` of `row`, and what names its query.
    fn next(&self, row: &mut QueryRow) -> (u64, QueryRef) {
        // One counter for the bus: an operation id reused by a later execution never repeats a `seq`.
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        row.event_seq = seq + 1;
        let query = QueryRef {
            query_id: row.id.clone(),
            session_id: row.session_id.clone(),
            principal: row.principal.clone(),
            delegated_by: row.delegated_by.clone(),
            actor: row.actor.clone(),
            acting_app: row.acting_app.clone(),
            compute_id: self.compute_id.clone(),
            trace_id: row.trace_id.clone(),
            client_trace_id: row.client_trace_id.clone(),
            client_span_id: row.client_span_id.clone(),
            tags: row.tags.clone(),
            stage_id: None,
            task_id: None,
            attempt: None,
            worker_id: None,
            owner: row.owner.clone(),
        };
        (seq, query)
    }

    fn envelope(seq: u64, query: QueryRef, kind: QueryEventKind) -> EngineEvent {
        EngineEvent::Query(QueryEvent {
            version: SCHEMA_VERSION,
            seq,
            emitted_at_ms: now_ms(),
            query,
            kind,
        })
    }

    fn usage(&self, row: &QueryRow, seq: u64) -> UsageRecord {
        UsageRecord {
            record_id: UsageRecordId::new(row.session_id.clone(), row.id.clone(), seq),
            kind: UsageKind::Final,
            principal: row.principal.clone(),
            delegated_by: row.delegated_by.clone(),
            actor: row.actor.clone(),
            acting_app: row.acting_app.clone(),
            session_id: row.session_id.clone(),
            compute_id: self.compute_id.clone(),
            workload_class: row.workload_class.map(str::to_owned),
            resource_group: row.resource_group.clone(),
            statement_class: row.statement_class.map(str::to_owned),
            window_start_ms: row.started_ms.unwrap_or(row.submitted_ms),
            window_end_ms: row.ended_ms.unwrap_or_else(now_ms),
            wall_ns: row.wall_ns,
            queued_ns: row.queued_ns,
            planning_ns: row.planning_ns,
            cpu_ns: row.cpu_ns,
            bytes_scanned: row.bytes_read,
            rows_read: row.rows_read,
            files_read: row.files_read,
            bytes_written: row.bytes_written,
            bytes_by_location: row.bytes_by_location.clone(),
            rows_written: row.rows_written,
            files_written: row.files_written,
            spill_bytes: row.spill_bytes,
            spill_files: row.spill_files,
            ai_calls: row.ai.map(|ai| ai.calls),
            ai_tokens_in: row.ai.map(|ai| ai.tokens_in),
            ai_tokens_out: row.ai.map(|ai| ai.tokens_out),
            ai_cost: row.ai.map(|ai| ai.cost),
            ai_cache_hits: row.ai.map(|ai| ai.cache_hits),
            peak_memory_bytes: row.peak_memory_bytes,
            result_cache_hit: row.result_cache_hit,
        }
    }
}

impl Drop for EventBus {
    fn drop(&mut self) {
        self.shutdown(SHUTDOWN_FLUSH);
    }
}

/// A change of a `system.queries` row that is an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transition {
    /// The row was added.
    Submitted,
    /// The state became `queued`.
    Queued,
    /// `started_ms` was set.
    Started,
    /// The row ended, or its outcome or its write's changed after it ended.
    Ended,
}

/// The facts of a row that decide which events an update produced.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowMark {
    state: &'static str,
    started: bool,
    ended: bool,
    /// A write of the row waits for its commit.
    pending: bool,
}

impl RowMark {
    /// The mark of `row` now.
    pub(crate) fn of(row: &QueryRow) -> Self {
        Self {
            state: row.state,
            started: row.started_ms.is_some(),
            ended: row.ended_ms.is_some(),
            pending: row.used.is_pending(),
        }
    }

    /// The transitions from `self` to `after`, in order.
    pub(crate) fn since(self, after: Self) -> impl Iterator<Item = Transition> {
        let queued = after.state == "queued" && self.state != "queued";
        let started = after.started && !self.started;
        // The first end, or a change of a row that had ended: its state (`QueryLog::fail`), or the files
        // it wrote are committed now (`QueryLog::settle_files`).
        let settled = self.pending && !after.pending;
        let ended = after.ended && (!self.ended || after.state != self.state || settled);
        [
            queued.then_some(Transition::Queued),
            started.then_some(Transition::Started),
            ended.then_some(Transition::Ended),
        ]
        .into_iter()
        .flatten()
    }
}

/// Cuts `text` to at most `max` bytes at a character boundary.
fn cut(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

/// The path of segment `n` under `prefix`: `<prefix>.<n:06>.jsonl`.
pub(crate) fn segment_file(prefix: &std::path::Path, n: u64) -> PathBuf {
    let mut name = prefix.as_os_str().to_owned();
    name.push(format!(".{n:06}.jsonl"));
    PathBuf::from(name)
}

/// The segment numbers on disk under `prefix`, ascending.
pub(crate) fn list_segments(prefix: &std::path::Path) -> std::io::Result<Vec<u64>> {
    let (Some(dir), Some(stem)) = (prefix.parent(), prefix.file_name()) else {
        return Ok(Vec::new());
    };
    let dir = if dir.as_os_str().is_empty() {
        std::path::Path::new(".")
    } else {
        dir
    };
    let head = format!("{}.", stem.to_string_lossy());
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if let Some(n) = name
            .strip_prefix(&head)
            .and_then(|r| r.strip_suffix(".jsonl"))
            .and_then(|r| r.parse::<u64>().ok())
        {
            found.push(n);
        }
    }
    found.sort_unstable();
    Ok(found)
}

/// A sink that appends one JSON document per line to `<prefix>.<n>.jsonl`, moving to the next segment past
/// `max_bytes` and keeping the newest `max_files`. A segment is complete lines only; a failed write is
/// logged and counted in [`JsonLinesSink::failures`], never raised.
#[derive(Debug)]
pub struct JsonLinesSink {
    prefix: PathBuf,
    max_bytes: u64,
    max_files: usize,
    state: Mutex<JsonState>,
    failures: AtomicU64,
}

#[derive(Debug, Default)]
struct JsonState {
    file: Option<std::io::BufWriter<std::fs::File>>,
    written: u64,
    /// Bytes of the open segment known to hold only whole lines (flushed).
    committed: u64,
    /// Events of the batch in hand that an earlier segment's flush made durable.
    durable: usize,
    segment: u64,
}

impl JsonLinesSink {
    /// A sink writing under `prefix` (a directory is created for its parent).
    #[must_use]
    pub fn new(prefix: PathBuf, max_bytes: u64, max_files: usize) -> Self {
        Self {
            prefix,
            max_bytes: max_bytes.max(1),
            max_files: max_files.max(1),
            state: Mutex::new(JsonState::default()),
            failures: AtomicU64::new(0),
        }
    }

    /// Events lost to failed writes.
    #[must_use]
    pub fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    fn segment_path(&self, n: u64) -> PathBuf {
        segment_file(&self.prefix, n)
    }

    /// The segment numbers on disk under the prefix, ascending. A directory that cannot be listed is an
    /// error, not an empty list. Names are matched lossily so a non-UTF-8 prefix still finds its segments.
    fn existing_segments(&self) -> std::io::Result<Vec<u64>> {
        list_segments(&self.prefix)
    }

    fn open_next(&self, state: &mut JsonState) -> std::io::Result<()> {
        // The old file stays in the state until its flush succeeds, so a failure can still cut its tail.
        if let Some(f) = state.file.as_mut() {
            f.flush()?;
        }
        state.file = None;
        if let Some(dir) = self.prefix.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)?;
        }
        let existing = self.existing_segments()?;
        // The next number follows the highest on disk (a restart continues after the previous run, so name
        // order stays time order); it is committed to the state only once the file is open.
        let highest = existing.last().copied().unwrap_or(0).max(state.segment);
        let next = highest
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("event file segment numbers are exhausted"))?;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.segment_path(next))?;
        state.segment = next;
        state.written = file.metadata().map_or(0, |m| m.len());
        state.committed = state.written;
        state.file = Some(std::io::BufWriter::new(file));
        // Keep the newest `max_files` segments, whatever gaps or a lower limit leave behind.
        let keep = self.max_files.saturating_sub(1);
        let old: Vec<u64> = existing.into_iter().filter(|n| *n != next).collect();
        let excess = old.len().saturating_sub(keep);
        for n in &old[..excess] {
            std::fs::remove_file(self.segment_path(*n)).ok();
        }
        Ok(())
    }

    /// Writes the lines, each with its line end; on failure returns the error with the count of those an earlier
    /// segment's flush made durable, read under the same lock so a concurrent delivery cannot change it.
    fn write(&self, batch: &[String]) -> Result<(), (std::io::Error, usize)> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let result = self.write_locked(&mut state, batch);
        let durable = state.durable;
        if result.is_err() {
            // A failed write may leave a partial line: never append to that segment again, and cut it
            // back to the last flushed whole line.
            if let Some(f) = state.file.take() {
                drop(f.into_parts().0);
                let path = self.segment_path(state.segment);
                let cut = std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .and_then(|f| f.set_len(state.committed));
                if let Err(e) = cut {
                    tracing::warn!(error = %e, "event file tail could not be repaired");
                }
            }
        }
        result.map_err(|e| (e, durable))
    }

    fn write_locked(&self, state: &mut JsonState, batch: &[String]) -> std::io::Result<()> {
        state.durable = 0;
        for (i, line) in batch.iter().enumerate() {
            if state.file.is_none() || state.written >= self.max_bytes {
                if let Some(f) = state.file.as_mut() {
                    f.flush()?;
                    state.committed = state.written;
                    state.durable = i;
                }
                self.open_next(state)?;
            }
            let len = line.len() as u64;
            if let Some(f) = state.file.as_mut() {
                f.write_all(line.as_bytes())?;
            }
            state.written += len;
        }
        if let Some(f) = state.file.as_mut() {
            f.flush()?;
        }
        state.committed = state.written;
        state.durable = batch.len();
        Ok(())
    }
}

impl EventSink for JsonLinesSink {
    fn name(&self) -> &str {
        "jsonl"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        let lines: Vec<String> = batch.iter().map(|e| format!("{}\n", e.to_json())).collect();
        if let Err((e, durable)) = self.write(&lines) {
            self.failures.fetch_add(
                batch.len().saturating_sub(durable) as u64,
                Ordering::Relaxed,
            );
            tracing::warn!(error = %e, "event file write failed");
        }
    }

    fn lost(&self) -> u64 {
        self.failures()
    }

    fn flush(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(f) = state.file.as_mut()
            && let Err(e) = f.flush()
        {
            self.failures.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(error = %e, "event file flush failed");
        }
    }
}

#[cfg(feature = "events-http")]
pub(crate) mod http;

#[cfg(test)]
mod tests;
