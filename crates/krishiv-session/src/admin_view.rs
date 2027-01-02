// SPDX-License-Identifier: Apache-2.0
//! What an administrator's API shows of a runtime's sessions and queries (P3-T066 §5.3): the rows
//! of `system.sessions` and `system.queries` as plain data, and who owns each, so the server can
//! apply ADR 0046's own-rows rule and the `Operate` / `Monitor` privileges before it answers.
//! Nothing here asks the access policy; the caller has.

use krishiv_plan::analyzer::Principal;

use crate::runtime::EngineRuntime;
use crate::sessions::{SessionRow, owner_key};
use crate::system::{OperatorRow, QueryRow};

/// A session as `system.sessions` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionInfo {
    /// The session id.
    pub session_id: String,
    /// The principal the session acts for.
    pub principal: String,
    /// The service principal acting for it (trusted impersonation), if any.
    pub delegated_by: Option<String>,
    /// The agent or token that acted for the principal, as the platform named it, if any (MCP-E3).
    pub actor: Option<String>,
    /// The app whose session it is, if any (DP-E1).
    pub acting_app: Option<String>,
    /// The client type it announced, if any (client-asserted).
    pub client_type: Option<String>,
    /// `connect`, `flight_sql` or `embedded`.
    pub transport: String,
    /// `open`, `closed`, `expired` or `killed`.
    pub state: String,
    /// When it was created, in milliseconds since the Unix epoch.
    pub created_ms: i64,
    /// When it was last used.
    pub last_active_ms: i64,
    /// When it ended, if it did.
    pub closed_ms: Option<i64>,
    /// Why it ended (`release_session`, `idle_timeout`, `admin_kill`, `drain`), if it did.
    pub close_reason: Option<String>,
    /// The session's tags.
    pub tags: Vec<(String, String)>,
    /// Queries it runs now.
    pub queries_running: i64,
    /// Queries it has started.
    pub queries_started: i64,
    /// The catalog an unqualified name resolves in.
    pub current_catalog: String,
    /// The namespace an unqualified name resolves in.
    pub current_namespace: String,
    /// The idle limit it is held to, if it has one.
    pub idle_timeout_ms: Option<i64>,
    owner: String,
}

impl SessionInfo {
    /// Whether `principal` owns the session (the own-rows rule of `system.sessions`).
    #[must_use]
    pub fn is_owned_by(&self, principal: &Principal) -> bool {
        self.owner == owner_key(principal)
    }

    fn of(r: SessionRow) -> Self {
        Self {
            session_id: r.session_id,
            principal: r.principal,
            delegated_by: r.delegated_by,
            actor: r.actor,
            acting_app: r.acting_app,
            client_type: r.client_type,
            transport: r.transport.to_owned(),
            state: r.state.to_owned(),
            created_ms: r.created_ms,
            last_active_ms: r.last_active_ms,
            closed_ms: r.closed_ms,
            close_reason: r.close_reason.map(str::to_owned),
            tags: r.tags,
            queries_running: r.queries_running,
            queries_started: r.queries_started,
            current_catalog: r.current_catalog,
            current_namespace: r.current_namespace,
            idle_timeout_ms: r.idle_timeout_ms,
            owner: r.owner,
        }
    }
}

/// A query as `system.queries` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryInfo {
    /// The query id (the operation id, or a minted UUIDv7).
    pub id: String,
    /// The session that ran it.
    pub session_id: String,
    /// The principal it ran for.
    pub principal: String,
    /// `queued`, `running`, `finished`, `failed`, `cancelled` or `denied`.
    pub state: String,
    /// `READ`, `WRITE`, `DDL`, `SESSION` or `ADMIN`, when classified.
    pub statement_class: Option<String>,
    /// The statement text, cut and masked by the session's text policy.
    pub text: Option<String>,
    /// When it was submitted, in milliseconds since the Unix epoch.
    pub submitted_ms: i64,
    /// When admission let it run.
    pub started_ms: Option<i64>,
    /// When it ended.
    pub ended_ms: Option<i64>,
    /// The error class of a failed query.
    pub error_class: Option<String>,
    /// The resource group it ran in, if a controller placed it.
    pub resource_group: Option<String>,
    /// The tags it carried (the session's and the request's).
    pub tags: Vec<(String, String)>,
    /// Time spent waiting for admission. `None` while it is not known.
    pub queued_ns: Option<i64>,
    /// Time spent planning. `None` while it is not known.
    pub planning_ns: Option<i64>,
    /// Wall time of the run. `None` while it is not known.
    pub wall_ns: Option<i64>,
    /// CPU time of its operators. `None` while it is not known.
    pub cpu_ns: Option<i64>,
    /// The most memory it had reserved at once. `None` while it is not known.
    pub peak_memory_bytes: Option<i64>,
    /// Rows it returned. `None` while it is not known.
    pub rows_produced: Option<i64>,
    /// Rows its scans read. `None` while it is not known.
    pub rows_read: Option<i64>,
    /// Bytes its scans read. `None` while it is not known.
    pub bytes_read: Option<i64>,
    /// Files its scans read. `None` while it is not known.
    pub files_read: Option<i64>,
    /// Rows it wrote to a table or path. `None` while it is not known.
    pub rows_written: Option<i64>,
    /// Bytes it wrote to a table or path. `None` while it is not known.
    pub bytes_written: Option<i64>,
    /// Files it wrote to a table or path. `None` while it is not known.
    pub files_written: Option<i64>,
    /// Bytes it spilled to disk. `None` while it is not known.
    pub spill_bytes: Option<i64>,
    /// Spill files it created. `None` while it is not known.
    pub spill_files: Option<i64>,
    owner: String,
}

impl QueryInfo {
    /// Whether `principal` owns the query.
    #[must_use]
    pub fn is_owned_by(&self, principal: &Principal) -> bool {
        self.owner == owner_key(principal)
    }

    fn of(r: QueryRow) -> Self {
        Self {
            id: r.id,
            session_id: r.session_id,
            principal: r.principal,
            state: r.state.to_owned(),
            statement_class: r.statement_class.map(str::to_owned),
            text: r.text,
            submitted_ms: r.submitted_ms,
            started_ms: r.started_ms,
            ended_ms: r.ended_ms,
            error_class: r.error_class,
            resource_group: r.resource_group,
            tags: r.tags,
            queued_ns: r.queued_ns,
            planning_ns: r.planning_ns,
            wall_ns: r.wall_ns,
            cpu_ns: r.cpu_ns,
            peak_memory_bytes: r.peak_memory_bytes,
            rows_produced: r.rows_produced,
            rows_read: r.rows_read,
            bytes_read: r.bytes_read,
            files_read: r.files_read,
            rows_written: r.rows_written,
            bytes_written: r.bytes_written,
            files_written: r.files_written,
            spill_bytes: r.spill_bytes,
            spill_files: r.spill_files,
            owner: r.owner,
        }
    }
}

/// One operator of a query, as `system.queries.operators` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorInfo {
    /// The operator's id within the query.
    pub operator_id: i32,
    /// The plan node it runs, if it runs one.
    pub node_id: Option<i32>,
    /// The operator's name.
    pub name: String,
    /// Its role in the pipeline (`source`, `operator` or `sink`).
    pub role: String,
    /// Drivers that ran it.
    pub drivers: i64,
    /// Rows it took.
    pub rows_in: i64,
    /// Rows it gave.
    pub rows_out: i64,
    /// Batches it took.
    pub batches_in: i64,
    /// Batches it gave.
    pub batches_out: i64,
    /// Compute time over all drivers.
    pub compute_ns: i64,
    /// Compute time of its slowest driver.
    pub max_driver_compute_ns: i64,
    /// Time blocked on input or output.
    pub blocked_io_ns: i64,
    /// Time blocked on memory.
    pub blocked_memory_ns: i64,
    /// Time blocked on a full sink.
    pub blocked_sink_ns: i64,
    /// The most memory it had reserved at once.
    pub peak_reserved_bytes: i64,
    /// Times it spilled.
    pub spills: i64,
    /// Bytes of memory it spilled.
    pub spilled_bytes: i64,
    /// Spill files it created.
    pub spill_files: i64,
    /// Bytes it wrote to spill files.
    pub spill_write_bytes: i64,
}

impl OperatorInfo {
    fn of(r: &OperatorRow) -> Self {
        Self {
            operator_id: r.operator_id,
            node_id: r.node_id,
            name: r.name.clone(),
            role: r.role.to_owned(),
            drivers: r.drivers,
            rows_in: r.rows_in,
            rows_out: r.rows_out,
            batches_in: r.batches_in,
            batches_out: r.batches_out,
            compute_ns: r.compute_ns,
            max_driver_compute_ns: r.max_driver_compute_ns,
            blocked_io_ns: r.blocked_io_ns,
            blocked_memory_ns: r.blocked_memory_ns,
            blocked_sink_ns: r.blocked_sink_ns,
            peak_reserved_bytes: r.peak_reserved_bytes,
            spills: r.spills,
            spilled_bytes: r.spilled_bytes,
            spill_files: r.spill_files,
            spill_write_bytes: r.spill_write_bytes,
        }
    }
}

/// One advisor hint of a finished query, as `system.queries.hints` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HintInfo {
    /// The stable code of the hint.
    pub code: String,
    /// The plan node it is about, if one.
    pub node_id: Option<i32>,
    /// The operator it is about, if one.
    pub operator_id: Option<i32>,
    /// What it says.
    pub message: String,
}

/// One run of a query with its operators and hints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryDetail {
    /// The query as the listing shows it.
    pub query: QueryInfo,
    /// Its operators; empty until the query ends.
    pub operators: Vec<OperatorInfo>,
    /// Its hints. `None` until the query ends, or when the advisor is off; empty when the advisor
    /// had nothing to say.
    pub hints: Option<Vec<HintInfo>>,
}

/// One column worth partitioning a table by, from the kept query history.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionAdviceInfo {
    /// The table.
    pub table: String,
    /// The queries on that table the advice was drawn from.
    pub table_queries: u64,
    /// The column's place among the table's columns, from 1 (the best).
    pub rank: u32,
    /// The column.
    pub column: String,
    /// The queries that filtered on it.
    pub queries: u64,
    /// Its distinct values, as estimated.
    pub distinct: u64,
    /// The share of the rows partitioning would have skipped, from 0 to 1.
    pub pruned_fraction: f64,
}

impl EngineRuntime {
    /// Every session the runtime remembers (live ones by creation time, then the ended ones),
    /// whoever owns it. The caller filters by [`SessionInfo::is_owned_by`] or holds `Monitor`.
    #[must_use]
    pub fn session_infos(&self) -> Vec<SessionInfo> {
        self.sessions
            .snapshot(|| self.running_counts())
            .into_iter()
            .map(SessionInfo::of)
            .collect()
    }

    /// The registry the streaming runtime reports its queries to (`system.streams`).
    #[must_use]
    pub fn streams(&self) -> &std::sync::Arc<crate::streams::StreamRegistry> {
        &self.streams
    }

    /// Every query in the runtime's history (running and queued ones included), oldest first,
    /// whoever owns it.
    #[must_use]
    pub fn query_infos(&self) -> Vec<QueryInfo> {
        self.history
            .snapshot(None)
            .into_iter()
            .map(QueryInfo::of)
            .collect()
    }

    /// Every run in the history under the query id `id`, oldest first, whoever owns it: a client
    /// chooses its operation ids, so two sessions can use the same one.
    #[must_use]
    pub fn query_details(&self, id: &str) -> Vec<QueryDetail> {
        self.history
            .snapshot(None)
            .into_iter()
            .filter(|r| r.id == id)
            .map(|r| QueryDetail {
                operators: r.operators.iter().map(OperatorInfo::of).collect(),
                hints: r.hints.as_ref().map(|hints| {
                    hints
                        .iter()
                        .map(|h| HintInfo {
                            code: h.code.to_owned(),
                            node_id: h.node_id,
                            operator_id: h.operator_id,
                            message: h.message.clone(),
                        })
                        .collect()
                }),
                query: QueryInfo::of(r),
            })
            .collect()
    }

    /// The partition advice over the kept query history (`system.partition_advice`), by table and
    /// then best column first; empty when the runtime keeps no history. It is drawn from every
    /// principal's queries, so only a caller with `Monitor` may see it. Reads files, so an async
    /// caller runs it off its executor.
    #[must_use]
    pub fn partition_advice(&self) -> Vec<PartitionAdviceInfo> {
        let Some(store) = &self.profile_history else {
            return Vec::new();
        };
        crate::partition_advice::from_history(store.dir())
            .into_iter()
            .flat_map(|t| {
                let (table, table_queries) = (t.table, t.queries);
                (1u32..)
                    .zip(t.advice)
                    .map(move |(rank, a)| PartitionAdviceInfo {
                        table: table.clone(),
                        table_queries,
                        rank,
                        column: a.column,
                        queries: a.queries,
                        distinct: a.distinct,
                        pruned_fraction: a.pruned_fraction,
                    })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::executor::block_on;
    use krishiv_plan::analyzer::{Principal, PrincipalKind};

    use crate::Session;

    #[test]
    fn a_session_and_its_query_show_with_their_owner() {
        let rt = crate::EngineRuntime::builder().build().unwrap();
        let alice = Principal::new("alice", PrincipalKind::User);
        let s = Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(alice.clone())
            .build()
            .unwrap();
        block_on(async { s.sql("SELECT 1").await.unwrap().collect().await.unwrap() });
        let sessions = rt.session_infos();
        let mine = sessions
            .iter()
            .find(|i| i.principal == "alice")
            .expect("alice's session is listed");
        assert!(mine.is_owned_by(&alice));
        assert!(!mine.is_owned_by(&Principal::new("bob", PrincipalKind::User)));
        assert!(mine.queries_started >= 1);
        let queries = rt.query_infos();
        assert!(!queries.is_empty());
        let q = &queries[0];
        assert!(q.is_owned_by(&alice));
        assert!(!q.is_owned_by(&Principal::new("bob", PrincipalKind::User)));
        assert!(q.wall_ns.is_some(), "a finished query has its wall time");
        assert_eq!(q.rows_produced, Some(1));
        assert_eq!(mine.current_catalog, "spark_catalog");
        assert_eq!(mine.current_namespace, "default");
    }

    #[test]
    fn a_query_is_found_by_its_id_with_its_operators() {
        let rt = crate::EngineRuntime::builder().build().unwrap();
        let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
        block_on(async {
            let frame = s.sql("SELECT sum(id) FROM range(1000)").await.unwrap();
            frame.collect().await.unwrap()
        });
        let id = rt.query_infos().last().unwrap().id.clone();
        let runs = rt.query_details(&id);
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].query.id, id);
        assert!(!runs[0].operators.is_empty());
        assert!(rt.query_details("no-such-query").is_empty());
    }

    #[test]
    fn a_runtime_without_a_history_store_has_no_partition_advice() {
        let rt = crate::EngineRuntime::builder().build().unwrap();
        assert!(!rt.keeps_profile_history());
        assert!(rt.partition_advice().is_empty());
    }
}
