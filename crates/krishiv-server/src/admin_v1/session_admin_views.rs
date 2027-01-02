// SPDX-License-Identifier: Apache-2.0
//! `GetQuery` and `ListPartitionAdvice` of [`SessionAdmin`]: what a console in front of this server
//! shows of one query and of the kept history.
//!
//! The operators and hints of a run are the run's own. A stored plan is kept by query id alone, and a
//! client may reuse an id, so a plan is given only when it can be no other run's.

use krishiv_session::{
    HintInfo, OperatorInfo, PartitionAdviceInfo, Privilege, QueryDetail, QueryId,
};
use serde_json::Value;

use super::page::Page;
use super::session_admin::{SessionAdmin, Who, not_found, query_message};
use super::{
    AdminResult, Call, GetQueryRequest, GetQueryResponse, ListPartitionAdviceRequest,
    ListPartitionAdviceResponse, PartitionAdvice, QueryHint, QueryOperator, QueryPlanNode,
};

/// How long after its end a query's plan may still be on its way to the store, as the bundled
/// console waits for it.
const PLAN_WAIT_MS: i64 = 10_000;

/// The administrator views this API answers, as `console` rows of `system.capabilities`.
const VIEWS: &[(&str, &str)] = &[
    ("advice.partition", "ListPartitionAdvice"),
    ("query.hints", "GetQuery"),
    ("query.operators", "GetQuery"),
    ("query.plan", "GetQuery"),
    ("sessions.kill", "KillSession"),
];

/// Records [`VIEWS`].
pub(super) fn register() {
    for (view, rpc) in VIEWS {
        krishiv_session::register_console_view(view, "admin.v1", rpc);
    }
}

fn operator(o: OperatorInfo) -> QueryOperator {
    QueryOperator {
        operator_id: o.operator_id,
        node_id: o.node_id,
        name: o.name,
        role: o.role,
        drivers: o.drivers,
        rows_in: o.rows_in,
        rows_out: o.rows_out,
        batches_in: o.batches_in,
        batches_out: o.batches_out,
        compute_ns: o.compute_ns,
        max_driver_compute_ns: o.max_driver_compute_ns,
        blocked_io_ns: o.blocked_io_ns,
        blocked_memory_ns: o.blocked_memory_ns,
        blocked_sink_ns: o.blocked_sink_ns,
        peak_reserved_bytes: o.peak_reserved_bytes,
        spills: o.spills,
        spilled_bytes: o.spilled_bytes,
        spill_files: o.spill_files,
        spill_write_bytes: o.spill_write_bytes,
    }
}

fn hint(h: HintInfo) -> QueryHint {
    QueryHint {
        code: h.code,
        node_id: h.node_id,
        operator_id: h.operator_id,
        message: h.message,
    }
}

fn advice(a: PartitionAdviceInfo) -> PartitionAdvice {
    let count = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    PartitionAdvice {
        table: a.table,
        table_queries: count(a.table_queries),
        rank: i32::try_from(a.rank).unwrap_or(i32::MAX),
        column: a.column,
        queries: count(a.queries),
        distinct_values: count(a.distinct),
        pruned_fraction: a.pruned_fraction,
    }
}

fn node_id(v: &Value) -> Option<i32> {
    v.as_i64().and_then(|n| i32::try_from(n).ok())
}

/// The nodes of a stored profile document: id, name and children. A node's `detail` and `facts` are
/// the plan's own text and can hold the statement's literals, so they are never read.
fn plan_nodes(profile: &str) -> Vec<QueryPlanNode> {
    let doc: Value = serde_json::from_str(profile).unwrap_or(Value::Null);
    doc.get("plan")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|n| {
            Some(QueryPlanNode {
                node_id: n.get("id").and_then(node_id)?,
                name: n
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                children: n
                    .get("children")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(node_id)
                    .collect(),
            })
        })
        .collect()
}

impl SessionAdmin {
    /// The stored plan of `run`, empty while the store does not have it. The store may hold an
    /// earlier run's under the same id: that one ended before this run was submitted.
    fn plan_of(&self, run: &QueryDetail) -> Vec<QueryPlanNode> {
        match self.runtime().stored_profile(&run.query.id) {
            Ok(Some(p))
                if p.finished_at_ms >= run.query.submitted_ms
                    && p.principal == run.query.principal =>
            {
                plan_nodes(&p.profile)
            }
            Ok(_) => Vec::new(),
            Err(error) => {
                tracing::warn!(%error, query_id = %run.query.id, "the stored plan could not be read");
                Vec::new()
            }
        }
    }

    /// One query. A query of someone else's answers a caller without `Monitor` exactly as a missing
    /// one does.
    pub(super) fn do_get_query(
        &self,
        call: &Call,
        request: &GetQueryRequest,
    ) -> AdminResult<GetQueryResponse> {
        let who = Who::of(call);
        let id = &request.query_id;
        let visible = |d: &QueryDetail| who.monitor || d.query.is_owned_by(&who.principal);
        // Runs are filed under the canonical form of an id, however the caller wrote it.
        let key = QueryId::parse(id).map_or_else(|_| id.clone(), |q| q.to_string());
        let runs = self.runtime().query_details(&key);
        let Some(run) = runs
            .into_iter()
            .rev()
            .filter(|d| request.session_id.is_empty() || d.query.session_id == request.session_id)
            .find(visible)
        else {
            return Err(not_found(
                "INVALID_HANDLE.OPERATION_NOT_FOUND",
                "The operation",
                id,
            ));
        };
        let ended = !matches!(run.query.state.as_str(), "running" | "queued");
        let mut plan = if ended {
            self.plan_of(&run)
        } else {
            Vec::new()
        };
        // Read after the plan: a run has a stored plan only once it is listed, so a session whose
        // plan was just read under this id is in the list now.
        let now = self.runtime().query_details(&key);
        // The profile store has one profile an id: a later run's may be the one just read.
        let rerun = now
            .iter()
            .any(|d| d.query.submitted_ms > run.query.submitted_ms);
        let others: Vec<QueryDetail> = now
            .into_iter()
            .filter(|d| d.query.session_id != run.query.session_id)
            .collect();
        if rerun || !others.is_empty() {
            plan.clear();
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        let just_ended = run
            .query
            .ended_ms
            .is_some_and(|at| now_ms.saturating_sub(at) < PLAN_WAIT_MS);
        let mut query = query_message(&run.query);
        query.text = crate::internal::mask_literals(&query.text);
        let mut operators: Vec<QueryOperator> = run.operators.into_iter().map(operator).collect();
        operators.sort_by_key(|o| o.operator_id);
        Ok(GetQueryResponse {
            query: Some(query),
            hot_operator_id: operators
                .iter()
                .max_by_key(|o| o.compute_ns)
                .map(|o| o.operator_id),
            // A query that never ran an operator has no plan to wait for.
            plan_pending: ended
                && just_ended
                && plan.is_empty()
                && !rerun
                && others.is_empty()
                && !operators.is_empty()
                && self.runtime().keeps_profile_history(),
            // Said only of a run the caller may see: another's use of the id is not theirs to learn.
            plan_withheld: ended && others.iter().any(visible),
            plan,
            operators,
            hints_ready: run.hints.is_some(),
            hints: run.hints.into_iter().flatten().map(hint).collect(),
        })
    }

    /// The partition advice, for `Monitor` only: it is drawn from every principal's queries.
    pub(super) fn do_list_partition_advice(
        &self,
        call: &Call,
        request: &ListPartitionAdviceRequest,
    ) -> AdminResult<ListPartitionAdviceResponse> {
        self.require(
            call,
            Who::of(call).monitor,
            Privilege::Monitor,
            "ListPartitionAdvice",
            "system",
        )?;
        let filter = format!("partitionAdvice{:?}", request.table);
        let page = Page::parse(request.page_size, &request.page_token, &filter)?;
        let mut rows = self.runtime().partition_advice();
        rows.retain(|a| request.table.is_empty() || a.table == request.table);
        let (rows, next_page_token) = page.apply(
            rows,
            |a| (0, format!("{}\0{:010}", a.table, a.rank)),
            &filter,
        );
        Ok(ListPartitionAdviceResponse {
            advice: rows.into_iter().map(advice).collect(),
            next_page_token,
        })
    }
}
