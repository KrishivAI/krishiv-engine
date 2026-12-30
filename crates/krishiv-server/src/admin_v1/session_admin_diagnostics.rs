// SPDX-License-Identifier: Apache-2.0
//! `GetDiagnosticBundle` (OB6): one JSON document about one query, to hand to support. It holds no
//! rows, no error message and no statement literal.

use krishiv_session::{EngineRuntime, Privilege, QueryId, QueryInfo};
use serde_json::{Value, json};

use super::session_admin::{SessionAdmin, Who, not_found};
use super::{
    ADMIN_V1_REVISION, AdminResult, Call, GetDiagnosticBundleRequest, GetDiagnosticBundleResponse,
};

const RPC: &str = "GetDiagnosticBundle";

impl SessionAdmin {
    /// The bundle of the caller's own query, or of anyone's for a caller with `monitor`. Reads the
    /// history store, so the caller runs it off the async workers.
    pub(super) fn do_get_diagnostic_bundle(
        &self,
        call: &Call,
        request: &GetDiagnosticBundleRequest,
    ) -> AdminResult<GetDiagnosticBundleResponse> {
        let who = Who::of(call);
        let id = &request.query_id;
        let found = find(self.runtime(), &who, id);
        let own = found
            .as_ref()
            .is_some_and(|q| q.is_owned_by(&who.principal));
        let Some(query) = found.filter(|_| own || who.monitor) else {
            let class = "INVALID_HANDLE.OPERATION_NOT_FOUND";
            let error = not_found(class, "The operation", id);
            if who.monitor {
                self.log(call, RPC, id, false, "failed", class);
                return Err(error);
            }
            return Err(self.denied(call, Privilege::Monitor, RPC, "queries", id, error));
        };
        if !own {
            self.log(call, RPC, id, false, "ok", "");
        }
        let bundle = document(self.runtime(), &who, &query);
        Ok(GetDiagnosticBundleResponse {
            bundle: bundle.to_string(),
        })
    }
}

/// The query with this id: the same id may be live in several sessions, so the caller's own first.
fn find(runtime: &EngineRuntime, who: &Who, id: &str) -> Option<QueryInfo> {
    let key = QueryId::parse(id).ok()?.to_string();
    let mut first = None;
    for q in runtime.query_infos().into_iter().filter(|q| q.id == key) {
        if q.is_owned_by(&who.principal) {
            return Some(q);
        }
        first.get_or_insert(q);
    }
    first
}

fn document(runtime: &EngineRuntime, who: &Who, query: &QueryInfo) -> Value {
    let (profile, no_profile) = profile(runtime, query);
    // What `GetConfig` would not show this caller is not in their bundle either, and a sensitive
    // value is in nobody's: the bundle leaves the server.
    let configuration = who.monitor.then(|| {
        runtime
            .config_listing(None, false)
            .into_iter()
            .map(|c| json!({"key": c.key, "value": c.value, "withheld": c.withheld}))
            .collect::<Vec<_>>()
    });
    json!({
        "format": "krishiv.query-diagnostics",
        "version": 1,
        "server": {"version": crate::VERSION, "admin_v1_revision": ADMIN_V1_REVISION},
        "query": {
            "query_id": query.id,
            "session_id": query.session_id,
            "principal": query.principal,
            "state": query.state,
            "statement_class": query.statement_class,
            "statement": query.masked_text(),
            "submitted_ms": query.submitted_ms,
            "started_ms": query.started_ms,
            "ended_ms": query.ended_ms,
            "error_class": query.error_class,
            "resource_group": query.resource_group,
            "tags": query.tags,
        },
        "profile": profile,
        "profile_absent": no_profile,
        "server_configuration": configuration,
    })
}

/// The stored profile, or why there is none.
fn profile(runtime: &EngineRuntime, query: &QueryInfo) -> (Option<Value>, Option<&'static str>) {
    if !runtime.keeps_profile_history() {
        return (None, Some("krishiv.history.path is not set"));
    }
    if query.ended_ms.is_none() {
        return (None, Some("the query has not ended"));
    }
    let read = runtime
        .masked_profile(query)
        .map(|document| document.and_then(|d| serde_json::from_str::<Value>(&d).ok()));
    match read {
        Ok(Some(profile)) => (Some(profile), None),
        Ok(None) => (None, Some("the history store holds no profile of this run")),
        Err(error) => {
            tracing::warn!(query_id = %query.id, %error, "a stored profile could not be read");
            (None, Some("the history store could not be read"))
        }
    }
}
