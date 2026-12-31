// SPDX-License-Identifier: Apache-2.0
//! The scan planning calls of [`RestClient`] (REST spec 1.12; design `0.4-ice-rest-plan.md` §4): `planTableScan`,
//! `fetchPlanningResult`, `fetchScanTasks`, `cancelPlanning` and a plan's storage credentials. The order of the calls
//! and the reading of the answers are the connector's (`rest_plan.rs` there); this file sends them for the caller.
//!
//! - **Endpoints.** Planning is optional in the protocol: a table that asks for it needs `POST .../plan` in the
//!   catalog's `endpoints` (as in Java), checked at `loadTable`; the others are checked when they are needed. A plan
//!   is not cancelled at a catalog that does not offer it.
//! - **Resends.** A request is sent once, and once more after a 401 when the token can be renewed. Only when the
//!   catalog advertises `idempotency-key-lifetime` do the two `POST`s carry an `Idempotency-Key` (a UUIDv7 made for
//!   the operation, the same on every send of it), and then a lost answer or a 5xx is asked for once more, within
//!   the one deadline of the call.
//! - **Answers** are the raw bytes under the client's cap: the connector parses them. They may hold credentials.

use std::time::Instant;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::wipe_bytes;
use serde_json::{Value, json};
use url::Url;

use super::{
    RestCaller, RestClient, RestError, Server, StorageCredential, check_namespace, check_prefix,
    namespace_path, path_segment, quoted, relation, types,
};
use crate::http::transport::Request;

const PLAN: &str = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan";
const PLAN_STATUS: &str = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
const CANCEL: &str = "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
const TASKS: &str = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks";

/// Whether the catalog of `server` plans scans at all.
pub(super) fn plans_scans(server: &Server) -> bool {
    server.config.supports(PLAN)
}

/// One planning request.
struct PlanCall<'a> {
    endpoint: &'static str,
    /// The path below the table.
    tail: &'a [&'a str],
    body: Option<&'a [u8]>,
    /// Sent with `X-Iceberg-Access-Delegation` (the plan and its status: their answers may carry credentials).
    delegation: bool,
}

impl PlanCall<'_> {
    /// The request without its token.
    fn request(&self, url: Url) -> Request {
        let mut request = Request::get(url);
        request.post = self.body.is_some();
        request.delete = self.endpoint == CANCEL;
        request.json = self.body.map(<[u8]>::to_vec);
        request
    }
}

impl RestClient {
    /// `POST .../plan` with `body`, a `PlanTableScanRequest`.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`/`KRISHIV_CATALOG_LIMIT_EXCEEDED` for a failed call; `KRISHIV_UNSUPPORTED_FEATURE`
    /// when the catalog does not offer the endpoint.
    pub(crate) fn plan_scan_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        body: &[u8],
    ) -> Result<Vec<u8>, KrishivError> {
        let call = PlanCall {
            endpoint: PLAN,
            tail: &["plan"],
            body: Some(body),
            delegation: true,
        };
        self.planning(caller, namespace, table, &call)
            .and_then(|r| r.map_err(self.fail(&relation(namespace, Some(table)))))
    }

    /// `GET .../plan/{plan_id}`; `None` when the catalog does not know the plan (any more).
    ///
    /// # Errors
    /// As [`plan_scan_as`](Self::plan_scan_as).
    pub(crate) fn plan_status_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        plan_id: &str,
    ) -> Result<Option<Vec<u8>>, KrishivError> {
        let call = PlanCall {
            endpoint: PLAN_STATUS,
            tail: &["plan", &path_segment(plan_id)],
            body: None,
            delegation: true,
        };
        match self.planning(caller, namespace, table, &call)? {
            Ok(body) => Ok(Some(body)),
            Err(RestError::Status {
                status: 404,
                kind: Some(kind),
                ..
            }) if kind == "NoSuchPlanIdException" => Ok(None),
            Err(e) => Err(self.fail(&relation(namespace, Some(table)))(e)),
        }
    }

    /// `POST .../tasks` with `body`, a `FetchScanTasksRequest`.
    ///
    /// # Errors
    /// As [`plan_scan_as`](Self::plan_scan_as).
    pub(crate) fn scan_tasks_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        body: &[u8],
    ) -> Result<Vec<u8>, KrishivError> {
        let call = PlanCall {
            endpoint: TASKS,
            tail: &["tasks"],
            body: Some(body),
            delegation: false,
        };
        self.planning(caller, namespace, table, &call)
            .and_then(|r| r.map_err(self.fail(&relation(namespace, Some(table)))))
    }

    /// `DELETE .../plan/{plan_id}`; nothing is sent to a catalog that does not offer it.
    ///
    /// # Errors
    /// As [`plan_scan_as`](Self::plan_scan_as), without the last.
    pub(crate) fn cancel_plan_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        plan_id: &str,
    ) -> Result<(), KrishivError> {
        let server = self.server(caller, self.deadline())?;
        if !server.config.supports(CANCEL) {
            return Ok(());
        }
        let call = PlanCall {
            endpoint: CANCEL,
            tail: &["plan", &path_segment(plan_id)],
            body: None,
            delegation: false,
        };
        self.planning(caller, namespace, table, &call)?
            .map(|_| ())
            .map_err(self.fail(&relation(namespace, Some(table))))
    }

    /// The `storage-credentials` list of a plan, each prefix checked like one of `loadTable`.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` for an entry that is not a storage credential; `KRISHIV_CATALOG_LOCATION_REFUSED`
    /// for a prefix the policy refuses.
    pub(crate) fn plan_credentials(
        &self,
        namespace: &[String],
        table: &str,
        list: Vec<Value>,
    ) -> Result<Vec<StorageCredential>, KrishivError> {
        let what = relation(namespace, Some(table));
        let found =
            types::credentials(json!({ "storage-credentials": list })).map_err(self.fail(&what))?;
        for c in &found {
            check_prefix(self.name(), &what, &c.prefix, &*self.policy)?;
        }
        Ok(found)
    }

    /// Sends `call` (module docs, "Resends"). The outer error is one before the request; the inner one is its answer.
    fn planning(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        call: &PlanCall<'_>,
    ) -> Result<Result<Vec<u8>, RestError>, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        if !server.config.supports(call.endpoint) {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a scan planned by the Iceberg REST catalog {}, which does not offer {}",
                    quoted(self.name()),
                    call.endpoint
                ),
            }
            .into());
        }
        let key = (call.body.is_some() && server.config.idempotency_keys)
            .then(|| uuid::Uuid::now_v7().to_string());
        let send = || self.send_planning(caller, namespace, table, call, &server, &key, deadline);
        let first = send();
        let again = key.is_some()
            && match &first {
                Err(RestError::Transport(_)) => true,
                Err(RestError::Status { status, .. }) => *status >= 500,
                _ => false,
            };
        Ok(if again { send() } else { first })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one request of one table; the parts have no other use together"
    )]
    fn send_planning(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        call: &PlanCall<'_>,
        server: &Server,
        key: &Option<String>,
        deadline: Instant,
    ) -> Result<Vec<u8>, RestError> {
        check_namespace(namespace, Some(table))?;
        let ns = namespace_path(namespace, &server.separator);
        let name = path_segment(table);
        let mut path = vec!["namespaces", &ns, "tables", &name];
        path.extend(call.tail);
        let url = self.url(server, &path)?;
        let act_as = self.act_as(caller)?;
        let mut retried = false;
        loop {
            let bearer = self.tokens.token(caller, &self.http, deadline)?;
            let mut request = call.request(url.clone());
            if call.delegation {
                request.headers.extend(self.delegation_headers());
            }
            request.headers.extend(act_as.clone());
            request
                .headers
                .extend(key.clone().map(|k| ("Idempotency-Key", k)));
            request.bearer.clone_from(&bearer);
            let mut response = self.http.call(request, deadline)?;
            if matches!(response.status, 200 | 204) {
                return Ok(std::mem::take(&mut response.body));
            }
            let (kind, message) = types::error_model(&response.body);
            wipe_bytes(&mut response.body);
            if response.status == 401
                && !retried
                && self.tokens.refreshable()
                && bearer.as_ref().is_none_or(|b| self.tokens.worth_retry(b))
            {
                if let Some(refused) = &bearer {
                    self.tokens.invalidate(refused);
                }
                retried = true;
                continue;
            }
            return Err(RestError::Status {
                status: response.status,
                kind,
                message,
            });
        }
    }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
