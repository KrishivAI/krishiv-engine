// SPDX-License-Identifier: Apache-2.0
//! The scan planning calls of [`RestClient`] (REST spec 1.12; design `0.4-ice-rest-plan.md` §4): `planTableScan`,
//! `fetchPlanningResult`, `fetchScanTasks`, `cancelPlanning` and a plan's storage credentials. The order of the calls
//! and the reading of the answers are the connector's (`rest_plan.rs` there); this file sends them for the caller.
//!
//! - **Endpoints.** Planning is optional in the protocol: a table that asks for it needs `POST .../plan` in the
//!   catalog's `endpoints` (as in Java), checked at `loadTable`; the others are checked when they are needed. A plan
//!   is not cancelled at a catalog that does not offer it.
//! - **Token.** A `token` in the table's `loadTable` config is the bearer of these requests too; refused (401 or 419),
//!   the caller's own takes its place.
//! - **Resends.** A request is sent once, and once more after a 401 when the token can be renewed. Only when the
//!   catalog advertises `idempotency-key-lifetime` do the two `POST`s carry an `Idempotency-Key` (a UUIDv7 made for
//!   the operation, the same on every send of it within that lifetime), and then a lost answer or a 5xx is asked for
//!   once more, within the lifetime and the one deadline of the call. After such an answer no other key is made.
//! - **Answers** are the raw bytes under the client's caps of bytes and depth: the connector parses them. They may hold credentials.

use std::time::{Duration, Instant};

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::{SecretString, wipe_bytes};
use serde_json::{Value, json};
use url::Url;

use super::{
    RestCaller, RestClient, RestError, Server, StorageCredential, check_namespace, check_prefix,
    namespace_path, path_segment, quoted, relation, types,
};
use crate::http::body::json_depth_within;
use crate::http::transport::Request;
use crate::iceberg_rest::RestLimit;
use crate::location::check_location;

const PLAN: &str = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan";
const PLAN_STATUS: &str = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
const CANCEL: &str = "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
const TASKS: &str = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks";

/// Whether the catalog of `server` plans scans at all.
pub(super) fn plans_scans(server: &Server) -> bool {
    server.config.supports(PLAN)
}

/// `idempotency-key-lifetime` of a `/v1/config` answer; `None` when it has none, or one that is no duration (the key
/// is then not sent, and nothing is sent twice).
pub(super) fn key_lifetime(config: &Value) -> Option<Duration> {
    iso_duration(config.get("idempotency-key-lifetime")?.as_str()?)
}

/// An ISO-8601 duration of days, hours, minutes and seconds (`P1DT2H`, `PT30M`), a fraction of a second dropped. Years,
/// months and weeks are not read, as by Java's `Duration.parse`.
fn iso_duration(text: &str) -> Option<Duration> {
    let text = text.trim().to_ascii_uppercase();
    let (days, time) = match text.strip_prefix('P')?.split_once('T') {
        Some((days, time)) if !time.is_empty() => (days, time),
        Some(_) => return None,
        None => (text.strip_prefix('P')?, ""),
    };
    let (mut seconds, mut parts) = (0_u64, 0);
    for (mut rest, units) in [
        (days, &[('D', 86_400)][..]),
        (time, &[('H', 3_600), ('M', 60), ('S', 1)][..]),
    ] {
        for (unit, scale) in units {
            let Some((number, after)) = rest.split_once(*unit) else {
                continue;
            };
            let (whole, fraction) = number.split_once('.').unwrap_or((number, "0"));
            let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
            if !digits(whole) || !digits(fraction) || (number.contains('.') && *unit != 'S') {
                return None;
            }
            let number: u64 = whole.parse().ok()?;
            seconds = seconds.checked_add(number.checked_mul(*scale)?)?;
            parts += 1;
            rest = after;
        }
        if !rest.is_empty() {
            return None;
        }
    }
    (parts > 0).then(|| Duration::from_secs(seconds))
}

/// The `Idempotency-Key` of one operation.
struct Key {
    value: String,
    lifetime: Duration,
    /// When it was first sent.
    sent: Option<Instant>,
    /// Whether a request with it had no certain answer: the operation may have been done, so the key is kept.
    unsure: bool,
    /// Whether a request was not sent because the kept key was past its lifetime.
    ran_out: bool,
}

impl Key {
    fn new(lifetime: Duration) -> Self {
        Self {
            value: uuid::Uuid::now_v7().to_string(),
            lifetime,
            sent: None,
            unsure: false,
            ran_out: false,
        }
    }

    /// Whether a request with this key may still be sent again.
    fn lives(&self) -> bool {
        self.sent.is_none_or(|at| at.elapsed() < self.lifetime)
    }

    /// The key for a request sent now. One past its lifetime is replaced when the catalog refused the token of
    /// every earlier request, which therefore did nothing; `None` when one of them may have been done.
    fn header(&mut self) -> Option<String> {
        if !self.lives() {
            if self.unsure {
                self.ran_out = true;
                return None;
            }
            *self = Self::new(self.lifetime);
        }
        self.sent.get_or_insert_with(Instant::now);
        Some(self.value.clone())
    }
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
        table_token: &mut Option<&SecretString>,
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
        self.planning(caller, table_token, namespace, table, &call)
            .and_then(|r| r.map_err(self.fail(&relation(namespace, Some(table)))))
    }

    /// `GET .../plan/{plan_id}`; `None` when the catalog does not know the plan (any more).
    ///
    /// # Errors
    /// As [`plan_scan_as`](Self::plan_scan_as).
    pub(crate) fn plan_status_as(
        &self,
        caller: &RestCaller,
        table_token: &mut Option<&SecretString>,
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
        match self.planning(caller, table_token, namespace, table, &call)? {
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
        table_token: &mut Option<&SecretString>,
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
        self.planning(caller, table_token, namespace, table, &call)
            .and_then(|r| r.map_err(self.fail(&relation(namespace, Some(table)))))
    }

    /// `DELETE .../plan/{plan_id}`; nothing is sent to a catalog that does not offer it.
    ///
    /// # Errors
    /// As [`plan_scan_as`](Self::plan_scan_as), without the last.
    pub(crate) fn cancel_plan_as(
        &self,
        caller: &RestCaller,
        table_token: &mut Option<&SecretString>,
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
        self.planning(caller, table_token, namespace, table, &call)?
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
        list: &[Value],
    ) -> Result<Vec<StorageCredential>, KrishivError> {
        let what = relation(namespace, Some(table));
        let found =
            types::credentials(json!({ "storage-credentials": list })).map_err(self.fail(&what))?;
        for c in &found {
            check_prefix(self.name(), &what, &c.prefix, &*self.policy)?;
        }
        Ok(found)
    }

    /// Checks where the files of a plan are, as the locations of `loadTable` are checked, before anything reads them.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_LOCATION_REFUSED` for the first one the policy refuses.
    pub(crate) fn check_plan_locations<'a>(
        &self,
        namespace: &[String],
        table: &str,
        mut locations: impl Iterator<Item = &'a str>,
    ) -> Result<(), KrishivError> {
        let what = relation(namespace, Some(table));
        locations.try_for_each(|l| check_location(self.name(), &what, l, &*self.policy))
    }

    /// Sends `call` (module docs, "Resends"). The outer error is one before the request; the inner one is its answer.
    fn planning(
        &self,
        caller: &RestCaller,
        table_token: &mut Option<&SecretString>,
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
        let mut key = server
            .key_lifetime
            .filter(|_| call.body.is_some())
            .map(Key::new);
        let mut send = |key: &mut Option<Key>| {
            self.send_planning(
                caller,
                table_token,
                namespace,
                table,
                call,
                &server,
                key,
                deadline,
            )
        };
        let first = send(&mut key);
        let again = key.as_ref().is_some_and(Key::lives)
            && match &first {
                Err(RestError::Transport(_)) => true,
                Err(RestError::Status { status, .. }) => *status >= 500,
                _ => false,
            };
        if !again {
            return Ok(first);
        }
        if let Some(key) = &mut key {
            key.unsure = true;
        }
        let second = send(&mut key);
        // A key that ran out before the resend: the first answer stands.
        Ok(if key.is_some_and(|k| k.ran_out) {
            first
        } else {
            second
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one request of one table with its tokens; the parts have no other use together"
    )]
    fn send_planning(
        &self,
        caller: &RestCaller,
        table_token: &mut Option<&SecretString>,
        namespace: &[String],
        table: &str,
        call: &PlanCall<'_>,
        server: &Server,
        key: &mut Option<Key>,
        deadline: Instant,
    ) -> Result<Vec<u8>, RestError> {
        check_namespace(namespace, Some(table))?;
        let ns = namespace_path(namespace, &server.separator);
        let name = path_segment(table);
        let mut path = vec!["namespaces", &ns, "tables", &name];
        path.extend(call.tail);
        let url = self.url(server, &path)?;
        let who = self.caller_headers(caller)?;
        let mut retried = false;
        loop {
            let bearer = match *table_token {
                Some(t) => Some(t.clone()),
                None => self.tokens.token(caller, &self.http, deadline)?,
            };
            let mut request = call.request(url.clone());
            if call.delegation {
                request.headers.extend(self.delegation_headers());
            }
            request.headers.extend(who.clone());
            if let Some(key) = key {
                let Some(value) = key.header() else {
                    return Err(RestError::Transport(
                        "the idempotency key ran out before the resend".to_owned(),
                    ));
                };
                request.headers.push(("Idempotency-Key", value));
            }
            request.bearer.clone_from(&bearer);
            let mut response = self.http.call(request, deadline)?;
            if matches!(response.status, 200 | 204) {
                if !json_depth_within(&response.body, self.config.limits.max_depth) {
                    wipe_bytes(&mut response.body);
                    return Err(RestError::Limit(RestLimit::Depth));
                }
                return Ok(std::mem::take(&mut response.body));
            }
            // As in `get_with`: an expired table token is answered with either.
            if matches!(response.status, 401 | 419) && table_token.is_some() {
                *table_token = None;
                wipe_bytes(&mut response.body);
                continue;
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
