// SPDX-License-Identifier: Apache-2.0
//! The calls of the dynamic Iceberg sink: a creation that says whether the request may have
//! arrived (the DDL calls of `client_ddl.rs` report a lost answer as a plain failure), and
//! whether a name is a view.

use krishiv_common::error::KrishivError;
use serde_json::{Value, json};

use super::{
    CommitFailure, CommitReply, RestCaller, RestClient, RestError, check_namespace, namespace_path,
    path_segment, relation,
};
use crate::iceberg_rest::transport::Request;

/// The endpoint `loadView` is advertised as.
const LOAD_VIEW: &str = "GET /v1/{prefix}/namespaces/{namespace}/views/{view}";

/// The error models that say there is no such view.
const NO_SUCH_VIEW: &[&str] = &["NoSuchViewException", "NoSuchNamespaceException"];

impl RestClient {
    /// `POST /v1/{prefix}/namespaces/{ns}/tables` with `body`, the request for `table`, under the
    /// rules of [`commit_table_as`](Self::commit_table_as): one deadline, no retry except once
    /// after a 401, and a 200 that does not validate is a failure after sending.
    ///
    /// # Errors
    /// As [`commit_table_as`](Self::commit_table_as).
    pub(crate) fn post_new_table_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        body: &Value,
    ) -> Result<CommitReply, CommitFailure> {
        let body = body.to_string();
        self.post_table(caller, namespace, table, body.as_bytes(), |ns, _| {
            vec!["namespaces".to_owned(), ns, "tables".to_owned()]
        })
    }

    /// `POST /v1/{prefix}/namespaces` for `namespace`, without properties. No retry except once
    /// after a 401.
    ///
    /// # Errors
    /// No whole answer; [`CommitFailure::sent`] says whether the request may have arrived.
    pub(crate) fn post_new_namespace_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
    ) -> Result<CommitReply, CommitFailure> {
        let unsent = |reason: String| CommitFailure {
            sent: false,
            reason,
        };
        let deadline = self.deadline();
        let server = self
            .server(caller, deadline)
            .map_err(|e| unsent(format!("the catalog configuration: {e}")))?;
        let url = check_namespace(namespace, None)
            .and_then(|()| self.url(&server, &["namespaces"]))
            .map_err(|e| unsent(e.detail()))?;
        let act_as = self
            .act_as(caller)
            .map_err(|e| unsent(format!("no end user: {}", e.detail())))?;
        let body = json!({"namespace": namespace, "properties": {}}).to_string();
        let mut retried = false;
        loop {
            let bearer = self
                .tokens
                .token(caller, &self.http, deadline)
                .map_err(|e| unsent(format!("no token: {}", RestError::from(e).detail())))?;
            let mut request = Request::get(url.clone());
            request.post = true;
            request.json = Some(body.clone().into_bytes());
            request.headers.extend(act_as.clone());
            request.bearer.clone_from(&bearer);
            let response =
                self.http
                    .call_tracked(request, deadline)
                    .map_err(|f| CommitFailure {
                        sent: f.sent,
                        reason: RestError::from(f.error).detail(),
                    })?;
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
            return Ok(CommitReply {
                status: response.status,
                retry_after: response.retry_after,
                body: response.body,
            });
        }
    }

    /// Whether `namespace.name` is a view. A catalog that does not advertise `loadView` is not
    /// asked, and has none.
    ///
    /// # Errors
    /// As [`load_table_as`](Self::load_table_as) for a failed call.
    pub(crate) fn is_view_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        name: &str,
    ) -> Result<bool, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        if !server.config.supports(LOAD_VIEW) {
            return Ok(false);
        }
        let run = || -> Result<bool, RestError> {
            check_namespace(namespace, Some(name))?;
            let ns = namespace_path(namespace, &server.separator);
            let url = self.url(&server, &["namespaces", &ns, "views", &path_segment(name)])?;
            let view = self.get_with(
                &self.tokens,
                caller,
                &mut None,
                &url,
                &[],
                deadline,
                NO_SUCH_VIEW,
            )?;
            Ok(view.is_some())
        };
        run().map_err(self.fail(&relation(namespace, Some(name))))
    }
}
