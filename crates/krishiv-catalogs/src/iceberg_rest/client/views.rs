// SPDX-License-Identifier: Apache-2.0
//! The view calls of [`RestClient`]: the listing, `loadView`, `dropView`, `createView`, `replaceView` and
//! `renameView` (P4 ice-views).
//!
//! - **Support.** A server says which view endpoints it has in `endpoints`. One that sends no list has none, unless
//!   its configuration says `view-endpoints-supported=true` (Java's `RESTSessionCatalog`). Without the listing or
//!   the load endpoint the catalog has no views (`None`); a drop or a write is refused.
//! - **`config`.** The `config` of a `loadView` answer may hold a token: it is dropped unread.
//! - **Locations.** `metadata-location` and the metadata's `location` pass [`check_location`], as a table's do.
//! - **Drops** are sent once: only a 401 whose token can be renewed is tried again, because after a timeout or a
//!   5xx the server may have dropped the view already.
//! - **Writes** are sent once in the same way. A 409 is [`ViewWrite::Conflict`]. A 5xx other than 501, a request
//!   that got no answer and a 200 whose body cannot be read are [`ViewWrite::Unknown`]: the caller loads the view
//!   to find out. Every other refusal is an error and wrote nothing.

use std::time::Instant;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::wipe_bytes;

use super::{RestClient, Server, check_namespace, relation};
use crate::iceberg_rest::delegated::RestCaller;
use crate::iceberg_rest::encode::{namespace_path, path_segment};
use crate::iceberg_rest::error::{RestError, quoted};
use crate::iceberg_rest::transport::Request;
use crate::iceberg_rest::types::{self, CatalogConfig, LoadedView, TableIdent};
use crate::location::check_location;

const LIST_VIEWS: &str = "GET /v1/{prefix}/namespaces/{namespace}/views";
const LOAD_VIEW: &str = "GET /v1/{prefix}/namespaces/{namespace}/views/{view}";
const DROP_VIEW: &str = "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}";

const CREATE_VIEW: &str = "POST /v1/{prefix}/namespaces/{namespace}/views";
const REPLACE_VIEW: &str = "POST /v1/{prefix}/namespaces/{namespace}/views/{view}";
const RENAME_VIEW: &str = "POST /v1/{prefix}/views/rename";

/// The property that says a server without an `endpoints` list has the view endpoints.
const VIEWS_SUPPORTED: &str = "view-endpoints-supported";

/// The 404 kinds that mean "no such view".
const NO_SUCH_VIEW: &[&str] = &["NoSuchViewException", "NoSuchNamespaceException"];

/// Whether the server has the view endpoint `endpoint`.
fn supports(config: &CatalogConfig, endpoint: &str) -> bool {
    match &config.endpoints {
        Some(_) => config.supports(endpoint),
        None => config
            .get(VIEWS_SUPPORTED)
            .is_some_and(|v| v.eq_ignore_ascii_case("true")),
    }
}

/// The outcome of a view write the server did not refuse for good.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViewWrite {
    /// The server made the change.
    Done,
    /// A 409: the name is taken, or a requirement of the request no longer holds.
    Conflict,
    /// The view, or the namespace it was to be made in or moved to, does not exist.
    Missing,
    /// The server may have made the change; the reason says why that is not known.
    Unknown(String),
}

impl RestClient {
    /// Creates a view in `namespace`, for `caller`, with a `CreateViewRequest` body.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` when the server has no such endpoint; the server's refusal; a request that
    /// was never sent.
    pub fn create_view_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        view: &str,
        body: &serde_json::Value,
    ) -> Result<ViewWrite, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        self.writable(&server, CREATE_VIEW, "creating")?;
        let what = relation(namespace, Some(view));
        if let Some(location) = body["location"].as_str() {
            check_location(&self.name, &what, location, &*self.policy)?;
        }
        let run = || {
            check_namespace(namespace, Some(view))?;
            let ns = namespace_path(namespace, &server.separator);
            let url = self.url(&server, &["namespaces", &ns, "views"])?;
            // A 404 for the namespace: there is nowhere to make the view.
            self.post_view(
                caller,
                &url,
                body,
                &NO_SUCH_VIEW[1..],
                Some(&what),
                deadline,
            )
        };
        run().map_err(self.fail(&what))
    }

    /// Commits a change of a view, for `caller`, with a `CommitViewRequest` body (requirements and updates).
    ///
    /// # Errors
    /// As [`create_view_as`](Self::create_view_as).
    pub fn commit_view_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        view: &str,
        body: &serde_json::Value,
    ) -> Result<ViewWrite, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        self.writable(&server, REPLACE_VIEW, "changing")?;
        let what = relation(namespace, Some(view));
        let run = || {
            let url = self.view_url(&server, namespace, view)?;
            self.post_view(caller, &url, body, NO_SUCH_VIEW, Some(&what), deadline)
        };
        run().map_err(self.fail(&what))
    }

    /// Renames a view, for `caller`.
    ///
    /// # Errors
    /// As [`create_view_as`](Self::create_view_as).
    pub fn rename_view_as(
        &self,
        caller: &RestCaller,
        from: (&[String], &str),
        to: (&[String], &str),
    ) -> Result<ViewWrite, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        self.writable(&server, RENAME_VIEW, "renaming")?;
        let body = serde_json::json!({
            "source": { "namespace": from.0, "name": from.1 },
            "destination": { "namespace": to.0, "name": to.1 },
        });
        let run = || {
            check_namespace(from.0, Some(from.1))?;
            check_namespace(to.0, Some(to.1))?;
            let url = self.url(&server, &["views", "rename"])?;
            self.post_view(caller, &url, &body, NO_SUCH_VIEW, None, deadline)
        };
        run().map_err(self.fail(&relation(from.0, Some(from.1))))
    }

    fn writable(&self, server: &Server, endpoint: &str, doing: &str) -> Result<(), KrishivError> {
        if supports(&server.config, endpoint) {
            return Ok(());
        }
        Err(KrishivUnsupportedFeature {
            feature: format!(
                "{doing} a view of the Iceberg REST catalog {}",
                quoted(&self.name)
            ),
        }
        .into())
    }

    /// One view `POST`. A 404 of a kind in `missing` is a missing view. `loads` names the view whose
    /// `LoadViewResult` a 200 carries.
    fn post_view(
        &self,
        caller: &RestCaller,
        url: &url::Url,
        body: &serde_json::Value,
        missing: &[&str],
        loads: Option<&str>,
        deadline: Instant,
    ) -> Result<ViewWrite, RestError> {
        let body = body.to_string().into_bytes();
        let limit = self.config.limits.max_response_bytes;
        if u64::try_from(body.len()).is_ok_and(|n| n > u64::try_from(limit).unwrap_or(u64::MAX)) {
            // The server's answer repeats the document, and it could not be read back.
            return Err(RestError::Transport(format!(
                "the request of {} bytes is over the limit of {limit} bytes and was not sent",
                body.len()
            )));
        }
        let mut retried = false;
        loop {
            let mut request = Request::get(url.clone());
            request.post = true;
            request.json = Some(body.clone());
            request.headers.extend(self.caller_headers(caller)?);
            let bearer = self.tokens.token(caller, &self.http, deadline)?;
            request.bearer.clone_from(&bearer);
            let mut response = match self.http.call_tracked(request, deadline) {
                Ok(response) => response,
                Err(f) if f.sent => {
                    return Ok(ViewWrite::Unknown(RestError::from(f.error).detail()));
                }
                Err(f) => return Err(f.error.into()),
            };
            let status = response.status;
            if status == 200 {
                let read = loads.map_or(Ok(()), |what| self.check_written(what, &response.body));
                wipe_bytes(&mut response.body);
                return Ok(match read {
                    Ok(()) => ViewWrite::Done,
                    Err(reason) => ViewWrite::Unknown(reason),
                });
            }
            let (kind, message) = types::error_model(&response.body);
            wipe_bytes(&mut response.body);
            let refused = RestError::Status {
                status,
                kind,
                message,
            };
            match (status, &refused) {
                (204, _) => return Ok(ViewWrite::Done),
                (401, _)
                    if !retried
                        && self.tokens.refreshable()
                        && bearer.as_ref().is_none_or(|b| self.tokens.worth_retry(b)) =>
                {
                    if let Some(refused) = &bearer {
                        self.tokens.invalidate(refused);
                    }
                    retried = true;
                }
                (404, RestError::Status { kind: Some(k), .. }) if missing.contains(&k.as_str()) => {
                    return Ok(ViewWrite::Missing);
                }
                (409, _) => return Ok(ViewWrite::Conflict),
                (501, _) => return Err(refused),
                (500.., _) => return Ok(ViewWrite::Unknown(refused.detail())),
                _ => return Err(refused),
            }
        }
    }

    /// Checks the `LoadViewResult` a write answered with, as a load checks its own.
    fn check_written(&self, what: &str, body: &[u8]) -> Result<(), String> {
        let loaded = types::parse_limited(body, self.config.limits.max_depth)
            .and_then(LoadedView::from_json)
            .map_err(|e| e.detail())?;
        for location in loaded.metadata_location.iter().chain([&loaded.location]) {
            check_location(&self.name, what, location, &*self.policy).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// The views of `namespace`, for `caller`. `Ok(None)` when the namespace does not exist; no views when the
    /// server has no view listing.
    ///
    /// # Errors
    /// As [`list_tables_as`](Self::list_tables_as).
    pub fn list_views_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
    ) -> Result<Option<Vec<TableIdent>>, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        if !supports(&server.config, LIST_VIEWS) {
            return Ok(Some(Vec::new()));
        }
        let what = relation(namespace, None);
        let run = || -> Result<Option<Vec<TableIdent>>, RestError> {
            check_namespace(namespace, None)?;
            let ns = namespace_path(namespace, &server.separator);
            let url = self.url(&server, &["namespaces", &ns, "views"])?;
            self.pages(caller, &url, types::tables_page, deadline)
        };
        run().map_err(self.fail(&what))
    }

    /// Loads the view `namespace.view` for `caller`. `Ok(None)` when it does not exist or the server has no views.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`/`KRISHIV_CATALOG_LIMIT_EXCEEDED` for a failed call;
    /// `KRISHIV_CATALOG_LOCATION_REFUSED` for a location the policy refuses;
    /// `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE` when a delegated catalog has no usable token for `caller`.
    pub fn load_view_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        view: &str,
    ) -> Result<Option<LoadedView>, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        if !supports(&server.config, LOAD_VIEW) {
            return Ok(None);
        }
        let what = relation(namespace, Some(view));
        let run = || -> Result<Option<LoadedView>, RestError> {
            let url = self.view_url(&server, namespace, view)?;
            self.get(caller, &url, &[], deadline, NO_SUCH_VIEW)?
                .map(LoadedView::from_json)
                .transpose()
        };
        let Some(loaded) = run().map_err(self.fail(&what))? else {
            return Ok(None);
        };
        for location in loaded
            .metadata_location
            .iter()
            .chain(std::iter::once(&loaded.location))
        {
            check_location(&self.name, &what, location, &*self.policy)?;
        }
        Ok(Some(loaded))
    }

    /// Drops the view `namespace.view` for `caller`; `false` when it does not exist.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` when the server has no view drop; else as [`load_view_as`](Self::load_view_as).
    /// After a failure the view may be gone all the same (module docs).
    pub fn drop_view_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        view: &str,
    ) -> Result<bool, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        if !supports(&server.config, DROP_VIEW) {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "dropping a view of the Iceberg REST catalog {}",
                    quoted(&self.name)
                ),
            }
            .into());
        }
        let run = || self.delete_view(caller, &server, namespace, view, deadline);
        run().map_err(self.fail(&relation(namespace, Some(view))))
    }

    fn view_url(
        &self,
        server: &Server,
        namespace: &[String],
        view: &str,
    ) -> Result<url::Url, RestError> {
        check_namespace(namespace, Some(view))?;
        let ns = namespace_path(namespace, &server.separator);
        self.url(server, &["namespaces", &ns, "views", &path_segment(view)])
    }

    /// One `DELETE` of a view: `true` when dropped, `false` for a 404 that names a missing view or namespace.
    fn delete_view(
        &self,
        caller: &RestCaller,
        server: &Server,
        namespace: &[String],
        view: &str,
        deadline: Instant,
    ) -> Result<bool, RestError> {
        let url = self.view_url(server, namespace, view)?;
        let mut retried = false;
        loop {
            let mut request = Request::get(url.clone());
            request.delete = true;
            request.headers.extend(self.caller_headers(caller)?);
            let bearer = self.tokens.token(caller, &self.http, deadline)?;
            request.bearer.clone_from(&bearer);
            let mut response = self.http.call(request, deadline)?;
            let status = response.status;
            let (kind, message) = types::error_model(&response.body);
            wipe_bytes(&mut response.body);
            match status {
                200 | 204 => return Ok(true),
                401 if !retried
                    && self.tokens.refreshable()
                    && bearer.as_ref().is_none_or(|b| self.tokens.worth_retry(b)) =>
                {
                    if let Some(refused) = &bearer {
                        self.tokens.invalidate(refused);
                    }
                    retried = true;
                }
                404 if kind.as_deref().is_some_and(|k| NO_SUCH_VIEW.contains(&k)) => {
                    return Ok(false);
                }
                status => {
                    return Err(RestError::Status {
                        status,
                        kind,
                        message,
                    });
                }
            }
        }
    }
}
