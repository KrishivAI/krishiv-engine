// SPDX-License-Identifier: Apache-2.0
//! The view calls of [`RestClient`]: the listing, `loadView` and `dropView` (P4 ice-views).
//!
//! - **Support.** A server says which view endpoints it has in `endpoints`. One that sends no list has none, unless
//!   its configuration says `view-endpoints-supported=true` (Java's `RESTSessionCatalog`). Without the listing or
//!   the load endpoint the catalog has no views (`None`); a drop is refused.
//! - **`config`.** The `config` of a `loadView` answer may hold a token: it is dropped unread.
//! - **Locations.** `metadata-location` and the metadata's `location` pass [`check_location`], as a table's do.
//! - **Drops** are sent once: only a 401 whose token can be renewed is tried again, because after a timeout or a
//!   5xx the server may have dropped the view already.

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

impl RestClient {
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
            request.headers.extend(self.act_as(caller)?);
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
