// SPDX-License-Identifier: Apache-2.0
//! The namespace and table DDL calls of the Iceberg REST protocol: `createNamespace`,
//! `updateProperties`, `dropNamespace`, `createTable` (also staged) and `dropTable`.

use krishiv_common::error::KrishivError;
use krishiv_common::secret::wipe_bytes;
use serde_json::json;
use url::Url;

use super::{
    RestCaller, RestClient, RestError, Server, check_namespace, namespace_path, path_segment,
    relation,
};
use crate::iceberg_rest::transport::Request;
use crate::iceberg_rest::types::{self, LoadedTable};

/// What the catalog answered to a DDL call it did not fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ddl {
    /// The catalog applied it.
    Done,
    /// The namespace or table named is not there.
    Missing,
    /// What was to be created is there already.
    Exists,
    /// The namespace to drop still holds something.
    NotEmpty,
}

/// What the catalog answered to a staged `createTable`.
#[derive(Debug)]
pub(crate) enum Staged {
    /// The metadata the table would have; nothing is in the catalog yet.
    Table(Box<LoadedTable>),
    /// The namespace is not there.
    Missing,
    /// The table is there already.
    Exists,
}

impl RestClient {
    /// `POST /v1/{prefix}/namespaces`.
    pub(crate) fn create_namespace_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        properties: &std::collections::BTreeMap<String, String>,
    ) -> Result<Ddl, KrishivError> {
        let body = json!({"namespace": namespace, "properties": properties});
        self.ddl(
            caller,
            namespace,
            None,
            Some(body.to_string().as_bytes()),
            |c, server| c.url(server, &["namespaces"]),
        )
    }

    /// `POST /v1/{prefix}/namespaces/{ns}/properties`.
    pub(crate) fn update_namespace_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        updates: &std::collections::BTreeMap<String, String>,
        removals: &[String],
    ) -> Result<Ddl, KrishivError> {
        let body = json!({"updates": updates, "removals": removals});
        self.ddl(
            caller,
            namespace,
            None,
            Some(body.to_string().as_bytes()),
            |c, server| {
                let ns = namespace_path(namespace, &server.separator);
                c.url(server, &["namespaces", &ns, "properties"])
            },
        )
    }

    /// `DELETE /v1/{prefix}/namespaces/{ns}`: the catalog drops only an empty namespace.
    pub(crate) fn drop_namespace_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
    ) -> Result<Ddl, KrishivError> {
        self.ddl(caller, namespace, None, None, |c, server| {
            let ns = namespace_path(namespace, &server.separator);
            c.url(server, &["namespaces", &ns])
        })
    }

    /// `POST /v1/{prefix}/namespaces/{ns}/tables` with `body`, the request for `table`.
    pub(crate) fn create_table_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        body: &serde_json::Value,
    ) -> Result<Ddl, KrishivError> {
        self.ddl(
            caller,
            namespace,
            Some(table),
            Some(body.to_string().as_bytes()),
            |c, server| {
                let ns = namespace_path(namespace, &server.separator);
                c.url(server, &["namespaces", &ns, "tables"])
            },
        )
    }

    /// `createTable` with `"stage-create": true` in `body`: the catalog answers the table it would
    /// make (and its credentials), and the first commit creates it. The same delegation header,
    /// location rules and refusals as `loadTable`.
    pub(crate) fn stage_create_table_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        body: &serde_json::Value,
    ) -> Result<Staged, KrishivError> {
        let max_depth = self.config.limits.max_depth;
        let staged = self.send(
            caller,
            namespace,
            Some(table),
            Some(body.to_string().as_bytes()),
            &self.delegation_headers(),
            |c, server| {
                let ns = namespace_path(namespace, &server.separator);
                c.url(server, &["namespaces", &ns, "tables"])
            },
            |status, body| {
                if status == 200 {
                    let loaded =
                        types::parse_limited(body, max_depth).and_then(LoadedTable::from_json)?;
                    return Ok(Staged::Table(Box::new(loaded)));
                }
                match answer(status, body)? {
                    Ddl::Missing => Ok(Staged::Missing),
                    Ddl::Exists => Ok(Staged::Exists),
                    Ddl::Done | Ddl::NotEmpty => Err(RestError::Status {
                        status,
                        kind: None,
                        message: None,
                    }),
                }
            },
        )?;
        if let Staged::Table(loaded) = &staged {
            // A staged table is written, and a table whose scans the catalog plans is not.
            self.check_answer(&relation(namespace, Some(table)), false, loaded)?;
        }
        Ok(staged)
    }

    /// `DELETE /v1/{prefix}/namespaces/{ns}/tables/{table}`, with `purgeRequested` when `purge`.
    pub(crate) fn drop_table_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
        purge: bool,
    ) -> Result<Ddl, KrishivError> {
        self.ddl(caller, namespace, Some(table), None, |c, server| {
            let ns = namespace_path(namespace, &server.separator);
            let name = path_segment(table);
            let mut url = c.url(server, &["namespaces", &ns, "tables", &name])?;
            if purge {
                url.query_pairs_mut().append_pair("purgeRequested", "true");
            }
            Ok(url)
        })
    }

    /// One DDL request: a `POST` of `body`, or a `DELETE` when there is none. As a commit, it is
    /// **never retried** except once after a 401 when the token can be renewed.
    fn ddl(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: Option<&str>,
        body: Option<&[u8]>,
        url: impl FnOnce(&Self, &Server) -> Result<Url, RestError>,
    ) -> Result<Ddl, KrishivError> {
        self.send(caller, namespace, table, body, &[], url, answer)
    }

    /// [`ddl`](Self::ddl) with more headers, read by `read`.
    #[expect(
        clippy::too_many_arguments,
        reason = "one request; each argument is one part of it"
    )]
    fn send<T>(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: Option<&str>,
        body: Option<&[u8]>,
        more_headers: &[(&'static str, String)],
        url: impl FnOnce(&Self, &Server) -> Result<Url, RestError>,
        read: impl Fn(u16, &[u8]) -> Result<T, RestError>,
    ) -> Result<T, KrishivError> {
        let deadline = self.deadline();
        let server = self.server(caller, deadline)?;
        let what = relation(namespace, table);
        let run = || -> Result<T, RestError> {
            check_namespace(namespace, table)?;
            let url = url(self, &server)?;
            let headers = self.act_as(caller)?;
            let mut retried = false;
            loop {
                let bearer = self.tokens.token(caller, &self.http, deadline)?;
                let mut request = Request::get(url.clone());
                request.post = body.is_some();
                request.delete = body.is_none();
                request.json = body.map(<[u8]>::to_vec);
                request.headers.extend(headers.clone());
                request.headers.extend(more_headers.iter().cloned());
                request.bearer.clone_from(&bearer);
                let mut response = self.http.call(request, deadline)?;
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
                let result = read(response.status, &response.body);
                wipe_bytes(&mut response.body);
                return result;
            }
        };
        run().map_err(self.fail(&what))
    }
}

/// The outcome an answer names. A 404 or 409 whose `ErrorModel.type` is not one of these (a proxy,
/// a wrong prefix) is an error.
fn answer(status: u16, body: &[u8]) -> Result<Ddl, RestError> {
    if matches!(status, 200 | 204) {
        return Ok(Ddl::Done);
    }
    let (kind, message) = types::error_model(body);
    match (status, kind.as_deref()) {
        (404, Some("NoSuchNamespaceException" | "NoSuchTableException")) => Ok(Ddl::Missing),
        // `NamespaceNotEmptyException` is a 409 in the specification; some catalogs send 400.
        (400 | 409, Some("NamespaceNotEmptyException")) => Ok(Ddl::NotEmpty),
        (409, Some("AlreadyExistsException")) => Ok(Ddl::Exists),
        _ => Err(RestError::Status {
            status,
            kind,
            message,
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::{Ddl, answer};
    use crate::iceberg_rest::test_server::{Reply, Server, serve};
    use crate::iceberg_rest::{RestCaller, RestClient, RestConfig};
    use crate::location::RemoteLocationPolicy;

    const CONFIG: &str = r#"{"defaults": {}, "overrides": {}}"#;

    fn client(server: &Server) -> RestClient {
        let mut c = RestConfig::new(&server.base).unwrap();
        c.allow_http = true;
        RestClient::new("rest", c, Arc::new(RemoteLocationPolicy::default())).unwrap()
    }

    fn sent(server: &Server) -> Vec<(String, String)> {
        server
            .seen()
            .into_iter()
            .filter(|s| !s.target.starts_with("/v1/config"))
            .map(|s| (s.method, s.target))
            .collect()
    }

    #[test]
    fn each_call_is_one_request_on_its_path() {
        let server = serve(|r| {
            if r.target.starts_with("/v1/config") {
                Reply::Json(200, CONFIG.into())
            } else {
                Reply::Json(200, "{}".into())
            }
        });
        let c = client(&server);
        let who = RestCaller::server();
        let ns = ["db".to_owned()];
        let done = Some(Ddl::Done);
        assert_eq!(
            c.create_namespace_as(&who, &ns, &BTreeMap::new()).ok(),
            done
        );
        assert_eq!(
            c.update_namespace_as(&who, &ns, &BTreeMap::new(), &[]).ok(),
            done
        );
        assert_eq!(c.drop_namespace_as(&who, &ns).ok(), done);
        let body = serde_json::json!({});
        assert_eq!(c.create_table_as(&who, &ns, "t", &body).ok(), done);
        assert_eq!(c.drop_table_as(&who, &ns, "t", false).ok(), done);
        assert_eq!(c.drop_table_as(&who, &ns, "t", true).ok(), done);
        let sent = sent(&server);
        let sent: Vec<_> = sent.iter().map(|(m, t)| (m.as_str(), t.as_str())).collect();
        assert_eq!(
            sent,
            [
                ("POST", "/v1/namespaces"),
                ("POST", "/v1/namespaces/db/properties"),
                ("DELETE", "/v1/namespaces/db"),
                ("POST", "/v1/namespaces/db/tables"),
                ("DELETE", "/v1/namespaces/db/tables/t"),
                ("DELETE", "/v1/namespaces/db/tables/t?purgeRequested=true"),
            ]
        );
    }

    /// A change that may have reached the catalog is never sent again.
    #[test]
    fn a_5xx_is_not_resent() {
        let server = serve(|r| {
            if r.target.starts_with("/v1/config") {
                Reply::Json(200, CONFIG.into())
            } else {
                Reply::Json(503, "{}".into())
            }
        });
        let c = client(&server);
        let answer = c.drop_table_as(&RestCaller::server(), &["db".to_owned()], "t", false);
        assert!(answer.is_err());
        assert_eq!(sent(&server).len(), 1);
    }

    fn error(kind: &str) -> Vec<u8> {
        format!(r#"{{"error":{{"type":"{kind}","message":"m","code":1}}}}"#).into_bytes()
    }

    #[test]
    fn answers_map_to_outcomes_and_unknown_ones_fail() {
        let ok = |status, kind| answer(status, &error(kind)).ok();
        assert_eq!(answer(204, b"").ok(), Some(Ddl::Done));
        assert_eq!(ok(404, "NoSuchTableException"), Some(Ddl::Missing));
        assert_eq!(ok(409, "AlreadyExistsException"), Some(Ddl::Exists));
        assert_eq!(ok(409, "NamespaceNotEmptyException"), Some(Ddl::NotEmpty));
        assert_eq!(ok(404, "NotFoundException"), None);
        assert_eq!(answer(404, b"<html>").ok(), None);
        assert_eq!(answer(500, b"").ok(), None);
    }
}
