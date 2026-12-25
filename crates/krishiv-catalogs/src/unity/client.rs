// SPDX-License-Identifier: Apache-2.0
//! The four read calls of the open-source Unity Catalog REST API (v0.7.0), under `/api/2.1/unity-catalog`:
//! `catalogs`, `schemas?catalog_name=`, `tables?catalog_name=&schema_name=` (paged by `next_page_token`) and
//! `tables/{full_name}`, and `POST temporary-table-credentials` or, for a managed table, the Delta REST API's
//! table `credentials` ([`super::credentials`], UC-3).
//!
//! One deadline covers a call, a paged listing included. A response is read within `max_response_bytes`, its nesting
//! depth is pre-scanned before it is parsed, and a listing is bounded in pages and entries; a page token that repeats
//! or is over 4 KiB ends it. Names that would change the URL (empty, `.`, `..`, with a `/`, `\`, `.` or control
//! character) never reach a request. Each request asks the catalog's token source (`crate::auth`) for its bearer; a 401
//! to a renewable token (client-credentials, a delegated exchange) drops that token and is sent once more. A 404 on a table is "absent" only for the exact codes `TABLE_NOT_FOUND` and
//! `SCHEMA_NOT_FOUND`, so a wrong base URL answering 404 everywhere is a failure, not an empty catalog. Nothing a server
//! says in free text reaches a Krishiv error.

use std::collections::{BTreeMap, HashSet};
use std::time::Instant;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::wipe_bytes;
use serde_json::Value;
use url::Url;

use super::config::{DEFAULT_SCOPE, UnityConfig, UnityLimits, is_name, no_token_endpoint};
use super::credentials::{self, UcOperation, UcTemporaryCredentials};
use super::error::{UnityError, UnityLimit, quoted};
use crate::auth::delegated::RestCaller;
use crate::auth::tokens::{RestAuth, Tokens};
use crate::http::body::{json_depth_within, parse_limited};
use crate::http::transport::{Request, Response, Transport};

mod managed;

pub use managed::{
    UcCommit, UcCommitAnswer, UcManagedTable, UcNewManagedTable, UcProtocol, UcStagingTable,
};

/// The API root under the server's URI.
const API: [&str; 3] = ["api", "2.1", "unity-catalog"];

/// The longest page token Krishiv follows.
const MAX_PAGE_TOKEN: usize = 4096;

/// The longest column name or type string accepted.
const MAX_COLUMN_TEXT: usize = 4096;

/// One column of a table as UC reports it.
#[derive(Debug, Clone)]
pub struct UcColumn {
    /// The column name.
    pub name: String,
    /// `type_text`, a Spark catalog type string (`int`, `decimal(10,2)`, `array<int>`, ...).
    pub type_text: String,
    /// Whether it may be null (UC's default is true).
    pub nullable: bool,
    /// The ordinal position, if reported.
    pub position: Option<i64>,
    /// The partition index, if the column partitions the table.
    pub partition_index: Option<i64>,
    /// The column comment, if any.
    pub comment: Option<String>,
    /// The type a write was given: its `type_json` is built from this when set, so nested nullability survives
    /// (`type_text` loses it). Reads leave it `None`.
    pub data_type: Option<krishiv_types::DataType>,
}

/// One table as UC reports it, parsed and not yet checked against a location policy or a format policy.
#[derive(Debug, Clone)]
pub struct UcTable {
    /// The columns in the order the server sent them.
    pub columns: Vec<UcColumn>,
    /// `data_source_format` (`DELTA`, `PARQUET`, `CSV`, ...).
    pub data_source_format: Option<String>,
    /// `storage_location`.
    pub storage_location: Option<String>,
    /// `table_type` (`MANAGED`, `EXTERNAL`, `STREAMING_TABLE`, `MATERIALIZED_VIEW`, `METRIC_VIEW`, `VIEW`); only the first two are read.
    pub table_type: Option<String>,
    /// The string-valued entries of `properties`.
    pub properties: BTreeMap<String, String>,
    /// `table_id`, the id `temporary-table-credentials` takes; `None` when absent or unusable (such a table has no
    /// vended credential).
    pub table_id: Option<String>,
}

/// The client of one Unity Catalog server.
#[derive(Debug)]
pub struct UnityClient {
    name: String,
    config: UnityConfig,
    transport: Transport,
    tokens: Tokens,
}

fn protocol(what: &str) -> UnityError {
    UnityError::Protocol(what.to_owned())
}

impl UnityClient {
    /// A client named `name` (the Krishiv catalog's name, which errors carry) for `config`. Starts the HTTP thread;
    /// nothing connects until the first call.
    ///
    /// # Errors
    /// An invalid declaration, or the client thread could not start.
    pub fn new(name: impl Into<String>, config: UnityConfig) -> Result<Self, KrishivError> {
        let name = name.into();
        config.validate()?;
        let mut auth = config.auth.clone();
        // The server's own control-plane exchange speaks Unity Catalog's form; a declared `tokenEndpoint` (an IdP)
        // keeps RFC 8693's (review 58e797d8d F3).
        let own_exchange = config.own_exchange();
        if let RestAuth::Delegated {
            forward: false,
            token_endpoint: endpoint @ None,
            ..
        } = &mut auth
        {
            *endpoint = Some(config.exchange_endpoint()?);
        }
        let mut tokens = Tokens::new(
            &name,
            &auth,
            &|| Err(no_token_endpoint()),
            DEFAULT_SCOPE,
            config.limits.max_depth,
        )?;
        tokens.set_actor_timeout(config.limits.request_timeout);
        if own_exchange {
            tokens.set_exchange_form(crate::auth::delegated::ExchangeForm::UnityControl);
        }
        let transport = Transport::start(
            "krishiv-unity",
            &config.connector(),
            config.allow_http,
            config.limits.request_timeout,
            config.limits.max_response_bytes,
        )
        .map_err(|e| {
            UnityError::from(e).into_error(&name, &quoted(&config.catalog), &config.limits)
        })?;
        Ok(Self {
            name,
            config,
            transport,
            tokens,
        })
    }

    /// The limits in force.
    #[must_use]
    pub fn limits(&self) -> &UnityLimits {
        &self.config.limits
    }

    /// The UC catalog this client serves.
    #[must_use]
    pub fn uc_catalog(&self) -> &str {
        &self.config.catalog
    }

    fn url(&self, segments: &[&str], query: &[(&str, &str)]) -> Result<Url, UnityError> {
        let mut url = self.config.uri.clone();
        url.path_segments_mut()
            .map_err(|()| protocol("the server URI cannot be a base"))?
            .pop_if_empty()
            .extend(API)
            .extend(segments);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        Ok(url)
    }

    /// One GET for `caller`, its body parsed as JSON when the status is 200; see [`Self::send_json`].
    fn get_json(
        &self,
        caller: &RestCaller,
        url: &Url,
        deadline: Instant,
    ) -> Result<Value, UnityError> {
        self.send_json(caller, &|| Request::get(url.clone()), deadline)
    }

    /// One request for `caller` built by `request`, its body parsed as JSON when the status is 200; any other status
    /// is the `Err` it deserves, with the body's `error_code` kept for the caller's 404 rule. A 401 to a renewable
    /// token drops it and sends the request once more with a new one. The body bytes are wiped once parsed.
    fn send_json(
        &self,
        caller: &RestCaller,
        request: &dyn Fn() -> Request,
        deadline: Instant,
    ) -> Result<Value, UnityError> {
        self.send_checked(caller, request, deadline, false)
    }

    /// [`Self::send_json`]; with `allow_empty` a 200 or 204 with no body is `Value::Null` (a write's answer).
    fn send_checked(
        &self,
        caller: &RestCaller,
        request: &dyn Fn() -> Request,
        deadline: Instant,
        allow_empty: bool,
    ) -> Result<Value, UnityError> {
        let mut retried = false;
        let Response {
            status, mut body, ..
        } = loop {
            let bearer = self.tokens.token(caller, &self.transport, deadline)?;
            let mut request = request();
            request.bearer.clone_from(&bearer);
            let mut response = self.transport.call(request, deadline)?;
            if response.status == 401 && !retried && self.tokens.refreshable() {
                if let Some(refused) = &bearer {
                    self.tokens.invalidate(refused);
                }
                wipe_bytes(&mut response.body);
                retried = true;
                continue;
            }
            break response;
        };
        let parsed = if allow_empty
            && matches!(status, 200 | 204)
            && body.iter().all(u8::is_ascii_whitespace)
        {
            Ok(Value::Null)
        } else {
            self.parse_response(status, &body)
        };
        wipe_bytes(&mut body);
        parsed
    }

    fn parse_response(&self, status: u16, body: &[u8]) -> Result<Value, UnityError> {
        let limits = &self.config.limits;
        if status != 200 {
            // An error body is small and best-effort; a body nested too deeply is simply not read.
            let parsed = if json_depth_within(body, limits.max_depth) {
                serde_json::from_slice::<Value>(body).ok()
            } else {
                None
            };
            // `{"error_code", "message"}`, or the Delta API's `{"error": {"type", "message"}}`.
            let text = |key: &str, delta_key: &str| {
                let body = parsed.as_ref()?;
                body.get(key)
                    .or_else(|| body.get("error")?.get(delta_key))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            };
            return Err(UnityError::Status {
                status,
                code: text("error_code", "type"),
                message: text("message", "message"),
            });
        }
        Ok(parse_limited(body, limits.max_depth)?)
    }

    /// A listing: `key` names the array in each page; every entry's `name` is returned.
    fn list(
        &self,
        caller: &RestCaller,
        segments: &[&str],
        query: &[(&str, &str)],
        key: &str,
    ) -> Result<Vec<String>, UnityError> {
        let limits = &self.config.limits;
        let deadline = Instant::now() + limits.request_timeout;
        let mut names = Vec::new();
        let mut seen_tokens = HashSet::new();
        let mut token: Option<String> = None;
        for _ in 0..limits.max_pages {
            let mut q: Vec<(&str, &str)> = query.to_vec();
            if let Some(t) = token.as_deref() {
                q.push(("page_token", t));
            }
            let page = self.get_json(caller, &self.url(segments, &q)?, deadline)?;
            let entries = match page.get(key) {
                // UC leaves the array out of an empty listing.
                None | Some(Value::Null) => &[][..],
                Some(Value::Array(a)) => a.as_slice(),
                Some(_) => return Err(protocol("a listing that is not an array")),
            };
            if names.len().saturating_add(entries.len()) > limits.max_list_entries {
                return Err(UnityError::Limit(UnityLimit::Entries));
            }
            for entry in entries {
                let name = entry
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|n| is_name(n))
                    .ok_or_else(|| protocol("a listed entry without a usable name"))?;
                names.push(name.to_owned());
            }
            let next = match page.get("next_page_token") {
                None | Some(Value::Null) => None,
                Some(Value::String(t)) => Some(t.as_str()),
                Some(_) => return Err(protocol("a page token that is not a string")),
            };
            match next {
                None | Some("") => return Ok(names),
                Some(next) => {
                    if next.len() > MAX_PAGE_TOKEN {
                        return Err(protocol("a page token over 4 KiB"));
                    }
                    if !seen_tokens.insert(next.to_owned()) {
                        return Err(protocol("a listing that repeats its page token"));
                    }
                    token = Some(next.to_owned());
                }
            }
        }
        Err(UnityError::Limit(UnityLimit::Pages))
    }

    /// The catalogs of the server.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` or `KRISHIV_CATALOG_LIMIT_EXCEEDED`.
    pub fn list_catalogs(&self) -> Result<Vec<String>, KrishivError> {
        self.list(&RestCaller::server(), &["catalogs"], &[], "catalogs")
            .map_err(|e| self.fail(e, "(catalogs)"))
    }

    /// The schemas of the UC catalog.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` or `KRISHIV_CATALOG_LIMIT_EXCEEDED`.
    pub fn list_schemas(&self) -> Result<Vec<String>, KrishivError> {
        self.list_schemas_as(&RestCaller::server())
    }

    /// The schemas of the UC catalog, as `caller` sees them (a delegated catalog authenticates as the caller).
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`, `KRISHIV_CATALOG_LIMIT_EXCEEDED` or `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.
    pub fn list_schemas_as(&self, caller: &RestCaller) -> Result<Vec<String>, KrishivError> {
        self.list(
            caller,
            &["schemas"],
            &[("catalog_name", &self.config.catalog)],
            "schemas",
        )
        .map_err(|e| self.fail(e, &quoted(&self.config.catalog)))
    }

    /// The tables of `schema`.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` or `KRISHIV_CATALOG_LIMIT_EXCEEDED`.
    pub fn list_tables(&self, schema: &str) -> Result<Vec<String>, KrishivError> {
        self.list_tables_as(&RestCaller::server(), schema)
    }

    /// The tables of `schema`, as `caller` sees them.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`, `KRISHIV_CATALOG_LIMIT_EXCEEDED` or `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.
    pub fn list_tables_as(
        &self,
        caller: &RestCaller,
        schema: &str,
    ) -> Result<Vec<String>, KrishivError> {
        let relation = self.schema_relation(schema);
        self.tables_of(caller, schema)
            .map_err(|e| self.fail(e, &relation))
    }

    /// [`Self::list_tables_as`], `None` when the server says the schema does not exist.
    ///
    /// # Errors
    /// As [`Self::list_tables_as`].
    pub fn find_tables_as(
        &self,
        caller: &RestCaller,
        schema: &str,
    ) -> Result<Option<Vec<String>>, KrishivError> {
        if !is_name(schema) {
            return Ok(None);
        }
        match self.tables_of(caller, schema) {
            Ok(names) => Ok(Some(names)),
            Err(UnityError::Status {
                status: 404, code, ..
            }) if code.as_deref() == Some("SCHEMA_NOT_FOUND") => Ok(None),
            Err(e) => Err(self.fail(e, &self.schema_relation(schema))),
        }
    }

    fn schema_relation(&self, schema: &str) -> String {
        format!("{}.{}", quoted(&self.config.catalog), quoted(schema))
    }

    fn tables_of(&self, caller: &RestCaller, schema: &str) -> Result<Vec<String>, UnityError> {
        if !is_name(schema) {
            return Err(protocol("an unusable schema name"));
        }
        self.list(
            caller,
            &["tables"],
            &[
                ("catalog_name", &self.config.catalog),
                ("schema_name", schema),
            ],
            "tables",
        )
    }

    /// `schema.table` of the UC catalog; `None` when the server says it does not exist.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` or `KRISHIV_CATALOG_LIMIT_EXCEEDED`.
    pub fn get_table(&self, schema: &str, table: &str) -> Result<Option<UcTable>, KrishivError> {
        self.get_table_as(&RestCaller::server(), schema, table)
    }

    /// `schema.table` of the UC catalog as `caller` sees it; `None` when the server says it does not exist.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`, `KRISHIV_CATALOG_LIMIT_EXCEEDED` or `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.
    pub fn get_table_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
    ) -> Result<Option<UcTable>, KrishivError> {
        if !is_name(schema) || !is_name(table) {
            // No such table can exist, and the name must not shape a URL.
            return Ok(None);
        }
        let relation = format!(
            "{}.{}.{}",
            quoted(&self.config.catalog),
            quoted(schema),
            quoted(table)
        );
        let run = || -> Result<Option<UcTable>, UnityError> {
            let full = format!("{}.{schema}.{table}", self.config.catalog);
            let url = self.url(&["tables", &full], &[])?;
            let deadline = Instant::now() + self.config.limits.request_timeout;
            match self.get_json(caller, &url, deadline) {
                Ok(v) => parse_table(&v, self.config.limits.max_columns).map(Some),
                Err(UnityError::Status {
                    status: 404, code, ..
                }) if code.as_deref().is_some_and(is_absence) => Ok(None),
                Err(e) => Err(e),
            }
        };
        run().map_err(|e| self.fail(e, &relation))
    }

    /// A temporary credential for the table `table_id` (its [`UcTable::table_id`]) and `op`, as `caller` (UC-3,
    /// design `0.4-unity.md` §4.1): `POST temporary-table-credentials`, the route of an `EXTERNAL` table. `relation`
    /// names the table in an error. The answer is not checked against the table's location here: that is the
    /// caller's (`url` outside the table is refused there).
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` (an unusable `table_id` included, before any request),
    /// `KRISHIV_CATALOG_LIMIT_EXCEEDED` or `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.
    pub fn temporary_table_credentials_as(
        &self,
        caller: &RestCaller,
        table_id: &str,
        op: UcOperation,
        relation: &str,
    ) -> Result<UcTemporaryCredentials, KrishivError> {
        let run = || -> Result<UcTemporaryCredentials, UnityError> {
            if !credentials::is_table_id(table_id) {
                return Err(protocol("an unusable table_id"));
            }
            let url = self.url(&["temporary-table-credentials"], &[])?;
            let body = credentials::request_body(table_id, op);
            let request = || Request {
                post: true,
                json: Some(body.clone()),
                ..Request::get(url.clone())
            };
            let deadline = Instant::now() + self.config.limits.request_timeout;
            credentials::parse(self.send_json(caller, &request, deadline)?)
        };
        run().map_err(|e| self.fail(e, relation))
    }

    /// A temporary credential for `schema.table` of the UC catalog and `op`, as `caller`, from the Delta REST API
    /// (`GET delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/credentials?operation=..`, v0.7.0
    /// `delta.yaml`; design `0.4-unity.md` §0.4, §4.3): the route of a `MANAGED` table, the one a server with
    /// `server.managed-table.use-delta-api-only` keeps (its `temporary-table-credentials` refuses them), and the one
    /// Spark's Unity Catalog connector takes. Every v0.7.0 server serves it. As
    /// [`Self::temporary_table_credentials_as`] otherwise.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` (a name that would reshape the URL included, before any request),
    /// `KRISHIV_CATALOG_LIMIT_EXCEEDED` or `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.
    pub fn delta_table_credentials_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
        op: UcOperation,
        relation: &str,
    ) -> Result<UcTemporaryCredentials, KrishivError> {
        let run = || -> Result<UcTemporaryCredentials, UnityError> {
            if !is_name(schema) || !is_name(table) {
                return Err(protocol("a table name that cannot be sent"));
            }
            let url = self.url(
                &[
                    "delta",
                    "v1",
                    "catalogs",
                    &self.config.catalog,
                    "schemas",
                    schema,
                    "tables",
                    table,
                    "credentials",
                ],
                &[("operation", op.as_str())],
            )?;
            let deadline = Instant::now() + self.config.limits.request_timeout;
            credentials::parse_delta(self.get_json(caller, &url, deadline)?, op)
        };
        run().map_err(|e| self.fail(e, relation))
    }

    /// `POST schemas`: a schema `schema` in the UC catalog (UC-8, design `0.4-unity-uc8-ddl.md`). Sent once: a
    /// 401 to a renewable token resends it (nothing was applied), a 5xx or a timeout never does (the write may have
    /// landed).
    ///
    /// # Errors
    /// [`UcWriteError::AlreadyExists`] on a schema that is there, [`UcWriteError::Failed`] otherwise
    /// (`KRISHIV_CATALOG_FAILURE`, `KRISHIV_CATALOG_LIMIT_EXCEEDED` or `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`).
    pub fn create_schema_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        comment: Option<&str>,
    ) -> Result<(), UcWriteError> {
        let relation = self.schema_relation(schema);
        let run = || -> Result<(), WriteFailure> {
            if !is_name(schema) {
                return Err(protocol("an unusable schema name").into());
            }
            let mut body = serde_json::json!({"name": schema, "catalog_name": self.config.catalog});
            if let (Some(c), Some(map)) = (comment, body.as_object_mut()) {
                map.insert("comment".to_owned(), Value::String(c.to_owned()));
            }
            self.write(caller, &["schemas"], &[], Some(&body))
        };
        run().map_err(|e| self.write_failure(e, &relation, "SCHEMA"))
    }

    /// `DELETE schemas/{catalog.schema}`; `force` also drops the tables in it. As [`Self::create_schema_as`], with
    /// [`UcWriteError::NotFound`] on a schema that is not there.
    ///
    /// # Errors
    /// As [`Self::create_schema_as`].
    pub fn delete_schema_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        force: bool,
    ) -> Result<(), UcWriteError> {
        let relation = self.schema_relation(schema);
        let run = || -> Result<(), WriteFailure> {
            if !is_name(schema) {
                return Err(protocol("an unusable schema name").into());
            }
            let full = format!("{}.{schema}", self.config.catalog);
            let query: &[(&str, &str)] = if force { &[("force", "true")] } else { &[] };
            self.write(caller, &["schemas", &full], query, None)
        };
        run().map_err(|e| self.write_failure(e, &relation, "SCHEMA"))
    }

    /// `POST tables`: an `EXTERNAL` table (UC-8 makes no `MANAGED` one: that is UC-7's). `location` is the caller's
    /// to check; it is sent as given.
    ///
    /// # Errors
    /// As [`Self::create_schema_as`], with [`UcWriteError::NotFound`] when the schema is not there.
    pub fn create_table_as(
        &self,
        caller: &RestCaller,
        table: &UcNewTable,
    ) -> Result<(), UcWriteError> {
        let relation = format!(
            "{}.{}",
            self.schema_relation(&table.schema),
            quoted(&table.name)
        );
        let run = || -> Result<(), WriteFailure> {
            if !is_name(&table.schema) || !is_name(&table.name) {
                return Err(protocol("an unusable table name").into());
            }
            if table.columns.len() > self.config.limits.max_columns {
                return Err(UnityError::Limit(UnityLimit::Columns).into());
            }
            let columns: Vec<Value> = table
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| new_column(c, i))
                .collect::<Result<_, _>>()?;
            let mut body = serde_json::json!({
                "name": table.name,
                "catalog_name": self.config.catalog,
                "schema_name": table.schema,
                "table_type": "EXTERNAL",
                "data_source_format": table.format,
                "columns": columns,
                "storage_location": table.location,
            });
            if let (Some(c), Some(map)) = (&table.comment, body.as_object_mut()) {
                map.insert("comment".to_owned(), Value::String(c.clone()));
            }
            self.write(caller, &["tables"], &[], Some(&body))
        };
        run().map_err(|e| self.write_failure(e, &relation, "TABLE"))
    }

    /// `DELETE tables/{catalog.schema.table}`. The data files stay: UC drops an `EXTERNAL` table's entry only.
    ///
    /// # Errors
    /// As [`Self::delete_schema_as`].
    pub fn delete_table_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
    ) -> Result<(), UcWriteError> {
        let relation = format!("{}.{}", self.schema_relation(schema), quoted(table));
        let run = || -> Result<(), WriteFailure> {
            if !is_name(schema) || !is_name(table) {
                return Err(protocol("an unusable table name").into());
            }
            let full = format!("{}.{schema}.{table}", self.config.catalog);
            self.write(caller, &["tables", &full], &[], None)
        };
        run().map_err(|e| self.write_failure(e, &relation, "TABLE"))
    }

    /// Whether the server has the route [`Self::rename_table_as`] calls, from its Delta API's own endpoint list
    /// (`GET delta/v1/config`). A server that answers 404, 405 or 501 to that call has no such API. Asked first
    /// because a missing route and a missing table are both a 404.
    ///
    /// # Errors
    /// As [`Self::get_table_as`]; any other failure says nothing about the route, so it is not read as "no".
    pub fn renames_tables_as(&self, caller: &RestCaller) -> Result<bool, KrishivError> {
        let run = || -> Result<bool, UnityError> {
            let query = [
                ("catalog", self.config.catalog.as_str()),
                ("protocol-versions", "1.0"),
            ];
            let url = self.url(&["delta", "v1", "config"], &query)?;
            let deadline = Instant::now() + self.config.limits.request_timeout;
            match self.get_json(caller, &url, deadline) {
                Ok(v) => Ok(v
                    .get("endpoints")
                    .and_then(Value::as_array)
                    .is_some_and(|all| all.iter().any(|e| e.as_str() == Some(RENAME_ROUTE)))),
                Err(UnityError::Status {
                    status: 404 | 405 | 501,
                    ..
                }) => Ok(false),
                Err(e) => Err(e),
            }
        };
        run().map_err(|e| self.fail(e, &quoted(&self.config.catalog)))
    }

    /// `POST delta/v1/catalogs/{c}/schemas/{s}/tables/{t}/rename`: the entry gets the name `to` in the same schema and
    /// keeps its id and location; no file moves. A name already taken is [`UcWriteError::AlreadyExists`].
    ///
    /// # Errors
    /// As [`Self::delete_schema_as`].
    pub fn rename_table_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
        to: &str,
    ) -> Result<(), UcWriteError> {
        let relation = format!("{}.{}", self.schema_relation(schema), quoted(table));
        let run = || -> Result<(), WriteFailure> {
            if !is_name(schema) || !is_name(table) || !is_name(to) {
                return Err(protocol("an unusable table name").into());
            }
            let catalog = self.config.catalog.as_str();
            let segments = [
                "delta", "v1", "catalogs", catalog, "schemas", schema, "tables", table, "rename",
            ];
            let body = serde_json::json!({ "new-name": to });
            self.write(caller, &segments, &[], Some(&body))
        };
        run().map_err(|e| self.write_failure(e, &relation, "TABLE"))
    }

    /// [`Self::write_answer`] when the answer's content does not matter.
    fn write(
        &self,
        caller: &RestCaller,
        segments: &[&str],
        query: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<(), WriteFailure> {
        self.write_answer(caller, segments, query, body).map(|_| ())
    }

    /// One write: `POST` of `body`, or a `DELETE` without one. An empty answer is `Value::Null`.
    fn write_answer(
        &self,
        caller: &RestCaller,
        segments: &[&str],
        query: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<Value, WriteFailure> {
        let url = self.url(segments, query)?;
        let json = body
            .map(|b| {
                serde_json::to_vec(b).map_err(|_| protocol("a request that cannot be encoded"))
            })
            .transpose()?;
        // The response limit is reused as the request limit on purpose: a create body is small.
        if json
            .as_ref()
            .is_some_and(|j| j.len() > self.config.limits.max_response_bytes)
        {
            return Err(UnityError::Limit(UnityLimit::Bytes).into());
        }
        let request = || Request {
            post: json.is_some(),
            delete: json.is_none(),
            json: json.clone(),
            ..Request::get(url.clone())
        };
        let deadline = Instant::now() + self.config.limits.request_timeout;
        self.send_checked(caller, &request, deadline, true)
            .map_err(|error| WriteFailure { error, sent: true })
    }

    /// `kind` is `SCHEMA` or `TABLE`: the server's `<kind>_ALREADY_EXISTS` and `<kind>_NOT_FOUND` codes are the two
    /// answers a caller acts on, as are the Delta API's exception types for the same. (v0.7.0 codes: unverified against
    /// a live server until step G's goldens land.)
    fn write_failure(&self, failure: WriteFailure, relation: &str, kind: &str) -> UcWriteError {
        let WriteFailure { error: e, sent } = failure;
        if let UnityError::Status { status, code, .. } = &e {
            let code = code.as_deref().unwrap_or_default();
            if code == format!("{kind}_ALREADY_EXISTS")
                || code == "AlreadyExistsException"
                || (*status == 409 && code.is_empty())
            {
                return UcWriteError::AlreadyExists;
            }
            if code == format!("{kind}_NOT_FOUND")
                || matches!(
                    code,
                    "SCHEMA_NOT_FOUND" | "NoSuchTableException" | "NoSuchSchemaException"
                )
            {
                return UcWriteError::NotFound;
            }
        }
        // A `Protocol` or `Limit` failure of a sent write is about the answer: a 200 that cannot be read is one.
        let unclear = sent
            && match &e {
                UnityError::Status { status, .. } => *status == 408 || *status >= 500,
                UnityError::Timeout
                | UnityError::Protocol(_)
                | UnityError::Transport(_)
                | UnityError::Limit(_) => true,
                _ => false,
            };
        let e = self.fail(e, relation);
        if unclear {
            UcWriteError::Unclear(e)
        } else {
            UcWriteError::Failed(e)
        }
    }

    fn fail(&self, e: UnityError, relation: &str) -> KrishivError {
        e.into_error(&self.name, relation, &self.config.limits)
    }
}

/// A table to create (UC-8): `EXTERNAL` only.
#[derive(Debug, Clone)]
pub struct UcNewTable {
    /// The schema.
    pub schema: String,
    /// The table name.
    pub name: String,
    /// UC's `data_source_format`: `DELTA`, `PARQUET` or `CSV`.
    pub format: &'static str,
    /// The columns, in order (`position`, `partition_index` ignored: partitions are not sent in this step).
    pub columns: Vec<UcColumn>,
    /// The storage location, already through the location policy.
    pub location: String,
    /// The table comment.
    pub comment: Option<String>,
}

/// The rename route as the server's `delta/v1/config` lists it (UC v0.7.0).
const RENAME_ROUTE: &str = "POST /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/rename";

/// A write's failure, and whether the request may have left.
struct WriteFailure {
    error: UnityError,
    sent: bool,
}

impl From<UnityError> for WriteFailure {
    /// A failure before the request: a name, a limit or a column that is not sent.
    fn from(error: UnityError) -> Self {
        Self { error, sent: false }
    }
}

/// Why a write did not apply, or may not have.
#[derive(Debug)]
pub enum UcWriteError {
    /// The server says the schema or table is there already.
    AlreadyExists,
    /// The server says the schema or table is not there.
    NotFound,
    /// The server refused the write, or it was never sent; the error is the catalog's.
    Failed(KrishivError),
    /// No clear answer (a timeout, a broken connection, a 5xx): the write may have been applied, or may still be. The
    /// error is the catalog's.
    Unclear(KrishivError),
}

/// UC's `ColumnTypeName` for a Spark type, or `None` when UC has no name for it (the column is refused).
fn uc_type_name(text: &str, t: &krishiv_types::DataType) -> Option<&'static str> {
    use krishiv_types::DataType as T;
    let lower = text.trim().to_ascii_lowercase();
    if lower.starts_with("char(") {
        return Some("CHAR");
    }
    Some(match t {
        T::Null => "NULL",
        T::Boolean => "BOOLEAN",
        T::Byte => "BYTE",
        T::Short => "SHORT",
        T::Integer => "INT",
        T::Long => "LONG",
        T::Float => "FLOAT",
        T::Double => "DOUBLE",
        T::String => "STRING",
        T::Binary => "BINARY",
        T::Decimal(_) => "DECIMAL",
        T::Date => "DATE",
        T::Timestamp => "TIMESTAMP",
        T::TimestampNtz => "TIMESTAMP_NTZ",
        T::Array(_) => "ARRAY",
        T::Map(_) => "MAP",
        T::Struct(_) => "STRUCT",
        T::CalendarInterval | T::YearMonthInterval { .. } | T::DayTimeInterval { .. } => "INTERVAL",
        _ => return None,
    })
}

/// One column of a create request. `type_name` is UC's enum value and `type_json` is Spark's `StructField` JSON,
/// both taken from the parsed type text (`bigint` is `LONG` and `"long"`, a struct is a nested object).
fn new_column(c: &UcColumn, index: usize) -> Result<Value, UnityError> {
    let unusable = || protocol("a column type UC cannot take");
    let data_type = match &c.data_type {
        Some(given) => given.clone(),
        None => krishiv_types::parse_data_type(&c.type_text).map_err(|_| unusable())?,
    };
    let type_name = uc_type_name(&c.type_text, &data_type).ok_or_else(unusable)?;
    let type_value: Value = serde_json::from_str(&data_type.json()).map_err(|_| unusable())?;
    let type_json = serde_json::json!({
        "name": c.name, "type": type_value, "nullable": c.nullable, "metadata": {}
    })
    .to_string();
    let mut v = serde_json::json!({
        "name": c.name,
        "type_text": c.type_text,
        "type_name": type_name,
        "type_json": type_json,
        "nullable": c.nullable,
        "position": index,
    });
    if let (Some(comment), Some(map)) = (&c.comment, v.as_object_mut()) {
        map.insert("comment".to_owned(), Value::String(comment.clone()));
    }
    // UC stores a decimal's precision and scale apart; it does not derive them from `type_text`.
    if let (krishiv_types::DataType::Decimal(d), Some(map)) = (&data_type, v.as_object_mut()) {
        map.insert("type_precision".to_owned(), Value::from(d.precision()));
        map.insert("type_scale".to_owned(), Value::from(d.scale()));
    }
    Ok(v)
}

/// The v0.7.0 404 codes of a table load that mean the table is not there: `TABLE_NOT_FOUND`, and `SCHEMA_NOT_FOUND`
/// (a table of a schema that does not exist does not exist). `CATALOG_NOT_FOUND` is a failure, not absence: the
/// declaration names a UC catalog the server lacks, which must not make every table read as absent. A bare
/// `NOT_FOUND` (an unknown route) and any other code, `ENDPOINT_NOT_FOUND` of a wrong prefix included, are failures.
const TABLE_ABSENT: &[&str] = &["TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND"];

fn is_absence(code: &str) -> bool {
    TABLE_ABSENT.contains(&code)
}

fn opt_str(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn parse_table(v: &Value, max_columns: usize) -> Result<UcTable, UnityError> {
    if !v.is_object() {
        return Err(protocol("a table that is not an object"));
    }
    let raw = match v.get("columns") {
        None | Some(Value::Null) => &[][..],
        Some(Value::Array(a)) => a.as_slice(),
        Some(_) => return Err(protocol("columns that are not an array")),
    };
    if raw.len() > max_columns {
        return Err(UnityError::Limit(UnityLimit::Columns));
    }
    let mut columns = Vec::with_capacity(raw.len());
    for c in raw {
        let name = opt_str(c, "name")
            .filter(|n| {
                !n.is_empty() && n.len() <= MAX_COLUMN_TEXT && !n.chars().any(char::is_control)
            })
            .ok_or_else(|| protocol("a column without a usable name"))?;
        let type_text =
            opt_str(c, "type_text").ok_or_else(|| protocol("a column without a type_text"))?;
        columns.push(UcColumn {
            name,
            type_text,
            nullable: c.get("nullable").and_then(Value::as_bool).unwrap_or(true),
            position: c.get("position").and_then(Value::as_i64),
            partition_index: c.get("partition_index").and_then(Value::as_i64),
            comment: opt_str(c, "comment"),
            data_type: None,
        });
    }
    let properties = v
        .get("properties")
        .and_then(Value::as_object)
        .map(|o| {
            o.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    Ok(UcTable {
        columns,
        data_source_format: opt_str(v, "data_source_format"),
        storage_location: opt_str(v, "storage_location"),
        table_type: opt_str(v, "table_type"),
        properties,
        table_id: opt_str(v, "table_id").filter(|id| credentials::is_table_id(id)),
    })
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn only_the_exact_table_and_schema_codes_are_absence() {
        assert!(is_absence("TABLE_NOT_FOUND"));
        assert!(is_absence("SCHEMA_NOT_FOUND"));
        for not in [
            "CATALOG_NOT_FOUND",
            "NOT_FOUND",
            "ENDPOINT_NOT_FOUND",
            "table_not_found",
            "TABLE_DOES_NOT_EXIST",
            "INTERNAL_ERROR",
        ] {
            assert!(!is_absence(not), "{not}");
        }
    }
}
