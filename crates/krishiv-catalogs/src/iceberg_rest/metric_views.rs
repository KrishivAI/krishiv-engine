// SPDX-License-Identifier: Apache-2.0
//! The metric view routes of a Krishiv platform catalog (`option.metricViewsUrl`): the requests and
//! answers as they are on the wire. `declared/metric_views.rs` turns them into the analyzer's types.
//!
//! - **Credential.** What every Iceberg call of the catalog sends: the catalog's token and, with
//!   `option.actAsUser`, the end user in `x-krishiv-act-as-user`. Only the declaration can name the address.
//! - **Retries.** A `401` is answered once with a token read again. A create may have run when its answer is
//!   lost, so it is sent once more with the same body: the catalog answers a known `statement_id` with the
//!   stored view. A load or a drop is not sent again.
//! - **Errors** never hold text of the server; its `message` is for the log.

use serde_json::Value;
use url::Url;

use krishiv_common::error::KrishivError;

use super::client::{RestClient, check_names, join, relation};
use super::delegated::RestCaller;
use super::error::{RestError, RestLimit};
use super::transport::{Request, Response};
use super::types;

/// The error class of a metric view with too many columns, in the catalog's `400`.
const TOO_LARGE: &str = "KRISHIV_METRIC_VIEW_TOO_LARGE";
/// The `code` of the catalog's own `404`. A proxy or a wrong address answers `404` without it.
const NOT_FOUND: &str = "not_found";
/// The dimensions and measures a metric view may have when the catalog's `400` does not say.
const DEFAULT_MAX_COLUMNS: u64 = 500;

/// What the catalog answered to a create or a replace.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CreateAnswer {
    /// The view is stored, or `IF NOT EXISTS` found one.
    Done,
    /// The name is taken; the kind of what has it, when the caller may see it.
    Exists(Option<String>),
    /// A source is missing, or hidden from the caller.
    SourceMissing,
    /// More dimensions and measures than the catalog keeps (`limit`).
    TooLarge {
        /// The most dimensions and measures of one view.
        limit: u64,
    },
}

/// A metric view as the catalog keeps it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct StoredView {
    /// The YAML as written.
    pub(crate) yaml: String,
    /// The catalog, namespace and SQL path its names resolve in.
    pub(crate) catalog: String,
    /// See `catalog`.
    pub(crate) namespace: Vec<String>,
    /// See `catalog`.
    pub(crate) path: Vec<Vec<String>>,
    /// The captured settings.
    pub(crate) options: Vec<(String, String)>,
    /// Spark's JSON of the view's columns.
    pub(crate) schema: Value,
}

/// The catalog's answer to a load.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LoadAnswer {
    /// Nothing under the name, or hidden from the caller.
    Missing,
    /// There is a metric view, and the caller may not read it.
    Unreadable,
    /// The view and its version.
    Found {
        /// The version, as `if_version` takes it.
        version: String,
        /// What is stored.
        view: StoredView,
    },
}

/// The method of a [`RestClient::metric_view_call`].
#[derive(Clone, Copy)]
pub(super) enum Verb {
    /// A read.
    Get,
    /// A create or a replace.
    Put,
    /// A drop.
    Delete,
    /// A request with an effect of its own.
    #[cfg(feature = "postgres-session")]
    Post,
}

impl RestClient {
    /// Whether the declaration names the catalog's metric view address.
    pub(crate) fn keeps_metric_views(&self) -> bool {
        self.config.metric_views.is_some()
    }

    /// Creates or replaces `namespace.name` of `catalog` from `body`.
    ///
    /// # Errors
    /// Any answer that is not a [`CreateAnswer`], with the catalog and the view's name.
    pub(crate) fn put_metric_view(
        &self,
        caller: &RestCaller,
        (catalog, namespace, name): (&str, &[String], &str),
        body: &Value,
    ) -> Result<CreateAnswer, KrishivError> {
        let run = || {
            let body = serde_json::to_vec(body)
                .map_err(|_| RestError::Protocol("the metric view is not JSON".to_owned()))?;
            if body.len() > self.config.limits.max_response_bytes {
                return Err(RestError::Limit(RestLimit::Bytes));
            }
            let url = self.metric_view_url("metric-views", catalog, namespace, name)?;
            let deadline = self.deadline();
            let mut answer = self.metric_view_call(caller, Verb::Put, &url, Some(&body), deadline);
            if matches!(
                answer,
                Err(RestError::Transport(_))
                    | Ok(Response {
                        status: 502..=504,
                        ..
                    })
            ) {
                answer = self.metric_view_call(caller, Verb::Put, &url, Some(&body), deadline);
            }
            let answer = answer?;
            match answer.status {
                200 | 201 => Ok(CreateAnswer::Done),
                404 if self.is_not_found(&answer.body) => Ok(CreateAnswer::SourceMissing),
                409 => Ok(CreateAnswer::Exists(
                    self.detail(&answer.body, "existing_kind")
                        .and_then(|k| k.as_str().map(str::to_owned)),
                )),
                400 if self.is_too_large(&answer.body) => Ok(CreateAnswer::TooLarge {
                    limit: self
                        .detail(&answer.body, "limit")
                        .and_then(|l| l.as_u64())
                        .unwrap_or(DEFAULT_MAX_COLUMNS),
                }),
                _ => Err(refused(&answer)),
            }
        };
        run().map_err(self.fail(&relation(namespace, Some(name))))
    }

    /// Loads `namespace.name` of `catalog`.
    ///
    /// # Errors
    /// Any answer that is not a [`LoadAnswer`], with the catalog and the view's name.
    pub(crate) fn load_metric_view(
        &self,
        caller: &RestCaller,
        (catalog, namespace, name): (&str, &[String], &str),
    ) -> Result<LoadAnswer, KrishivError> {
        let run = || {
            let url = self.metric_view_url("metric-views:load", catalog, namespace, name)?;
            let answer = self.metric_view_call(caller, Verb::Get, &url, None, self.deadline())?;
            match answer.status {
                200 => stored(&types::parse_limited(
                    &answer.body,
                    self.config.limits.max_depth,
                )?),
                403 => Ok(LoadAnswer::Unreadable),
                404 if self.is_not_found(&answer.body) => Ok(LoadAnswer::Missing),
                _ => Err(refused(&answer)),
            }
        };
        run().map_err(self.fail(&relation(namespace, Some(name))))
    }

    /// Drops `namespace.name` of `catalog`; `false` when there is none the caller may see.
    ///
    /// # Errors
    /// Any other answer, with the catalog and the view's name.
    pub(crate) fn delete_metric_view(
        &self,
        caller: &RestCaller,
        (catalog, namespace, name): (&str, &[String], &str),
    ) -> Result<bool, KrishivError> {
        let run = || {
            let url = self.metric_view_url("metric-views", catalog, namespace, name)?;
            let answer =
                self.metric_view_call(caller, Verb::Delete, &url, None, self.deadline())?;
            match answer.status {
                200 | 204 => Ok(true),
                404 if self.is_not_found(&answer.body) => Ok(false),
                _ => Err(refused(&answer)),
            }
        };
        run().map_err(self.fail(&relation(namespace, Some(name))))
    }

    fn metric_view_url(
        &self,
        route: &str,
        catalog: &str,
        namespace: &[String],
        name: &str,
    ) -> Result<Url, RestError> {
        check_names(namespace, Some(name))?;
        let base = self.config.metric_views.as_ref().ok_or_else(|| {
            RestError::Protocol("the catalog is declared without option.metricViewsUrl".to_owned())
        })?;
        let [schema] = namespace else {
            return Err(RestError::Protocol(
                "a metric view of this catalog is in a schema of one level".to_owned(),
            ));
        };
        let mut url = join(base, &[route])?;
        url.query_pairs_mut()
            .append_pair("catalog", catalog)
            .append_pair("schema", schema)
            .append_pair("name", name);
        Ok(url)
    }

    /// One request, and once more after a `401` when the token may have been replaced.
    pub(super) fn metric_view_call(
        &self,
        caller: &RestCaller,
        verb: Verb,
        url: &Url,
        body: Option<&[u8]>,
        deadline: std::time::Instant,
    ) -> Result<Response, RestError> {
        let mut retried = false;
        loop {
            let bearer = self.tokens.token(caller, &self.http, deadline)?;
            let mut request = Request::get(url.clone());
            match verb {
                Verb::Get => {}
                Verb::Put => request.put = true,
                Verb::Delete => request.delete = true,
                #[cfg(feature = "postgres-session")]
                Verb::Post => request.post = true,
            }
            request.json = body.map(<[u8]>::to_vec);
            request.headers.extend(self.act_as(caller)?);
            request.bearer.clone_from(&bearer);
            let answer = self.http.call(request, deadline)?;
            if answer.status == 401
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
            return Ok(answer);
        }
    }

    /// Whether a `404` is the catalog's "there is no such view or source", by its code only.
    pub(super) fn is_not_found(&self, body: &[u8]) -> bool {
        self.detail(body, "code")
            .is_some_and(|v| v.as_str() == Some(NOT_FOUND))
    }

    /// Whether a `400` is the catalog's "too many columns", by its class only.
    fn is_too_large(&self, body: &[u8]) -> bool {
        ["type", "class", "error_class", "code"].iter().any(|key| {
            self.detail(body, key)
                .is_some_and(|v| v.as_str() == Some(TOO_LARGE))
        })
    }

    /// `key` of an error body, beside `error` or in it.
    pub(super) fn detail(&self, body: &[u8], key: &str) -> Option<Value> {
        let body = types::parse_limited(body, self.config.limits.max_depth).ok()?;
        body.get("error")
            .and_then(|e| e.get(key))
            .or_else(|| body.get(key))
            .cloned()
    }
}

fn refused(answer: &Response) -> RestError {
    let (kind, message) = types::error_model(&answer.body);
    RestError::Status {
        status: answer.status,
        kind,
        message,
    }
}

/// Reads the answer of a load. The error names the field that is wrong; its text is for the log.
pub(super) fn stored(body: &Value) -> Result<LoadAnswer, RestError> {
    let missing =
        |field: &str| RestError::Protocol(format!("a metric view without a valid `{field}`"));
    let version = match body.get("version") {
        Some(Value::String(v)) => v.clone(),
        Some(Value::Number(v)) => v.to_string(),
        _ => return Err(missing("version")),
    };
    let yaml = body.get("yaml").and_then(Value::as_str);
    let resolved = body.get("resolved_in");
    let path = resolved
        .and_then(|r| r.get("path"))
        .and_then(Value::as_array)
        .and_then(|p| p.iter().map(names).collect::<Option<Vec<_>>>());
    let options = body
        .get("parse_options")
        .and_then(Value::as_object)
        .and_then(|o| {
            o.iter()
                .map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                .collect::<Option<Vec<_>>>()
        });
    let resolved_in = || missing("resolved_in");
    Ok(LoadAnswer::Found {
        version,
        view: StoredView {
            yaml: yaml.ok_or_else(|| missing("yaml"))?.to_owned(),
            catalog: resolved
                .and_then(|r| r.get("catalog"))
                .and_then(Value::as_str)
                .ok_or_else(resolved_in)?
                .to_owned(),
            namespace: resolved
                .and_then(|r| r.get("namespace"))
                .and_then(names)
                .ok_or_else(resolved_in)?,
            path: path.ok_or_else(resolved_in)?,
            options: options.ok_or_else(|| missing("parse_options"))?,
            schema: body
                .get("schema_json")
                .filter(|s| s.is_object())
                .ok_or_else(|| missing("schema_json"))?
                .clone(),
        },
    })
}

fn names(value: &Value) -> Option<Vec<String>> {
    value
        .as_array()?
        .iter()
        .map(|part| part.as_str().map(str::to_owned))
        .collect()
}
