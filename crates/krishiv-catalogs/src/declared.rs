// SPDX-License-Identifier: Apache-2.0
//! The factories of declared catalogs (feature `session`; design P3-T067 §2.3): the session's
//! `CatalogRegistry` calls them, the binary registers the ones it compiles in.
//!
//! [`IcebergRestFactory`] builds a [`RestClient`] per declared `iceberg-rest` catalog: `auth`
//! `none`, `token` (a reference resolved when the catalog is built), `client-credentials` at the
//! declared token endpoint or `delegated` (the caller's own token or an RFC 8693 exchange of it,
//! design P3-T067 §3.3; each call carries the session's caller), every request on the egress policy client scoped to the catalog's
//! declared hosts with no redirect followed (§5.2). `table` maps a loaded table to the
//! analyzer's metadata and opens its scans through the Iceberg connector (PR-58b), and, with
//! `option.write = true` (default `false`), commits its writes through the catalog (PR-36c
//! part 2). `UnityFactory` (`unity-session`), `HiveFactory` (`hive-session`) and `GlueFactory`
//! (`glue-session`) build the other declared types.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue, KrishivUnsupportedFeature};
use krishiv_session::auth::CredentialKind;
use krishiv_session::catalog_decl::{
    CatalogAuth, CatalogDecl, CatalogStorage, CatalogType, DeclMode, Delegation,
};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, IdentityKey,
};
use krishiv_store::{PolicyConnector, Redirects};
use url::Url;

use crate::iceberg_rest::encode::prefix_is_safe;
use crate::iceberg_rest::{
    DelegationLimits, RestAuth, RestCaller, RestClient, RestConfig, SubjectToken,
};
use crate::location::{RemoteLocationPolicy, ServerLocations};

/// Builds `iceberg-rest` catalogs over Krishiv's own REST client.
#[derive(Debug, Default, Clone, Copy)]
pub struct IcebergRestFactory;

fn key_of(decl: &CatalogDecl, field: &str) -> String {
    format!("krishiv.catalog.{}.{field}", decl.name)
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

/// `option.metricViewsUrl` of `decl`: where the catalog keeps metric views. The catalog's token is sent
/// there, so it is `https` except on this machine, and an error never shows the value.
fn metric_views_url(decl: &CatalogDecl) -> Result<Option<Url>, KrishivError> {
    let Some(value) = decl.options.get("metricViewsUrl") else {
        return Ok(None);
    };
    let refuse = |reason: &str| -> KrishivError {
        KrishivInvalidConfigValue {
            value: "(not shown)".to_owned(),
            key: format!("\"{}\"", key_of(decl, "option.metricViewsUrl")),
            reason: reason.to_owned(),
        }
        .into()
    };
    let url = Url::parse(value).map_err(|_| refuse("it is not a URL"))?;
    let loopback = match url.host() {
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => return Err(refuse("it has no host")),
    };
    if !(url.scheme() == "https" || (url.scheme() == "http" && loopback)) {
        return Err(refuse(
            "it must be an https URL (http only to a loopback address)",
        ));
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(refuse(
            "it must not have a user, a password, a query or a fragment",
        ));
    }
    Ok(Some(url))
}

/// `option.write` of `decl` (default `false`: the catalog's tables are read-only; PR-36c part 2).
fn writes(decl: &CatalogDecl) -> Result<bool, KrishivError> {
    bool_option(decl, "write", false)
}

/// `option.<name>` as `true` / `false` (any case), `default` when absent; anything else is refused.
fn bool_option(decl: &CatalogDecl, name: &str, default: bool) -> Result<bool, KrishivError> {
    match decl.options.get(name).map(|v| v.trim()) {
        None => Ok(default),
        Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
        Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
        Some(v) => Err(KrishivInvalidConfigValue {
            value: format!("'{v}'"),
            key: format!("\"{}\"", key_of(decl, &format!("option.{name}"))),
            reason: "expected true or false".to_owned(),
        }
        .into()),
    }
}

/// `AWS` SigV4 request signing, asked for by `option.signingName`.
fn sigv4_auth(decl: &CatalogDecl, resolve: bool) -> Result<RestAuth, KrishivError> {
    let option = |field: &str| {
        decl.options
            .get(field)
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
    };
    let required = |field: &str| {
        option(field).ok_or_else(|| {
            KrishivError::from(KrishivInvalidConfigValue {
                value: "(not set)".to_owned(),
                key: format!("\"{}\"", key_of(decl, &format!("option.{field}"))),
                reason: "SigV4 request signing needs this option".to_owned(),
            })
        })
    };
    let secret = |field: &str, raw: &str| -> Result<_, KrishivError> {
        let key = key_of(decl, &format!("option.{field}"));
        let reference = krishiv_session::auth::SecretRef::parse(&key, raw, false)?;
        if resolve {
            reference.resolve(&key)
        } else {
            Ok(krishiv_common::secret::SecretString::new("placeholder"))
        }
    };
    let access_key = required("accessKeyId")?;
    let access_key_id = if access_key.starts_with("env:") || access_key.starts_with("file:") {
        if resolve {
            secret("accessKeyId", access_key)?
                .expose_secret()
                .to_owned()
        } else {
            "AKIDPLACEHOLDER".to_owned()
        }
    } else {
        access_key.to_owned()
    };
    Ok(RestAuth::SigV4 {
        region: required("region")?.to_owned(),
        service: required("signingName")?.to_owned(),
        access_key_id,
        secret_access_key: secret("secretAccessKey", required("secretAccessKey")?)?,
        session_token: option("sessionToken")
            .map(|raw| secret("sessionToken", raw))
            .transpose()?,
    })
}

/// The REST authentication `decl` declares, the same for every REST catalog type; secrets are
/// resolved only with `resolve`.
fn rest_auth(
    decl: &CatalogDecl,
    deps: &CatalogDeps,
    resolve: bool,
) -> Result<RestAuth, KrishivError> {
    // SigV4 is chosen by `option.signingName` and replaces every other auth
    // kind, so declaring both is refused rather than silently ignoring one.
    if !matches!(decl.auth, CatalogAuth::None) && decl.options.contains_key("signingName") {
        return Err(KrishivInvalidConfigValue {
            value: "(not shown)".to_owned(),
            key: format!("\"{}\"", key_of(decl, "option.signingName")),
            reason: "cannot be combined with another auth setting".to_owned(),
        }
        .into());
    }
    let endpoint = |e: &str| -> Result<Url, KrishivError> {
        Url::parse(e).map_err(|_| -> KrishivError {
            KrishivInvalidConfigValue {
                value: "(not shown)".to_owned(),
                key: format!("\"{}\"", key_of(decl, "tokenEndpoint")),
                reason: "it is not a URL".to_owned(),
            }
            .into()
        })
    };
    let secret = |r: &krishiv_session::auth::SecretRef, field: &str| {
        if resolve {
            r.resolve(&key_of(decl, field))
        } else {
            Ok(krishiv_common::secret::SecretString::new(""))
        }
    };
    Ok(match &decl.auth {
        CatalogAuth::None if decl.options.contains_key("signingName") => sigv4_auth(decl, resolve)?,
        CatalogAuth::None => RestAuth::None,
        // A token file is read again for every request, so a token its issuer rotates is used at
        // once; it is read here too, so a missing or unreadable file still stops the start.
        CatalogAuth::Token(r @ krishiv_session::auth::SecretRef::File(path)) => {
            secret(r, "token")?;
            let (r, key) = (r.clone(), key_of(decl, "token"));
            // The reason goes to the log and, on a commit, into the user's error: the server's
            // secret path is replaced, the reason (missing, not private, too long) kept.
            let shown = format!("file:{}", path.display());
            RestAuth::Reread(crate::iceberg_rest::TokenSource::new(move || {
                r.resolve(&key)
                    .map_err(|e| e.to_string().replace(&shown, "(the token file)"))
            }))
        }
        CatalogAuth::Token(r) => RestAuth::Token(secret(r, "token")?),
        CatalogAuth::ClientCredentials {
            client_id,
            client_secret,
            token_endpoint,
            scope,
            audience,
        } => RestAuth::ClientCredentials {
            client_id: Some(client_id.clone()),
            client_secret: secret(client_secret, "clientSecret")?,
            token_endpoint: Some(endpoint(token_endpoint)?),
            scope: scope.clone(),
            extra: audience
                .iter()
                .map(|a| ("audience".to_owned(), a.clone()))
                .collect(),
        },
        CatalogAuth::Delegated {
            delegation,
            audience,
            token_endpoint,
            scope,
            actor,
        } => RestAuth::Delegated {
            forward: *delegation == Delegation::Forward,
            audience: audience.clone(),
            token_endpoint: token_endpoint.as_deref().map(endpoint).transpose()?,
            scope: scope.clone(),
            actor: match actor {
                Some(a) => Some((
                    a.client_id.clone(),
                    secret(&a.client_secret, "clientSecret")?,
                )),
                None => None,
            },
            limits: DelegationLimits {
                max_exchanges_per_minute: deps.max_exchanges_per_minute,
                max_distinct_exchanges_per_minute: deps.max_distinct_exchanges_per_minute,
            },
        },
    })
}

/// `option.actAsUser` of `decl` (default `false`): every request names the call's end user in
/// `x-krishiv-act-as-user`, for a catalog (Krishiv Platform's) that takes the server's own token
/// and decides by the user it acts for. Only with `auth = token`: a delegated catalog sends the
/// user's own token instead, and a catalog without a token of the server's would take a bare name.
/// The header carries the principal's name only (no kind, no tenant), and for a `SQL SECURITY
/// DEFINER` view or a materialized-view refresh it is the definer's or owner's name, not the
/// reader's: turn it on only for a catalog that binds each session's user itself, never for a
/// multi-tenant server whose catalog takes bare names. With authentication off (embedded, or a
/// loopback server with no auth, ADR 0046 §6) and in the server's own base session the name sent
/// is the local OS user's (`Principal::local_user`), which nobody authenticated: the catalog must
/// not hold a user of that name it would trust.
fn acts_as_user(decl: &CatalogDecl) -> Result<bool, KrishivError> {
    let on = bool_option(decl, "actAsUser", false)?;
    if on && !matches!(decl.auth, CatalogAuth::Token(_)) {
        return Err(KrishivInvalidConfigValue {
            value: "'true'".to_owned(),
            key: format!("\"{}\"", key_of(decl, "option.actAsUser")),
            reason: "needs auth = token (the server's own token, beside the user's name)"
                .to_owned(),
        }
        .into());
    }
    Ok(on)
}

/// `option.prefix`: the path segments after `v1/`, checked as the server's own `prefix` is.
fn declared_prefix(decl: &CatalogDecl) -> Result<Option<String>, KrishivError> {
    match decl.options.get("prefix") {
        Some(p) if !prefix_is_safe(p) => Err(KrishivInvalidConfigValue {
            value: "(not shown)".to_owned(),
            key: format!("\"{}\"", key_of(decl, "option.prefix")),
            reason: "it is not a relative path of plain segments".to_owned(),
        }
        .into()),
        prefix => Ok(prefix.cloned()),
    }
}

impl IcebergRestFactory {
    /// The client configuration `decl` declares; secrets are resolved only with `resolve`
    /// (startup validation checks the shape without reading them again).
    fn config(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        resolve: bool,
    ) -> Result<RestConfig, KrishivError> {
        writes(decl)?;
        let act_as_user = acts_as_user(decl)?;
        store_options::check_allowed(decl)?;
        let prefix = declared_prefix(decl)?;
        let uri = decl.uri.as_deref().ok_or_else(|| -> KrishivError {
            KrishivInvalidConfigValue {
                value: "''".to_owned(),
                key: format!("\"{}\"", key_of(decl, "uri")),
                reason: "this catalog type needs a uri".to_owned(),
            }
            .into()
        })?;
        let mut config = RestConfig::new(uri)?;
        config.warehouse.clone_from(&decl.warehouse);
        config.prefix = prefix;
        config.auth = rest_auth(decl, deps, resolve)?;
        config.vended_credentials = decl.storage == CatalogStorage::Vended;
        config.act_as_user = act_as_user;
        config.metric_views = metric_views_url(decl)?;
        // The declarations allow `http://` only in embedded mode or with `allowInsecure`.
        config.allow_http = decl.allow_insecure || uri.to_ascii_lowercase().starts_with("http://");
        config.limits.request_timeout = deps.request_timeout;
        config.limits.max_response_bytes =
            usize::try_from(deps.max_response_bytes).unwrap_or(usize::MAX);
        config.egress = Some(
            PolicyConnector::new(
                deps.egress.scope(decl.declared_hosts()),
                Redirects::None,
                deps.proxy.clone(),
            )
            .without_provider_literals(),
        );
        Ok(config)
    }
}

impl IcebergRestFactory {
    /// [`CatalogFactory::build`] with `ttl` as the `loadTable` cache lifetime.
    pub(crate) fn build_with_ttl(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        ttl: std::time::Duration,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Self::build_with(decl, deps, ttl, vended::VendedCache::global())
    }

    /// [`Self::build_with_ttl`] keeping vended answers in `vended` (the process's cache, or a test's own).
    pub(crate) fn build_with(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        ttl: std::time::Duration,
        vended: Arc<vended::VendedCache>,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let config = Self::config(decl, deps, true)?;
        // Embedded use reads local tables too (as reads by path are not confined there); a
        // server reads its own disk for a catalog only under its allowed roots, and only for a
        // catalog read with the server's I/O (`ServerLocations`; else `FileFromRemoteCatalog`).
        let policy: Arc<dyn crate::location::LocationPolicy + Send + Sync> =
            if deps.mode == DeclMode::Embedded {
                Arc::new(table::EmbeddedLocations::default())
            } else if decl.storage == CatalogStorage::AllowedPrefixes {
                Arc::new(ServerLocations::new(deps.local_roots.clone()))
            } else {
                Arc::new(RemoteLocationPolicy::default())
            };
        // A catalog acting for the call's user answers per user, as a delegated one does: the
        // metadata cache is kept per identity key.
        let per_user = config.act_as_user || matches!(decl.auth, CatalogAuth::Delegated { .. });
        let client = RestClient::new(decl.name.clone(), config, policy)?;
        Ok(Arc::new(RestCatalog::new(
            decl,
            per_user,
            Arc::new(client),
            ttl,
            writes(decl)?,
            vended,
        )))
    }
}

impl CatalogFactory for IcebergRestFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::IcebergRest
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        Self::config(decl, deps, false)?.validate()
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Self::build_with_ttl(decl, deps, table::METADATA_TTL)
    }
}

fn quoted(part: &str) -> String {
    format!("`{}`", part.replace('`', "``"))
}

/// The identity key as the REST token source keys on it: every part length-prefixed, so no two
/// keys encode alike.
fn encode_identity(key: &IdentityKey) -> String {
    let mut out = String::new();
    for part in [
        Some(key.catalog.as_str()),
        key.principal_id.as_deref(),
        key.tenant.as_deref(),
        key.delegated_by.as_deref(),
    ] {
        match part {
            None => out.push('-'),
            Some(p) => out.push_str(&format!("{}:{p}", p.len())),
        }
    }
    out
}

/// The REST client's view of `caller` (T067 §3.2): the server for a caller without a principal.
pub(crate) fn rest_caller(caller: &CatalogCaller) -> RestCaller {
    let (Some(_), Some(limit_key)) = (&caller.identity.principal_id, &caller.identity.limit_key)
    else {
        return RestCaller::server();
    };
    let subject = caller.credential.as_ref().map(|c| {
        SubjectToken::new(
            c.token().clone(),
            c.kind() == CredentialKind::SignedAssertion,
            c.claims().audiences.clone(),
            c.claims_fingerprint(),
            c.expires_at(),
        )
    });
    let user = RestCaller::user(
        encode_identity(&caller.identity),
        limit_key.clone(),
        caller.identity.delegated_by.clone(),
        caller.authenticated_with(),
        subject,
    )
    .with_actor(caller.identity.actor.clone());
    match &caller.identity.name {
        Some(name) => user.with_act_as_user(name.clone()),
        None => user,
    }
}

/// What the entry holding a new table's name says about whose create made it.
#[cfg(any(feature = "hive-session", feature = "glue-session"))]
enum CreatedEntry {
    /// This create made it, though others may have committed since.
    Ours,
    /// Another table has the name: this create did not happen.
    Theirs,
    /// Committed to since it was made, with nothing to say by whom.
    Unprovable,
}

/// Judges the entry (its parameters read by `parameter`) after a create of `location`, the first metadata file of the
/// table `uuid`, got no usable answer. Two later commits move the file out of both location parameters, so the table's
/// UUID decides then.
#[cfg(any(feature = "hive-session", feature = "glue-session"))]
fn created_entry<'a>(
    parameter: impl Fn(&str) -> Option<&'a str>,
    location: &str,
    uuid: &str,
) -> CreatedEntry {
    let previous = parameter("previous_metadata_location");
    if parameter("metadata_location") == Some(location) || previous == Some(location) {
        return CreatedEntry::Ours;
    }
    match parameter("uuid") {
        Some(held) if held.eq_ignore_ascii_case(uuid) => CreatedEntry::Ours,
        None if previous.is_some() => CreatedEntry::Unprovable,
        Some(_) | None => CreatedEntry::Theirs,
    }
}

#[cfg(any(feature = "hive-session", feature = "glue-session"))]
mod file_scan;
#[cfg(feature = "glue-session")]
mod glue;
#[cfg(feature = "glue-session")]
mod glue_commit;
#[cfg(all(test, feature = "glue-session"))]
mod glue_commit_tests;
#[cfg(feature = "glue-session")]
mod glue_ddl;
#[cfg(all(test, feature = "glue-session"))]
mod glue_ddl_tests;
#[cfg(all(test, feature = "glue-session"))]
mod glue_write_tests;
mod hadoop;
mod hadoop_commit;
#[cfg(test)]
#[cfg(unix)]
mod hadoop_commit_tests;
#[cfg(test)]
#[cfg(unix)]
mod hadoop_spark_tests;
#[cfg(feature = "hive-session")]
mod hive;
#[cfg(feature = "hive-session")]
mod hive_commit;
#[cfg(all(test, feature = "hive-session"))]
mod hive_commit_tests;
#[cfg(feature = "hive-session")]
mod hive_ddl;
#[cfg(all(test, feature = "hive-session"))]
mod hive_ddl_tests;
#[cfg(all(test, feature = "hive-session"))]
mod hive_write_tests;
#[cfg(any(feature = "hive-session", feature = "glue-session", feature = "sqlite"))]
mod iceberg_ddl;
mod local_iceberg;
#[cfg(any(feature = "hive-session", feature = "glue-session"))]
mod metastore;
#[cfg(any(feature = "hive-session", feature = "glue-session"))]
mod metastore_ddl;
mod metric_views;
mod path_commit;
mod path_objects;
mod path_tables;
mod rest_views;
#[cfg(feature = "sqlite")]
mod sql;
#[cfg(feature = "sqlite")]
mod sql_commit;
#[cfg(feature = "sqlite")]
mod sql_ddl;
#[cfg(feature = "sqlite")]
mod sql_views;
mod store_options;
mod table;
#[cfg(any(feature = "hive-session", feature = "glue-session"))]
mod text_table;
#[cfg(feature = "unity-session")]
mod unity;
#[cfg(feature = "unity-session")]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the commit loop asks a catalog in the next step of #1665"
    )
)]
mod unity_commit;
#[cfg(all(test, feature = "unity-session"))]
mod unity_commit_tests;
#[cfg(feature = "unity-session")]
mod unity_iceberg;
#[cfg(feature = "unity-session")]
mod unity_scan;
#[cfg(feature = "unity-session")]
mod unity_vended;
mod vended;

#[cfg(feature = "glue-session")]
pub use glue::GlueFactory;
pub use hadoop::IcebergHadoopFactory;
#[cfg(feature = "hive-session")]
pub use hive::HiveFactory;
#[cfg(feature = "sqlite")]
pub use sql::IcebergSqlFactory;
pub(crate) use table::RestCatalog;
#[cfg(feature = "unity-session")]
pub use unity::UnityFactory;

#[cfg(all(test, unix))]
mod act_as_tests;
#[cfg(test)]
mod alter_tests;
#[cfg(test)]
mod call_tests;
#[cfg(test)]
mod commit_events_tests;
#[cfg(test)]
mod compute_table_stats_tests;
#[cfg(test)]
mod conflict_tests;
#[cfg(test)]
mod convert_equality_deletes_tests;
#[cfg(test)]
mod ctas_tests;
#[cfg(test)]
mod ddl_tests;
#[cfg(test)]
mod default_tests;
#[cfg(all(test, any(feature = "unity-session", feature = "hive-session")))]
mod delta_test_tables;
#[cfg(test)]
mod describe_tests;
#[cfg(test)]
mod dml_tests;
#[cfg(all(test, feature = "glue-session"))]
mod glue_tests;
#[cfg(test)]
#[cfg(unix)]
mod hadoop_tests;
#[cfg(all(test, feature = "hive-session"))]
mod hive_partition_tests;
#[cfg(all(test, feature = "hive-session"))]
mod hive_tests;
#[cfg(all(test, feature = "hive-session"))]
mod hive_text_partition_tests;
#[cfg(all(test, feature = "hive-session"))]
mod hive_view_tests;
#[cfg(test)]
mod interop_tests;
#[cfg(test)]
#[cfg(all(unix, any(feature = "hive-session", feature = "glue-session")))]
mod merge_tests;
#[cfg(all(test, any(feature = "hive-session", feature = "glue-session")))]
mod metastore_test_tables;
#[cfg(all(test, unix))]
mod metric_views_tests;
#[cfg(test)]
#[cfg(unix)]
mod path_commit_tests;
#[cfg(test)]
#[cfg(unix)]
mod path_objects_tests;
#[cfg(test)]
#[cfg(unix)]
mod path_tables_tests;
#[cfg(test)]
mod pipeline_tests;
#[cfg(test)]
mod read_tests;
#[cfg(test)]
mod register_tests;
#[cfg(test)]
mod replace_tests;
#[cfg(test)]
mod rewrite_curve_tests;
#[cfg(test)]
mod rewrite_partial_tests;
#[cfg(test)]
mod rewrite_position_deletes_tests;
#[cfg(test)]
mod rewrite_sort_tests;
#[cfg(test)]
#[cfg(all(unix, feature = "sqlite"))]
mod sql_ddl_tests;
#[cfg(test)]
#[cfg(all(unix, feature = "sqlite"))]
mod sql_merge_tests;
#[cfg(test)]
#[cfg(all(unix, feature = "sqlite"))]
mod sql_tests;
#[cfg(test)]
#[cfg(all(unix, feature = "sqlite"))]
mod sql_write_tests;
#[cfg(test)]
mod store_options_tests;
#[cfg(test)]
mod tests;
#[cfg(all(test, feature = "unity-session"))]
mod unity_ddl_tests;
#[cfg(all(test, feature = "unity-session"))]
mod unity_iceberg_tests;
#[cfg(all(test, feature = "unity-session"))]
mod unity_read_tests;
#[cfg(all(test, feature = "unity-session"))]
mod unity_tests;
#[cfg(all(test, feature = "unity-session"))]
mod unity_vended_read_tests;
#[cfg(all(test, feature = "unity-session"))]
mod unity_vended_tests;
#[cfg(all(test, feature = "unity-session"))]
mod unity_write_tests;
#[cfg(test)]
mod vended_read_tests;
#[cfg(test)]
mod vended_write_tests;
#[cfg(test)]
#[cfg(all(unix, feature = "sqlite"))]
mod view_session_tests;
#[cfg(test)]
mod view_tests;
#[cfg(test)]
#[cfg(all(unix, feature = "sqlite"))]
mod view_write_session_tests;
#[cfg(test)]
#[cfg(unix)]
mod view_write_tests;
#[cfg(test)]
mod write_tests;
