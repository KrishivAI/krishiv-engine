// SPDX-License-Identifier: Apache-2.0
//! [`GlueFactory`], the session registry's `glue` factory (features `session` and `glue`, together
//! `glue-session`; design `0.4-hms-glue.md` §2): a [`GlueCatalog`] per declared catalog, every
//! request on the egress policy client scoped to the declared `endpoint`'s host.
//!
//! The declaration: `option.region` (required), `option.endpoint` (a VPC endpoint or a test
//! server; `http://` only with `allowInsecure`), `option.catalogId`, and optionally the static keys
//! `option.accessKeyId`, `option.secretAccessKey`, `option.sessionToken`. The secret key and the
//! session token are references (`env:NAME`, `file:/path`), resolved when the catalog is built,
//! as the REST `token` is; the key id may be written as it is. A declaration without
//! keys signs with the credentials of the process ([`AwsCredentialChain`]: environment variables, a
//! web identity token, a container or instance role). `option.write = true` gives the catalog's Iceberg
//! tables a [`GluePointerStore`] (`option.glue.skip-archive`, true/false, default true).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_common::secret::SecretString;
use krishiv_connectors_iceberg::PointerStore;
use krishiv_session::auth::SecretRef;
use krishiv_session::catalog_decl::{
    CatalogAuth, CatalogDecl, CatalogStorage, CatalogType, DeclMode,
};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogDeps, CatalogFactory};
use krishiv_store::{AwsCredentialChain, AwsKeys, PolicyConnector, Redirects, SharedHttpClients};
use url::Url;

use super::glue_commit::{GluePointerStore, GlueWriteSettings};
use super::metastore::{
    Metastore, MetastoreDeclared, MetastoreFormat, MetastoreTable, Partitioning,
};
use super::table::{EmbeddedLocations, METADATA_TTL};
use super::{bool_option, key_of, text_table, unsupported, writes};
use crate::glue::{GlueCatalog, GlueConfig, GlueCredentials, GlueFormat, GlueTable};
use crate::location::{LocationPolicy, RemoteLocationPolicy, ServerLocations};
use crate::partition::CatalogPartition;
use crate::view::MetastoreObject;

/// Builds `glue` catalogs over Krishiv's Glue client.
#[derive(Debug, Default, Clone, Copy)]
pub struct GlueFactory;

fn invalid(decl: &CatalogDecl, field: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: "(not shown)".to_owned(),
        key: format!("\"{}\"", key_of(decl, field)),
        reason: reason.to_owned(),
    }
    .into()
}

/// The AWS credentials of this process for `decl`; nothing is asked for before the first request.
fn process_credentials(
    decl: &CatalogDecl,
    region: &str,
    clients: &SharedHttpClients,
) -> Result<AwsCredentialChain, KrishivError> {
    let settings = format!(
        "(`{}` and `{}`, or the AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY environment variables)",
        key_of(decl, "option.accessKeyId"),
        key_of(decl, "option.secretAccessKey")
    );
    AwsCredentialChain::from_env(region, "glue", &settings, Some(clients)).map_err(|e| {
        tracing::warn!(target: "krishiv::catalog", catalog = %decl.name, error = %e, "the AWS credentials of the process cannot be used");
        invalid(
            decl,
            "option.accessKeyId",
            "it is not set, and the AWS_* environment variables of the process do not form a credential",
        )
    })
}

impl GlueFactory {
    /// The client configuration `decl` declares; secrets are resolved only with `resolve`.
    fn config(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        resolve: bool,
    ) -> Result<GlueConfig, KrishivError> {
        if decl.auth != CatalogAuth::None {
            // Glue requests are signed with AWS keys; a bearer token has nowhere to go.
            return Err(unsupported(format!(
                "auth other than none for the AWS Glue catalog `{}` (it signs with option.accessKeyId and \
                 option.secretAccessKey, or the AWS credentials of the process)",
                decl.name
            )));
        }
        let option = |field: &str| decl.options.get(field).map(|v| v.trim());
        let region = option("region")
            .ok_or_else(|| invalid(decl, "option.region", "this catalog type needs a region"))?;
        let reference = |field: &str| -> Result<Option<SecretRef>, KrishivError> {
            option(field)
                .map(|raw| SecretRef::parse(&key_of(decl, &format!("option.{field}")), raw, false))
                .transpose()
        };
        let resolved = |r: &SecretRef, field: &str| -> Result<SecretString, KrishivError> {
            if resolve {
                r.resolve(&key_of(decl, &format!("option.{field}")))
            } else {
                Ok(SecretString::new("placeholder"))
            }
        };
        let connector = || {
            PolicyConnector::new(
                deps.egress.scope(decl.declared_hosts()),
                Redirects::None,
                deps.proxy.clone(),
            )
        };
        let token = reference("sessionToken")?;
        let credentials = match (option("accessKeyId"), reference("secretAccessKey")?) {
            (Some(key_id), Some(secret)) => {
                // The key id is not secret, but may be kept beside the secret key and referenced the
                // same way.
                let access_key_id = if key_id.starts_with("env:") || key_id.starts_with("file:") {
                    let r = SecretRef::parse(&key_of(decl, "option.accessKeyId"), key_id, false)?;
                    if resolve {
                        resolved(&r, "accessKeyId")?.expose_secret().to_owned()
                    } else {
                        "AKIDPLACEHOLDER".to_owned()
                    }
                } else {
                    key_id.to_owned()
                };
                GlueCredentials::Static(AwsKeys {
                    access_key_id,
                    secret_access_key: resolved(&secret, "secretAccessKey")?,
                    session_token: token.map(|r| resolved(&r, "sessionToken")).transpose()?,
                })
            }
            (None, None) if token.is_none() => {
                if resolve {
                    // Unlike Glue's own client, this one may reach the metadata addresses of a
                    // container or an instance.
                    let clients = SharedHttpClients::with_egress(connector());
                    GlueCredentials::Chain(process_credentials(decl, region, &clients)?)
                } else {
                    GlueCredentials::Static(AwsKeys {
                        access_key_id: "AKIDPLACEHOLDER".to_owned(),
                        secret_access_key: SecretString::new("placeholder"),
                        session_token: None,
                    })
                }
            }
            _ => {
                return Err(invalid(
                    decl,
                    "option.accessKeyId",
                    "set both option.accessKeyId and option.secretAccessKey (option.sessionToken goes with \
                     them), or none of the three to use the AWS credentials of the process",
                ));
            }
        };
        let mut config = GlueConfig::with_credentials(region, credentials)?;
        config.catalog_id = option("catalogId").map(str::to_owned);
        if let Some(endpoint) = option("endpoint") {
            config.endpoint = Url::parse(endpoint)
                .map_err(|_| invalid(decl, "option.endpoint", "it is not a URL"))?;
            // `http://` only in embedded mode or with `allowInsecure` (the declaration parse refuses
            // it in server mode first; this holds for a declaration built any other way).
            let is_http = endpoint.to_ascii_lowercase().starts_with("http://");
            if is_http && deps.mode != DeclMode::Embedded && !decl.allow_insecure {
                return Err(invalid(
                    decl,
                    "option.endpoint",
                    "an http:// Glue endpoint needs allowInsecure = true in server mode",
                ));
            }
            config.allow_http = is_http;
        }
        config.limits.request_timeout = deps.request_timeout;
        config.limits.max_response_bytes =
            usize::try_from(deps.max_response_bytes).unwrap_or(usize::MAX);
        config.egress = Some(connector().without_provider_literals());
        config.validate()?;
        Ok(config)
    }

    /// How the catalog writes: `None` unless `option.write = true` (design `0.4-hms-glue.md` §5).
    /// `option.glue.skip-archive` is Java's `glue.skip-archive` (default true).
    fn write_settings(decl: &CatalogDecl) -> Result<Option<Arc<GlueWriteSettings>>, KrishivError> {
        let skip_archive = bool_option(decl, "glue.skip-archive", true)?;
        if !writes(decl)? {
            return Ok(None);
        }
        Ok(Some(Arc::new(GlueWriteSettings { skip_archive })))
    }

    /// [`CatalogFactory::build`] with `ttl` as the table cache lifetime.
    pub(crate) fn build_with_ttl(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        ttl: Duration,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let config = Self::config(decl, deps, true)?;
        let writes = Self::write_settings(decl)?;
        // As for the REST catalogs: only embedded use reads its own disk.
        let policy: Arc<dyn LocationPolicy + Send + Sync> = if deps.mode == DeclMode::Embedded {
            Arc::new(EmbeddedLocations::default())
        } else if decl.storage == CatalogStorage::AllowedPrefixes {
            Arc::new(ServerLocations::new(deps.local_roots.clone()))
        } else {
            Arc::new(RemoteLocationPolicy::default())
        };
        let store = GlueStore {
            name: decl.name.clone(),
            catalog: GlueCatalog::new(decl.name.clone(), config, Arc::clone(&policy))?,
            policy,
            writes,
            warehouse: decl.warehouse.clone(),
        };
        Ok(Arc::new(MetastoreDeclared::new(
            decl.name.clone(),
            store,
            ttl,
        )))
    }
}

impl CatalogFactory for GlueFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Glue
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        Self::write_settings(decl)?;
        Self::config(decl, deps, false).map(|_| ())
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Self::build_with_ttl(decl, deps, METADATA_TTL)
    }
}

/// Who knows the partitions of a table with these properties.
fn partitioning(properties: &BTreeMap<String, String>) -> Partitioning {
    let property = |key: &str| {
        properties
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.as_str())
    };
    Partitioning::of(
        property("spark.sql.sources.provider"),
        property("spark.sql.partitionProvider"),
    )
}

/// The Glue client as a [`Metastore`].
#[derive(Clone)]
pub(super) struct GlueStore {
    pub(super) name: String,
    pub(super) catalog: GlueCatalog,
    pub(super) policy: Arc<dyn LocationPolicy + Send + Sync>,
    /// `Some` with `option.write = true`.
    pub(super) writes: Option<Arc<GlueWriteSettings>>,
    /// The declaration's `warehouse`: where tables go when their database has no folder.
    pub(super) warehouse: Option<String>,
}

impl std::fmt::Debug for GlueStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlueStore")
            .field("catalog", &self.catalog)
            .finish_non_exhaustive()
    }
}

/// What Glue says of a table, as the shared reader takes it.
fn table_of(mut t: GlueTable) -> MetastoreTable {
    let text = (t.format == GlueFormat::Text)
        .then(|| {
            text_table::TextTable::of(
                t.input_format.as_deref(),
                t.serde.as_deref(),
                &t.serde_parameters,
                &t.properties,
            )
        })
        .flatten();
    if let Some(text) = &text {
        text_table::apply_serde(&mut t.meta, &t.partition_columns, text);
    }
    MetastoreTable {
        text,
        partitioning: partitioning(&t.properties),
        meta: t.meta,
        format: match t.format {
            GlueFormat::Iceberg => MetastoreFormat::Iceberg,
            GlueFormat::Delta => MetastoreFormat::Delta,
            GlueFormat::Parquet => MetastoreFormat::Parquet,
            GlueFormat::Orc => MetastoreFormat::Orc,
            GlueFormat::Csv => MetastoreFormat::Csv,
            GlueFormat::Text => MetastoreFormat::Text,
        },
        location: t.location,
        partition_columns: t.partition_columns,
    }
}

impl Metastore for GlueStore {
    const SOURCE: &'static str = "AWS Glue";

    fn load(&self, database: &str, table: &str) -> Result<Option<MetastoreTable>, KrishivError> {
        Ok(self.catalog.load(database, table)?.map(table_of))
    }

    fn object(
        &self,
        database: &str,
        name: &str,
    ) -> Result<Option<MetastoreObject<MetastoreTable>>, KrishivError> {
        let found = self.catalog.load_object(database, name)?;
        Ok(found.map(|object| match object {
            MetastoreObject::Table(t) => MetastoreObject::Table(t.map(table_of)),
            MetastoreObject::View(v) => MetastoreObject::View(v),
        }))
    }

    fn partitions(
        &self,
        database: &str,
        table: &str,
        of: &MetastoreTable,
        max: usize,
    ) -> Result<Vec<CatalogPartition>, KrishivError> {
        self.catalog
            .load_partitions(database, table, of.partition_columns.len(), max)
    }

    fn databases(&self) -> Result<Vec<String>, KrishivError> {
        self.catalog.list_databases()
    }

    fn tables(&self, database: &str) -> Result<Vec<String>, KrishivError> {
        self.catalog.list_tables(database)
    }

    fn pointer_store(
        &self,
        database: &str,
        table: &str,
        relation: &str,
        on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Arc<dyn PointerStore>> {
        let settings = Arc::clone(self.writes.as_ref()?);
        Some(Arc::new(GluePointerStore::new(
            self.catalog.clone(),
            database.to_owned(),
            table.to_owned(),
            relation.to_owned(),
            settings,
            Arc::clone(&self.policy),
            on_swapped,
        )))
    }
}
