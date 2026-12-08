// SPDX-License-Identifier: Apache-2.0
//! [`UnityFactory`], the session registry's `unity` factory (features `session` and `unity`;
//! design `0.4-unity.md` §2, §3): a [`UnityCatalog`] per declared catalog, serving the UC catalog
//! of the declared name, each call made for the session's caller.
//!
//! A scan opens what `unity_scan.rs` says it can; `storage = vended` (UC-3) is refused at
//! startup. Error classes stay the client's `KRISHIV_CATALOG_*` until goldens
//! from Spark with Unity Catalog's connector say otherwise.

use std::sync::Arc;

use krishiv_common::error::{KrishivCatalogFailure, KrishivError, KrishivInvalidConfigValue};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableIdent, TableMeta};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogStorage, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, LoadedDeclared,
};
use krishiv_store::{PolicyConnector, Redirects};

use super::unity_scan::UnityScan;
use super::{key_of, quoted, rest_auth, rest_caller, table::EmbeddedLocations, unsupported};
use crate::location::{LocationPolicy, RemoteLocationPolicy};
use crate::unity::{UnityCatalog, UnityConfig};

/// Builds `unity` catalogs over Krishiv's Unity Catalog client.
#[derive(Debug, Default, Clone, Copy)]
pub struct UnityFactory;

fn invalid(decl: &CatalogDecl, field: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: "(not shown)".to_owned(),
        key: format!("\"{}\"", key_of(decl, field)),
        reason: reason.to_owned(),
    }
    .into()
}

impl UnityFactory {
    /// The client configuration `decl` declares; secrets are resolved only with `resolve`.
    fn config(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        resolve: bool,
    ) -> Result<UnityConfig, KrishivError> {
        if decl.warehouse.is_some() {
            return Err(invalid(
                decl,
                "warehouse",
                "a unity catalog serves the Unity Catalog catalog of its own name",
            ));
        }
        if decl.storage == CatalogStorage::Vended {
            return Err(unsupported(format!(
                "storage = vended for the Unity catalog `{}` (set storage = allowed-prefixes)",
                decl.name
            )));
        }
        let uri = decl
            .uri
            .as_deref()
            .ok_or_else(|| invalid(decl, "uri", "this catalog type needs a uri"))?;
        let mut config = UnityConfig::new(uri, &decl.name)?;
        config.auth = rest_auth(decl, deps, resolve)?;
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

impl CatalogFactory for UnityFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Unity
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        Self::config(decl, deps, false)?.validate()
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let config = Self::config(decl, deps, true)?;
        // As for the Iceberg REST catalogs: only embedded use reads its own disk.
        let policy: Arc<dyn LocationPolicy + Send + Sync> = if deps.mode == DeclMode::Embedded {
            Arc::new(EmbeddedLocations::default())
        } else {
            Arc::new(RemoteLocationPolicy::default())
        };
        Ok(Arc::new(UnityDeclared {
            name: decl.name.clone(),
            catalog: UnityCatalog::new(decl.name.clone(), config, policy)?,
        }))
    }
}

/// One declared Unity catalog. Nothing is cached: every call asks the server.
#[derive(Debug)]
struct UnityDeclared {
    name: String,
    catalog: UnityCatalog,
}

impl UnityDeclared {
    /// `call` on the blocking pool.
    async fn blocking<T: Send + 'static>(
        &self,
        relation: String,
        call: impl FnOnce(UnityCatalog) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let catalog = self.catalog.clone();
        tokio::task::spawn_blocking(move || call(catalog))
            .await
            .map_err(|_| -> KrishivError {
                // The panic text stays out of the user's error.
                KrishivCatalogFailure {
                    catalog: quoted(&self.name),
                    relation_name: relation,
                    reason: "the call did not finish".to_owned(),
                }
                .into()
            })?
    }
}

/// A name as UC is asked for it: folded unless the session is case sensitive.
fn folded(part: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        part.to_owned()
    } else {
        part.to_lowercase()
    }
}

impl CallerCatalog for UnityDeclared {
    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, version, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            // No temporary relation lives here, and a UC table has exactly one schema.
            let [schema] = id.namespace.as_slice() else {
                return Ok(None);
            };
            if form.temporary_only {
                return Ok(None);
            }
            if version.is_some() {
                return Err(unsupported(format!(
                    "time travel on the Unity catalog `{}`",
                    self.name
                )));
            }
            let schema = folded(schema, form.case_sensitive);
            let table = folded(&id.name, form.case_sensitive);
            let relation = format!(
                "{}.{}.{}",
                quoted(&self.name),
                quoted(&schema),
                quoted(&table)
            );
            let who = rest_caller(caller);
            let loaded = self
                .blocking(relation.clone(), move |c| c.load_as(&who, &schema, &table))
                .await?;
            Ok(loaded.map(|table| {
                let meta = table.meta.clone();
                LoadedDeclared::new(meta, Some(Arc::new(UnityScan { relation, table })))
            }))
        })
    }

    fn list_namespaces<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        Box::pin(async move {
            if parent.len() > 1 {
                return Ok(None);
            }
            let who = rest_caller(caller);
            let schemas = self
                .blocking(quoted(&self.name), move |c| {
                    c.client().list_schemas_as(&who)
                })
                .await?;
            Ok(match parent.first() {
                None => Some(schemas.into_iter().map(|s| vec![s]).collect()),
                // A schema holds no further namespace.
                Some(p) => schemas
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case(p))
                    .then(Vec::new),
            })
        })
    }

    fn list_tables<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async move {
            let [schema] = namespace else {
                return Ok(None);
            };
            let (who, schema) = (rest_caller(caller), schema.clone());
            let relation = format!("{}.{}", quoted(&self.name), quoted(&schema));
            self.blocking(relation, move |c| c.client().find_tables_as(&who, &schema))
                .await
        })
    }
}
