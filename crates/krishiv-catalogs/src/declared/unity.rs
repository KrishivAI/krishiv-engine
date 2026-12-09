// SPDX-License-Identifier: Apache-2.0
//! [`UnityFactory`], the session registry's `unity` factory (features `session` and `unity`;
//! design `0.4-unity.md` §2, §3): a [`UnityCatalog`] per declared catalog, serving the UC catalog
//! of the declared name, each call made for the session's caller.
//!
//! A scan opens what `unity_scan.rs` says it can; `storage = vended` (UC-3) reads with the
//! table's `temporary-table-credentials` (`unity_vended.rs`), asked for at the first open; `REFRESH
//! TABLE` drops them. With `option.write = true` (UC-6, default `false`) an `EXTERNAL` Delta table
//! opened as a write target writes, with a `READ_WRITE` answer under `storage = vended`. Error classes stay the client's `KRISHIV_CATALOG_*` until goldens from Spark
//! with Unity Catalog's connector say otherwise.

use std::sync::Arc;

use krishiv_common::error::{KrishivCatalogFailure, KrishivError, KrishivInvalidConfigValue};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableIdent, TableMeta};
use krishiv_session::catalog_decl::{
    CatalogAuth, CatalogDecl, CatalogStorage, CatalogType, DeclMode,
};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, IdentityKey, LoadedDeclared,
};
use krishiv_store::{PolicyConnector, Redirects};

use super::unity_scan::UnityScan;
use super::unity_vended::UnityRefetch;
use super::vended::{Instance, VendedCache, VendedOp, VendedRead};
use super::{
    key_of, quoted, rest_auth, rest_caller, table::EmbeddedLocations, unsupported, writes,
};
use crate::location::{LocationPolicy, RemoteLocationPolicy};
use crate::unity::{UnityCatalog, UnityConfig, UnityTable};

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
        // `warehouse` is accepted and ignored, as Spark's `UCSingleCatalog` (v0.7.0) never reads it: the UC catalog
        // is the declared name.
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
        writes(decl)?;
        Self::config(decl, deps, false)?.validate()
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Self::build_with(decl, deps, VendedCache::global())
    }
}

impl UnityFactory {
    /// [`CatalogFactory::build`] keeping vended answers in `vended` (the process's cache, or a test's own).
    pub(crate) fn build_with(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        vended: Arc<VendedCache>,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let config = Self::config(decl, deps, true)?;
        // As for the Iceberg REST catalogs: only embedded use reads its own disk.
        let policy: Arc<dyn LocationPolicy + Send + Sync> = if deps.mode == DeclMode::Embedded {
            Arc::new(EmbeddedLocations::default())
        } else {
            Arc::new(RemoteLocationPolicy::default())
        };
        let owner = Instance::register(&vended);
        Ok(Arc::new(UnityDeclared {
            name: decl.name.clone(),
            catalog: UnityCatalog::new(decl.name.clone(), config, policy)?,
            storage: decl.storage,
            delegated: matches!(decl.auth, CatalogAuth::Delegated { .. }),
            writes: writes(decl)?,
            vended,
            instance: owner,
        }))
    }
}

/// One declared Unity catalog. No table is cached: every call asks the server (vended answers are, §4.3).
#[derive(Debug)]
struct UnityDeclared {
    name: String,
    catalog: UnityCatalog,
    storage: CatalogStorage,
    delegated: bool,
    /// `option.write = true` (UC-6): an `EXTERNAL` Delta table opened as a write target writes.
    writes: bool,
    /// The vended answers (one cache per process), keyed with `instance`.
    vended: Arc<VendedCache>,
    /// This catalog's part of every vended key; retired from the cache when the catalog drops.
    instance: Arc<Instance>,
}

impl UnityDeclared {
    /// The vended access of `table` for `caller` and `op` (`None` for `allowed-prefixes`). Nothing is fetched here.
    fn vended_access(
        &self,
        caller: &CatalogCaller,
        schema: &str,
        relation: &str,
        table: &UnityTable,
        op: VendedOp,
    ) -> Option<VendedRead> {
        (self.storage == CatalogStorage::Vended).then(|| {
            // Per caller on a delegated catalog, per catalog otherwise (as Iceberg REST's, §3.5).
            let identity = if self.delegated {
                caller.identity.clone()
            } else {
                IdentityKey::server(self.name.clone())
            };
            VendedRead {
                cache: Arc::clone(&self.vended),
                key: (
                    self.instance.id,
                    identity,
                    vec![schema.to_owned()],
                    table.meta.ident.name.clone(),
                    op,
                ),
                identity: caller.identity.clone(),
                delegated: self.delegated,
                refetch: Arc::new(UnityRefetch {
                    client: Arc::clone(self.catalog.client()),
                    caller: rest_caller(caller),
                    table_id: table.table_id.clone(),
                    op,
                    managed: table
                        .table_type
                        .as_deref()
                        .is_some_and(|t| t.eq_ignore_ascii_case("MANAGED")),
                    schema: schema.to_owned(),
                    name: table.meta.ident.name.clone(),
                    catalog: self.name.clone(),
                    relation: relation.to_owned(),
                    location: table.location.clone(),
                }),
            }
        })
    }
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
    fn invalidate(&self, _caller: &CatalogCaller, id: &TableIdent) {
        // The vended key spells the schema and name as UC was asked (folded unless the session is case sensitive,
        // which `invalidate` is not told): both spellings are dropped. Nothing else is cached here.
        for case_sensitive in [true, false] {
            let namespace: Vec<String> = id
                .namespace
                .iter()
                .map(|p| folded(p, case_sensitive))
                .collect();
            self.vended.drop_table(
                self.instance.id,
                &namespace,
                &folded(&id.name, case_sensitive),
            );
        }
    }

    fn refresh<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            self.invalidate(caller, id);
            // The trait carries no name form, so the reload folds the name: on a case-sensitive session the answer
            // says whether the folded name exists, not the name as written. The cache is right either way, since
            // `invalidate` dropped both spellings (review 7ab36697b nit).
            let form = NameForm {
                case_sensitive: false,
                qualified: true,
                temporary_only: false,
            };
            Ok(self.load_table(caller, id, None, form).await?.is_some())
        })
    }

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
            let asked = schema.clone();
            let loaded = self
                .blocking(relation.clone(), move |c| c.load_as(&who, &asked, &table))
                .await?;
            Ok(loaded.map(|table| {
                let meta = table.meta.clone();
                let vended = self.vended_access(caller, &schema, &relation, &table, VendedOp::Read);
                // READ_WRITE is asked for only when the table is opened as a write target (§4.2, §5).
                let vended_write = if self.writes {
                    self.vended_access(caller, &schema, &relation, &table, VendedOp::ReadWrite)
                } else {
                    None
                };
                LoadedDeclared::new(
                    meta,
                    Some(Arc::new(UnityScan {
                        relation,
                        table,
                        vended,
                        vended_write,
                        writes: self.writes,
                        held: std::sync::Mutex::default(),
                    })),
                )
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
