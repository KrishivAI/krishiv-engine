// SPDX-License-Identifier: Apache-2.0
//! [`UnityFactory`], the session registry's `unity` factory (features `session` and `unity`;
//! design `0.4-unity.md` §2, §3): a [`UnityCatalog`] per declared catalog, serving the UC catalog
//! of the declared name, each call made for the session's caller.
//!
//! An Iceberg table (`data_source_format = ICEBERG`) is read through Unity Catalog's Iceberg REST endpoint
//! (`unity_iceberg.rs`), read-only; time travel works on those only.
//! A scan of any other table opens what `unity_scan.rs` says it can; `storage = vended` (UC-3) reads with the
//! table's `temporary-table-credentials` (`unity_vended.rs`), asked for at the first open; `REFRESH
//! TABLE` drops them. With `option.write = true` (UC-6, default `false`) an `EXTERNAL` Delta table
//! opened as a write target (`INSERT INTO`) writes, with a `READ_WRITE` answer under `storage = vended`. Error classes stay the client's `KRISHIV_CATALOG_*` until goldens from Spark
//! with Unity Catalog's connector say otherwise.

use std::sync::Arc;

use krishiv_common::error::{KrishivCatalogFailure, KrishivError, KrishivInvalidConfigValue};
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableIdent, TableMeta, pin_without_time_travel};
use krishiv_plan::analyzer::{CreateMode, NamespaceInfo, TableInfo};
use krishiv_session::catalog_decl::{
    CatalogAuth, CatalogDecl, CatalogStorage, CatalogType, DeclMode,
};
use krishiv_session::catalog_registry::{
    CallerCatalog, CallerWrite, CatalogCaller, CatalogDeps, CatalogFactory, LoadedDeclared,
    ScanInputs,
};
use krishiv_store::{PolicyConnector, Redirects};
use std::sync::atomic::{AtomicU64, Ordering};

use super::iceberg_read::candidates;
use super::table::RestCatalog;
use super::unity_scan::UnityScan;
use super::unity_vended::UnityRefetch;
use super::vended::{Instance, VendedCache, VendedOp, VendedRead, cache_identity};
use super::{
    key_of, quoted, rest_auth, rest_caller, table::EmbeddedLocations, unsupported, writes,
};
use crate::location::{LocationPolicy, RemoteLocationPolicy};
use crate::unity::catalog::UnityRouted;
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
        let iceberg =
            super::unity_iceberg::catalog(decl, &config, Arc::clone(&policy), Arc::clone(&vended))?;
        let owner = Instance::register(&vended);
        Ok(Arc::new(UnityDeclared {
            iceberg,
            name: decl.name.clone(),
            catalog: UnityCatalog::new(decl.name.clone(), config, policy)?,
            storage: decl.storage,
            delegated: matches!(decl.auth, CatalogAuth::Delegated { .. }),
            writes: writes(decl)?,
            changes: AtomicU64::new(0),
            vended,
            instance: owner,
        }))
    }
}

/// One declared Unity catalog. Every call asks UC what the table is; what is cached is vended answers (§4.3) and, for
/// an Iceberg table, its `loadTable` answer as an `iceberg-rest` catalog keeps it.
#[derive(Debug)]
struct UnityDeclared {
    name: String,
    catalog: UnityCatalog,
    storage: CatalogStorage,
    delegated: bool,
    /// `option.write = true` (UC-6): an `EXTERNAL` Delta table opened as a write target writes.
    writes: bool,
    /// Changes made through this catalog (UC-8 DDL): part of the epoch, so plans analyzed before one are analyzed again.
    changes: AtomicU64,
    /// The Iceberg tables, through UC's Iceberg REST endpoint.
    iceberg: RestCatalog,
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
            let identity = cache_identity(caller, &self.name, self.delegated);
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
    /// `namespace.last` as a metadata table or a version of an Iceberg table (`s.t.files`, `s.t.branch_x`,
    /// `s.t.files.branch_x`): handed to the Iceberg catalog when UC says that table is an Iceberg table, else no such
    /// table. A UC table has exactly one schema, so only one table can be meant.
    async fn iceberg_part(
        &self,
        caller: &CatalogCaller,
        namespace: &[String],
        last: &str,
        read: &TableRead,
        form: NameForm,
    ) -> Result<Option<LoadedDeclared>, KrishivError> {
        let folded: Vec<String> = namespace
            .iter()
            .map(|p| folded(p, form.case_sensitive))
            .collect();
        let Some(candidate) = candidates(&folded, last)
            .into_iter()
            .find(|c| c.namespace.len() == 1)
        else {
            return Ok(None);
        };
        let (schema, table) = (candidate.namespace.join("."), candidate.table.to_owned());
        let relation = format!(
            "{}.{}.{}",
            quoted(&self.name),
            quoted(&schema),
            quoted(&table)
        );
        let who = rest_caller(caller);
        let (asked, name) = (schema.clone(), table.clone());
        let routed = self
            .blocking(relation, move |c| c.route_as(&who, &asked, &name))
            .await?;
        if !matches!(routed, Some(UnityRouted::Iceberg)) {
            return Ok(None);
        }
        Ok(self
            .iceberg
            .load_candidate(caller, candidate, read)
            .await?
            .flatten())
    }

    /// `call` on the blocking pool.
    async fn blocking<T: Send + 'static>(
        &self,
        relation: String,
        call: impl FnOnce(UnityCatalog) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let catalog = self.catalog.clone();
        // Outside a runtime the caller's thread is a blocking one already.
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return call(catalog);
        };
        // A statement that is cancelled is not ended while this call runs.
        let kept = krishiv_exec::kept();
        handle
            .spawn_blocking(move || {
                let _kept = kept;
                call(catalog)
            })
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
        krishiv_types::fold_name(part)
    }
}

impl CallerCatalog for UnityDeclared {
    /// Only an Iceberg table's metadata is kept, so only its cache moves.
    fn epoch(&self) -> u64 {
        self.iceberg
            .epoch()
            .wrapping_add(self.changes.load(Ordering::Acquire))
    }

    /// With `option.write = true` (UC-8): `CREATE`/`DROP SCHEMA`, `CREATE`/`DROP TABLE` of `EXTERNAL` tables.
    fn as_write(&self) -> Option<&dyn CallerWrite> {
        self.writes.then_some(self)
    }

    fn invalidate(&self, caller: &CatalogCaller, id: &TableIdent) {
        // The vended key spells the schema and name as UC was asked (folded unless the session is case sensitive,
        // which `invalidate` is not told): both spellings are dropped, in the vended answers and in the Iceberg
        // metadata cache.
        for case_sensitive in [true, false] {
            let namespace: Vec<String> = id
                .namespace
                .iter()
                .map(|p| folded(p, case_sensitive))
                .collect();
            let name = folded(&id.name, case_sensitive);
            self.vended.drop_table(self.instance.id, &namespace, &name);
            self.iceberg.invalidate(
                caller,
                &TableIdent {
                    catalog: id.catalog.clone(),
                    namespace,
                    name,
                },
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
            Ok(self
                .load_table(caller, id, TableRead::Current, form)
                .await?
                .is_some())
        })
    }

    fn base_tables(&self, id: &TableIdent) -> Vec<TableIdent> {
        super::iceberg_read::base_idents(id)
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, read, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        self.load_declared_with(caller, id, read, form, None)
    }

    fn load_declared_with<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            // No temporary relation lives here.
            if form.temporary_only {
                return Ok(None);
            }
            // A UC table has exactly one schema; the longer names that mean anything are an Iceberg table's
            // metadata tables (`cat.s.t.files`) and selectors (`cat.s.t.branch_x`, `cat.s.t.files.branch_x`).
            let schema = match id.namespace.as_slice() {
                [schema] => schema,
                longer => {
                    return self
                        .iceberg_part(caller, longer, &id.name, &read, form)
                        .await;
                }
            };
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
            let name = table.clone();
            let routed = self
                .blocking(relation.clone(), move |c| c.route_as(&who, &asked, &name))
                .await?;
            let table = match routed {
                None => return Ok(None),
                Some(UnityRouted::Iceberg) => {
                    let id = TableIdent {
                        catalog: id.catalog.clone(),
                        namespace: vec![schema],
                        name: table,
                    };
                    return self
                        .iceberg
                        .load_declared_with(caller, &id, read, form, inputs)
                        .await;
                }
                Some(UnityRouted::Table(table)) => *table,
            };
            let pin = pin_without_time_travel(id, &read)?;
            let (mut meta, scan) = {
                let meta = table.meta.clone();
                let vended = self.vended_access(caller, &schema, &relation, &table, VendedOp::Read);
                // READ_WRITE is asked for only when the table is opened as a write target (§4.2, §5).
                let vended_write = if self.writes {
                    self.vended_access(caller, &schema, &relation, &table, VendedOp::ReadWrite)
                } else {
                    None
                };
                let scan = Arc::new(UnityScan {
                    relation,
                    table,
                    vended,
                    vended_write,
                    writes: self.writes,
                    held: std::sync::Mutex::default(),
                    loaded: std::sync::OnceLock::new(),
                });
                (meta, scan)
            };
            // Only a load inside a query has inputs: `DESCRIBE` and listings read no log and ask for no
            // credential.
            if let Some(inputs) = inputs
                && let Some((version, identity)) = scan.load_version(inputs).await?
            {
                meta.pin = Some(version.into());
                meta.identity = Some(identity);
            }
            // A plan analysed again asks for the version it pinned: only the version the table
            // is at now can be read, since there is no time travel here.
            if pin.is_some() && meta.pin != pin {
                return Err(unsupported(format!(
                    "time travel on the Unity catalog `{}`",
                    self.name
                )));
            }
            Ok(Some(LoadedDeclared::new(meta, Some(scan))))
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
            // The trait carries no name form, so the listing folds as `refresh` does and as a case-insensitive
            // session's table loads do (review thread on `list_tables`).
            let (who, schema) = (rest_caller(caller), folded(schema, false));
            let relation = format!("{}.{}", quoted(&self.name), quoted(&schema));
            self.blocking(relation, move |c| c.client().find_tables_as(&who, &schema))
                .await
        })
    }
}

/// Held across a DDL request: dropped before `done`, the caller's future was cancelled while the request ran on the
/// blocking pool and may still complete, so what is kept of the table is dropped and the epoch moves as if it had.
struct IfCancelled<'a> {
    catalog: &'a UnityDeclared,
    caller: &'a CatalogCaller,
    id: Option<&'a TableIdent>,
    armed: bool,
}

impl IfCancelled<'_> {
    /// The request answered (done or refused): the caller handles the outcome.
    fn done(mut self) {
        self.armed = false;
    }
}

impl Drop for IfCancelled<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.catalog.changed(self.caller, self.id);
        }
    }
}

impl UnityDeclared {
    fn guard<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: Option<&'a TableIdent>,
    ) -> IfCancelled<'a> {
        IfCancelled {
            catalog: self,
            caller,
            id,
            armed: true,
        }
    }

    /// Drops what is kept of `id` (vended answers, both spellings) and moves the epoch: after a change that succeeded.
    fn changed(&self, caller: &CatalogCaller, id: Option<&TableIdent>) {
        if let Some(id) = id {
            self.invalidate(caller, id);
        }
        self.changes.fetch_add(1, Ordering::AcqRel);
    }
}

impl CallerWrite for UnityDeclared {
    fn create_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let who = rest_caller(caller);
            let namespace = namespace.to_vec();
            let extra = info.location.is_some() || !info.properties.is_empty();
            let guard = self.guard(caller, None);
            let created = self
                .blocking(quoted(&self.name), move |c| {
                    c.create_schema_as(&who, &namespace, info.comment.as_deref(), extra)
                })
                .await;
            guard.done();
            created?;
            self.changed(caller, None);
            Ok(())
        })
    }

    fn drop_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let who = rest_caller(caller);
            let owned = namespace.to_vec();
            let guard = self.guard(caller, None);
            let answer = self
                .blocking(quoted(&self.name), move |c| {
                    let mut dropped = Vec::new();
                    let result = c.drop_schema_as(&who, &owned, cascade, &mut dropped);
                    Ok((dropped, result))
                })
                .await;
            guard.done();
            let (dropped, result) = answer?;
            // Tables CASCADE dropped are gone even when a later request failed.
            for name in dropped {
                let id = TableIdent {
                    catalog: self.name.clone(),
                    namespace: namespace.to_vec(),
                    name,
                };
                self.changed(caller, Some(&id));
            }
            result?;
            self.changed(caller, None);
            Ok(())
        })
    }

    fn create_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let ignore = matches!(mode, CreateMode::IgnoreIfExists);
            let who = rest_caller(caller);
            let id = info.ident.clone();
            let guard = self.guard(caller, Some(&id));
            let created = self
                .blocking(quoted(&self.name), move |c| {
                    c.create_table_as(&who, &info, ignore)
                })
                .await;
            guard.done();
            let created = created?;
            if created {
                self.changed(caller, Some(&id));
            }
            Ok(created)
        })
    }

    fn drop_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        _purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let who = rest_caller(caller);
            let (namespace, table) = (id.namespace.clone(), id.name.clone());
            let guard = self.guard(caller, Some(id));
            let dropped = self
                .blocking(quoted(&self.name), move |c| {
                    c.drop_table_as(&who, &namespace, &table)
                })
                .await;
            guard.done();
            let dropped = dropped?;
            if dropped {
                self.changed(caller, Some(id));
            }
            Ok(dropped)
        })
    }
}
