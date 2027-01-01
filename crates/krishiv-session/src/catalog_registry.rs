// SPDX-License-Identifier: Apache-2.0
//! The catalog registry: the declared catalogs of
//! one engine runtime, each built by the [`CatalogFactory`] of its type on first use and then
//! shared by every session of the process.
//!
//! - **One code path.** A [`CatalogSetup`] carries the declaration keys, the mode and the
//!   factories this build compiles in; [`crate::EngineRuntimeBuilder::catalogs`] hands it to the
//!   runtime, which parses it with [`CatalogDeclarations::parse`] (the egress rule checking every
//!   declared literal endpoint), resolves every secret reference and asks each factory to
//!   validate its declarations. Any failure stops the build: a server does not start. Nothing
//!   connects: a catalog that is down does not stop the server.
//! - **Factories.** The session crate has no connector dependency: the server and the facade
//!   register the factories their cargo features compile in. A type without one is refused at
//!   startup, naming the type and the catalog, never skipped.
//! - **Lazy, shared, never poisoned.** A catalog is built on its first use; a build that fails
//!   fails that query and is tried again by the next one.
//! - **Per tenant.** A catalog that lists tenants does not exist for a principal of any
//!   other tenant, or of none: listings omit it and a name lookup fails as for an undeclared name.
//! - **Callers.** A built catalog answers one [`CatalogCaller`] at a time: the caller's
//!   [`IdentityKey`] and, for a `delegated` catalog, the session's latest user token
//!   ([`crate::Session::set_inbound_credential`]). Each query's view of the declared catalogs
//!   carries its session's caller, so the analyzer's `Catalog` trait is unchanged. A catalog of
//!   another mode ignores the caller: every principal reaches it as the server.
//! - **Server mode** (decisions 1 and 7): the declaration keys are startup only. A session's
//!   `SET`/`RESET` of one, or a session builder's, is `CANNOT_MODIFY_STATIC_CONFIG` for every
//!   role (`conf.rs`, `runtime.rs`). Embedded sessions are unchanged.

mod server_identity;
mod sql_views;
mod views;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use krishiv_common::config::{
    CATALOG_DELEGATION_MAX_DISTINCT_EXCHANGES_PER_MINUTE,
    CATALOG_DELEGATION_MAX_EXCHANGES_PER_MINUTE, CATALOG_MAX_METADATA_BYTES,
    CATALOG_REQUEST_TIMEOUT, CATALOG_VENDED_DEFAULT_TTL, Config, ConfigValue,
};
use krishiv_common::error::KrishivError;
use krishiv_common::principal::Principal;
use krishiv_exec::files::PathLocator;
use krishiv_exec::planner::TableProvider;
use krishiv_io::IoContext;
use krishiv_io::egress::EgressPolicy;
use krishiv_plan::analyzer::{
    BoxFuture, Catalog, CatalogCapabilities, CatalogSoftDelete, CatalogViews, CatalogWrite,
    CreateMode, DroppedKind, DroppedObject, NameForm, NamespaceChange, NamespaceInfo, Securable,
    SparkProfile, TableChange, TableIdent, TableInfo, TableMeta, ViewCatalog,
};
use krishiv_plan::{Canonical, Pin, ReadSource, Scan, TableRead, TableVersion};

pub use views::CallerViews;
pub(crate) use views::RecordedView;

use crate::auth::{InboundCredential, Method};
use crate::catalog_decl::{
    CATALOG_PREFIX, CatalogAuth, CatalogDecl, CatalogDeclarations, CatalogStorage, CatalogType,
    DeclMode, Delegation,
};

pub use server_identity::ServerIdentity;
pub use sql_views::CallerSqlViews;

/// Who a declared catalog answers: for a `delegated` catalog, and for an `auth = token` catalog with
/// `option.actAsUser` (which gets the principal's key and name, never a user token), the catalog,
/// the principal id ([`Principal::id`]: kind, tenant, name, groups), its tenant and the service
/// acting for it; for every other mode the catalog alone (every caller is the server). No token,
/// token hash or scope is part of it: a refreshed token of the same identity keeps its caches.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub struct IdentityKey {
    /// The catalog name.
    pub catalog: String,
    /// [`Principal::id`]; `None` for the server identity.
    pub principal_id: Option<String>,
    /// The principal's tenant.
    pub tenant: Option<String>,
    /// `Principal::delegated_by`: the service acting for the principal.
    pub delegated_by: Option<String>,
    /// The principal without its groups (kind, tenant, name, `delegated_by`): what per-principal
    /// limits count by, so a caller cannot get a fresh budget by varying its groups.
    pub limit_key: Option<String>,
    /// `Principal::name` (already part of `principal_id`): the end user a catalog with
    /// `option.actAsUser` names; `None` for the server identity.
    pub name: Option<String>,
    /// `Principal::actor`: the agent that runs the statement for the principal. For audit records;
    /// a cache keyed by an identity leaves it out.
    pub actor: Option<String>,
}

impl IdentityKey {
    /// The server's own identity at `catalog`.
    #[must_use]
    pub fn server(catalog: impl Into<String>) -> Self {
        Self {
            catalog: catalog.into(),
            principal_id: None,
            tenant: None,
            delegated_by: None,
            limit_key: None,
            name: None,
            actor: None,
        }
    }

    /// `principal` at `catalog`.
    #[must_use]
    pub fn of(catalog: impl Into<String>, principal: &Principal) -> Self {
        let mut bare = principal.clone();
        bare.groups.clear();
        let by = principal
            .delegated_by
            .as_deref()
            .map_or_else(|| "-".to_owned(), |d| format!("{}:{d}", d.len()));
        Self {
            catalog: catalog.into(),
            principal_id: Some(principal.id()),
            tenant: principal.tenant.clone(),
            delegated_by: principal.delegated_by.clone(),
            limit_key: Some(format!("{} by {by}", bare.id())),
            name: Some(principal.name.clone()),
            actor: principal.actor.clone(),
        }
    }
}

/// One call's caller of a declared catalog: its identity key and, for a `delegated`
/// catalog, the session's latest user token and how the session authenticated. `Debug` never
/// shows the token.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CatalogCaller {
    /// The identity key.
    pub identity: IdentityKey,
    /// The user token (OIDC or a signed assertion), when the session has one.
    pub credential: Option<InboundCredential>,
    /// How the session's latest RPC authenticated; `None` for an embedded session.
    pub method: Option<Method>,
    /// The Spark version the session answers as: a catalog reads what differs between versions
    /// (how Iceberg's time travel resolves a name) as that version does.
    pub profile: SparkProfile,
}

impl CatalogCaller {
    /// The server itself at `catalog` (no user token), with the default Spark version.
    #[must_use]
    pub fn server(catalog: impl Into<String>) -> Self {
        Self {
            identity: IdentityKey::server(catalog),
            credential: None,
            method: None,
            profile: SparkProfile::default(),
        }
    }

    /// A user caller.
    #[must_use]
    pub fn new(
        identity: IdentityKey,
        method: Option<Method>,
        credential: Option<InboundCredential>,
    ) -> Self {
        Self {
            identity,
            credential,
            method,
            profile: SparkProfile::default(),
        }
    }

    /// This caller in a session that answers as Spark `profile`.
    #[must_use]
    pub fn with_profile(mut self, profile: SparkProfile) -> Self {
        self.profile = profile;
        self
    }

    /// How error messages name the session's authentication.
    ///
    /// How error messages name the session's authentication: the credential's kind when it has
    /// one, else the method (`token`, `mtls`, `none`).
    #[must_use]
    pub fn authenticated_with(&self) -> &'static str {
        match (&self.credential, self.method) {
            (Some(c), _) => c.kind().as_str(),
            // Plain act-as metadata carries the service's method, not the end user's.
            (None, Some(_)) if self.identity.delegated_by.is_some() => {
                "act-as metadata (no signed assertion)"
            }
            (None, Some(m)) => m.as_str(),
            (None, None) => "no user token (an embedded session)",
        }
    }
}

/// What a declared catalog's table is read with in one query: the query's I/O, its path
/// placement (the session's stores; in server mode confined to `krishiv.io.local.allowedRoots`
/// and `krishiv.io.objectStore.allowedPrefixes`), its configuration and the
/// worker slots splits are cut for.
#[derive(Clone)]
#[non_exhaustive]
pub struct ScanInputs {
    /// The query's I/O.
    pub io: IoContext,
    /// Where the table's files live.
    pub paths: Arc<dyn PathLocator>,
    /// The query's configuration.
    pub config: Arc<Config>,
    /// The drivers splits are planned for.
    pub worker_slots: u64,
    /// What a table read with credentials of its own builds its stores from (vended).
    pub stores: ScopedStores,
}

/// What a table read with credentials of its own (vended) builds its stores from: the query's
/// configuration and the runtime's I/O scheduler. It holds no credential.
#[derive(Clone)]
pub struct ScopedStores {
    config: Arc<Config>,
    sched: Arc<krishiv_io::IoScheduler>,
    cwd: String,
    /// Whether these stores may open `hdfs://` (see [`Self::with_local_hdfs`]).
    #[cfg(feature = "hdfs")]
    local_hdfs: bool,
}

impl fmt::Debug for ScopedStores {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedStores").finish_non_exhaustive()
    }
}

impl ScopedStores {
    /// The stores of one query: `config` its snapshot, `sched` the runtime's scheduler, `cwd` where relative local
    /// paths resolve.
    #[must_use]
    pub fn new(
        config: Arc<Config>,
        sched: Arc<krishiv_io::IoScheduler>,
        cwd: impl Into<String>,
    ) -> Self {
        Self {
            config,
            sched,
            cwd: cwd.into(),
            #[cfg(feature = "hdfs")]
            local_hdfs: false,
        }
    }

    /// Lets these stores open `hdfs://`: only for an embedded runtime, as
    /// `krishiv_store::StoreRegistry::with_local_hdfs` says (ADR 0080).
    #[cfg(feature = "hdfs")]
    #[must_use]
    pub fn with_local_hdfs(mut self) -> Self {
        self.local_hdfs = true;
        self
    }

    /// A path locator whose stores under each scope of `sources` sign with that scope's source, registered under
    /// `cache_scope`, and connect through the runtime's (egress policy) HTTP clients. A location outside every scope
    /// would use the query's static store configuration, so the caller refuses those before it locates them. The
    /// scoped stores are unregistered when the locator is dropped.
    #[must_use]
    pub fn paths(
        &self,
        cache_scope: krishiv_io::CacheScope,
        sources: Vec<(
            krishiv_io::CredentialScope,
            Arc<dyn krishiv_io::CredentialSource>,
        )>,
    ) -> Arc<dyn PathLocator> {
        self.scoped_paths(cache_scope, |mut registry| {
            for (scope, source) in sources {
                registry = registry.with_source(scope, source);
            }
            registry
        })
    }

    /// [`paths`](Self::paths) with the scopes `configure` registers, for one that does not sign
    /// with a credential source.
    #[must_use]
    pub fn scoped_paths(
        &self,
        cache_scope: krishiv_io::CacheScope,
        configure: impl FnOnce(krishiv_io::StoreRegistry) -> krishiv_io::StoreRegistry,
    ) -> Arc<dyn PathLocator> {
        let registry = krishiv_io::query_registry(Arc::clone(&self.config), &self.sched)
            .with_cache_scope(cache_scope);
        #[cfg(feature = "hdfs")]
        let registry = if self.local_hdfs {
            registry.with_local_hdfs()
        } else {
            registry
        };
        let registry = configure(registry);
        Arc::new(krishiv_exec::files::ObjectPaths::new(
            krishiv_io::StoreId::new(crate::session::LOCAL_STORE),
            self.cwd.clone(),
            Arc::clone(&self.sched),
            Arc::new(registry),
        ))
    }
}

impl fmt::Debug for ScanInputs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanInputs")
            .field("paths", &self.paths)
            .field("worker_slots", &self.worker_slots)
            .finish_non_exhaustive()
    }
}

impl ScanInputs {
    /// The inputs of one query.
    #[must_use]
    pub fn new(
        io: IoContext,
        paths: Arc<dyn PathLocator>,
        config: Arc<Config>,
        worker_slots: u64,
        stores: ScopedStores,
    ) -> Self {
        Self {
            io,
            paths,
            config,
            worker_slots,
            stores,
        }
    }
}

/// A table a declared catalog loaded for one caller at one version: what a scan of it opens.
/// Opened before planning, on the executor's I/O runtime.
pub trait DeclaredTable: fmt::Debug + Send + Sync {
    /// The table's provider, read with `inputs`.
    ///
    /// # Errors
    /// A refusal of the read (`KRISHIV_UNSUPPORTED_FEATURE`, a location outside the confinement)
    /// or the failure to open it.
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>>;

    /// The table's provider as the target of a write (Spark's `loadTable(ident, writePrivileges)`):
    /// a catalog that grants storage access per operation asks for write access here, never in
    /// [`open`](Self::open), whose provider may then refuse writes. The default opens it as a scan does.
    ///
    /// # Errors
    /// As [`open`](Self::open), and a refusal to write the table.
    fn open_for_write(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        self.open(inputs)
    }
}

/// What [`CallerCatalog::load_declared`] found: the analyzer's metadata and, when the catalog
/// can read the table, the [`DeclaredTable`] its scans open.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LoadedDeclared {
    /// The table's metadata.
    pub meta: TableMeta,
    /// What a scan opens; `None` for a catalog that resolves names only.
    pub table: Option<Arc<dyn DeclaredTable>>,
}

impl LoadedDeclared {
    /// `meta`, read through `table`.
    #[must_use]
    pub fn new(meta: TableMeta, table: Option<Arc<dyn DeclaredTable>>) -> Self {
        Self { meta, table }
    }
}

/// The soft-delete half of a declared catalog (`UNDROP`, `SHOW .. DROPPED`), with the caller of
/// each call: [`CatalogSoftDelete`] for a catalog whose answers depend on who asks.
pub trait CallerSoftDelete: Send + Sync {
    /// As [`CatalogSoftDelete::list_dropped`], for `caller`.
    fn list_dropped<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        kind: DroppedKind,
        scope: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<DroppedObject>, KrishivError>>;

    /// As [`CatalogSoftDelete::undrop`], for `caller`.
    fn undrop<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        kind: DroppedKind,
        name: &'a [String],
        id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;
}

/// The write half of a declared catalog (UC-8), with the caller of each call: the part of
/// [`CatalogWrite`] a caller-aware catalog offers. `alter_table` is not here: the declared catalog
/// refuses it by name.
pub trait CallerWrite: Send + Sync {
    /// As [`CatalogWrite::replaces_tables`].
    fn replaces_tables(&self) -> bool {
        false
    }

    /// As [`CatalogWrite::creates_iceberg`].
    fn creates_iceberg(&self) -> bool {
        false
    }

    /// As [`CatalogWrite::create_namespace`], for `caller`.
    fn create_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// As [`CatalogWrite::drop_namespace`], for `caller`.
    fn drop_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// As [`CatalogWrite::alter_namespace`], for `caller`; `None` when the catalog cannot change
    /// a namespace, as by default. The declared catalog then refuses the statement by name.
    fn alter_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        changes: &'a [NamespaceChange],
    ) -> Option<BoxFuture<'a, Result<(), KrishivError>>> {
        let _ = (caller, namespace, changes);
        None
    }

    /// As [`CatalogWrite::create_table`], for `caller`.
    fn create_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;

    /// The first half of `CREATE TABLE ... AS SELECT`: the table of `info` described but not yet
    /// visible, whose first commit creates it; `Ok(None)` when it exists and `mode` ignores that.
    /// `None` when the catalog cannot stage a table, as by default: the statement is then refused.
    /// `inputs` are the statement's I/O, confined as a read of the table's would be.
    fn stage_create_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
        inputs: ScanInputs,
    ) -> Option<BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>>> {
        let _ = (caller, info, mode, inputs);
        None
    }

    /// As [`create_table`](Self::create_table), with the statement's I/O (`None` outside a statement) for a catalog
    /// that writes the new table's first metadata itself. The default does not need it.
    fn create_table_with<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        let _ = inputs;
        self.create_table(caller, info, mode)
    }

    /// As [`CatalogWrite::rename_table`], for `caller`. `to` holds the parts of the new name as written, without the
    /// session's defaults. The default refuses by name.
    fn rename_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        let _ = (caller, to);
        Box::pin(async move {
            Err(krishiv_common::error::UnsupportedFeatureCatalogOperation {
                catalog_name: krishiv_common::names::quote_parts(std::slice::from_ref(
                    &from.catalog,
                )),
                operation: "RENAME TABLE".to_owned(),
            }
            .into())
        })
    }

    /// As [`CatalogWrite::drop_table`], for `caller`.
    fn drop_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;
}

/// A built declared catalog: the analyzer's `Catalog` with the caller of each call (§3.2).
pub trait CallerCatalog: fmt::Debug + Send + Sync {
    /// The write half, when the catalog has one (a declared catalog with `option.write`).
    /// The default is read-only.
    fn as_write(&self) -> Option<&dyn CallerWrite> {
        None
    }

    /// The soft-delete half, when the catalog keeps dropped objects. The default keeps none.
    fn as_soft_delete(&self) -> Option<&dyn CallerSoftDelete> {
        None
    }

    /// The metric views, when the catalog keeps them. The default keeps none.
    fn as_views(&self) -> Option<&dyn CallerViews> {
        None
    }

    /// The views half, when the catalog stores views. The default stores none.
    fn as_sql_views(&self) -> Option<&dyn CallerSqlViews> {
        None
    }

    /// Whether statements may change the catalog's views (a declared catalog's `option.write`). Apart from
    /// [`Self::as_write`]: a catalog can store views and still not create tables. The default follows `as_write`.
    fn writes_views(&self) -> bool {
        self.as_write().is_some()
    }

    /// As `Catalog::epoch`.
    fn epoch(&self) -> u64 {
        0
    }

    /// As `Catalog::base_table`.
    fn base_table(&self, id: &TableIdent) -> Option<TableIdent> {
        let _ = id;
        None
    }

    /// As `Catalog::load_table`, for `caller`.
    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>>;

    /// [`Self::load_table`] with what a scan of the table opens. The default resolves the name
    /// only: a scan of the table is refused.
    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_table(caller, id, read, form)
                .await?
                .map(|meta| LoadedDeclared::new(meta, None)))
        })
    }

    /// [`Self::load_declared`] inside a query, with what the query's scans read with (`None` outside
    /// one: a listing, a `spark.catalog` lookup). A catalog whose table schema lives in a file the
    /// catalog only names (an Iceberg table of a metastore) reads it here with `inputs`, so the
    /// analyzer gets the file's columns. The default ignores `inputs`.
    fn load_declared_with<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        let _ = inputs;
        self.load_declared(caller, id, read, form)
    }

    /// The procedure `name` (lower-case) of the catalog's `system` namespace for `caller`
    /// (`CALL cat.system.name(..)`); `None` when there is none. The
    /// default is a catalog without procedures: `MISSING_CATALOG_ABILITY.PROCEDURES`.
    ///
    /// # Errors
    /// The catalog's failure; the default's refusal.
    fn load_procedure<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        inputs: ScanInputs,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn krishiv_plan::procedure::Procedure>>, KrishivError>>
    {
        let _ = (caller, inputs, name);
        Box::pin(async move {
            Err(krishiv_common::error::MissingCatalogAbilityProcedures {
                plugin: "this catalog".to_owned(),
            }
            .into())
        })
    }

    /// The cache half of [`Self::refresh`]: drops what the catalog keeps of `id` and moves
    /// [`Self::epoch`], with no load (after a `CALL` that changed the table, so a failed load
    /// never fails a procedure that is done). The default keeps nothing, so drops nothing.
    fn invalidate(&self, _caller: &CatalogCaller, _id: &TableIdent) {}

    /// `REFRESH TABLE` of `id` for `caller`: drops what the catalog keeps of the table (its
    /// metadata cache entries, for every caller) and moves [`Self::epoch`], so plans and frames
    /// that read it are analyzed again. Whether the table exists. The default keeps nothing and
    /// only looks the table up.
    ///
    /// # Errors
    /// The catalog's failure to load the table.
    fn refresh<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        let form = NameForm {
            case_sensitive: false,
            qualified: true,
            temporary_only: false,
        };
        Box::pin(async move {
            Ok(self
                .load_table(caller, id, TableRead::Current, form)
                .await?
                .is_some())
        })
    }

    /// The namespaces directly under `parent` (top level when empty), for `caller`; `None` when
    /// `parent` does not exist. The default lists nothing: `KRISHIV_UNSUPPORTED_FEATURE`.
    ///
    /// # Errors
    /// The catalog's failure; the default's refusal.
    fn list_namespaces<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        let _ = (caller, parent);
        Box::pin(async move { Err(unlisted()) })
    }

    /// The table names in `namespace`, for `caller`; `None` when the namespace does not exist.
    /// The default lists nothing: `KRISHIV_UNSUPPORTED_FEATURE`.
    ///
    /// # Errors
    /// The catalog's failure; the default's refusal.
    fn list_tables<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        let _ = (caller, namespace);
        Box::pin(async move { Err(unlisted()) })
    }
}

fn unlisted() -> KrishivError {
    krishiv_common::error::KrishivUnsupportedFeature {
        feature: "listing the namespaces and tables of this catalog".to_owned(),
    }
    .into()
}

/// How a session's latest RPC authenticated, and the user token it carried.
#[derive(Debug, Clone)]
pub(crate) struct Inbound {
    method: Method,
    credential: Option<InboundCredential>,
}

impl Inbound {
    pub(crate) fn new(method: Method, credential: Option<InboundCredential>) -> Self {
        Self { method, credential }
    }
}

/// Builds the catalog of one declared type. Implemented by the connector
/// crates (`krishiv-catalogs`: `iceberg-rest`), registered by the binary that compiles them in.
pub trait CatalogFactory: fmt::Debug + Send + Sync {
    /// The type it builds.
    fn kind(&self) -> CatalogType;

    /// Checks `decl` at startup without connecting.
    ///
    /// Checks `decl` at startup without connecting (what [`Self::build`] would refuse for the
    /// declaration alone: an option this factory does not implement, a URL its client refuses).
    /// The default accepts everything.
    ///
    /// # Errors
    /// The startup refusal, naming the catalog.
    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        let _ = (decl, deps);
        Ok(())
    }

    /// The catalog `decl` declares, on its first use. It must not connect to validate itself:
    /// the first request fails the query that made it, and the next query builds again.
    ///
    /// # Errors
    /// A secret that no longer resolves, a client that cannot start.
    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError>;
}

/// What a factory builds a catalog with: the mode, the runtime's egress policy (a catalog's
/// clients scope it to its declared hosts, `CatalogDecl::declared_hosts`), the admin's egress
/// proxy and the catalog client limits (`krishiv.catalog.requestTimeout`,
/// `krishiv.catalog.maxMetadataBytes`). `Debug` never shows the proxy URL.
#[derive(Clone)]
#[non_exhaustive]
pub struct CatalogDeps {
    /// Server or embedded.
    pub mode: DeclMode,
    /// The runtime's egress policy.
    pub egress: Arc<EgressPolicy>,
    /// `krishiv.io.egress.proxy`, when the admin set one.
    pub proxy: Option<String>,
    /// The longest one catalog call may take.
    pub request_timeout: Duration,
    /// The largest response a catalog call may read.
    pub max_response_bytes: u64,
    /// `krishiv.catalog.delegation.maxExchangesPerMinute`.
    pub max_exchanges_per_minute: usize,
    /// `krishiv.catalog.delegation.maxDistinctExchangesPerMinute`.
    pub max_distinct_exchanges_per_minute: usize,
    /// In server mode, `krishiv.io.local.allowedRoots`, canonical: the local directories under
    /// which a declared catalog with `storage = allowed-prefixes` may name `file://` locations.
    /// Empty in embedded mode, when unset, or when a root is invalid (the runtime refuses that
    /// at startup): a remote catalog's `file://` location is then refused.
    pub local_roots: Vec<std::path::PathBuf>,
}

impl fmt::Debug for CatalogDeps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogDeps")
            .field("mode", &self.mode)
            .field("egress_enforced", &self.egress.enforced())
            .field("proxy", &self.proxy.is_some())
            .field("request_timeout", &self.request_timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_exchanges_per_minute", &self.max_exchanges_per_minute)
            .field(
                "max_distinct_exchanges_per_minute",
                &self.max_distinct_exchanges_per_minute,
            )
            .field("local_roots", &self.local_roots.len())
            .finish()
    }
}

impl CatalogDeps {
    /// Dependencies with the default limits and no proxy.
    ///
    /// Dependencies with the default limits (30 s, 256 MiB, 60 and 20 exchanges a minute) and no
    /// proxy.
    #[must_use]
    pub fn new(mode: DeclMode, egress: Arc<EgressPolicy>) -> Self {
        Self {
            mode,
            egress,
            proxy: None,
            request_timeout: Duration::from_secs(30),
            max_response_bytes: 256 << 20,
            max_exchanges_per_minute: 60,
            max_distinct_exchanges_per_minute: 20,
            local_roots: Vec::new(),
        }
    }

    /// The same with `roots` as the server's canonical local roots ([`Self::local_roots`]).
    #[must_use]
    pub fn with_local_roots(mut self, roots: Vec<std::path::PathBuf>) -> Self {
        self.local_roots = roots;
        self
    }

    /// The same with the admin's egress proxy.
    #[must_use]
    pub fn with_proxy(mut self, proxy: Option<String>) -> Self {
        self.proxy = proxy;
        self
    }

    /// The dependencies of a runtime with `config` and `egress`.
    fn of(mode: DeclMode, egress: &Arc<EgressPolicy>, config: &Config) -> Self {
        let mut deps =
            Self::new(mode, Arc::clone(egress)).with_proxy(crate::egress::egress_proxy(config));
        if let Some(t) = config
            .get(&CATALOG_REQUEST_TIMEOUT)
            .and_then(ConfigValue::as_duration)
        {
            deps.request_timeout = t;
        }
        if let Some(n) = config
            .get(&CATALOG_MAX_METADATA_BYTES)
            .and_then(ConfigValue::as_size)
        {
            deps.max_response_bytes = n;
        }
        let count = |entry| {
            config
                .get(entry)
                .and_then(ConfigValue::as_int)
                .and_then(|n| usize::try_from(n).ok())
        };
        if let Some(n) = count(&CATALOG_DELEGATION_MAX_EXCHANGES_PER_MINUTE) {
            deps.max_exchanges_per_minute = n;
        }
        if let Some(n) = count(&CATALOG_DELEGATION_MAX_DISTINCT_EXCHANGES_PER_MINUTE) {
            deps.max_distinct_exchanges_per_minute = n;
        }
        if mode == DeclMode::Server {
            // An invalid root fails the runtime's start (`allowed_roots` there); here it only
            // keeps the list empty, which refuses every `file://` location.
            deps.local_roots = crate::access::allowed_roots(config).unwrap_or_default();
        }
        deps
    }
}

/// Refuses a zero `krishiv.catalog.vendedDefaultTtl` for a runtime with a vended catalog: a credential the catalog
/// gives no expiry for would expire as it is fetched, and every refetch again.
fn check_vended_ttl(config: &Config) -> Result<(), KrishivError> {
    let ttl = config
        .get(&CATALOG_VENDED_DEFAULT_TTL)
        .and_then(ConfigValue::as_duration);
    if ttl.is_some_and(|t| t.is_zero()) {
        return Err(krishiv_common::error::KrishivInvalidConfigValue {
            // `Config` keeps the parsed value only, not how it was written: zero in the key's default unit.
            value: "'0s'".to_owned(),
            key: format!("\"{}\"", CATALOG_VENDED_DEFAULT_TTL.key),
            reason: "a catalog with storage = vended needs a positive default credential lifetime"
                .to_owned(),
        }
        .into());
    }
    Ok(())
}

/// The catalogs a runtime is built with: the declaration keys, where they come from and the
/// factories of this build (see the module docs).
#[must_use]
pub struct CatalogSetup {
    mode: DeclMode,
    settings: Vec<(String, String)>,
    factories: Vec<Arc<dyn CatalogFactory>>,
}

impl fmt::Debug for CatalogSetup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never the settings: a declaration may carry a secret reference or a URI userinfo.
        f.debug_struct("CatalogSetup")
            .field("mode", &self.mode)
            .field("settings", &self.settings.len())
            .field("factories", &self.factories)
            .finish()
    }
}

impl CatalogSetup {
    /// Where the declarations come from.
    pub(crate) fn mode(&self) -> DeclMode {
        self.mode
    }

    /// No declarations yet, for `mode`. A runtime that serves callers other than the process owner
    /// must be built with `DeclMode::Server`: its catalog declarations are then startup-only and
    /// `${env:..}` / `${system:..}` in SQL text stay as written (see [`DeclMode`]).
    pub fn new(mode: DeclMode) -> Self {
        Self {
            mode,
            settings: Vec::new(),
            factories: Vec::new(),
        }
    }

    /// One setting; keys that are not catalog declarations are ignored.
    pub fn setting(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.push((key.into(), value.into()));
        self
    }

    /// The `warehouse` settings of the declared catalogs, as written: the key and its last value.
    pub fn warehouses(&self) -> impl Iterator<Item = (&str, &str)> {
        self.settings
            .iter()
            .filter(|(key, _)| crate::catalog_decl::is_warehouse_key(key))
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect::<std::collections::BTreeMap<_, _>>()
            .into_iter()
    }

    /// The factory of one catalog type (a later one of the same type replaces it).
    pub fn factory(mut self, factory: Arc<dyn CatalogFactory>) -> Self {
        self.factories.push(factory);
        self
    }
}

/// One declared catalog: its declaration, its factory and, once used, the built catalog.
struct Declared {
    decl: CatalogDecl,
    factory: Arc<dyn CatalogFactory>,
    deps: Arc<CatalogDeps>,
    built: Mutex<Option<Arc<dyn CallerCatalog>>>,
}

impl fmt::Debug for Declared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Declared")
            .field("decl", &self.decl)
            .field("built", &self.is_built())
            .finish_non_exhaustive()
    }
}

impl Declared {
    fn is_built(&self) -> bool {
        self.built
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// The built catalog, building it now when this is its first use. A failure is not kept:
    /// the next use builds again. Two first uses at once may both build; the first stored wins.
    fn catalog(&self) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        if let Some(c) = self
            .built
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            return Ok(Arc::clone(c));
        }
        // Built outside the lock: a slow build holds no other query of the catalog.
        let fresh = self.factory.build(&self.decl, &self.deps)?;
        let mut slot = self.built.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(Arc::clone(slot.get_or_insert(fresh)))
    }
}

/// A declared catalog as the analyzer sees it for one caller: its name at once, the real catalog
/// on its first table load; the tables it loads are kept in the query's [`DeclaredLoads`].
#[derive(Debug)]
struct DeclaredCatalog(Arc<Declared>, CatalogCaller, Arc<DeclaredLoads>);

/// The key of a declared table in one query: the parts a scan of it names (catalog, namespace,
/// table, as the catalog spells them), what of the table it reads and the pin it was loaded at.
/// A branch or snapshot read and a current read may share a pin and still read other providers.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct DeclaredKey {
    name: Vec<String>,
    canonical: Canonical,
    pin: Option<Pin>,
}

impl DeclaredKey {
    /// The key of the table a catalog answered with `meta`.
    pub(crate) fn of(meta: &TableMeta) -> Self {
        Self {
            name: meta.ident.parts(),
            canonical: meta.canonical.clone(),
            pin: meta.pin,
        }
    }

    /// The key of the table a resolved scan reads; `None` for a scan of files or local rows, or
    /// one with a clause no catalog resolved.
    pub(crate) fn of_scan(scan: &Scan) -> Option<Self> {
        let ReadSource::Table {
            name, time_travel, ..
        } = &scan.source
        else {
            return None;
        };
        Some(Self {
            name: name.clone(),
            canonical: Canonical::of_scan(time_travel.as_ref())?,
            pin: scan.version,
        })
    }

    /// The table's name, as its catalog spells it.
    pub(crate) fn name(&self) -> &[String] {
        &self.name
    }
}

/// The declared tables one query loaded and opened: the analysis records each table a
/// declared catalog loaded; before planning each scanned one is opened once, so every scan of it
/// in the query reads one provider.
#[derive(Default)]
pub(crate) struct DeclaredLoads {
    /// What the query's scans read with: `None` outside a query (a listing), where nothing opens.
    inputs: Option<QueryInputs>,
    loaded: Mutex<BTreeMap<DeclaredKey, Arc<dyn DeclaredTable>>>,
    opened: Mutex<BTreeMap<DeclaredKey, Arc<dyn TableProvider>>>,
    /// The names that are no table, with the metric view each is (`None`: neither).
    views: Mutex<views::RecordedViews>,
}

/// A query's scan inputs, before the server-mode confinement is applied (it is built on the
/// first open, so a query that reads no declared table never reads the roots).
#[derive(Clone)]
pub(crate) struct QueryInputs {
    pub(crate) inputs: ScanInputs,
    /// Server mode: catalog-supplied locations are confined (ADR 0046 §3a).
    pub(crate) confine: bool,
    /// The query's tables are opened as write targets ([`DeclaredTable::open_for_write`]).
    pub(crate) write: bool,
}

impl QueryInputs {
    /// The inputs a read of the declared table `name` gets: in server mode with its path
    /// placement confined by the server's roots and prefixes.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a confinement setting that does not parse.
    pub(crate) fn scan_inputs(&self, name: &[String]) -> Result<ScanInputs, KrishivError> {
        if self.confine {
            crate::catalog::confined_inputs(self.inputs.clone(), name)
        } else {
            Ok(self.inputs.clone())
        }
    }
}

impl fmt::Debug for DeclaredLoads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeclaredLoads")
            .field(
                "loaded",
                &self
                    .loaded
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .keys()
                    .collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

impl DeclaredLoads {
    pub(crate) fn new(inputs: QueryInputs) -> Self {
        Self {
            inputs: Some(inputs),
            ..Self::default()
        }
    }

    pub(crate) fn inputs(&self) -> Option<&QueryInputs> {
        self.inputs.as_ref()
    }

    fn record(&self, key: DeclaredKey, table: Arc<dyn DeclaredTable>) {
        self.loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, table);
    }

    /// The table a scan of `key` reads, when a declared catalog loaded it in this query.
    ///
    /// Analysing a resolved plan again loads a scan's pin, so the table is recorded as a snapshot
    /// read while the scan keeps the branch or current selector it was written with. When no key
    /// matches, the table loaded for the same name and pin serves.
    pub(crate) fn loaded(&self, key: &DeclaredKey) -> Option<Arc<dyn DeclaredTable>> {
        let loaded = self.loaded.lock().unwrap_or_else(PoisonError::into_inner);
        loaded
            .get(key)
            .or_else(|| {
                let pin = key.pin?;
                let same = |held: &&DeclaredKey| held.name == key.name && held.pin == Some(pin);
                loaded.keys().find(same).and_then(|held| loaded.get(held))
            })
            .cloned()
    }

    /// The provider opened for `key`.
    pub(crate) fn opened(&self, key: &DeclaredKey) -> Option<Arc<dyn TableProvider>> {
        self.opened
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned()
    }

    pub(crate) fn put_opened(&self, key: DeclaredKey, provider: Arc<dyn TableProvider>) {
        self.opened
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, provider);
    }
}

impl Catalog for DeclaredCatalog {
    fn name(&self) -> &str {
        &self.0.decl.name
    }

    fn epoch(&self) -> u64 {
        self.0
            .built
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or(0, |c| c.epoch())
    }

    fn base_table(&self, id: &TableIdent) -> Option<TableIdent> {
        // Only a name with a table in its namespace has a base table, so any
        // other name does not build the catalog here: the load must be the
        // one that sees (and raises) a failed build.
        if id.namespace.len() < 2 {
            return None;
        }
        self.0.catalog().ok()?.base_table(id)
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            let inputs = self.inputs_of(id)?;
            let Some(loaded) = catalog
                .load_declared_with(&self.1, id, read, form, inputs)
                .await?
            else {
                self.record_view(id, form.case_sensitive).await?;
                return Ok(None);
            };
            if let Some(table) = loaded.table {
                self.2.record(DeclaredKey::of(&loaded.meta), table);
            }
            Ok(Some(loaded.meta))
        })
    }

    fn capabilities(&self) -> CatalogCapabilities {
        let mut capabilities = CatalogCapabilities::default();
        if self.writer().is_some() {
            capabilities.namespaces = true;
            capabilities.writes = true;
        }
        capabilities
    }

    fn as_write(&self) -> Option<&dyn CatalogWrite> {
        // A build that fails is not "no write half": the forwarding call raises the real failure
        // (a secret that does not resolve) instead of a refusal naming `option.write`.
        match self.0.catalog() {
            Ok(c) => c.as_write().is_some().then_some(self),
            Err(_) => Some(self),
        }
    }

    fn as_soft_delete(&self) -> Option<&dyn CatalogSoftDelete> {
        // Whether the built catalog keeps dropped objects is known once it is built, which a
        // lookup must not do: the calls below refuse when it does not.
        Some(self)
    }

    fn as_views(&self) -> Option<&dyn CatalogViews> {
        Some(self)
    }

    fn as_sql_views(&self) -> Option<&dyn ViewCatalog> {
        // A probe never builds: a build it failed would be dropped here and tried again by the
        // forwarding call. Until the catalog is built, the calls answer for one without views.
        let built = self.0.built.lock().unwrap_or_else(PoisonError::into_inner);
        match built.as_ref() {
            Some(c) => c.as_sql_views().is_some().then_some(self),
            None => Some(self),
        }
    }
}

impl DeclaredCatalog {
    /// What the current query reads the relation `id` with; `None` outside a query.
    fn inputs_of(&self, id: &TableIdent) -> Result<Option<ScanInputs>, KrishivError> {
        let Some(query) = self.2.inputs() else {
            return Ok(None);
        };
        let mut name = vec![self.0.decl.name.clone()];
        name.extend(id.namespace.iter().cloned());
        name.push(id.name.clone());
        query.scan_inputs(&name).map(Some)
    }

    /// The built catalog when it has a write half. Building connects to nothing; a build that fails
    /// is no write half here, and the call that follows raises the failure.
    fn writer(&self) -> Option<Arc<dyn CallerCatalog>> {
        self.0.catalog().ok().filter(|c| c.as_write().is_some())
    }

    fn refuse(&self, operation: &str) -> KrishivError {
        krishiv_common::error::UnsupportedFeatureCatalogOperation {
            catalog_name: format!("`{}`", self.0.decl.name),
            operation: operation.to_owned(),
        }
        .into()
    }
}

impl CatalogWrite for DeclaredCatalog {
    fn replaces_tables(&self) -> Result<bool, KrishivError> {
        Ok(self
            .0
            .catalog()?
            .as_write()
            .is_some_and(CallerWrite::replaces_tables))
    }

    fn creates_iceberg(&self) -> Result<bool, KrishivError> {
        Ok(self
            .0
            .catalog()?
            .as_write()
            .is_some_and(CallerWrite::creates_iceberg))
    }

    fn create_namespace<'a>(
        &'a self,
        namespace: &'a [String],
        info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            let Some(w) = catalog.as_write() else {
                return Err(self.refuse("CREATE SCHEMA"));
            };
            w.create_namespace(&self.1, namespace, info).await
        })
    }

    fn alter_namespace<'a>(
        &'a self,
        namespace: &'a [String],
        changes: &'a [NamespaceChange],
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            let Some(w) = catalog.as_write() else {
                return Err(self.refuse("ALTER SCHEMA"));
            };
            match w.alter_namespace(&self.1, namespace, changes) {
                Some(altered) => altered.await,
                None => Err(self.refuse("ALTER SCHEMA")),
            }
        })
    }

    fn drop_namespace<'a>(
        &'a self,
        namespace: &'a [String],
        cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            let Some(w) = catalog.as_write() else {
                return Err(self.refuse("DROP SCHEMA"));
            };
            w.drop_namespace(&self.1, namespace, cascade).await
        })
    }

    fn create_table<'a>(
        &'a self,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            let Some(w) = catalog.as_write() else {
                return Err(self.refuse("CREATE TABLE"));
            };
            let inputs = match self.2.inputs() {
                Some(query) => {
                    let mut name = vec![self.0.decl.name.clone()];
                    name.extend(info.ident.namespace.iter().cloned());
                    name.push(info.ident.name.clone());
                    Some(query.scan_inputs(&name)?)
                }
                None => None,
            };
            w.create_table_with(&self.1, info, mode, inputs).await
        })
    }

    fn alter_table<'a>(
        &'a self,
        _id: &'a TableIdent,
        _expected: TableVersion,
        _changes: &'a [TableChange],
    ) -> BoxFuture<'a, Result<TableMeta, KrishivError>> {
        Box::pin(async move { Err(self.refuse("ALTER TABLE")) })
    }

    fn drop_table<'a>(
        &'a self,
        id: &'a TableIdent,
        purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            let Some(w) = catalog.as_write() else {
                return Err(self.refuse("DROP TABLE"));
            };
            w.drop_table(&self.1, id, purge).await
        })
    }

    fn rename_table<'a>(
        &'a self,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            let Some(w) = catalog.as_write() else {
                return Err(self.refuse("ALTER TABLE .. RENAME"));
            };
            w.rename_table(&self.1, from, to).await
        })
    }
}

/// The refusal of a declared catalog that keeps no dropped objects.
fn no_soft_delete(catalog: &str, statement: String) -> KrishivError {
    krishiv_common::error::KrishivCatalogSoftDeleteUnsupported {
        statement,
        catalog: catalog.to_owned(),
    }
    .into()
}

impl CatalogSoftDelete for DeclaredCatalog {
    fn list_dropped<'a>(
        &'a self,
        kind: DroppedKind,
        scope: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<DroppedObject>, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_soft_delete() {
                Some(sd) => sd.list_dropped(&self.1, kind, scope).await,
                None => Err(no_soft_delete(
                    &self.0.decl.name,
                    format!("SHOW {}S DROPPED", kind_word(kind)),
                )),
            }
        })
    }

    fn undrop<'a>(
        &'a self,
        kind: DroppedKind,
        name: &'a [String],
        id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_soft_delete() {
                Some(sd) => sd.undrop(&self.1, kind, name, id).await,
                None => Err(no_soft_delete(
                    &self.0.decl.name,
                    format!("UNDROP {}", kind_word(kind)),
                )),
            }
        })
    }
}

fn kind_word(kind: DroppedKind) -> &'static str {
    match kind {
        DroppedKind::Table => "TABLE",
        DroppedKind::Schema => "SCHEMA",
        DroppedKind::Catalog => "CATALOG",
    }
}

/// The declared catalogs of one runtime (see the module docs).
pub struct CatalogRegistry {
    mode: DeclMode,
    default: Option<String>,
    warnings: Vec<String>,
    /// By name, sorted.
    catalogs: BTreeMap<String, Arc<Declared>>,
}

impl fmt::Debug for CatalogRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogRegistry")
            .field("mode", &self.mode)
            .field("default", &self.default)
            .field("catalogs", &self.catalogs.values().collect::<Vec<_>>())
            .finish()
    }
}

/// The settings key of `field` of catalog `name`.
fn key_of(name: &str, field: &str) -> String {
    format!("{CATALOG_PREFIX}{name}.{field}")
}

/// A built declared catalog with the caller its calls carry.
pub(crate) type BuiltCatalog = (Arc<dyn CallerCatalog>, CatalogCaller);

impl CatalogRegistry {
    /// No declared catalogs (an embedded runtime built without a [`CatalogSetup`]).
    #[must_use]
    pub fn empty(mode: DeclMode) -> Self {
        Self {
            mode,
            default: None,
            warnings: Vec::new(),
            catalogs: BTreeMap::new(),
        }
    }

    /// The registry of `setup` for a runtime with `config` and `egress` (startup validation,
    /// R14). Warnings (options accepted and ignored) are logged once, never with a value.
    ///
    /// # Errors
    /// Every refusal of [`CatalogDeclarations::parse`] (a type without a factory in this build
    /// is `KRISHIV_UNSUPPORTED_FEATURE` naming the type and the catalog); a secret reference
    /// that does not resolve (`KRISHIV_INVALID_CONFIG_VALUE` naming the key); a zero
    /// `krishiv.catalog.vendedDefaultTtl` with a `storage = vended` catalog
    /// (`KRISHIV_INVALID_CONFIG_VALUE`); a factory's own refusal ([`CatalogFactory::validate`]).
    pub(crate) fn build(
        setup: CatalogSetup,
        config: &Config,
        egress: &Arc<EgressPolicy>,
    ) -> Result<Self, KrishivError> {
        let factories: BTreeMap<CatalogType, Arc<dyn CatalogFactory>> =
            setup.factories.into_iter().map(|f| (f.kind(), f)).collect();
        let compiled: Vec<CatalogType> = factories.keys().copied().collect();
        let declarations = CatalogDeclarations::parse(
            setup.settings.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            setup.mode,
            &compiled,
            Some(egress),
        )?;
        let deps = Arc::new(CatalogDeps::of(setup.mode, egress, config));
        let mut catalogs = BTreeMap::new();
        for decl in declarations.catalogs {
            // `parse` refused every type without a factory.
            let Some(factory) = factories.get(&decl.kind) else {
                return Err(crate::session::internal(format!(
                    "no factory for catalog type {}",
                    decl.kind.name()
                )));
            };
            check_secrets(&decl)?;
            if decl.storage == CatalogStorage::Vended {
                check_vended_ttl(config)?;
            }
            factory.validate(&decl, &deps)?;
            catalogs.insert(
                decl.name.clone(),
                Arc::new(Declared {
                    decl,
                    factory: Arc::clone(factory),
                    deps: Arc::clone(&deps),
                    built: Mutex::new(None),
                }),
            );
        }
        for w in &declarations.warnings {
            tracing::warn!(target: "krishiv::catalog", "{w}");
        }
        for d in catalogs.values() {
            if d.decl.auth.delegation() == Some(Delegation::Forward) {
                // §3.3: an operator sees every catalog that receives users' own tokens.
                tracing::info!(
                    target: "krishiv::catalog",
                    catalog = d.decl.name.as_str(),
                    "catalog forwards users' own tokens (auth = delegated, delegation = forward)"
                );
            }
        }
        Ok(Self {
            mode: setup.mode,
            default: declarations
                .default
                .filter(|d| d != crate::catalog::CATALOG),
            warnings: declarations.warnings,
            catalogs,
        })
    }

    /// Where the declarations came from: in server mode the declaration keys are startup only.
    #[must_use]
    pub fn mode(&self) -> DeclMode {
        self.mode
    }

    /// `krishiv.catalog.default` when it names a declared catalog (`None`: `spark_catalog`).
    #[must_use]
    pub fn default_catalog(&self) -> Option<&str> {
        self.default.as_deref()
    }

    /// The startup warnings (options accepted and ignored), never carrying a value.
    #[must_use]
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// Every declaration, sorted by name, whoever sees it (readiness checks, T066).
    pub fn declarations(&self) -> impl Iterator<Item = &CatalogDecl> {
        self.catalogs.values().map(|d| &d.decl)
    }

    /// The declarations a principal of `tenant` sees, sorted by name.
    pub fn visible<'a>(&'a self, tenant: Option<&'a str>) -> impl Iterator<Item = &'a CatalogDecl> {
        self.declarations().filter(move |d| d.visible_to(tenant))
    }

    /// The catalog `name` as a principal of `tenant` sees it, or `None`.
    ///
    /// The catalog `name` (any letter case) as a principal of `tenant` sees it: `None` when it is
    /// not declared or not visible, the same answer either way (hidden means absent).
    /// It answers as the server: a `delegated` catalog fails every call for want of a user token,
    /// and a catalog with `option.actAsUser` for want of an end user to name.
    #[must_use]
    pub fn catalog(&self, name: &str, tenant: Option<&str>) -> Option<Arc<dyn Catalog>> {
        self.catalog_for(
            name,
            tenant,
            None,
            None,
            SparkProfile::default(),
            &Arc::default(),
        )
    }

    /// [`Self::catalog`] for `principal` with its session's latest authentication `inbound`.
    fn catalog_for(
        &self,
        name: &str,
        tenant: Option<&str>,
        principal: Option<&Principal>,
        inbound: Option<&Inbound>,
        profile: SparkProfile,
        loads: &Arc<DeclaredLoads>,
    ) -> Option<Arc<dyn Catalog>> {
        let declared = self.catalogs.get(&name.to_ascii_lowercase())?;
        if !declared.decl.visible_to(tenant) {
            return None;
        }
        let caller = caller_of(&declared.decl, principal, inbound).with_profile(profile);
        Some(Arc::new(DeclaredCatalog(
            Arc::clone(declared),
            caller,
            Arc::clone(loads),
        )) as Arc<dyn Catalog>)
    }

    /// The built catalog `name` (any letter case) a principal of `tenant` sees, with its caller.
    ///
    /// # Errors
    /// The catalog's build failure.
    fn built_for(
        &self,
        name: &str,
        tenant: Option<&str>,
        principal: Option<&Principal>,
        inbound: Option<&Inbound>,
        profile: SparkProfile,
    ) -> Option<Result<BuiltCatalog, KrishivError>> {
        let declared = self.catalogs.get(&name.to_ascii_lowercase())?;
        if !declared.decl.visible_to(tenant) {
            return None;
        }
        let caller = caller_of(&declared.decl, principal, inbound).with_profile(profile);
        Some(declared.catalog().map(|c| (c, caller)))
    }
}

/// Who calls `decl`'s catalog (§3.2): a delegated catalog and a token catalog acting for its users
/// (`option.actAsUser`) tell callers apart by the session's principal; for the others the key is the
/// catalog. A user token goes only to a delegated catalog.
fn caller_of(
    decl: &CatalogDecl,
    principal: Option<&Principal>,
    inbound: Option<&Inbound>,
) -> CatalogCaller {
    match (&decl.auth, principal) {
        (CatalogAuth::Delegated { .. }, Some(p)) => CatalogCaller::new(
            IdentityKey::of(decl.name.clone(), p),
            inbound.map(|i| i.method),
            inbound.and_then(|i| i.credential.clone()),
        ),
        // A catalog that takes the server's token and acts for the call's user (`option.actAsUser`,
        // checked at build time by its factory) needs the user's identity, and no user token.
        (CatalogAuth::Token(_), Some(p)) if acts_as_user(decl) => CatalogCaller::new(
            IdentityKey::of(decl.name.clone(), p),
            inbound.map(|i| i.method),
            None,
        ),
        _ => CatalogCaller::server(decl.name.clone()),
    }
}

/// `option.actAsUser` of `decl` is on. The factory refuses any value but `true` or `false` when the
/// catalog is built, so a malformed value never reaches a call.
fn acts_as_user(decl: &CatalogDecl) -> bool {
    decl.options
        .get("actAsUser")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
}

/// Resolves every secret reference of `decl` once, so a missing variable or an unsafe file stops
/// startup instead of the first query; the values are dropped (the factory resolves again).
fn check_secrets(decl: &CatalogDecl) -> Result<(), KrishivError> {
    match &decl.auth {
        CatalogAuth::None => {}
        CatalogAuth::Token(r) => drop(r.resolve(&key_of(&decl.name, "token"))?),
        CatalogAuth::ClientCredentials { client_secret, .. } => {
            drop(client_secret.resolve(&key_of(&decl.name, "clientSecret"))?);
        }
        CatalogAuth::Delegated { actor, .. } => {
            if let Some(a) = actor {
                drop(
                    a.client_secret
                        .resolve(&key_of(&decl.name, "clientSecret"))?,
                );
            }
        }
    }
    Ok(())
}

/// The declared catalogs as one session's principal sees them: what name resolution, the
/// listings and `system.catalogs` read.
#[derive(Debug, Clone)]
pub(crate) struct DeclaredView {
    registry: Arc<CatalogRegistry>,
    tenant: Option<String>,
    /// The session's principal, for the identity keys of delegated catalogs and of token catalogs
    /// with `option.actAsUser`.
    principal: Option<Arc<Principal>>,
    /// The session's latest authentication, snapshotted for this view's query.
    inbound: Option<Inbound>,
    /// The Spark version the session answers as.
    profile: SparkProfile,
    /// The declared tables this view's query loaded.
    loads: Arc<DeclaredLoads>,
    /// `krishiv.system.catalog`: the catalog behind the three-part `system.jobs` names.
    records: Option<String>,
}

impl Default for DeclaredView {
    fn default() -> Self {
        Self {
            registry: Arc::new(CatalogRegistry::empty(DeclMode::Embedded)),
            tenant: None,
            principal: None,
            inbound: None,
            profile: SparkProfile::default(),
            loads: Arc::default(),
            records: None,
        }
    }
}

/// One row of `system.catalogs`: no URI, no credential, ever.
pub(crate) struct CatalogRow {
    pub(crate) name: String,
    pub(crate) kind: &'static str,
    pub(crate) auth: &'static str,
    pub(crate) storage: &'static str,
    /// The delegation form of a `delegated` catalog; `None` otherwise.
    pub(crate) delegation: Option<&'static str>,
    pub(crate) default: bool,
}

impl DeclaredView {
    pub(crate) fn new(
        registry: Arc<CatalogRegistry>,
        principal: Arc<Principal>,
        inbound: Option<Inbound>,
        profile: SparkProfile,
    ) -> Self {
        Self {
            registry,
            tenant: principal.tenant.clone(),
            principal: Some(principal),
            inbound,
            profile,
            loads: Arc::default(),
            records: None,
        }
    }

    /// This view with `name` as the catalog behind the `system.jobs` names (E10).
    pub(crate) fn with_records(mut self, name: Option<String>) -> Self {
        self.records = name;
        self
    }

    /// That catalog as this view's principal sees it: `None` when the setting is unset, or names
    /// a catalog that is not declared or is hidden.
    pub(crate) fn records(&self) -> Option<Arc<dyn Catalog>> {
        self.catalog(self.records.as_deref()?)
    }

    /// Whether what a declared catalog's tables read is confined to the server's roots and
    /// prefixes (server mode).
    pub(crate) fn confines(&self) -> bool {
        self.registry.mode() == DeclMode::Server
    }

    /// This view for one query reading with `inputs`.
    pub(crate) fn for_query(mut self, inputs: ScanInputs, write: bool) -> Self {
        let confine = self.registry.mode() == DeclMode::Server;
        self.loads = Arc::new(DeclaredLoads::new(QueryInputs {
            inputs,
            confine,
            write,
        }));
        self
    }

    /// The declared tables this view's query loaded.
    pub(crate) fn loads(&self) -> &Arc<DeclaredLoads> {
        &self.loads
    }

    /// The visible catalog `name`, answering this view's caller.
    pub(crate) fn catalog(&self, name: &str) -> Option<Arc<dyn Catalog>> {
        self.registry.catalog_for(
            name,
            self.tenant.as_deref(),
            self.principal.as_deref(),
            self.inbound.as_ref(),
            self.profile,
            &self.loads,
        )
    }

    /// The visible catalog `name`, built, with this view's caller (refresh, listings).
    pub(crate) fn built(&self, name: &str) -> Option<Result<BuiltCatalog, KrishivError>> {
        self.registry.built_for(
            name,
            self.tenant.as_deref(),
            self.principal.as_deref(),
            self.inbound.as_ref(),
            self.profile,
        )
    }

    /// Stages the table `info` names, for a `CREATE TABLE ... AS SELECT`: the catalog holds it
    /// only once the query's write commits, and this query loads it as its write target. `None`
    /// when it exists and `mode` leaves it.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE` when the catalog cannot stage a table; the catalog's failures.
    pub(crate) async fn stage_create(
        &self,
        info: TableInfo,
        mode: CreateMode,
    ) -> Result<Option<TableMeta>, KrishivError> {
        let name = info.ident.catalog.clone();
        let refused = || -> KrishivError {
            krishiv_common::error::UnsupportedFeatureCatalogOperation {
                catalog_name: format!("`{name}`"),
                operation: "CREATE TABLE ... AS SELECT".to_owned(),
            }
            .into()
        };
        let (catalog, caller) = self.built(&name).ok_or_else(refused)??;
        let inputs = self
            .loads
            .inputs()
            .ok_or_else(refused)?
            .scan_inputs(&info.ident.parts())?;
        let stage = catalog
            .as_write()
            .and_then(|w| w.stage_create_table(&caller, info, mode, inputs))
            .ok_or_else(refused)?;
        let Some(loaded) = stage.await? else {
            return Ok(None);
        };
        if let Some(table) = loaded.table {
            self.loads.record(DeclaredKey::of(&loaded.meta), table);
        }
        Ok(Some(loaded.meta))
    }

    /// The canonical name of the visible catalog `name` (any letter case).
    pub(crate) fn canonical(&self, name: &str) -> Option<String> {
        self.registry
            .visible(self.tenant.as_deref())
            .find(|d| d.name.eq_ignore_ascii_case(name))
            .map(|d| d.name.clone())
    }

    /// The visible catalogs' names, sorted.
    pub(crate) fn names(&self) -> Vec<String> {
        self.registry
            .visible(self.tenant.as_deref())
            .map(|d| d.name.clone())
            .collect()
    }

    /// The rows of `system.catalogs`.
    pub(crate) fn rows(&self) -> Vec<CatalogRow> {
        let default = self.registry.default_catalog();
        self.registry
            .visible(self.tenant.as_deref())
            .map(|d| CatalogRow {
                name: d.name.clone(),
                kind: d.kind.name(),
                auth: d.auth.name(),
                storage: d.storage.name(),
                delegation: d.auth.delegation().map(Delegation::name),
                default: default == Some(d.name.as_str()),
            })
            .collect()
    }
}

impl crate::Session {
    /// [`Self::declared_catalogs`] for a statement on views, which runs outside a query: with what a
    /// catalog reads and writes a view's metadata file with.
    pub(crate) fn declared_view_catalogs(&self) -> DeclaredView {
        self.declared_catalogs()
            .for_query(self.procedure_inputs(), self.write_open)
    }

    /// The declared catalogs as this session's principal sees them.
    pub(crate) fn declared_catalogs(&self) -> DeclaredView {
        // The statement's own request first, else the session's latest RPC. A statement handle
        // that outlives its RPC (a long operation) keeps that token, secret-typed and wiped on
        // drop, until the handle goes: the snapshot is the design's (one credential per query),
        // and once the token expires no new exchange is made with it.
        let inbound = self.request_inbound.clone().or_else(|| {
            self.state
                .inbound
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        });
        DeclaredView::new(
            Arc::clone(&self.state.runtime.catalogs),
            Arc::clone(&self.state.principal),
            inbound,
            self.state.conf.profile(),
        )
        .with_records(
            self.state
                .runtime
                .config
                .get(&krishiv_common::config::SYSTEM_CATALOG)
                .and_then(|v| v.as_str().map(str::to_owned)),
        )
    }

    /// Records how the session's latest RPC authenticated and the user token it carried (an
    /// OIDC token or a signed assertion; `None` for a static token, a certificate or plain act-as
    /// metadata), for its `delegated` catalogs. The most recent call wins,
    /// as the per-RPC baggage does: a fresher token replaces the stored one (a token of another
    /// principal never reaches this session, whose owner is fixed). Queries take it when they
    /// start.
    pub fn set_inbound_credential(&self, method: Method, credential: Option<InboundCredential>) {
        *self
            .state
            .inbound
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Inbound { method, credential });
    }

    /// A handle of this session for one request: whatever it runs reaches the `delegated` catalogs
    /// with that request's authentication and user token (see [`Self::set_inbound_credential`],
    /// which records the session's latest instead). Two requests of one session at the same time
    /// each use their own. The session's state is shared, as with every clone.
    #[must_use]
    pub fn with_inbound_credential(
        &self,
        method: Method,
        credential: Option<InboundCredential>,
    ) -> Self {
        let mut handle = self.clone();
        handle.request_inbound = Some(Inbound { method, credential });
        handle
    }

    /// The namespaces directly under `parent` of the declared catalog `catalog` (any letter case)
    /// as the current caller sees them (design P3-T067 §3.5, PR-58b), only those this session's
    /// principal may list (P3-T062 §2.4: the rule of [`Self::declared_namespace_listed`]);
    /// `None` when `catalog` is no declared catalog this principal sees.
    ///
    /// # Errors
    /// The catalog's failure; `SCHEMA_NOT_FOUND` for a `parent` it does not have or the principal
    /// may not list (ADR 0046 §8: no existence oracle).
    pub(crate) async fn declared_namespaces(
        &self,
        catalog: &str,
        parent: &[String],
    ) -> Option<Result<Vec<Vec<String>>, KrishivError>> {
        let built = self.declared_catalogs().built(catalog)?;
        let name = self.declared_catalogs().canonical(catalog)?;
        Some(
            async {
                let (built, caller) = built?;
                if !parent.is_empty() && !self.declared_namespace_listed(&name, parent).await {
                    return Err(schema_not_found(catalog, parent));
                }
                let Some(found) = built
                    .list_namespaces(&caller, parent)
                    .await
                    .map_err(|e| names_catalog(e, catalog))?
                else {
                    return Err(schema_not_found(catalog, parent));
                };
                let mut out = Vec::with_capacity(found.len());
                for n in found {
                    if self.declared_namespace_listed(&name, &n).await {
                        out.push(n);
                    }
                }
                Ok(out)
            }
            .await,
        )
    }

    /// The tables of `namespace` of the declared catalog `catalog`, as [`Self::declared_namespaces`]:
    /// only those this session's principal may list ([`Session::may_list`]); `SCHEMA_NOT_FOUND`
    /// for a namespace it may not list.
    pub(crate) async fn declared_tables(
        &self,
        catalog: &str,
        namespace: &[String],
    ) -> Option<Result<Vec<String>, KrishivError>> {
        let built = self.declared_catalogs().built(catalog)?;
        let name = self.declared_catalogs().canonical(catalog)?;
        Some(
            async {
                let (built, caller) = built?;
                // A namespace the grants hide answers as a missing one before the catalog is
                // asked (no existence oracle, no outbound call for it, ADR 0046 §8). A table the
                // grants list implies its namespace is listed, so nothing listable is lost.
                if self.state.grants.is_some()
                    && !self.declared_namespace_listed(&name, namespace).await
                {
                    return Err(schema_not_found(catalog, namespace));
                }
                let Some(found) = built
                    .list_tables(&caller, namespace)
                    .await
                    .map_err(|e| names_catalog(e, catalog))?
                else {
                    return Err(schema_not_found(catalog, namespace));
                };
                Ok(self.listed_declared_tables(&name, namespace, found).await)
            }
            .await,
        )
    }

    /// The tables among `names` of `namespace` of the declared catalog `catalog` (its canonical
    /// name) that this session's principal may list.
    async fn listed_declared_tables(
        &self,
        catalog: &str,
        namespace: &[String],
        names: Vec<String>,
    ) -> Vec<String> {
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let securable = Securable::Table(TableIdent {
                catalog: catalog.to_owned(),
                namespace: namespace.to_vec(),
                name: name.clone(),
            });
            if self.may_list(&securable).await {
                out.push(name);
            }
        }
        out
    }

    /// Whether this session's principal may see the namespace `namespace` of the declared catalog
    /// `catalog` (its canonical name) in a listing, by the session catalog's rule
    /// ([`Session::may_list_namespace`]): it may list the namespace, or, under the `grants`
    /// provider, it owns or holds a grant on something under it at any depth (a nested
    /// namespace, a table, a column; `GrantsPolicy::namespace_listable`). Decided from the grant
    /// state alone: no catalog call, so one namespace the catalog refuses cannot fail a listing.
    async fn declared_namespace_listed(&self, catalog: &str, namespace: &[String]) -> bool {
        let securable = declared_namespace(catalog, namespace);
        if let Some(listed) = self
            .state
            .grants
            .as_ref()
            .and_then(|g| g.namespace_listable(&self.state.principal, &securable))
        {
            return listed;
        }
        self.may_list(&securable).await
    }

    /// Every catalog this session sees, sorted: `spark_catalog`, `system` and the visible
    /// declared ones (`SHOW CATALOGS`, `spark.catalog.listCatalogs`).
    pub(crate) fn catalog_names(&self) -> Vec<String> {
        let mut names = vec![
            crate::catalog::CATALOG.to_owned(),
            crate::system::SYSTEM.to_owned(),
        ];
        names.extend(self.declared_catalogs().names());
        names.sort();
        names
    }

    /// `SHOW CURRENT NAMESPACE`'s row: the current catalog and namespace; `system` shows none, a
    /// declared catalog the namespace `USE` named in it, each part quoted when needed (Spark
    /// 4.1: `db.inner`; `''` after `USE ice`).
    pub(crate) fn current_namespace_row(&self) -> Vec<Option<String>> {
        let (catalog, namespace) = self.state.catalog.position_parts();
        if catalog == crate::catalog::CATALOG {
            return vec![Some(catalog), namespace.into_iter().next()];
        }
        let rule = self.state.profile.name_rule();
        let shown = namespace
            .iter()
            .map(|p| krishiv_common::names::quote_if_needed(p, rule))
            .collect::<Vec<_>>()
            .join(".");
        vec![Some(catalog), Some(shown)]
    }

    /// The current catalog's canonical name when it is a declared one.
    pub(crate) fn declared_current(&self) -> Option<String> {
        let catalog = self.state.catalog.current_catalog();
        (!crate::system::is_system(&catalog) && catalog != crate::catalog::CATALOG)
            .then_some(catalog)
    }
}

/// `SCHEMA_NOT_FOUND` for `namespace` of the declared catalog `catalog`.
pub(crate) fn schema_not_found(catalog: &str, namespace: &[String]) -> KrishivError {
    let quote = |p: &str| format!("`{}`", p.replace('`', "``"));
    krishiv_common::error::SchemaNotFound {
        schema_name: std::iter::once(catalog)
            .chain(namespace.iter().map(String::as_str))
            .map(quote)
            .collect::<Vec<_>>()
            .join("."),
    }
    .into()
}

/// `e` naming `catalog` when it is the refusal of a catalog that lists nothing.
fn names_catalog(e: KrishivError, catalog: &str) -> KrishivError {
    if e.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE" {
        return krishiv_common::error::KrishivUnsupportedFeature {
            feature: format!(
                "listing the namespaces and tables of the declared catalog `{}`",
                catalog.replace('`', "``")
            ),
        }
        .into();
    }
    e
}

/// The securable of the namespace `namespace` of the catalog `catalog`.
fn declared_namespace(catalog: &str, namespace: &[String]) -> Securable {
    let mut parts = Vec::with_capacity(namespace.len() + 1);
    parts.push(catalog.to_owned());
    parts.extend_from_slice(namespace);
    Securable::Namespace(parts)
}
