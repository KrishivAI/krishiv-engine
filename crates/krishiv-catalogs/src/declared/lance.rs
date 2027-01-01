// SPDX-License-Identifier: Apache-2.0
//! [`LanceFactory`], the session registry's `lance` factory (feature `lance-namespace-session`; design `lance.md`
//! row 17): a Lance Namespace per declared catalog. An `http(s)` `uri` is a server, asked for the session's caller;
//! any other `uri` is a directory with one folder per table, read through the runtime's stores. A directory has no
//! namespaces, and SQL names a declared table with one, so its tables are in the fixed namespace `default`.
//!
//! It answers which tables there are and where. Reading a table's rows needs Lance's reader, which this build does not
//! have yet: a scan is refused by name. With `option.write = true`, `DROP TABLE` takes a table out of the catalog and
//! keeps its files, `DROP TABLE … PURGE` deletes them, and a server also creates and drops namespaces and registers
//! an existing table (`CREATE TABLE … LOCATION`). `option.apiKey = true` sends `token` as `x-api-key`.
//!
//! Names are case sensitive, as Lance Namespace's are. Nothing is kept between calls.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use krishiv_common::error::{
    KrishivCatalogFailure, KrishivCatalogTableUnsupported, KrishivError, KrishivInvalidConfigValue,
    SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
};
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{
    BoxFuture, CreateMode, NameForm, NamespaceInfo, TableIdent, TableInfo, TableMeta,
};
use krishiv_session::catalog_decl::{
    CatalogAuth, CatalogDecl, CatalogStorage, CatalogType, is_http,
};
use krishiv_session::catalog_registry::{
    CallerCatalog, CallerWrite, CatalogCaller, CatalogDeps, CatalogFactory,
};
use krishiv_store::{PolicyConnector, Redirects};

use super::{bool_option, key_of, quoted, rest_auth, rest_caller, unsupported, writes};
use crate::lance_namespace::{
    NamespaceAuth, NamespaceClient, NamespaceConfig, NamespaceDirectory, NamespaceLimits,
    NamespaceTable, NamespaceWriteError,
};

/// Builds `lance` catalogs over Krishiv's Lance Namespace client and directory reader.
#[derive(Debug, Default, Clone, Copy)]
pub struct LanceFactory;

fn invalid(decl: &CatalogDecl, field: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: "(not shown)".to_owned(),
        key: format!("\"{}\"", key_of(decl, field)),
        reason: reason.to_owned(),
    }
    .into()
}

fn uri(decl: &CatalogDecl) -> Result<&str, KrishivError> {
    decl.uri
        .as_deref()
        .ok_or_else(|| invalid(decl, "uri", "this catalog type needs a uri"))
}

/// What both forms refuse: a setting that would otherwise do nothing without a word.
fn check(decl: &CatalogDecl) -> Result<(), KrishivError> {
    writes(decl)?;
    let api_key = bool_option(decl, "apiKey", false)?;
    if decl.warehouse.is_some() {
        return Err(invalid(
            decl,
            "warehouse",
            "a lance catalog has no warehouse: its uri names the server or the root directory",
        ));
    }
    if decl.storage == CatalogStorage::Vended {
        return Err(invalid(
            decl,
            "storage",
            "a lance catalog does not read with credentials the catalog vends; use allowed-prefixes",
        ));
    }
    if !is_http(uri(decl)?) && decl.auth != CatalogAuth::None {
        return Err(invalid(
            decl,
            "auth",
            "a directory of Lance tables is read with the storage's own settings; auth is for a server",
        ));
    }
    if api_key && !matches!(decl.auth, CatalogAuth::Token(_)) {
        return Err(invalid(
            decl,
            "option.apiKey",
            "it sends `token` as an API key, so it needs a token",
        ));
    }
    Ok(())
}

/// The client configuration of a server `decl` declares; secrets are resolved only with `resolve`.
fn server_config(
    decl: &CatalogDecl,
    deps: &CatalogDeps,
    resolve: bool,
) -> Result<NamespaceConfig, KrishivError> {
    let uri = uri(decl)?;
    let mut config = NamespaceConfig::new(uri)?;
    config.auth = match &decl.auth {
        CatalogAuth::Token(_) if bool_option(decl, "apiKey", false)? => {
            NamespaceAuth::ApiKey(rest_auth(decl, deps, resolve)?)
        }
        _ => NamespaceAuth::Bearer(rest_auth(decl, deps, resolve)?),
    };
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

impl CatalogFactory for LanceFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Lance
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        check(decl)?;
        if is_http(uri(decl)?) {
            server_config(decl, deps, false)?.validate()?;
        } else if let Some(stores) = deps.stores.as_ref() {
            // Opening does not connect; it refuses a root outside the allowed places at startup, not at first use.
            stores.open(&key_of(decl, "uri"), uri(decl)?)?;
        }
        Ok(())
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        check(decl)?;
        let uri = uri(decl)?;
        let source = if is_http(uri) {
            let config = server_config(decl, deps, true)?;
            Source::Server(Arc::new(NamespaceClient::new(decl.name.clone(), config)?))
        } else {
            let stores = deps.stores.as_ref().ok_or_else(|| {
                invalid(
                    decl,
                    "uri",
                    "this runtime opens no storage for its catalogs",
                )
            })?;
            let root = stores.open(&key_of(decl, "uri"), uri)?;
            Source::Directory(NamespaceDirectory::new(
                decl.name.clone(),
                root.store,
                root.path,
                &root.display,
                deps.request_timeout,
                NamespaceLimits::default().max_list_entries,
            ))
        };
        Ok(Arc::new(LanceDeclared {
            name: decl.name.clone(),
            source,
            writes: writes(decl)?,
            changes: AtomicU64::new(0),
        }))
    }
}

#[derive(Debug)]
enum Source {
    Server(Arc<NamespaceClient>),
    Directory(NamespaceDirectory),
}

/// One declared Lance Namespace.
#[derive(Debug)]
struct LanceDeclared {
    name: String,
    source: Source,
    writes: bool,
    /// Changes asked for through this catalog: the epoch, so plans analyzed before one are analyzed again.
    changes: AtomicU64,
}

/// Moves the epoch when dropped: held across a change, so it moves also when the caller's future is cancelled or the
/// answer is lost, since the change may have been made.
struct Moves<'a>(&'a AtomicU64);

impl Drop for Moves<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

fn parts(path: &[String]) -> Vec<&str> {
    path.iter().map(String::as_str).collect()
}

/// The namespace a directory's tables are shown in. The directory format has only an unnamed root, and a table name
/// needs a namespace after its catalog (`lake.default.t`).
const ROOT: &str = "default";

fn is_root(namespace: &[String]) -> bool {
    matches!(namespace, [only] if only == ROOT)
}

fn path_of(id: &TableIdent) -> Vec<String> {
    let mut path = id.namespace.clone();
    path.push(id.name.clone());
    path
}

impl LanceDeclared {
    /// The name of `path` in this catalog, quoted.
    fn relation(&self, path: &[String]) -> String {
        let mut name = quoted(&self.name);
        for part in path {
            name.push('.');
            name.push_str(&quoted(part));
        }
        name
    }

    /// `call` on the blocking pool. The outer error is a call that did not finish.
    async fn blocking<T: Send + 'static>(
        &self,
        client: &Arc<NamespaceClient>,
        relation: String,
        call: impl FnOnce(&NamespaceClient) -> T + Send + 'static,
    ) -> Result<T, KrishivError> {
        let client = Arc::clone(client);
        // Outside a runtime the caller's thread is a blocking one already.
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return Ok(call(&client));
        };
        handle
            .spawn_blocking(move || call(&client))
            .await
            .map_err(|_| {
                // The panic text stays out of the user's error.
                KrishivCatalogFailure {
                    catalog: quoted(&self.name),
                    relation_name: relation,
                    reason: "the call did not finish".to_owned(),
                }
                .into()
            })
    }

    async fn describe(
        &self,
        caller: &CatalogCaller,
        id: &TableIdent,
    ) -> Result<Option<NamespaceTable>, KrishivError> {
        match &self.source {
            Source::Server(client) => {
                let (who, path) = (rest_caller(caller), path_of(id));
                self.blocking(client, self.relation(&path), move |c| {
                    c.describe_table(&who, &parts(&path))
                })
                .await?
            }
            Source::Directory(dir) if is_root(&id.namespace) => dir.describe_table(&id.name).await,
            Source::Directory(_) => Ok(None),
        }
    }

    /// The error of a namespace DDL on a directory, whose only namespace is [`ROOT`].
    fn one_namespace(&self) -> KrishivError {
        unsupported(format!(
            "namespaces in the lance catalog {}: a directory of Lance tables has only the \
             namespace {ROOT}",
            quoted(&self.name)
        ))
    }

    fn schema_error(&self, error: NamespaceWriteError, namespace: &[String]) -> KrishivError {
        let schema_name = self.relation(namespace);
        match error {
            NamespaceWriteError::AlreadyExists => SchemaAlreadyExists { schema_name }.into(),
            NamespaceWriteError::NotFound => SchemaNotFound { schema_name }.into(),
            NamespaceWriteError::NotEmpty => SchemaNotEmpty { schema_name }.into(),
            NamespaceWriteError::Failed(error) => error,
        }
    }

    fn exists_error(&self, id: &TableIdent) -> KrishivError {
        TableOrViewAlreadyExists {
            relation_name: self.relation(&path_of(id)),
        }
        .into()
    }
}

impl CallerCatalog for LanceDeclared {
    fn epoch(&self) -> u64 {
        self.changes.load(Ordering::Acquire)
    }

    fn as_write(&self) -> Option<&dyn CallerWrite> {
        self.writes.then_some(self)
    }

    /// Whether the catalog has the table: nothing is kept, so there is nothing to drop.
    fn refresh<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move { Ok(self.describe(caller, id).await?.is_some()) })
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            // No temporary relation lives here.
            if form.temporary_only {
                return Ok(None);
            }
            let Some(table) = self.describe(caller, id).await? else {
                return Ok(None);
            };
            let relation = self.relation(&path_of(id));
            if table.only_declared == Some(true) {
                return Err(KrishivCatalogFailure {
                    catalog: quoted(&self.name),
                    relation_name: relation,
                    reason: "the catalog holds a location for this table, but nothing has been \
                             written there yet"
                        .to_owned(),
                }
                .into());
            }
            // Krishiv's own refusal: the analyzer shows this class as it is.
            Err(KrishivCatalogTableUnsupported {
                catalog: quoted(&self.name),
                feature: if matches!(read, TableRead::Spec(_) | TableRead::Pinned(_)) {
                    "time travel on a Lance table"
                } else if table.managed_versioning {
                    "a Lance table whose versions the catalog manages"
                } else {
                    "a Lance table: this build has no Lance reader"
                }
                .to_owned(),
                relation_name: relation,
            }
            .into())
        })
    }

    fn list_namespaces<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        Box::pin(async move {
            let Source::Server(client) = &self.source else {
                return Ok(if parent.is_empty() {
                    Some(vec![vec![ROOT.to_owned()]])
                } else {
                    is_root(parent).then(Vec::new)
                });
            };
            let (who, path) = (rest_caller(caller), parent.to_vec());
            let children = self
                .blocking(client, self.relation(parent), move |c| {
                    c.list_namespaces(&who, &parts(&path))
                })
                .await??;
            Ok(children.map(|names| {
                names
                    .into_iter()
                    .map(|name| parent.iter().cloned().chain([name]).collect())
                    .collect()
            }))
        })
    }

    fn list_tables<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async move {
            match &self.source {
                Source::Server(client) => {
                    let (who, path) = (rest_caller(caller), namespace.to_vec());
                    self.blocking(client, self.relation(namespace), move |c| {
                        c.list_tables(&who, &parts(&path))
                    })
                    .await?
                }
                Source::Directory(dir) if is_root(namespace) => dir.list_tables().await.map(Some),
                Source::Directory(_) if namespace.is_empty() => Ok(Some(Vec::new())),
                Source::Directory(_) => Ok(None),
            }
        })
    }
}

impl CallerWrite for LanceDeclared {
    fn create_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let Source::Server(client) = &self.source else {
                return Err(if is_root(namespace) {
                    self.schema_error(NamespaceWriteError::AlreadyExists, namespace)
                } else {
                    self.one_namespace()
                });
            };
            if info.location.is_some() {
                return Err(unsupported(format!(
                    "CREATE SCHEMA with a LOCATION in the lance catalog {}",
                    quoted(&self.name)
                )));
            }
            let mut properties = info.properties;
            if let Some(comment) = info.comment {
                properties.insert("comment".to_owned(), comment);
            }
            let (who, path) = (rest_caller(caller), namespace.to_vec());
            let _moves = Moves(&self.changes);
            self.blocking(client, self.relation(namespace), move |c| {
                c.create_namespace(&who, &parts(&path), &properties)
            })
            .await?
            .map_err(|e| self.schema_error(e, namespace))
        })
    }

    fn drop_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let Source::Server(client) = &self.source else {
                return Err(self.one_namespace());
            };
            let (who, path) = (rest_caller(caller), namespace.to_vec());
            let _moves = Moves(&self.changes);
            self.blocking(client, self.relation(namespace), move |c| {
                c.drop_namespace(&who, &parts(&path), cascade)
            })
            .await?
            .map_err(|e| self.schema_error(e, namespace))
        })
    }

    /// Registers the Lance table at `LOCATION` with a server. A table with columns of its own needs Lance's writer.
    fn create_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let id = info.ident.clone();
            let relation = self.relation(&path_of(&id));
            if self.describe(caller, &id).await?.is_some() {
                return if matches!(mode, CreateMode::IgnoreIfExists) {
                    Ok(false)
                } else {
                    Err(self.exists_error(&id))
                };
            }
            let (Source::Server(client), Some(location), true) = (
                &self.source,
                info.location,
                info.columns.is_empty() && info.partition_columns.is_empty(),
            ) else {
                return Err(unsupported(format!(
                    "creating the Lance table {relation}: this build has no Lance writer, and only a server \
                     registers an existing table (CREATE TABLE with a LOCATION and no columns)"
                )));
            };
            let mut properties = info.properties;
            // The session adds `provider`, from `USING` or its default source. It is no property of the user's.
            let lance = |provider: &String| provider.eq_ignore_ascii_case("lance");
            if !properties.remove("provider").as_ref().is_some_and(lance) {
                return Err(unsupported(format!(
                    "creating {relation} without USING lance: the lance catalog {} holds Lance tables only",
                    quoted(&self.name)
                )));
            }
            if let Some(comment) = info.comment {
                properties.insert("comment".to_owned(), comment);
            }
            let (who, path) = (rest_caller(caller), path_of(&id));
            let _moves = Moves(&self.changes);
            let created = self
                .blocking(client, relation, move |c| {
                    c.register_table(&who, &parts(&path), &location, &properties)
                })
                .await?;
            match created {
                Ok(()) => Ok(true),
                // Someone else created it since the check above.
                Err(NamespaceWriteError::AlreadyExists)
                    if matches!(mode, CreateMode::IgnoreIfExists) =>
                {
                    Ok(false)
                }
                Err(NamespaceWriteError::AlreadyExists) => Err(self.exists_error(&id)),
                Err(e) => Err(self.schema_error(e, &id.namespace)),
            }
        })
    }

    /// Without `purge` the table leaves the catalog and its files stay, as in Lance's Spark connector.
    fn drop_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let _moves = Moves(&self.changes);
            let dropped = match &self.source {
                Source::Server(client) => {
                    let (who, path) = (rest_caller(caller), path_of(id));
                    self.blocking(client, self.relation(&path), move |c| {
                        if purge {
                            c.drop_table(&who, &parts(&path))
                        } else {
                            c.deregister_table(&who, &parts(&path))
                        }
                    })
                    .await?
                }
                Source::Directory(_) if !is_root(&id.namespace) => return Ok(false),
                Source::Directory(dir) if purge => dir.drop_table(&id.name).await,
                Source::Directory(dir) => dir.deregister_table(&id.name).await,
            };
            match dropped {
                Ok(()) => Ok(true),
                Err(NamespaceWriteError::NotFound) => Ok(false),
                Err(e) => Err(self.schema_error(e, &id.namespace)),
            }
        })
    }
}
