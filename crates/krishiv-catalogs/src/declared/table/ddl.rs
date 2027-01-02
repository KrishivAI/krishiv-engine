// SPDX-License-Identifier: Apache-2.0
//! The write half of a declared REST catalog with `option.write = true`: `CREATE SCHEMA`,
//! `ALTER SCHEMA`, `DROP SCHEMA`, `CREATE [OR REPLACE] TABLE`, `REPLACE TABLE` and `DROP TABLE`,
//! with the errors Spark 4.2.0 and Iceberg 1.12.0 give (`tests/fixtures/iceberg-1.12.0/rest-ddl.json`,
//! `rest-replace.json`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};

use krishiv_common::error::{
    KrishivError, SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
    TableOrViewNotFound,
};
use krishiv_connectors_iceberg::{IcebergMetadata, Replacement, TableDefinition, replace_table};
use krishiv_plan::analyzer::{
    BoxFuture, CreateMode, NamespaceChange, NamespaceInfo, TableIdent, TableInfo,
};
use krishiv_session::catalog_registry::{CallerWrite, CatalogCaller, LoadedDeclared, ScanInputs};
use krishiv_types::{StructField, StructType};

use super::staged::StagedCommit;
use super::{RestCatalog, RestCommitter, SharedCache, create, unsupported};
use crate::declared::vended::VendedCache;
use crate::declared::{quoted, rest_caller};
use crate::iceberg_rest::types::CatalogConfig;
use crate::iceberg_rest::{Ddl, LoadedTable, Staged};

/// The table to create is there already.
pub(super) fn already_exists(id: &TableIdent) -> KrishivError {
    TableOrViewAlreadyExists {
        relation_name: format!("{}.{}", schema_name(&id.namespace), quoted(&id.name)),
    }
    .into()
}

impl RestCatalog {
    /// The staged create of `id` that `body` asks for: the catalog's answer, and its own configuration when a load
    /// of the table would read it. `None` when the table is there already.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND` when the namespace is not there; the catalog's failure.
    pub(super) async fn stage_create(
        &self,
        caller: &CatalogCaller,
        id: &TableIdent,
        body: serde_json::Value,
    ) -> Result<Option<(LoadedTable, Option<CatalogConfig>)>, KrishivError> {
        let who = rest_caller(caller);
        let (namespace, table) = (id.namespace.clone(), id.name.clone());
        // As a load: the store options of the catalog's own configuration apply to a staged table too.
        let with_config = !self.allow_config_keys.is_empty();
        let (answer, server) = self
            .blocking(move |c| {
                let answer = c.stage_create_table_as(&who, &namespace, &table, &body)?;
                let server = (with_config && matches!(answer, Staged::Table(_)))
                    .then(|| c.catalog_config_as(&who))
                    .transpose()?;
                Ok((answer, server))
            })
            .await?;
        match answer {
            Staged::Table(found) => Ok(Some((*found, server))),
            Staged::Exists => Ok(None),
            Staged::Missing => Err(SchemaNotFound {
                schema_name: schema_name(&id.namespace),
            }
            .into()),
        }
    }
}

/// Drops what a change makes stale when it is dropped. It moves into the blocking call, so it
/// runs after the request returns, also when the statement's future was dropped while the
/// request ran.
struct Changed {
    epoch: Arc<AtomicU64>,
    /// The table changed; `None` for a namespace change.
    table: Option<StaleTable>,
}

/// The caches that hold answers about one table.
struct StaleTable {
    cache: SharedCache,
    vended: Arc<VendedCache>,
    instance: u64,
    id: TableIdent,
}

impl Changed {
    fn namespace(catalog: &RestCatalog) -> Self {
        Self {
            epoch: Arc::clone(&catalog.epoch),
            table: None,
        }
    }

    fn table(catalog: &RestCatalog, id: &TableIdent) -> Self {
        Self {
            epoch: Arc::clone(&catalog.epoch),
            table: Some(StaleTable {
                cache: Arc::clone(&catalog.cache),
                vended: Arc::clone(&catalog.vended),
                instance: catalog.instance,
                id: id.clone(),
            }),
        }
    }
}

impl Drop for Changed {
    fn drop(&mut self) {
        if let Some(t) = &self.table {
            t.vended.drop_table(t.instance, &t.id.namespace, &t.id.name);
            t.cache
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|(_, ns, name, _), _| !(ns == &t.id.namespace && name == &t.id.name));
        }
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }
}

fn schema_name(namespace: &[String]) -> String {
    namespace
        .iter()
        .map(|part| quoted(part))
        .collect::<Vec<_>>()
        .join(".")
}

/// The namespace properties `CREATE SCHEMA` sends: Spark keeps the comment and the location as
/// the properties of those names.
fn properties(info: NamespaceInfo) -> BTreeMap<String, String> {
    let mut properties = info.properties;
    if let Some(comment) = info.comment {
        properties.insert("comment".to_owned(), comment);
    }
    if let Some(location) = info.location {
        properties.insert("location".to_owned(), location);
    }
    properties
}

impl RestCatalog {
    /// `mode`'s replacement of the table of `info`, with the table as loaded. `None` when there is
    /// no such table and the statement creates it. Sends nothing but the load.
    async fn replacement(
        &self,
        caller: &CatalogCaller,
        info: &TableInfo,
        mode: CreateMode,
    ) -> Result<Option<(LoadedTable, Replacement)>, KrishivError> {
        let who = rest_caller(caller);
        let id = &info.ident;
        let (namespace, table) = (id.namespace.clone(), id.name.clone());
        let Some(found) = self
            .blocking(move |c| c.load_table_as(&who, &namespace, &table))
            .await?
        else {
            if mode == CreateMode::CreateOrReplace {
                return Ok(None);
            }
            return Err(TableOrViewNotFound {
                relation_name: format!("{}.{}", schema_name(&id.namespace), quoted(&id.name)),
                search_path: String::new(),
            }
            .into());
        };
        let relation = self.relation(&id.namespace, &id.name);
        // A table the catalog plans is read-only here, and a replacement changes it.
        if found.planned_by_server() {
            return Err(unsupported(format!(
                "writing the Iceberg REST table {relation}, whose scans the catalog plans"
            )));
        }
        let base = IcebergMetadata::from_json(found.metadata.clone())?;
        let columns = StructType::new(
            info.columns
                .iter()
                .map(|c| StructField::new(c.name.clone(), c.data_type.clone(), c.nullable)),
        );
        let location = info.location.as_deref().unwrap_or(&found.location);
        let table = TableDefinition::new(location, &columns)
            .partitioned_by(&info.partition_columns)
            .with_properties(create::properties(info)?);
        let replacement = Replacement::new(&relation, &base, table)?;
        Ok(Some((found, replacement)))
    }

    /// Replaces the table of `info` by an empty one, in one commit. `false` when there is no
    /// such table and the statement creates it.
    async fn replace_empty(
        &self,
        caller: &CatalogCaller,
        info: &TableInfo,
        mode: CreateMode,
    ) -> Result<bool, KrishivError> {
        let Some((_, replacement)) = self.replacement(caller, info, mode).await? else {
            return Ok(false);
        };
        let id = &info.ident;
        let _changed = Changed::table(self, id);
        let committer = RestCommitter {
            client: Arc::clone(&self.client),
            caller: rest_caller(caller),
            namespace: id.namespace.clone(),
            table: id.name.clone(),
            relation: self.relation(&id.namespace, &id.name),
            cache: Arc::clone(&self.cache),
            epoch: Arc::clone(&self.epoch),
            staged: None,
        };
        replace_table(&committer, &id.namespace, &id.name, &replacement).await?;
        Ok(true)
    }

    /// The table of `info` with its replacement staged: the first commit replaces it, with the
    /// rows of the statement. `None` as for [`replacement`](Self::replacement).
    async fn stage_replace(
        &self,
        caller: &CatalogCaller,
        info: &TableInfo,
        mode: CreateMode,
    ) -> Result<Option<LoadedDeclared>, KrishivError> {
        let Some((mut found, replacement)) = self.replacement(caller, info, mode).await? else {
            return Ok(None);
        };
        // As a load: the store options of the catalog's own configuration apply here too.
        let server = if self.allow_config_keys.is_empty() {
            None
        } else {
            let who = rest_caller(caller);
            Some(self.blocking(move |c| c.catalog_config_as(&who)).await?)
        };
        found.metadata = replacement.metadata()?;
        if let Some(location) = found.metadata.get("location").and_then(|v| v.as_str()) {
            location.clone_into(&mut found.location);
        }
        if let Some(version) = found
            .metadata
            .get("format-version")
            .and_then(serde_json::Value::as_u64)
        {
            found.format_version = version;
        }
        found.metadata_location = None;
        let commit = StagedCommit::Replace {
            updates: replacement.updates()?,
            requirements: replacement.requirements()?,
        };
        self.staged_table(
            caller,
            &info.ident.namespace,
            &info.ident.name,
            found,
            server.as_ref(),
            commit,
        )
        .map(Some)
    }
}

impl CallerWrite for RestCatalog {
    fn creates_iceberg(&self) -> bool {
        true
    }

    fn create_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let who = rest_caller(caller);
            let owned = namespace.to_vec();
            let properties = properties(info);
            let changed = Changed::namespace(self);
            match self
                .blocking(move |c| {
                    let _changed = changed;
                    c.create_namespace_as(&who, &owned, &properties)
                })
                .await?
            {
                Ddl::Done => Ok(()),
                Ddl::Exists => Err(SchemaAlreadyExists {
                    schema_name: schema_name(namespace),
                }
                .into()),
                // The parent of a nested namespace is missing.
                Ddl::Missing | Ddl::NotEmpty => Err(SchemaNotFound {
                    schema_name: schema_name(namespace),
                }
                .into()),
            }
        })
    }

    fn drop_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        _cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let who = rest_caller(caller);
            let owned = namespace.to_vec();
            let changed = Changed::namespace(self);
            // Iceberg's Spark catalog drops only an empty namespace, CASCADE or not.
            match self
                .blocking(move |c| {
                    let _changed = changed;
                    c.drop_namespace_as(&who, &owned)
                })
                .await?
            {
                Ddl::Done => Ok(()),
                Ddl::NotEmpty | Ddl::Exists => Err(SchemaNotEmpty {
                    schema_name: schema_name(namespace),
                }
                .into()),
                Ddl::Missing => Err(SchemaNotFound {
                    schema_name: schema_name(namespace),
                }
                .into()),
            }
        })
    }

    fn alter_namespace<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
        changes: &'a [NamespaceChange],
    ) -> Option<BoxFuture<'a, Result<(), KrishivError>>> {
        Some(Box::pin(async move {
            let who = rest_caller(caller);
            let owned = namespace.to_vec();
            let (mut updates, mut removals) = (BTreeMap::new(), Vec::new());
            for change in changes {
                match change {
                    NamespaceChange::SetProperty { key, value } => {
                        updates.insert(key.clone(), value.clone());
                    }
                    NamespaceChange::RemoveProperty { key } => removals.push(key.clone()),
                    _ => return Err(unsupported("this namespace change".to_owned())),
                }
            }
            let changed = Changed::namespace(self);
            match self
                .blocking(move |c| {
                    let _changed = changed;
                    c.update_namespace_as(&who, &owned, &updates, &removals)
                })
                .await?
            {
                Ddl::Done => Ok(()),
                Ddl::Missing | Ddl::Exists | Ddl::NotEmpty => Err(SchemaNotFound {
                    schema_name: schema_name(namespace),
                }
                .into()),
            }
        }))
    }

    fn replaces_tables(&self) -> bool {
        true
    }

    fn create_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            if mode.replaces() && self.replace_empty(caller, &info, mode).await? {
                return Ok(true);
            }
            let who = rest_caller(caller);
            let id = &info.ident;
            let (namespace, table) = (id.namespace.clone(), id.name.clone());
            let body = match create::request(&info) {
                Ok(body) => body,
                // Spark looks for the table before it looks at what the statement asks for.
                Err(error) if mode == CreateMode::IgnoreIfExists => {
                    let found = self
                        .blocking(move |c| c.load_table_as(&who, &namespace, &table))
                        .await?;
                    return found.map_or(Err(error), |_| Ok(false));
                }
                Err(error) => return Err(error),
            };
            let changed = Changed::table(self, id);
            match self
                .blocking(move |c| {
                    let _changed = changed;
                    c.create_table_as(&who, &namespace, &table, &body)
                })
                .await?
            {
                Ddl::Done => Ok(true),
                Ddl::Exists if mode == CreateMode::IgnoreIfExists => Ok(false),
                Ddl::Exists => Err(already_exists(id)),
                Ddl::Missing | Ddl::NotEmpty => Err(SchemaNotFound {
                    schema_name: schema_name(&id.namespace),
                }
                .into()),
            }
        })
    }

    fn stage_create_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
        _inputs: ScanInputs,
    ) -> Option<BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>>> {
        Some(Box::pin(async move {
            if mode.replaces()
                && let Some(staged) = self.stage_replace(caller, &info, mode).await?
            {
                return Ok(Some(staged));
            }
            let who = rest_caller(caller);
            let id = &info.ident;
            let (namespace, table) = (id.namespace.clone(), id.name.clone());
            let body = match create::staged_request(&info) {
                Ok(body) => body,
                // As `create_table`: an existing table is left alone whatever the statement asks.
                Err(error) if mode == CreateMode::IgnoreIfExists => {
                    let found = self
                        .blocking(move |c| c.load_table_as(&who, &namespace, &table))
                        .await?;
                    return found.map_or(Err(error), |_| Ok(None));
                }
                Err(error) => return Err(error),
            };
            match self.stage_create(caller, id, body).await? {
                Some((found, server)) => {
                    let commit = StagedCommit::Create(found.metadata.clone());
                    self.staged_table(
                        caller,
                        &id.namespace,
                        &id.name,
                        found,
                        server.as_ref(),
                        commit,
                    )
                    .map(Some)
                }
                None if mode == CreateMode::IgnoreIfExists => Ok(None),
                None => Err(already_exists(id)),
            }
        }))
    }

    fn drop_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let who = rest_caller(caller);
            let (namespace, table) = (id.namespace.clone(), id.name.clone());
            let changed = Changed::table(self, id);
            let answer = self
                .blocking(move |c| {
                    let _changed = changed;
                    c.drop_table_as(&who, &namespace, &table, purge)
                })
                .await?;
            Ok(answer == Ddl::Done)
        })
    }
}
