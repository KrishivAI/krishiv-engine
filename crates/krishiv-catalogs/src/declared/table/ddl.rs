// SPDX-License-Identifier: Apache-2.0
//! The write half of a declared REST catalog with `option.write = true`: `CREATE SCHEMA`,
//! `ALTER SCHEMA`, `DROP SCHEMA`, `CREATE TABLE` and `DROP TABLE`, with the errors Spark 4.2.0 and Iceberg 1.12.0 give
//! (`tests/fixtures/iceberg-1.12.0/rest-ddl.json`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};

use krishiv_common::error::{
    KrishivError, SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
};
use krishiv_plan::analyzer::{
    BoxFuture, CreateMode, NamespaceChange, NamespaceInfo, TableIdent, TableInfo,
};
use krishiv_session::catalog_registry::{CallerWrite, CatalogCaller, LoadedDeclared};

use super::{RestCatalog, SharedCache, create, unsupported};
use crate::declared::vended::VendedCache;
use crate::declared::{quoted, rest_caller};
use crate::iceberg_rest::{Ddl, Staged};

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
                .retain(|(_, ns, name), _| !(ns == &t.id.namespace && name == &t.id.name));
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

    fn create_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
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
                Ddl::Exists => Err(TableOrViewAlreadyExists {
                    relation_name: format!("{}.{}", schema_name(&id.namespace), quoted(&id.name)),
                }
                .into()),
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
    ) -> Option<BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>>> {
        Some(Box::pin(async move {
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
                Staged::Table(found) => self
                    .staged_table(caller, &id.namespace, &id.name, *found, server.as_ref())
                    .map(Some),
                Staged::Exists if mode == CreateMode::IgnoreIfExists => Ok(None),
                Staged::Exists => Err(TableOrViewAlreadyExists {
                    relation_name: format!("{}.{}", schema_name(&id.namespace), quoted(&id.name)),
                }
                .into()),
                Staged::Missing => Err(SchemaNotFound {
                    schema_name: schema_name(&id.namespace),
                }
                .into()),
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
