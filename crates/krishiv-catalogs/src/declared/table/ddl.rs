// SPDX-License-Identifier: Apache-2.0
//! The write half of a declared REST catalog with `option.write = true`: `CREATE SCHEMA`,
//! `ALTER SCHEMA`, `DROP SCHEMA`, `CREATE TABLE` and `DROP TABLE`, with the errors Spark 4.2.0 and Iceberg 1.12.0 give
//! (`tests/fixtures/iceberg-1.12.0/rest-ddl.json`).

use std::collections::BTreeMap;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;

use krishiv_common::error::{
    KrishivError, SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
};
use krishiv_plan::analyzer::{
    BoxFuture, CreateMode, NamespaceChange, NamespaceInfo, TableIdent, TableInfo,
};
use krishiv_session::catalog_registry::{CallerWrite, CatalogCaller};

use super::{RestCatalog, create, unsupported};
use crate::declared::{quoted, rest_caller};
use crate::iceberg_rest::Ddl;

/// Drops what a change makes stale when it ends, also when its future is dropped while the
/// request runs: the request may still reach the catalog.
struct Changed<'a> {
    catalog: &'a RestCatalog,
    table: Option<&'a TableIdent>,
}

impl Drop for Changed<'_> {
    fn drop(&mut self) {
        let Some(id) = self.table else {
            self.catalog.epoch.fetch_add(1, Ordering::SeqCst);
            return;
        };
        self.catalog
            .vended
            .drop_table(self.catalog.instance, &id.namespace, &id.name);
        self.catalog
            .cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(_, ns, name), _| !(ns == &id.namespace && name == &id.name));
        self.catalog.epoch.fetch_add(1, Ordering::SeqCst);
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
            let _changed = Changed {
                catalog: self,
                table: None,
            };
            match self
                .blocking(move |c| c.create_namespace_as(&who, &owned, &properties))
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
            let _changed = Changed {
                catalog: self,
                table: None,
            };
            // Iceberg's Spark catalog drops only an empty namespace, CASCADE or not.
            match self
                .blocking(move |c| c.drop_namespace_as(&who, &owned))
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
            let _changed = Changed {
                catalog: self,
                table: None,
            };
            match self
                .blocking(move |c| c.update_namespace_as(&who, &owned, &updates, &removals))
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
            let body = create::request(&info)?;
            let id = &info.ident;
            let (namespace, table) = (id.namespace.clone(), id.name.clone());
            let _changed = Changed {
                catalog: self,
                table: Some(id),
            };
            match self
                .blocking(move |c| c.create_table_as(&who, &namespace, &table, &body))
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

    fn drop_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let who = rest_caller(caller);
            let (namespace, table) = (id.namespace.clone(), id.name.clone());
            let _changed = Changed {
                catalog: self,
                table: Some(id),
            };
            let answer = self
                .blocking(move |c| c.drop_table_as(&who, &namespace, &table, purge))
                .await?;
            Ok(answer == Ddl::Done)
        })
    }
}
