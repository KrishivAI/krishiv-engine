// SPDX-License-Identifier: Apache-2.0
//! The DDL calls of a declared Glue catalog, as Iceberg's `GlueCatalog` makes them.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, SchemaNotFound};
use krishiv_connectors_iceberg::TableCreator;
use krishiv_plan::analyzer::NamespaceInfo;

use super::glue::GlueStore;
use super::glue_commit::GluePointerStore;
use super::iceberg_ddl::refused;
use super::metastore_ddl::{MetastoreDdl, Rename, SchemaDrop};
use super::quoted;
use crate::glue::write::{Created, Dropped};
use crate::location::check_location;

impl GlueStore {
    /// The table's entry as a commit sees it; `None` when the catalog is read-only.
    fn entry(
        &self,
        database: &str,
        table: &str,
        relation: &str,
        on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<GluePointerStore> {
        Some(GluePointerStore::new(
            self.catalog.clone(),
            database.to_owned(),
            table.to_owned(),
            relation.to_owned(),
            Arc::clone(self.writes.as_ref()?),
            Arc::clone(&self.policy),
            on_swapped,
        ))
    }

    fn schema(&self, database: &str) -> String {
        format!("{}.{}", quoted(&self.name), quoted(database))
    }
}

impl MetastoreDdl for GlueStore {
    fn writes(&self) -> bool {
        self.writes.is_some()
    }

    fn creator(
        &self,
        database: &str,
        table: &str,
        relation: &str,
        on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Arc<dyn TableCreator>> {
        Some(Arc::new(self.entry(database, table, relation, on_swapped)?))
    }

    fn warehouse(&self) -> Option<&str> {
        self.warehouse.as_deref()
    }

    fn database_location(&self, database: &str) -> Result<Option<String>, KrishivError> {
        let schema_name = self.schema(database);
        match self.catalog.client().get_database(database) {
            Ok(Some(d)) => Ok(d.location),
            Ok(None) => Err(SchemaNotFound { schema_name }.into()),
            Err(e) => Err(self.catalog.error_of(&schema_name, e)),
        }
    }

    fn create_database(&self, name: &str, info: &NamespaceInfo) -> Result<bool, KrishivError> {
        let schema = self.schema(name);
        let mut properties = info.properties.clone();
        if let Some(c) = &info.comment {
            properties.insert("comment".to_owned(), c.clone());
        }
        if let Some(l) = &info.location {
            properties.insert("location".to_owned(), l.clone());
        }
        if let Some(l) = properties.get("location") {
            check_location(&self.name, &schema, l, self.policy.as_ref())?;
        }
        match self.catalog.client().create_database(name, &properties) {
            Ok(created) => Ok(matches!(created, Created::Created)),
            Err(e) => Err(self.catalog.error_of(&schema, e)),
        }
    }

    fn drop_database(&self, name: &str) -> Result<SchemaDrop, KrishivError> {
        // Glue deletes the tables with the database, so a database that holds any is refused here. A table that
        // another client creates between the two calls goes with it, as with Iceberg's `GlueCatalog`.
        if self
            .catalog
            .client()
            .get_database(name)
            .map_err(|e| self.catalog.error_of(&self.schema(name), e))?
            .is_none()
        {
            return Ok(SchemaDrop::Missing);
        }
        if !self.catalog.list_tables(name)?.is_empty() {
            return Ok(SchemaDrop::NotEmpty);
        }
        match self.catalog.client().delete_database(name) {
            Ok(Dropped::Dropped) => Ok(SchemaDrop::Dropped),
            Ok(Dropped::Missing) => Ok(SchemaDrop::Missing),
            Err(e) => Err(self.catalog.error_of(&self.schema(name), e)),
        }
    }

    fn drop_entry(
        &self,
        database: &str,
        table: &str,
        relation: &str,
    ) -> Result<bool, KrishivError> {
        match self.catalog.client().delete_table(database, table) {
            Ok(dropped) => Ok(matches!(dropped, Dropped::Dropped)),
            Err(e) => Err(self.catalog.error_of(relation, e)),
        }
    }

    fn rename_entry(&self, rename: &Rename<'_>) -> Result<(), KrishivError> {
        let (database, table) = rename.from;
        // The caller drops the cached answers of both names.
        let entry = self
            .entry(database, table, rename.from_relation, Arc::new(|| {}))
            .ok_or_else(|| refused(rename.from_relation, "RENAME TABLE in a read-only catalog"))?;
        entry.rename_blocking(rename.to.0, rename.to.1, rename.to_relation)
    }
}
