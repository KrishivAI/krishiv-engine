// SPDX-License-Identifier: Apache-2.0
//! The DDL calls of a declared Hive catalog, as Iceberg's `HiveCatalog` makes them.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, SchemaNotFound};
use krishiv_connectors_iceberg::TableCreator;
use krishiv_plan::analyzer::NamespaceInfo;

use super::hive::HiveStore;
use super::hive_commit::HmsPointerStore;
use super::iceberg_ddl::refused;
use super::metastore_ddl::{MetastoreDdl, Rename, SchemaDrop};
use super::quoted;
use crate::hive::client::HmsError;
use crate::hive::write::{Created, Dropped, database_value};
use crate::location::check_location;

/// The database properties that name its owner; every other one becomes a parameter.
const DATABASE_OWNER: &str = "hive.metastore.database.owner";
const DATABASE_OWNER_TYPE: &str = "hive.metastore.database.owner-type";

impl HiveStore {
    /// The table's entry as a commit sees it; `None` when the catalog is read-only.
    fn entry(
        &self,
        database: &str,
        table: &str,
        relation: &str,
        on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<HmsPointerStore> {
        Some(HmsPointerStore::new(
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

impl MetastoreDdl for HiveStore {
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
        match self.catalog.call(|c| c.get_database(database)) {
            Ok(Some(d)) => Ok(d.location_uri),
            Ok(None) => Err(SchemaNotFound { schema_name }.into()),
            Err(e) => Err(self.catalog.error_of(&schema_name, &e)),
        }
    }

    fn create_database(&self, name: &str, info: &NamespaceInfo) -> Result<bool, KrishivError> {
        let schema = self.schema(name);
        let Some(settings) = self.writes.as_ref() else {
            return Err(refused(&schema, "CREATE SCHEMA in a read-only catalog"));
        };
        let mut parameters = info.properties.clone();
        let owner = parameters.remove(DATABASE_OWNER);
        if let Some(kind) = parameters.remove(DATABASE_OWNER_TYPE)
            && !kind.eq_ignore_ascii_case("USER")
        {
            return Err(refused(
                &schema,
                "CREATE SCHEMA with an owner that is not a user",
            ));
        }
        let location = info.location.clone().or_else(|| {
            let warehouse = self.warehouse.as_deref()?.trim_end_matches('/');
            (!warehouse.is_empty()).then(|| format!("{warehouse}/{name}.db"))
        });
        if let Some(l) = &location {
            check_location(&self.name, &schema, l, self.policy.as_ref())?;
        }
        let database = database_value(
            name,
            location.as_deref(),
            info.comment.as_deref(),
            &parameters,
            owner.as_deref().unwrap_or(&settings.user),
        );
        match self.catalog.call(|c| c.create_database(&database)) {
            Ok(created) => Ok(matches!(created, Created::Created)),
            Err(e) => Err(self.catalog.error_of(&schema, &e)),
        }
    }

    fn drop_database(&self, name: &str) -> Result<SchemaDrop, KrishivError> {
        match self.catalog.call(|c| c.drop_database(name, false, false)) {
            Ok(Dropped::Dropped) => Ok(SchemaDrop::Dropped),
            Ok(Dropped::Missing) => Ok(SchemaDrop::Missing),
            Err(HmsError::Refused(m)) if m.contains("not empty") => Ok(SchemaDrop::NotEmpty),
            Err(e) => Err(self.catalog.error_of(&self.schema(name), &e)),
        }
    }

    fn drop_entry(
        &self,
        database: &str,
        table: &str,
        relation: &str,
    ) -> Result<bool, KrishivError> {
        match self.catalog.call(|c| c.drop_table(database, table, false)) {
            Ok(dropped) => Ok(matches!(dropped, Dropped::Dropped)),
            Err(e) => Err(self.catalog.error_of(relation, &e)),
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
