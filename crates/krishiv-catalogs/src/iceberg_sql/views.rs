// SPDX-License-Identifier: Apache-2.0
//! The view rows of the SQL catalog: `iceberg_type = 'VIEW'` in a version 1 file, as Iceberg's Java `JdbcCatalog`
//! writes them. A version 0 file has no such column and so no views.

use rusqlite::{Connection, params};

use krishiv_common::error::KrishivError;

use super::{Failure, IcebergSqlCatalog, SchemaVersion, TableEntry, schema};

/// The row filter of views. Only used once [`has_views`] said the column is there.
const VIEWS_ONLY: &str = " AND iceberg_type = 'VIEW'";

/// Whether the file's layout can hold views, read in the operation's own transaction (see `tables_only`).
fn has_views(c: &Connection) -> Result<bool, Failure> {
    Ok(match schema::current(c)? {
        SchemaVersion::V0 => false,
        SchemaVersion::V1 => true,
    })
}

impl IcebergSqlCatalog {
    /// The names of the views of `namespace`, sorted; none in a version 0 file.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`; `KRISHIV_CATALOG_FAILURE`.
    pub fn list_views(&self, namespace: &[String]) -> Result<Vec<String>, KrishivError> {
        let text = self.namespace_text(namespace)?;
        self.read(&text, |c| {
            if !self.namespace_exists_in(c, &text)? {
                return Err(self.namespace_not_found(namespace).into());
            }
            if !has_views(c)? {
                return Ok(Vec::new());
            }
            self.names(c, &text, VIEWS_ONLY)
        })
    }

    /// The row of view `name` in `namespace`, `None` when there is no such view (also when the name is a table's).
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`.
    pub fn load_view(
        &self,
        namespace: &[String],
        name: &str,
    ) -> Result<Option<TableEntry>, KrishivError> {
        let text = self.namespace_text(namespace)?;
        self.read(&self.relation(namespace, name), |c| {
            if !has_views(c)? {
                return Ok(None);
            }
            self.entry(c, &text, name, VIEWS_ONLY)
        })
    }

    /// Removes the row of view `name`; the metadata files stay, as with [`drop_table`](Self::drop_table). `false`
    /// when there is no such view: a table of the name is left alone.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`, also for a catalog opened read-only.
    pub fn drop_view(&self, namespace: &[String], name: &str) -> Result<bool, KrishivError> {
        let text = self.namespace_text(namespace)?;
        let mut removed = 0;
        self.change(&self.relation(namespace, name), |c| {
            if has_views(c)? {
                removed = c.execute(
                    &format!(
                        "DELETE FROM iceberg_tables \
                         WHERE catalog_name = ?1 AND table_namespace = ?2 AND table_name = ?3{VIEWS_ONLY}"
                    ),
                    params![self.catalog_name, text, name],
                )?;
            }
            Ok(())
        })?;
        Ok(removed > 0)
    }
}
