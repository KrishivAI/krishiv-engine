// SPDX-License-Identifier: Apache-2.0
//! The view rows of the SQL catalog: `iceberg_type = 'VIEW'` in a version 1 file, as Iceberg's Java `JdbcCatalog`
//! writes them. A version 0 file has no such column and so no views.

use rusqlite::{Connection, params};

use krishiv_common::error::{KrishivError, KrishivIcebergViewUnsupported, ViewAlreadyExists};

use super::{Failure, IcebergSqlCatalog, SchemaVersion, TableEntry, check_name, invalid, schema};

/// The row filter of views. Only used once [`has_views`] said the column is there.
const VIEWS_ONLY: &str = " AND iceberg_type = 'VIEW'";

/// Whether the file's layout can hold views, read in the operation's own transaction (see `tables_only`).
fn has_views(c: &Connection) -> Result<bool, Failure> {
    Ok(match schema::current(c)? {
        SchemaVersion::V0 => false,
        SchemaVersion::V1 => true,
    })
}

pub(crate) fn already_exists(relation: &str) -> KrishivError {
    ViewAlreadyExists {
        relation_name: relation.to_owned(),
    }
    .into()
}

/// What a view's pointer swap did ([`IcebergSqlCatalog::commit_view`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewSwap {
    /// The row names the new metadata file.
    Moved,
    /// The row names another file than the expected one: another writer was first.
    Conflict,
    /// There is no such view (any more).
    Gone,
}

impl IcebergSqlCatalog {
    /// Refuses a version 0 file, which cannot hold a view, in the operation's own transaction.
    fn needs_views(&self, c: &Connection, relation: &str) -> Result<(), Failure> {
        if has_views(c)? {
            return Ok(());
        }
        Err(KrishivError::from(KrishivIcebergViewUnsupported {
            view: relation.to_owned(),
            message: "the catalog file has the version 0 layout, which has no views".to_owned(),
        })
        .into())
    }

    /// Adds the row of a new view, its metadata file written before. The namespace need not exist, as in Java's
    /// `JdbcCatalog`.
    ///
    /// # Errors
    /// `VIEW_ALREADY_EXISTS` when a view or a table has the name; `KRISHIV_ICEBERG_VIEW_UNSUPPORTED` for a version 0
    /// file; `KRISHIV_CATALOG_FAILURE`.
    pub fn register_view(
        &self,
        namespace: &[String],
        name: &str,
        metadata_location: &str,
    ) -> Result<(), KrishivError> {
        let text = self.namespace_text(namespace)?;
        check_name(name)?;
        if metadata_location.is_empty() {
            return Err(invalid("", "metadata location", "it is empty"));
        }
        let relation = self.relation(namespace, name);
        self.change(&relation, |c| {
            self.needs_views(c, &relation)?;
            if self.row_exists(c, &text, name)? {
                return Err(already_exists(&relation).into());
            }
            c.execute(
                "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, \
                 previous_metadata_location, iceberg_type) VALUES (?1, ?2, ?3, ?4, null, 'VIEW')",
                params![self.catalog_name, text, name, metadata_location],
            )?;
            Ok(())
        })
    }

    /// Moves view `name` from the metadata file `expected` to `next`, only while it still names `expected`. A lost
    /// race is an answer, not an error: the caller applies its change again on what is there now.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`. After one the swap may or may not have happened.
    pub fn commit_view(
        &self,
        namespace: &[String],
        name: &str,
        expected: &str,
        next: &str,
    ) -> Result<ViewSwap, KrishivError> {
        let text = self.namespace_text(namespace)?;
        if next.is_empty() {
            return Err(invalid("", "metadata location", "it is empty"));
        }
        let mut swap = ViewSwap::Gone;
        self.change(&self.relation(namespace, name), |c| {
            if !has_views(c)? {
                return Ok(());
            }
            let moved = c.execute(
                &format!(
                    "UPDATE iceberg_tables SET metadata_location = ?1, previous_metadata_location = ?2 \
                     WHERE catalog_name = ?3 AND table_namespace = ?4 AND table_name = ?5 \
                     AND metadata_location = ?2{VIEWS_ONLY}"
                ),
                params![next, expected, self.catalog_name, text, name],
            )?;
            if moved == 1 {
                swap = ViewSwap::Moved;
            } else if self.entry(c, &text, name, VIEWS_ONLY)?.is_some() {
                swap = ViewSwap::Conflict;
            }
            Ok(())
        })?;
        Ok(swap)
    }

    /// Renames view `from` to `to`, which may be in another namespace, also one that does not exist (as Java's
    /// `JdbcCatalog`). The metadata file stays as it is. `false` when there is no such view.
    ///
    /// # Errors
    /// `VIEW_ALREADY_EXISTS` when a view or a table has the new name; `KRISHIV_CATALOG_FAILURE`.
    pub fn rename_view(
        &self,
        from: (&[String], &str),
        to: (&[String], &str),
    ) -> Result<bool, KrishivError> {
        let from_text = self.namespace_text(from.0)?;
        let to_text = self.namespace_text(to.0)?;
        check_name(to.1)?;
        let target = self.relation(to.0, to.1);
        let mut renamed = false;
        self.change(&self.relation(from.0, from.1), |c| {
            if !has_views(c)? || self.entry(c, &from_text, from.1, VIEWS_ONLY)?.is_none() {
                return Ok(());
            }
            if self.row_exists(c, &to_text, to.1)? {
                return Err(already_exists(&target).into());
            }
            c.execute(
                &format!(
                    "UPDATE iceberg_tables SET table_namespace = ?1, table_name = ?2 \
                     WHERE catalog_name = ?3 AND table_namespace = ?4 AND table_name = ?5{VIEWS_ONLY}"
                ),
                params![to_text, to.1, self.catalog_name, from_text, from.1],
            )?;
            renamed = true;
            Ok(())
        })?;
        Ok(renamed)
    }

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
