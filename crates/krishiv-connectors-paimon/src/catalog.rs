// SPDX-License-Identifier: Apache-2.0
//! [`PaimonWarehouse`]: the databases and tables of a warehouse folder, laid out as Paimon's own filesystem
//! catalog does: `<warehouse>/<database>.db/<table>/schema/schema-<n>`.
//!
//! Object stores have no folders and our local store leaves empty ones behind when files go, so an empty
//! folder says nothing. A database exists when a file lies directly in its folder or a table does; ours holds
//! [`MARKER`] from the start, which Paimon ignores because it lists only folders. An empty database that
//! Spark made is therefore seen from its first table on.

use std::collections::BTreeMap;

use arrow_schema::{FieldRef, Schema as ArrowSchema};
use bytes::Bytes;
use krishiv_arrow_bridge::schema_60_to_59;
use krishiv_common::error::{
    KrishivError, SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
};
use paimon::arrow::arrow_to_paimon_type;
use paimon::io::{FileIO, FileIOProvider as _};
use paimon::spec::{CharType, DataType, Schema, TableSchema, VarCharType};
use paimon::table::SchemaManager;

use crate::PaimonFiles;
use crate::error::{from_paimon, internal, unsupported};
use crate::types::CHAR_VARCHAR;

/// The file that keeps an empty database in the store.
const MARKER: &str = ".krishiv-database";

/// The end of a database's folder name.
const DATABASE_SUFFIX: &str = ".db";

/// A table to create.
#[derive(Debug, Clone)]
pub struct NewPaimonTable {
    /// The columns. The field metadata carry comments and declared `char`/`varchar` lengths, as Spark's do.
    pub columns: ArrowSchema,
    /// The partition columns, in order.
    pub partition_columns: Vec<String>,
    /// Paimon's table options. `primary-key` names the key columns, separated by commas.
    pub options: BTreeMap<String, String>,
    /// The table's comment.
    pub comment: Option<String>,
}

/// The databases and tables of one warehouse, for one query.
#[derive(Debug, Clone)]
pub struct PaimonWarehouse {
    files: PaimonFiles,
    io: FileIO,
    root: String,
}

impl PaimonWarehouse {
    /// The warehouse in the root folder of `files`.
    ///
    /// # Errors
    /// When the root is not a folder of a store we serve.
    pub fn new(files: PaimonFiles) -> Result<Self, KrishivError> {
        let io = files.file_io()?;
        let root = files.root().trim_end_matches('/').to_owned();
        Ok(Self { files, io, root })
    }

    /// The names of the databases, sorted.
    ///
    /// # Errors
    /// When the store cannot be listed.
    pub async fn databases(&self) -> Result<Vec<String>, KrishivError> {
        let mut found = Vec::new();
        for folder in self.folders(&self.root).await? {
            if let Some(name) = folder.strip_suffix(DATABASE_SUFFIX)
                && valid_name(name)
                && self.database_exists(name).await?
            {
                found.push(name.to_owned());
            }
        }
        found.sort_unstable();
        Ok(found)
    }

    /// Whether there is a database `name`.
    ///
    /// # Errors
    /// When the store cannot be read.
    pub async fn database_exists(&self, name: &str) -> Result<bool, KrishivError> {
        if !valid_name(name) {
            return Ok(false);
        }
        let folder = self.database_folder(name);
        let entries = self.io.list_status(&folder).await;
        let entries = entries.map_err(|e| from_paimon(&e, name))?;
        if entries.iter().any(|entry| !entry.is_dir) {
            return Ok(true);
        }
        for entry in &entries {
            if self.is_table(&entry.path).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Creates the empty database `name`.
    ///
    /// # Errors
    /// `SCHEMA_ALREADY_EXISTS`, a name Paimon does not allow, or a failed request.
    pub async fn create_database(&self, name: &str) -> Result<(), KrishivError> {
        check_name(name)?;
        let exists = || SchemaAlreadyExists {
            schema_name: quoted(&[name]),
        };
        if self.database_exists(name).await? {
            return Err(exists().into());
        }
        let marker = format!("{}/{MARKER}", self.database_folder(name));
        if self.put_new(&marker, Bytes::new(), name).await? {
            Ok(())
        } else {
            Err(exists().into())
        }
    }

    /// Drops the database `name`, with its tables and their files when `cascade`.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`, `SCHEMA_NOT_EMPTY` without `cascade`, or a failed request.
    pub async fn drop_database(&self, name: &str, cascade: bool) -> Result<(), KrishivError> {
        // Also checks the database.
        let tables = self.tables(name).await?;
        if !cascade && !tables.is_empty() {
            return Err(SchemaNotEmpty {
                schema_name: quoted(&[name]),
            }
            .into());
        }
        self.delete(&self.database_folder(name), name).await
    }

    /// The names of the tables of `database`, sorted.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`, or a failed request.
    pub async fn tables(&self, database: &str) -> Result<Vec<String>, KrishivError> {
        if !self.database_exists(database).await? {
            return Err(no_database(database));
        }
        let folder = self.database_folder(database);
        let mut found = Vec::new();
        for name in self.folders(&folder).await? {
            if valid_name(&name) && self.is_table(&format!("{folder}/{name}")).await? {
                found.push(name);
            }
        }
        found.sort_unstable();
        Ok(found)
    }

    /// Whether `database` has a table `name`.
    ///
    /// # Errors
    /// When the store cannot be read.
    pub async fn table_exists(&self, database: &str, name: &str) -> Result<bool, KrishivError> {
        if !valid_name(database) || !valid_name(name) {
            return Ok(false);
        }
        self.is_table(&self.table_location(database, name)).await
    }

    /// The folder of the table `name` of `database`, whether or not there is one.
    #[must_use]
    pub fn table_location(&self, database: &str, name: &str) -> String {
        format!("{}/{name}", self.database_folder(database))
    }

    /// Creates an empty table. Of two sessions that create the same table at once, one gets
    /// `TABLE_OR_VIEW_ALREADY_EXISTS`.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`, `TABLE_OR_VIEW_ALREADY_EXISTS`, a column type, option or key that Paimon does not
    /// allow, or a failed request.
    pub async fn create_table(
        &self,
        database: &str,
        name: &str,
        table: NewPaimonTable,
    ) -> Result<(), KrishivError> {
        check_name(name)?;
        if !self.database_exists(database).await? {
            return Err(no_database(database));
        }
        let shown = quoted(&[database, name]);
        let exists = || TableOrViewAlreadyExists {
            relation_name: shown.clone(),
        };
        let location = self.table_location(database, name);
        if self.is_table(&location).await? {
            return Err(exists().into());
        }
        let schema = TableSchema::new(0, &paimon_schema(table, &shown)?);
        let text = serde_json::to_vec(&schema)
            .map_err(|e| internal(&format!("cannot write the schema of {shown}: {e}")))?;
        let path = SchemaManager::new(self.io.clone(), location).schema_path(0);
        if self.put_new(&path, text.into(), &shown).await? {
            Ok(())
        } else {
            Err(exists().into())
        }
    }

    /// Drops a table and deletes its files. `false`: there was none.
    ///
    /// # Errors
    /// When a request fails; some files may then be gone.
    pub async fn drop_table(&self, database: &str, name: &str) -> Result<bool, KrishivError> {
        if !self.table_exists(database, name).await? {
            return Ok(false);
        }
        // The last table of a database that Spark made would take the database with it.
        let marker = format!("{}/{MARKER}", self.database_folder(database));
        self.put_new(&marker, Bytes::new(), database).await?;
        let location = self.table_location(database, name);
        self.delete(&location, &quoted(&[database, name])).await?;
        Ok(true)
    }

    /// The library's file access, for tests.
    #[cfg(test)]
    pub(crate) fn io(&self) -> &FileIO {
        &self.io
    }

    fn database_folder(&self, name: &str) -> String {
        format!("{}/{name}{DATABASE_SUFFIX}", self.root)
    }

    async fn is_table(&self, folder: &str) -> Result<bool, KrishivError> {
        let folder = folder.trim_end_matches('/').to_owned();
        let ids = SchemaManager::new(self.io.clone(), folder.clone())
            .list_all_ids()
            .await
            .map_err(|e| from_paimon(&e, &folder))?;
        Ok(!ids.is_empty())
    }

    /// The names of the folders directly in `folder`.
    async fn folders(&self, folder: &str) -> Result<Vec<String>, KrishivError> {
        let entries = self.io.list_status(folder).await;
        let entries = entries.map_err(|e| from_paimon(&e, folder))?;
        Ok(entries
            .iter()
            .filter(|entry| entry.is_dir)
            .filter_map(|entry| entry.path.trim_end_matches('/').rsplit('/').next())
            .map(str::to_owned)
            .collect())
    }

    /// Writes a file that must not exist yet. `false`: it does.
    async fn put_new(&self, path: &str, bytes: Bytes, shown: &str) -> Result<bool, KrishivError> {
        self.files
            .write_atomic_if_not_exists(path, bytes)
            .await
            .map_err(|e| from_paimon(&e, shown))?
            .ok_or_else(|| unsupported(shown, "creating a file only when it is new"))
    }

    async fn delete(&self, folder: &str, shown: &str) -> Result<(), KrishivError> {
        let deleted = self.io.delete_dir(folder).await;
        deleted.map_err(|e| from_paimon(&e, shown))
    }
}

/// `table` as Paimon's schema, checked by the library: keys, buckets, reserved names.
fn paimon_schema(table: NewPaimonTable, shown: &str) -> Result<Schema, KrishivError> {
    let refused = |e: &paimon::Error| match e {
        paimon::Error::ConfigInvalid { message } => {
            unsupported(shown, &format!("creating the table: {message}"))
        }
        _ => from_paimon(e, shown),
    };
    // Paimon's other kinds (format tables, views, object tables) are not made of snapshots.
    if let Some(kind) = table.options.get("type")
        && kind != "table"
    {
        return Err(unsupported(
            shown,
            &format!("creating a table of type {kind}"),
        ));
    }
    let types = schema_60_to_59(&table.columns)?;
    let mut builder = Schema::builder();
    for (field, arrow) in table.columns.fields().iter().zip(types.fields()) {
        let paimon = match declared_length(field) {
            Some(declared) => declared,
            None => arrow_to_paimon_type(arrow.data_type(), field.is_nullable()),
        }
        .map_err(|e| refused(&e))?;
        let comment = field.metadata().get("comment").map(ToString::to_string);
        builder = builder.column_with_description(field.name().clone(), paimon, comment);
    }
    builder
        .partition_keys(table.partition_columns)
        .options(table.options)
        .comment(table.comment)
        .build()
        .map_err(|e| refused(&e))
}

/// The type of a column declared `char(n)` or `varchar(n)`, which Spark stores as a string.
fn declared_length(field: &FieldRef) -> Option<paimon::Result<DataType>> {
    let declared = field.metadata().get(CHAR_VARCHAR)?;
    let (kind, rest) = declared.split_once('(')?;
    let length: u32 = rest.strip_suffix(')')?.trim().parse().ok()?;
    let nullable = field.is_nullable();
    match kind.trim() {
        "char" => {
            let length = usize::try_from(length).ok()?;
            Some(CharType::with_nullable(nullable, length).map(DataType::Char))
        }
        "varchar" => Some(VarCharType::with_nullable(nullable, length).map(DataType::VarChar)),
        _ => None,
    }
}

/// Whether `name` is one folder's name: the library's rule for databases and tables.
fn valid_name(name: &str) -> bool {
    !(name.trim().is_empty()
        || matches!(name, "." | "..")
        || name.contains(['/', '\\'])
        || name.chars().any(char::is_control))
}

fn check_name(name: &str) -> Result<(), KrishivError> {
    if valid_name(name) {
        return Ok(());
    }
    Err(unsupported(
        &quoted(&[name]),
        "a name that is empty or has a slash or control character",
    ))
}

fn no_database(name: &str) -> KrishivError {
    SchemaNotFound {
        schema_name: quoted(&[name]),
    }
    .into()
}

fn quoted(parts: &[&str]) -> String {
    let parts: Vec<_> = parts
        .iter()
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect();
    parts.join(".")
}
