// SPDX-License-Identifier: Apache-2.0
//! `IcebergSqlCatalog`: Apache Iceberg's JDBC ("SQL") catalog over one SQLite file, the layout PyIceberg's
//! `SqlCatalog` and Iceberg Java's `JdbcCatalog` (Spark's `type=jdbc` catalog) use, so the three share tables through
//! the file with no catalog server.
//!
//! * The file holds two tables, `iceberg_tables` (one row per table: its current and previous metadata file) and
//!   `iceberg_namespace_properties` (one row per namespace property). Their columns, and where they come from, are in
//!   the private `schema` module. A file without them gets them; a file that has them is never altered.
//! * Rows are keyed by `catalog_name`, so one file can hold several catalogs; this one reads and writes only the rows
//!   of the name it is opened with.
//! * A namespace is its levels joined with `.` (`a.b`), as in both sources; a level containing `.` is refused, as it
//!   would read back as two levels. A namespace exists while it has a property row or a table (or a namespace inside
//!   it) does. Creating one stores the property `exists` = `true`, as Java does, so an empty namespace is still seen.
//! * A commit is a compare-and-swap of `metadata_location`: one `UPDATE` that names the location the writer started
//!   from. No row updated means another writer committed first, and the commit is refused with
//!   `KRISHIV_ICEBERG_COMMIT_CONFLICT`, changing nothing. Each change is one `BEGIN IMMEDIATE` transaction, and
//!   SQLite's file locks order writers from any process. That holds on a local disk only: SQLite's locking is not
//!   reliable on a network file system or an object store, so the file must not live there.
//! * Dropping a table removes its row and never its files. The catalog never reads or writes metadata files; the
//!   caller writes one and then registers or commits its location.
//!
//! The calls block for as long as SQLite takes (a local file; the busy timeout bounds contention).

mod schema;
mod uri;
mod views;

pub use schema::SchemaVersion;
pub use uri::sqlite_path;
pub use views::ViewSwap;
#[cfg(feature = "session")]
pub(crate) use views::already_exists as view_already_exists;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use krishiv_common::error::{
    KrishivCatalogFailure, KrishivError, KrishivIcebergCommitConflict, KrishivInvalidConfigValue,
    SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
    TableOrViewNotFound,
};
use rusqlite::{Connection, OptionalExtension, params};

/// How long a call waits for another writer before it fails as a catalog failure.
const BUSY_TIMEOUT: Duration = Duration::from_secs(10);
/// The longest SQLite detail the log carries.
const LOGGED_DETAIL_CHARS: usize = 300;
/// The property every namespace made here carries, so a namespace with no other property still exists (Java's
/// `JdbcCatalog.NAMESPACE_EXISTS_PROPERTY`, PyIceberg's `NAMESPACE_MINIMAL_PROPERTIES`). Callers never see or set it.
const EXISTS_PROPERTY: &str = "exists";

/// Why a step failed, before it becomes an error.
#[derive(Debug)]
enum Failure {
    /// SQLite said no; the detail is logged, never returned.
    Sql(String),
    /// The COMMIT itself failed, so the file may hold the change or not; the detail is logged.
    Commit(String),
    /// The file is not a catalog this build reads; the reason is returned.
    Shape(String),
    /// The step's own refusal.
    Krishiv(KrishivError),
}

impl From<rusqlite::Error> for Failure {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sql(e.to_string())
    }
}

/// The failure of a COMMIT. Busy means that the lock to write was never had, so nothing was written and the
/// transaction is rolled back; any other answer (an I/O error, a full disk) does not say which it was.
fn commit_failure(e: &rusqlite::Error) -> Failure {
    match e.sqlite_error_code() {
        Some(rusqlite::ErrorCode::DatabaseBusy) => Failure::Sql(e.to_string()),
        _ => Failure::Commit(e.to_string()),
    }
}

/// Why [`IcebergSqlCatalog::swap`] or [`IcebergSqlCatalog::add`] did not succeed.
#[derive(Debug)]
#[non_exhaustive]
pub struct SwapFailure {
    /// The error for the caller.
    pub error: KrishivError,
    /// Whether the table may name the new metadata file all the same: the new file must then be kept, and the
    /// table read again. `false` means that nothing was changed.
    pub may_have_moved: bool,
}

impl From<KrishivError> for Failure {
    fn from(e: KrishivError) -> Self {
        Self::Krishiv(e)
    }
}

/// A refusal written as its error class.
macro_rules! refusals {
    ($($class:ty),*) => {$(
        impl From<$class> for Failure {
            fn from(e: $class) -> Self {
                Self::Krishiv(e.into())
            }
        }
    )*};
}
refusals!(
    SchemaAlreadyExists,
    SchemaNotEmpty,
    TableOrViewAlreadyExists,
    KrishivIcebergCommitConflict
);

/// A table's row: where its metadata is.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TableEntry {
    /// The current metadata file. Null only in a row another writer left half made.
    pub metadata_location: Option<String>,
    /// The metadata file before the last commit.
    pub previous_metadata_location: Option<String>,
}

/// Iceberg's JDBC catalog over a SQLite file; see the module documentation.
pub struct IcebergSqlCatalog {
    /// The name errors use (the declared catalog's).
    name: String,
    /// The `catalog_name` the rows carry.
    catalog_name: String,
    conn: Mutex<Connection>,
}

impl std::fmt::Debug for IcebergSqlCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSqlCatalog")
            .field("name", &self.name)
            .field("catalog_name", &self.catalog_name)
            .finish_non_exhaustive()
    }
}

fn quoted(part: &str) -> String {
    format!("`{}`", part.replace('`', "``"))
}

impl IcebergSqlCatalog {
    /// The catalog `name` over the file at `path`, reading and writing the rows whose `catalog_name` is
    /// `catalog_name` (PyIceberg's catalog name). The file and the two tables are made when missing.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` when the file cannot be opened or made (a missing directory, no permission), or is
    /// not an Iceberg JDBC catalog file; a read-only file without the tables cannot be given them.
    pub fn open(
        name: impl Into<String>,
        catalog_name: impl Into<String>,
        path: &Path,
    ) -> Result<Self, KrishivError> {
        let name = name.into();
        let conn = Connection::open(path).map_err(|e| fault(&name, "", Failure::from(e)))?;
        Self::with_connection(name, catalog_name.into(), conn)
    }

    /// As [`open`](Self::open), but SQLite opens the file read-only: every change is refused, and a file without the
    /// two tables is refused too.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` when the file is missing, cannot be read or is not an Iceberg JDBC catalog file.
    pub fn open_read_only(
        name: impl Into<String>,
        catalog_name: impl Into<String>,
        path: &Path,
    ) -> Result<Self, KrishivError> {
        let name = name.into();
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|e| fault(&name, "", Failure::from(e)))?;
        Self::with_connection(name, catalog_name.into(), conn)
    }

    /// A catalog in memory, gone when it is dropped (tests).
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` when SQLite cannot make the database.
    pub fn open_in_memory(
        name: impl Into<String>,
        catalog_name: impl Into<String>,
    ) -> Result<Self, KrishivError> {
        let name = name.into();
        let conn = Connection::open_in_memory().map_err(|e| fault(&name, "", Failure::from(e)))?;
        Self::with_connection(name, catalog_name.into(), conn)
    }

    fn with_connection(
        name: String,
        catalog_name: String,
        mut conn: Connection,
    ) -> Result<Self, KrishivError> {
        // The journal mode is left as the file has it: PyIceberg and Java open it with SQLite's default (a rollback
        // journal), and a catalog that only reads must not change the file.
        let started = std::time::Instant::now();
        loop {
            let left = BUSY_TIMEOUT.saturating_sub(started.elapsed());
            let attempt = conn
                .busy_timeout(left)
                .map_err(Failure::from)
                .and_then(|()| schema::prepare(&mut conn));
            match attempt {
                Ok(_) => break,
                // The first schema transaction of a new file can answer "locked" at once while another connection
                // makes the same tables; making them is idempotent, so try again within the one budget.
                Err(Failure::Sql(detail)) if detail.contains("locked") && !left.is_zero() => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(f) => return Err(fault(&name, "", f)),
            }
        }
        conn.busy_timeout(BUSY_TIMEOUT)
            .map_err(|e| fault(&name, "", Failure::from(e)))?;
        Ok(Self {
            name,
            catalog_name,
            conn: Mutex::new(conn),
        })
    }

    /// The `catalog_name` this catalog's rows carry.
    pub fn catalog_name(&self) -> &str {
        &self.catalog_name
    }

    /// The layout of the file's `iceberg_tables` now. Another client may add `iceberg_type` to a version 0 file at
    /// any time, so every operation reads the layout again in its own transaction.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` when the file cannot be read.
    pub fn schema_version(&self) -> Result<SchemaVersion, KrishivError> {
        self.read("", schema::current)
    }

    /// The namespaces one level below `parent` (the top level when it is empty), each as its levels, sorted.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND` when `parent` is given and does not exist; `KRISHIV_CATALOG_FAILURE`.
    pub fn list_namespaces(&self, parent: &[String]) -> Result<Vec<Vec<String>>, KrishivError> {
        let parent_text = if parent.is_empty() {
            String::new()
        } else {
            self.namespace_text(parent)?
        };
        self.read(&parent_text, |c| {
            if !parent.is_empty() && !self.namespace_exists_in(c, &parent_text)? {
                return Err(self.namespace_not_found(parent).into());
            }
            let mut found = BTreeSet::new();
            for namespace in self.all_namespaces(c)? {
                let levels: Vec<&str> = namespace.split('.').collect();
                if levels.len() > parent.len()
                    && levels.iter().zip(parent).all(|(have, want)| *have == want)
                {
                    found.insert(
                        levels[..=parent.len()]
                            .iter()
                            .map(|l| (*l).to_owned())
                            .collect::<Vec<_>>(),
                    );
                }
            }
            Ok(found.into_iter().collect())
        })
    }

    /// Whether `namespace` exists.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a namespace that cannot be stored; `KRISHIV_CATALOG_FAILURE`.
    pub fn namespace_exists(&self, namespace: &[String]) -> Result<bool, KrishivError> {
        let text = self.namespace_text(namespace)?;
        self.read(&text, |c| self.namespace_exists_in(c, &text))
    }

    /// Makes `namespace` with `properties`.
    ///
    /// # Errors
    /// `SCHEMA_ALREADY_EXISTS`; `KRISHIV_INVALID_CONFIG_VALUE` for a namespace that cannot be stored or the reserved
    /// property `exists`; `KRISHIV_CATALOG_FAILURE`.
    pub fn create_namespace(
        &self,
        namespace: &[String],
        properties: &BTreeMap<String, String>,
    ) -> Result<(), KrishivError> {
        let text = self.namespace_text(namespace)?;
        reserved(properties.keys())?;
        self.change(&text, |c| {
            if self.namespace_exists_in(c, &text)? {
                return Err(SchemaAlreadyExists {
                    schema_name: self.namespace_name(namespace),
                }
                .into());
            }
            let mut insert = c.prepare(
                "INSERT INTO iceberg_namespace_properties \
                 (catalog_name, namespace, property_key, property_value) VALUES (?1, ?2, ?3, ?4)",
            )?;
            insert.execute(params![self.catalog_name, text, EXISTS_PROPERTY, "true"])?;
            for (key, value) in properties {
                insert.execute(params![self.catalog_name, text, key, value])?;
            }
            Ok(())
        })
    }

    /// Drops `namespace`, which must hold no table and no namespace.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`; `SCHEMA_NOT_EMPTY`; `KRISHIV_CATALOG_FAILURE`.
    pub fn drop_namespace(&self, namespace: &[String]) -> Result<(), KrishivError> {
        let text = self.namespace_text(namespace)?;
        self.change(&text, |c| {
            if !self.namespace_exists_in(c, &text)? {
                return Err(self.namespace_not_found(namespace).into());
            }
            let inside = format!("{text}.");
            let busy = self.all_namespaces(c)?.into_iter().any(|n| n.starts_with(&inside))
                || c.query_row(
                    "SELECT EXISTS (SELECT 1 FROM iceberg_tables \
                     WHERE catalog_name = ?1 AND table_namespace = ?2)",
                    params![self.catalog_name, text],
                    |row| row.get::<_, bool>(0),
                )?;
            if busy {
                return Err(SchemaNotEmpty {
                    schema_name: self.namespace_name(namespace),
                }
                .into());
            }
            c.execute(
                "DELETE FROM iceberg_namespace_properties WHERE catalog_name = ?1 AND namespace = ?2",
                params![self.catalog_name, text],
            )?;
            Ok(())
        })
    }

    /// The properties of `namespace`, without the reserved `exists`.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`; `KRISHIV_CATALOG_FAILURE`.
    pub fn namespace_properties(
        &self,
        namespace: &[String],
    ) -> Result<BTreeMap<String, String>, KrishivError> {
        let text = self.namespace_text(namespace)?;
        self.read(&text, |c| {
            if !self.namespace_exists_in(c, &text)? {
                return Err(self.namespace_not_found(namespace).into());
            }
            let mut stmt = c.prepare(
                "SELECT property_key, property_value FROM iceberg_namespace_properties \
                 WHERE catalog_name = ?1 AND namespace = ?2",
            )?;
            let rows = stmt
                .query_map(params![self.catalog_name, text], |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<String>>(1)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows
                .into_iter()
                .filter_map(|(key, value)| Some((key?, value.unwrap_or_default())))
                .filter(|(key, _)| key != EXISTS_PROPERTY)
                .collect())
        })
    }

    /// Removes the `removals` and sets the `updates` of `namespace`, in one transaction.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`; `KRISHIV_INVALID_CONFIG_VALUE` for a key both removed and set or the reserved `exists`;
    /// `KRISHIV_CATALOG_FAILURE`.
    pub fn update_namespace_properties(
        &self,
        namespace: &[String],
        removals: &[String],
        updates: &BTreeMap<String, String>,
    ) -> Result<(), KrishivError> {
        let text = self.namespace_text(namespace)?;
        reserved(removals.iter().chain(updates.keys()))?;
        if let Some(both) = removals.iter().find(|k| updates.contains_key(*k)) {
            return Err(KrishivInvalidConfigValue {
                value: both.clone(),
                key: "namespace property".to_owned(),
                reason: "a property cannot be removed and set in one change".to_owned(),
            }
            .into());
        }
        self.change(&text, |c| {
            if !self.namespace_exists_in(c, &text)? {
                return Err(self.namespace_not_found(namespace).into());
            }
            let mut delete = c.prepare(
                "DELETE FROM iceberg_namespace_properties \
                 WHERE catalog_name = ?1 AND namespace = ?2 AND property_key = ?3",
            )?;
            for key in removals.iter().chain(updates.keys()) {
                delete.execute(params![self.catalog_name, text, key])?;
            }
            let mut insert = c.prepare(
                "INSERT INTO iceberg_namespace_properties \
                 (catalog_name, namespace, property_key, property_value) VALUES (?1, ?2, ?3, ?4)",
            )?;
            for (key, value) in updates {
                insert.execute(params![self.catalog_name, text, key, value])?;
            }
            Ok(())
        })
    }

    /// The names of the tables of `namespace`, sorted (views in a version 1 file are left out).
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`; `KRISHIV_CATALOG_FAILURE`.
    pub fn list_tables(&self, namespace: &[String]) -> Result<Vec<String>, KrishivError> {
        let text = self.namespace_text(namespace)?;
        self.read(&text, |c| {
            if !self.namespace_exists_in(c, &text)? {
                return Err(self.namespace_not_found(namespace).into());
            }
            self.names(c, &text, Self::tables_only(c)?)
        })
    }

    /// The row of table `name` in `namespace`.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND`; `KRISHIV_CATALOG_FAILURE`.
    pub fn load_table(&self, namespace: &[String], name: &str) -> Result<TableEntry, KrishivError> {
        let text = self.namespace_text(namespace)?;
        let relation = self.relation(namespace, name);
        self.read(&relation, |c| {
            self.entry(c, &text, name, Self::tables_only(c)?)?
                .ok_or_else(|| self.table_not_found(namespace, name).into())
        })
    }

    /// Adds table `name` to `namespace` with the metadata file the caller has just written at `metadata_location`.
    ///
    /// # Errors
    /// As [`register_table`](Self::register_table).
    pub fn create_table(
        &self,
        namespace: &[String],
        name: &str,
        metadata_location: &str,
    ) -> Result<(), KrishivError> {
        self.register_table(namespace, name, metadata_location)
    }

    /// Adds table `name` to `namespace` over the existing metadata file at `metadata_location`.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`; `TABLE_OR_VIEW_ALREADY_EXISTS` when a table or a view has the name;
    /// `KRISHIV_INVALID_CONFIG_VALUE` for an empty name or location; `KRISHIV_CATALOG_FAILURE`.
    pub fn register_table(
        &self,
        namespace: &[String],
        name: &str,
        metadata_location: &str,
    ) -> Result<(), KrishivError> {
        self.add(namespace, name, metadata_location)
            .map_err(|e| e.error)
    }

    /// As [`register_table`](Self::register_table), and says whether a failed call may have been saved.
    ///
    /// # Errors
    /// [`SwapFailure`] with the errors of [`register_table`](Self::register_table).
    pub fn add(
        &self,
        namespace: &[String],
        name: &str,
        metadata_location: &str,
    ) -> Result<(), SwapFailure> {
        let unchanged = |error: KrishivError| SwapFailure {
            error,
            may_have_moved: false,
        };
        let text = self.namespace_text(namespace).map_err(unchanged)?;
        check_name(name).map_err(unchanged)?;
        if metadata_location.is_empty() {
            return Err(unchanged(invalid("", "metadata location", "it is empty")));
        }
        let relation = self.relation(namespace, name);
        self.try_change(|c| {
            if !self.namespace_exists_in(c, &text)? {
                return Err(self.namespace_not_found(namespace).into());
            }
            if self.row_exists(c, &text, name)? {
                return Err(TableOrViewAlreadyExists {
                    relation_name: relation.clone(),
                }
                .into());
            }
            match schema::current(c)? {
                SchemaVersion::V0 => c.execute(
                    "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, \
                     metadata_location, previous_metadata_location) VALUES (?1, ?2, ?3, ?4, null)",
                    params![self.catalog_name, text, name, metadata_location],
                )?,
                SchemaVersion::V1 => c.execute(
                    "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, \
                     metadata_location, previous_metadata_location, iceberg_type) \
                     VALUES (?1, ?2, ?3, ?4, null, 'TABLE')",
                    params![self.catalog_name, text, name, metadata_location],
                )?,
            };
            Ok(())
        })
        .map_err(|failure| SwapFailure {
            may_have_moved: matches!(failure, Failure::Commit(_)),
            error: fault(&self.name, &relation, failure),
        })
    }

    /// Removes table `name` from `namespace`. Its files stay where they are.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND`; `KRISHIV_CATALOG_FAILURE`.
    pub fn drop_table(&self, namespace: &[String], name: &str) -> Result<(), KrishivError> {
        let text = self.namespace_text(namespace)?;
        let relation = self.relation(namespace, name);
        self.change(&relation, |c| {
            let removed = c.execute(
                &format!(
                    "DELETE FROM iceberg_tables \
                     WHERE catalog_name = ?1 AND table_namespace = ?2 AND table_name = ?3{}",
                    Self::tables_only(c)?
                ),
                params![self.catalog_name, text, name],
            )?;
            if removed == 0 {
                return Err(self.table_not_found(namespace, name).into());
            }
            Ok(())
        })
    }

    /// Renames table `from` of `from_namespace` to `to` of `to_namespace`. A rename to its own name changes nothing.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND`; `SCHEMA_NOT_FOUND` for the target namespace; `TABLE_OR_VIEW_ALREADY_EXISTS`;
    /// `KRISHIV_CATALOG_FAILURE`.
    pub fn rename_table(
        &self,
        from_namespace: &[String],
        from: &str,
        to_namespace: &[String],
        to: &str,
    ) -> Result<(), KrishivError> {
        let from_text = self.namespace_text(from_namespace)?;
        let to_text = self.namespace_text(to_namespace)?;
        check_name(to)?;
        let relation = self.relation(from_namespace, from);
        self.change(&relation, |c| {
            if self
                .entry(c, &from_text, from, Self::tables_only(c)?)?
                .is_none()
            {
                return Err(self.table_not_found(from_namespace, from).into());
            }
            if (&from_text, from) == (&to_text, to) {
                return Ok(());
            }
            if !self.namespace_exists_in(c, &to_text)? {
                return Err(self.namespace_not_found(to_namespace).into());
            }
            if self.row_exists(c, &to_text, to)? {
                return Err(TableOrViewAlreadyExists {
                    relation_name: self.relation(to_namespace, to),
                }
                .into());
            }
            c.execute(
                &format!(
                    "UPDATE iceberg_tables SET table_namespace = ?1, table_name = ?2 \
                     WHERE catalog_name = ?3 AND table_namespace = ?4 AND table_name = ?5{}",
                    Self::tables_only(c)?
                ),
                params![to_text, to, self.catalog_name, from_text, from],
            )?;
            Ok(())
        })
    }

    /// Commits table `name` from the metadata file at `expected` to the one at `next`: the row moves only if its
    /// metadata location is still `expected`, and `expected` becomes its previous location. `snapshot_id` is the
    /// snapshot the commit adds, for the error.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_COMMIT_CONFLICT` when another writer moved the table first (nothing is changed);
    /// `TABLE_OR_VIEW_NOT_FOUND`; `KRISHIV_CATALOG_FAILURE`.
    pub fn commit(
        &self,
        namespace: &[String],
        name: &str,
        expected: &str,
        next: &str,
        snapshot_id: Option<i64>,
    ) -> Result<(), KrishivError> {
        self.swap(namespace, name, expected, next, snapshot_id)
            .map_err(|failure| failure.error)
    }

    /// As [`commit`](Self::commit), and says whether a failed commit may have been saved.
    ///
    /// # Errors
    /// [`SwapFailure`] with the errors of [`commit`](Self::commit).
    pub fn swap(
        &self,
        namespace: &[String],
        name: &str,
        expected: &str,
        next: &str,
        snapshot_id: Option<i64>,
    ) -> Result<(), SwapFailure> {
        let unchanged = |error: KrishivError| SwapFailure {
            error,
            may_have_moved: false,
        };
        let text = self.namespace_text(namespace).map_err(unchanged)?;
        if next.is_empty() {
            return Err(unchanged(invalid("", "metadata location", "it is empty")));
        }
        let relation = self.relation(namespace, name);
        self.try_change(|c| {
            // The swap itself, as Java's `JdbcUtil.V0_DO_COMMIT_SQL` / `V1_DO_COMMIT_TABLE_SQL` and PyIceberg's
            // `commit_table` write it.
            let moved = c.execute(
                &format!(
                    "UPDATE iceberg_tables SET metadata_location = ?1, previous_metadata_location = ?2 \
                     WHERE catalog_name = ?3 AND table_namespace = ?4 AND table_name = ?5 \
                     AND metadata_location = ?2{}",
                    Self::tables_only(c)?
                ),
                params![next, expected, self.catalog_name, text, name],
            )?;
            if moved == 1 {
                return Ok(());
            }
            if self.entry(c, &text, name, Self::tables_only(c)?)?.is_none() {
                return Err(self.table_not_found(namespace, name).into());
            }
            Err(KrishivIcebergCommitConflict {
                table: relation.clone(),
                snapshot_id: snapshot_id.map_or_else(|| "none".to_owned(), |id| id.to_string()),
                conflicting_snapshot_id: "unknown".to_owned(),
                check: "metadata location".to_owned(),
                message: "another writer committed to the table first, so its metadata file is no longer the \
                          one this commit started from."
                    .to_owned(),
                files: "the catalog was not changed".to_owned(),
            }
            .into())
        })
        .map_err(|failure| SwapFailure {
            may_have_moved: matches!(failure, Failure::Commit(_)),
            error: fault(&self.name, &relation, failure),
        })
    }

    /// ` AND (iceberg_type ...)` keeping table rows of a version 1 file; nothing for version 0, where every row is a
    /// table (Java's `V1_*_TABLE_SQL`, PyIceberg's `_iceberg_type_filter`). The layout is read in the operation's own
    /// transaction, as another client may add `iceberg_type` while this catalog is open.
    fn tables_only(c: &Connection) -> Result<&'static str, Failure> {
        Ok(match schema::current(c)? {
            SchemaVersion::V0 => "",
            SchemaVersion::V1 => " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)",
        })
    }

    /// The names of the rows of `namespace` that `kind`, a row filter as of `tables_only`, keeps; sorted.
    fn names(
        &self,
        c: &Connection,
        namespace: &str,
        kind: &'static str,
    ) -> Result<Vec<String>, Failure> {
        let mut stmt = c.prepare(&format!(
            "SELECT table_name FROM iceberg_tables \
             WHERE catalog_name = ?1 AND table_namespace = ?2{kind} ORDER BY table_name"
        ))?;
        let names = stmt
            .query_map(params![self.catalog_name, namespace], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(names)
    }

    /// The row of `name` when `kind`, a row filter as of `tables_only`, keeps it.
    fn entry(
        &self,
        c: &Connection,
        namespace: &str,
        name: &str,
        kind: &'static str,
    ) -> Result<Option<TableEntry>, Failure> {
        let sql = format!(
            "SELECT metadata_location, previous_metadata_location FROM iceberg_tables \
             WHERE catalog_name = ?1 AND table_namespace = ?2 AND table_name = ?3{kind}"
        );
        Ok(
            c.query_row(&sql, params![self.catalog_name, namespace, name], |row| {
                Ok(TableEntry {
                    metadata_location: row.get(0)?,
                    previous_metadata_location: row.get(1)?,
                })
            })
            .optional()?,
        )
    }

    /// Whether any row, a table's or a view's, has the name.
    fn row_exists(&self, c: &Connection, namespace: &str, name: &str) -> Result<bool, Failure> {
        Ok(c.query_row(
            "SELECT EXISTS (SELECT 1 FROM iceberg_tables \
             WHERE catalog_name = ?1 AND table_namespace = ?2 AND table_name = ?3)",
            params![self.catalog_name, namespace, name],
            |row| row.get(0),
        )?)
    }

    /// Every namespace a row of either table names, as stored. The prefix match is done here rather than with
    /// `LIKE`, which SQLite matches without regard to case.
    fn all_namespaces(&self, c: &Connection) -> Result<Vec<String>, Failure> {
        let mut stmt = c.prepare(
            "SELECT table_namespace FROM iceberg_tables WHERE catalog_name = ?1 \
             UNION SELECT namespace FROM iceberg_namespace_properties WHERE catalog_name = ?1",
        )?;
        let names = stmt
            .query_map([&self.catalog_name], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(names)
    }

    /// Java's `JdbcUtil.namespaceExists`: a row of either table in the namespace or below it.
    fn namespace_exists_in(&self, c: &Connection, text: &str) -> Result<bool, Failure> {
        let inside = format!("{text}.");
        Ok(self
            .all_namespaces(c)?
            .iter()
            .any(|n| n == text || n.starts_with(&inside)))
    }

    /// The stored form of `namespace`.
    fn namespace_text(&self, namespace: &[String]) -> Result<String, KrishivError> {
        if namespace.is_empty() {
            return Err(invalid(
                "",
                "namespace",
                "a table's namespace has at least one level",
            ));
        }
        if let Some(level) = namespace.iter().find(|l| l.is_empty() || l.contains('.')) {
            return Err(invalid(
                level,
                "namespace",
                "a level of a SQL catalog namespace is not empty and has no `.`, which separates levels in the file",
            ));
        }
        Ok(namespace.join("."))
    }

    fn namespace_name(&self, namespace: &[String]) -> String {
        std::iter::once(&self.name)
            .chain(namespace)
            .map(|p| quoted(p))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn relation(&self, namespace: &[String], name: &str) -> String {
        format!("{}.{}", self.namespace_name(namespace), quoted(name))
    }

    fn namespace_not_found(&self, namespace: &[String]) -> KrishivError {
        SchemaNotFound {
            schema_name: self.namespace_name(namespace),
        }
        .into()
    }

    fn table_not_found(&self, namespace: &[String], name: &str) -> KrishivError {
        TableOrViewNotFound {
            relation_name: self.relation(namespace, name),
            search_path: format!("[{}]", self.namespace_name(namespace)),
        }
        .into()
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A read, in one transaction so it sees one state of the file.
    fn read<T>(
        &self,
        relation: &str,
        f: impl FnOnce(&Connection) -> Result<T, Failure>,
    ) -> Result<T, KrishivError> {
        let mut conn = self.lock();
        let run = |conn: &mut Connection| -> Result<T, Failure> {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)?;
            let value = f(&tx)?;
            tx.commit()?;
            Ok(value)
        };
        run(&mut conn).map_err(|failure| fault(&self.name, relation, failure))
    }

    /// One change in one immediate transaction: all of it or, on any failure or refusal, none of it.
    fn change(
        &self,
        relation: &str,
        f: impl FnOnce(&Connection) -> Result<(), Failure>,
    ) -> Result<(), KrishivError> {
        self.try_change(f)
            .map_err(|failure| fault(&self.name, relation, failure))
    }

    /// [`change`](Self::change) before its failure becomes an error. After [`Failure::Commit`] the change may be in
    /// the file; after any other it is not.
    fn try_change(
        &self,
        f: impl FnOnce(&Connection) -> Result<(), Failure>,
    ) -> Result<(), Failure> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        f(&tx)?;
        tx.commit().map_err(|e| commit_failure(&e))
    }
}

/// Refuses the reserved property among `keys`.
fn reserved<'a>(mut keys: impl Iterator<Item = &'a String>) -> Result<(), KrishivError> {
    if keys.any(|k| k == EXISTS_PROPERTY) {
        return Err(invalid(
            EXISTS_PROPERTY,
            "namespace property",
            "the SQL catalog keeps this property itself",
        ));
    }
    Ok(())
}

fn check_name(name: &str) -> Result<(), KrishivError> {
    if name.is_empty() {
        return Err(invalid("", "table name", "it is empty"));
    }
    Ok(())
}

fn invalid(value: &str, key: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: quoted(value),
        key: key.to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

/// Logs what SQLite said, cut short.
fn log_failure(catalog: &str, relation: &str, detail: &str) {
    let mut cut: String = detail.chars().take(LOGGED_DETAIL_CHARS).collect();
    if detail.chars().count() > LOGGED_DETAIL_CHARS {
        cut.push('…');
    }
    tracing::warn!(
        target: "krishiv::catalog",
        catalog,
        table = relation,
        detail = cut.as_str(),
        "the Iceberg SQL catalog failed"
    );
}

/// The error for `failure`: a refusal as it is; a SQLite failure as `KRISHIV_CATALOG_FAILURE`, with the detail in the
/// log only (cut short) unless it is one the caller can act on.
fn fault(catalog: &str, relation: &str, failure: Failure) -> KrishivError {
    let reason = match failure {
        Failure::Krishiv(e) => return e,
        Failure::Shape(reason) => format!("the catalog file cannot be used: {reason}"),
        Failure::Sql(detail) if detail.contains("readonly") || detail.contains("read-only") => {
            "the catalog file is read-only, so it cannot be changed".to_owned()
        }
        Failure::Sql(detail) if detail.contains("unable to open") => {
            "the catalog file cannot be opened or made (check that its directory exists and can be written)"
                .to_owned()
        }
        Failure::Commit(detail) => {
            log_failure(catalog, relation, &detail);
            "saving the change failed, so it may or may not have been made; read the table again before a retry \
             (the server log has the detail, target `krishiv::catalog`)"
                .to_owned()
        }
        Failure::Sql(detail) => {
            log_failure(catalog, relation, &detail);
            "the call failed; the server log has the detail (target `krishiv::catalog`)".to_owned()
        }
    };
    KrishivCatalogFailure {
        catalog: quoted(catalog),
        relation_name: relation.to_owned(),
        reason,
    }
    .into()
}

#[cfg(test)]
mod tests;
