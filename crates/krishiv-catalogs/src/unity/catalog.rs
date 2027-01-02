// SPDX-License-Identifier: Apache-2.0
//! `UnityCatalog`: one Unity Catalog catalog as a read-only `krishiv_plan` [`Catalog`] (design P3-lakehouse §3, §5.6).
//!
//! A UC three-level name is `catalog.schema.table`; one Krishiv catalog serves one UC catalog, so a Krishiv table is
//! `<krishiv catalog>.<schema>.<table>` (one-part namespace). There is no write half: `as_write()` is `None` and
//! `capabilities().writes` is false, so the capability check raises `UNSUPPORTED_FEATURE.CATALOG_OPERATION` for any
//! write or DDL before a side effect.
//!
//! What a table exposes by `data_source_format`: `DELTA`, `PARQUET` and `CSV` give a [`UnityFormat`] and a storage
//! location (checked by [`check_location`], a refusal is a catalog fault naming no location); every other format,
//! Iceberg included, is `UNSUPPORTED_FEATURE.TABLE_OPERATION` (UC serves its Iceberg tables through its own Iceberg
//! REST endpoint, which is not built here). Columns come from `type_text` (Spark catalog type strings), ordered by
//! `position`, partition columns from `partition_index`. Each call runs on the blocking pool.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use krishiv_common::error::{
    KrishivCatalogFailure, KrishivCatalogLimitExceeded, KrishivError, KrishivUnsupportedFeature,
    SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
    UnsupportedFeatureCatalogOperation, UnsupportedFeatureTableOperation,
};
use krishiv_plan::analyzer::pin_without_time_travel;
use krishiv_plan::analyzer::{
    BoxFuture, Catalog, FileMetadata, NameForm, TableColumn, TableIdent, TableInfo, TableKind,
    TableMeta,
};
use krishiv_plan::{Canonical, TableRead};
use krishiv_types::{DataType, parse_data_type};

use super::client::{UcColumn, UcNewTable, UcTable, UcWriteError, UnityClient};
use super::config::UnityConfig;
use super::error::{quoted, shortened};
use crate::auth::delegated::RestCaller;
use crate::location::{LocationPolicy, check_location};

/// The longest `char(n)`/`varchar(n)` or column type string Krishiv parses.
const MAX_DECLARED_LEN: usize = 4096;

/// The file formats of a UC table Krishiv reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnityFormat {
    /// A Delta table at the storage location.
    Delta,
    /// Parquet files at the storage location.
    Parquet,
    /// CSV files at the storage location.
    Csv,
}

/// What a UC table is, read and checked: the planner's [`TableMeta`] plus what a reader of its files needs.
#[derive(Debug, Clone)]
pub struct UnityTable {
    /// The table as the analyzer sees it.
    pub meta: TableMeta,
    /// How its files are laid out.
    pub format: UnityFormat,
    /// Where its files are, after the location rules.
    pub location: String,
    /// The partition columns, in order of `partition_index`.
    pub partition_columns: Vec<String>,
    /// `MANAGED` or `EXTERNAL`, as UC says. A `MANAGED` Delta table of a v0.7.0 server may be catalog-managed: its
    /// log has commits UC ratified and has not backfilled, so a by-path read of `location` can be stale. T021 decides
    /// (design P3-lakehouse §3) before any reader opens one; until then nothing reads it.
    pub table_type: Option<String>,
    /// The table's string-valued properties.
    pub properties: BTreeMap<String, String>,
    /// The `table_id` `temporary-table-credentials` takes; `None` when UC gave none usable (no vended credential).
    pub table_id: Option<String>,
}

/// What UC says a table is, for a declared catalog that also reads UC's Iceberg REST endpoint.
#[cfg(feature = "unity-session")]
pub(crate) enum UnityRouted {
    /// A table read through this client (Delta, Parquet or CSV).
    Table(Box<UnityTable>),
    /// A `MANAGED` or `EXTERNAL` Iceberg table: its metadata and files come from the Iceberg REST endpoint.
    Iceberg,
}

struct Inner {
    name: String,
    client: Arc<UnityClient>,
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    /// Whether the log already says that drops go by name on this server.
    warned_drop_by_name: AtomicBool,
}

/// A Unity Catalog catalog, read-only. Cheap to clone.
#[derive(Clone)]
pub struct UnityCatalog {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for UnityCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnityCatalog")
            .field("name", &self.inner.name)
            .field("uc_catalog", &self.inner.client.uc_catalog())
            .finish_non_exhaustive()
    }
}

impl UnityCatalog {
    /// A Krishiv catalog named `name` over the UC catalog `config` declares; `policy` decides which storage
    /// locations it may name. Nothing connects until the first call.
    ///
    /// # Errors
    /// An invalid declaration, or the HTTP client could not start.
    pub fn new(
        name: impl Into<String>,
        config: UnityConfig,
        policy: Arc<dyn LocationPolicy + Send + Sync>,
    ) -> Result<Self, KrishivError> {
        let name = name.into();
        let client = UnityClient::new(name.clone(), config)?;
        Ok(Self {
            inner: Arc::new(Inner {
                name,
                client: Arc::new(client),
                policy,
                warned_drop_by_name: AtomicBool::new(false),
            }),
        })
    }

    /// The schemas of the UC catalog (blocking).
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` or `KRISHIV_CATALOG_LIMIT_EXCEEDED`.
    pub fn list_schemas(&self) -> Result<Vec<String>, KrishivError> {
        self.inner.client.list_schemas()
    }

    /// The client, for the calls a declared catalog makes per caller.
    #[cfg(feature = "unity-session")]
    pub(crate) fn client(&self) -> &Arc<UnityClient> {
        &self.inner.client
    }

    /// The tables of `schema` (blocking).
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` or `KRISHIV_CATALOG_LIMIT_EXCEEDED`.
    pub fn list_tables(&self, schema: &str) -> Result<Vec<String>, KrishivError> {
        self.inner.client.list_tables(schema)
    }

    /// `schema.table`, read and checked (blocking); `None` when UC does not know it.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE`, `KRISHIV_CATALOG_LIMIT_EXCEEDED`, `KRISHIV_CATALOG_LOCATION_REFUSED`,
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a format other than Delta, Parquet and CSV.
    pub fn load(&self, schema: &str, table: &str) -> Result<Option<UnityTable>, KrishivError> {
        self.load_as(&RestCaller::server(), schema, table)
    }

    /// [`Self::load`] as `caller` sees the table (blocking).
    ///
    /// # Errors
    /// As [`Self::load`]; `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.
    pub fn load_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
    ) -> Result<Option<UnityTable>, KrishivError> {
        let Some(raw) = self.inner.client.get_table_as(caller, schema, table)? else {
            return Ok(None);
        };
        self.checked(schema, table, raw).map(Some)
    }

    /// [`Self::load_as`], but an Iceberg table is named instead of refused (blocking).
    ///
    /// # Errors
    /// As [`Self::load_as`].
    #[cfg(feature = "unity-session")]
    pub(crate) fn route_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
    ) -> Result<Option<UnityRouted>, KrishivError> {
        let Some(raw) = self.inner.client.get_table_as(caller, schema, table)? else {
            return Ok(None);
        };
        let iceberg = raw
            .data_source_format
            .as_deref()
            .is_some_and(|f| f.eq_ignore_ascii_case("ICEBERG"));
        if iceberg {
            check_table_type(&self.relation(schema, table), raw.table_type.as_deref())?;
            return Ok(Some(UnityRouted::Iceberg));
        }
        self.checked(schema, table, raw)
            .map(|t| Some(UnityRouted::Table(Box::new(t))))
    }

    fn relation(&self, schema: &str, table: &str) -> String {
        format!(
            "{}.{}.{}",
            quoted(&self.inner.name),
            quoted(schema),
            quoted(table)
        )
    }

    fn checked(&self, schema: &str, table: &str, raw: UcTable) -> Result<UnityTable, KrishivError> {
        convert(
            &self.inner.name,
            &self.relation(schema, table),
            schema,
            table,
            raw,
            self.inner.policy.as_ref(),
            self.inner.client.limits().max_columns,
        )
    }
}

/// The write calls (UC-8, `0.4-unity.md` §5.3): `EXTERNAL` tables and schemas only. Each is blocking, runs as `caller`,
/// and sends its request once (see [`UnityClient::create_schema_as`]). A caller's session decides whether any of this
/// is reachable: the declared catalog offers it only with `option.write`.
impl UnityCatalog {
    fn unsupported_operation(&self, operation: &str) -> KrishivError {
        UnsupportedFeatureCatalogOperation {
            catalog_name: quoted(&self.inner.name),
            operation: operation.to_owned(),
        }
        .into()
    }

    /// The one schema part of a namespace, as UC is asked for it (lower case: UC folds names).
    fn schema_part(&self, namespace: &[String]) -> Result<String, KrishivError> {
        match namespace {
            [schema] => Ok(krishiv_types::fold_name(schema)),
            _ => Err(self.unsupported_operation(
                "a nested namespace (a Unity Catalog schema has one level)",
            )),
        }
    }

    /// `CREATE SCHEMA`.
    ///
    /// # Errors
    /// `SCHEMA_ALREADY_EXISTS`; `UNSUPPORTED_FEATURE.CATALOG_OPERATION` for a location or properties (UC takes a
    /// comment only); the catalog's failure.
    pub fn create_schema_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        comment: Option<&str>,
        has_location_or_properties: bool,
    ) -> Result<(), KrishivError> {
        let schema = self.schema_part(namespace)?;
        if has_location_or_properties {
            return Err(self.unsupported_operation(
                "CREATE SCHEMA with a location or properties (a Unity Catalog schema takes a comment only)",
            ));
        }
        match self.inner.client.create_schema_as(caller, &schema, comment) {
            Ok(()) => Ok(()),
            Err(UcWriteError::AlreadyExists) => Err(SchemaAlreadyExists {
                schema_name: quoted(&schema),
            }
            .into()),
            Err(UcWriteError::NotFound) => Err(self.not_found_schema(&schema)),
            Err(UcWriteError::Failed(e) | UcWriteError::Unclear(e)) => Err(e),
        }
    }

    fn not_found_schema(&self, schema: &str) -> KrishivError {
        SchemaNotFound {
            schema_name: quoted(schema),
        }
        .into()
    }

    /// `DROP SCHEMA`; without `cascade` a schema with tables is `SCHEMA_NOT_EMPTY` (checked by listing first: the
    /// server's own refusal code is unverified, and a table created between the two calls is the server's to refuse).
    /// With `cascade` every listed table must be `EXTERNAL`, checked before anything is deleted; they are then dropped
    /// one by one as [`Self::drop_table_as`] does, each name pushed to `dropped` (also when a later request fails). The
    /// schema's own delete is never forced: UC's `force` deletes `MANAGED` data, volumes and functions, so a schema
    /// that still holds any of those, or a table the caller cannot see, is the server's to refuse.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`, `SCHEMA_NOT_EMPTY`; `UNSUPPORTED_FEATURE.TABLE_OPERATION` for `cascade` over a table that
    /// is not `EXTERNAL`; the catalog's failure.
    pub fn drop_schema_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        cascade: bool,
        dropped: &mut Vec<String>,
    ) -> Result<(), KrishivError> {
        let schema = self.schema_part(namespace)?;
        let Some(tables) = self.inner.client.find_tables_as(caller, &schema)? else {
            return Err(self.not_found_schema(&schema));
        };
        if !cascade && !tables.is_empty() {
            return Err(SchemaNotEmpty {
                schema_name: quoted(&schema),
            }
            .into());
        }
        for table in &tables {
            if let Some(raw) = self.inner.client.get_table_as(caller, &schema, table)? {
                self.check_droppable(&schema, table, &raw)?;
            }
        }
        let by_rename = !tables.is_empty() && self.inner.client.renames_tables_as(caller)?;
        for table in tables {
            if self.drop_one(
                caller,
                &schema,
                &krishiv_types::fold_name(&table),
                Some(by_rename),
            )? {
                dropped.push(table);
            }
        }
        match self.inner.client.delete_schema_as(caller, &schema, false) {
            Ok(()) => Ok(()),
            Err(UcWriteError::NotFound) => Err(self.not_found_schema(&schema)),
            Err(UcWriteError::AlreadyExists) => Err(self.unsupported_operation("DROP SCHEMA")),
            Err(UcWriteError::Failed(e) | UcWriteError::Unclear(e)) => Err(e),
        }
    }

    /// `CREATE TABLE` of an `EXTERNAL` table at `info.location`, which goes through the location policy first.
    /// Returns whether it was created (`false`: it existed and `ignore_existing`).
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for no location (a `MANAGED` table is UC-7's), a format other than
    /// Delta, Parquet or CSV, partition columns or table properties (not sent yet); `KRISHIV_CATALOG_LOCATION_REFUSED`;
    /// `SCHEMA_NOT_FOUND`; `TABLE_OR_VIEW_ALREADY_EXISTS`; the catalog's failure.
    pub fn create_table_as(
        &self,
        caller: &RestCaller,
        info: &TableInfo,
        ignore_existing: bool,
    ) -> Result<bool, KrishivError> {
        let schema = self.schema_part(&info.ident.namespace)?;
        let name = krishiv_types::fold_name(&info.ident.name);
        let relation = self.relation(&schema, &name);
        let refuse = |operation: &str| {
            KrishivError::from(UnsupportedFeatureTableOperation {
                table_name: relation.clone(),
                operation: operation.to_owned(),
            })
        };
        let Some(location) = info.location.as_deref() else {
            return Err(refuse(
                "creating a MANAGED Unity Catalog table (give the table a LOCATION: managed tables are not written yet)",
            ));
        };
        if !info.partition_columns.is_empty() {
            return Err(refuse("creating a partitioned Unity Catalog table"));
        }
        let mut properties = info.properties.clone();
        let provider = properties.remove("provider");
        let comment = info
            .comment
            .clone()
            .or_else(|| properties.remove("comment"));
        if !properties.is_empty() {
            return Err(refuse(
                "creating a Unity Catalog table with table properties",
            ));
        }
        let format = match provider.as_deref().map(str::to_ascii_lowercase).as_deref() {
            Some("delta") => "DELTA",
            None | Some("parquet") => "PARQUET",
            Some("csv") => "CSV",
            Some(_) => {
                return Err(refuse(
                    "creating a Unity Catalog table in a format other than Delta, Parquet or CSV",
                ));
            }
        };
        check_location(
            &self.inner.name,
            &relation,
            location,
            self.inner.policy.as_ref(),
        )?;
        let columns = info
            .columns
            .iter()
            .map(|c| UcColumn {
                name: c.name.clone(),
                type_text: c
                    .char_varchar
                    .clone()
                    .unwrap_or_else(|| c.data_type.catalog_string()),
                nullable: c.nullable,
                position: None,
                partition_index: None,
                comment: None,
                data_type: Some(c.data_type.clone()),
            })
            .collect();
        let new = UcNewTable {
            schema: schema.clone(),
            name,
            format,
            columns,
            location: location.to_owned(),
            comment,
        };
        match self.inner.client.create_table_as(caller, &new) {
            Ok(()) => Ok(true),
            Err(UcWriteError::AlreadyExists) if ignore_existing => Ok(false),
            Err(UcWriteError::AlreadyExists) => Err(TableOrViewAlreadyExists {
                relation_name: info.ident.to_string(),
            }
            .into()),
            Err(UcWriteError::NotFound) => Err(self.not_found_schema(&schema)),
            Err(UcWriteError::Failed(e) | UcWriteError::Unclear(e)) => Err(e),
        }
    }

    fn check_droppable(&self, schema: &str, name: &str, raw: &UcTable) -> Result<(), KrishivError> {
        let external = raw
            .table_type
            .as_deref()
            .is_some_and(|t| t.eq_ignore_ascii_case("EXTERNAL"));
        if external {
            return Ok(());
        }
        Err(UnsupportedFeatureTableOperation {
            table_name: self.relation(schema, name),
            operation: "dropping a Unity Catalog table that is not EXTERNAL (dropping a managed table deletes its data and is not supported yet)".to_owned(),
        }
        .into())
    }

    /// `DROP TABLE` of an `EXTERNAL` table (its files are never touched). Whether it existed.
    ///
    /// UC v0.7.0's delete goes by name and takes no table id, so a table dropped and recreated as `MANAGED` after the
    /// type check would be deleted with its data. The drop therefore moves the entry to a private name first
    /// (`__krishiv_drop_<random>`), checks what it moved (same id, `EXTERNAL`) and deletes that name; anything else is
    /// renamed back and the drop fails. A process that dies in between leaves the entry under the private name, where
    /// it can be dropped or renamed. A server without the rename route gets the check and the delete by name, with that
    /// race. A `MANAGED` table (or one of another type) is refused before anything is sent: dropping it deletes data
    /// (UC-7).
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a table that is not `EXTERNAL`; the catalog's failure, which names the
    /// private name when the entry has it or may still get it (a rename without a clear answer), and which is also what
    /// a table without a usable id gets on a server that renames.
    pub fn drop_table_as(
        &self,
        caller: &RestCaller,
        namespace: &[String],
        table: &str,
    ) -> Result<bool, KrishivError> {
        let schema = self.schema_part(namespace)?;
        self.drop_one(caller, &schema, &krishiv_types::fold_name(table), None)
    }

    /// [`Self::drop_table_as`]; `by_rename` is whether the server renames tables, `None` to ask it once the table is
    /// known to be there and `EXTERNAL`.
    fn drop_one(
        &self,
        caller: &RestCaller,
        schema: &str,
        name: &str,
        by_rename: Option<bool>,
    ) -> Result<bool, KrishivError> {
        let client = &self.inner.client;
        let Some(raw) = client.get_table_as(caller, schema, name)? else {
            return Ok(false);
        };
        self.check_droppable(schema, name, &raw)?;
        let by_rename = match by_rename {
            Some(known) => known,
            None => client.renames_tables_as(caller)?,
        };
        if by_rename {
            return self.drop_by_rename(caller, schema, name, &raw);
        }
        if !self.inner.warned_drop_by_name.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                target: "krishiv::catalog",
                catalog = %self.inner.name,
                "this Unity Catalog server has no table rename call, so DROP TABLE deletes by name: a table dropped and recreated as managed just before the delete would lose its data (logged once per catalog)"
            );
        }
        match client.delete_table_as(caller, schema, name) {
            Ok(()) => Ok(true),
            Err(UcWriteError::NotFound) => Ok(false),
            Err(UcWriteError::AlreadyExists) => Err(self.unsupported_operation("DROP TABLE")),
            Err(UcWriteError::Failed(e) | UcWriteError::Unclear(e)) => Err(e),
        }
    }

    fn drop_by_rename(
        &self,
        caller: &RestCaller,
        schema: &str,
        name: &str,
        checked: &UcTable,
    ) -> Result<bool, KrishivError> {
        let client = &self.inner.client;
        // Without an id the entry that was moved cannot be told from another one.
        if checked.table_id.is_none() {
            return Err(self.drop_failure(
                schema,
                name,
                "the server gave no usable table id, so the drop cannot check which table it deletes; nothing was changed",
            ));
        }
        let private = private_name()
            .ok_or_else(|| self.drop_failure(schema, name, "no random name could be made"))?;
        match client.rename_table_as(caller, schema, name, &private) {
            Ok(()) => {}
            Err(UcWriteError::NotFound) => return Ok(false),
            Err(UcWriteError::AlreadyExists) => {
                return Err(self.drop_failure(schema, name, "the server refused the rename"));
            }
            Err(UcWriteError::Failed(e)) => return Err(e),
            // The rename may have been applied all the same (a lost answer), or may still be: nothing under the
            // private name now does not mean there will be nothing later.
            Err(UcWriteError::Unclear(e)) => {
                return Err(match self.put_back(caller, schema, name, &private) {
                    PutBack::Done => e,
                    PutBack::NotThere => {
                        tracing::warn!(
                            target: "krishiv::catalog",
                            catalog = %self.inner.name,
                            table = %self.relation(schema, name),
                            private_name = %private,
                            "the rename that starts a Unity Catalog drop got no clear answer; the table may still be registered under the private name later"
                        );
                        self.drop_failure(
                            schema,
                            name,
                            &format!(
                                "the rename that starts the drop got no clear answer; nothing was deleted, but the table may later be registered as {}",
                                self.relation(schema, &private)
                            ),
                        )
                    }
                    PutBack::Taken | PutBack::Unknown => self.stranded(schema, name, &private),
                });
            }
        }
        let mut delete_sent = false;
        let cause = match client.get_table_as(caller, schema, &private) {
            // Someone else deleted it: it is gone, which is what was asked.
            Ok(None) => return Ok(true),
            Ok(Some(moved)) if moved.table_id != checked.table_id => self.drop_failure(
                schema,
                name,
                "the table was replaced by another one while it was being dropped; nothing was deleted",
            ),
            Ok(Some(moved)) => match self.check_droppable(schema, name, &moved) {
                Ok(()) => {
                    delete_sent = true;
                    match client.delete_table_as(caller, schema, &private) {
                        Ok(()) | Err(UcWriteError::NotFound) => return Ok(true),
                        Err(UcWriteError::AlreadyExists) => {
                            self.unsupported_operation("DROP TABLE")
                        }
                        Err(UcWriteError::Failed(e) | UcWriteError::Unclear(e)) => e,
                    }
                }
                Err(e) => e,
            },
            Err(e) => e,
        };
        match self.put_back(caller, schema, name, &private) {
            // The delete was applied and its answer was lost.
            PutBack::NotThere if delete_sent => Ok(true),
            PutBack::Done | PutBack::NotThere => Err(cause),
            PutBack::Taken | PutBack::Unknown => Err(self.stranded(schema, name, &private)),
        }
    }

    /// Renames the entry a drop moved back to its own name.
    fn put_back(&self, caller: &RestCaller, schema: &str, name: &str, private: &str) -> PutBack {
        let (outcome, detail) = match self
            .inner
            .client
            .rename_table_as(caller, schema, private, name)
        {
            Ok(()) => return PutBack::Done,
            Err(UcWriteError::NotFound) => return PutBack::NotThere,
            Err(UcWriteError::AlreadyExists) => {
                (PutBack::Taken, "the old name is taken".to_owned())
            }
            Err(UcWriteError::Failed(e) | UcWriteError::Unclear(e)) => {
                (PutBack::Unknown, e.to_string())
            }
        };
        tracing::warn!(
            target: "krishiv::catalog",
            catalog = %self.inner.name,
            table = %self.relation(schema, name),
            private_name = %private,
            detail = %shortened(&detail),
            "a dropped Unity Catalog table could not be renamed back; it may still be registered under the private name"
        );
        outcome
    }

    fn stranded(&self, schema: &str, name: &str, private: &str) -> KrishivError {
        self.drop_failure(
            schema,
            name,
            &format!(
                "the drop did not finish and the table could not be renamed back; it may still be registered as {}, and its files are untouched",
                self.relation(schema, private)
            ),
        )
    }

    fn drop_failure(&self, schema: &str, name: &str, reason: &str) -> KrishivError {
        KrishivCatalogFailure {
            catalog: quoted(&self.inner.name),
            relation_name: self.relation(schema, name),
            reason: reason.to_owned(),
        }
        .into()
    }
}

/// What became of renaming a moved entry back.
enum PutBack {
    /// It has its own name again.
    Done,
    /// Nothing has the private name.
    NotThere,
    /// Another table has the old name.
    Taken,
    /// The rename failed, or its answer was lost.
    Unknown,
}

/// A name no other table has: `__krishiv_drop_` and 128 random bits in hex. `None` when the system gives no random
/// bytes.
fn private_name() -> Option<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).ok()?;
    Some(format!(
        "__krishiv_drop_{:032x}",
        u128::from_be_bytes(bytes)
    ))
}

impl Catalog for UnityCatalog {
    fn name(&self) -> &str {
        &self.inner.name
    }

    /// Only a change made through Krishiv bumps it, and this catalog has no write half: it stays 0.
    fn epoch(&self) -> u64 {
        0
    }

    fn single_part_namespace(&self) -> bool {
        true
    }

    /// A UC table has no version Krishiv can name: a pinned read finds nothing, and `AS OF` is refused.
    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        let catalog = self.clone();
        let (schema, table) = match id.namespace.as_slice() {
            [schema] if read.pin().is_none() && !form.temporary_only => {
                if form.case_sensitive {
                    (schema.clone(), id.name.clone())
                } else {
                    (
                        krishiv_types::fold_name(schema),
                        krishiv_types::fold_name(&id.name),
                    )
                }
            }
            _ => return Box::pin(async { Ok(None) }),
        };
        let relation = self.relation(&schema, &table);
        Box::pin(async move {
            let name = catalog.inner.name.clone();
            match tokio::task::spawn_blocking(move || {
                catalog.load(&schema, &table).map(|t| t.map(|t| t.meta))
            })
            .await
            {
                Ok(loaded) => {
                    let loaded = loaded?;
                    // Only a table that exists is refused, so a missing one stays not found.
                    if loaded.is_some() {
                        pin_without_time_travel(id, &read)?;
                    }
                    Ok(loaded)
                }
                // The blocking task panicked or was cancelled: the panic text stays out of the user's error.
                Err(e) => {
                    tracing::warn!(
                        target: "krishiv::catalog",
                        catalog = name.as_str(),
                        table = relation.as_str(),
                        detail = shortened(&e.to_string()).as_str(),
                        "a Unity catalog call did not finish"
                    );
                    Err(KrishivCatalogFailure {
                        catalog: quoted(&name),
                        relation_name: relation,
                        reason: "the call did not finish; the server log has the detail (target `krishiv::catalog`)".to_owned(),
                    }
                    .into())
                }
            }
        })
    }
}

/// Only `MANAGED` and `EXTERNAL` tables are read. A `VIEW`, `METRIC_VIEW`, `MATERIALIZED_VIEW` or `STREAMING_TABLE`
/// has no storage location Krishiv can read as a table, and is not a catalog fault: it is refused before the location
/// check. A table that declares no type is left to the format and location rules.
fn check_table_type(relation: &str, table_type: Option<&str>) -> Result<(), KrishivError> {
    let Some(kind) = table_type else {
        return Ok(());
    };
    let kind = kind.to_ascii_uppercase();
    if matches!(kind.as_str(), "MANAGED" | "EXTERNAL") {
        return Ok(());
    }
    let shown = if kind.len() <= 32 && kind.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        kind.as_str()
    } else {
        "an unrecognised"
    };
    Err(UnsupportedFeatureTableOperation {
        table_name: relation.to_owned(),
        operation: format!("reading a Unity Catalog table of type {shown} (only MANAGED and EXTERNAL tables are read)"),
    }
    .into())
}

/// The format of a table, or `UNSUPPORTED_FEATURE.TABLE_OPERATION`. The server's format text reaches the error only
/// when it is a short identifier.
fn format_of(relation: &str, declared: Option<&str>) -> Result<UnityFormat, KrishivError> {
    let refused = |operation: String| {
        KrishivError::from(UnsupportedFeatureTableOperation {
            table_name: relation.to_owned(),
            operation,
        })
    };
    let Some(declared) = declared else {
        return Err(refused(
            "reading a Unity Catalog table that declares no data source format".to_owned(),
        ));
    };
    match declared.to_ascii_uppercase().as_str() {
        "DELTA" => Ok(UnityFormat::Delta),
        "PARQUET" => Ok(UnityFormat::Parquet),
        "CSV" => Ok(UnityFormat::Csv),
        "ICEBERG" => Err(refused(
            "reading a Unity Catalog Iceberg table through the Unity Catalog client (a declared `unity` catalog reads it \
             through Unity Catalog's Iceberg REST endpoint)"
                .to_owned(),
        )),
        other => {
            let shown = if other.len() <= 32
                && other.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                other
            } else {
                "an unrecognised"
            };
            Err(refused(format!(
                "reading a Unity Catalog table in the {shown} format"
            )))
        }
    }
}

/// The fields nested under a type, so a table cannot hide its width in a struct.
fn nested_fields(t: &DataType) -> usize {
    match t {
        DataType::Struct(s) => s
            .fields()
            .iter()
            .map(|f| 1 + nested_fields(f.data_type()))
            .sum(),
        DataType::Array(a) => nested_fields(a.element_type()),
        DataType::Map(m) => nested_fields(m.key_type()) + nested_fields(m.value_type()),
        _ => 0,
    }
}

/// A declared `char(n)`/`varchar(n)` string, bounded in length and nesting.
fn bounded_declared(declared: &str) -> Option<String> {
    if declared.len() > MAX_DECLARED_LEN {
        return None;
    }
    let (mut depth, mut deepest) = (0_usize, 0_usize);
    for c in declared.chars() {
        match c {
            '<' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            '>' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    (deepest <= DataType::MAX_NESTING_DEPTH).then(|| declared.to_ascii_lowercase())
}

fn column(c: &UcColumn, catalog: &str, relation: &str) -> Result<TableColumn, KrishivError> {
    let declared = c.type_text.trim().to_ascii_lowercase();
    let fault = |detail: &str| {
        tracing::warn!(
            target: "krishiv::catalog",
            catalog,
            table = relation,
            detail,
            "a Unity catalog returned a column type Krishiv cannot use"
        );
        KrishivError::from(KrishivCatalogFailure {
            catalog: quoted(catalog),
            relation_name: relation.to_owned(),
            reason: "a column type Krishiv cannot use".to_owned(),
        })
    };
    if declared.starts_with("varchar(") || declared.starts_with("char(") {
        let mut col = TableColumn::new(&c.name, DataType::String, c.nullable);
        col.char_varchar =
            Some(bounded_declared(&declared).ok_or_else(|| {
                fault("a CHAR/VARCHAR type string is too long or too deeply nested")
            })?);
        return Ok(col);
    }
    if declared.len() > MAX_DECLARED_LEN || bounded_declared(&declared).is_none() {
        return Err(fault(
            "a column type string is too long or too deeply nested",
        ));
    }
    let data_type = parse_data_type(&c.type_text).map_err(|_| {
        // The server's type text goes to the log, cut short; the user's error names the table only.
        tracing::warn!(
            target: "krishiv::catalog",
            catalog,
            table = relation,
            detail = shortened(&c.type_text).as_str(),
            "a Unity catalog returned a column type Krishiv does not support"
        );
        KrishivError::from(KrishivUnsupportedFeature {
            feature: format!(
                "a Unity Catalog column type of {relation} that Krishiv does not support"
            ),
        })
    })?;
    Ok(TableColumn::new(&c.name, data_type, c.nullable))
}

fn convert(
    catalog: &str,
    relation: &str,
    schema: &str,
    table: &str,
    raw: UcTable,
    policy: &dyn LocationPolicy,
    max_columns: usize,
) -> Result<UnityTable, KrishivError> {
    check_table_type(relation, raw.table_type.as_deref())?;
    let format = format_of(relation, raw.data_source_format.as_deref())?;
    let location = raw.storage_location.clone().unwrap_or_default();
    check_location(catalog, relation, &location, policy)?;

    let mut ordered: Vec<&UcColumn> = raw.columns.iter().collect();
    ordered.sort_by_key(|c| c.position.unwrap_or(i64::MAX));
    let mut columns = Vec::with_capacity(ordered.len());
    let mut comments = BTreeMap::new();
    for c in &ordered {
        columns.push(column(c, catalog, relation)?);
        if let Some(comment) = c.comment.as_ref().filter(|c| !c.is_empty()) {
            comments.insert(c.name.clone(), comment.clone());
        }
    }
    let width: usize = columns
        .iter()
        .map(|c| 1 + nested_fields(&c.data_type))
        .sum();
    if width > max_columns {
        return Err(KrishivCatalogLimitExceeded {
            source: format!("The schema of {relation}"),
            limit: format!("{max_columns} columns"),
            value: format!("{width} columns"),
            config: "`krishiv.catalog.maxColumns`".to_owned(),
        }
        .into());
    }
    let mut partitions: Vec<(i64, &str)> = raw
        .columns
        .iter()
        .filter_map(|c| c.partition_index.map(|i| (i, c.name.as_str())))
        .collect();
    partitions.sort_by_key(|(i, _)| *i);
    let partition_columns = partitions.into_iter().map(|(_, n)| n.to_owned()).collect();
    Ok(UnityTable {
        meta: TableMeta {
            ident: TableIdent {
                catalog: catalog.to_owned(),
                namespace: vec![schema.to_owned()],
                name: table.to_owned(),
            },
            columns,
            pin: None,
            canonical: Canonical::Current,
            kind: TableKind::Table,
            file_metadata: FileMetadata::None,
            column_comments: comments,
            identity: None,
        },
        format,
        location,
        partition_columns,
        table_type: raw.table_type,
        properties: raw.properties,
        table_id: raw.table_id,
    })
}
