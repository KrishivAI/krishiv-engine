// SPDX-License-Identifier: Apache-2.0
//! The AWS Glue side of an Iceberg commit (design `0.4-hms-glue.md` §5, IF-2 PR 4): [`GluePointerStore`], the
//! connector's [`PointerStore`] over [`GlueCatalog`]'s client, written from Iceberg 1.12.0's
//! `GlueTableOperations.doCommit` / `persistGlueTable` and `IcebergToGlueConverter.setTableInputInformation`
//! (tag `apache-iceberg-1.12.0`).
//!
//! **The swap**: `GetTable`; its `metadata_location` must be the base (else a conflict); `UpdateTable` with the
//! table's `VersionId` (Glue's optimistic lock: Java sets it when no lock manager is configured, and Krishiv has
//! none) and `SkipArchive` (`glue.skip-archive`, default true).
//!
//! **The answer**: the update's success is `Swapped`. `ConcurrentModificationException` (the version moved) is
//! `Conflict`. Any other 4xx is `Failed`: Glue refused the request, so nothing changed. A request never sent (the
//! egress policy, a client that could not be built) is `Failed`. A 5xx, a timeout or a transport failure after
//! sending is `Unknown`, as Java's `checkCommitStatus` path after its SDK retried: the loop's probe decides. A failed
//! `GetTable` is `Failed` (nothing was sent that could move the pointer).
//!
//! **A new table** ([`TableCreator`]): `CreateTable` with the same input and no earlier pointer. An answer that says
//! nothing, or that a table of this name exists, is settled by reading the entry: with this table's
//! `metadata_location` it is created (a request the client sent twice), also when that is the entry's previous one (a
//! writer committed meanwhile); with another one it exists already, and an entry that cannot be read is `Unknown`.
//!
//! **A rename**, as Java's `renameTable`: Glue has no such call, so the entry is created under the new name, the old
//! one is read again (a commit made meanwhile takes the new entry back and fails the rename), and then deleted. A
//! delete whose answer says nothing keeps the new entry, so the table is never left without a name.
//!
//! **The table it sends** (`TableInput`, which replaces the table): `Name`, `TableType` `EXTERNAL_TABLE`,
//! `Description` (the Iceberg property `comment`, else the existing one), `Parameters` (the existing ones with
//! `table_type=ICEBERG`, `metadata_location` and `previous_metadata_location`; Glue does not copy Iceberg
//! properties), and a `StorageDescriptor` with the table location, `AdditionalLocations` (the `write.data.path`,
//! `write.metadata.path`, `write.object-storage.path` and `write.folder-storage.path` properties; Java collects
//! them in a hash set, so they are sent sorted here) and the columns: the current schema's, then those of the older
//! schemas by schema id (Java keeps metadata order, which is id order for schemas Iceberg added), each name once,
//! with `iceberg.field.id`, `iceberg.field.optional`, `iceberg.field.current` and the field's doc as the comment,
//! else the existing column's comment.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature, TableOrViewAlreadyExists};
use krishiv_connectors_iceberg::pointer_store::spec::{
    NestedField, PrimitiveType, TableMetadata, Type,
};
use krishiv_connectors_iceberg::{Pointer, PointerStore, Proposed, SwapOutcome, TableCreator};
use serde_json::{Map, Value, json};

use super::{CreatedEntry, created_entry};
use crate::glue::GlueCatalog;
use crate::glue::write::{Created, Dropped, GlueTableValue};
use crate::location::{LocationPolicy, check_location};

const METADATA_LOCATION: &str = "metadata_location";
const PREVIOUS_METADATA_LOCATION: &str = "previous_metadata_location";
const TABLE_TYPE: &str = "table_type";
const ICEBERG: &str = "ICEBERG";
const EXTERNAL_TABLE: &str = "EXTERNAL_TABLE";
/// `IcebergToGlueConverter.GLUE_DESCRIPTION_KEY`.
const DESCRIPTION_KEY: &str = "comment";
/// `IcebergToGlueConverter.ADDITIONAL_LOCATION_PROPERTIES`.
const ADDITIONAL_LOCATION_PROPERTIES: [&str; 4] = [
    "write.data.path",
    "write.metadata.path",
    "write.object-storage.path",
    "write.folder-storage.path",
];
/// The error type of an update whose `VersionId` is no longer the table's.
const CONCURRENT_MODIFICATION: &str = "ConcurrentModificationException";

/// How a Glue catalog writes (`option.write = true`).
#[derive(Debug, Clone)]
pub(crate) struct GlueWriteSettings {
    /// `UpdateTable`'s `SkipArchive` (`option.glue.skip-archive`, Java's `glue.skip-archive`, default true).
    pub(crate) skip_archive: bool,
}

impl Default for GlueWriteSettings {
    fn default() -> Self {
        Self { skip_archive: true }
    }
}

/// `IcebergToGlueConverter.toTypeString`: informational only, so every Iceberg type has one.
pub(crate) fn glue_type(t: &Type) -> String {
    match t {
        Type::Primitive(p) => match p {
            PrimitiveType::Boolean => "boolean".to_owned(),
            PrimitiveType::Int => "int".to_owned(),
            PrimitiveType::Long => "bigint".to_owned(),
            PrimitiveType::Float => "float".to_owned(),
            PrimitiveType::Double => "double".to_owned(),
            PrimitiveType::Date => "date".to_owned(),
            PrimitiveType::Time | PrimitiveType::String | PrimitiveType::Uuid => {
                "string".to_owned()
            }
            PrimitiveType::Timestamp | PrimitiveType::Timestamptz => "timestamp".to_owned(),
            // Java's default arm: the type id's name in lower case (`TIMESTAMP_NANO`).
            PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs => {
                "timestamp_nano".to_owned()
            }
            PrimitiveType::Fixed(_) | PrimitiveType::Binary => "binary".to_owned(),
            PrimitiveType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        },
        Type::Struct(s) => {
            let fields: Vec<String> = s
                .fields()
                .iter()
                .map(|f| format!("{}:{}", f.name, glue_type(&f.field_type)))
                .collect();
            format!("struct<{}>", fields.join(","))
        }
        Type::List(l) => format!("array<{}>", glue_type(&l.element_field.field_type)),
        Type::Map(m) => format!(
            "map<{},{}>",
            glue_type(&m.key_field.field_type),
            glue_type(&m.value_field.field_type)
        ),
        Type::Variant(_) => "variant".to_owned(),
    }
}

/// `addColumnWithDedupe`: one `Column`.
fn column(f: &NestedField, current: bool, comments: &BTreeMap<String, String>) -> Value {
    let mut c = json!({
        "Name": f.name,
        "Type": glue_type(&f.field_type),
        "Parameters": {
            "iceberg.field.id": f.id.to_string(),
            "iceberg.field.optional": (!f.required).to_string(),
            "iceberg.field.current": current.to_string(),
        },
    });
    if let Some(doc) = f.doc.as_deref().filter(|d| !d.is_empty()) {
        c["Comment"] = json!(doc);
    } else if let Some(comment) = comments.get(&f.name) {
        c["Comment"] = json!(comment);
    }
    c
}

/// `toColumns`: the current schema's columns, then the older schemas' by schema id, each name once.
fn columns(metadata: &TableMetadata, existing: &[Value]) -> Vec<Value> {
    // First seen wins on a repeated name: the existing table lists the current schema first.
    let mut comments = BTreeMap::new();
    for c in existing {
        if let (Some(name), Some(comment)) = (
            c.get("Name").and_then(Value::as_str),
            c.get("Comment").and_then(Value::as_str),
        ) {
            comments
                .entry(name.to_owned())
                .or_insert_with(|| comment.to_owned());
        }
    }
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    let current_id = metadata.current_schema_id();
    let mut older: Vec<_> = metadata
        .schemas_iter()
        .filter(|s| s.schema_id() != current_id)
        .collect();
    older.sort_by_key(|s| s.schema_id());
    let schemas = std::iter::once((metadata.current_schema(), true))
        .chain(older.into_iter().map(|s| (s, false)));
    for (schema, current) in schemas {
        for f in schema.as_struct().fields() {
            if seen.insert(f.name.clone()) {
                out.push(column(f, current, &comments));
            }
        }
    }
    out
}

/// The `TableInput` of `persistGlueTable` for the table `name`, read as `existing`, moved from `base` to
/// `proposed.location`.
pub(crate) fn table_input(
    name: &str,
    existing: &GlueTableValue,
    proposed: &Proposed<'_>,
    base: &str,
) -> Value {
    input_of(name, existing, proposed.location, proposed.metadata, base)
}

/// [`table_input`] of `metadata` stored at `location`; an empty `base` is a table that had no pointer before.
fn input_of(
    name: &str,
    existing: &GlueTableValue,
    location: &str,
    metadata: &TableMetadata,
    base: &str,
) -> Value {
    let properties = metadata.properties();
    let mut parameters: Map<String, Value> = existing.parameters();
    parameters.insert(TABLE_TYPE.to_owned(), json!(ICEBERG));
    parameters.insert("uuid".to_owned(), json!(metadata.uuid().to_string()));
    parameters.insert(METADATA_LOCATION.to_owned(), json!(location));
    if !base.is_empty() {
        parameters.insert(PREVIOUS_METADATA_LOCATION.to_owned(), json!(base));
    }
    let additional: BTreeSet<&String> = ADDITIONAL_LOCATION_PROPERTIES
        .iter()
        .filter_map(|k| properties.get(*k))
        .collect();
    let mut input = json!({
        "Name": name,
        "TableType": EXTERNAL_TABLE,
        "Parameters": parameters,
        "StorageDescriptor": {
            "AdditionalLocations": additional,
            "Location": metadata.location(),
            "Columns": columns(metadata, existing.columns()),
        },
    });
    if let Some(d) = properties
        .get(DESCRIPTION_KEY)
        .map(String::as_str)
        .or_else(|| existing.description())
    {
        input["Description"] = json!(d);
    }
    input
}

/// One table's metadata pointer in an AWS Glue catalog.
#[derive(Clone)]
pub(crate) struct GluePointerStore {
    catalog: GlueCatalog,
    database: String,
    table: String,
    relation: String,
    settings: Arc<GlueWriteSettings>,
    /// The catalog's location rules: the metastore's answers are checked as the read path checks them.
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    /// Called once a swap may have landed: the declared catalog drops its cached answer for the table.
    on_swapped: Arc<dyn Fn() + Send + Sync>,
}

impl std::fmt::Debug for GluePointerStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GluePointerStore")
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

/// Why a swap stopped.
enum Stop {
    Conflict,
    Failed(String),
    Unknown(String),
}

impl GluePointerStore {
    pub(crate) fn new(
        catalog: GlueCatalog,
        database: String,
        table: String,
        relation: String,
        settings: Arc<GlueWriteSettings>,
        policy: Arc<dyn LocationPolicy + Send + Sync>,
        on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self {
            catalog,
            database,
            table,
            relation,
            settings,
            policy,
            on_swapped,
        }
    }

    /// The store under another location policy (tests).
    #[cfg(test)]
    pub(crate) fn with_policy(mut self, policy: Arc<dyn LocationPolicy + Send + Sync>) -> Self {
        self.policy = policy;
        self
    }

    /// The swap on the blocking pool.
    fn swap_blocking(&self, base: &str, proposed: &Proposed<'_>) -> Result<(), Stop> {
        let client = self.catalog.client();
        let current = match client.get_table_value(&self.database, &self.table) {
            Ok(Some(t)) => t,
            Ok(None) => return Err(Stop::Failed("the table no longer exists".to_owned())),
            Err(e) => return Err(Stop::Failed(format!("reading the table failed ({e:?})"))),
        };
        if current.parameter(METADATA_LOCATION) != Some(base) {
            return Err(Stop::Conflict);
        }
        // Without a `VersionId` the update has no optimistic lock and a concurrent commit could be
        // overwritten silently (Java can fall back on a lock manager; Krishiv has none): refuse before sending.
        let Some(version_id) = current.version_id() else {
            return Err(Stop::Failed(
                "Glue returned the table without a VersionId, so the swap cannot be made safely"
                    .to_owned(),
            ));
        };
        let input = table_input(&self.table, &current, proposed, base);
        match client.update_table(
            &self.database,
            &input,
            Some(version_id),
            self.settings.skip_archive,
        ) {
            Ok(()) => Ok(()),
            Err(e) if e.code() == Some(CONCURRENT_MODIFICATION) => Err(Stop::Conflict),
            Err(e) if !e.was_sent() => {
                Err(Stop::Failed(format!("the update was not sent ({e:?})")))
            }
            Err(e) if e.is_refusal() => {
                Err(Stop::Failed(format!("Glue refused the update ({e:?})")))
            }
            Err(e) => {
                // The server's message stays in the log: this reason reaches a public error.
                tracing::warn!(table = %self.relation, error = ?e, "Glue's answer to an update says nothing");
                Err(Stop::Unknown(
                    "Glue's answer to the update says nothing".to_owned(),
                ))
            }
        }
    }
}

#[async_trait]
impl PointerStore for GluePointerStore {
    fn name(&self) -> String {
        self.relation.clone()
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        check_location(
            krishiv_plan::analyzer::Catalog::name(&self.catalog),
            &self.relation,
            location,
            self.policy.as_ref(),
        )
    }

    async fn current(&self) -> Result<Pointer, KrishivError> {
        let this = self.clone();
        let read = tokio::task::spawn_blocking(move || {
            this.catalog
                .client()
                .get_table_value(&this.database, &this.table)
        })
        .await
        .map_err(|e| {
            self.catalog
                .failure_of(&self.relation, &format!("the read did not finish ({e})"))
        })?;
        let table = match read {
            Ok(Some(t)) => t,
            Ok(None) => {
                return Err(self
                    .catalog
                    .failure_of(&self.relation, "the table no longer exists"));
            }
            Err(e) => return Err(self.catalog.error_of(&self.relation, e)),
        };
        if !table
            .parameter(TABLE_TYPE)
            .is_some_and(|t| t.eq_ignore_ascii_case(ICEBERG))
        {
            return Err(KrishivUnsupportedFeature {
                feature: format!("writing {} (not an Iceberg table)", self.relation),
            }
            .into());
        }
        let location = table
            .parameter(METADATA_LOCATION)
            .filter(|l| !l.is_empty())
            .ok_or_else(|| {
                self.catalog
                    .failure_of(&self.relation, "the Iceberg table has no metadata_location")
            })?;
        PointerStore::check_location(self, location)?;
        Ok(Pointer::new(location.to_owned(), None))
    }

    async fn swap(&self, base: &Pointer, new: Proposed<'_>) -> SwapOutcome {
        let (location, metadata, base_metadata) = (
            new.location.to_owned(),
            new.metadata.clone(),
            new.base.clone(),
        );
        let (this, base_location) = (self.clone(), base.location.clone());
        // A statement that is cancelled is not ended while this call runs.
        let kept = krishiv_exec::kept();
        let joined = tokio::task::spawn_blocking(move || {
            let _kept = kept;
            let proposed = Proposed::new(&location, &metadata, &base_metadata);
            let done = this.swap_blocking(&base_location, &proposed);
            // Invalidate here, not after the await: a dropped swap future must still
            // drop the cache when the alter went out.
            if matches!(done, Ok(()) | Err(Stop::Unknown(_))) {
                (this.on_swapped)();
            }
            done
        })
        .await;
        match joined {
            Ok(Ok(())) => SwapOutcome::Swapped,
            Ok(Err(Stop::Conflict)) => SwapOutcome::Conflict,
            Ok(Err(Stop::Failed(why))) => {
                SwapOutcome::Failed(self.catalog.failure_of(&self.relation, &why))
            }
            Ok(Err(Stop::Unknown(why))) => SwapOutcome::Unknown(why),
            // The task may have sent the update before it stopped.
            Err(e) => {
                (self.on_swapped)();
                SwapOutcome::Unknown(format!("the swap did not finish ({e})"))
            }
        }
    }
}

impl GluePointerStore {
    fn create_blocking(&self, location: &str, metadata: &TableMetadata) -> Result<(), Stop> {
        let client = self.catalog.client();
        let empty = GlueTableValue { table: Map::new() };
        let input = input_of(&self.table, &empty, location, metadata, "");
        let unclear = match client.create_table(&self.database, &input) {
            Ok(Created::Created) => return Ok(()),
            Ok(Created::AlreadyExists) => false,
            Err(e) if !e.was_sent() => {
                return Err(Stop::Failed(format!("the request was not sent ({e:?})")));
            }
            Err(e) if e.is_refusal() => {
                return Err(Stop::Failed(format!("Glue refused the table ({e:?})")));
            }
            Err(e) => {
                tracing::warn!(table = %self.relation, error = ?e, "Glue's answer to a new table says nothing");
                true
            }
        };
        match client.get_table_value(&self.database, &self.table) {
            Ok(Some(t)) => match created_entry(
                |key| t.parameter(key),
                location,
                &metadata.uuid().to_string(),
            ) {
                CreatedEntry::Ours => Ok(()),
                // The request was refused for the name, so this table was not created.
                CreatedEntry::Theirs if !unclear => Err(Stop::Conflict),
                // A request that is still on its way may yet create the table, so the file must stay.
                CreatedEntry::Theirs => Err(Stop::Unknown(
                    "Glue's answer to the new table says nothing".to_owned(),
                )),
                CreatedEntry::Unprovable => Err(Stop::Unknown(
                    "the table of this name has been committed to since, and does not say which create made it".to_owned(),
                )),
            },

            // The entry that was in the way is gone again: this request created nothing.
            Ok(None) if !unclear => Err(Stop::Failed(
                "a table of this name existed and was dropped meanwhile".to_owned(),
            )),
            // The entry in the way may be this table's (the request was sent twice), so its file must stay.
            Err(_) if !unclear => Err(Stop::Unknown(
                "Glue says that a table of this name exists, and the table could not be read"
                    .to_owned(),
            )),
            // A request that is still on its way may yet create the table. Another entry may be this table after two or
            // more commits, which no longer names its first file, so the file must stay.
            Ok(None) | Err(_) => Err(Stop::Unknown(
                "Glue's answer to the new table says nothing".to_owned(),
            )),
        }
    }
}

impl GluePointerStore {
    /// Renames the table's entry; the files stay where they are.
    ///
    /// Glue has no rename, so the entry is copied to the new name and the old one deleted, as Iceberg's `GlueCatalog`
    /// does. The old entry is read again before it is deleted, and the copy is removed when a writer has committed
    /// meanwhile. A commit between that read and the delete is lost: Glue's delete takes no condition.
    ///
    /// # Errors
    /// The new name is taken, the table changed or is not an Iceberg table, or Glue's failure.
    pub(super) fn rename_blocking(
        &self,
        to_database: &str,
        to_table: &str,
        to_relation: &str,
    ) -> Result<(), KrishivError> {
        let client = self.catalog.client();
        let failed = |why: &str| self.catalog.failure_of(&self.relation, why);
        let read = || {
            client
                .get_table_value(&self.database, &self.table)
                .map_err(|e| self.catalog.error_of(&self.relation, e))
        };
        let source = read()?.ok_or_else(|| failed("the table no longer exists"))?;
        let base = source
            .parameter(METADATA_LOCATION)
            .filter(|_| {
                source
                    .parameter(TABLE_TYPE)
                    .is_some_and(|t| t.eq_ignore_ascii_case(ICEBERG))
            })
            .ok_or_else(|| failed("not an Iceberg table"))?
            .to_owned();
        let mut input = Map::new();
        input.insert("Name".to_owned(), json!(to_table));
        for key in [
            "Description",
            "Owner",
            "TableType",
            "Parameters",
            "StorageDescriptor",
        ] {
            if let Some(v) = source.table.get(key) {
                input.insert(key.to_owned(), v.clone());
            }
        }
        match client.create_table(to_database, &Value::Object(input)) {
            Ok(Created::Created) => {}
            Ok(Created::AlreadyExists) => {
                return Err(TableOrViewAlreadyExists {
                    relation_name: to_relation.to_owned(),
                }
                .into());
            }
            Err(e) if !e.was_sent() || e.is_refusal() => {
                return Err(self.catalog.error_of(&self.relation, e));
            }
            // The copy may exist: it is not this call's to delete, as another writer may have made it.
            Err(e) => {
                return Err(failed(&format!(
                    "Glue did not confirm the new entry {to_relation} ({e:?}); the table keeps its old name, look at \
                     the new one before you repeat the rename"
                )));
            }
        }
        // Takes the copy away again and says so when that fails, because both names then hold the table.
        let undo = |why: String| match client.delete_table(to_database, to_table) {
            Ok(Dropped::Dropped | Dropped::Missing) => failed(&why),
            Err(e) => failed(&format!(
                "{why}; the new entry {to_relation} could not be removed ({e:?})"
            )),
        };
        match read() {
            Ok(Some(now)) if now.parameter(METADATA_LOCATION) == Some(base.as_str()) => {}
            Ok(_) => {
                return Err(undo(
                    "another writer changed the table during the rename".to_owned(),
                ));
            }
            Err(e) => return Err(undo(format!("the table could not be read again ({e})"))),
        }
        match client.delete_table(&self.database, &self.table) {
            Ok(Dropped::Dropped | Dropped::Missing) => Ok(()),
            Err(e) if !e.was_sent() || e.is_refusal() => {
                Err(undo(format!("Glue did not delete the old entry ({e:?})")))
            }
            // The old entry may be gone, so the new one must stay: removing it could lose the table.
            Err(e) => match client.get_table_value(&self.database, &self.table) {
                Ok(None) => Ok(()),
                _ => Err(failed(&format!(
                    "Glue did not confirm the delete of the old entry ({e:?}); the table is at {to_relation}, and \
                     maybe still at its old name: drop the old entry before you write to either"
                ))),
            },
        }
    }
}

#[async_trait]
impl TableCreator for GluePointerStore {
    fn name(&self) -> String {
        self.relation.clone()
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        PointerStore::check_location(self, location)
    }

    async fn create(&self, location: &str, metadata: &TableMetadata) -> SwapOutcome {
        let (this, location, metadata) = (self.clone(), location.to_owned(), metadata.clone());
        let joined = tokio::task::spawn_blocking(move || {
            let done = this.create_blocking(&location, &metadata);
            // Here and not after the await, as for a swap.
            if !matches!(done, Err(Stop::Failed(_))) {
                (this.on_swapped)();
            }
            done
        })
        .await;
        match joined {
            Ok(Ok(())) => SwapOutcome::Swapped,
            Ok(Err(Stop::Conflict)) => SwapOutcome::Conflict,
            Ok(Err(Stop::Failed(why))) => {
                SwapOutcome::Failed(self.catalog.failure_of(&self.relation, &why))
            }
            Ok(Err(Stop::Unknown(why))) => SwapOutcome::Unknown(why),
            Err(e) => {
                (self.on_swapped)();
                SwapOutcome::Unknown(format!("creating the table did not finish ({e})"))
            }
        }
    }
}
