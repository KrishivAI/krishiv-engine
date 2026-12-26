// SPDX-License-Identifier: Apache-2.0
//! `CREATE TABLE ... AS SELECT` on a declared REST catalog: the table is staged
//! (`stage-create`), its rows are written under the staged metadata, and one commit creates it
//! with them, as Java's `RESTSessionCatalog` create transaction does.

use std::sync::{Arc, Mutex};

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::plan::VersionSpec;
use krishiv_plan::analyzer::{FileMetadata, TableColumn, TableIdent, TableKind, TableMeta};
use krishiv_session::catalog_registry::{CatalogCaller, LoadedDeclared};
use serde_json::{Value, json};

use super::{RestCatalog, RestCommitter, RestTable, VendedOp};
use crate::declared::rest_caller;
use crate::iceberg_rest::LoadedTable;
use crate::iceberg_rest::types::CatalogConfig;

/// The body of the commit that creates the table: the append's `body`, with the changes that
/// make the staged `metadata` before its own and the one requirement that the table is new.
/// `None` when either document does not have the expected shape.
pub(super) fn create_commit(body: &[u8], metadata: &Value) -> Option<Vec<u8>> {
    let mut commit: Value = serde_json::from_slice(body).ok()?;
    let mut updates = create_updates(metadata)?;
    updates.extend(commit.get("updates")?.as_array()?.iter().cloned());
    let object = commit.as_object_mut()?;
    object.insert(
        "requirements".to_owned(),
        json!([{"type": "assert-create"}]),
    );
    object.insert("updates".to_owned(), Value::Array(updates));
    serde_json::to_vec(&commit).ok()
}

/// The entry of `metadata[list]` whose `id_field` is `metadata[current]`.
fn current<'a>(
    metadata: &'a Value,
    list: &str,
    id_field: &str,
    current: &str,
) -> Option<&'a Value> {
    let wanted = metadata.get(current)?.as_i64()?;
    metadata
        .get(list)?
        .as_array()?
        .iter()
        .find(|entry| entry.get(id_field).and_then(Value::as_i64) == Some(wanted))
}

/// The metadata updates of Java's `createChanges`, in its order. `-1` is the entry just added.
fn create_updates(metadata: &Value) -> Option<Vec<Value>> {
    let schema = current(metadata, "schemas", "schema-id", "current-schema-id")?;
    let spec = current(metadata, "partition-specs", "spec-id", "default-spec-id")?;
    let order = current(metadata, "sort-orders", "order-id", "default-sort-order-id")?;
    let mut updates = vec![
        json!({"action": "assign-uuid", "uuid": metadata.get("table-uuid")?}),
        json!({
            "action": "upgrade-format-version",
            "format-version": metadata.get("format-version")?,
        }),
        json!({
            "action": "add-schema",
            "schema": schema,
            "last-column-id": metadata.get("last-column-id")?,
        }),
        json!({"action": "set-current-schema", "schema-id": -1}),
        json!({"action": "add-spec", "spec": spec}),
        json!({"action": "set-default-spec", "spec-id": -1}),
        json!({"action": "add-sort-order", "sort-order": order}),
        json!({"action": "set-default-sort-order", "sort-order-id": -1}),
        json!({"action": "set-location", "location": metadata.get("location")?}),
    ];
    if let Some(properties) = metadata.get("properties").and_then(Value::as_object)
        && !properties.is_empty()
    {
        updates.push(json!({"action": "set-properties", "updates": properties}));
    }
    Some(updates)
}

impl RestCatalog {
    /// The table the catalog staged as `found`, loaded for writing its first rows: its
    /// committer creates it. Nothing of it is cached, as the catalog does not hold it yet. `server`
    /// as in [`Self::keep`].
    ///
    /// # Errors
    /// An answer Krishiv cannot read, as a loaded table's.
    pub(super) fn staged_table(
        &self,
        caller: &CatalogCaller,
        namespace: &[String],
        name: &str,
        mut found: LoadedTable,
        server: Option<&CatalogConfig>,
    ) -> Result<LoadedDeclared, KrishivError> {
        let staged = Arc::new(found.metadata.clone());
        // A staged table has no metadata file; only its directory is used.
        found.metadata_location.get_or_insert_with(|| {
            format!(
                "{}/metadata/staged.metadata.json",
                found.location.trim_end_matches('/')
            )
        });
        let loaded = Arc::new(self.keep(namespace, name, found, server, self.vended.drops())?);
        let mut columns = Vec::new();
        let mut column_comments = std::collections::BTreeMap::new();
        for f in loaded
            .metadata
            .snapshot(&VersionSpec::Current)?
            .schema
            .fields()
        {
            columns.push(TableColumn::new(
                f.name(),
                f.data_type().clone(),
                f.nullable(),
            ));
            if let Some(c) = f.metadata().comment() {
                column_comments.insert(f.name().to_owned(), c.to_owned());
            }
        }
        let meta = TableMeta {
            ident: TableIdent {
                catalog: self.name.clone(),
                namespace: namespace.to_vec(),
                name: name.to_owned(),
            },
            columns,
            version: None,
            kind: TableKind::Table,
            file_metadata: FileMetadata::None,
            column_comments,
        };
        let relation = self.relation(namespace, name);
        let access = |op| self.vended_access(caller, namespace, name, &loaded, op);
        let committer = RestCommitter {
            client: Arc::clone(&self.client),
            caller: rest_caller(caller),
            namespace: namespace.to_vec(),
            table: name.to_owned(),
            relation: relation.clone(),
            cache: Arc::clone(&self.cache),
            epoch: Arc::clone(&self.epoch),
            staged: Some(staged),
        };
        let table = RestTable {
            relation,
            vended: access(VendedOp::Read),
            vended_write: access(VendedOp::ReadWrite),
            namespace: namespace.to_vec(),
            name: name.to_owned(),
            loaded,
            spec: VersionSpec::Current,
            committer: Some(Arc::new(committer)),
            registrations: Mutex::new(Vec::new()),
        };
        Ok(LoadedDeclared::new(meta, Some(Arc::new(table))))
    }
}
