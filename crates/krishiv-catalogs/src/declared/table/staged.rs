// SPDX-License-Identifier: Apache-2.0
//! `CREATE TABLE ... AS SELECT` and `REPLACE TABLE ... AS SELECT` on a declared REST catalog: the
//! rows are written under metadata the catalog does not hold yet (its `stage-create` answer, or
//! the replacement of the loaded table), and one commit creates or replaces the table with them,
//! as Java's `RESTSessionCatalog` create and replace transactions do.

use std::sync::{Arc, Mutex};

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::plan::VersionSpec;
use krishiv_plan::analyzer::{FileMetadata, TableColumn, TableIdent, TableKind, TableMeta};
use krishiv_plan::{Canonical, Pin, TableVersion};
use krishiv_session::catalog_registry::{CatalogCaller, LoadedDeclared};
use serde_json::{Value, json};

use super::{RestCatalog, RestCommitter, RestTable, VendedOp, VendedRead};
use crate::declared::rest_caller;
use crate::iceberg_rest::LoadedTable;
use crate::iceberg_rest::types::CatalogConfig;

/// What the one commit of a staged table does before the write's own changes.
pub(super) enum StagedCommit {
    /// It creates the table with this staged metadata.
    Create(Value),
    /// It replaces the table with these changes, if these requirements still hold.
    Replace {
        updates: Vec<Value>,
        requirements: Vec<Value>,
    },
}

impl StagedCommit {
    /// The body of the commit: the write's `body`, with the changes that make the staged
    /// metadata before its own, and the requirements of the create or the replace alone.
    /// `None` when a document does not have the expected shape.
    pub(super) fn body(&self, body: &[u8]) -> Option<Vec<u8>> {
        let (mut updates, requirements) = match self {
            Self::Create(metadata) => (
                create_updates(metadata)?,
                vec![json!({"type": "assert-create"})],
            ),
            Self::Replace {
                updates,
                requirements,
            } => (updates.clone(), requirements.clone()),
        };
        let mut commit: Value = serde_json::from_slice(body).ok()?;
        updates.extend(commit.get("updates")?.as_array()?.iter().cloned());
        let object = commit.as_object_mut()?;
        object.insert("requirements".to_owned(), Value::Array(requirements));
        object.insert("updates".to_owned(), Value::Array(updates));
        serde_json::to_vec(&commit).ok()
    }

    /// The version the staged table is loaded as. A replace may read the table it replaces, and
    /// an empty table loads without a version, so the staged one has a version no table has.
    fn version(&self) -> Option<TableVersion> {
        match self {
            Self::Create(_) => None,
            Self::Replace { .. } => Some(TableVersion(i64::MIN)),
        }
    }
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

/// `found`, a staged table's answer, with a metadata location: it has no metadata file, and only the
/// directory of this one is used.
pub(super) fn located(mut found: LoadedTable) -> LoadedTable {
    found.metadata_location.get_or_insert_with(|| {
        format!(
            "{}/metadata/staged.metadata.json",
            found.location.trim_end_matches('/')
        )
    });
    found
}

impl RestCatalog {
    /// The table staged as `found`, loaded for writing its first rows: its committer makes the
    /// one commit that `commit` describes. Nothing of it is cached, as the catalog does not hold it yet.
    /// `server` as in [`Self::keep`].
    ///
    /// # Errors
    /// An answer Krishiv cannot read, as a loaded table's.
    pub(super) fn staged_table(
        &self,
        caller: &CatalogCaller,
        namespace: &[String],
        name: &str,
        found: LoadedTable,
        server: Option<&CatalogConfig>,
        commit: StagedCommit,
    ) -> Result<LoadedDeclared, KrishivError> {
        let found = located(found);
        let loaded =
            Arc::new(self.keep(namespace, name, found, server, self.vended.drops(), false)?);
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
            pin: commit.version().map(Pin::from),
            canonical: Canonical::Current,
            kind: TableKind::Table,
            file_metadata: FileMetadata::None,
            column_comments,
            identity: None,
        };
        let relation = self.relation(namespace, name);
        // A replaced table is in the catalog, which vends for it; a table to create is not.
        let create = matches!(commit, StagedCommit::Create(_));
        let access = |op| {
            self.vended_access(caller, namespace, name, &loaded, op)
                .map(|v| VendedRead {
                    staged: create,
                    ..v
                })
        };
        let committer = RestCommitter {
            client: Arc::clone(&self.client),
            caller: rest_caller(caller),
            namespace: namespace.to_vec(),
            table: name.to_owned(),
            relation: relation.clone(),
            cache: Arc::clone(&self.cache),
            epoch: Arc::clone(&self.epoch),
            staged: Some(Arc::new(commit)),
        };
        let table = RestTable {
            relation,
            planner: None,
            vended: access(VendedOp::Read),
            vended_write: access(VendedOp::ReadWrite),
            namespace: namespace.to_vec(),
            name: name.to_owned(),
            loaded,
            spec: VersionSpec::Current,
            branch: None,
            committer: Some(Arc::new(committer)),
            // A staged table is written, and a signing table is refused for a write.
            signer: None,
            registrations: Mutex::new(Vec::new()),
        };
        Ok(LoadedDeclared::new(meta, Some(Arc::new(table))))
    }
}
