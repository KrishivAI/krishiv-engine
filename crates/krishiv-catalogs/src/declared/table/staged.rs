// SPDX-License-Identifier: Apache-2.0
//! `CREATE TABLE ... AS SELECT` and `REPLACE TABLE ... AS SELECT` on a declared REST catalog: the
//! rows are written under metadata the catalog does not hold yet (its `stage-create` answer, or
//! the replacement of the loaded table), and one commit creates or replaces the table with them,
//! as Java's `RESTSessionCatalog` create and replace transactions do.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::plan::VersionSpec;
use krishiv_connectors_iceberg::{IcebergTable, SnapshotTable};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{FileMetadata, TableColumn, TableIdent, TableKind, TableMeta};
use krishiv_session::catalog_registry::{CatalogCaller, LoadedDeclared};
use serde_json::{Value, json};

use super::ddl::{already_exists, no_namespace};
use super::{
    Loaded, RestCatalog, RestCommitter, RestProcedureTables, RestTable, VendedOp, create,
    split_name, unsupported,
};
use crate::declared::rest_caller;
use crate::iceberg_rest::types::CatalogConfig;
use crate::iceberg_rest::{LoadedTable, Staged};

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

impl RestCatalog {
    /// The staged answer `found` as a loaded table. `server` as in [`Self::keep`].
    fn stage_loaded(
        &self,
        namespace: &[String],
        name: &str,
        mut found: LoadedTable,
        server: Option<&CatalogConfig>,
    ) -> Result<Arc<Loaded>, KrishivError> {
        // A staged table has no metadata file; only its directory is used.
        found.metadata_location.get_or_insert_with(|| {
            format!(
                "{}/metadata/staged.metadata.json",
                found.location.trim_end_matches('/')
            )
        });
        let drops = self.vended.drops();
        Ok(Arc::new(self.keep(namespace, name, found, server, drops)?))
    }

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
        let loaded = self.stage_loaded(namespace, name, found, server)?;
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
            version: commit.version(),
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
            staged: Some(Arc::new(commit)),
            sent: AtomicBool::new(false),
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

impl RestProcedureTables {
    /// The new table of a `snapshot` call, which its first commit makes with its files: the
    /// catalog holds nothing of a call that fails before.
    ///
    /// # Errors
    /// A catalog that takes no writes, a name without a namespace, a table that exists, a
    /// namespace that does not, and the catalog's own refusals.
    pub(super) async fn staged(
        &self,
        name: &str,
        table: SnapshotTable,
    ) -> Result<IcebergTable, KrishivError> {
        let catalog = &self.catalog;
        let Some((namespace, short)) = split_name(&catalog.name, name)? else {
            return Err(unsupported(format!(
                "the snapshot table {name} without a namespace (name it as namespace.table)"
            )));
        };
        if !catalog.writes {
            return Err(unsupported(format!(
                "the snapshot table {} (the catalog is declared read-only: set option.write = true)",
                catalog.relation(&namespace, &short)
            )));
        }
        let body = create::snapshot_request(
            TableIdent {
                catalog: catalog.name.clone(),
                namespace: namespace.clone(),
                name: short.clone(),
            },
            table,
        )?;
        let who = rest_caller(&self.caller);
        let (answer, server) = catalog
            .stage_answer(who, namespace.clone(), short.clone(), body)
            .await?;
        let found = match answer {
            Staged::Table(found) => *found,
            Staged::Exists => return Err(already_exists(&namespace, &short)),
            Staged::Missing => return Err(no_namespace(&namespace)),
        };
        let commit = StagedCommit::Create(found.metadata.clone());
        let loaded = catalog.stage_loaded(&namespace, &short, found, server.as_ref())?;
        self.built(&namespace, &short, &loaded, Some(Arc::new(commit)))
            .await
    }
}
