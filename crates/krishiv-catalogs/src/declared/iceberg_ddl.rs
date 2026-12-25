// SPDX-License-Identifier: Apache-2.0
//! What CREATE TABLE and REPLACE TABLE of an Iceberg table share between the declared catalogs that keep a pointer
//! to the current metadata file (Hive, Glue, the SQL catalog), and the threads their connector calls run on.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, TableOrViewAlreadyExists, TableOrViewNotFound, UnsupportedFeatureTableOperation,
};
use krishiv_connectors_iceberg::{
    CreateOutcome, NewTable, PointerStore, StagedBase, StagedTable, StorageRegistration,
    TableCreator, create_table,
};
use krishiv_plan::analyzer::{CreateMode, TableColumn, TableIdent};
use krishiv_session::catalog_registry::{LoadedDeclared, ScanInputs};
use krishiv_types::{StructField, StructType};

use super::local_iceberg::staged;
use super::unsupported;

/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` on `relation`.
pub(super) fn refused(relation: &str, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: relation.to_owned(),
        operation: operation.to_owned(),
    }
    .into()
}

/// The table properties Iceberg keeps: Spark's reserved keys go, a file format in USING becomes the default
/// write format (`Spark3Util.rebuildCreateProperties`).
pub(super) fn table_properties(
    relation: &str,
    comment: Option<String>,
    given: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    const RESERVED: [&str; 6] = [
        "provider",
        "location",
        "owner",
        "external",
        "is_managed_location",
        "comment",
    ];
    let provider = given.get("provider").map(|p| p.to_lowercase());
    let given_comment = given.get("comment").cloned();
    let mut kept: BTreeMap<String, String> = given
        .into_iter()
        .filter(|(k, _)| !RESERVED.contains(&k.as_str()))
        .collect();
    match provider.as_deref() {
        None | Some("iceberg") => {}
        Some(format @ ("parquet" | "avro" | "orc")) => {
            kept.insert("write.format.default".to_owned(), format.to_owned());
        }
        Some(other) => {
            return Err(refused(
                relation,
                &format!("CREATE TABLE USING {other} (the catalog creates Iceberg tables)"),
            ));
        }
    }
    if let Some(c) = comment.or(given_comment) {
        kept.insert("comment".to_owned(), c);
    }
    Ok(kept)
}

/// A new table as the statement gives it.
struct NewIceberg {
    location: String,
    columns: Vec<TableColumn>,
    partition_columns: Vec<String>,
    properties: BTreeMap<String, String>,
}

/// Writes the first metadata file of `new` through the statement's I/O and registers it with `creator`.
///
/// # Errors
/// As [`create_table`].
async fn create_iceberg(
    inputs: &ScanInputs,
    creator: Arc<dyn TableCreator>,
    new: NewIceberg,
) -> Result<CreateOutcome, KrishivError> {
    let columns = struct_of(new.columns);
    let (io, paths) = (inputs.io.clone(), Arc::clone(&inputs.paths));
    on_io(inputs, move |handle| {
        let table = NewTable::new(&new.location, &columns)
            .partitioned_by(&new.partition_columns)
            .with_properties(new.properties);
        block_on(handle, create_table(creator.as_ref(), io, paths, table))
    })
    .await
}

fn struct_of(columns: Vec<TableColumn>) -> StructType {
    StructType::new(
        columns
            .into_iter()
            .map(|c| StructField::new(c.name, c.data_type, c.nullable)),
    )
}

/// `new`, which the first commit of a CREATE TABLE ... AS SELECT registers with `creator`. Writes nothing.
///
/// # Errors
/// As [`StagedTable::create`].
fn stage_iceberg(
    creator: Arc<dyn TableCreator>,
    new: NewIceberg,
) -> Result<Arc<StagedTable>, KrishivError> {
    let columns = struct_of(new.columns);
    let table = NewTable::new(&new.location, &columns)
        .partitioned_by(&new.partition_columns)
        .with_properties(new.properties);
    StagedTable::create(creator, table).map(Arc::new)
}

/// The table a REPLACE TABLE puts in the place of the one there.
struct ReplacedIceberg {
    /// Where the table moves; the old table's location when `None`.
    location: Option<String>,
    columns: Vec<TableColumn>,
    partition_columns: Vec<String>,
    properties: BTreeMap<String, String>,
}

/// `new` as the replacement of the table `store` points at now. A commit another writer lands after this is a
/// conflict, never a lost write. With `define` the replacement is committed here, without rows; otherwise the
/// statement's write commits it.
///
/// # Errors
/// The failures of reading the current metadata, a definition Iceberg cannot hold, and the commit's.
async fn replace_iceberg(
    inputs: &ScanInputs,
    store: Arc<dyn PointerStore>,
    new: ReplacedIceberg,
    define: bool,
) -> Result<Arc<StagedTable>, KrishivError> {
    let columns = struct_of(new.columns);
    let registration = StorageRegistration::new(inputs.io.clone(), Arc::clone(&inputs.paths));
    let config = Arc::clone(&inputs.config);
    on_io(inputs, move |handle| {
        block_on(handle, async move {
            let base = StagedBase::read(store, &registration, &config).await?;
            let location = new.location.unwrap_or_else(|| base.location().to_owned());
            let table = NewTable::new(&location, &columns)
                .partitioned_by(&new.partition_columns)
                .with_properties(new.properties);
            let staged = Arc::new(base.replace(table)?);
            if define {
                Arc::clone(&staged)
                    .commit_definition(&registration, &config)
                    .await?;
            }
            Ok(staged)
        })
    })
    .await
}

/// A CREATE or REPLACE TABLE after the catalog was asked about the name.
pub(super) struct TableStatement {
    /// The quoted name with the catalog.
    pub(super) relation: String,
    /// The quoted name as written, without the catalog, which Spark's "not found" of a REPLACE TABLE gives.
    pub(super) written: String,
    pub(super) state: NameState,
    /// The LOCATION of the statement.
    pub(super) location: Option<String>,
    pub(super) columns: Vec<TableColumn>,
    pub(super) partition_columns: Vec<String>,
    pub(super) properties: BTreeMap<String, String>,
    /// Registers a new table; `None` when the catalog only reads.
    pub(super) creator: Option<Arc<dyn TableCreator>>,
    /// Moves the table there; `None` when the catalog only reads.
    pub(super) pointer: Option<Arc<dyn PointerStore>>,
}

/// What the catalog answered about a name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum NameState {
    /// No table; a new one goes to `location`.
    Free { location: String },
    /// An Iceberg table, or any table when the statement replaces none.
    Taken,
    /// Neither the table nor its schema: only a plain REPLACE TABLE gets this far with it.
    NoSchema,
}

/// What a statement does to its table.
enum Change {
    /// The table exists and `IF NOT EXISTS` leaves it.
    Nothing,
    Create(Arc<dyn TableCreator>, NewIceberg),
    Replace(Arc<dyn PointerStore>, ReplacedIceberg),
}

impl TableStatement {
    fn change(self, mode: CreateMode) -> Result<Change, KrishivError> {
        match (self.state, mode) {
            (NameState::Taken, CreateMode::IgnoreIfExists) => Ok(Change::Nothing),
            (NameState::Taken, mode) if mode.replaces() => {
                let Some(pointer) = self.pointer else {
                    return Err(refused(
                        &self.relation,
                        "REPLACE TABLE in a read-only catalog",
                    ));
                };
                let new = ReplacedIceberg {
                    location: self.location,
                    columns: self.columns,
                    partition_columns: self.partition_columns,
                    properties: self.properties,
                };
                Ok(Change::Replace(pointer, new))
            }
            (NameState::Taken, _) => Err(already_exists(self.relation)),
            (NameState::NoSchema, _) | (_, CreateMode::Replace) => Err(TableOrViewNotFound {
                relation_name: self.written,
                search_path: String::new(),
            }
            .into()),
            (NameState::Free { location }, _) => {
                let Some(creator) = self.creator else {
                    return Err(refused(
                        &self.relation,
                        "CREATE TABLE in a read-only catalog",
                    ));
                };
                let new = NewIceberg {
                    location,
                    columns: self.columns,
                    partition_columns: self.partition_columns,
                    properties: self.properties,
                };
                Ok(Change::Create(creator, new))
            }
        }
    }

    /// Runs the statement without a query: `false` when the table exists and `mode` leaves it.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_ALREADY_EXISTS`, `TABLE_OR_VIEW_NOT_FOUND`, a definition Iceberg cannot hold, and the
    /// failures of the commit.
    pub(super) async fn run(
        self,
        mode: CreateMode,
        inputs: &ScanInputs,
    ) -> Result<bool, KrishivError> {
        let relation = self.relation.clone();
        match self.change(mode)? {
            Change::Nothing => Ok(false),
            Change::Replace(store, new) => {
                replace_iceberg(inputs, store, new, true).await?;
                Ok(true)
            }
            Change::Create(creator, new) => match create_iceberg(inputs, creator, new).await? {
                CreateOutcome::Created => Ok(true),
                _ if mode == CreateMode::IgnoreIfExists => Ok(false),
                _ => Err(already_exists(relation)),
            },
        }
    }

    /// The table of a statement with a query, which the query's write creates or replaces, loaded as the table
    /// `id` of the catalog named `catalog`; `None` when the table exists and `mode` leaves it.
    ///
    /// # Errors
    /// As [`Self::run`].
    pub(super) async fn stage(
        self,
        mode: CreateMode,
        inputs: &ScanInputs,
        (catalog, id, what): (&str, &TableIdent, &'static str),
    ) -> Result<Option<LoadedDeclared>, KrishivError> {
        let relation = self.relation.clone();
        let (table, replaces) = match self.change(mode)? {
            Change::Nothing => return Ok(None),
            Change::Create(creator, new) => (stage_iceberg(creator, new)?, false),
            Change::Replace(store, new) => {
                (replace_iceberg(inputs, store, new, false).await?, true)
            }
        };
        staged(catalog, id, relation, what, table, replaces).map(Some)
    }
}

fn already_exists(relation_name: String) -> KrishivError {
    TableOrViewAlreadyExists { relation_name }.into()
}

/// The quoted name of `id` without its catalog.
pub(super) fn written(id: &TableIdent) -> String {
    let parts: Vec<String> = id.namespace.iter().chain([&id.name]).cloned().collect();
    krishiv_common::names::quote_parts(&parts)
}

/// Runs `work` on a blocking thread of the query's I/O runtime (the connectors' futures are not
/// provably `Send`, so they are driven there with `block_on` on the handle `work` is given), else
/// on the current runtime's, else here.
pub(super) async fn on_io<T: Send + 'static>(
    inputs: &ScanInputs,
    work: impl FnOnce(Option<tokio::runtime::Handle>) -> Result<T, KrishivError> + Send + 'static,
) -> Result<T, KrishivError> {
    let handle = inputs
        .io
        .scheduler()
        .runtime()
        .cloned()
        .or_else(|| tokio::runtime::Handle::try_current().ok());
    match handle {
        Some(h) => {
            let inner = h.clone();
            h.spawn_blocking(move || work(Some(inner)))
                .await
                .map_err(|_| {
                    unsupported("the call to the catalog (it did not finish)".to_owned())
                })?
        }
        None => work(None),
    }
}

/// `open` driven to its end on `handle`, or on a runtime of its own.
pub(super) fn block_on<T>(
    handle: Option<tokio::runtime::Handle>,
    open: impl std::future::Future<Output = Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    match handle {
        Some(h) => h.block_on(open),
        None => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| unsupported(format!("starting the request ({e})")))?
            .block_on(open),
    }
}
