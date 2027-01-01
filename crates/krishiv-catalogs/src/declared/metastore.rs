// SPDX-License-Identifier: Apache-2.0
//! A declared metastore catalog (`hive`, `glue`; design `0.4-hms-glue.md` §2): one
//! [`MetastoreDeclared`] over a blocking [`Metastore`] client, the same for both kinds.
//!
//! - **Tables.** The metastore names a format and a location. An Iceberg table (`table_type=ICEBERG`) is
//!   opened from its `metadata_location` through the Iceberg connector at its current snapshot; Delta and
//!   unpartitioned Parquet tables through the shared file scans (`file_scan.rs`); CSV and partitioned Parquet
//!   are refused by name, as for Unity Catalog, until goldens say how Spark reads their options.
//! - **Columns.** As Spark reads them: a load inside a query (`load_declared_with`, the query's inputs) reads an
//!   Iceberg table's metadata file and a Delta table's log, and their schema is the analyzer's columns (the
//!   metastore's mirror lower-cases names and loses Iceberg types; Spark registers a Delta table without
//!   columns). A load outside a query gives the metastore's columns; a scan opened from such a load re-reads the
//!   Iceberg schema and refuses one that differs (`UNSUPPORTED_FEATURE.TABLE_OPERATION`).
//! - **Cache.** Every caller is the server (no delegation here), so one answer per table is kept for
//!   [`table::METADATA_TTL`](super::table::METADATA_TTL); `REFRESH TABLE` drops it and moves the epoch.
//! - **Writes.** Iceberg tables only, with `option.write = true`: the commit goes through the metastore's
//!   pointer store (`HmsPointerStore` for Hive, `GluePointerStore` for Glue). The catalog has no DDL surface,
//!   so DDL is refused by the capability check; other formats are read-only. Branches are neither read nor
//!   written: a statement that `spark.wap.branch` would redirect (the table has `write.wap.enabled`) is refused.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use krishiv_common::error::{
    ErrorClass, KrishivCatalogFailure, KrishivCatalogTableUnsupported, KrishivError,
};
use krishiv_connectors_iceberg::plan::{ReadDialect, VersionSpec};
use krishiv_connectors_iceberg::{
    IcebergTable, IcebergTableProvider, PointerStore, StorageRegistration,
};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::analyzer::{
    BoxFuture, NameForm, TableColumn, TableIdent, TableMeta, pin_without_time_travel,
};
use krishiv_plan::{TableRead, WriteBranchRequest};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, DeclaredTable, LoadedDeclared, ScanInputs,
};

use krishiv_types::DataType;

use super::file_scan::{open_delta, open_parquet, refused, unsupported};
use super::iceberg_read::dialect;
use super::quoted;

/// How a metastore table's files are laid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MetastoreFormat {
    /// An Iceberg table; its location is the current metadata file.
    Iceberg,
    /// A Delta table at the location.
    Delta,
    /// Parquet files at the location.
    Parquet,
    /// CSV files at the location.
    Csv,
    /// A Lance dataset at the location, read by the session.
    Lance,
}

/// One table as the metastore describes it, read and checked by the client.
#[derive(Debug, Clone)]
pub(super) struct MetastoreTable {
    pub(super) meta: TableMeta,
    pub(super) format: MetastoreFormat,
    /// The data location, or an Iceberg table's metadata file; checked by the location rules.
    pub(super) location: String,
    pub(super) partition_columns: Vec<String>,
}

/// The blocking calls of one metastore client (the Hive thrift client, the Glue client).
pub(super) trait Metastore: std::fmt::Debug + Clone + Send + Sync + 'static {
    /// How a refusal names the catalog kind ("the Hive metastore").
    const SOURCE: &'static str;

    /// `database.table`, `None` when absent.
    ///
    /// # Errors
    /// The client's failure, or a table it cannot describe.
    fn load(&self, database: &str, table: &str) -> Result<Option<MetastoreTable>, KrishivError>;

    /// The databases.
    ///
    /// # Errors
    /// The client's failure.
    fn databases(&self) -> Result<Vec<String>, KrishivError>;

    /// The tables of `database`.
    ///
    /// # Errors
    /// The client's failure.
    fn tables(&self, database: &str) -> Result<Vec<String>, KrishivError>;

    /// The commit pointer of `database.table` when the catalog writes (IF-2: Hive's
    /// `option.write = true`); `on_swapped` drops the catalog's cached answer once a commit may
    /// have moved it. `None`: the table opens read-only.
    fn pointer_store(
        &self,
        _database: &str,
        _table: &str,
        _relation: &str,
        _on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Arc<dyn PointerStore>> {
        None
    }
}

/// The answers kept, by (database, table) as asked.
type Answers = HashMap<(String, String), (Instant, Arc<MetastoreTable>)>;

/// One declared metastore catalog.
#[derive(Debug)]
pub(super) struct MetastoreDeclared<M: Metastore> {
    name: String,
    store: M,
    ttl: Duration,
    /// Shared with the commit pointers' `on_swapped`, which drop a committed table's answer.
    cache: Arc<Mutex<Answers>>,
    epoch: Arc<AtomicU64>,
}

impl<M: Metastore> MetastoreDeclared<M> {
    pub(super) fn new(name: String, store: M, ttl: Duration) -> Self {
        Self {
            name,
            store,
            ttl,
            cache: Arc::default(),
            epoch: Arc::new(AtomicU64::new(0)),
        }
    }

    fn relation(&self, database: &str, table: &str) -> String {
        format!(
            "{}.{}.{}",
            quoted(&self.name),
            quoted(database),
            quoted(table)
        )
    }

    /// `call` on the blocking pool.
    async fn blocking<T: Send + 'static>(
        &self,
        relation: String,
        call: impl FnOnce(M) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let store = self.store.clone();
        let failed = |relation: String| -> KrishivError {
            // The panic text stays out of the user's error.
            KrishivCatalogFailure {
                catalog: quoted(&self.name),
                relation_name: relation,
                reason: "the call did not finish".to_owned(),
            }
            .into()
        };
        match tokio::runtime::Handle::try_current() {
            Ok(h) => h
                .spawn_blocking(move || call(store))
                .await
                .map_err(|_| failed(relation))?,
            Err(_) => call(store),
        }
    }

    /// A refusal of the table's form as `KRISHIV_CATALOG_TABLE_UNSUPPORTED`, which the analyzer shows (it hides
    /// any other class a catalog load raises): its text is the client's own fixed one, never the metastore's.
    fn table_unsupported(&self, relation: &str, e: KrishivError) -> KrishivError {
        let key = match e.error_class() {
            ErrorClass::UnsupportedFeatureTableOperation => "operation",
            ErrorClass::KrishivUnsupportedFeature => "feature",
            _ => return e,
        };
        let Some((_, feature)) = e.message_parameters().iter().find(|(k, _)| *k == key) else {
            return e;
        };
        KrishivCatalogTableUnsupported {
            catalog: quoted(&self.name),
            relation_name: relation.to_owned(),
            feature: feature.clone(),
        }
        .into()
    }

    /// The table, from the cache while its answer is fresh.
    async fn table(
        &self,
        database: String,
        table: String,
    ) -> Result<Option<Arc<MetastoreTable>>, KrishivError> {
        let key = (database, table);
        if let Some((at, found)) = self
            .cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            && at.elapsed() < self.ttl
        {
            return Ok(Some(Arc::clone(found)));
        }
        let epoch = self.epoch.load(Ordering::Acquire);
        let relation = self.relation(&key.0, &key.1);
        let (database, name) = key.clone();
        let Some(found) = self
            .blocking(relation.clone(), move |m| m.load(&database, &name))
            .await
            .map_err(|e| self.table_unsupported(&relation, e))?
        else {
            return Ok(None);
        };
        let found = Arc::new(found);
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        // A refresh while the call ran keeps its answer out: it may predate the refresh.
        if self.epoch.load(Ordering::Acquire) == epoch {
            cache.retain(|_, (at, _)| at.elapsed() < self.ttl);
            cache.insert(key, (Instant::now(), Arc::clone(&found)));
        }
        Ok(Some(found))
    }
}

/// Drops the cached answers of `database.name` and moves the epoch. `invalidate` is not told the
/// session's case rule: both spellings are dropped, folded as `load_declared` folds them (Unicode
/// lower case, not ASCII only).
fn drop_answers(cache: &Mutex<Answers>, epoch: &AtomicU64, database: &str, name: &str) {
    let (database, name) = (
        krishiv_types::fold_name(database),
        krishiv_types::fold_name(name),
    );
    // The epoch moves under the cache lock: a load that started before this call cannot insert
    // its old answer between the eviction and the increment.
    let mut guard = cache.lock().unwrap_or_else(PoisonError::into_inner);
    guard.retain(|(d, t), _| {
        !(krishiv_types::fold_name(d) == database && krishiv_types::fold_name(t) == name)
    });
    epoch.fetch_add(1, Ordering::AcqRel);
    drop(guard);
}

/// A name as the metastore is asked for it: folded unless the session is case sensitive (both
/// metastores fold names when they store them).
fn folded(part: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        part.to_owned()
    } else {
        krishiv_types::fold_name(part)
    }
}

impl<M: Metastore> CallerCatalog for MetastoreDeclared<M> {
    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    fn invalidate(&self, _caller: &CatalogCaller, id: &TableIdent) {
        let [database] = id.namespace.as_slice() else {
            return;
        };
        drop_answers(&self.cache, &self.epoch, database, &id.name);
    }

    fn refresh<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            self.invalidate(caller, id);
            let form = NameForm {
                case_sensitive: false,
                qualified: true,
                temporary_only: false,
            };
            Ok(self
                .load_table(caller, id, TableRead::Current, form)
                .await?
                .is_some())
        })
    }

    fn base_table(&self, id: &TableIdent) -> Option<TableIdent> {
        super::iceberg_read::base_ident(id)
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, read, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        self.load_declared_with(caller, id, read, form, None)
    }

    fn load_declared_with<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            // A metastore has one level of databases and no temporary relation.
            let [database] = id.namespace.as_slice() else {
                return Ok(None);
            };
            if form.temporary_only {
                return Ok(None);
            }
            if read.pin().is_some() {
                return Err(unsupported(&format!(
                    "time travel on the {} catalog `{}`",
                    M::SOURCE,
                    self.name
                )));
            }
            let database = folded(database, form.case_sensitive);
            let name = folded(&id.name, form.case_sensitive);
            let relation = self.relation(&database, &name);
            let Some(table) = self.table(database.clone(), name.clone()).await? else {
                return Ok(None);
            };
            pin_without_time_travel(id, &read)?;
            if table.format == MetastoreFormat::Lance {
                return Ok(Some(LoadedDeclared::lance(
                    table.meta.clone(),
                    table.location.clone(),
                )));
            }
            let wap = match read {
                TableRead::WriteBranch(request) => {
                    Some(Redirect::Write(dialect(caller.profile), request))
                }
                TableRead::SessionBranch(branch) => Some(Redirect::Read(branch)),
                _ => None,
            };
            let committer = (table.format == MetastoreFormat::Iceberg)
                .then(|| {
                    let (cache, epoch) = (Arc::clone(&self.cache), Arc::clone(&self.epoch));
                    let (d, n) = (database.clone(), name.clone());
                    self.store.pointer_store(
                        &database,
                        &name,
                        &relation,
                        Arc::new(move || drop_answers(&cache, &epoch, &d, &n)),
                    )
                })
                .flatten();
            let (meta, preloaded, registrations) = self
                .preload(
                    &relation,
                    &database,
                    &name,
                    &table,
                    inputs,
                    committer.clone(),
                )
                .await?;
            if let Some(Preloaded::Iceberg(table)) = &preloaded {
                refuse_wap_branch::<M>(&relation, table, wap.as_ref())?;
            }
            Ok(Some(LoadedDeclared::new(
                meta,
                Some(Arc::new(MetastoreScan::<M> {
                    relation,
                    namespace: vec![database],
                    name,
                    table,
                    preloaded,
                    committer,
                    wap,
                    registrations: Mutex::new(registrations),
                    source: std::marker::PhantomData,
                })),
            )))
        })
    }

    fn list_namespaces<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        Box::pin(async move {
            if parent.len() > 1 {
                return Ok(None);
            }
            let databases = self.blocking(quoted(&self.name), |m| m.databases()).await?;
            Ok(match parent.first() {
                None => Some(databases.into_iter().map(|d| vec![d]).collect()),
                // A database holds no further namespace.
                Some(p) => databases
                    .iter()
                    .any(|d| d.eq_ignore_ascii_case(p))
                    .then(Vec::new),
            })
        })
    }

    fn list_tables<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async move {
            let [database] = namespace else {
                return Ok(None);
            };
            let relation = format!("{}.{}", quoted(&self.name), quoted(database));
            // Folded whatever the session's case rule (a listing is not told it): both metastores
            // store database names folded, so a case-sensitive `load_declared` of a name with
            // upper case finds nothing either way.
            let asked = krishiv_types::fold_name(database);
            let databases = self.blocking(relation.clone(), |m| m.databases()).await?;
            if !databases.iter().any(|d| d.eq_ignore_ascii_case(&asked)) {
                return Ok(None);
            }
            self.blocking(relation, move |m| m.tables(&asked))
                .await
                .map(Some)
        })
    }
}

/// What a load inside a query read already: the analyzer got its columns.
enum Preloaded {
    /// An Iceberg table's metadata, opened into a provider when the scan opens.
    Iceberg(Arc<IcebergTable>),
    /// A provider opened at load (a Delta table: its log is its schema).
    Provider(Arc<dyn TableProvider>),
}

/// The `spark.wap.*` settings a table was loaded under.
enum Redirect {
    /// Of a write.
    Write(ReadDialect, WriteBranchRequest),
    /// `spark.wap.branch`, of a read that selects no version.
    Read(Arc<str>),
}

/// Refuses a write that `spark.wap.branch` sends to a branch: these catalogs commit to the table itself only, so the
/// rows would be published on `main`. A read that it sends to a branch is refused too: it would answer from `main`.
fn refuse_wap_branch<M: Metastore>(
    relation: &str,
    table: &IcebergTable,
    wap: Option<&Redirect>,
) -> Result<(), KrishivError> {
    let (doing, branch) = match wap {
        None => return Ok(()),
        Some(Redirect::Write(dialect, request)) => {
            ("writing to", table.write_branch(*dialect, request)?)
        }
        // `main` is what the read gets anyway.
        Some(Redirect::Read(name)) if &**name == "main" => return Ok(()),
        Some(Redirect::Read(name)) => (
            "reading",
            table.session_branch(name)?.then(|| name.to_string()),
        ),
    };
    match branch {
        Some(branch) => Err(unsupported(&format!(
            "{doing} the branch `{branch}` (spark.wap.branch) of {relation}, a table of the {} catalog",
            M::SOURCE
        ))),
        None => Ok(()),
    }
}

/// One metastore table as a query loaded it.
struct MetastoreScan<M> {
    relation: String,
    namespace: Vec<String>,
    name: String,
    table: Arc<MetastoreTable>,
    /// What the load read with the query's inputs; `None` when it had none.
    preloaded: Option<Preloaded>,
    /// An Iceberg table's commit pointer when the catalog writes.
    committer: Option<Arc<dyn PointerStore>>,
    /// The `spark.wap.*` settings the table was loaded under.
    wap: Option<Redirect>,
    /// The storage registrations of the Iceberg tables loaded, kept while the query holds the table.
    registrations: Mutex<Vec<StorageRegistration>>,
    source: std::marker::PhantomData<fn() -> M>,
}

impl<M> std::fmt::Debug for MetastoreScan<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetastoreScan")
            .field("relation", &self.relation)
            .field("format", &self.table.format)
            .finish_non_exhaustive()
    }
}

/// Runs `work` on a blocking thread of the query's I/O runtime (the connectors' futures are not
/// provably `Send`, so they are driven there with `block_on` on the handle `work` is given), else
/// on the current runtime's, else here.
async fn on_io<T: Send + 'static>(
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
                .map_err(|_| unsupported("reading the table (the read did not finish)"))?
        }
        None => work(None),
    }
}

/// `open` driven to its end on `handle`, or on a runtime of its own.
fn block_on<T>(
    handle: Option<tokio::runtime::Handle>,
    open: impl std::future::Future<Output = Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    match handle {
        Some(h) => h.block_on(open),
        None => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| unsupported(&format!("reading the table ({e})")))?
            .block_on(open),
    }
}

/// The Iceberg table whose metadata file is `location`, read through `inputs`; it commits
/// through `committer` when there is one.
async fn load_iceberg(
    location: String,
    namespace: String,
    name: String,
    inputs: &ScanInputs,
    committer: Option<Arc<dyn PointerStore>>,
) -> Result<(Arc<IcebergTable>, StorageRegistration), KrishivError> {
    let registration = StorageRegistration::new(inputs.io.clone(), Arc::clone(&inputs.paths));
    let config = Arc::clone(&inputs.config);
    on_io(inputs, move |h| {
        let table = block_on(
            h,
            IcebergTable::load_with_config(&registration, &location, &namespace, &name, &config),
        )?;
        let table = match committer {
            Some(c) => table.with_pointer_store(c),
            None => table,
        };
        Ok((Arc::new(table), registration))
    })
    .await
}

/// An Iceberg table's columns as Spark reads it: its current schema, names and types as the
/// metadata file has them (the metastore's mirror lower-cases names and loses types), `doc` as
/// the comment.
fn iceberg_columns(
    table: &IcebergTable,
) -> Result<(Vec<TableColumn>, BTreeMap<String, String>), KrishivError> {
    let current = table.snapshot(&VersionSpec::Current)?;
    let mut columns = Vec::new();
    let mut comments = BTreeMap::new();
    for f in current.schema.fields() {
        columns.push(TableColumn::new(
            f.name(),
            f.data_type().clone(),
            f.nullable(),
        ));
        if let Some(c) = f.metadata().comment() {
            comments.insert(f.name().to_owned(), c.to_owned());
        }
    }
    Ok((columns, comments))
}

/// Whether a table with the columns `read` answers a query analyzed over `analyzed`. A metastore
/// keeps no nullability, so a column it lists as nullable may be required in the table.
fn readable_as(read: &[TableColumn], analyzed: &[TableColumn]) -> bool {
    read.len() == analyzed.len()
        && read.iter().zip(analyzed).all(|(r, a)| {
            r.name == a.name && r.data_type == a.data_type && (a.nullable || !r.nullable)
        })
}

/// A Delta table's columns from its log, as Spark reads a Delta table a metastore names (Spark
/// registers one with an empty column list).
fn delta_columns(log: &arrow_schema::SchemaRef) -> Result<Vec<TableColumn>, KrishivError> {
    log.fields()
        .iter()
        .map(|f| {
            Ok(TableColumn::new(
                f.name(),
                DataType::from_arrow_field(f)?,
                f.is_nullable(),
            ))
        })
        .collect()
}

impl<M: Metastore> MetastoreDeclared<M> {
    /// `meta` and what the scan opens, the table's own schema read first when the load runs
    /// inside a query (`inputs`): an Iceberg table's metadata file, a Delta table's log.
    async fn preload(
        &self,
        relation: &str,
        database: &str,
        name: &str,
        table: &MetastoreTable,
        inputs: Option<ScanInputs>,
        committer: Option<Arc<dyn PointerStore>>,
    ) -> Result<(TableMeta, Option<Preloaded>, Vec<StorageRegistration>), KrishivError> {
        let mut meta = table.meta.clone();
        let mut registrations = Vec::new();
        let Some(inputs) = inputs else {
            return Ok((meta, None, registrations));
        };
        let preloaded = match table.format {
            MetastoreFormat::Iceberg => {
                let (iceberg, registration) = load_iceberg(
                    table.location.clone(),
                    database.to_owned(),
                    name.to_owned(),
                    &inputs,
                    committer,
                )
                .await?;
                let (columns, comments) = iceberg_columns(&iceberg)?;
                meta.columns = columns;
                meta.column_comments = comments;
                // The table reads its files through it: kept with the scan the query holds.
                registrations.push(registration);
                Preloaded::Iceberg(iceberg)
            }
            MetastoreFormat::Delta => {
                let (relation, location) = (relation.to_owned(), table.location.clone());
                let (provider, log) = on_io(&inputs.clone(), move |h| {
                    block_on(h, open_delta(&relation, &location, None, M::SOURCE, inputs))
                })
                .await?;
                meta.columns = delta_columns(&log)?;
                meta.column_comments
                    .retain(|k, _| meta.columns.iter().any(|c| c.name == *k));
                Preloaded::Provider(provider)
            }
            MetastoreFormat::Parquet | MetastoreFormat::Csv | MetastoreFormat::Lance => {
                return Ok((meta, None, registrations));
            }
        };
        Ok((meta, Some(preloaded), registrations))
    }
}

impl<M: Metastore> MetastoreScan<M> {
    /// The Iceberg table whose metadata file the metastore names, at its current snapshot: the
    /// one the load read, else read now (a load outside a query), whose columns must then be the
    /// ones the analyzer got.
    async fn iceberg(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let table = match &self.preloaded {
            Some(Preloaded::Iceberg(t)) => Arc::clone(t),
            _ => {
                let (table, registration) = load_iceberg(
                    self.table.location.clone(),
                    self.namespace.first().cloned().unwrap_or_default(),
                    self.name.clone(),
                    &inputs,
                    self.committer.clone(),
                )
                .await?;
                self.registrations
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(registration);
                if !readable_as(&iceberg_columns(&table)?.0, &self.table.meta.columns) {
                    return Err(refused(
                        &self.relation,
                        &format!(
                            "reading an Iceberg table whose current schema differs from its columns in {}",
                            M::SOURCE
                        ),
                    ));
                }
                table
            }
        };
        refuse_wap_branch::<M>(&self.relation, &table, self.wap.as_ref())?;
        let config = Arc::clone(&inputs.config);
        let slots = inputs.worker_slots;
        let provider = on_io(&inputs, move |h| {
            block_on(
                h,
                IcebergTableProvider::open(&table, &VersionSpec::Current, &config, slots),
            )
        })
        .await?;
        Ok(Arc::new(provider))
    }
}

impl<M: Metastore> DeclaredTable for MetastoreScan<M> {
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            if let Some(Preloaded::Provider(p)) = &self.preloaded {
                return Ok(Arc::clone(p));
            }
            let t = &self.table;
            match t.format {
                MetastoreFormat::Iceberg => Arc::clone(&self).iceberg(inputs).await,
                MetastoreFormat::Delta => open_delta(
                    &self.relation,
                    &t.location,
                    Some(&t.meta.columns),
                    M::SOURCE,
                    inputs,
                )
                .await
                .map(|(table, _)| table),
                MetastoreFormat::Parquet => {
                    open_parquet(
                        &self.relation,
                        &t.location,
                        &t.meta.columns,
                        &t.partition_columns,
                        M::SOURCE,
                        inputs,
                    )
                    .await
                }
                MetastoreFormat::Csv => Err(refused(
                    &self.relation,
                    &format!("reading a CSV table of {}", M::SOURCE),
                )),
                MetastoreFormat::Lance => Err(refused(
                    &self.relation,
                    &format!("reading a Lance table of {} outside a query", M::SOURCE),
                )),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use krishiv_plan::analyzer::{FileMetadata, TableKind};

    use super::*;

    /// A metastore that counts its loads; every table is the same Parquet table.
    #[derive(Debug, Clone, Default)]
    struct Counting(Arc<AtomicUsize>);

    impl Metastore for Counting {
        const SOURCE: &'static str = "a test metastore";

        fn load(
            &self,
            database: &str,
            table: &str,
        ) -> Result<Option<MetastoreTable>, KrishivError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Some(MetastoreTable {
                meta: TableMeta {
                    ident: TableIdent {
                        catalog: "m".to_owned(),
                        namespace: vec![database.to_owned()],
                        name: table.to_owned(),
                    },
                    columns: Vec::new(),
                    pin: None,
                    canonical: krishiv_plan::Canonical::Current,
                    kind: TableKind::Table,
                    file_metadata: FileMetadata::None,
                    column_comments: BTreeMap::new(),
                },
                format: MetastoreFormat::Parquet,
                location: "file:///unused".to_owned(),
                partition_columns: Vec::new(),
            }))
        }

        fn databases(&self) -> Result<Vec<String>, KrishivError> {
            Ok(Vec::new())
        }

        fn tables(&self, _database: &str) -> Result<Vec<String>, KrishivError> {
            Ok(Vec::new())
        }
    }

    /// Keys are folded with Unicode lower case, so `REFRESH TABLE` of a non-ASCII upper-case name
    /// must drop the entry its case-insensitive read cached (`café`, asked as `CAFÉ`).
    #[test]
    fn a_refresh_of_a_non_ascii_name_drops_its_cached_answer() {
        let store = Counting::default();
        let catalog =
            MetastoreDeclared::new("m".to_owned(), store.clone(), Duration::from_secs(600));
        let caller = CatalogCaller::server("m");
        let id = TableIdent {
            catalog: "m".to_owned(),
            namespace: vec!["DB".to_owned()],
            name: "CAFÉ".to_owned(),
        };
        let form = NameForm {
            case_sensitive: false,
            qualified: true,
            temporary_only: false,
        };
        let load = || {
            futures::executor::block_on(catalog.load_table(
                &caller,
                &id,
                krishiv_plan::TableRead::Current,
                form,
            ))
        };
        load().unwrap().unwrap();
        load().unwrap().unwrap();
        assert_eq!(
            store.0.load(Ordering::SeqCst),
            1,
            "the second load is cached"
        );
        catalog.invalidate(&caller, &id);
        load().unwrap().unwrap();
        assert_eq!(
            store.0.load(Ordering::SeqCst),
            2,
            "the refresh dropped `café`"
        );
    }
}
