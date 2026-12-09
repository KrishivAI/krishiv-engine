// SPDX-License-Identifier: Apache-2.0
//! A declared metastore catalog (`hive`, `glue`; design `0.4-hms-glue.md` §2): one
//! [`MetastoreDeclared`] over a blocking [`Metastore`] client, the same for both kinds.
//!
//! - **Tables.** The metastore names a format and a location. An Iceberg table (`table_type=ICEBERG`) is
//!   opened from its `metadata_location` through the Iceberg connector at its current snapshot; Delta and
//!   unpartitioned Parquet tables through the shared file scans (`file_scan.rs`); CSV and partitioned Parquet
//!   are refused by name, as for Unity Catalog, until goldens say how Spark reads their options.
//! - **Columns.** A catalog load has no storage I/O, so the analyzer gets the metastore's columns. An Iceberg
//!   table's metadata file is read when the scan opens, and a current schema that differs from them by name or
//!   type is refused there (`UNSUPPORTED_FEATURE.TABLE_OPERATION`), never read under the wrong columns.
//! - **Cache.** Every caller is the server (no delegation here), so one answer per table is kept for
//!   [`table::METADATA_TTL`](super::table::METADATA_TTL); `REFRESH TABLE` drops it and moves the epoch.
//! - **Writes.** None yet (IF-2 PR 2): the catalog's write half is absent, so writes and DDL are refused by
//!   the capability check, and `option.write = true` is refused at startup.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use krishiv_common::error::{
    ErrorClass, KrishivCatalogFailure, KrishivCatalogTableUnsupported, KrishivError,
};
use krishiv_connectors_iceberg::plan::VersionSpec;
use krishiv_connectors_iceberg::{IcebergTable, IcebergTableProvider, StorageRegistration};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableColumn, TableIdent, TableMeta};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, DeclaredTable, LoadedDeclared, ScanInputs,
};

use super::file_scan::{open_delta, open_parquet, refused, unsupported};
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
}

/// The answers kept, by (database, table) as asked.
type Answers = HashMap<(String, String), (Instant, Arc<MetastoreTable>)>;

/// One declared metastore catalog.
#[derive(Debug)]
pub(super) struct MetastoreDeclared<M: Metastore> {
    name: String,
    store: M,
    ttl: Duration,
    cache: Mutex<Answers>,
    epoch: AtomicU64,
}

impl<M: Metastore> MetastoreDeclared<M> {
    pub(super) fn new(name: String, store: M, ttl: Duration) -> Self {
        Self {
            name,
            store,
            ttl,
            cache: Mutex::default(),
            epoch: AtomicU64::new(0),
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

/// A name as the metastore is asked for it: folded unless the session is case sensitive (both
/// metastores fold names when they store them).
fn folded(part: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        part.to_owned()
    } else {
        part.to_lowercase()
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
        // `invalidate` is not told the session's case rule: both spellings are dropped.
        self.cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(d, t), _| {
                !(d.eq_ignore_ascii_case(database) && t.eq_ignore_ascii_case(&id.name))
            });
        self.epoch.fetch_add(1, Ordering::AcqRel);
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
            Ok(self.load_table(caller, id, None, form).await?.is_some())
        })
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, version, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            // A metastore has one level of databases and no temporary relation.
            let [database] = id.namespace.as_slice() else {
                return Ok(None);
            };
            if form.temporary_only {
                return Ok(None);
            }
            if version.is_some() {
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
            let meta = table.meta.clone();
            Ok(Some(LoadedDeclared::new(
                meta,
                Some(Arc::new(MetastoreScan::<M> {
                    relation,
                    namespace: vec![database],
                    name,
                    table,
                    registrations: Mutex::default(),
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
            let asked = database.to_lowercase();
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

/// One metastore table as a query loaded it.
#[derive(Debug)]
struct MetastoreScan<M> {
    relation: String,
    namespace: Vec<String>,
    name: String,
    table: Arc<MetastoreTable>,
    /// The storage registrations of the Iceberg providers opened, kept while the query holds the table.
    registrations: Mutex<Vec<StorageRegistration>>,
    source: std::marker::PhantomData<fn() -> M>,
}

impl<M: Metastore> MetastoreScan<M> {
    /// The Iceberg table whose metadata file the metastore names, at its current snapshot.
    async fn iceberg(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let registration = StorageRegistration::new(inputs.io.clone(), Arc::clone(&inputs.paths));
        let this = Arc::clone(&self);
        let config = Arc::clone(&inputs.config);
        let slots = inputs.worker_slots;
        // As for the Iceberg REST tables: the connector's futures are not provably `Send`, so the
        // load and the open run on one blocking-pool thread.
        let handle = tokio::runtime::Handle::try_current().ok();
        let work = move || -> Result<(IcebergTableProvider, StorageRegistration), KrishivError> {
            let run = |h: Option<tokio::runtime::Handle>| -> Result<_, KrishivError> {
                let open = async {
                    let table = IcebergTable::load_with_config(
                        &registration,
                        &this.table.location,
                        this.namespace.first().map_or("", String::as_str),
                        &this.name,
                        &config,
                    )
                    .await?;
                    let current = table.snapshot(&VersionSpec::Current)?;
                    let fields = current.schema.fields();
                    let same = fields.len() == this.table.meta.columns.len()
                        && fields
                            .iter()
                            .zip(&this.table.meta.columns)
                            .all(|(f, c)| same_column(c, f.name(), f.data_type()));
                    if !same {
                        return Err(refused(
                            &this.relation,
                            &format!(
                                "reading an Iceberg table whose current schema differs from its columns in {}",
                                M::SOURCE
                            ),
                        ));
                    }
                    IcebergTableProvider::open(&table, &VersionSpec::Current, &config, slots).await
                };
                match h {
                    Some(h) => h.block_on(open),
                    None => tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| unsupported(&format!("reading the Iceberg table ({e})")))?
                        .block_on(open),
                }
            };
            Ok((run(handle)?, registration))
        };
        let (provider, registration) = match tokio::runtime::Handle::try_current() {
            Ok(h) => h.spawn_blocking(work).await.map_err(|_| {
                unsupported("reading the Iceberg table (the open did not finish)")
            })??,
            Err(_) => work()?,
        };
        self.registrations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(registration);
        Ok(Arc::new(provider))
    }
}

/// Whether the metastore's column `c` is the Iceberg field `name` of type `data_type`.
fn same_column(c: &TableColumn, name: &str, data_type: &krishiv_types::DataType) -> bool {
    c.name == name && c.data_type == *data_type
}

impl<M: Metastore> DeclaredTable for MetastoreScan<M> {
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            let t = &self.table;
            match t.format {
                MetastoreFormat::Iceberg => Arc::clone(&self).iceberg(inputs).await,
                MetastoreFormat::Delta => {
                    open_delta(
                        &self.relation,
                        &t.location,
                        &t.meta.columns,
                        M::SOURCE,
                        inputs,
                    )
                    .await
                }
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
            }
        })
    }
}
