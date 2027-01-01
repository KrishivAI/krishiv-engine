// SPDX-License-Identifier: Apache-2.0
//! The session catalog: temporary tables and views, by name, in
//! `spark_catalog.default` (Spark's session catalog), and what one query
//! sees of it.
//!
//! A temporary table holds batches in memory ([`Session::register_batches`](crate::Session::register_batches));
//! a temporary view over files is a read by path
//! ([`DataFrame::create_or_replace_temp_view`](crate::DataFrame::create_or_replace_temp_view))
//! with the columns it had when it was created: as in Spark, files changed
//! later do not change the view's schema, so analysing a query over it reads
//! no files. Each query loads an entry once and keeps it ([`QueryCatalog`]),
//! so a view replaced while the query runs does not change what it reads.
//! A query lists the files of each read (and view) once, before it is
//! planned, and scans them as a [`FileTable`] whose footers give the
//! optimizer its statistics.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use crate::store::{CatalogStore, CatalogTable, InMemoryCatalogStore, ViewDef, Warehouse};
use krishiv_common::config::Config;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivReservedTempViewName, KrishivUnsupportedFeature,
    RecursiveView, TableOrViewNotFound,
};
use krishiv_exec::files::FileReads;
use krishiv_exec::physical::{
    PhysNode, PhysicalPlan, ScanDeal, ScanNode, SplitFileRef, TaskSpec, plan_file_partitions,
};
use krishiv_exec::planner::{FileTable, MemoryTable, TableProvider, TableProviderResolver};
use krishiv_io::IoContext;
use krishiv_io::split::SplitConfig;
use krishiv_plan::analyzer::{
    BoxFuture, Catalog, CatalogResolver, FileMetadata, NameForm, TableColumn, TableIdent,
    TableKind, TableMeta,
};
use krishiv_plan::{
    ALIAS_PART_SEP, Cte, Expr, ExprNode, LogicalPlan, Origin, PlanNode, ReadSource, Scan,
    TableVersion,
};

use crate::cache::{RelationCache, is_cache_name};

mod connectors;
mod declared;
pub(crate) use declared::confined_inputs;
#[cfg(test)]
mod declared_tests;
mod file_tables;
mod frozen_reads;
use frozen_reads::frozen_target;
pub(crate) use frozen_reads::{freeze_reads, frozen_reads, thaw};
mod global_views;
mod identities;
use self::global_views::is_shared_name;
pub(crate) use self::global_views::{GlobalViewSets, GlobalViews};
mod key_facts;
#[cfg(feature = "lance")]
mod lance_meta;
mod ndv_sampling;
mod pinning;
pub(crate) use self::pinning::pin_temp_tables;
mod scans;
mod script_results;
mod session_catalog;
mod sources;
pub(crate) use session_catalog::key_of;
pub(crate) use sources::{file_metadata, table_source};
mod temp_binding;
pub(crate) use temp_binding::ViewBinding;
mod temp_reads;
pub(crate) use temp_reads::{TempRead, reads_temporary};
mod view_checks;
pub(crate) use self::view_checks::{check_view_cycle, session_view_name};

use self::file_tables::{FileScanOf, reference_key};
pub(crate) use self::scans::reads_source;
pub(crate) use self::scans::reads_stored_table;
pub(crate) use self::scans::scan_sources;
pub(crate) use self::scans::scans_more_than_once;
#[cfg(feature = "delta")]
pub(crate) use self::scans::{reads_delta_root, reads_files_at};
pub(crate) use self::session_catalog::TempRename;

/// The session catalog's name, as Spark names it.
pub(crate) const CATALOG: &str = "spark_catalog";
/// `SCHEMA_NOT_FOUND` for `namespace` of the session catalog. Spark names the schema with its
/// catalog in every statement and Catalog API call that can miss one (4.3.0 run, acceptance
/// R1-D-20): `` `spark_catalog`.`dummy` ``.
pub(crate) fn schema_not_found(namespace: &str) -> KrishivError {
    krishiv_common::error::SchemaNotFound {
        schema_name: format!("{}.{}", quote(CATALOG), quote(namespace)),
    }
    .into()
}

/// The namespace temporary tables live in.
pub(crate) const NAMESPACE: &str = "default";
/// The namespace global temporary views live in.
pub(crate) const GLOBAL_NAMESPACE: &str = "global_temp";

/// The key a global temporary view `name` is stored under in [`SessionCatalog`]: a prefix no SQL
/// identifier spells (it starts with a control character), so it never collides with a temporary
/// view and [`SessionCatalog::names`] can leave it out.
pub(crate) fn global_key(name: &str) -> String {
    format!("{GLOBAL_PREFIX}{name}")
}

/// How `TEMP_TABLE_OR_VIEW_ALREADY_EXISTS` names an existing global temporary view `name`: bare,
/// as Spark's `GlobalTempViewManager.create` names the formatted name (lower case unless
/// `case_sensitive`; Spark 4.2.0 run: `createGlobalTempView("GV")` over `gv` names `` `gv` ``).
pub(crate) fn taken_global_name(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        quote(name)
    } else {
        quote(&krishiv_types::fold_name(name))
    }
}

/// Whose code a scan of a [`TempTable::Provider`] runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceCode {
    /// The engine's own: a script's result, a memory sink's rows.
    Engine,
    /// The program's that embeds the engine ([`crate::Session::register_batch_source`]), like a function in its
    /// registry: reading it needs no right.
    Embedder,
    /// A client's (a Python data source, [`crate::Session::put_source_provider`]): each read needs the right to
    /// run client code.
    Client,
}

/// A temporary table or view.
#[derive(Debug)]
pub(crate) enum TempTable {
    /// Batches in memory.
    Memory {
        columns: Vec<TableColumn>,
        table: Arc<MemoryTable>,
    },
    /// Any table provider under a hidden name: a row-level statement's target at the version the
    /// statement read, with its row id (`RowIdScan`).
    Provider {
        columns: Vec<TableColumn>,
        table: Arc<dyn TableProvider>,
        /// Whose code a scan runs: any but the engine's is refused in a session that runs built-in
        /// functions only.
        code: SourceCode,
    },
    /// A read by path, with the columns inferred when the view was created.
    Files {
        source: ReadSource,
        columns: Vec<TableColumn>,
        /// The columns are a permanent table's own, not inferred: reading
        /// it lists its files without inferring a schema, and a table with
        /// no files is empty.
        known: bool,
        /// An entry of the permanent catalog: only a reference to one takes read options of its
        /// own (`FROM t WITH (..)`); Spark drops them for a temporary view.
        permanent: bool,
        /// A permanent table's partition columns and registered partitions
        /// (`None` when they are not all at their default directories, so a
        /// listing under the root cannot read them as Spark does). Empty
        /// otherwise.
        partitions: Option<krishiv_exec::files::KnownPartitions>,
    },
    /// A view over a query: the unresolved plan and the output columns it
    /// had when it was created (renamed when the view declares aliases).
    /// Queries inline the plan as a subquery, so a view replaced while a
    /// query runs does not change what it reads, as for tables.
    ///
    /// A DataFrame view also owns the hidden names its snapshot pinned
    /// ([`pin_temp_tables`]): replacing or dropping the view removes the
    /// pins no other live view still owns. SQL views keep the unresolved
    /// query, follow the tables they read, and own no pins.
    View {
        plan: Arc<LogicalPlan>,
        columns: Vec<TableColumn>,
        /// The hidden names this view pinned, owned by this view.
        pins: Vec<String>,
        /// The query text of a view `CREATE TEMPORARY VIEW` made (`SHOW TABLE EXTENDED` prints it as
        /// `View Text`); `None` for a DataFrame view.
        text: Option<String>,
        /// What the frame that made a DataFrame view kept (its `Observation` handles): a query that
        /// inlines this entry runs its observed nodes, so it completes them. Part of the entry, so a
        /// query reads the handles of the definition it expanded, and they are published with it.
        keeps: ViewKeeps,
        /// What a SQL view bound when it was created; `None` for a DataFrame view, whose analyzed
        /// plan already holds its reads.
        binding: Option<Arc<ViewBinding>>,
        /// The view's `DEFAULT COLLATION` (`UTF8_BINARY` when it has none): the literals of its
        /// text take it, as for a permanent view ([`crate::store::ViewDef::collation`]).
        collation: krishiv_types::Collation,
    },
}

impl TempTable {
    /// A view `CREATE TEMPORARY VIEW` made over `plan`, with its query `text`: no pins, no keeps.
    /// The command adds its [`ViewBinding`] with [`Self::bound`].
    pub(crate) fn sql_view(
        plan: Arc<LogicalPlan>,
        columns: Vec<TableColumn>,
        text: Option<String>,
        collation: krishiv_types::Collation,
    ) -> Self {
        Self::View {
            plan,
            columns,
            pins: Vec::new(),
            text,
            keeps: ViewKeeps::default(),
            binding: None,
            collation,
        }
    }

    /// This view with the `binding` of its creation.
    pub(crate) fn bound(mut self, binding: Arc<ViewBinding>) -> Self {
        if let Self::View { binding: slot, .. } = &mut self {
            *slot = Some(binding);
        }
        self
    }
}

/// A keep-alive handle a frame holds (an `Observation`'s shared state, a sink).
pub(crate) type Keep = Arc<dyn std::any::Any + Send + Sync>;

/// [`TempTable::View::keeps`]: empty for a SQL view.
#[derive(Clone, Default)]
pub(crate) struct ViewKeeps(pub(crate) Vec<Keep>);

impl std::fmt::Debug for ViewKeeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ViewKeeps({})", self.0.len())
    }
}

/// The prefix of the hidden names snapshots pin tables under. No user
/// input spells them: [`expand_temp_views`] reports a read of one as a
/// missing table, and creating a temporary table or view with such a
/// name fails with `KRISHIV_RESERVED_TEMP_VIEW_NAME`, which names this
/// prefix. [`SessionCatalog::names`] hides them.
pub(crate) const HIDDEN_PREFIX: &str = "__krishiv_snapshot_";

/// Whether `name` is a hidden snapshot pin: it starts with
/// [`HIDDEN_PREFIX`], in any letter case.
pub(crate) fn is_hidden_name(name: &str) -> bool {
    name.get(..HIDDEN_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(HIDDEN_PREFIX))
}

/// What every [`global_key`] starts with.
const GLOBAL_PREFIX: &str = "\u{1}global_temp\u{1}";

/// Whether `name` is spelled like a [`global_key`], in any letter case (catalog keys are
/// lower-cased): no user-written name may be, or a local view could overwrite, read or drop a
/// global one without the global view's checks.
pub(crate) fn is_global_key(name: &str) -> bool {
    name.get(..GLOBAL_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(GLOBAL_PREFIX))
}

/// Whether a user may not name a local view `name`: a snapshot pin, a cache entry or a global key.
pub(crate) fn is_reserved_view_name(name: &str) -> bool {
    is_hidden_name(name) || is_cache_name(name) || is_global_key(name)
}

/// Whether a user may not create a temporary table or view `name`: a [reserved](is_reserved_view_name)
/// name, or a Python data source's derived one. The latter is kept apart because a source's own plan
/// reads its derived name, which view expansion refuses for the former.
pub(crate) fn is_unwritable_view_name(name: &str) -> bool {
    is_reserved_view_name(name) || crate::python_sources::is_python_source_name(name)
}

/// The temporary tables and views of a session, by lower-case name.
#[derive(Debug, Default)]
pub(crate) struct SessionCatalog {
    tables: RwLock<BTreeMap<String, (String, Arc<TempTable>)>>,
    /// The operations holding each Python data source's derived name, by lower-case name. The count
    /// and the entry in `tables` change under this lock, which is always taken before that one.
    sources: std::sync::Mutex<HashMap<String, usize>>,
    epoch: AtomicU64,
    /// The hidden copies frames hold of the temporary views they read ([`frozen_reads`]).
    frozen: std::sync::Mutex<Vec<std::sync::Weak<frozen_reads::FrozenEntry>>>,
    /// Hidden names handed out for snapshot pins (see [`SessionCatalog::put_with_pins`]).
    hidden: AtomicU64,
    /// The global temporary views and their pins: the principal's, shared by its sessions on
    /// this runtime. Every name [`is_shared_name`] accepts lives there, never in `tables`.
    global: Arc<GlobalViews>,
    /// The permanent tables, apart from the temporary views above: the
    /// runtime's, shared by all its sessions as Spark's `newSession()`
    /// shares the external catalog.
    pub(crate) store: Arc<InMemoryCatalogStore>,
    /// Where managed tables live (the runtime's).
    pub(crate) warehouse: Arc<Warehouse>,
    /// The current catalog (`USE system`; empty is `spark_catalog`), the session catalog's
    /// namespace bare table names resolve in (`USE`; empty is the default) and, when the current
    /// catalog is a declared one, its namespace as parts (`USE ice.db.inner`; empty is none),
    /// under one lock so a reader never sees half of a `USE`.
    position: RwLock<(String, String, Vec<String>)>,
    /// The entries `SET PATH` stored; `None` is the default path.
    path: RwLock<Option<Vec<crate::sql_path::Entry>>>,
    /// Held while a bulk load reads a temporary table and puts it again, so two appends to one
    /// table never drop each other's rows.
    pub(crate) temp_loads: tokio::sync::Mutex<()>,
}

/// What a query reads files for: a view (by lower-case name) or a read by
/// path.
#[derive(Debug, Clone, PartialEq)]
enum FilesKey {
    View(String),
    /// A permanent table, by `namespace.table`.
    Table(String),
    Read(ReadSource),
    /// A reference to a file table with read options of its own: the table's identity (and
    /// whether its columns are known) plus the files read with the merged options.
    Reference {
        key: String,
        known: bool,
        source: ReadSource,
    },
}

/// How a query opens the file tables of its scans.
#[derive(Debug, Clone)]
pub(crate) struct FileScans {
    /// The I/O the scans read through.
    pub(crate) io: IoContext,
    /// The query's configuration (split sizes, ...).
    pub(crate) config: Arc<Config>,
    /// The executor's drivers, for split planning.
    pub(crate) slots: u64,
    /// The executor's I/O runtime, which opens the file tables.
    pub(crate) runtime: tokio::runtime::Handle,
    /// The session's relation store, which holds the data of local relations.
    pub(crate) relations: Arc<krishiv_memory::RelationStore>,
    /// The session's memory pool (under the runtime's root and
    /// `krishiv.session.memoryLimit`): plan-time work that holds memory, the
    /// key counts, reserves from a child of it, since the query's own pool
    /// exists only once planning is done.
    pub(crate) memory: Arc<dyn krishiv_memory::MemoryPool>,
    /// The Lance tables the query reads.
    pub(crate) lance: Arc<crate::lance::LanceReads>,
    /// The query's JDBC loads: bound by the analyzer, scanned by the planner.
    #[cfg(feature = "jdbc")]
    pub(crate) jdbc: Arc<crate::jdbc_read::JdbcReads>,
}

impl FileScans {
    /// A lease on the entry of the local relation `l`: its own lease, else one
    /// found by hash in the session's store.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` naming the hash when the store does not hold it (a
    /// decoded plan run where its data is not): never an empty result.
    pub(crate) fn local_lease(
        &self,
        l: &krishiv_plan::LocalRelation,
    ) -> Result<krishiv_memory::RelationLease, KrishivError> {
        if let Some(lease) = l.lease() {
            return Ok(lease.clone());
        }
        let hash = l.relation().hash;
        self.relations.lease(&hash).ok_or_else(|| {
            InternalError {
                message: format!("the local relation {hash} is not in this session's store"),
            }
            .into()
        })
    }
}

/// A snapshot pinned by hidden name, and how many actions pinned it.
struct Pinned {
    table: Arc<dyn TableProvider>,
    /// What the snapshot was filled from.
    reads: Arc<[crate::events::ReadIdentity]>,
    actions: usize,
}

/// The session catalog as one query sees it: the catalog resolver and the
/// table providers of its scans.
pub(crate) struct QueryCatalog {
    session: Arc<SessionCatalog>,
    cache: Arc<RelationCache>,
    /// The cached snapshots this query's plan was rewritten to scan, by
    /// hidden name: held so a concurrent `CLEAR CACHE` cannot pull them out
    /// from under the query between substitution and planning. Counted:
    /// each action over the analysis pins and unpins (`SnapshotLease`).
    pinned: Mutex<HashMap<String, Pinned>>,
    files: Arc<FileReads>,
    /// The Delta tables of the query's scans, opened before planning.
    #[cfg_attr(
        not(feature = "delta"),
        expect(
            dead_code,
            reason = "read by the Delta reads of the `delta` feature only"
        )
    )]
    pub(crate) delta: Arc<crate::delta::DeltaReads>,
    pub(crate) scans: FileScans,
    /// Entries loaded by this query: a temporary entry or a table read bare under [`key_of`]
    /// the name it was written with, a permanent table also under `namespace.table` in lower case.
    loaded: Mutex<HashMap<String, Arc<TempTable>>>,
    /// The mean value bytes `ANALYZE ... FOR COLUMNS` stored (`avgLen`) of each permanent table this
    /// query loaded, by the keys of `loaded`: given to the table's file statistics when it is opened
    /// (design `0.4-MEM-EST` 4.5).
    widths: Mutex<HashMap<String, Vec<(String, f64)>>>,
    /// The reads scans that decide once bound to this query's plans (no rows, no reservation).
    bound_scans: Mutex<Vec<Arc<dyn krishiv_exec::BoundScan>>>,
    /// The file tables of the query's scans, opened before planning.
    opened: Mutex<Vec<(FilesKey, Arc<FileTable>)>>,
    /// The permanent tables' listings the result cache's key was built from, used by the run.
    listed: Mutex<Vec<(FilesKey, Arc<krishiv_exec::files::FileListing>)>>,
    /// The connector tables of the query's scans, opened before planning (IE-11d).
    connector_tables: Mutex<Vec<(ReadSource, Arc<krishiv_exec::connector::ConnectorTable>)>>,
    epoch: u64,
    /// The current namespace (`USE`) as this query sees it.
    namespace: Vec<String>,
    /// The current catalog (`USE system`) as this query sees it.
    catalog: String,
    /// The SQL path (`SET PATH`) as this query sees it.
    path: Vec<Vec<String>>,
    /// What the `system` tables read.
    system: crate::system::Sources,
    /// Which kinds of table the planned scans read: a `system.*` table, anything else. A query
    /// that read only `system.*` tables skips admission (`reads_only_system`).
    scanned: Scanned,
    /// The estimate of the query's optimized plan, kept for the admission request when the
    /// controller asked for one (`AdmissionController::uses_estimate`).
    estimate: Mutex<Option<crate::explain::Estimate>>,
}

/// The kinds of table a query's scans read (set when each scan's provider is resolved).
#[derive(Debug, Default)]
struct Scanned {
    system: std::sync::atomic::AtomicBool,
    other: std::sync::atomic::AtomicBool,
}

impl QueryCatalog {
    /// The Lance tables this query reads or writes.
    #[cfg(feature = "lance")]
    pub(crate) fn lance(&self) -> &crate::lance::LanceReads {
        &self.scans.lance
    }

    /// The query's SQL path snapshot.
    pub(crate) fn sql_path_snapshot(&self) -> Vec<Vec<String>> {
        self.path.clone()
    }

    /// The query's namespace snapshot.
    pub(crate) fn namespace(&self) -> &[String] {
        &self.namespace
    }
}

impl fmt::Debug for QueryCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryCatalog")
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

impl QueryCatalog {
    pub(crate) fn new(
        session: Arc<SessionCatalog>,
        cache: Arc<RelationCache>,
        files: Arc<FileReads>,
        delta: Arc<crate::delta::DeltaReads>,
        scans: FileScans,
        default_path: &str,
        system: crate::system::Sources,
    ) -> Self {
        let epoch = session.epoch();
        // One read of the position, so the snapshot never mixes two `USE`s.
        let (catalog, namespace) = session.position_parts();
        let path = session.sql_path_in(default_path, &catalog, &namespace);
        Self {
            session,
            cache,
            pinned: Mutex::new(HashMap::new()),
            files,
            delta,
            scans,
            loaded: Mutex::new(HashMap::new()),
            widths: Mutex::new(HashMap::new()),
            bound_scans: Mutex::new(Vec::new()),
            opened: Mutex::new(Vec::new()),
            listed: Mutex::new(Vec::new()),
            connector_tables: Mutex::new(Vec::new()),
            epoch,
            namespace,
            catalog,
            path,
            system,
            scanned: Scanned::default(),
            estimate: Mutex::new(None),
        }
    }

    /// Whether the planned scans and `plan`'s leaves read `system.*` tables and nothing else
    /// (`system::plan_reads_only_system`): such a query is never queued behind the load.
    pub(crate) fn reads_only_system(&self, plan: &krishiv_exec::physical::PhysicalPlan) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        (self.scanned.system.load(SeqCst) && !self.scanned.other.load(SeqCst))
            && crate::system::plan_reads_only_system(plan)
    }

    /// Keeps `estimate` for the query's admission request.
    pub(crate) fn set_estimate(&self, estimate: crate::explain::Estimate) {
        *self.estimate.lock().unwrap_or_else(PoisonError::into_inner) = Some(estimate);
    }

    /// The kept estimate, `None` when none was computed (unknown).
    pub(crate) fn estimate(&self) -> Option<crate::explain::Estimate> {
        self.estimate
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Keeps the snapshot `table` for this query's scans of the hidden `name`.
    pub(crate) fn pin_cached(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
        reads: Arc<[crate::events::ReadIdentity]>,
    ) {
        let mut pinned = self.pinned.lock().unwrap_or_else(PoisonError::into_inner);
        let actions = pinned.get(&name).map_or(0, |p| p.actions) + 1;
        pinned.insert(
            name,
            Pinned {
                table,
                reads,
                actions,
            },
        );
    }

    /// Lets go of one pin of the hidden `name` ([`Self::pin_cached`]); the
    /// last one drops the snapshot from this query's catalog.
    pub(crate) fn unpin_cached(&self, name: &str) {
        let mut pinned = self.pinned.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = pinned.get_mut(name) {
            slot.actions = slot.actions.saturating_sub(1);
            if slot.actions == 0 {
                pinned.remove(name);
            }
        }
    }

    /// The `_metadata` column `scan` can read (`input_file_name()` reads it): its file source's, none for a
    /// table that is no file source or a cached snapshot substituted after analysis (Spark's cached data has no
    /// file either). Iceberg and Delta scans are no `TempTable::Files`: none (a recorded divergence,
    /// `krishiv-plan` `analyzer/input_file.rs`).
    pub(crate) fn scan_file_metadata(&self, scan: &Scan) -> FileMetadata {
        let format = match &scan.source {
            ReadSource::Files { format, .. } => format.clone(),
            ReadSource::Table { name, .. } if !crate::system::is_system_table(name) => {
                match self.loaded_for(name).as_deref() {
                    Some(TempTable::Files {
                        source: ReadSource::Files { format, .. },
                        ..
                    }) => format.clone(),
                    _ => return FileMetadata::None,
                }
            }
            _ => return FileMetadata::None,
        };
        match file_metadata(&format) {
            // Its hidden columns name no file.
            FileMetadata::Lance => FileMetadata::None,
            kind => kind,
        }
    }

    /// The root of the Delta table `scan` reads, as [`crate::delta::DeltaReads::hadoop_root`] names it
    /// (`file:/..`): a read by path (`` delta.`p` ``, `format("delta")`) or a catalog table whose entry
    /// this query opened as a Delta read. `None`: not a Delta read (the hidden target of a row-level
    /// statement is a provider entry, so it is none). `Some(Err)`: a Delta read whose root cannot be
    /// resolved.
    #[cfg(feature = "delta")]
    pub(crate) fn delta_root(&self, scan: &Scan) -> Option<Result<String, KrishivError>> {
        let source = match &scan.source {
            source @ ReadSource::Files { .. } => source.clone(),
            ReadSource::Table { name, .. } => match self.loaded_for(name).as_deref() {
                Some(TempTable::Files { source, .. }) => source.clone(),
                _ => return None,
            },
            _ => return None,
        };
        crate::delta::is_delta(&source).then(|| self.delta.hadoop_root(&source))
    }

    /// The entry a scan of `name` (as the analyzer kept it) reads: a
    /// temporary view or table by its single part, a permanent table by
    /// `namespace.table`.
    fn loaded_for(&self, name: &[String]) -> Option<Arc<TempTable>> {
        self.entry_of(name).map(|(_, t)| t)
    }

    /// The key and entry a scan of `name` reads: `namespace.table` for a
    /// permanent table; else the bare name of a temporary entry (a temporary
    /// view or table is found by its bare name however the scan spells it).
    fn entry_of(&self, name: &[String]) -> Option<(String, Arc<TempTable>)> {
        let last = name.last()?;
        // A bare name is tried as written first: with `spark.sql.caseSensitive`, names that
        // differ in case are two entries.
        let qualified = (name.len() > 1).then(|| entry_key(name)).flatten();
        let written = qualified.iter().cloned().chain([last.clone()]);
        let folded = qualified
            .iter()
            .map(|k| krishiv_types::fold_name(k))
            .chain([krishiv_types::fold_name(last)]);
        written
            .chain(folded)
            .find_map(|key| self.loaded(&key).map(|t| (key, t)))
    }

    fn loaded(&self, name: &str) -> Option<Arc<TempTable>> {
        self.loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
    }

    /// Whether this query loaded a file view: its files are listed again
    /// by the next query, so an analysis that did must not be reused.
    pub(crate) fn loaded_file_views(&self) -> bool {
        self.loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .any(|t| matches!(&**t, TempTable::Files { .. }))
    }

    /// The reads by path of the temporary views this query loaded: a plan names such a view as a
    /// table, not the files it reads.
    pub(crate) fn loaded_view_files(&self) -> Vec<ReadSource> {
        self.loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter_map(|t| match &**t {
                TempTable::Files {
                    source,
                    permanent: false,
                    ..
                } => Some(source.clone()),
                _ => None,
            })
            .collect()
    }

    /// Whether this query loaded a table whose scan runs code that is not the engine's.
    pub(crate) fn loaded_user_code(&self) -> bool {
        self.loaded_code(|code| code != SourceCode::Engine)
    }

    /// Whether this query loaded a table whose scan runs a client's code.
    pub(crate) fn loaded_client_code(&self) -> bool {
        self.loaded_code(|code| code == SourceCode::Client)
    }

    fn loaded_code(&self, which: impl Fn(SourceCode) -> bool) -> bool {
        self.loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .any(|t| matches!(&**t, TempTable::Provider { code, .. } if which(*code)))
    }

    /// Whether a physical plan decided a scan against this catalog. Each
    /// plan binds its own scans and the list is never trimmed, so an
    /// analysis that holds some is not reused: a repeated action would
    /// grow the list for the life of the frame.
    pub(crate) fn has_bound_scans(&self) -> bool {
        !self
            .bound_scans
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    /// Whether this query listed the files of a scan, for the result cache's key or to open them. An
    /// analysis that did is not reused, whether it ran, was answered from the result cache or
    /// failed: the next run lists the files as they are then.
    pub(crate) fn has_listed_files(&self) -> bool {
        let listed = self.listed.lock().unwrap_or_else(PoisonError::into_inner);
        if !listed.is_empty() {
            return true;
        }
        drop(listed);
        let opened = self.opened.lock().unwrap_or_else(PoisonError::into_inner);
        !opened.is_empty()
    }

    /// Every file table opened for the query, in opening order.
    fn opened_tables(&self) -> Vec<(FilesKey, Arc<FileTable>)> {
        self.opened
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn opened(&self, key: &FilesKey) -> Option<Arc<FileTable>> {
        self.opened
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, t)| Arc::clone(t))
    }

    /// Takes the footers of the opened tables ([`FileTable::take_footers`]): this catalog lives as
    /// long as the frame it analyzed, and must not keep them.
    pub(crate) fn take_footers(&self) -> Vec<Arc<krishiv_io::MetadataPins>> {
        let tables = self.opened_tables();
        tables
            .iter()
            .filter_map(|(_, t)| t.take_footers())
            .collect()
    }

    /// The file table of `key`, opened by [`Self::open_files`].
    fn files_provider(&self, key: &FilesKey) -> Result<Arc<dyn TableProvider>, KrishivError> {
        match self.opened(key) {
            Some(t) => Ok(t as Arc<dyn TableProvider>),
            None => Err(InternalError {
                message: "a scan of files that was not opened before planning".to_owned(),
            }
            .into()),
        }
    }

    /// Whether any scan of `plan` reads a source that `is` accepts: every tree
    /// ([`PhysicalPlan::roots`]) and every node's inputs and subquery plans
    /// ([`PhysNode::children`]), not only the streaming pipeline.
    fn reads(&self, plan: &PhysicalPlan, is: impl Fn(&ReadSource) -> bool) -> bool {
        let mut stack: Vec<&PhysNode> = plan.roots().collect();
        while let Some(node) = stack.pop() {
            if let PhysNode::Scan(scan) = node {
                let found = match &scan.scan.source {
                    ReadSource::Table { name, .. } => self.loaded_for(name).is_some_and(
                        |t| matches!(&*t, TempTable::Files { source, .. } if is(source)),
                    ),
                    source => is(source),
                };
                if found {
                    return true;
                }
            }
            stack.extend(node.children());
        }
        false
    }

    /// The scan splits of one stage over `plan`: one [`TaskSpec`] per task
    /// of `tasks`, dealing the streaming pipeline's scans (or relation
    /// batches) in contiguous index ranges, deterministically.
    ///
    /// Only the scans of the probe or streaming pipeline are split: the
    /// build side of any join and the plans of scalar and `EXISTS`
    /// subqueries read whole (no entry), so a task joins its probe share
    /// against the full build and evaluates subqueries over full inputs.
    /// Splitting those would join `t_i` against only its build share or
    /// evaluate `(SELECT max(x) FROM u)` over part of `u`.
    ///
    /// The files are the opened listing (listed once, before planning);
    /// their partitions are planned here with `total_slots` worker slots,
    /// so the same listing and config give every task the same splits, and
    /// a retried task reads the same ones. A split carries a byte range,
    /// never row-group indices: the coordinator reads no footers. A scan
    /// without splits (a table without a relation lease, a row-level
    /// statement's target) gets no entry and needs a stage of one task.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no tasks, a task count past `u32`, or a scan
    /// whose files were not opened before planning;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a plan that reads Delta anywhere
    /// (a worker cannot open the session's snapshots), a range source or a
    /// shared plan across several tasks, and a scan it cannot split.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the distributed scheduler is the caller; unit tests cover it until then"
        )
    )]
    pub(crate) fn task_specs(
        &self,
        plan: &PhysicalPlan,
        tasks: usize,
        total_slots: u64,
    ) -> Result<Vec<TaskSpec>, KrishivError> {
        if tasks == 0 {
            return Err(InternalError {
                message: "a stage without tasks".to_owned(),
            }
            .into());
        }
        let partitions = u32::try_from(tasks).map_err(|_| InternalError {
            message: format!("a stage of {tasks} tasks"),
        })?;
        // The streaming pipeline's scans, in id order: the assignment is
        // deterministic. Builds and subquery plans read whole.
        let (mut scans, streams_range) = streaming_leaves(plan.root());
        // A `Range` source slices its rows over the task's own drivers and
        // has no split assignment yet: several tasks would each emit the
        // whole range. Until slices are assigned across tasks (a follow-up
        // of the distributed scheduler), such a stage is a single task.
        if streams_range && tasks > 1 {
            return Err(unsupported("a range source across several tasks"));
        }
        // Each task would run the shared plan again and read all its rows,
        // until shared plans lower to exchanges.
        if !plan.shared().is_empty() && tasks > 1 {
            return Err(unsupported("a shared plan across several tasks"));
        }
        scans.sort_by_key(|s| s.id);
        // A worker cannot open the session's Delta snapshots, so no stage
        // that reads Delta anywhere (a build side, a subquery or a shared
        // plan included, not only the streaming pipeline) leaves the driver.
        #[cfg(feature = "delta")]
        if self.reads(plan, crate::delta::is_delta) {
            return Err(unsupported("a Delta scan in a distributed stage"));
        }
        // Nor the session's Lance tables.
        if self.reads(plan, crate::lance::is_lance) {
            return Err(unsupported("a Lance scan in a distributed stage"));
        }
        // `partitions` already holds `tasks` as a `u32`: iterating it
        // cannot fail the conversion the `tasks` range would repeat.
        let mut specs: Vec<TaskSpec> = (0..partitions)
            .map(|partition| TaskSpec {
                partition,
                partitions,
                ..TaskSpec::whole()
            })
            .collect();
        for scan in scans {
            match self.scan_deal(scan, total_slots)? {
                Some(deal) => {
                    for (splits, spec) in deal.deal(tasks).into_iter().zip(specs.iter_mut()) {
                        spec.scans.insert(scan.id, splits);
                    }
                }
                // Without an entry each task would read the scan whole, and
                // its rows would come back once per task.
                None if tasks > 1 => {
                    return Err(unsupported("a scan without splits across several tasks"));
                }
                None => {}
            }
        }
        Ok(specs)
    }

    /// How the driver shares `scan` out over the tasks of its stage; `None`
    /// for a scan without splits, which one task reads whole.
    ///
    /// # Errors
    /// As [`Self::task_specs`], for the scan alone.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the distributed scheduler is the caller; unit tests cover it until then"
        )
    )]
    fn scan_deal(
        &self,
        scan: &ScanNode,
        total_slots: u64,
    ) -> Result<Option<ScanDeal>, KrishivError> {
        match &scan.scan.source {
            ReadSource::Table {
                time_travel,
                name,
                options,
            } => {
                let last = name.last().map_or("", String::as_str);
                // A declared catalog's table is opened on the driver with the session's
                // stores; a worker cannot open it yet (design P3-T067 PR-58b).
                if self.is_declared_scan(name, scan.scan.version) {
                    return Err(self.declared_refusal(name, " in a distributed stage"));
                }
                let Some(table) = self.loaded_for(name) else {
                    // A relation cache snapshot lives on the driver (design P3-T083
                    // §3.8): a memory snapshot is dealt as a memory table without a
                    // lease is (no assignment: a stage of one task reads it whole);
                    // a disk snapshot is a driver-local file no worker can open, so
                    // such a plan is refused, not failed as an internal error.
                    if crate::cache::is_cache_name(last) {
                        if self.cache.is_on_disk(last) {
                            return Err(unsupported(
                                "a scan of a disk-cached relation in a distributed stage",
                            ));
                        }
                        return Ok(None);
                    }
                    if let Some(e) = self.declared_read(name) {
                        return Err(e);
                    }
                    return Err(InternalError {
                        message: format!("the scanned table {last} was not loaded"),
                    }
                    .into());
                };
                match &*table {
                    TempTable::Memory { table, .. } => {
                        if let Some(lease) = table.relation_lease() {
                            return Ok(Some(ScanDeal::Batches {
                                relation: lease.reference(),
                                batches: lease.batches(),
                            }));
                        }
                    }
                    TempTable::Files {
                        source,
                        known,
                        permanent,
                        ..
                    } => {
                        let key = if options.is_empty() && time_travel.is_none() {
                            FilesKey::View(krishiv_types::fold_name(last))
                        } else {
                            // The key `open_files` and the provider build: the entry's own.
                            reference_key(
                                self.entry_of(name)
                                    .map_or_else(|| krishiv_types::fold_name(last), |(k, _)| k),
                                *known,
                                *permanent,
                                source,
                                options,
                                time_travel.as_ref(),
                            )
                            .0
                        };
                        let table = self.opened(&key).ok_or_else(|| InternalError {
                            message: "a scan of files that was not opened before planning"
                                .to_owned(),
                        })?;
                        return Ok(Some(self.file_splits(&table, total_slots)));
                    }
                    // A row-level target plans its own splits through its scan.
                    TempTable::Provider { .. } => {}
                    TempTable::View { .. } => {
                        return Err(InternalError {
                            message: "a scan of a temporary view that was not inlined".to_owned(),
                        }
                        .into());
                    }
                }
            }
            source @ ReadSource::Files { .. } => {
                #[cfg(feature = "jdbc")]
                if is_jdbc(source) {
                    return Err(unsupported("distributed JDBC scan"));
                }
                let key = FilesKey::Read(source.clone());
                let table = self.opened(&key).ok_or_else(|| InternalError {
                    message: "a scan of files that was not opened before planning".to_owned(),
                })?;
                return Ok(Some(self.file_splits(&table, total_slots)));
            }
            ReadSource::Local(l) => {
                // The batches live in the session's store; the splits name
                // them by hash. A relation the store lost is an engine
                // bug, never an empty scan.
                let lease = self.scans.local_lease(l)?;
                return Ok(Some(ScanDeal::Batches {
                    relation: lease.reference(),
                    batches: lease.batches(),
                }));
            }
            _ => {
                return Err(unsupported("this scan"));
            }
        }
        Ok(None)
    }

    /// The file splits of an opened file table: the listed files with
    /// their versions, planned with `total_slots` worker slots.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the distributed scheduler is the caller; unit tests cover it until then"
        )
    )]
    fn file_splits(&self, table: &FileTable, total_slots: u64) -> ScanDeal {
        let config = SplitConfig::from_config(&self.scans.config, total_slots);
        let format = table.format();
        let options = table.options();
        let files: Vec<SplitFileRef> = table
            .files()
            .iter()
            .map(SplitFileRef::from_file_ref)
            .collect();
        let partitions = plan_file_partitions(&config, &files, |f| {
            format.capabilities(&options).is_splittable(f.path.as_ref())
        });
        ScanDeal::Files { files, partitions }
    }
}

/// Aborts its task when dropped.
struct AbortGuard<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortGuard<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Runs `work` as a task of `runtime` and waits for it; dropping the
/// returned future aborts the task.
pub(crate) async fn run_on<T: Send + 'static>(
    runtime: &tokio::runtime::Handle,
    work: impl Future<Output = Result<T, KrishivError>> + Send + 'static,
) -> Result<T, KrishivError> {
    let mut guard = AbortGuard(runtime.spawn(work));
    match (&mut guard.0).await {
        Ok(result) => result,
        Err(e) => Err(KrishivError::from(InternalError {
            message: format!("opening a table's files ended without a result: {e}"),
        })),
    }
}

/// The scans of the streaming pipeline of `root`: those a task splits.
/// Joins contribute only their probe side and nodes only their streaming
/// input; subquery plans and join builds read whole (no entry), so tasks
/// join probe shares against full builds and evaluate subqueries over full
/// inputs.
fn streaming_leaves(root: &PhysNode) -> (Vec<&krishiv_exec::physical::ScanNode>, bool) {
    #[derive(Default)]
    struct Leaves<'a> {
        scans: Vec<&'a krishiv_exec::physical::ScanNode>,
        range: bool,
    }
    fn go<'a>(node: &'a PhysNode, out: &mut Leaves<'a>) {
        match node {
            PhysNode::Scan(scan) => out.scans.push(scan),
            PhysNode::OneRow
            | PhysNode::SharedRead { .. }
            | PhysNode::LoopRef { .. }
            | PhysNode::ExchangeSource { .. }
            | PhysNode::StreamExchangeSource { .. }
            | PhysNode::UnmatchedBuild(_)
            // An incremental plan's stream nodes run in krishiv-stream, never as split batch tasks (batch
            // instantiation refuses them), so they add no split leaves.
            | PhysNode::StreamDeltaScan(_)
            | PhysNode::StreamDeltaJoin(_)
            | PhysNode::StreamMatchJoin(_)
            | PhysNode::StreamSymmetricJoin(_)
            | PhysNode::StreamDedup(_)
            | PhysNode::StreamLimit(_)
            | PhysNode::StreamTopN(_)
            | PhysNode::StreamWindow(_)
            | PhysNode::StreamIncAggregate(_)
            | PhysNode::StreamDistinct(_)
            | PhysNode::StreamRecomputeGroups(_)
            | PhysNode::StreamSource(_) => {}
            PhysNode::UnionLoop {
                anchor, recursive, ..
            } => {
                go(anchor, out);
                go(recursive, out);
            }
            PhysNode::Range(_) => out.range = true,
            PhysNode::Filter { input, .. }
            | PhysNode::Project { input, .. }
            | PhysNode::ReplicateRows { input, .. }
            | PhysNode::Sample { input, .. }
            | PhysNode::CollectMetrics { input, .. }
            | PhysNode::Generate { input, .. }
            | PhysNode::Expand { input, .. }
            | PhysNode::Limit { input, .. }
            | PhysNode::Tail { input, .. }
            | PhysNode::Sort { input, .. }
            | PhysNode::TopN { input, .. }
            | PhysNode::LateFetch { input, .. }
            | PhysNode::Window { input, .. }
            | PhysNode::WindowGroupLimit { input, .. }
            | PhysNode::Aggregate { input, .. }
            | PhysNode::PythonEval { input, .. }
            | PhysNode::PythonMap { input, .. }
            | PhysNode::PythonGroupMap { input, .. }
            | PhysNode::PythonCoGroupMap { input, .. }
            | PhysNode::PythonUdtf { input, .. }
            | PhysNode::PythonAggregate { input, .. }
            | PhysNode::WriteFiles { input, .. }
            | PhysNode::TableWrite { input, .. } => go(input, out),
            PhysNode::Exchange(e) => go(&e.input, out),
            PhysNode::StreamExchange(e) => go(&e.input, out),
            PhysNode::StreamLookupJoin(j) => go(&j.input, out),
            PhysNode::HashJoin(join) => go(&join.probe, out),
            PhysNode::SortMergeJoin(join) => go(&join.probe, out),
            PhysNode::NestedLoopJoin(join) => go(&join.probe, out),
            PhysNode::Union { inputs } => {
                for input in inputs {
                    go(input, out);
                }
            }
        }
    }
    let mut out = Leaves::default();
    go(root, &mut out);
    (out.scans, out.range)
}

/// The table `name`: the one this query already loaded, so every spelling
/// of a name binds one table even if another thread replaces it meanwhile,
/// else the session's.
fn resolve(
    loaded: &Mutex<HashMap<String, Arc<TempTable>>>,
    session: &SessionCatalog,
    name: &str,
    form: NameForm,
) -> Option<Arc<TempTable>> {
    let first = loaded
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(key_of(name, form.case_sensitive).as_ref())
        .cloned();
    match first {
        Some(t) if !form.case_sensitive || session.get(name, true).is_some() => Some(t),
        _ => session.get(name, form.case_sensitive),
    }
}

/// The key a query loads an entry under, from a scan's name, as spelled there: a single
/// part is a temporary entry (or a permanent table found by its bare name);
/// `namespace.table` (a leading catalog part dropped) a permanent table.
fn entry_key(name: &[String]) -> Option<String> {
    match name {
        [] => None,
        [one] => Some(one.clone()),
        [.., namespace, table] => Some(format!("{namespace}.{table}")),
    }
}

impl QueryCatalog {
    /// `meta` with the change feed's columns when the query reads this catalog table as a
    /// feed (`table_changes`, or `readChangeFeed` on a table read; recorded before Bind):
    /// the table's columns, then `_change_type`, `_commit_version`, `_commit_timestamp`.
    #[cfg(feature = "delta")]
    async fn feed_meta(&self, mut meta: TableMeta) -> Result<TableMeta, KrishivError> {
        let Some(options) = self.delta.feed_reads.options(
            meta.ident.namespace.first().map(String::as_str),
            &meta.ident.name,
        ) else {
            return Ok(meta);
        };
        // As `load_stored` keys it: the identifier is lower case unless case-sensitive.
        let key = format!(
            "{}.{}",
            meta.ident.namespace.first().map_or("", String::as_str),
            meta.ident.name
        );
        let entry = self.loaded(&key);
        let Some(TempTable::Files {
            source,
            known,
            permanent,
            ..
        }) = entry.as_deref()
        else {
            return Err(unsupported("a change data feed read of this table"));
        };
        let (_, effective) = reference_key(key.clone(), *known, *permanent, source, &options, None);
        // Only a catalog table over a Delta log has a feed; its options are checked here
        // (`readChangeFeed`'s value) as the read will be.
        if !crate::delta::is_delta(&effective) {
            // Without a range this is a reader option Spark ignores, not `table_changes`.
            if !crate::delta::names_change_range(options.keys()) {
                return Ok(meta);
            }
            return Err(unsupported(&format!(
                "a change data feed read of {key}, which is not a Delta table"
            )));
        }
        // The feed itself is opened before planning (`open_files`), where its errors pass
        // as they are: here, inside Bind, any error would be hidden as a catalog failure.
        // Its columns there must be these (`DeltaReads::open_scanned`).
        let column = |name: &str, data_type| TableColumn {
            name: name.to_owned(),
            data_type,
            nullable: true,
            char_varchar: None,
        };
        meta.columns.extend([
            column("_change_type", krishiv_types::DataType::String),
            column("_commit_version", krishiv_types::DataType::Long),
            column("_commit_timestamp", krishiv_types::DataType::Timestamp),
        ]);
        meta.file_metadata = FileMetadata::None;
        Ok(meta)
    }

    /// The permanent table `id` as a read of its files with the columns it
    /// was created with (analysis infers nothing and reads no files), or
    /// `None` when the store has no such table. The table is kept for the
    /// query under `namespace.table`, and under its bare name when the
    /// query wrote it bare.
    fn load_stored(&self, id: &TableIdent, form: NameForm) -> Option<TableMeta> {
        let namespace = id.namespace.first()?;
        let (namespace, name) = if form.case_sensitive {
            (namespace.clone(), id.name.clone())
        } else {
            (
                krishiv_types::fold_name(namespace),
                krishiv_types::fold_name(&id.name),
            )
        };
        let table = self.session.store.table(&namespace, &name)?;
        if table.view.is_some() {
            return None; // views are expanded before analysis
        }
        let columns: Vec<TableColumn> = table
            .columns
            .iter()
            .map(|c| TableColumn {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                char_varchar: c.char_varchar.clone(),
            })
            .collect();
        let entry = Arc::new(TempTable::Files {
            source: table_source(&table),
            columns: columns.clone(),
            known: true,
            permanent: true,
            partitions: file_tables::known_partitions(&table),
        });
        let widths: Vec<(String, f64)> = table
            .column_stats
            .iter()
            .filter_map(|(c, s)| Some((c.clone(), s.avg_col_len.parse::<f64>().ok()?)))
            .collect();
        // The names are as `entry_key` reads them off the scan: lower case unless case-sensitive.
        let qualified = format!("{namespace}.{name}");
        {
            let mut stored = self.widths.lock().unwrap_or_else(PoisonError::into_inner);
            stored.insert(qualified.clone(), widths.clone());
            if !form.qualified {
                stored.insert(key_of(&name, form.case_sensitive).into_owned(), widths);
            }
        }
        let mut loaded = self.loaded.lock().unwrap_or_else(PoisonError::into_inner);
        loaded.insert(qualified, Arc::clone(&entry));
        if !form.qualified {
            loaded.insert(key_of(&name, form.case_sensitive).into_owned(), entry);
        }
        Some(TableMeta {
            ident: TableIdent {
                catalog: CATALOG.to_owned(),
                namespace: vec![namespace],
                name,
            },
            columns,
            version: None,
            kind: TableKind::Table,
            file_metadata: file_metadata(&table.provider),
            column_comments: table
                .columns
                .iter()
                .filter_map(|c| Some((c.name.clone(), c.comment.clone()?)))
                .collect(),
        })
    }
}

pub(super) fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

impl Catalog for QueryCatalog {
    fn name(&self) -> &str {
        CATALOG
    }

    fn epoch(&self) -> u64 {
        self.epoch
    }

    fn single_part_namespace(&self) -> bool {
        true
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        _: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            // `information_schema.<view>`: rows built from the store, listed as `SHOW TABLES` does.
            if let [namespace] = id.namespace.as_slice()
                && namespace.eq_ignore_ascii_case(crate::information_schema::NAMESPACE)
                && crate::information_schema::is_view(&id.name)
                && let Some(source) = &self.system.information
                && let Some((columns, table)) = source.provider(&id.name).await?
            {
                let name = krishiv_types::fold_name(&id.name);
                self.loaded
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(
                        format!("{}.{name}", crate::information_schema::NAMESPACE),
                        Arc::new(TempTable::Memory {
                            columns: columns.clone(),
                            table,
                        }),
                    );
                return Ok(Some(TableMeta {
                    ident: TableIdent {
                        catalog: CATALOG.to_owned(),
                        namespace: vec![crate::information_schema::NAMESPACE.to_owned()],
                        name,
                    },
                    columns,
                    version: None,
                    kind: TableKind::Table,
                    file_metadata: FileMetadata::None,
                    column_comments: BTreeMap::new(),
                }));
            }
            // Temporary views resolve for unqualified names only: Spark
            // finds `v` but not `default.v` or `spark_catalog.default.v`.
            // A temporary table that shadows a stored one is analyzed under this namespace (below),
            // so a plan resolved from it names it again here.
            let marked = id.namespace == [krishiv_plan::SHADOWING_TEMPORARY_NAMESPACE];
            let found = if form.qualified && !marked {
                None
            } else {
                resolve(&self.loaded, &self.session, &id.name, form)
            };
            let Some(table) = found else {
                if form.temporary_only {
                    return Ok(None);
                }
                let meta = self.load_stored(id, form);
                #[cfg(feature = "lance")]
                let meta = match meta {
                    Some(meta) => Some(self.manifest_meta(meta).await?),
                    None => None,
                };
                #[cfg(feature = "delta")]
                let meta = match meta {
                    Some(meta) => Some(self.feed_meta(meta).await?),
                    None => None,
                };
                return Ok(meta);
            };
            #[cfg(feature = "delta")]
            // Without a range the options are ignored by a source that is not Delta, as Spark does.
            if self
                .delta
                .feed_reads
                .options(None, &id.name)
                .is_some_and(|options| {
                    crate::delta::names_change_range(options.keys())
                        || matches!(
                            &*table,
                            TempTable::Files {
                                source: ReadSource::Files { format, .. },
                                ..
                            } if format.eq_ignore_ascii_case("delta")
                        )
                })
            {
                // A permanent table an earlier lookup of this query cached under its bare name.
                if matches!(
                    &*table,
                    TempTable::Files {
                        permanent: true,
                        ..
                    }
                ) && let Some(meta) = self.load_stored(id, form)
                {
                    return Ok(Some(self.feed_meta(meta).await?));
                }
                return Err(unsupported(
                    "a change data feed read of a temporary table or view",
                ));
            }
            let (columns, kind) = match &*table {
                TempTable::Memory { columns, .. }
                | TempTable::Files { columns, .. }
                | TempTable::Provider { columns, .. } => (columns.clone(), TableKind::Table),
                TempTable::View { columns, .. } => (columns.clone(), TableKind::View),
            };
            let file_metadata = match &*table {
                TempTable::Files {
                    source: ReadSource::Files { format, .. },
                    ..
                } => file_metadata(format),
                _ => FileMetadata::None,
            };
            let name = krishiv_types::fold_name(&id.name);
            self.loaded
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key_of(&id.name, form.case_sensitive).into_owned(), table);
            // The name in a plan is what tells two tables apart (for their scans and for the
            // relation cache), so a temporary table may not share a stored table's.
            let stored = key_of(&id.name, form.case_sensitive);
            let shadows = self.session.store.table(NAMESPACE, &stored).is_some();
            let namespace = if marked || shadows {
                krishiv_plan::SHADOWING_TEMPORARY_NAMESPACE
            } else {
                NAMESPACE
            };
            Ok(Some(TableMeta {
                ident: TableIdent {
                    catalog: CATALOG.to_owned(),
                    namespace: vec![namespace.to_owned()],
                    name,
                },
                columns,
                version: None,
                kind,
                file_metadata,
                column_comments: BTreeMap::new(),
            }))
        })
    }
}

/// The resolver of one query: the session catalog, `system` and the declared catalogs.
#[derive(Debug)]
pub(crate) struct QueryCatalogs(pub(crate) Arc<QueryCatalog>);

impl CatalogResolver for QueryCatalogs {
    fn current_catalog(&self) -> &str {
        &self.0.catalog
    }

    fn current_namespace(&self) -> &[String] {
        &self.0.namespace
    }

    fn sql_path(&self) -> Vec<Vec<String>> {
        self.0.path.clone()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn Catalog>> {
        if crate::system::is_system(name) {
            return Some(Arc::new(self.0.system_catalog()));
        }
        if name.eq_ignore_ascii_case(CATALOG) {
            return Some(Arc::clone(&self.0) as Arc<dyn Catalog>);
        }
        // A declared catalog the principal sees (design P3-T067 §2.3, §2.4); a hidden one is
        // absent, exactly as an undeclared name.
        self.0.system.catalogs.catalog(name)
    }

    fn epoch(&self) -> u64 {
        0
    }
}

#[cfg(feature = "jdbc")]
impl QueryCatalog {
    /// The provider of a JDBC read, described by this query's analysis.
    fn jdbc_provider(&self, source: &ReadSource) -> Result<Arc<dyn TableProvider>, KrishivError> {
        match self.scans.jdbc.provider(source) {
            Some(table) => Ok(table),
            None => Err(InternalError {
                message: "a JDBC scan was planned before its table was described".to_owned(),
            }
            .into()),
        }
    }
}

impl TableProviderResolver for QueryCatalog {
    fn bind_scan(
        &self,
        bound: Arc<dyn krishiv_exec::BoundScan>,
    ) -> Result<krishiv_exec::BoundScanId, KrishivError> {
        let mut list = self.bound_scans.lock().map_err(|_| InternalError {
            message: "a poisoned bound-scan list".to_owned(),
        })?;
        let id = u32::try_from(list.len()).map_err(|_| InternalError {
            message: "too many bound scans".to_owned(),
        })?;
        list.push(bound);
        Ok(krishiv_exec::BoundScanId(id))
    }

    fn bound_scan(
        &self,
        id: krishiv_exec::BoundScanId,
    ) -> Result<Arc<dyn krishiv_exec::BoundScan>, KrishivError> {
        let list = self.bound_scans.lock().map_err(|_| InternalError {
            message: "a poisoned bound-scan list".to_owned(),
        })?;
        list.get(id.0 as usize).cloned().ok_or_else(|| {
            InternalError {
                message: format!("no bound scan {}", id.0),
            }
            .into()
        })
    }

    fn provider(&self, scan: &Scan) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let kind = match &scan.source {
            ReadSource::Table { name, .. } if crate::system::is_system_table(name) => {
                &self.scanned.system
            }
            _ => &self.scanned.other,
        };
        kind.store(true, std::sync::atomic::Ordering::SeqCst);
        // A declared catalog's table, opened before planning (`open_declared`).
        if let ReadSource::Table { name, .. } = &scan.source
            && let Some(provider) = self.declared_provider(name, scan.version)
        {
            return Ok(provider);
        }
        match &scan.source {
            ReadSource::Table { name, .. } if crate::system::is_system_table(name) => {
                let table = name.last().map_or("", String::as_str);
                crate::system::provider(table, &self.system)?
                    .map(|t| t as Arc<dyn TableProvider>)
                    .ok_or_else(|| {
                        InternalError {
                            message: format!("the system table {table} does not exist"),
                        }
                        .into()
                    })
            }
            ReadSource::Table {
                time_travel,
                name,
                options,
            } => {
                let last = name.last().map_or("", String::as_str);
                // Analysis loaded every table a scan names.
                let Some(table) = self.loaded_for(name) else {
                    // ...except a cached snapshot substituted after
                    // analysis, which reads the relation cache instead.
                    let pinned = self
                        .pinned
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get(last)
                        .map(|p| Arc::clone(&p.table));
                    if let Some(cached) = pinned.or_else(|| self.cache.table(last)) {
                        return Ok(cached);
                    }
                    if let Some(e) = self.declared_read(name) {
                        return Err(e);
                    }
                    return Err(InternalError {
                        message: format!("the scanned table {last} was not loaded"),
                    }
                    .into());
                };
                match &*table {
                    TempTable::Memory { table, .. } => {
                        Ok(Arc::clone(table) as Arc<dyn TableProvider>)
                    }
                    TempTable::Provider { table, .. } => Ok(Arc::clone(table)),
                    TempTable::Files {
                        known,
                        permanent,
                        source,
                        ..
                    } => {
                        let key = self
                            .entry_of(name)
                            .map_or_else(|| krishiv_types::fold_name(last), |(k, _)| k);
                        // The source `file_scans` opened: a permanent table's
                        // reference options are merged in, and for a cloud
                        // path they are part of the store's key.
                        let (key, effective) = reference_key(
                            key,
                            *known,
                            *permanent,
                            source,
                            options,
                            time_travel.as_ref(),
                        );
                        #[cfg(feature = "delta")]
                        if crate::delta::is_delta(&effective) {
                            return self.delta.provider(&effective);
                        }
                        if crate::lance::is_lance(&effective) {
                            return self.scans.lance.provider(&effective);
                        }
                        #[cfg(feature = "jdbc")]
                        if is_jdbc(&effective) {
                            return self.jdbc_provider(&effective);
                        }
                        #[cfg(not(any(feature = "delta", feature = "jdbc")))]
                        let _ = effective;
                        self.files_provider(&key)
                    }
                    // Views are inlined as subqueries before analysis, so
                    // no scan ever reads one.
                    TempTable::View { .. } => Err(InternalError {
                        message: "a scan of a temporary view that was not inlined".to_owned(),
                    }
                    .into()),
                }
            }
            #[cfg(feature = "delta")]
            source @ ReadSource::Files { .. } if crate::delta::is_delta(source) => {
                self.delta.provider(source)
            }
            source @ ReadSource::Files { .. } if crate::lance::is_lance(source) => {
                self.scans.lance.provider(source)
            }
            #[cfg(feature = "jdbc")]
            source if is_jdbc(source) => self.jdbc_provider(source),
            source @ ReadSource::Files { .. } => {
                self.files_provider(&FilesKey::Read(source.clone()))
            }
            ReadSource::Local(l) => {
                let lease = self.scans.local_lease(l)?;
                Ok(Arc::new(krishiv_exec::planner::MemoryTable::from_lease(
                    Arc::clone(l.schema()),
                    l.rows(),
                    lease,
                )))
            }
            source @ ReadSource::Connector { .. } => self.connector_provider(source),
            _ => Err(unsupported("this scan")),
        }
    }
}

/// Inlines the temporary views `plan` reads: a read of a view (a
/// single-part name with no options, not shadowed by a `WITH` definition)
/// becomes the view's plan as a subquery named for the view, with the
/// columns the view had when it was created. Tables, file views and reads
/// by path are left for the analyzer, as are reads a `WITH` definition
/// shadows (definitions shadow tables, as in Spark).
///
/// Views over views inline recursively; a view reading itself (through
/// `OR REPLACE`) is an error, as the engine has no recursive views.
///
/// # Errors
/// `INTERNAL_ERROR` for a view that reads itself.
#[cfg(test)]
pub(crate) fn expand_temp_views(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let expansion = expand_views(catalog, plan, case_sensitive, None)?;
    match expansion.deferred {
        Some(e) => Err(e),
        None => Ok(expansion.plan),
    }
}

/// What expanding a permanent view needs: its SQL is parsed again with the session's parser options.
pub(crate) struct StoredViews<'a> {
    pub(crate) parser: krishiv_sql::ParserOptions,
    /// Whether `session.v` and `system.session.v` in the query's own text, or in a temporary
    /// function's body, name the temporary view `v` (Spark 4.2 on). Never inside a stored view's
    /// text or a stored function's body, which must not read the reader's temporary views.
    pub(crate) session_qualifier: bool,
    pub(crate) next_source: &'a dyn Fn() -> krishiv_plan::SourceId,
    /// The current namespace as the query snapshot saw it: bare names resolve here, whatever `USE` does later.
    pub(crate) namespace: String,
    /// The SQL path as the query snapshot saw it: a bare name belongs to the first of its schemas that has it.
    pub(crate) path: Vec<Vec<String>>,
    /// `spark.sql.legacy.viewSchemaBindingMode` of the query's snapshot: views read by their schema binding mode.
    pub(crate) binding_enabled: bool,
    /// Whether the current catalog was another than `spark_catalog` (`system` or a declared one) as
    /// the query snapshot saw it.
    pub(crate) outside_session: bool,
    /// `spark.sql.legacy.ctePrecedencePolicy` in the query's snapshot. A stored view's text resolves its own
    /// `WITH`s under the policy captured with the view, never this one (review r4 Y1): unless both are
    /// `CORRECTED` they are inlined in the text alone before it is expanded
    /// (`krishiv_plan::analyzer::inline_view_ctes`), so the reader's pass over the whole plan finds none of
    /// them (review r3 M2) and a definer view's query is trusted by identity as built (review r2 R2).
    pub(crate) cte_precedence: krishiv_plan::analyzer::CtePrecedencePolicy,
    /// Qualifies the bare routine calls of an expression written in a namespace under a frozen path
    /// (`None` when nothing changed): the calls of a stored view's query resolve where the view was
    /// created, not where it is read.
    pub(crate) qualify: Option<&'a QualifyCalls<'a>>,
    /// As [`Self::qualify`], for the name of a table function a stored view's query calls (review
    /// r6 R6-1): the qualified name, its parts joined by `TABLE_FUNCTION_NAME_SEP`.
    pub(crate) qualify_table: Option<&'a QualifyTableCall<'a>>,
    /// The plan expanded is the body of a stored function (its namespace is the expansion's
    /// `namespace`): its own calls, scalar and table ones at every level, resolve through the
    /// function's frozen path or namespace as [`Self::qualify`] qualifies them for a body, never
    /// through the reader's session (review r7 R7-1; Spark v4.2.0 `Analyzer.scala` lines 260-270).
    pub(crate) stored_body: bool,
    /// The metric views of declared catalogs the query found (`None` in a SQL function's body).
    pub(crate) declared: Option<DeclaredViews>,
    /// Whether a name is that of a file format, so that ``format.`path` `` can be a direct read of
    /// files (`None` where no declared view is expanded).
    pub(crate) file_format: Option<&'a dyn Fn(&str) -> bool>,
    /// The declared catalogs, whose `lance_match`, `lance_match_phrase` and `lance_multi_match` a
    /// view may call; none inside a function's body.
    #[cfg(feature = "lance")]
    pub(crate) search_catalogs: &'a [String],
}

/// See [`StoredViews::qualify`]: the expression, the namespace it was written in, the path frozen with it and
/// the rule of the text it is in (a stored function's body, an invoker or a definer view's text).
pub(crate) type QualifyCalls<'a> = dyn Fn(&Arc<Expr>, &str, &[Vec<String>], crate::sql_functions::CallRule<'_>) -> Option<Arc<Expr>>
    + 'a;

/// See [`StoredViews::qualify_table`]: the table function's name as written, the namespace it was
/// written in, the path frozen with it and the rule of the text it is in.
pub(crate) type QualifyTableCall<'a> =
    dyn Fn(&str, &str, &[Vec<String>], crate::sql_functions::CallRule<'_>) -> Option<String> + 'a;

/// [`expand_temp_views`], and with `stored` also the permanent views of the catalog store: a read of one becomes
/// its query as a subquery, with its bare table names resolved in the namespace the view was created in.
///
/// # Errors
/// As [`expand_temp_views`]; `INTERNAL_ERROR` for a stored view whose text no longer parses as a query.
pub(crate) fn expand_views(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    stored: Option<&StoredViews<'_>>,
) -> Result<Expansion, KrishivError> {
    expand_views_in(catalog, plan, case_sensitive, stored, None, None)
}

/// [`expand_views`] for `plan` written inside `namespace`: its bare table names belong to that namespace, never
/// to a temporary view (the body of a stored function), resolved through `view_path` when it has one.
pub(crate) fn expand_views_in(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    stored: Option<&StoredViews<'_>>,
    namespace: Option<String>,
    view_path: Option<Vec<Vec<String>>>,
) -> Result<Expansion, KrishivError> {
    let mut expander = Expander::new(catalog, case_sensitive, stored, namespace, view_path);
    let plan = expander.go(Arc::clone(plan), &mut Vec::new())?;
    Ok(expander.finish(plan))
}

/// A `SQL SECURITY DEFINER` view the expansion inlined (P3-T062 §2.4): its query reads with its
/// definer's rights. The reader is asked only about the view itself (among
/// [`Expansion::reads`]); the session asks [`Self::reads`] and analyzes [`Self::query`] as the
/// definer, then has the reader's analysis skip what that very node reads
/// (`AnalysisContext::definer_texts`: trusted by node identity, review B1).
#[derive(Debug, Clone)]
pub(crate) struct DefinerRead {
    /// The view's name parts (`spark_catalog`, namespace, name).
    pub(crate) name: Vec<String>,
    /// Whose rights read its query.
    pub(crate) definer: String,
    /// Its query, the views it reads inlined; `None` until inlined.
    pub(crate) query: Option<Arc<LogicalPlan>>,
    /// The catalog-store lookups of its text (not those of a definer view inside it), in order.
    pub(crate) reads: Vec<ReadCandidate>,
    /// Its entry among [`Expansion::views`].
    pub(crate) view: usize,
    /// The namespace current when it was created (`ViewDef::namespace`): its text is analyzed there.
    pub(crate) namespace: String,
    /// The SQL path frozen with it (`ViewDef::path`).
    pub(crate) path: Vec<Vec<String>>,
    /// The functions it bound when created or last altered (`ViewDef::functions`; empty for one
    /// stored without, so every stored call it reaches must be its definer's).
    pub(crate) bound: crate::store::BoundFunctions,
    /// The stored views its text inlines (not those inside a definer view in it), each checked
    /// against [`Self::bound`] and asked about its own reads as its owner (review r10 M10).
    pub(crate) views: Vec<ReachedView>,
}

/// A table-like name the expansion looked up in the catalog store, in plan order. The analyzer never
/// sees an inlined permanent view, so the session asks the policy about every candidate itself, as the
/// analyzer asks about a table: the name as written and folded first (whether or not it exists), then,
/// for a permanent view, the view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadCandidate {
    /// The name parts as the plan spells them.
    pub(crate) written: Vec<String>,
    /// The namespace and name the catalog stores, when the name is a permanent view.
    pub(crate) view: Option<(String, String)>,
    /// The metric view of a declared catalog the name is.
    pub(crate) declared: Option<TableIdent>,
    /// Whether the catalog says [`Self::declared`] exists but does not show it to the caller.
    pub(crate) withheld: bool,
}

/// What [`expand_views`] found besides the expanded plan.
pub(crate) struct Expansion {
    pub(crate) plan: Arc<LogicalPlan>,
    /// The catalog-store lookups, in plan order, without repeats.
    pub(crate) reads: Vec<ReadCandidate>,
    /// A failure inside a stored view's text (it no longer parses, reads itself, ...). It is raised only
    /// after the reads are authorized, so a principal who may not read the view never sees its text's errors.
    pub(crate) deferred: Option<KrishivError>,
    /// Whether [`Self::deferred`] arose inside a `SQL SECURITY DEFINER` view's text.
    pub(crate) deferred_in_definer: bool,
    /// The stored views inlined, inner views before the views that read them: their schema binding is checked
    /// against their analyzed queries (`view_schema::check_read`).
    pub(crate) stored_reads: Vec<crate::view_schema::StoredRead>,
    /// The views inlined, for the lineage side table (`AnalyzedPlan::views`, located once analyzed).
    pub(crate) views: Vec<krishiv_plan::analyzer::views::ViewExpansion>,
    /// The metric views inlined, which have no entry in [`Self::views`] (for `AnalyzedPlan::view_reads`).
    pub(crate) metrics: Vec<krishiv_plan::analyzer::views::MetricSource>,
    /// The `SQL SECURITY DEFINER` views inlined, outer views first.
    pub(crate) definers: Vec<DefinerRead>,
    /// What the temporary views inlined kept ([`TempTable::View::keeps`]), from the entries expanded.
    pub(crate) keeps: Vec<Keep>,
    /// Every stored view inlined, at any depth (review r10 M10).
    pub(crate) reached: Vec<ReachedView>,
    /// The inlined query of each temporary view read (`AnalysisContext::temp_view_texts`).
    pub(crate) temp_texts: Vec<Arc<LogicalPlan>>,
    /// The inlined source of each metric view of a declared catalog read: nothing of the reading
    /// session resolves in it, as in a stored view's text (`AnalysisContext::stored_view_texts`).
    pub(crate) source_texts: Vec<Arc<LogicalPlan>>,
    /// The inlined query of each temporary view read that has a default collation of its own,
    /// with it (beside the stored views', [`crate::view_schema::StoredRead::collation`]).
    pub(crate) temp_collations: Vec<(krishiv_types::Collation, Arc<LogicalPlan>)>,
}

/// Whether `source` reads a relational table over JDBC, not files.
#[cfg(feature = "jdbc")]
fn is_jdbc(source: &ReadSource) -> bool {
    matches!(source, ReadSource::Files { format, .. } if crate::jdbc_write::handles(format))
}

/// Whether `a` and `b` name the same view: exactly when `case_sensitive`,
/// else ignoring ASCII case, as the session catalog stores names.
fn same_name(a: &str, b: &str, case_sensitive: bool) -> bool {
    a == b || !case_sensitive && a.eq_ignore_ascii_case(b)
}

/// A name as Spark quotes it in errors: `` `name` ``.
fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// A SQL path as Spark quotes it in `searchPath`: `[`a`.`b`, `c`]`.
pub(crate) fn render_search_path(path: &[Vec<String>]) -> String {
    let entries: Vec<String> = path.iter().map(|e| quote_parts(e)).collect();
    format!("[{}]", entries.join(", "))
}

fn quote_parts(parts: &[String]) -> String {
    parts.iter().map(|p| quote(p)).collect::<Vec<_>>().join(".")
}

/// Spark's search path, as analysis reports it for a missing table.
///
/// The last entry is the current namespace, as `USE` left it.
pub(crate) fn search_path_in(namespace: &str) -> String {
    format!(
        "[`system`.`builtin`, `system`.`session`, `{CATALOG}`.`{}`]",
        namespace.replace('`', "``")
    )
}

/// `name` rejected as a temporary table or view name: it starts with the
/// reserved snapshot prefix ([`HIDDEN_PREFIX`]) or the cache prefix
/// ([`CACHE_PREFIX`](crate::cache::CACHE_PREFIX)), in any letter case. The
/// `KRISHIV_RESERVED_TEMP_VIEW_NAME` error names the matched prefix in its
/// `prefix` parameter.
pub(crate) fn reserved_temp_view_name(name: &str) -> KrishivError {
    let prefix = if is_cache_name(name) {
        crate::cache::CACHE_PREFIX
    } else if crate::python_sources::is_python_source_name(name) {
        crate::python_sources::PYTHON_SOURCE_PREFIX
    } else {
        HIDDEN_PREFIX
    };
    KrishivReservedTempViewName {
        relation_name: quote(name),
        prefix: format!("`{prefix}`"),
    }
    .into()
}

#[cfg(test)]
mod tests;

mod expand;
use expand::*;
pub(crate) use expand::{DeclaredViews, ReachedView};
