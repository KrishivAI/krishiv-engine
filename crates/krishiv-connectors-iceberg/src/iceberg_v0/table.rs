// SPDX-License-Identifier: Apache-2.0
//! An Iceberg table loaded from its metadata file through Krishiv's I/O: its
//! schema, `inspect` tables, the snapshot a read sees and its scan plan
//! (P3-T026; commits are T027).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::TryStreamExt;
use iceberg::TableIdent;
use iceberg::spec::{Snapshot, SnapshotReference, TableMetadata};
use iceberg::table::Table;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_plan::{Canonical, Pin, TableVersion, WriteBranchRequest};
use krishiv_types::StructType;

use super::append::WRITE_METADATA_PATH;
use super::commit::{CommitClock, CommitTable};
use super::data_file::OBJECT_STORE_ENABLED;
use super::encrypted_file::decryption_failed;
use super::metastore_commit::MetastoreCommit;
use super::rest_commit::RestCommitTable;
use super::scan;
use super::storage::{Registered, StorageRegistration, from_iceberg};
use super::table_keys::TableKeys;
use super::types::spark_schema;
use crate::plan::deletes::DeleteIndex;
use crate::plan::rest_filter::SnapshotNames;
use crate::plan::{
    KeyMetadata, ManifestFilter, PruneOptions, ReadDialect, ReadRequest, ScanPlan, TableSnapshot,
    VersionSpec, WriterMetrics, choose_write_branch,
};
use crate::pointer_store::PointerStore;
use crate::rest_commit::RestCommitTransport;
use crate::rest_plan::PlanRequest;
use krishiv_common::config::{
    CATALOG_MAX_METADATA_BYTES, Config, ConfigValue, ICEBERG_MANIFEST_CACHE_BYTES,
};

/// `krishiv.catalog.maxMetadataBytes`'s default (256 MiB).
const DEFAULT_MAX_METADATA_BYTES: u64 = 256 << 20;
/// The default of `krishiv.iceberg.manifestCache.bytes`.
const DEFAULT_MANIFEST_CACHE_BYTES: u64 = 64 << 20;
use krishiv_io::PushdownExpr;

/// `krishiv.catalog.maxMetadataBytes` of `config`, else its default.
pub(super) fn max_metadata_bytes(config: &Config) -> u64 {
    config
        .get(&CATALOG_MAX_METADATA_BYTES)
        .and_then(ConfigValue::as_size)
        .unwrap_or(DEFAULT_MAX_METADATA_BYTES)
}

/// An Iceberg table's metadata document as a catalog returned it (the
/// `metadata` of an Iceberg REST `loadTable` response), parsed: its schema and
/// snapshots are known before any file of the table is read.
#[derive(Clone)]
pub struct IcebergMetadata(Arc<TableMetadata>);

impl fmt::Debug for IcebergMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergMetadata")
            .field("table_uuid", &self.0.uuid())
            .field("current_snapshot", &self.current_snapshot_id())
            .finish_non_exhaustive()
    }
}

/// What one read of a table resolved to ([`IcebergMetadata::resolve_read`]).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IcebergRead {
    /// The snapshot and the schema the read sees.
    pub snapshot: TableSnapshot,
    /// The name the pin is kept under: `main` in any spelling is the current version, and a tag, an
    /// id and a timestamp of one snapshot share its name.
    pub canonical: Canonical,
    /// The state the read holds, with a schema id only when the read's schema is not the snapshot's
    /// own; `None` for a table without a snapshot.
    pub pin: Option<Pin>,
}

impl IcebergRead {
    /// The version that opens exactly this state again.
    #[must_use]
    pub fn version(&self) -> VersionSpec {
        self.pin.map_or(VersionSpec::Current, pinned_version)
    }
}

/// The version of the pin `pin`: its snapshot, with the pin's schema when it names one.
#[must_use]
pub fn pinned_version(pin: Pin) -> VersionSpec {
    let TableVersion(snapshot_id) = pin.version;
    match pin.schema_id {
        Some(schema_id) => VersionSpec::IdWithSchema {
            snapshot_id,
            schema_id,
        },
        None => VersionSpec::Id(snapshot_id),
    }
}

/// The pin of `snapshot`, a state of the table `metadata` describes; `None` without a snapshot.
fn pin_of(metadata: &TableMetadata, snapshot: &TableSnapshot) -> Option<Pin> {
    let id = snapshot.snapshot_id?;
    // A snapshot that records no schema id is pinned with the schema resolved now:
    // the current schema may have moved when the pin is opened again.
    let recorded = metadata.snapshot_by_id(id).and_then(|s| s.schema_id());
    Some(Pin {
        version: TableVersion(id),
        schema_id: (recorded != Some(snapshot.schema_id)).then_some(snapshot.schema_id),
    })
}

/// The newest table format this build reads (iceberg-rust parses 1 to 3).
const NEWEST_FORMAT: i64 = 3;

/// `UNSUPPORTED_FEATURE` for a metadata document of a format version newer than [`NEWEST_FORMAT`] (Spark 4.2 with
/// Iceberg 1.12 can create a v4 table), naming the version; any other document passes.
fn refuse_newer_format(doc: &serde_json::Value) -> Result<(), KrishivError> {
    match doc
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
    {
        Some(v) if v > NEWEST_FORMAT => Err(KrishivUnsupportedFeature {
            feature: format!(
                "Iceberg table format version {v} (this build reads versions 1 to {NEWEST_FORMAT})"
            ),
        }
        .into()),
        _ => Ok(()),
    }
}

impl IcebergMetadata {
    pub(crate) fn document(&self) -> &TableMetadata {
        &self.0
    }

    /// The metadata document `value` (Iceberg's table metadata JSON, format 1 to 3).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` naming iceberg-rust's message for a document it cannot
    /// parse or that breaks the spec.
    pub fn from_json(value: serde_json::Value) -> Result<Self, KrishivError> {
        refuse_newer_format(&value)?;
        serde_json::from_value::<TableMetadata>(value)
            .map(|m| Self(Arc::new(m)))
            .map_err(|e| {
                krishiv_common::error::InternalError {
                    message: format!("Iceberg table metadata that does not parse: {e}"),
                }
                .into()
            })
    }

    /// The snapshot `version` reads and its schema, as [`IcebergTable::snapshot`]. The document
    /// alone opens no key, so an encrypted snapshot
    /// comes without its key, and [`TableSnapshot::encrypted`] tells.
    ///
    /// # Errors
    /// As [`IcebergTable::snapshot`].
    pub fn snapshot(&self, version: &VersionSpec) -> Result<TableSnapshot, KrishivError> {
        scan::table_snapshot(&self.0, version, |_| Ok(None))
    }

    /// The version a read asks for by its name, clause and options; `None` when the name's
    /// selector makes it no table (`plan/version.rs`).
    ///
    /// # Errors
    /// Iceberg's message for a request that contradicts itself or names a missing ref;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a combination whose answer is not known.
    pub fn read_version(
        &self,
        dialect: ReadDialect,
        request: &ReadRequest,
    ) -> Result<Option<VersionSpec>, KrishivError> {
        scan::read_version(&self.0, dialect, request)
    }

    /// The snapshot `version` reads, with the name and the pin a query keeps of it.
    ///
    /// # Errors
    /// As [`IcebergTable::snapshot`].
    pub fn resolve_read(&self, version: &VersionSpec) -> Result<IcebergRead, KrishivError> {
        let snapshot = self.snapshot(version)?;
        let pin = pin_of(&self.0, &snapshot);
        let canonical = match (version, snapshot.snapshot_id) {
            (VersionSpec::Current, _) | (_, None) => Canonical::Current,
            (VersionSpec::Branch(name) | VersionSpec::Ref(name), _) if name == "main" => {
                Canonical::Current
            }
            (VersionSpec::Branch(name), _) => Canonical::Branch(name.clone()),
            (VersionSpec::Ref(name), _) if self.is_branch(name)? => Canonical::Branch(name.clone()),
            (_, Some(id)) => Canonical::Snapshot(id),
        };
        Ok(IcebergRead {
            snapshot,
            canonical,
            pin,
        })
    }

    /// The snapshot a write to the branch `name` starts from: the branch's head, or the current
    /// snapshot when the table has no such branch, which the write then makes. Its canonical name
    /// is the branch either way (`main` is the table itself).
    ///
    /// # Errors
    /// Iceberg's message when `name` is a tag; otherwise as [`IcebergTable::snapshot`].
    pub fn resolve_write_branch(&self, name: &str) -> Result<IcebergRead, KrishivError> {
        if name == super::append::MAIN_BRANCH {
            return self.resolve_read(&VersionSpec::Current);
        }
        match scan::snapshot_refs(&self.0)?.get(name) {
            Some(r) if r.is_branch() => self.resolve_read(&VersionSpec::Branch(name.to_owned())),
            Some(_) => Err(super::append::tag_target(name)),
            None => Ok(IcebergRead {
                canonical: Canonical::Branch(name.to_owned()),
                ..self.resolve_read(&VersionSpec::Current)?
            }),
        }
    }

    /// The branch a write commits to, `named` being the branch in the table's name; `None` is the
    /// table itself.
    ///
    /// # Errors
    /// Iceberg's message for places that contradict each other; `KRISHIV_UNSUPPORTED_FEATURE` for a
    /// staged write (`spark.wap.id`).
    pub fn write_branch(
        &self,
        dialect: ReadDialect,
        named: Option<&str>,
        request: &WriteBranchRequest,
    ) -> Result<Option<String>, KrishivError> {
        choose_write_branch(dialect, named, request, wap_enabled(&self.0))
    }

    /// The version a read that selects none uses when the session sets `spark.wap.branch` to
    /// `name`: that reference when the table has `write.wap.enabled` and holds it (a tag counts, as
    /// in Iceberg's `SparkReadConf.branch`), otherwise the current version.
    ///
    /// # Errors
    /// When the table's references cannot be read.
    pub fn session_branch_version(&self, name: &str) -> Result<VersionSpec, KrishivError> {
        if follows_session_branch(&self.0, name)? {
            Ok(VersionSpec::Branch(name.to_owned()))
        } else {
            Ok(VersionSpec::Current)
        }
    }

    /// What to ask a catalog that plans the scans of `read`, before a filter and columns are added: with the
    /// names of the schema recorded with the snapshot, and nothing named when none is recorded. This differs
    /// from Java, which reads a branch in the table's current schema: the catalog's current schema can be
    /// newer than the one this table was loaded with, and the snapshot's never changes.
    #[must_use]
    pub fn plan_request(&self, read: &TableSnapshot) -> PlanRequest {
        let recorded = read
            .snapshot_id
            .and_then(|id| self.0.snapshot_by_id(id)?.schema_id())
            .and_then(|id| self.0.schema_by_id(id));
        match (self.0.schema_by_id(read.schema_id), recorded) {
            (Some(read), Some(recorded)) => PlanRequest::with_names(
                SnapshotNames::new(scan::named_fields(read), scan::named_fields(recorded)),
                &scan::schema_fields(recorded),
            ),
            _ => PlanRequest::default(),
        }
    }

    /// Whether `name` is a branch of the table (and not a tag or nothing).
    fn is_branch(&self, name: &str) -> Result<bool, KrishivError> {
        Ok(scan::snapshot_refs(&self.0)?
            .get(name)
            .is_some_and(SnapshotReference::is_branch))
    }

    /// The current snapshot's id; `None` for a table without one.
    #[must_use]
    pub fn current_snapshot_id(&self) -> Option<i64> {
        self.0.current_snapshot_id()
    }

    /// The table's root location (`location`).
    #[must_use]
    pub fn location(&self) -> &str {
        self.0.location()
    }

    /// The table's UUID; `None` when the metadata has the nil one, which names no table.
    #[must_use]
    pub fn table_uuid(&self) -> Option<String> {
        let uuid = self.0.uuid();
        (!uuid.is_nil()).then(|| uuid.to_string())
    }

    /// The directories a write puts files in that the table's properties set (`write.metadata.path`, and for data
    /// files the first of `write.data.path`, `write.object-storage.path` when object storage layout is on, and
    /// `write.folder-storage.path`); a directory no property sets is under [`location`](Self::location).
    #[must_use]
    pub fn write_paths(&self) -> Vec<&str> {
        let properties = self.0.properties();
        let get = |key: &str| properties.get(key).map(String::as_str);
        let object_store =
            get(OBJECT_STORE_ENABLED).is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let data = get("write.data.path")
            .or_else(|| get("write.object-storage.path").filter(|_| object_store))
            .or_else(|| get("write.folder-storage.path"));
        data.into_iter().chain(get(WRITE_METADATA_PATH)).collect()
    }
}

/// An Iceberg table's metadata, read through a [`StorageRegistration`].
pub struct IcebergTable {
    pub(super) table: Table,
    /// The I/O and path placement data files are read through.
    pub(super) registered: Registered,
    /// The catalog parse limit on each metadata file, manifest list and
    /// manifest (`krishiv.catalog.maxMetadataBytes`).
    pub(super) max_metadata_bytes: u64,
    /// `krishiv.iceberg.manifestCache.bytes` (0: no manifest cache).
    pub(super) manifest_cache_bytes: u64,
    /// The catalog's commit endpoint, when the table was loaded through one
    /// that can commit: providers opened over it accept appends.
    pub(super) committer: Option<Arc<dyn CommitTable>>,
    /// The clock maintenance procedures read instead of the I/O runtime's: a
    /// test replaying a recorded run sets the run's time.
    pub(super) clock: Option<Arc<dyn CommitClock>>,
    /// The key metadata of each encrypted snapshot's manifest list, by snapshot
    /// id. Empty: no table with an encryption key opens yet.
    pub(super) list_keys: Arc<BTreeMap<i64, KeyMetadata>>,
    /// The key service of an encrypted table, which its writes need.
    pub(super) keys: Option<Arc<TableKeys>>,
}

impl fmt::Debug for IcebergTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergTable")
            .field("identifier", self.table.identifier())
            .field("metadata_location", &self.table.metadata_location())
            .finish_non_exhaustive()
    }
}

/// What a maintenance procedure works through: the commit endpoint, the file access, the clock.
pub(crate) type MaintenanceParts = (
    Arc<dyn CommitTable>,
    iceberg::io::FileIO,
    Arc<dyn CommitClock>,
);

/// Whether `spark.wap.*` applies to writes to the table (`write.wap.enabled`).
fn wap_enabled(metadata: &TableMetadata) -> bool {
    metadata
        .properties()
        .get("write.wap.enabled")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// Whether a read that selects no version reads the reference `name`, the session's
/// `spark.wap.branch`: the table has `write.wap.enabled` and holds it.
fn follows_session_branch(metadata: &TableMetadata, name: &str) -> Result<bool, KrishivError> {
    Ok(wap_enabled(metadata) && scan::snapshot_refs(metadata)?.contains_key(name))
}

impl IcebergTable {
    /// The table's UUID; `None` when the metadata has the nil one, which names no table.
    #[must_use]
    pub fn table_uuid(&self) -> Option<String> {
        let uuid = self.table.metadata().uuid();
        (!uuid.is_nil()).then(|| uuid.to_string())
    }

    /// The pin a query keeps of `snapshot`, which [`Self::snapshot`] returned; `None` without a
    /// snapshot. It names the schema when that is not the snapshot's own, as
    /// [`IcebergMetadata::resolve_read`]'s does.
    #[must_use]
    pub fn pin(&self, snapshot: &TableSnapshot) -> Option<Pin> {
        pin_of(self.table.metadata(), snapshot)
    }

    /// Whether a read that selects no version reads `name`, the session's `spark.wap.branch`: see
    /// [`IcebergMetadata::session_branch_version`].
    ///
    /// # Errors
    /// As [`IcebergMetadata::session_branch_version`].
    pub fn session_branch(&self, name: &str) -> Result<bool, KrishivError> {
        follows_session_branch(self.table.metadata(), name)
    }

    /// The branch a write to the table, named without one, commits to: see
    /// [`IcebergMetadata::write_branch`].
    ///
    /// # Errors
    /// As [`IcebergMetadata::write_branch`].
    pub fn write_branch(
        &self,
        dialect: ReadDialect,
        request: &WriteBranchRequest,
    ) -> Result<Option<String>, KrishivError> {
        choose_write_branch(dialect, None, request, wap_enabled(self.table.metadata()))
    }

    /// The table whose metadata file is `metadata_location`, named `namespace.name`.
    /// The file and every manifest read later go through `storage`. The
    /// default configuration's limits apply ([`Self::load_with_config`]).
    ///
    /// # Errors
    /// As [`Self::load_with_config`].
    pub async fn load(
        storage: &StorageRegistration,
        metadata_location: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Self, KrishivError> {
        Self::load_with_config(storage, metadata_location, namespace, name, &Config::new()).await
    }

    /// As [`Self::load`], with the catalog parse limit of `config`
    /// (`krishiv.catalog.maxMetadataBytes`) on the metadata file and, later, on
    /// every manifest list and manifest a plan reads.
    ///
    /// # Errors
    /// The I/O error of the read (its Krishiv class kept);
    /// `KRISHIV_CATALOG_LIMIT_EXCEEDED` for a metadata file over the limit; an
    /// internal error naming iceberg-rust's message for metadata it cannot parse.
    pub async fn load_with_config(
        storage: &StorageRegistration,
        metadata_location: &str,
        namespace: &str,
        name: &str,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        let max_metadata_bytes = max_metadata_bytes(config);
        let file_io = storage.file_io();
        let size = file_io
            .new_input(metadata_location)
            .map_err(from_iceberg)?
            .metadata()
            .await
            .map_err(from_iceberg)?
            .size;
        scan::check_size("metadata file", metadata_location, size, max_metadata_bytes)?;
        let metadata = match TableMetadata::read_from(&file_io, metadata_location).await {
            Ok(m) => m,
            Err(e) => {
                // The spec makes a reader refuse a format version it does not know, and says which.
                if let Ok(input) = file_io.new_input(metadata_location)
                    && let Ok(bytes) = input.read().await
                    && let Ok(doc) = serde_json::from_slice::<serde_json::Value>(&bytes)
                {
                    refuse_newer_format(&doc)?;
                }
                return Err(from_iceberg(e));
            }
        };
        let ident = TableIdent::from_strs([namespace, name]).map_err(from_iceberg)?;
        Self::build(
            storage,
            file_io,
            Arc::new(metadata),
            metadata_location,
            ident,
            config,
            None,
        )
    }

    /// The table whose metadata a catalog returned (`metadata`, read from its
    /// `metadata_location` by the catalog, as Java's REST catalog takes it from
    /// the `loadTable` response), named `namespace.name`; no metadata file is
    /// read here. Manifests read later go through `storage` under the parse
    /// limit of `config`, as for [`Self::load_with_config`].
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a namespace or name iceberg-rust refuses, or a
    /// registration that is gone.
    pub fn from_metadata(
        storage: &StorageRegistration,
        metadata: &IcebergMetadata,
        metadata_location: &str,
        namespace: &[String],
        name: &str,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        let ident = TableIdent::from_strs(
            namespace
                .iter()
                .map(String::as_str)
                .chain(std::iter::once(name)),
        )
        .map_err(from_iceberg)?;
        Self::build(
            storage,
            storage.file_io(),
            Arc::clone(&metadata.0),
            metadata_location,
            ident,
            config,
            None,
        )
    }

    /// The table over `metadata`, read through `file_io` (resolved by the
    /// registration's name on first use; a `FileIO` that already read through it
    /// keeps working after the registration is dropped).
    fn build(
        storage: &StorageRegistration,
        file_io: iceberg::io::FileIO,
        metadata: Arc<TableMetadata>,
        metadata_location: &str,
        ident: TableIdent,
        config: &Config,
        keys: Option<Arc<TableKeys>>,
    ) -> Result<Self, KrishivError> {
        let manifest_cache_bytes = config
            .get(&ICEBERG_MANIFEST_CACHE_BYTES)
            .and_then(ConfigValue::as_size)
            .unwrap_or(DEFAULT_MANIFEST_CACHE_BYTES);
        let mut builder = Table::builder()
            .metadata(metadata)
            .metadata_location(metadata_location)
            .identifier(ident)
            .file_io(file_io)
            .runtime(storage.runtime()?)
            .readonly(true);
        // iceberg-rust opens no encrypted table without its key service.
        if let Some(keys) = &keys {
            builder = builder.kms_client(keys.service());
        }
        let table = builder.build().map_err(from_iceberg)?;
        let registered = storage.registered()?;
        Ok(Self {
            table,
            registered,
            max_metadata_bytes: max_metadata_bytes(config),
            manifest_cache_bytes,
            committer: None,
            clock: None,
            list_keys: Arc::default(),
            keys,
        })
    }

    /// The encrypted table over `metadata`, with its key service and the key
    /// metadata of each snapshot's manifest list.
    #[cfg(test)]
    pub(super) fn encrypted(
        storage: &StorageRegistration,
        metadata: TableMetadata,
        metadata_location: &str,
        keys: Arc<TableKeys>,
        list_keys: BTreeMap<i64, KeyMetadata>,
    ) -> Result<Self, KrishivError> {
        let ident = TableIdent::from_strs(["db", "t"]).map_err(from_iceberg)?;
        let table = Self::build(
            storage,
            storage.file_io(),
            Arc::new(metadata),
            metadata_location,
            ident,
            &Config::new(),
            Some(keys),
        )?;
        Ok(Self {
            list_keys: Arc::new(list_keys),
            ..table
        })
    }

    /// The same table committing through `committer`: providers opened over
    /// it declare `BATCH_WRITE` and append ([`super::sink`]).
    #[must_use]
    pub(crate) fn with_committer(mut self, committer: Arc<dyn CommitTable>) -> Self {
        self.committer = Some(committer);
        self
    }

    /// The same table (storage, limits, committer, clock) over `metadata`, a newer load of it
    /// (the MV sink's incremental MERGE plans the head it resolves against, `mv_delta.rs`).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the storage's I/O runtime is gone or iceberg-rust refuses the
    /// table.
    pub(crate) fn at_metadata(&self, metadata: TableMetadata) -> Result<Self, KrishivError> {
        let handle = self
            .registered
            .io
            .scheduler()
            .runtime()
            .cloned()
            .ok_or_else(|| {
                KrishivError::from(krishiv_common::error::InternalError {
                    message: "iceberg-rust needs the I/O scheduler's runtime; this scheduler has \
                              none"
                        .to_owned(),
                })
            })?;
        let runtime = {
            let _entered = handle.enter();
            iceberg::Runtime::try_current().map_err(from_iceberg)?
        };
        let mut builder = Table::builder()
            .metadata(metadata)
            .identifier(self.table.identifier().clone())
            .file_io(self.table.file_io().clone())
            .runtime(runtime)
            .readonly(true);
        if let Some(location) = self.table.metadata_location() {
            builder = builder.metadata_location(location);
        }
        if let Some(keys) = &self.keys {
            builder = builder.kms_client(keys.service());
        }
        Ok(Self {
            table: builder.build().map_err(from_iceberg)?,
            registered: self.registered.clone(),
            max_metadata_bytes: self.max_metadata_bytes,
            manifest_cache_bytes: self.manifest_cache_bytes,
            committer: self.committer.clone(),
            clock: self.clock.clone(),
            list_keys: Arc::clone(&self.list_keys),
            keys: self.keys.clone(),
        })
    }

    /// The same table with maintenance procedures reading `clock`.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: Arc<dyn CommitClock>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// The same table committing through an Iceberg REST catalog's commit
    /// endpoint (`transport`, [`crate::rest_commit`]): providers opened over
    /// it at the current version declare `BATCH_WRITE`, `TRUNCATE`,
    /// `OVERWRITE_BY_FILTER` and `OVERWRITE_DYNAMIC` and offer copy-on-write
    /// row-level changes; each commit is the spec's `CommitTableRequest` for
    /// this table's identifier, its answers mapped as design note §7.2 says.
    #[must_use]
    pub fn with_rest_commit(self, transport: Arc<dyn RestCommitTransport>) -> Self {
        let ident = self.table.identifier().clone();
        self.with_committer(Arc::new(RestCommitTable::new(transport, ident)))
    }

    /// The same table committing through a metastore catalog's pointer (`store`,
    /// [`crate::pointer_store`]; design note `0.4-hms-glue.md` §3): each commit reads the
    /// metadata file the pointer names, writes the next one itself and asks the store to move
    /// the pointer, so providers opened over it write as over [`Self::with_rest_commit`].
    #[must_use]
    pub fn with_pointer_store(self, store: Arc<dyn PointerStore>) -> Self {
        let commit = MetastoreCommit::new(
            store,
            self.table.file_io().clone(),
            self.registered.clone(),
            self.max_metadata_bytes,
        );
        self.with_committer(Arc::new(commit))
    }

    /// What a maintenance procedure commits and deletes through: the catalog's commit endpoint,
    /// the table's file access and the commit clock (`make_clock` builds it from the I/O
    /// registration).
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` when the table has no commit endpoint (a read-only catalog
    /// table or a table at an older version); the clock's failure.
    pub(crate) fn maintenance_parts(
        &self,
        make_clock: fn(&Registered) -> Result<Arc<dyn CommitClock>, KrishivError>,
    ) -> Result<MaintenanceParts, KrishivError> {
        let committer = self.committer.clone().ok_or_else(|| {
            KrishivError::from(KrishivUnsupportedFeature {
                feature: format!(
                    "an Iceberg procedure on {}: the catalog serves it read-only",
                    self.table.identifier().name()
                ),
            })
        })?;
        Ok((
            committer,
            self.table.file_io().clone(),
            match &self.clock {
                Some(clock) => Arc::clone(clock),
                None => make_clock(&self.registered)?,
            },
        ))
    }

    /// Every object under the directory `location` (a table location or a path below it), at any
    /// depth, as `(uri, last-modified in ms, key relative to `location`)`; the URI is `location`
    /// with the key appended, so it keeps the scheme and authority the table was registered with.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a location no store serves; the listing's failure.
    pub(crate) async fn list_under(
        &self,
        location: &str,
    ) -> Result<Vec<(String, i64, String)>, KrishivError> {
        list_under(&self.registered, location).await
    }

    /// `krishiv.catalog.maxMetadataBytes`, the parse limit on what a procedure reads.
    pub(crate) fn max_metadata_bytes(&self) -> u64 {
        self.max_metadata_bytes
    }

    /// The current schema as Spark's Iceberg integration shows it.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a column type Spark refuses (see
    /// `iceberg_v0::types`).
    pub fn schema(&self) -> Result<StructType, KrishivError> {
        spark_schema(self.table.metadata().current_schema())
    }

    /// The offset the push-ingest stream `stream` has committed to this table, read from the
    /// loaded metadata; `None` when the table holds no mark of it.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the stream's table property is no offset.
    pub fn ingest_mark(&self, stream: &str) -> Result<Option<i64>, KrishivError> {
        super::append::held_ingest_mark(self.table.metadata(), stream)
    }

    /// The snapshot `version` reads and the schema it reads with (see
    /// [`crate::plan::VersionSpec`] for the rules and Iceberg's error texts).
    ///
    /// # Errors
    /// An unknown snapshot id, ref or a timestamp before the first snapshot, with
    /// Iceberg's message; `KRISHIV_UNSUPPORTED_FEATURE` for a column type Spark
    /// refuses; `KRISHIV_ICEBERG_DECRYPTION_FAILED` for an encrypted snapshot whose
    /// key this table does not have.
    pub fn snapshot(&self, version: &VersionSpec) -> Result<TableSnapshot, KrishivError> {
        scan::table_snapshot(self.table.metadata(), version, |s| {
            Ok(self.list_key(s)?.cloned())
        })
    }

    /// The key metadata of `snapshot`'s manifest list (`None`: a plain list).
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_DECRYPTION_FAILED` for an encrypted list whose key this
    /// table does not have.
    pub(super) fn list_key(
        &self,
        snapshot: &Snapshot,
    ) -> Result<Option<&KeyMetadata>, KrishivError> {
        let key = self.list_keys.get(&snapshot.snapshot_id());
        if key.is_none() && snapshot.encryption_key_id().is_some() {
            return Err(decryption_failed(
                "manifest list",
                snapshot.manifest_list(),
                "the table was opened without its key",
            ));
        }
        Ok(key)
    }

    /// The data files of `snapshot` that may hold rows matching `predicate`
    /// (in the snapshot schema's names and types), and its live delete files.
    /// Reads the manifest list and the surviving manifests (at most 8 at once)
    /// through the storage; run it on the I/O side.
    ///
    /// Files are pruned by their metrics under the table's metrics modes
    /// ([`Self::writer_metrics`]).
    ///
    /// # Errors
    /// The I/O error of a read (its class kept); `KRISHIV_CATALOG_LIMIT_EXCEEDED`
    /// for a manifest list or manifest over the size limit; `INTERNAL_ERROR`
    /// for one that cannot be parsed or breaks the spec;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for an encrypted manifest.
    pub async fn plan(
        &self,
        snapshot: &TableSnapshot,
        predicate: Option<&PushdownExpr>,
        filter: ManifestFilter,
        options: PruneOptions,
    ) -> Result<ScanPlan, KrishivError> {
        let metrics = self.writer_metrics(snapshot);
        let env = scan::PlanEnv {
            max_metadata_bytes: self.max_metadata_bytes,
            metrics: &metrics,
            cache: Some((&self.registered.manifests, self.manifest_cache_bytes)),
        };
        scan::plan(
            self.table.file_io(),
            snapshot,
            predicate,
            filter,
            options,
            env,
        )
        .await
    }

    /// The data files of `snapshot` and the index of its delete files,
    /// unassigned ([`scan::plan_files`]): the provider assigns deletes to the
    /// files a scan reads.
    ///
    /// # Errors
    /// As [`Self::plan`], except the errors of assigning deletes to one file.
    pub(super) async fn plan_files(
        &self,
        snapshot: &TableSnapshot,
    ) -> Result<(ScanPlan, DeleteIndex), KrishivError> {
        let metrics = self.writer_metrics(snapshot);
        let env = scan::PlanEnv {
            max_metadata_bytes: self.max_metadata_bytes,
            metrics: &metrics,
            cache: Some((&self.registered.manifests, self.manifest_cache_bytes)),
        };
        scan::plan_files(
            self.table.file_io(),
            snapshot,
            None,
            ManifestFilter::All,
            PruneOptions::default(),
            env,
        )
        .await
    }

    /// The writers' metrics modes of `snapshot`'s columns, from the table
    /// properties `write.metadata.metrics.*` (review F3).
    #[must_use]
    pub fn writer_metrics(&self, snapshot: &TableSnapshot) -> WriterMetrics {
        WriterMetrics::from_properties(
            self.table
                .metadata()
                .properties()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
            &snapshot.fields,
        )
    }

    /// The `snapshots` metadata table (Spark's `<table>.snapshots`), Arrow 60.
    ///
    /// # Errors
    /// As [`Self::load`]; an internal error if the bridge refuses a batch.
    pub async fn snapshots(&self) -> Result<Vec<RecordBatch>, KrishivError> {
        let stream = self
            .table
            .inspect()
            .snapshots()
            .scan()
            .await
            .map_err(from_iceberg)?;
        bridge(stream).await
    }

    /// The `manifests` metadata table of the current snapshot, Arrow 60 (reads the
    /// manifest list and manifests through the storage).
    ///
    /// # Errors
    /// As [`Self::snapshots`].
    pub async fn manifests(&self) -> Result<Vec<RecordBatch>, KrishivError> {
        let stream = self
            .table
            .inspect()
            .manifests()
            .scan()
            .await
            .map_err(from_iceberg)?;
        bridge(stream).await
    }
}

async fn bridge(
    stream: iceberg::scan::ArrowRecordBatchStream,
) -> Result<Vec<RecordBatch>, KrishivError> {
    let batches: Vec<_> = stream.try_collect().await.map_err(from_iceberg)?;
    batches
        .iter()
        .map(krishiv_arrow_bridge::record_batch_58_to_60)
        .collect()
}

/// [`IcebergTable::list_under`] over a registration. A listed key is the file's own name:
/// `Path::from_absolute_path` percent-decodes what `Url::from_file_path` encoded, so a file
/// `p=a%20b` lists as `p=a%20b` (test `maintenance_tests::a_real_listing_keeps_escaped_names`).
/// A listed file's uri is qualified as Hadoop's `listStatus` qualifies it: under the location's
/// display form, so a bare `/wh/t` (a Hadoop catalog's table location) lists `file:/wh/t/...`
/// and matches the `file:` paths its manifests name.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a location no store serves; the listing's failure.
pub(crate) async fn list_under(
    registered: &Registered,
    location: &str,
) -> Result<Vec<(String, i64, String)>, KrishivError> {
    let at = registered.paths.locate(location)?;
    let prefix: &str = AsRef::<str>::as_ref(&at.path);
    let base = at.display.trim_end_matches('/');
    let listed = registered.io.list(&at.store, &at.path).await?;
    let mut out = Vec::with_capacity(listed.len());
    for meta in listed {
        let key: &str = AsRef::<str>::as_ref(&meta.location);
        let rel = key
            .strip_prefix(prefix)
            .unwrap_or(key)
            .trim_start_matches('/')
            .to_owned();
        out.push((
            format!("{base}/{rel}"),
            meta.last_modified.timestamp_millis(),
            rel,
        ));
    }
    Ok(out)
}
