// SPDX-License-Identifier: Apache-2.0
//! An Iceberg table loaded from its metadata file through Krishiv's I/O: its
//! schema, `inspect` tables, the snapshot a read sees and its scan plan
//! (P3-T026; commits are T027).

use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::TryStreamExt;
use iceberg::TableIdent;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_types::StructType;

use super::commit::{CommitClock, CommitTable};
use super::metastore_commit::MetastoreCommit;
use super::rest_commit::RestCommitTable;
use super::scan;
use super::staged_commit::{StagedCommit, StagedTable};
use super::storage::{Registered, StorageRegistration, from_iceberg};
use super::types::spark_schema;
use crate::plan::deletes::DeleteIndex;
use crate::plan::{
    ManifestFilter, PruneOptions, ScanPlan, TableSnapshot, Transform, VersionSpec, WriterMetrics,
};
use crate::pointer_store::PointerStore;
use crate::rest_commit::RestCommitTransport;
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
    pub(super) fn from_inner(metadata: TableMetadata) -> Self {
        Self(Arc::new(metadata))
    }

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

    /// The metadata file at `location`, read through `storage` under the catalog parse limit of
    /// `config` (`krishiv.catalog.maxMetadataBytes`, which holds for the decompressed document of a
    /// gzip file too).
    ///
    /// # Errors
    /// As [`IcebergTable::load_with_config`].
    pub async fn load(
        storage: &StorageRegistration,
        location: &str,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        Self::read(&storage.file_io(), location, max_metadata_bytes(config)).await
    }

    async fn read(
        file_io: &iceberg::io::FileIO,
        location: &str,
        max: u64,
    ) -> Result<Self, KrishivError> {
        let bytes = scan::read_capped(file_io, "metadata file", location, None, max).await?;
        let json = scan::unzipped(location, &bytes, max)?;
        match serde_json::from_slice::<TableMetadata>(&json) {
            Ok(m) => Ok(Self(Arc::new(m))),
            Err(e) => {
                // The spec makes a reader refuse a format version it does not know, and says which.
                if let Ok(doc) = serde_json::from_slice::<serde_json::Value>(&json) {
                    refuse_newer_format(&doc)?;
                }
                Err(krishiv_common::error::InternalError {
                    message: format!(
                        "the Iceberg metadata file {location} does not parse (iceberg-rust): {e}"
                    ),
                }
                .into())
            }
        }
    }

    /// The snapshot `version` reads and its schema, as [`IcebergTable::snapshot`].
    ///
    /// # Errors
    /// As [`IcebergTable::snapshot`].
    pub fn snapshot(&self, version: &VersionSpec) -> Result<TableSnapshot, KrishivError> {
        scan::table_snapshot(&self.0, version)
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

    /// The table's properties, as its metadata records them.
    #[must_use]
    pub fn properties(&self) -> &std::collections::HashMap<String, String> {
        self.0.properties()
    }

    /// The metadata's format version.
    #[must_use]
    pub fn format_version(&self) -> u8 {
        self.0.format_version() as u8
    }

    /// The default partition spec's fields as a transform, the column it reads and the field's
    /// name, in order.
    /// `None` for a spec `DESCRIBE` cannot show yet: a `void` or unknown transform, or a nested
    /// source column.
    #[must_use]
    pub fn partition_columns(&self) -> Option<Vec<(Transform, String, String)>> {
        let schema = self.0.current_schema();
        self.0
            .default_partition_spec()
            .fields()
            .iter()
            .map(|f| {
                let transform = scan::plan_transform(f.transform);
                if matches!(transform, Transform::Void | Transform::Unknown) {
                    return None;
                }
                let column = schema
                    .as_struct()
                    .fields()
                    .iter()
                    .find(|c| c.id == f.source_id)?;
                Some((transform, column.name.clone(), f.name.clone()))
            })
            .collect()
    }

    /// How many partition specs the table has had.
    #[must_use]
    pub fn partition_spec_count(&self) -> usize {
        self.0.partition_specs_iter().count()
    }

    /// Whether the table has a sort order or identifier fields, which Iceberg's Spark catalog
    /// lists as table properties.
    #[must_use]
    pub fn has_sort_order_or_identifiers(&self) -> bool {
        !self.0.default_sort_order().is_unsorted()
            || self
                .0
                .current_schema()
                .identifier_field_ids()
                .next()
                .is_some()
    }

    /// The current snapshot's `total-records`: 0 for a table without a snapshot or a summary
    /// that does not say.
    #[must_use]
    pub fn total_records(&self) -> u64 {
        self.0
            .current_snapshot()
            .and_then(|s| s.summary().additional_properties.get("total-records"))
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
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

impl IcebergTable {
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
    /// `KRISHIV_CATALOG_LIMIT_EXCEEDED` for a metadata file over the limit, as stored or once
    /// decompressed; an internal error naming iceberg-rust's message for metadata it cannot parse.
    pub async fn load_with_config(
        storage: &StorageRegistration,
        metadata_location: &str,
        namespace: &str,
        name: &str,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        let max_metadata_bytes = max_metadata_bytes(config);
        let file_io = storage.file_io();
        let metadata =
            IcebergMetadata::read(&file_io, metadata_location, max_metadata_bytes).await?;
        let ident = TableIdent::from_strs([namespace, name]).map_err(from_iceberg)?;
        Self::build(
            storage,
            file_io,
            metadata.0,
            metadata_location,
            ident,
            config,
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
        // A table opened by path has no namespace, which iceberg-rust refuses; one empty level stands for it.
        let unnamed = namespace.is_empty().then_some("");
        let ident = TableIdent::from_strs(
            unnamed
                .into_iter()
                .chain(namespace.iter().map(String::as_str))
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
    ) -> Result<Self, KrishivError> {
        let manifest_cache_bytes = config
            .get(&ICEBERG_MANIFEST_CACHE_BYTES)
            .and_then(ConfigValue::as_size)
            .unwrap_or(DEFAULT_MANIFEST_CACHE_BYTES);
        let table = Table::builder()
            .metadata(metadata)
            .metadata_location(metadata_location)
            .identifier(ident)
            .file_io(file_io)
            .runtime(storage.runtime()?)
            .readonly(true)
            .build()
            .map_err(from_iceberg)?;
        let registered = storage.registered()?;
        Ok(Self {
            table,
            registered,
            max_metadata_bytes: max_metadata_bytes(config),
            manifest_cache_bytes,
            committer: None,
            clock: None,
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
        Ok(Self {
            table: builder.build().map_err(from_iceberg)?,
            registered: self.registered.clone(),
            max_metadata_bytes: self.max_metadata_bytes,
            manifest_cache_bytes: self.manifest_cache_bytes,
            committer: self.committer.clone(),
            clock: self.clock.clone(),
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

    /// The table with its single commit going through `staged`: the write's snapshot and the table's new definition
    /// reach the catalog together, and a conflict ends the statement.
    #[must_use]
    pub fn with_staged(self, staged: Arc<StagedTable>) -> Self {
        let commit = StagedCommit::new(
            staged,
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

    /// The snapshot `version` reads and the schema it reads with (see
    /// [`crate::plan::VersionSpec`] for the rules and Iceberg's error texts).
    ///
    /// # Errors
    /// An unknown snapshot id, ref or a timestamp before the first snapshot, with
    /// Iceberg's message; `KRISHIV_UNSUPPORTED_FEATURE` for a column type Spark
    /// refuses.
    pub fn snapshot(&self, version: &VersionSpec) -> Result<TableSnapshot, KrishivError> {
        scan::table_snapshot(self.table.metadata(), version)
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
