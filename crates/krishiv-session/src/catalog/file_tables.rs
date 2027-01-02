// SPDX-License-Identifier: Apache-2.0
//! Opening the file tables an analyzed plan scans: listing their files
//! (reads by path, file views, file-backed tables), reading the footers on the
//! executor's I/O runtime, and the plan-time distinct-value samples that
//! follow ([`super::ndv_sampling`]).

use std::collections::BTreeMap;
#[cfg(feature = "delta")]
use std::collections::BTreeSet;
use std::sync::{Arc, PoisonError};

use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::{FileListing, KnownPartitions};
use krishiv_exec::planner::FileTable;
use krishiv_plan::{LogicalPlan, ReadSource, Scan, TimeTravel};
use krishiv_types::StructType;

use super::scans::collect_scans;
use super::{FileScans, FilesKey, QueryCatalog, TempTable, run_on};
use crate::catalog_registry::DeclaredKey;

/// A scan of files in an analyzed plan: what it reads, the table's columns,
/// the scan's column ids with their names, and a permanent table's
/// partition columns.
pub(super) type FileScanOf = (
    FilesKey,
    ReadSource,
    SchemaRef,
    Vec<(krishiv_plan::AttrId, String)>,
    Option<krishiv_exec::files::KnownPartitions>,
);

impl QueryCatalog {
    /// The files of a read of `paths`, its columns those of `schema` when given (nothing is
    /// inferred then, and an empty folder is no error).
    ///
    /// # Errors
    /// Listing errors (`PATH_NOT_FOUND`, ...).
    pub(crate) async fn view_listing(
        &self,
        format: &str,
        paths: &[OptionValue],
        options: &BTreeMap<String, OptionValue>,
        schema: Option<&StructType>,
    ) -> Result<Arc<krishiv_exec::files::FileListing>, KrishivError> {
        self.files
            .listing_with_schema(format, paths, options, schema)
            .await
    }

    /// The listing of one of [`Self::file_scans`]; `None` for a scan that lists no files.
    /// No file is opened, beyond what inferring a schema reads.
    async fn list_scan(
        &self,
        key: &FilesKey,
        source: &ReadSource,
        table: &SchemaRef,
        partitions: Option<&krishiv_exec::files::KnownPartitions>,
    ) -> Result<Option<Arc<krishiv_exec::files::FileListing>>, KrishivError> {
        let ReadSource::Files {
            format,
            paths,
            options,
            schema,
            ..
        } = source
        else {
            return Ok(None);
        };
        #[cfg(feature = "jdbc")]
        if crate::jdbc_write::handles(format) {
            // A table of a server, never listed as files. The analysis described it
            // after asking the access policy.
            return Ok(None);
        }
        let listing = match key {
            FilesKey::Table(_) | FilesKey::Reference { known: true, .. } => {
                let Some(partitions) = partitions else {
                    return Err(krishiv_common::error::KrishivUnsupportedFeature {
                        feature: "reading a table with a partition outside its default \
                                  directory (ADD PARTITION ... LOCATION, SET LOCATION)"
                            .to_owned(),
                    }
                    .into());
                };
                match self.listed(key) {
                    Some(listing) => listing,
                    None => {
                        self.files
                            .listing_known(format, paths, options, Arc::clone(table), partitions)
                            .await?
                    }
                }
            }
            // A user schema: its columns, then the partition columns under
            // the paths (Spark 4.2.0's `userSpecifiedSchema`); nothing is
            // inferred from the files' contents.
            _ if schema.is_some() => {
                self.files
                    .listing_with_schema(format, paths, options, schema.as_ref())
                    .await?
            }
            _ => match self.files.listing(format, paths, options).await {
                Ok(listing) => listing,
                // A view with declared columns over a directory with no file to infer from reads no
                // rows, as an empty table of those columns does (not the inference error).
                Err(e)
                    if e.error_class()
                        == krishiv_common::error::ErrorClass::UnableToInferSchema
                        && matches!(key, FilesKey::View(_))
                        && !table.fields().is_empty() =>
                {
                    self.files
                        .listing_known(
                            format,
                            paths,
                            options,
                            Arc::clone(table),
                            &KnownPartitions::default(),
                        )
                        .await?
                }
                Err(e) => return Err(e),
            },
        };
        Ok(Some(listing))
    }

    /// Lists the files of every read by path and file view that the
    /// analyzed `plan` scans (subqueries included), and opens them as file
    /// tables for the planner. A read the analyzer listed keeps that
    /// listing; a view lists its files now.
    ///
    /// # Errors
    /// Listing errors (`PATH_NOT_FOUND` once a view's files are gone, ...)
    /// and errors reading the files' footers.
    ///
    /// With `hold` (a plan that is run), the ranges a distinct-value sample
    /// fetched are kept for the table's scan until the query ends.
    pub(crate) async fn open_files(
        &self,
        plan: &LogicalPlan,
        hold: bool,
    ) -> Result<(), KrishivError> {
        self.open_files_with(plan, true, hold, false).await
    }

    /// As [`Self::open_files`], taking no distinct-value samples: they read column values, which a
    /// plan shown without `Select` must not depend on (P3 PR-14d).
    pub(crate) async fn open_files_unsampled(
        &self,
        plan: &LogicalPlan,
    ) -> Result<(), KrishivError> {
        self.open_files_with(plan, false, false, false).await
    }

    /// As [`Self::open_files_unsampled`], for a plan shown without `Select`: a declared table's metadata tables and
    /// changes stay unopened, since opening one reads the table's manifests and may fail on what they hold
    /// (`explain/withheld.rs` plans them by their schema).
    pub(crate) async fn open_files_withheld(&self, plan: &LogicalPlan) -> Result<(), KrishivError> {
        self.open_files_with(plan, false, false, true).await
    }

    async fn open_files_with(
        &self,
        plan: &LogicalPlan,
        sample: bool,
        hold: bool,
        withheld: bool,
    ) -> Result<(), KrishivError> {
        self.check_reference_options(plan)?;
        let scans = self.file_scans(plan);
        for (key, source, table, _, partitions) in &scans {
            if self.opened(key).is_some() {
                continue;
            }
            #[cfg(feature = "delta")]
            if crate::delta::is_delta(source) {
                // The table's log is read once per query, never listed as files.
                self.delta
                    .open_scanned(source, self.delta_name(key), table)
                    .await?;
                continue;
            }
            let Some(listing) = self
                .list_scan(key, source, table, partitions.as_ref())
                .await?
            else {
                continue;
            };
            let opened = open_table(
                Arc::clone(&listing.format),
                self.scans.clone(),
                Arc::clone(table),
                listing.files.to_vec(),
                listing.options.clone(),
            )
            .await?
            .with_partition_columns(listing.partition_columns.to_vec())
            .with_path_roots(listing.path_roots.clone())
            .with_column_widths(self.stored_widths(key));
            self.opened
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((key.clone(), Arc::new(opened)));
        }
        // The declared catalogs' tables, on the I/O runtime (design P3-T067 PR-58b).
        Box::pin(self.open_declared(plan, withheld)).await?;
        // Boxed: the sample's future would otherwise nest inside every
        // caller's state machine (the MCP server's overflows the layout depth).
        if sample {
            Box::pin(self.sample_distinct(plan, &scans, hold)).await;
        }
        Ok(())
    }

    /// The listing [`Self::list_known_files`] kept for `key`.
    fn listed(&self, key: &FilesKey) -> Option<Arc<FileListing>> {
        self.listed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, listing)| Arc::clone(listing))
    }

    /// Lists the files of every permanent file table `plan` reads and returns a digest of their
    /// names, sizes and versions: the part of a result-cache key that sees a change made outside
    /// the engine. The listings are kept for [`Self::open_files`], so the rows a run stores under
    /// the key are those of the files the key names. `None`: a table's files cannot be listed as
    /// one listing, or listing failed; the run itself reports why.
    pub(crate) async fn list_known_files(&self, plan: &LogicalPlan) -> Option<u128> {
        let mut digest = FilesDigest::default();
        for (key, source, table, _, partitions) in self.file_scans(plan) {
            if !matches!(
                key,
                FilesKey::Table(_) | FilesKey::Reference { known: true, .. }
            ) {
                continue;
            }
            let ReadSource::Files {
                format,
                paths,
                options,
                ..
            } = &source
            else {
                continue;
            };
            let listing = match self.listed(&key) {
                Some(listing) => listing,
                None => {
                    let listing = self
                        .files
                        .listing_known(format, paths, options, table, partitions.as_ref()?)
                        .await
                        .ok()?;
                    self.listed
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push((key, Arc::clone(&listing)));
                    listing
                }
            };
            digest.table(&listing);
        }
        Some(digest.finish())
    }

    /// Refuses a reference whose option has the key (any case) of one the catalog table stores
    /// with another value, as Spark's `DataSourceUtils.generateDatasourceOptions` does
    /// (`_LEGACY_ERROR_TEMP_1151`); the same value is accepted and the table's own is kept.
    pub(crate) fn check_reference_options(&self, plan: &LogicalPlan) -> Result<(), KrishivError> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        for scan in scans {
            let ReadSource::Table {
                name,
                options,
                time_travel,
            } = &scan.source
            else {
                continue;
            };
            // Analysis-only calls (`df.schema`, `DESCRIBE QUERY`, Connect `AnalyzePlan`) never
            // open the table, so a declared table's snapshot options are refused here too.
            if self.is_declared_scan(scan) {
                let changes = DeclaredKey::of_scan(scan).is_some_and(|key| key.is_changes());
                super::declared::refuse_snapshot_options(name, changes, options)?;
            }
            // A selector its catalog resolved is the pin the scan holds.
            let resolved = matches!(time_travel, Some(TimeTravel::Resolved(_)));
            let travel = !resolved
                && (time_travel.is_some()
                    || super::declared::option_travel_refusal(options, String::new).is_some());
            if travel {
                // The relation resolved (a missing one failed in analysis): Spark's
                // `V2SessionCatalog.failTimeTravel` names it in full. A name with its catalog
                // (a declared catalog's table) is named as written, never as `spark_catalog`'s.
                let relation_id =
                    if name.len() >= 3 && !name[0].eq_ignore_ascii_case("spark_catalog") {
                        super::declared::relation_id(name)
                    } else {
                        let (namespace, table) = match &name[..] {
                            [table] => (
                                self.namespace().first().map_or_else(
                                    || "default".to_owned(),
                                    |n| krishiv_types::fold_name(n),
                                ),
                                krishiv_types::fold_name(table),
                            ),
                            [.., namespace, table] => (
                                krishiv_types::fold_name(namespace),
                                krishiv_types::fold_name(table),
                            ),
                            [] => continue,
                        };
                        format!("`spark_catalog`.`{namespace}`.`{table}`")
                    };
                let error = match time_travel {
                    Some(_) => Some(
                        krishiv_common::error::UnsupportedFeatureTimeTravel { relation_id }.into(),
                    ),
                    None => super::declared::option_travel_refusal(options, || relation_id),
                };
                if let Some(error) = error {
                    return Err(error);
                }
            }
            let Some((_, table)) = self.entry_of(name) else {
                continue;
            };
            let TempTable::Files {
                source:
                    ReadSource::Files {
                        options: stored, ..
                    },
                permanent: true,
                ..
            } = &*table
            else {
                continue;
            };
            for (k, v) in options {
                let clash = stored
                    .iter()
                    .find(|(b, bv)| b.eq_ignore_ascii_case(k) && *bv != v);
                // Spark names the table's spelling of the key.
                if let Some((stored_key, _)) = clash {
                    return Err(krishiv_common::error::LegacyErrorTemp1151 {
                        table: format!(
                            "`{}`",
                            name.iter()
                                .map(String::as_str)
                                .collect::<Vec<_>>()
                                .join("`.`")
                        ),
                        key: stored_key.clone(),
                        config: "spark.sql.legacy.extraOptionsBehavior.enabled".to_owned(),
                    }
                    .into());
                }
            }
        }
        Ok(())
    }

    /// The `avgLen` of each analyzed column of the permanent table `key` reads (none for any
    /// other read).
    fn stored_widths(&self, key: &FilesKey) -> Vec<(String, f64)> {
        let (FilesKey::Table(k) | FilesKey::Reference { key: k, .. }) = key else {
            return Vec::new();
        };
        self.widths
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(k)
            .cloned()
            .unwrap_or_default()
    }

    /// How Delta errors name the table a scan of `key` reads: a permanent table by its
    /// `namespace.table` (delta-spark's catalog form); a path or a temporary view by the path,
    /// a back-quoted view name holding a `.` included. Decided by the entry's kind, never by
    /// the spelling of the key.
    #[cfg(feature = "delta")]
    fn delta_name(&self, key: &FilesKey) -> Option<String> {
        let (FilesKey::View(k) | FilesKey::Table(k) | FilesKey::Reference { key: k, .. }) = key
        else {
            return None;
        };
        self.loaded(k)
            .is_some_and(|t| {
                matches!(
                    &*t,
                    TempTable::Files {
                        permanent: true,
                        ..
                    }
                )
            })
            .then(|| k.clone())
    }

    /// The URIs of the files the scans in `plan` list, each once, in the order the scans list them.
    /// Subquery plans count; a table format's files (Iceberg, Delta) are not listed.
    pub(crate) async fn input_files(
        &self,
        plan: &LogicalPlan,
    ) -> Result<Vec<String>, KrishivError> {
        // Listed, not opened: a file whose footer is unreadable (or one `ignoreCorruptFiles`
        // drops from a scan) is still an input file, as in Spark.
        self.check_reference_options(plan)?;
        let mut seen = std::collections::HashSet::new();
        let mut uris = Vec::new();
        for (key, source, table, _, partitions) in self.file_scans(plan) {
            // A Delta table's files are its log's to name, not a listing of its path.
            #[cfg(feature = "delta")]
            if crate::delta::is_delta(&source) {
                continue;
            }
            if let Some(listing) = self
                .list_scan(&key, &source, &table, partitions.as_ref())
                .await?
            {
                uris.extend(listing.file_uris().filter(|u| seen.insert(u.clone())));
            }
        }
        Ok(uris)
    }

    /// The current version of every table `plan` scans, by its store and root; `None` when the
    /// plan reads anything whose version does not say whether it changed: a source that is not
    /// Delta, or time travel.
    ///
    /// # Errors
    /// As opening the tables.
    #[cfg(feature = "delta")]
    pub(crate) async fn delta_versions(
        &self,
        plan: &LogicalPlan,
    ) -> Result<Option<BTreeMap<String, String>>, KrishivError> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        let time_travel = scans.iter().any(|s| is_pinned(s));
        let files = self.file_scans(plan);
        if time_travel || files.len() != scans.len() {
            return Ok(None);
        }
        let mut versions = BTreeMap::new();
        for (key, source, ..) in &files {
            if !crate::delta::is_delta(source) {
                return Ok(None);
            }
            let (table, at) = self
                .delta
                .root_version(source, self.delta_name(key))
                .await?;
            versions.insert(table, at);
        }
        Ok(Some(versions))
    }

    /// The top-level columns `plan` reads of each Delta table it reads at its latest version, by the root that
    /// [`Self::delta_versions`] gives.
    ///
    /// # Errors
    /// As opening the tables.
    #[cfg(feature = "delta")]
    #[cfg_attr(
        not(any(test, feature = "streaming-state")),
        expect(dead_code, reason = "only a refresh that keeps state calls it")
    )]
    pub(crate) async fn delta_columns_read(
        &self,
        plan: &krishiv_plan::Plan,
    ) -> Result<BTreeMap<String, ColumnsRead>, KrishivError> {
        let read = krishiv_plan::scan_columns_read(plan);
        let mut scans = Vec::new();
        collect_scans(plan.root(), &mut scans);
        let mut tables = BTreeMap::new();
        for scan in scans {
            if is_pinned(scan) {
                continue;
            }
            let Some((key, source, _, ids, _)) = self.file_scan(scan) else {
                continue;
            };
            if !crate::delta::is_delta(&source) {
                continue;
            }
            let (root, _) = self
                .delta
                .root_version(&source, self.delta_name(&key))
                .await?;
            // A table read twice is read for the columns of both.
            let table = tables.entry(root).or_insert_with(|| ColumnsRead {
                source,
                columns: read.is_some().then(BTreeSet::new),
            });
            if let (Some(columns), Some(read)) = (&mut table.columns, &read) {
                let named = ids.into_iter().filter(|(id, _)| read.contains(id));
                columns.extend(named.map(|(_, name)| name));
            }
        }
        Ok(tables)
    }

    /// Every Delta table `plan` reads at its latest version: its root, and when that version was
    /// committed, `None` when that cannot be read.
    ///
    /// # Errors
    /// As opening the tables.
    #[cfg(feature = "delta")]
    pub(crate) async fn delta_sources(
        &self,
        plan: &LogicalPlan,
    ) -> Result<Vec<(String, Option<i64>)>, KrishivError> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        let mut sources = Vec::new();
        for scan in scans {
            if is_pinned(scan) {
                continue;
            }
            let Some((key, source, ..)) = self.file_scan(scan) else {
                continue;
            };
            if crate::delta::is_delta(&source) {
                let name = self.delta_name(&key);
                sources.push(self.delta.root_commit_time(&source, name).await?);
            }
        }
        Ok(sources)
    }

    /// Every Delta table `plan` reads, at whatever version: by source name, what it was read at
    /// (`<table id>@<version>`). Lineage, not a claim that the versions say whether it changed
    /// ([`Self::delta_versions`]).
    ///
    /// # Errors
    /// As opening the tables.
    #[cfg(feature = "delta")]
    pub(crate) async fn delta_tables(
        &self,
        plan: &LogicalPlan,
    ) -> Result<BTreeMap<String, String>, KrishivError> {
        let mut tables = BTreeMap::new();
        for (key, source, ..) in &self.file_scans(plan) {
            if crate::delta::is_delta(source) {
                let name = self.delta_name(key);
                let (table, at) = self.delta.root_version(source, name).await?;
                tables.insert(table, at);
            }
        }
        Ok(tables)
    }

    /// The scans of files in `plan`: what each reads, and the columns the
    /// analyzer bound (the view's, for a view), which the files map to by
    /// name.
    pub(super) fn file_scans(&self, plan: &LogicalPlan) -> Vec<FileScanOf> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        scans
            .into_iter()
            .filter_map(|scan| self.file_scan(scan))
            .collect()
    }

    fn file_scan(&self, scan: &Scan) -> Option<FileScanOf> {
        let (key, source, partitions) = match &scan.source {
            ReadSource::Table {
                time_travel: _,
                name,
                options,
            } => {
                let (key, table) = self.entry_of(name)?;
                let TempTable::Files {
                    source,
                    known,
                    permanent,
                    partitions,
                    ..
                } = &*table
                else {
                    return None;
                };
                let (key, source) = reference_key(key, *known, *permanent, source, options);
                (key, source, partitions.clone())
            }
            source @ ReadSource::Files { .. } => {
                (FilesKey::Read(source.clone()), source.clone(), None)
            }
            _ => return None,
        };
        // The hidden `_metadata` column is the scan's, not the table's.
        let columns = scan.output.len() - usize::from(scan.metadata_column().is_some());
        let table = Arc::new(Schema::new(
            scan.output[..columns]
                .iter()
                .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
                .collect::<Vec<_>>(),
        ));
        let ids = scan.output[..columns]
            .iter()
            .map(|c| (c.id, c.name.clone()))
            .collect();
        Some((key, source, table, ids, partitions))
    }
}

/// What a query reads of one Delta table.
#[cfg(feature = "delta")]
pub(crate) struct ColumnsRead {
    /// The table as the query opens it. The root by which it is recorded leaves out options and secrets, so it
    /// does not open the table.
    #[cfg_attr(
        not(feature = "streaming-state"),
        expect(dead_code, reason = "only a refresh that keeps state reads it")
    )]
    pub(crate) source: ReadSource,
    /// The top-level columns read; `None` stands for every column.
    pub(crate) columns: Option<BTreeSet<String>>,
}

/// Whether `scan` reads a version named by time travel.
#[cfg(feature = "delta")]
fn is_pinned(scan: &Scan) -> bool {
    matches!(
        &scan.source,
        ReadSource::Table {
            time_travel: Some(_),
            ..
        }
    )
}

/// Digests file listings. Every field is written with its length, so two different listings
/// never write the same bytes.
#[derive(Default)]
struct FilesDigest(Vec<u8>);

impl FilesDigest {
    fn field(&mut self, bytes: &[u8]) {
        self.0
            .extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        self.0.extend_from_slice(bytes);
    }

    fn table(&mut self, listing: &FileListing) {
        self.0
            .extend_from_slice(&(listing.files.len() as u64).to_le_bytes());
        for file in listing.files.iter() {
            self.field(format!("{:?}", file.store).as_bytes());
            self.field(file.path.as_ref().as_bytes());
            self.0.extend_from_slice(&file.size.to_le_bytes());
            self.field(file.version.to_string().as_bytes());
            self.field(format!("{:?}", file.modified_micros).as_bytes());
        }
    }

    fn finish(&self) -> u128 {
        twox_hash::XxHash3_128::oneshot(&self.0)
    }
}

/// The read options that filter the files a path read lists.
const LISTING_OPTIONS: &[&str] = &[
    "pathGlobFilter",
    "recursiveFileLookup",
    "modifiedBefore",
    "modifiedAfter",
];

/// The key a reference to a file table scans under, and what it reads. A reference that carries
/// read options (`FROM t WITH ('k' = 'v')`) is a read of the table's files with those options over
/// the table's own, so two references with different options keep their own listing, decoder
/// options and scan; one without options shares the table's.
pub(super) fn reference_key(
    key: String,
    known: bool,
    permanent: bool,
    source: &ReadSource,
    options: &BTreeMap<String, krishiv_common::secret::OptionValue>,
) -> (FilesKey, ReadSource) {
    // Spark applies a reference's options to a catalog table's scan only (`resolveTempView`
    // drops them for a temporary view), and a key the table already stores keeps the table's
    // spelling and value: a different value is an error (`check_reference_options`).
    // Listing options choose the files of a path read; Spark ignores them on a catalog table's scan.
    let options: BTreeMap<_, _> = options
        .iter()
        .filter(|(k, _)| !LISTING_OPTIONS.iter().any(|l| l.eq_ignore_ascii_case(k)))
        .collect();
    // Spark ignores `readChangeFeed` on a table that is not Delta's.
    #[cfg(feature = "delta")]
    let options = {
        let mut options = options;
        if !crate::delta::is_delta(source)
            && !crate::delta::names_change_range(options.keys().copied())
        {
            options.retain(|k, _| !crate::delta::is_change_feed_key(k));
        }
        options
    };
    if let (false, true, ReadSource::Files { .. }) = (options.is_empty(), permanent, source) {
        let mut merged = source.clone();
        if let ReadSource::Files { options: base, .. } = &mut merged {
            for (&k, &v) in &options {
                if !base.keys().any(|b| b.eq_ignore_ascii_case(k)) {
                    base.insert(k.clone(), v.clone());
                }
            }
        }
        let key = FilesKey::Reference {
            key,
            known,
            source: merged.clone(),
        };
        return (key, merged);
    }
    let key = if known {
        FilesKey::Table(key)
    } else {
        FilesKey::View(key)
    };
    (key, source.clone())
}

/// [`FileTable::open`] on the executor's I/O runtime: footer reads are
/// object-store requests, which belong there and not on the compute
/// runtime. Dropping the returned future aborts the open.
async fn open_table(
    format: Arc<dyn krishiv_io::FileFormat>,
    scans: FileScans,
    table: SchemaRef,
    files: Vec<krishiv_io::FileRef>,
    options: krishiv_io::FormatOptions,
) -> Result<FileTable, KrishivError> {
    let runtime = scans.runtime.clone();
    run_on(&runtime, async move {
        FileTable::open(
            format,
            scans.io,
            table,
            files,
            options,
            &scans.config,
            scans.slots,
        )
        .await
    })
    .await
}

/// The partitions a read of `table` lists: its partition columns and the
/// values of the partitions its catalog registered. `None` when a registered
/// partition is not at its default directory under the table (`ADD PARTITION
/// ... LOCATION`, `SET LOCATION`): Spark reads it there, a listing of the table
/// does not.
pub(super) fn known_partitions(
    table: &crate::store::CatalogTable,
) -> Option<krishiv_exec::files::KnownPartitions> {
    let columns = table.layout.partition_columns.clone();
    let mut registered = Vec::with_capacity(table.layout.partitions.len());
    for p in &table.layout.partitions {
        let mut dir = table.location.clone();
        let mut values = Vec::with_capacity(p.spec.len());
        for (k, v) in &p.spec {
            dir.push(format!(
                "{}={}",
                crate::partitions::escape_path_name(k),
                crate::partitions::escape_path_name(v)
            ));
            values.push((v != krishiv_io::DEFAULT_PARTITION).then(|| v.clone()));
        }
        if dir != p.location {
            return None;
        }
        registered.push(values);
    }
    Some(krishiv_exec::files::KnownPartitions {
        columns,
        registered,
    })
}
