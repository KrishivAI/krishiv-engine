// SPDX-License-Identifier: Apache-2.0
//! Reads by path (P2-T154): user paths located in stores, listed as Spark
//! lists them, and their schema inferred by their format. [`FileReads`] is
//! the session's [`FileSchemaResolver`] for one query: it lists each read
//! once and keeps the listing, so the scan reads the files the analyzer saw.
//!
//! Listing follows Spark 4.2's `InMemoryFileIndex` (checked on a Spark run):
//!
//! | Path | Result |
//! |---|---|
//! | a file | that file, unless its name is hidden |
//! | a directory | the files in it whose names are not hidden, sorted by path |
//! | neither | `PATH_NOT_FOUND`, the path qualified (`file:/abs/path`) |
//! | no file left | `UNABLE_TO_INFER_SCHEMA` |
//!
//! A subdirectory that is not `name=value` is skipped with its files (Spark 4.2.0), or
//! `CONFLICTING_DIRECTORY_STRUCTURES` beside partition directories.
//! `name=value` directories under a path are partition columns (Spark's
//! partition discovery, `krishiv_io::partition_columns`): typed by
//! inference, appended after the data columns, read from the path of each
//! file. A table with a known schema (a permanent catalog table) takes
//! them from its declared partition columns instead: the directories must
//! name exactly those columns, in order, and each value is read as the
//! column's declared type, never inferred.
//!
//! A name is hidden when it starts with `.`, or with `_` without a `=` in
//! it, or ends with `._COPYING_`; hidden directories are skipped whole.
//! The format infers the schema from the files by path (Spark without
//! `mergeSchema`): Parquet reads the first file's footer, CSV samples
//! all of them. Local paths and cloud URLs (`s3://`, `s3a://`, `gs://`,
//! `abfs://`, `abfss://`, `az://`, resolved by [`ObjectPaths`] through the
//! [`StoreRegistry`]) are supported. Not yet supported, failing with
//! `KRISHIV_UNSUPPORTED_FEATURE`: paths with any other scheme and file sources Spark
//! knows but the engine has no [`FileFormat`] for. A name Spark does not know at all
//! fails with Spark's `DATA_SOURCE_NOT_FOUND`.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_schema::{FieldRef, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_common::error::{
    CannotMergeIncompatibleDataType, CannotMergeSchemas, FailedReadFileUnsupportedFileSystem,
    InvalidEmptyLocation, KrishivError, KrishivUnsupportedFeature, PathNotFound,
    UnableToInferSchema,
};
use krishiv_common::secret::OptionValue;
use krishiv_io::{
    FileFormat, FileRef, FormatOptions, FormatRegistry, IoContext, IoScheduler, Segment, StoreId,
    StoreRegistry, is_spark_file_source, parse_object_url, parse_segment, partition_columns,
    register, register_with_options,
};
use krishiv_plan::analyzer::{FileSchemaResolver, SourceKind, TableColumn};
use krishiv_types::arrow::SPARK_TYPE_METADATA_KEY;
use krishiv_types::{DataType, StructType};
use object_store::ObjectMeta;
use object_store::path::{Path, PathPart};

use crate::error::Result;
use crate::operators::PathRoots;
use crate::operators::spark_dir_text;
use crate::ordered::in_order;

mod descriptor;
mod inference;
mod left_out;
mod local_url;
mod nanos_pin;
mod path_filters;
mod sink_log;
mod user_schema;
mod windows_path;
use inference::{merge_file_schemas, no_duplicate_columns, scanned_files};
use left_out::{LeftOut, committed_file_missing, gave_up, may_pass};
pub use local_url::{file_display, file_url, native_path};
use user_schema::{UserPartitions, check_user_schema, user_schema_columns};

/// Spark 4.2's built-in data sources that read no files:
/// `UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY`.
const SPARK_OTHER_SOURCES: &[&str] = &["jdbc", "console", "noop"];

/// A user path in a store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocatedPath {
    /// The store.
    pub store: StoreId,
    /// The path in it.
    pub path: Path,
    /// The path as errors print it (Spark's qualified form, `file:/a/b`).
    pub display: String,
}

/// Maps user paths to stores. A path's [`LocatedPath::display`] must
/// locate the same path again: it is the form the access policy is asked
/// about and the scan reads.
pub trait PathLocator: Send + Sync + fmt::Debug {
    /// Where `path` lives.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a path it cannot place.
    fn locate(&self, path: &str) -> Result<LocatedPath>;

    /// Where `path` lives for a read with per-relation `options`: cloud
    /// stores resolve with the read's `fs.*` data-source options overriding
    /// the session configuration (Spark's per-relation Hadoop
    /// configuration). The default ignores the options.
    ///
    /// # Errors
    /// As [`Self::locate`], plus the store's configuration errors.
    fn locate_with_options(
        &self,
        path: &str,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<LocatedPath> {
        let _ = options;
        self.locate(path)
    }

    /// The display form of `path` without building any store (what
    /// [`Self::locate`] would print). The default locates and prints; cloud
    /// paths override it to re-parse the URL, so qualifying never needs the
    /// read's options and never fails on store configuration.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a path it cannot place.
    fn qualified_display(&self, path: &str) -> Result<String> {
        self.locate(path).map(|at| at.display)
    }
}

/// Local file-system paths, in a store rooted at `/` (an
/// `object_store::local::LocalFileSystem` without a prefix, registered
/// under the same [`StoreId`]): absolute paths, paths relative to a working
/// directory, and `file:` URLs. `.` and `..` segments are resolved in the
/// text, as Hadoop's `Path` normalizes them.
#[derive(Debug, Clone)]
pub struct LocalPaths {
    store: StoreId,
    cwd: String,
}

/// How often a read lists again when a commit log appears during its listing.
const READ_RELISTS: u32 = 3;

impl LocalPaths {
    /// Paths in `store`, relative ones under the absolute directory `cwd`.
    #[must_use]
    pub fn new(store: StoreId, cwd: impl Into<String>) -> Self {
        Self {
            store,
            cwd: local_text(&cwd.into()),
        }
    }
}

/// A local path's text in the locator's form: on Windows `\` separators and drive letters are
/// normalized (`files/windows_path.rs`), elsewhere unchanged. Local paths only, never object-store URLs.
fn local_text(path: &str) -> String {
    if cfg!(windows) {
        windows_path::normalize(path)
    } else {
        path.to_owned()
    }
}

impl PathLocator for LocalPaths {
    fn locate(&self, path: &str) -> Result<LocatedPath> {
        let path = &local_text(path);
        let local = if let Some(rest) = path.strip_prefix("file://") {
            // `file:///a` and `file://localhost/a`; another host is remote.
            let at = rest.find('/').unwrap_or(rest.len());
            let (host, rest) = rest.split_at(at);
            if !(host.is_empty() || host == "localhost") {
                return Err(unsupported(format!("file URLs with a host ({host})")));
            }
            rest.to_owned()
        } else if let Some(rest) = path.strip_prefix("file:") {
            rest.to_owned()
        } else if let Some(scheme) = scheme(path) {
            return Err(unsupported(format!("paths with the scheme {scheme}")));
        } else if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("{}/{path}", self.cwd)
        };
        // On Windows a `//` lead after normalizing is a UNC share or device path: refused.
        if cfg!(windows) && local.starts_with("//") {
            return Err(unsupported("UNC and device paths".to_owned()));
        }
        let mut parts: Vec<&str> = Vec::new();
        for part in local.split('/') {
            match part {
                "" | "." => {}
                // On Windows a drive (`C:/../x`) is the root of its path, as `C:\..\x` is `C:\x`:
                // a `..` never removes it.
                ".." if cfg!(windows)
                    && parts.len() == 1
                    && windows_path::drive_led(parts[0]).is_some() => {}
                ".." => {
                    parts.pop();
                }
                p => parts.push(p),
            }
        }
        let display = format!("file:/{}", parts.join("/"));
        // On Windows `/data/x` is on the working directory's drive; the display keeps Hadoop's
        // `file:/data/x`.
        if cfg!(windows)
            && let Some(on_drive) = windows_path::on_drive_of(&parts, &self.cwd)
        {
            parts = on_drive;
        }
        Ok(LocatedPath {
            store: self.store.clone(),
            path: krishiv_io::local_object_path(&parts)?,
            display,
        })
    }
}

/// User paths in the local file system and in cloud object stores
/// (P2-T084): `file:` URLs and bare paths resolve as [`LocalPaths`] does,
/// while `s3://`, `s3a://`, `gs://`, `abfs://`, `abfss://` and `az://` URLs
/// resolve through the session's [`StoreRegistry`],
/// which builds (or reuses, within the query) the bucket's store from the
/// session configuration with the read's per-relation `fs.*` options
/// overriding it (Spark's per-relation Hadoop configuration) and registers
/// it on the scheduler. Cloud URLs need the `cloud` feature: without it the
/// registry reports them as unsupported. Locating is synchronous and performs
/// no I/O: store construction only reads configuration and the environment.
/// A located cloud path re-parses to itself through its [`LocatedPath::display`].
/// Cloud URLs need the `cloud` feature: without it the
/// registry reports them as unsupported.
#[derive(Debug, Clone)]
pub struct ObjectPaths {
    local: LocalPaths,
    sched: Arc<IoScheduler>,
    stores: Arc<StoreRegistry>,
}

impl ObjectPaths {
    /// Paths in `store` under `cwd`, with cloud stores built by `stores`
    /// and registered on `sched`.
    #[must_use]
    pub fn new(
        store: StoreId,
        cwd: impl Into<String>,
        sched: Arc<IoScheduler>,
        stores: Arc<StoreRegistry>,
    ) -> Self {
        Self {
            local: LocalPaths::new(store, cwd),
            sched,
            stores,
        }
    }
}

impl PathLocator for ObjectPaths {
    fn locate(&self, path: &str) -> Result<LocatedPath> {
        let cloud = match scheme(path) {
            None | Some("file") => false,
            Some(_) => true,
        };
        if !cloud {
            return self.local.locate(path);
        }
        let (store, key, display) = register(&self.sched, &self.stores, path)?;
        Ok(LocatedPath {
            store,
            path: key,
            display,
        })
    }

    fn locate_with_options(
        &self,
        path: &str,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<LocatedPath> {
        let cloud = match scheme(path) {
            None | Some("file") => false,
            Some(_) => true,
        };
        if !cloud {
            return self.local.locate(path);
        }
        let (store, key, display) =
            register_with_options(&self.sched, &self.stores, path, options)?;
        Ok(LocatedPath {
            store,
            path: key,
            display,
        })
    }

    fn qualified_display(&self, path: &str) -> Result<String> {
        // No store is built here, so qualifying never needs the read's
        // options and never fails on store configuration: the store is
        // instantiated at listing from the plan's option values.
        match scheme(path) {
            None | Some("file") => self.local.locate(path).map(|at| at.display),
            Some(_) => parse_object_url(path).map(|url| url.display),
        }
    }
}

/// The URL scheme of `path` (`s3a` in `s3a://b/k`), if it has one.
fn scheme(path: &str) -> Option<&str> {
    let (scheme, _) = path.split_once(':')?;
    // On Windows `C:` is a drive, never a scheme (Hadoop's `Path` reads it so too).
    if cfg!(windows) && windows_path::is_drive(path) {
        return None;
    }
    let mut chars = scheme.chars();
    let valid = chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    valid.then_some(scheme)
}

/// One read by path, listed: what its scan reads.
#[derive(Clone)]
pub struct FileListing {
    /// The format.
    pub format: Arc<dyn FileFormat>,
    /// The files, sorted by path.
    pub files: Arc<[FileRef]>,
    /// The schema the format infers from the listed files, followed by the
    /// partition columns.
    pub schema: SchemaRef,
    /// The partition columns discovered from the `k=v` directories above
    /// the files (already at the end of `schema`); empty for a flat read.
    pub partition_columns: Arc<[FieldRef]>,
    /// The parsed read options.
    pub options: FormatOptions,
    /// The roots `_metadata.file_path` prints the files under: per read path, the scheme and
    /// authority it was written with.
    pub path_roots: PathRoots,
}

/// The store and key of `at` and the root Spark prints the files under it with, for a cloud
/// path (a local path prints under its store id, `file:`).
fn spark_root(at: &LocatedPath) -> Option<(StoreId, Path, String)> {
    let root = parse_object_url(&at.display).ok()?.spark_root()?;
    Some((at.store.clone(), at.path.clone(), root))
}

impl fmt::Debug for FileListing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileListing")
            .field("format", &self.format.name())
            .field("files", &self.files.len())
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

/// What identifies a read: format, paths, options and the user's schema.
type ReadKey = (
    String,
    Vec<OptionValue>,
    BTreeMap<String, OptionValue>,
    Option<StructType>,
);

/// The reads by path of one query: lists each once and keeps the listing.
/// Make one per query; the next query lists the files again.
pub struct FileReads {
    io: IoContext,
    formats: Arc<FormatRegistry>,
    paths: Arc<dyn PathLocator>,
    session: Arc<Config>,
    /// The session's Spark release has the nanosecond timestamp types (4.3 on).
    nanos_types_known: bool,
    /// See [`FileReads::with_confined_local`].
    confined_local: bool,
    listed: Mutex<Vec<(ReadKey, Arc<FileListing>)>>,
}

impl fmt::Debug for FileReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileReads")
            .field("formats", &self.formats.names())
            .field("paths", &self.paths)
            .finish_non_exhaustive()
    }
}

impl FileReads {
    /// Reads through `io` with `formats`, placing paths with `paths`;
    /// options fall back to the `session` config.
    #[must_use]
    pub fn new(
        io: IoContext,
        formats: Arc<FormatRegistry>,
        paths: Arc<dyn PathLocator>,
        session: Arc<Config>,
    ) -> Self {
        Self {
            io,
            formats,
            paths,
            session,
            nanos_types_known: true,
            confined_local: false,
            listed: Mutex::new(Vec::new()),
        }
    }

    /// The listing of reading `paths` as `format` with `options`: listed
    /// on the first call, the same listing after.
    ///
    /// # Errors
    /// `PATH_NOT_FOUND`, `UNABLE_TO_INFER_SCHEMA`, Spark's
    /// `DATA_SOURCE_NOT_FOUND` for a name Spark does not know, option
    /// errors, `KRISHIV_UNSUPPORTED_FEATURE` (see the module docs) and
    /// storage failures.
    pub async fn listing(
        &self,
        format: &str,
        paths: &[OptionValue],
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<Arc<FileListing>> {
        self.listing_with_schema(format, paths, options, None).await
    }

    /// [`Self::listing`] of a read with the user's `schema`
    /// (`spark.read.schema`), when it has one: the files are listed as for
    /// any read, nothing is inferred from them (and no files is no error),
    /// and the listing's schema is the user's data columns in their order,
    /// then the partition columns found under the paths, typed as the schema
    /// names them (inferred when it does not), as Spark's
    /// `PartitioningAwareFileIndex` combines them. Every column is nullable.
    ///
    /// # Errors
    /// As [`Self::listing`], plus `INVALID_PARTITION_VALUE` for a partition
    /// value that does not cast to the schema's type, and the text format's
    /// checks of the schema (`_LEGACY_ERROR_TEMP_1290`,
    /// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE`).
    pub async fn listing_with_schema(
        &self,
        format: &str,
        paths: &[OptionValue],
        options: &BTreeMap<String, OptionValue>,
        schema: Option<&StructType>,
    ) -> Result<Arc<FileListing>> {
        let key = (
            format.to_ascii_lowercase(),
            paths.to_vec(),
            options.clone(),
            schema.cloned(),
        );
        if let Some(l) = self.cached(&key) {
            return Ok(l);
        }
        let listing =
            Arc::new(Box::pin(self.list_with(&key.0, paths, options, None, schema)).await?);
        let mut listed = self.listed.lock().unwrap_or_else(PoisonError::into_inner);
        // A concurrent call may have listed it first: keep one listing.
        if let Some((_, l)) = listed.iter().find(|(k, _)| *k == key) {
            return Ok(Arc::clone(l));
        }
        listed.push((key, Arc::clone(&listing)));
        Ok(listing)
    }

    /// The listing of a table whose columns are known: the files under
    /// `paths` (none is fine: the table is empty), with `schema` as their
    /// schema. `partitions` are the table's partition columns (the last
    /// columns of `schema`, in this order) and the partitions its catalog
    /// registered. Only the files of registered partitions are read, as
    /// Spark's `CatalogFileIndex` lists only their locations: a file under a
    /// directory the catalog does not know (before `MSCK REPAIR`), or under
    /// any directory that is not a partition of the declared columns, is not
    /// one of the table's files (`spark.sql.hive.manageFilesourcePartitions`
    /// is not modelled: Spark's default, true). Values are read as the
    /// columns' declared types. Nothing is inferred and nothing is cached,
    /// so every query lists the table afresh.
    ///
    /// # Errors
    /// The listing errors of [`Self::listing`], except that no files is not
    /// an error; `KRISHIV_UNSUPPORTED_FEATURE` when a partition column's type
    /// is not read from a directory yet.
    pub async fn listing_known(
        &self,
        format: &str,
        paths: &[OptionValue],
        options: &BTreeMap<String, OptionValue>,
        schema: SchemaRef,
        partitions: &KnownPartitions,
    ) -> Result<Arc<FileListing>> {
        let listing = Box::pin(self.list_with(
            &format.to_ascii_lowercase(),
            paths,
            options,
            Some((schema, partitions)),
            None,
        ))
        .await?;
        Ok(Arc::new(listing))
    }

    fn cached(&self, key: &ReadKey) -> Option<Arc<FileListing>> {
        let listed = self.listed.lock().unwrap_or_else(PoisonError::into_inner);
        listed
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, l)| Arc::clone(l))
    }

    /// Lists a read; with `known` the schema and the partition columns
    /// are given, not inferred; with `user` the data columns are the user's
    /// ([`Self::listing_with_schema`]).
    async fn list_with(
        &self,
        format: &str,
        paths: &[OptionValue],
        options: &BTreeMap<String, OptionValue>,
        known: Option<(SchemaRef, &KnownPartitions)>,
        user: Option<&StructType>,
    ) -> Result<FileListing> {
        let mut mode = self.list_mode(options)?;
        // A partitioned catalog table reads its registered partitions only
        // (Spark's `CatalogFileIndex`, which lists only their locations).
        let partitioned = known.as_ref().is_some_and(|(_, d)| !d.columns.is_empty());
        if partitioned && mode.recursive {
            return Err(unsupported(
                "recursiveFileLookup on a partitioned table".to_owned(),
            ));
        }
        // Any catalog table skips a directory that is not `name=value`
        // (Spark 4.2.0 reads an unpartitioned table's root files only, and a
        // partitioned one's registered locations only).
        // (`recursiveFileLookup` keeps reading every directory, as before.)
        mode.skip_foreign_dirs = known.is_some() && mode.base.is_none() && !mode.recursive;
        mode.skip_all_dirs = mode.skip_foreign_dirs && !partitioned;
        // Spark reads a sink log only for one path that is no glob.
        mode.sink_log = !partitioned
            && matches!(paths, [p] if p.as_plain().is_some_and(|t| !krishiv_io::partition::glob::has_glob(&local_text(t))))
            && self.honours_sink_logs();
        // Spark checks the paths before the format.
        let mut listed: Vec<Listed> = Vec::new();
        let mut roots: Vec<(StoreId, Path, String)> = Vec::new();
        // The paths are listed at once, each request under the store's own limits; the
        // first path that fails, in the order given, is the one reported.
        let catalog = known.is_some();
        in_order(
            paths,
            self.width(),
            // Boxed: these futures sit on the recursion of nested scripts, where a larger one
            // overflows the stack (`script_nesting_is_bounded_at_the_limit`). As trait objects,
            // or a caller's `Send` check goes through every type below and past rustc's limit.
            |p| -> BoxFuture<'_, _> { Box::pin(self.list_root(p, options, &mode, catalog)) },
            |(files, root)| {
                listed.extend(files);
                roots.extend(root);
            },
        )
        .await?;
        let path_roots = PathRoots::new(roots);
        // By store, then path; of a file reached through overlapping roots the entry with the fewest partition
        // segments (the nearest root's) comes first and is the one kept.
        listed.sort_by(|a, b| {
            a.0.store
                .key()
                .cmp(b.0.store.key())
                .then_with(|| a.0.path.as_ref().cmp(b.0.path.as_ref()))
                .then_with(|| a.1.len().cmp(&b.1.len()))
        });
        // Overlapping roots (`/d/{a,a/b}`, or a glob and a plain path) reach a file twice: it is read once.
        listed.dedup_by(|a, b| a.0.path == b.0.path && a.0.store == b.0.store);
        // A partitioned catalog table reads its registered partitions only
        // (Spark's `CatalogFileIndex`): other directories under its root are
        // not its locations, so their files are not read (Spark 4.2.0: an
        // external table's `p=1` directory left on disk after `DROP PARTITION`
        // is not read).
        if let Some((_, declared)) = &known
            && partitioned
        {
            // With a `basePath` above the location, directories that are not
            // the table's partition columns sit above its files (`q=1/p=2`
            // for a table partitioned by `p`): refused, as before, rather
            // than read as an empty table.
            if mode.base.is_some()
                && let Some((f, segs)) = listed.iter().find(|(_, segs)| {
                    segs.len() != declared.columns.len()
                        || segs.iter().zip(&declared.columns).any(|((n, _), c)| n != c)
                })
            {
                let found: Vec<&str> = segs.iter().map(|(n, _)| n.as_str()).collect();
                return Err(unsupported(format!(
                    "reading {} with basePath: its partition directories ({}) are not the table's partition columns ({})",
                    f.display_path(),
                    found.join(", "),
                    declared.columns.join(", ")
                )));
            }
            let registered: HashSet<&[Option<String>]> =
                declared.registered.iter().map(Vec::as_slice).collect();
            listed.retain(|(_, segs)| is_registered(&declared.columns, &registered, segs));
        }
        let format = match self.formats.get(format) {
            Ok(format) => format,
            Err(_) if is_spark_file_source(format) => {
                return Err(unsupported(format!("the {format} file format")));
            }
            Err(e) => return Err(e),
        };
        let options_given = options;
        let merge = self.merges_schemas(format.name(), options)?;
        let ignore_invalid_partition_paths = self.ignores_invalid_partition_paths(options);
        let given = format.options().without_session_confs(options);
        // The pin goes after the session-only options are dropped, so nothing a user wrote undoes it.
        let options = self.nanos_pin(format.options(), &given);
        let (options, _) = format.options().parse(&options, &self.session)?;
        // A read's layout is checked per leaf directory as Spark's partition discovery checks it; files
        // beside its partition directories are not read. A catalog table's listing kept its own files.
        // The data schema is still inferred from every listed file, as Spark's `allFiles()` keeps the
        // files beside partition directories (`PartitioningAwareFileIndex`, `DataSource`).
        let mut all_files: Option<Vec<FileRef>> = None;
        if known.is_none() {
            // The listing is sorted by store, then path, so the files of one directory are neighbours: its two
            // texts are computed once per directory, not per file (views re-list per query, ADR 0023).
            let mut last: Option<(&FileRef, usize, String, String)> = None;
            let mut leaves: Vec<krishiv_io::partition::discover::Leaf<'_>> =
                Vec::with_capacity(listed.len());
            for (f, segs) in &listed {
                // From the key's segments, never from its text: a decoded value may hold a `/`.
                let parts: Vec<_> = f.path.parts().collect();
                let leaf = parts.len().saturating_sub(1);
                let same_dir = last.as_ref().is_some_and(|(prev, n, _, _)| {
                    *n == segs.len()
                        && prev.store == f.store
                        && prev.path.parts().count() == parts.len()
                        && prev
                            .path
                            .parts()
                            .zip(&parts)
                            .take(leaf)
                            .all(|(a, b)| a == *b)
                });
                if !same_dir {
                    let base = leaf.saturating_sub(segs.len());
                    let dir = |n: usize| Path::from_iter(parts[..n].iter().cloned());
                    last = Some((
                        f,
                        segs.len(),
                        spark_dir_text(&f.store, &dir(leaf), &path_roots),
                        spark_dir_text(&f.store, &dir(base), &path_roots),
                    ));
                }
                let (leaf_text, base_text) = last
                    .as_ref()
                    .map(|(_, _, l, b)| (l.clone(), b.clone()))
                    .unwrap_or_default();
                leaves.push(krishiv_io::partition::discover::Leaf {
                    leaf: leaf_text,
                    base: base_text,
                    segments: segs,
                });
            }
            let read = krishiv_io::partition::discover::resolve_layout(
                &leaves,
                self.case_sensitive(),
                ignore_invalid_partition_paths,
            )?;
            if read.iter().any(|kept| !kept) {
                all_files = Some(listed.iter().map(|(f, _)| f.clone()).collect());
            }
            let mut read = read.into_iter();
            listed.retain(|_| read.next().unwrap_or(true));
        }
        let discovered: Vec<(String, Vec<Segment>)> = listed
            .iter()
            .map(|(f, segs)| (f.display_path(), segs.clone()))
            .collect();
        let mut files: Vec<FileRef> = listed.into_iter().map(|(f, _)| f).collect();
        // `pathGlobFilter`, `modifiedBefore`, `modifiedAfter` (Spark 4.3.0's `PathFilterFactory`): files
        // only, after partition discovery, which still sees every listed file's directories.
        let filters = path_filters::PathFilters::new(format.name(), options_given, &self.session)?;
        if !filters.is_empty() {
            files.retain(|f| filters.accepts(f));
            if let Some(all) = &mut all_files {
                all.retain(|f| filters.accepts(f));
            }
        }
        let all_files = scanned_files(&mut files, all_files, self.skips_empty_files(format.name()));
        // A known table's partition values take its declared types: they
        // are never inferred (nor refused for looking like timestamps).
        let infer = known.is_none() && self.infers_partition_types();
        if let Some(user) = user {
            let rules = UserPartitions {
                infer,
                case_sensitive: self.case_sensitive(),
                validate: self.validates_partition_columns(),
                exact_scale_decimals: matches!(format.name(), "parquet" | "orc"),
            };
            let (schema, partition_columns, data) = user_schema_columns(user, &discovered, rules)?;
            check_user_schema(format.name(), &data)?;
            return Ok(FileListing {
                format,
                files: files.into(),
                schema,
                partition_columns: partition_columns.into(),
                options,
                path_roots,
            });
        }
        let partition_columns = partition_columns(&discovered, infer)?;
        if let Some((schema, declared)) = known {
            let partition_columns = declared_partitions(&schema, declared, &partition_columns)?;
            return Ok(FileListing {
                format,
                files: files.into(),
                schema,
                partition_columns: partition_columns.into(),
                options,
                path_roots,
            });
        }
        let inferred_from: &[FileRef] = all_files.as_deref().unwrap_or(&files);
        if inferred_from.is_empty() && !format.capabilities(&options).fixed_schema {
            return Err(UnableToInferSchema {
                format: display_name(format.name()),
            }
            .into());
        }
        let scan_options = krishiv_io::ScanOptions::for_read(&self.session, &options);
        let schema = if merge {
            // Every file's own schema, merged by column name in first-seen order; names match
            // under `spark.sql.caseSensitive` (default false), so `id` and `ID` are one column.
            let case_sensitive = self.case_sensitive();
            let mut merged: Option<SchemaRef> = None;
            for file in inferred_from {
                let one = match krishiv_io::infer_schema_cached(
                    format.as_ref(),
                    &self.io,
                    std::slice::from_ref(file),
                    &options,
                )
                .await
                {
                    Ok(one) => one,
                    // Spark's `readParquetFootersInParallel`: a footer the
                    // scan settings skip leaves the file out of the merge.
                    Err(e) => {
                        let e = e.into_error(&file.display_path());
                        if !scan_options.skips(&e) {
                            return Err(e);
                        }
                        tracing::warn!(path = file.display_path(), error = %e, "skipped a file whose schema cannot be read");
                        continue;
                    }
                };
                merged = Some(match merged {
                    None => one,
                    Some(m) => merge_file_schemas(format.name(), &m, &one, case_sensitive)?,
                });
            }
            let merged = merged.ok_or_else(|| {
                KrishivError::from(UnableToInferSchema {
                    format: display_name(format.name()),
                })
            })?;
            if format.name() == "vortex" {
                no_duplicate_columns(&merged, case_sensitive)?;
            }
            merged
        } else {
            match krishiv_io::infer_schema_cached(
                format.as_ref(),
                &self.io,
                inferred_from,
                &options,
            )
            .await
            {
                Ok(schema) => schema,
                Err(e) => {
                    // Without `mergeSchema` Spark's Parquet inference reads
                    // the first file alone: when the scan settings skip its
                    // error, nothing is left to infer from. Other formats
                    // read every file (CSV, JSON) or keep their own rule,
                    // so their errors stand.
                    let e = e.into_error(&inferred_from[0].display_path());
                    if format.name() != "parquet" || !scan_options.skips(&e) {
                        return Err(e);
                    }
                    tracing::warn!(path = inferred_from[0].display_path(), error = %e, "skipped a file whose schema cannot be read");
                    return Err(UnableToInferSchema {
                        format: display_name(format.name()),
                    }
                    .into());
                }
            }
        };
        let schema = with_partition_columns(&schema, &partition_columns, self.case_sensitive());
        Ok(FileListing {
            format,
            files: files.into(),
            schema,
            partition_columns: partition_columns.into(),
            options,
            path_roots,
        })
    }

    /// `spark.sql.caseSensitive` (default false).
    fn case_sensitive(&self) -> bool {
        self.session
            .get_unregistered("spark.sql.caseSensitive")
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
    }

    /// `spark.sql.sources.validatePartitionColumns` (default true).
    fn validates_partition_columns(&self) -> bool {
        self.session
            .get_unregistered("spark.sql.sources.validatePartitionColumns")
            .is_none_or(|v| !v.trim().eq_ignore_ascii_case("false"))
    }

    /// Whether partition values are typed by inference:
    /// `spark.sql.sources.partitionColumnTypeInference.enabled` (default
    /// true).
    fn infers_partition_types(&self) -> bool {
        self.session
            .get_unregistered("spark.sql.sources.partitionColumnTypeInference.enabled")
            .is_none_or(|v| !v.trim().eq_ignore_ascii_case("false"))
    }

    /// Whether the read skips partition discovery's base-path check: the `ignoreInvalidPartitionPaths` option,
    /// else `spark.sql.files.ignoreInvalidPartitionPaths` (default false).
    fn ignores_invalid_partition_paths(&self, options: &BTreeMap<String, OptionValue>) -> bool {
        let on = |v: &str| v.trim().eq_ignore_ascii_case("true");
        let option = options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("ignoreInvalidPartitionPaths"))
            .map(|(_, v)| v.as_plain().is_some_and(on));
        option.unwrap_or_else(|| {
            self.session
                .get_unregistered("spark.sql.files.ignoreInvalidPartitionPaths")
                .is_some_and(on)
        })
    }

    /// The read option `ignoreMissingFiles`, or else the session conf.
    fn ignores_missing_files(&self, options: &BTreeMap<String, OptionValue>) -> bool {
        let on = |v: &str| v.trim().eq_ignore_ascii_case("true");
        let option = options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("ignoreMissingFiles"))
            .map(|(_, v)| v.as_plain().is_some_and(on));
        option.unwrap_or_else(|| {
            self.session
                .get_unregistered("spark.sql.files.ignoreMissingFiles")
                .is_some_and(on)
        })
    }

    /// How many paths are listed at a time: as many as requests may run.
    fn width(&self) -> usize {
        self.io.config().max_concurrent_requests.max(1)
    }

    /// The files under the path or glob `p` of a read, and the root Spark prints them under.
    async fn list_root(
        &self,
        p: &OptionValue,
        options: &BTreeMap<String, OptionValue>,
        mode: &ListMode,
        missing_is_empty: bool,
    ) -> Result<(Vec<Listed>, Option<(StoreId, Path, String)>)> {
        let Some(text) = p.as_plain() else {
            return Err(unsupported("paths with credentials".to_owned()));
        };
        // `hf://` has no listing: a directory or a glob is refused with how to name files.
        krishiv_io::check_hf_file_path(text)?;
        // On Windows a local path is read in the locator's form before the glob check and the prefix
        // split: `C:\data\*.csv` lists `C:/data` (a `\` is a separator, not a glob escape), and a
        // verbatim path (`\\?\C:\x`, what `canonicalize` returns) is no glob, its `?` being part of
        // the prefix. Cloud URLs keep their text.
        let local;
        let text = if cfg!(windows) && scheme(text).is_none_or(|s| s.eq_ignore_ascii_case("file")) {
            local = local_text(text);
            local.as_str()
        } else {
            text
        };
        // The store is instantiated from the plan's option values
        // (plans stay pure data): the read's `fs.*` options override
        // the session configuration.
        let named = if krishiv_io::partition::glob::has_glob(text) {
            None
        } else {
            Some(self.paths.locate_with_options(text, options)?)
        };
        // A log that appears while a read lists is not the reader's conflict: list again.
        let mut tries = 0;
        let mut before: Option<String> = None;
        loop {
            let mut files = Vec::new();
            // Each try counts the files it leaves out from the start.
            let mode = &mode.with_left_out(Arc::default());
            let at = match &named {
                Some(at) => self
                    .list_path(at, mode, missing_is_empty, &mut files)
                    .await
                    .map(|()| at.clone()),
                None => self.list_glob(text, options, mode, &mut files).await,
            };
            match at {
                Ok(at) => {
                    mode.left_out.warn(&at);
                    return Ok((files, spark_root(&at)));
                }
                Err(e) if !may_pass(&e) => return Err(e),
                Err(e) if tries < READ_RELISTS => {
                    tries += 1;
                    before = Some(e.to_string());
                }
                Err(e) => return Err(gave_up(text, before.as_deref(), e)),
            }
        }
    }

    /// Adds the file `meta` that a read names itself (not through its directory) to `out`.
    fn named_file(
        at: &LocatedPath,
        mode: &ListMode,
        meta: &ObjectMeta,
        out: &mut Vec<Listed>,
    ) -> Result<()> {
        if at.path.filename().is_some_and(hidden) {
            return Ok(());
        }
        // The file's own directories above `at` count only with a basePath.
        let segs = if mode.base.is_some() {
            let parent = at.path.parts().count().saturating_sub(1);
            let probe = LocatedPath {
                store: at.store.clone(),
                path: Path::from_iter(at.path.parts().take(parent)),
                display: at.display.clone(),
            };
            Self::base_segments(&probe, mode, &[])?
        } else {
            Vec::new()
        };
        out.push((FileRef::from_meta(at.store.clone(), meta), segs));
        Ok(())
    }

    /// The files under every path `text` (a Hadoop glob) matches; each match
    /// is a root of its own, as in Spark, so partition discovery starts there.
    async fn list_glob(
        &self,
        text: &str,
        options: &BTreeMap<String, OptionValue>,
        mode: &ListMode,
        out: &mut Vec<Listed>,
    ) -> Result<LocatedPath> {
        let first = text.find(['*', '?', '[', '{']).unwrap_or(text.len());
        let cut = text[..first].rfind('/').map_or(0, |i| i + 1);
        let (prefix, rest) = text.split_at(cut);
        let glob = krishiv_io::partition::glob::Glob::parse(rest)
            .map_err(|e| unsupported(format!("the glob pattern {text}: {e}")))?;
        let at = self.paths.locate_with_options(prefix, options)?;
        let base = at.path.parts().count();
        let mut matched = std::collections::BTreeMap::new();
        // A glob under a logged directory (or below a logged `basePath`) expands over its committed
        // files only: an abandoned append's files would otherwise come back as roots of their own.
        // `outer` is the log's root depth and its files, keyed relative to that root.
        let own = Box::pin(self.committed_files(&at)).await?;
        let outer = match (own, &mode.base) {
            (Some(files), _) => Some((base, Arc::new(files))),
            // The nearest logged ancestor of the glob's prefix (it may sit between the base and the
            // prefix), else the base's own log or its ancestors'.
            (None, Some(root)) if at.path.prefix_matches(&root.path) => {
                match self.logged_ancestor(&at).await? {
                    Some(found) => Some(found),
                    None => self.base_log(root).await?,
                }
            }
            // A glob whose prefix is a partition directory of a logged root.
            (None, None) => self.logged_ancestor(&at).await?,
            _ => None,
        };
        // The committed files this glob covers: each must still be there, or a concurrent overwrite
        // deleted some and the read would silently lose rows.
        let mut expected: std::collections::BTreeSet<Vec<String>> =
            std::collections::BTreeSet::new();
        if let Some((root_depth, files)) = &outer {
            let at_parts: Vec<String> = at.path.parts().map(|p| p.as_ref().to_owned()).collect();
            for rel in files.keys() {
                let mut all: Vec<String> = at_parts[..*root_depth].to_vec();
                all.extend(rel.split('/').map(str::to_owned));
                if all.len() <= base || all[..base] != at_parts[..] {
                    continue;
                }
                let names: Vec<&str> = all[base..].iter().map(String::as_str).collect();
                if names.iter().any(|n| hidden(n)) {
                    continue;
                }
                if (1..=names.len()).any(|n| glob.matches(&names[..n])) {
                    expected.insert(all);
                }
            }
        }
        for meta in self.io.list(&at.store, &at.path).await? {
            let below: Vec<String> = meta
                .location
                .parts()
                .skip(base)
                .map(|p| p.as_ref().to_owned())
                .collect();
            if let Some((root_depth, files)) = &outer {
                let all: Vec<String> = meta
                    .location
                    .parts()
                    .map(|p| p.as_ref().to_owned())
                    .collect();
                let rel = all[(*root_depth).min(all.len())..].join("/");
                if !files.contains_key(&rel) {
                    let names: Vec<&str> = below.iter().map(String::as_str).collect();
                    if mode.reads(&names) && (1..=names.len()).any(|n| glob.matches(&names[..n])) {
                        mode.left_out.add(&meta.location);
                    }
                    continue;
                }
                expected.remove(&all);
            }
            // The file and each directory above it are candidates; a hidden name (`_krishiv_log`,
            // `.staging`) is never a root of its own, and nothing below one is a candidate.
            for n in 1..=below.len() {
                if below[..n].iter().any(|p| hidden(p)) {
                    break;
                }
                let names: Vec<&str> = below[..n].iter().map(String::as_str).collect();
                if glob.matches(&names) {
                    let (_, file) = matched.entry(below[..n].to_vec()).or_insert_with(|| {
                        (Path::from_iter(meta.location.parts().take(base + n)), None)
                    });
                    // An object that is also a directory's name is read as the file.
                    if n == below.len() {
                        *file = Some(meta.clone());
                    }
                }
            }
        }
        // An unlogged listing is rechecked: a first logged write may have made its log since.
        if outer.is_none() && self.log_appeared(&at, mode).await? {
            return Err(krishiv_common::error::KrishivConcurrentCommit {
                root: at.display.clone(),
                version: "the version this read started at".to_owned(),
            }
            .into());
        }
        if let Some(first) = expected.first() {
            return Err(committed_file_missing(
                &at,
                &first[base..].join("/"),
                expected.len(),
            ));
        }
        if matched.is_empty() {
            return Err(PathNotFound {
                path: format!("{}{rest}", at.display.trim_end_matches('/')),
            }
            .into());
        }
        let under_log = outer.is_some();
        let inner = ListMode {
            recursive: mode.recursive,
            base: mode.base.clone(),
            logged: outer,
            skip_foreign_dirs: mode.skip_foreign_dirs,
            skip_all_dirs: mode.skip_all_dirs,
            ignore_invalid: mode.ignore_invalid,
            ignore_missing: mode.ignore_missing,
            sink_log: false,
            // Under one log the listing above counted the files of every match already.
            left_out: if under_log {
                Arc::default()
            } else {
                Arc::clone(&mode.left_out)
            },
        };
        let mut dirs = Vec::new();
        for (names, (path, file)) in matched {
            let display = format!("{}/{}", at.display.trim_end_matches('/'), names.join("/"));
            let found = LocatedPath {
                store: at.store.clone(),
                path,
                display,
            };
            match file {
                // The listing above already says what a file is: no request for each.
                Some(meta) => Self::named_file(&found, &inner, &meta, out)?,
                None => dirs.push(found),
            }
        }
        in_order(
            &dirs,
            self.width(),
            |dir| -> BoxFuture<'_, Result<Vec<Listed>>> {
                Box::pin(async {
                    let mut files = Vec::new();
                    self.list_path(dir, &inner, false, &mut files).await?;
                    Ok(files)
                })
            },
            |files| out.extend(files),
        )
        .await?;
        Ok(at)
    }

    /// The `recursiveFileLookup` and `basePath` read options.
    fn list_mode(&self, options: &BTreeMap<String, OptionValue>) -> Result<ListMode> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v)
        };
        let recursive = get("recursiveFileLookup")
            .and_then(OptionValue::as_plain)
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
        let base = match get("basePath") {
            Some(v) => {
                let Some(text) = v.as_plain() else {
                    return Err(unsupported("paths with credentials".to_owned()));
                };
                Some(self.paths.locate_with_options(text, options)?)
            }
            None => None,
        };
        Ok(ListMode {
            recursive,
            base,
            logged: None,
            skip_foreign_dirs: false,
            skip_all_dirs: false,
            sink_log: false,
            ignore_invalid: self.ignores_invalid_partition_paths(options),
            ignore_missing: self.ignores_missing_files(options),
            left_out: Arc::default(),
        })
    }

    /// The `name=value` directories from `mode`'s base path down to the
    /// directories of `dirs` (those below `at`, already split).
    fn base_segments(at: &LocatedPath, mode: &ListMode, dirs: &[String]) -> Result<Vec<Segment>> {
        if mode.recursive {
            return Ok(Vec::new());
        }
        let mut names: Vec<String> = Vec::new();
        let mut display = at.display.clone();
        if let Some(base) = &mode.base {
            let base_parts: Vec<String> =
                base.path.parts().map(|p| p.as_ref().to_owned()).collect();
            let at_parts: Vec<String> = at.path.parts().map(|p| p.as_ref().to_owned()).collect();
            if at_parts.len() < base_parts.len() || at_parts[..base_parts.len()] != base_parts[..] {
                return Err(unsupported(format!(
                    "the basePath {} is not a parent of the path {}",
                    base.display, at.display
                )));
            }
            names.extend(at_parts[base_parts.len()..].iter().cloned());
            display = base.display.clone();
        }
        names.extend(dirs.iter().cloned());
        names
            .iter()
            .map(|dir| {
                parse_segment(dir).ok_or_else(|| {
                    unsupported(format!(
                        "reading the subdirectory {display}/{dir} (it is not a name=value partition directory)"
                    ))
                })
            })
            .collect()
    }

    /// The files the commit log of the directory `at` shows, `None` when it
    /// has no log.
    async fn committed_files(
        &self,
        at: &LocatedPath,
    ) -> Result<Option<BTreeMap<String, krishiv_io::commit_log::AddedFile>>> {
        let log = krishiv_io::commit_log::CommitLog::new(
            &self.io,
            at.store.clone(),
            at.path.clone(),
            at.display.clone(),
        );
        Ok(log
            .snapshot_if_exists()
            .await?
            .map(|snapshot| snapshot.files))
    }

    /// The log of the nearest ancestor of `at`, reached through `name=value` directories only (a
    /// partition directory read by its own path): the ancestor's depth and its committed files,
    /// `None` when no such ancestor has a log.
    async fn logged_ancestor(
        &self,
        at: &LocatedPath,
    ) -> Result<
        Option<(
            usize,
            Arc<BTreeMap<String, krishiv_io::commit_log::AddedFile>>,
        )>,
    > {
        let mut parts: Vec<PathPart<'_>> = at.path.parts().collect();
        let mut display = at.display.clone();
        while parts
            .last()
            .is_some_and(|name| parse_segment(name.as_ref()).is_some())
        {
            parts.pop();
            display = display
                .rsplit_once('/')
                .map_or_else(String::new, |(head, _)| head.to_owned());
            let parent = LocatedPath {
                store: at.store.clone(),
                path: Path::from_iter(parts.iter().cloned()),
                display: display.clone(),
            };
            if let Some(files) = Box::pin(self.committed_files(&parent)).await? {
                return Ok(Some((parts.len(), Arc::new(files))));
            }
        }
        Ok(None)
    }

    /// The log that applies to a read with `basePath` `base`: the base's own, else the nearest
    /// logged ancestor of the base reached through `name=value` directories.
    async fn base_log(
        &self,
        base: &LocatedPath,
    ) -> Result<
        Option<(
            usize,
            Arc<BTreeMap<String, krishiv_io::commit_log::AddedFile>>,
        )>,
    > {
        if let Some(files) = Box::pin(self.committed_files(base)).await? {
            return Ok(Some((base.path.parts().count(), Arc::new(files))));
        }
        self.logged_ancestor(base).await
    }

    /// Whether a commit log exists now for `at` (or for the `basePath` root above it): checked after an
    /// unlogged listing, because a first logged write to an existing directory creates its log before
    /// its tasks write files, so a listing taken in between would accept uncommitted files.
    async fn log_appeared(&self, at: &LocatedPath, mode: &ListMode) -> Result<bool> {
        if Box::pin(self.committed_files(at)).await?.is_some() {
            return Ok(true);
        }
        match &mode.base {
            // The same order as the read itself: the nearest logged ancestor of the path (it may sit
            // between the base and the path), then the base's own log and its ancestors'.
            Some(root) if at.path.prefix_matches(&root.path) => {
                if self.logged_ancestor(at).await?.is_some() {
                    return Ok(true);
                }
                Ok(self.base_log(root).await?.is_some())
            }
            Some(_) => Ok(false),
            None => Ok(self.logged_ancestor(at).await?.is_some()),
        }
    }

    /// Adds the files `at` names to `out` (none when it is absent and `missing_is_empty`), each with the `name=value`
    /// directories between `at` and the file.
    async fn list_path(
        &self,
        at: &LocatedPath,
        mode: &ListMode,
        missing_is_empty: bool,
        out: &mut Vec<Listed>,
    ) -> Result<()> {
        if let Some(meta) = self.io.head(&at.store, &at.path).await? {
            return Self::named_file(at, mode, &meta, out);
        }
        // `hf://` cannot be asked whether a directory exists (the store has no listing, and the
        // probe answers 403 with an HTML page): a named file that is not there is not found.
        let hf = at
            .display
            .get(..5)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("hf://"));
        // A catalog table whose location is not made yet (an external
        // table's first write makes it) holds no rows.
        let not_found = || {
            if missing_is_empty {
                return Ok(());
            }
            Err(PathNotFound {
                path: at.display.clone(),
            }
            .into())
        };
        if hf {
            return not_found();
        }
        let base = at.path.parts().count();
        // A directory with a commit log shows only the files committed there.
        // Boxed: the listing future sits on deep recursion paths (nested
        // scripts), so it must stay small.
        let committed = Box::pin(self.committed_files(at)).await?;
        // A directory below a logged root (a partition subdirectory read with `basePath`, or a glob match)
        // shows only the files that root committed.
        let inherited = match (&committed, &mode.logged, &mode.base) {
            (None, Some(logged), _) => Some(logged.clone()),
            // The nearest logged ancestor of the directory itself (it may sit between the base and
            // the directory), else the base's own log or the base's ancestors'.
            (None, None, Some(base)) => match self.logged_ancestor(at).await? {
                Some(found) => Some(found),
                None => self.base_log(base).await?,
            },
            // A partition directory read by its own path: the log of the root above it.
            (None, None, None) => self.logged_ancestor(at).await?,
            _ => None,
        };
        let listed = match Box::pin(self.io.list_directory(&at.store, &at.path)).await? {
            Some(listed) => listed,
            // It went after its log was read: the check of the committed files below reports that.
            None if committed.is_some() => Vec::new(),
            None => return not_found(),
        };
        // The output of Spark's streaming file sink: the files its log lists.
        let sunk = match (&committed, &inherited) {
            (None, None) if mode.sink_log => {
                Box::pin(self.sink_log_files(at, &listed, mode.ignore_missing)).await?
            }
            _ => None,
        };
        // The listed files of the log that are there, as it names them.
        let mut seen: HashSet<&str> = HashSet::new();
        let first_out = out.len();
        let left_out = |meta: &ObjectMeta| {
            let below: Vec<_> = meta.location.parts().skip(base).collect();
            let names: Vec<&str> = below.iter().map(AsRef::as_ref).collect();
            if mode.reads(&names) {
                mode.left_out.add(&meta.location);
            }
        };
        let mut foreign_dir = false;
        let mut nested_partitions = false;
        for meta in listed {
            let below: Vec<_> = meta.location.parts().skip(base).collect();
            if below.iter().any(|p| hidden(p.as_ref())) {
                continue;
            }
            // `_metadata` and `_common_metadata` are listed for schema inference but are not data
            // (`isDataPath`), and a directory holding only them is no leaf of the layout.
            if below.last().is_some_and(|p| !is_data_path(p.as_ref())) {
                continue;
            }
            if let Some(files) = &committed {
                let rel = below
                    .iter()
                    .map(AsRef::as_ref)
                    .collect::<Vec<_>>()
                    .join("/");
                let Some((rel, _)) = files.get_key_value(&rel) else {
                    left_out(&meta);
                    continue;
                };
                seen.insert(rel);
            } else if let Some((root_base, files)) = &inherited {
                // Below a logged directory a glob matched: only its committed files.
                let rel = meta
                    .location
                    .parts()
                    .skip(*root_base)
                    .map(|p| p.as_ref().to_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                let Some((rel, _)) = files.get_key_value(&rel) else {
                    left_out(&meta);
                    continue;
                };
                seen.insert(rel);
            } else if let Some(files) = &sunk {
                let rel = below
                    .iter()
                    .map(AsRef::as_ref)
                    .collect::<Vec<_>>()
                    .join("/");
                if !files.contains(&rel) {
                    continue;
                }
            }
            let dirs = below.len().saturating_sub(1);
            let names: Vec<String> = below[..dirs]
                .iter()
                .map(|p| p.as_ref().to_owned())
                .collect();
            // A catalog table: a directory that is not a `name=value`
            // partition directory holds none of its files (Spark 4.2.0 reads
            // neither an unpartitioned table's subdirectories nor a partitioned
            // one's unregistered locations). Any other read refuses it.
            if (mode.skip_all_dirs && !names.is_empty())
                || (mode.skip_foreign_dirs && names.iter().any(|d| parse_segment(d).is_none()))
            {
                continue;
            }
            // A read by path (Spark 4.2.0): the files of a directory that is not a `name=value`
            // partition directory are not read; beside partition directories it is
            // `CONFLICTING_DIRECTORY_STRUCTURES`.
            if !mode.recursive && names.iter().any(|d| parse_segment(d).is_none()) {
                foreign_dir = true;
                // Partition directories below the foreign one are a second base of the layout.
                if let Some(at) = names.iter().position(|d| parse_segment(d).is_none()) {
                    nested_partitions |= names[at + 1..].iter().any(|d| parse_segment(d).is_some());
                }
                continue;
            }
            let segments = Self::base_segments(at, mode, &names)?;
            out.push((FileRef::from_meta(at.store.clone(), &meta), segments));
        }
        if foreign_dir
            && !mode.ignore_invalid
            && (nested_partitions || out[first_out..].iter().any(|(_, segs)| !segs.is_empty()))
        {
            return Err(krishiv_common::error::ConflictingDirectoryStructures {
                discovered_base_paths: format!("\n\t{}\n", at.display),
            }
            .into());
        }
        if committed.is_none() && inherited.is_none() && self.log_appeared(at, mode).await? {
            return Err(krishiv_common::error::KrishivConcurrentCommit {
                root: at.display.clone(),
                version: "the version this read started at".to_owned(),
            }
            .into());
        }
        // A committed file that is gone (another tool or a concurrent overwrite deleted it) must not
        // shrink the read silently. The root's snapshot lists the files of a directory below it too.
        let mut prefix = String::new();
        let logged = match (&committed, &inherited) {
            (Some(files), _) => Some(files),
            (None, Some((root_base, files))) => {
                for part in at.path.parts().skip(*root_base) {
                    prefix.push_str(part.as_ref());
                    prefix.push('/');
                }
                Some(files.as_ref())
            }
            (None, None) => None,
        };
        let mut missing = logged
            .into_iter()
            .flat_map(BTreeMap::keys)
            .filter_map(|rel| Some((rel, rel.strip_prefix(&prefix)?)))
            .filter(|(rel, _)| !seen.contains(rel.as_str()))
            .map(|(_, below)| below);
        if let Some(first) = missing.next() {
            return Err(committed_file_missing(at, first, 1 + missing.count()));
        }
        Ok(())
    }
}

/// Spark's `StructType.merge`: the columns of `a`, then those only in `b`;
/// a column in both keeps its type (structs merge field by field, decimals of
/// one scale take the larger precision) and is nullable if either is.
///
/// # Errors
/// `CANNOT_MERGE_SCHEMAS` naming both schemas when a column has two types,
/// caused by `CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE` naming that column's types
/// (Spark's `SchemaMergeUtils`).
fn merge_schemas(a: &SchemaRef, b: &SchemaRef, case_sensitive: bool) -> Result<SchemaRef> {
    let refused = |x: &FieldRef, y: &FieldRef| schemas_refused(a, b, x, y);
    let fields = merge_fields(a.fields(), b.fields(), case_sensitive, &refused)?;
    Ok(Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        a.metadata().clone(),
    )))
}

/// `CANNOT_MERGE_SCHEMAS` for `a` and `b`, caused by the types of their columns `x` and `y`.
fn schemas_refused(a: &SchemaRef, b: &SchemaRef, x: &FieldRef, y: &FieldRef) -> KrishivError {
    let sql = |s: &SchemaRef| {
        let t = arrow_schema::DataType::Struct(s.fields().clone());
        sql_type(&arrow_schema::Field::new("s", t, true))
    };
    KrishivError::from(CannotMergeSchemas {
        left: sql(a),
        right: sql(b),
    })
    .with_cause(merge_refusal(x, x.data_type(), y, y.data_type()).into())
}

/// The merged columns of `a` and `b`. `refused` words the error of a column
/// both have whose types do not merge.
fn merge_fields(
    a: &arrow_schema::Fields,
    b: &arrow_schema::Fields,
    case_sensitive: bool,
    refused: &dyn Fn(&FieldRef, &FieldRef) -> KrishivError,
) -> Result<Vec<FieldRef>> {
    let same = |x: &str, y: &str| {
        if case_sensitive {
            x == y
        } else {
            x.eq_ignore_ascii_case(y)
        }
    };
    let mut out: Vec<FieldRef> = Vec::with_capacity(a.len());
    for f in a {
        match b.iter().find(|g| same(g.name(), f.name())) {
            None => out.push(Arc::clone(f)),
            Some(g) => {
                out.push(merge_field(f, g, case_sensitive).map_err(|_| refused(f, g))?);
            }
        }
    }
    out.extend(
        b.iter()
            .filter(|g| !a.iter().any(|f| same(f.name(), g.name())))
            .cloned(),
    );
    Ok(out)
}

fn merge_field(a: &FieldRef, b: &FieldRef, case_sensitive: bool) -> Result<FieldRef> {
    use arrow_schema::DataType as Arrow;
    let nullable = a.is_nullable() || b.is_nullable();
    if let Some(wider) = wider_interval(a, b) {
        return Ok(Arc::new(wider.with_nullable(nullable)));
    }
    let data_type = match (a.data_type(), b.data_type()) {
        // TIMESTAMP(p) and TIMESTAMP_NTZ(p) share one Arrow type and differ in field metadata;
        // Spark 4.3 merges only equal precisions (`StructType.mergeInternal`, no widening case).
        (x @ Arrow::Timestamp(arrow_schema::TimeUnit::Nanosecond, _), y)
            if x == y && nanos_precision(a) != nanos_precision(b) =>
        {
            return Err(merge_refusal(a, x, b, y).into());
        }
        (x, y) if x == y => x.clone(),
        (Arrow::Struct(x), Arrow::Struct(y)) => {
            // The top-level column words the refusal, so this one is replaced.
            let refused = |f: &FieldRef, g: &FieldRef| {
                merge_refusal(f, f.data_type(), g, g.data_type()).into()
            };
            Arrow::Struct(merge_fields(x, y, case_sensitive, &refused)?.into())
        }
        // Collections merge their element (or key and value) types the same way.
        (Arrow::List(x), Arrow::List(y)) => Arrow::List(merge_field(x, y, case_sensitive)?),
        (Arrow::LargeList(x), Arrow::LargeList(y)) => {
            Arrow::LargeList(merge_field(x, y, case_sensitive)?)
        }
        (Arrow::Map(x, sorted), Arrow::Map(y, _)) => {
            Arrow::Map(merge_field(x, y, case_sensitive)?, *sorted)
        }
        (x, y) => match wider_decimal(x, y) {
            Some(wider) => wider,
            None => return Err(merge_refusal(a, x, b, y).into()),
        },
    };
    Ok(Arc::new(
        a.as_ref()
            .clone()
            .with_data_type(data_type)
            .with_nullable(nullable),
    ))
}

/// Of two decimals of one scale, the type with the larger precision (on the
/// carrier that precision uses), which reads both.
fn wider_decimal(
    x: &arrow_schema::DataType,
    y: &arrow_schema::DataType,
) -> Option<arrow_schema::DataType> {
    use arrow_schema::DataType as Arrow;
    let parts = |t: &Arrow| match t {
        Arrow::Decimal32(p, s) | Arrow::Decimal64(p, s) | Arrow::Decimal128(p, s) => Some((*p, *s)),
        _ => None,
    };
    let ((p, s), (q, t)) = (parts(x)?, parts(y)?);
    (s == t).then(|| if p >= q { x.clone() } else { y.clone() })
}

/// Column `a` retyped to the interval range covering both ranges, when `a` and `b` are
/// year-month intervals or both day-time intervals (Spark's `StructType.mergeInternal`).
/// Each family has one Arrow type, so the ranges differ only in field metadata.
fn wider_interval(a: &FieldRef, b: &FieldRef) -> Option<arrow_schema::Field> {
    if a.data_type() != b.data_type() {
        return None;
    }
    let merged = match (
        DataType::from_arrow_field(a).ok()?,
        DataType::from_arrow_field(b).ok()?,
    ) {
        (
            DataType::YearMonthInterval { start, end },
            DataType::YearMonthInterval { start: s, end: e },
        ) => DataType::YearMonthInterval {
            start: start.min(s),
            end: end.max(e),
        },
        (
            DataType::DayTimeInterval { start, end },
            DataType::DayTimeInterval { start: s, end: e },
        ) => DataType::DayTimeInterval {
            start: start.min(s),
            end: end.max(e),
        },
        _ => return None,
    };
    let tagged = merged.to_arrow_field(a.name(), a.is_nullable());
    let mut metadata = a.metadata().clone();
    metadata.remove(SPARK_TYPE_METADATA_KEY);
    for (key, value) in tagged.metadata() {
        metadata.insert(key.clone(), value.clone());
    }
    let mut field = tagged;
    field.set_metadata(metadata);
    Some(field)
}

/// The precision of a TIMESTAMP(p) / TIMESTAMP_NTZ(p) field (`None` for any other field).
fn nanos_precision(f: &FieldRef) -> Option<u8> {
    match DataType::from_arrow_field(f) {
        Ok(DataType::TimestampNanos { precision } | DataType::TimestampNtzNanos { precision }) => {
            Some(precision)
        }
        _ => None,
    }
}

/// `CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE` for fields `a` (type `x`) and `b` (type `y`), each
/// type in its SQL form (the field's metadata gives a timestamp its precision).
fn merge_refusal(
    a: &FieldRef,
    x: &arrow_schema::DataType,
    b: &FieldRef,
    y: &arrow_schema::DataType,
) -> CannotMergeIncompatibleDataType {
    let sql = |f: &FieldRef, t: &arrow_schema::DataType| {
        let field =
            arrow_schema::Field::new(f.name(), t.clone(), true).with_metadata(f.metadata().clone());
        sql_type(&field)
    };
    CannotMergeIncompatibleDataType {
        left: sql(a, x),
        right: sql(b, y),
    }
}

/// A field's type as Spark's messages quote it: `"INT"`.
fn sql_type(f: &arrow_schema::Field) -> String {
    let sql = DataType::from_arrow_field(f).map_or_else(|_| f.data_type().to_string(), |d| d.sql());
    format!("\"{sql}\"")
}

/// A listed file and the `name=value` directories between its root and it.
type Listed = (FileRef, Vec<Segment>);

/// How a read lists files: `recursiveFileLookup` (every file below the
/// paths, no partition discovery) and `basePath` (where partition discovery
/// starts).
#[derive(Clone)]
struct ListMode {
    recursive: bool,
    base: Option<LocatedPath>,
    /// Set while a glob under a directory with a commit log is expanded: how many path parts that
    /// directory has, and the files committed in it. Matched roots below it list only those files.
    logged: Option<(
        usize,
        Arc<BTreeMap<String, krishiv_io::commit_log::AddedFile>>,
    )>,
    /// A catalog table's listing: files under a directory that is not a
    /// `name=value` partition directory are skipped, not refused.
    skip_foreign_dirs: bool,
    /// An unpartitioned catalog table's listing: every subdirectory is
    /// skipped, `name=value` ones too (its files are its root's).
    skip_all_dirs: bool,
    /// `ignoreInvalidPartitionPaths`: a directory that is not `name=value` beside partition
    /// directories is skipped without `CONFLICTING_DIRECTORY_STRUCTURES` (Spark 4.2.0).
    ignore_invalid: bool,
    /// `ignoreMissingFiles`: a file a commit log lists that is gone is left out.
    ignore_missing: bool,
    /// The read is of one plain directory, whose `_spark_metadata` log (if any) lists its files.
    sink_log: bool,
    /// The data files this listing leaves out because the commit log does not list them.
    left_out: Arc<LeftOut>,
}

impl ListMode {
    /// This mode with the files it leaves out noted in `left_out`.
    fn with_left_out(&self, left_out: Arc<LeftOut>) -> Self {
        Self {
            left_out,
            ..self.clone()
        }
    }

    /// Whether a read without a commit log would read the file at `names` (the parts below the
    /// path read): neither hidden nor metadata, and in no directory this mode skips.
    fn reads(&self, names: &[&str]) -> bool {
        let dirs = &names[..names.len().saturating_sub(1)];
        names.last().is_some_and(|n| is_data_path(n))
            && !names.iter().any(|n| hidden(n))
            && !(self.skip_all_dirs && !dirs.is_empty())
            && (self.recursive || dirs.iter().all(|d| parse_segment(d).is_some()))
    }
}

/// The partition columns of a permanent table and the partitions its
/// catalog registered, which a read of it lists ([`FileReads::listing_known`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KnownPartitions {
    /// The partition columns, in partition order (the table's last columns).
    pub columns: Vec<String>,
    /// Each registered partition's values in partition order, as the
    /// directory names hold them unescaped (`None` for the default
    /// partition, NULL).
    pub registered: Vec<Vec<Option<String>>>,
}

/// The partition columns of a known table: its `declared` columns, the
/// last of `schema`, typed as declared, when the partition columns
/// `discovered` from its files name exactly those (in order); none when there
/// are no partition directories (an empty or unpartitioned table). The
/// listing has kept the registered partitions' files only (`is_registered`,
/// as Spark's `CatalogFileIndex` reads only the registered locations), so a
/// mismatch is left only for an unpartitioned table with partition
/// directories. A partition column of a type whose directory
/// value the scan does not read yet is refused (only strings, integers, dates
/// and timestamps without a zone are: a timestamp with a zone is local time in
/// the session zone, which the scan does not have).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` in those cases.
fn declared_partitions(
    schema: &SchemaRef,
    declared: &KnownPartitions,
    discovered: &[FieldRef],
) -> Result<Vec<FieldRef>> {
    use arrow_schema::DataType as T;
    if discovered.is_empty() {
        return Ok(Vec::new());
    }
    let mismatch =
        || unsupported("reading the subdirectory of a table (partition discovery)".to_owned());
    let names = &declared.columns;
    let fields = schema.fields();
    if names.len() != discovered.len() || names.len() > fields.len() {
        return Err(mismatch());
    }
    let tail = &fields[fields.len() - names.len()..];
    let mut out = Vec::with_capacity(tail.len());
    for ((field, name), found) in tail.iter().zip(names).zip(discovered) {
        if !field.name().eq_ignore_ascii_case(name) || !name.eq_ignore_ascii_case(found.name()) {
            return Err(mismatch());
        }
        if !matches!(
            field.data_type(),
            T::Utf8
                | T::Utf8View
                | T::Int8
                | T::Int16
                | T::Int32
                | T::Int64
                | T::Date32
                | T::Timestamp(_, None)
        ) {
            return Err(unsupported(format!(
                "reading the partition column {} of type {} of a table",
                field.name(),
                field.data_type()
            )));
        }
        out.push(Arc::clone(field));
    }
    Ok(out)
}

/// Whether a file's partition directories (`segs`) are one of the
/// `registered` partitions: exactly the declared `columns`, in order and as
/// written (Spark reads the exact location `<root>/p=1`, never `P=1`), with
/// registered values.
fn is_registered(
    columns: &[String],
    registered: &HashSet<&[Option<String>]>,
    segs: &[Segment],
) -> bool {
    if segs.len() != columns.len()
        || !segs
            .iter()
            .zip(columns)
            .all(|((name, _), column)| name == column)
    {
        return false;
    }
    let values: Vec<Option<String>> = segs.iter().map(|(_, v)| v.clone()).collect();
    registered.contains(values.as_slice())
}

/// The schema of an inferred read: the files' `schema` with the partition
/// columns, as Spark 4.2.0's `HadoopFsRelation` combines them. A data
/// column that has a partition column's name (compared under
/// `case_sensitive`) keeps its position and takes the partition column's
/// name, type and value (from the directory); the other partition columns
/// come last, in directory order.
fn with_partition_columns(
    schema: &SchemaRef,
    partitions: &[FieldRef],
    case_sensitive: bool,
) -> SchemaRef {
    if partitions.is_empty() {
        return Arc::clone(schema);
    }
    let same = |a: &str, b: &str| {
        if case_sensitive {
            a == b
        } else {
            krishiv_types::equals_ignore_case(a, b)
        }
    };
    let mut placed = vec![false; partitions.len()];
    let mut fields: Vec<FieldRef> = Vec::with_capacity(schema.fields().len() + partitions.len());
    for f in schema.fields() {
        match partitions.iter().position(|p| same(f.name(), p.name())) {
            Some(i) => {
                placed[i] = true;
                fields.push(Arc::clone(&partitions[i]));
            }
            None => fields.push(Arc::clone(f)),
        }
    }
    fields.extend(
        partitions
            .iter()
            .zip(&placed)
            .filter(|(_, placed)| !**placed)
            .map(|(p, _)| Arc::clone(p)),
    );
    Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ))
}

/// The columns of a listing's schema.
fn listing_columns(listing: &FileListing) -> std::result::Result<Vec<TableColumn>, KrishivError> {
    listing
        .schema
        .fields()
        .iter()
        .map(|f| {
            Ok(TableColumn {
                name: f.name().clone(),
                data_type: DataType::from_arrow_field(f)?,
                nullable: f.is_nullable(),
                char_varchar: None,
            })
        })
        .collect()
}

impl FileSchemaResolver for FileReads {
    /// The located path's qualified form (`file:/abs/path`); a path with
    /// credentials stays as written (its read is refused).
    /// The located path's qualified form; a path with credentials stays as
    /// written (its read is refused). Qualifying never builds a store, so it
    /// needs no options and never fails on store configuration: the store is
    /// instantiated at listing from the read's options.
    fn qualify(&self, path: &OptionValue) -> std::result::Result<OptionValue, KrishivError> {
        match path.as_plain() {
            // Not the working directory: Spark refuses the empty location of `` parquet.`` `` as
            // `INVALID_EMPTY_LOCATION`. A DataFrame or Connect read of `""` reaches this too; Spark 4.2 raises a
            // plain `IllegalArgumentException` (no error class) there, and reading the working directory was wrong.
            Some("") => Err(InvalidEmptyLocation {
                location: String::new(),
            }
            .into()),
            Some(text) => Ok(OptionValue::from_user(
                "path",
                self.paths.qualified_display(text)?,
            )),
            None => Ok(path.clone()),
        }
    }

    fn source_kind(&self, name: &str) -> SourceKind {
        let name = name.to_ascii_lowercase();
        if is_spark_file_source(&name) || self.formats.contains(&name) {
            SourceKind::File
        } else if SPARK_OTHER_SOURCES.contains(&name.as_str()) {
            SourceKind::Other
        } else {
            SourceKind::Unknown
        }
    }

    fn infer<'a>(
        &'a self,
        format: &'a str,
        paths: &'a [OptionValue],
        options: &'a BTreeMap<String, OptionValue>,
    ) -> BoxFuture<'a, std::result::Result<Vec<TableColumn>, KrishivError>> {
        Box::pin(async move {
            // Spark's `ResolveSQLOnFile` refuses these before it lists anything.
            for text in paths.iter().filter_map(OptionValue::as_plain) {
                check_sql_location(text)?;
            }
            let listing = self.listing(format, paths, options).await?;
            listing_columns(&listing)
        })
    }

    fn with_schema<'a>(
        &'a self,
        format: &'a str,
        paths: &'a [OptionValue],
        options: &'a BTreeMap<String, OptionValue>,
        schema: &'a StructType,
    ) -> BoxFuture<'a, std::result::Result<Vec<TableColumn>, KrishivError>> {
        Box::pin(async move {
            for text in paths.iter().filter_map(OptionValue::as_plain) {
                check_sql_location(text)?;
            }
            let listing = self
                .listing_with_schema(format, paths, options, Some(schema))
                .await?;
            listing_columns(&listing)
        })
    }

    fn read_descriptor<'a>(
        &'a self,
        path: &'a str,
        qualified: &'a OptionValue,
    ) -> BoxFuture<'a, Result<Vec<u8>, KrishivError>> {
        Box::pin(self.descriptor(path, qualified))
    }
}

/// The error Spark raises for a `` format.`location` `` on `http` or `https`: `FAILED_READ_FILE.UNSUPPORTED_FILE_SYSTEM`
/// (Hadoop's HTTP file systems do not implement `listStatus`).
fn check_sql_location(text: &str) -> Result<()> {
    let class = match scheme(text) {
        Some("http") => "org.apache.hadoop.fs.http.HttpFileSystem",
        Some("https") => "org.apache.hadoop.fs.http.HttpsFileSystem",
        _ => return Ok(()),
    };
    Err(FailedReadFileUnsupportedFileSystem {
        path: text.to_owned(),
        file_system_class: class.to_owned(),
        method: "listStatus".to_owned(),
    }
    .into())
}

/// Whether Spark skips a file or directory named `name`: `HadoopFSUtils.shouldFilterOutPathName`
/// (v4.2.0): names starting with `_` (unless they hold `=`) or `.`, and `._COPYING_` files, except
/// the names starting with `_common_metadata` or `_metadata`.
fn hidden(name: &str) -> bool {
    let exclude = name.starts_with('_') && !name.contains('=')
        || name.starts_with('.')
        || name.ends_with("._COPYING_");
    let include = name.starts_with("_common_metadata") || name.starts_with("_metadata");
    exclude && !include
}

/// Spark's `PartitioningAwareFileIndex.isDataPath`: not a name starting with `_` (unless it holds `=`)
/// or `.`.
fn is_data_path(name: &str) -> bool {
    !(name.starts_with('_') && !name.contains('=') || name.starts_with('.'))
}

/// A format as Spark names it in messages (`Parquet`, `JSON`).
fn display_name(format: &str) -> String {
    match format {
        "parquet" => "Parquet".to_owned(),
        "avro" => "Avro".to_owned(),
        "orc" => "ORC".to_owned(),
        "json" => "JSON".to_owned(),
        "csv" => "CSV".to_owned(),
        "text" => "Text".to_owned(),
        "vortex" => "Vortex".to_owned(),
        other => other.to_owned(),
    }
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing; never runs on a compute worker"
)]
mod listing_tests;
