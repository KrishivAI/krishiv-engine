// SPDX-License-Identifier: Apache-2.0
//! The `add_files` procedure as Iceberg 1.12.0's `AddFilesProcedure`: the data files of a folder, of one file or of
//! a session catalog table become data files of an Iceberg table, in place. No byte of them is copied, so nothing
//! here ever deletes one, whatever the outcome of the commit.
//!
//! The steps, in Java's order (the order decides which error a wrong call gets):
//! 1. a table without `schema.name-mapping.default` gets one from its schema, in a commit of its own that stays when
//!    a later step fails;
//! 2. the source's partition columns pick the partition spec: the first, by id, whose fields are all identities of the
//!    same names in the same order;
//! 3. the partition filter is checked, then applied to the partitions;
//! 4. files the table already holds are refused, unless `check_duplicate_files` is false;
//! 5. the files' footers give their metrics, and one append commits them.
//!
//! Goldens: `tests/fixtures/iceberg-1.12.0/add-files/`.

mod metrics;
pub(super) mod name_mapping;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Instant;

use futures::stream::{self, StreamExt, TryStreamExt};
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, DataFileFormat, FormatVersion, ManifestContentType, PartitionSpec, TableMetadata,
    Transform,
};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{KrishivError, KrishivIcebergProcedureArgument};
use krishiv_io::partition::DEFAULT_PARTITION;
use krishiv_io::partition::discover::{Leaf, resolve_layout};
use krishiv_io::{
    FileRef, FormatOptions, FormatRegistry, MetadataNeeds, ScalarValue, Segment, constant_column,
    parse_segment,
};
use krishiv_plan::procedure::ProcedureSource;

use super::super::append::{
    CHANGED_PARTITION_COUNT, PARTITION_SUMMARIES_INCLUDED, WriteIds, write_new_manifests,
};
use super::super::commit::{
    Budget, CommitClock, CommitContext, CommitOutcome, CommitTable, commit_validated, refused_error,
};
use super::super::data_file::{WrittenDataFile, data_file_as, partition_tuple};
use super::super::manifest_read::read_manifest;
use super::super::scan::{parse_manifest, read_manifest_files, schema_fields};
use super::super::sink::{Written, random_uuid, snapshot_id};
use super::super::storage::Registered;
use super::super::types::{parse_name_mapping, spark_type};
use super::super::validate::Validation;
use super::super::write::value_at;
use super::ProcedureTables;
use crate::plan::file_metrics::FileMetrics;
use crate::plan::{EntryStatus, WriterMetrics};

/// The property holding a table's name mapping.
pub(super) const NAME_MAPPING: &str = "schema.name-mapping.default";
/// The property that lets a v1 table's manifests leave out the snapshot id.
const ID_INHERITANCE: &str = "compatibility.snapshot-id-inheritance.enabled";
/// Footers read at once at most, whatever `parallelism` asks for.
const MAX_PARALLELISM: usize = 64;

/// A partition the catalog tracks: its values as text, by column name, and its location.
pub(crate) type TrackedPartition = (Vec<(String, String)>, String);
/// A source file and the values of its partition; none for an unpartitioned table.
type Chosen<'a> = (&'a Found, Vec<Option<ScalarValue>>);

/// A session catalog table whose files `add_files` imports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceTable {
    /// The folder of the table's files.
    pub location: String,
    /// The Hive serde, when the catalog knows one.
    pub serde: Option<String>,
    /// The provider (`parquet`), `None` for a view.
    pub provider: Option<String>,
    /// The partition columns, in order.
    pub partition_columns: Vec<String>,
    /// The partitions the catalog tracks, values by column name and location; only these are imported, as Spark.
    /// `None` when the catalog tracks none, and the partitions are then the table's `key=value` folders.
    pub partitions: Option<Vec<TrackedPartition>>,
}

impl From<&ProcedureSource> for SourceTable {
    fn from(source: &ProcedureSource) -> Self {
        Self {
            location: source.location.clone(),
            serde: None,
            provider: source.provider.clone(),
            partition_columns: source.partition_columns.clone(),
            partitions: Some(source.partitions.clone()),
        }
    }
}

impl SourceTable {
    /// The files' format, as `SparkTableUtil.resolveFileFormat`: a known serde wins over the provider.
    fn format(&self) -> Result<String, KrishivError> {
        let serde = self.serde.as_deref().unwrap_or("unknown");
        let lower = serde.to_lowercase();
        if let Some(known) = ["parquet", "avro", "orc"]
            .iter()
            .find(|f| lower.contains(**f))
        {
            return Ok((*known).to_owned());
        }
        self.provider.clone().ok_or_else(|| {
            argument(format!(
                "Could not determine table format from serde {serde} and no provider set"
            ))
        })
    }
}

/// The target table and what a commit to it needs.
pub(super) struct Target<'a> {
    pub(super) registered: &'a Registered,
    pub(super) table: &'a dyn CommitTable,
    pub(super) io: &'a FileIO,
    pub(super) clock: &'a dyn CommitClock,
    pub(super) max_metadata_bytes: u64,
}

/// The procedure's arguments after `table`.
pub(super) struct Request {
    /// `source_table` as written.
    pub(super) source: String,
    pub(super) filter: Vec<(String, String)>,
    pub(super) check_duplicates: bool,
    /// Skip a tracked partition without files instead of refusing it (`snapshot` only).
    pub(super) ignore_missing_files: bool,
    /// Refuse a file whose own field ids are not the table's (`snapshot` only; `add_files` takes it as Java does).
    pub(super) refuse_other_ids: bool,
    pub(super) parallelism: usize,
}

/// The procedure's result row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Added {
    pub(super) files: i64,
    pub(super) changed_partitions: Option<i64>,
}

/// One data file found under the source.
struct Found {
    /// Its folder, as a URI without a trailing slash.
    folder: String,
    uri: String,
    file: FileRef,
    segments: Vec<Segment>,
}

/// One partition to import: its values by spec field, and the folder of its first file.
struct Partition {
    values: Vec<Option<ScalarValue>>,
    folder: String,
}

pub(super) fn argument(message: impl Into<String>) -> KrishivError {
    KrishivIcebergProcedureArgument {
        message: message.into(),
    }
    .into()
}

/// The parts of a table identifier; a part may be quoted with backticks, a doubled one standing for itself, and a
/// quoted part may be empty.
pub(super) fn identifier(text: &str) -> Vec<String> {
    let (mut parts, mut part) = (Vec::new(), String::new());
    let mut quoted = false;
    let mut chars = text.trim().chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '`' if quoted && chars.peek() == Some(&'`') => {
                chars.next();
                part.push('`');
            }
            '`' => quoted = !quoted,
            '.' if !quoted => parts.push(std::mem::take(&mut part)),
            c => part.push(c),
        }
    }
    parts.push(part);
    parts
}

/// Runs the procedure on an opened table.
pub(super) async fn run(
    target: &Target<'_>,
    tables: &dyn ProcedureTables,
    session: Option<&ProcedureSource>,
    request: &Request,
) -> Result<Added, KrishivError> {
    let meta = ensure_name_mapping(target).await?;
    let parts = identifier(&request.source);
    if let [format, path] = parts.as_slice()
        && ["orc", "parquet", "avro"]
            .iter()
            .any(|f| f.eq_ignore_ascii_case(format))
    {
        return import_files(target, &meta, request, format, path).await;
    }
    // The session catalog's table wins over one of the same name in the procedure's catalog.
    let source = match session {
        Some(source) => Some(SourceTable::from(source)),
        None => tables.source_table(&request.source).await?,
    };
    match source {
        Some(source) => import_table(target, &meta, request, &source).await,
        None => {
            let quoted: Vec<String> = parts
                .iter()
                .map(|p| format!("`{}`", p.replace('`', "``")))
                .collect();
            Err(argument(format!(
                "Table {} does not exist",
                quoted.join(".")
            )))
        }
    }
}

/// `importFileTable`: the files of a folder, or one file.
async fn import_files(
    target: &Target<'_>,
    meta: &TableMetadata,
    request: &Request,
    format: &str,
    path: &str,
) -> Result<Added, KrishivError> {
    if path.is_empty() {
        return Err(argument("Can not create a Path from an empty string"));
    }
    let name = target.table.name();
    let found = list(target.registered, path).await?;
    let columns: Vec<String> = found
        .iter()
        .find(|f| !f.segments.is_empty())
        .map(|f| f.segments.iter().map(|(n, _)| n.clone()).collect())
        .unwrap_or_default();
    let spec = compatible_spec(meta, &columns, &name)?;
    check_filter(spec, &request.filter, &name)?;
    let partitions = partitions(meta, spec, folders(&found), &request.filter)?;
    let chosen = if meta.default_partition_spec().is_unpartitioned() {
        if !partitions.is_empty() {
            return Err(argument(
                "Cannot add partitioned files to an unpartitioned table",
            ));
        }
        if found.is_empty() && !is_there(target.registered, path).await? {
            return Err(argument(format!(
                "Unable to list files in partition: {path}"
            )));
        }
        top_level(target.registered, path, &found)?
    } else {
        if partitions.is_empty() {
            return Err(argument(format!(
                "Cannot find any matching partitions in table {name}"
            )));
        }
        in_partitions(&found, &partitions)
    };
    let files = data_files(target, meta, spec, format, chosen, request).await?;
    append(target, meta, files, true, request.check_duplicates).await
}

/// `importSparkTable`: the files of a session catalog table.
pub(super) async fn import_table(
    target: &Target<'_>,
    meta: &TableMetadata,
    request: &Request,
    source: &SourceTable,
) -> Result<Added, KrishivError> {
    let name = target.table.name();
    let spec = compatible_spec(meta, &source.partition_columns, &name)?;
    check_filter(spec, &request.filter, &name)?;
    let format = source.format()?;
    if let Some(tracked) = &source.partitions
        && !spec.is_unpartitioned()
    {
        let candidates = tracked
            .iter()
            .map(|(values, at)| (tracked_texts(&source.partition_columns, values), at.clone()))
            .collect();
        let kept = partitions(meta, spec, candidates, &request.filter)?;
        let (found, kept) =
            tracked_files(target.registered, kept, request.ignore_missing_files).await?;
        let chosen = in_partitions(&found, &kept);
        let files = data_files(target, meta, spec, &format, chosen, request).await?;
        return append(target, meta, files, true, request.check_duplicates).await;
    }
    let found = list(target.registered, &source.location).await?;
    if spec.is_unpartitioned() {
        let chosen = top_level(target.registered, &source.location, &found)?;
        let files = data_files(target, meta, spec, &format, chosen, request).await?;
        // Java appends these files one by one, not as manifests: the summary counts partitions.
        return append(target, meta, files, false, request.check_duplicates).await;
    }
    let partitions = partitions(meta, spec, folders(&found), &request.filter)?;
    let chosen = in_partitions(&found, &partitions);
    let files = data_files(target, meta, spec, &format, chosen, request).await?;
    append(target, meta, files, true, request.check_duplicates).await
}

/// A tracked partition's values in the order of the table's partition columns; `None` is a NULL value.
fn tracked_texts<'a>(columns: &[String], values: &'a [(String, String)]) -> Vec<Option<&'a str>> {
    columns
        .iter()
        .map(|column| {
            let (_, text) = values
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(column))?;
            (text != DEFAULT_PARTITION).then_some(text.as_str())
        })
        .collect()
}

/// The files directly in each tracked partition's location, and the partitions with their locations as the files
/// name them. A partition without a file is refused: object stores have no folders, so an empty one looks like the
/// missing one Spark refuses (skipped with `ignore_missing`). So are two partitions at one location, whose files would have two sets of values.
async fn tracked_files(
    registered: &Registered,
    partitions: Vec<Partition>,
    ignore_missing: bool,
) -> Result<(Vec<Found>, Vec<Partition>), KrishivError> {
    let mut found = Vec::new();
    let mut located = Vec::with_capacity(partitions.len());
    let mut seen = HashSet::new();
    for partition in partitions {
        let at = registered.paths.locate(&partition.folder)?;
        let folder = at.display.trim_end_matches('/').to_owned();
        if !seen.insert(folder.clone()) {
            return Err(argument(format!(
                "Two partitions of the source table have the location {folder}"
            )));
        }
        let before = found.len();
        let listed = list(registered, &partition.folder).await?;
        found.extend(listed.into_iter().filter(|f| f.folder == folder));
        if found.len() == before {
            if ignore_missing {
                continue;
            }
            return Err(argument(format!(
                "Unable to list files in partition: {}",
                partition.folder
            )));
        }
        located.push(Partition {
            values: partition.values,
            folder,
        });
    }
    Ok((found, located))
}

/// `ensureNameMappingPresent`: the table's metadata, with a name mapping committed when it had none. Setting the
/// property again is harmless, so an attempt whose answer is unknown is settled by loading the table: with the
/// property there it is done, whoever set it.
async fn ensure_name_mapping(target: &Target<'_>) -> Result<TableMetadata, KrishivError> {
    let mut meta = target.table.load(true).await?;
    if meta.properties().contains_key(NAME_MAPPING) {
        return Ok(meta);
    }
    let uuid = meta.uuid();
    let budget = Budget::from_properties(meta.properties())?;
    let start = Instant::now();
    let mut attempts = 0_u32;
    loop {
        attempts += 1;
        let mapping = name_mapping::mapping_json(meta.current_schema());
        let last = match target
            .table
            .commit(
                vec![TableRequirement::UuidMatch { uuid }],
                vec![TableUpdate::SetProperties {
                    updates: HashMap::from([(NAME_MAPPING.to_owned(), mapping)]),
                }],
            )
            .await
        {
            CommitOutcome::Committed(m) => return Ok(*m),
            CommitOutcome::Failed(e) => return Err(e),
            // Final: setting the mapping leaves no files behind.
            CommitOutcome::Refused { class, status } => {
                return Err(refused_error(target.table.name(), class, status));
            }
            CommitOutcome::Conflict { .. } => "the table changed".to_owned(),
            CommitOutcome::Unknown(reason) => reason,
        };
        meta = target.table.load(true).await?;
        if meta.uuid() != uuid {
            return Err(argument(format!(
                "Table {} was replaced while its name mapping was set",
                target.table.name()
            )));
        }
        if meta.properties().contains_key(NAME_MAPPING) {
            return Ok(meta);
        }
        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        if attempts > budget.num_retries || elapsed > budget.total_ms {
            return Err(argument(format!(
                "Cannot set the name mapping of table {}: {last}",
                target.table.name()
            )));
        }
        target
            .clock
            .sleep(budget.retry.wait(attempts, target.clock))
            .await;
    }
}

/// Whether Spark's file index passes over a folder of this name: `_temporary`, but not `_p=1`.
fn hidden_folder(name: &str) -> bool {
    name.starts_with('.') || (name.starts_with('_') && !name.contains('='))
}

fn hidden_file(name: &str) -> bool {
    name.starts_with('.') || name.starts_with('_') || name.ends_with("._COPYING_")
}

/// The `name=value` folders above a file, from the source down, and the path above them: `folders` are the names from
/// the source to the file's folder. As Spark's `parsePartition`, which walks up from the file and stops at the first
/// other name above a partition folder.
fn split_segments<'a>(folders: &'a [&'a str]) -> (Vec<Segment>, &'a [&'a str]) {
    let mut segments = Vec::new();
    let mut base = folders;
    let mut rest = folders;
    while let Some((last, above)) = rest.split_last() {
        match parse_segment(last) {
            Some(segment) => {
                segments.push(segment);
                base = above;
            }
            None if !segments.is_empty() => break,
            None => {}
        }
        rest = above;
    }
    segments.reverse();
    (segments, base)
}

/// The data files at `path`, a file or a folder, by path; none when nothing is there.
async fn list(registered: &Registered, path: &str) -> Result<Vec<Found>, KrishivError> {
    let at = registered.paths.locate(path)?;
    let base = at.display.trim_end_matches('/');
    if let Some(meta) = registered.io.head(&at.store, &at.path).await? {
        let folder = base.rsplit_once('/').map_or("", |(folder, _)| folder);
        return Ok(vec![Found {
            folder: folder.to_owned(),
            uri: base.to_owned(),
            file: FileRef::from_meta(at.store.clone(), &meta),
            segments: Vec::new(),
        }]);
    }
    let prefix: &str = at.path.as_ref();
    let mut found = Vec::new();
    let mut bases = Vec::new();
    for meta in registered.io.list(&at.store, &at.path).await? {
        let key: &str = meta.location.as_ref();
        let relative = key
            .strip_prefix(prefix)
            .unwrap_or(key)
            .trim_start_matches('/');
        let names: Vec<&str> = relative.split('/').collect();
        let Some((file, folders)) = names.split_last() else {
            continue;
        };
        if hidden_file(file) || folders.iter().any(|f| hidden_folder(f)) {
            continue;
        }
        let (segments, above) = split_segments(folders);
        let join = |names: &[&str]| {
            names
                .iter()
                .fold(base.to_owned(), |path, name| path + "/" + name)
        };
        bases.push(join(above));
        found.push(Found {
            folder: join(folders),
            uri: format!("{base}/{relative}"),
            file: FileRef::from_meta(at.store.clone(), &meta),
            segments,
        });
    }
    let leaves: Vec<Leaf<'_>> = found
        .iter()
        .zip(bases)
        .map(|(f, base)| Leaf {
            leaf: f.folder.clone(),
            base,
            segments: &f.segments,
        })
        .collect();
    let read = resolve_layout(&leaves, false, false)?;
    drop(leaves);
    let mut read = read.into_iter();
    found.retain(|_| read.next().unwrap_or(true));
    found.sort_by(|a, b| a.uri.cmp(&b.uri));
    Ok(found)
}

/// Whether anything, a hidden file included, is under `path`: an object store has no empty folders.
async fn is_there(registered: &Registered, path: &str) -> Result<bool, KrishivError> {
    let at = registered.paths.locate(path)?;
    Ok(!registered.io.list(&at.store, &at.path).await?.is_empty())
}

/// The files directly in the source folder, or the source itself when it is a file.
fn top_level<'a>(
    registered: &Registered,
    path: &str,
    found: &'a [Found],
) -> Result<Vec<Chosen<'a>>, KrishivError> {
    let at = registered.paths.locate(path)?;
    let base = at.display.trim_end_matches('/');
    Ok(found
        .iter()
        .filter(|f| f.folder == base || f.uri == base)
        .map(|f| (f, Vec::new()))
        .collect())
}

/// The files directly in the partitions' folders.
fn in_partitions<'a>(found: &'a [Found], partitions: &[Partition]) -> Vec<Chosen<'a>> {
    let folders: HashMap<&str, &Partition> =
        partitions.iter().map(|p| (p.folder.as_str(), p)).collect();
    found
        .iter()
        .filter_map(|f| Some((f, folders.get(f.folder.as_str())?.values.clone())))
        .collect()
}

/// `findCompatibleSpec`: the first spec, by id, of identities named as the source's partition columns, in order and
/// ignoring case.
fn compatible_spec<'a>(
    meta: &'a TableMetadata,
    columns: &[String],
    table: &str,
) -> Result<&'a PartitionSpec, KrishivError> {
    let wanted: Vec<String> = columns.iter().map(|c| c.to_lowercase()).collect();
    let specs: BTreeMap<i32, &PartitionSpec> = meta
        .partition_specs_iter()
        .map(|s| (s.spec_id(), s.as_ref()))
        .collect();
    specs
        .into_values()
        .find(|spec| {
            spec.fields().iter().all(|f| f.transform == Transform::Identity)
                && spec.fields().iter().map(|f| f.name.to_lowercase()).eq(wanted.iter().cloned())
        })
        .ok_or_else(|| {
            argument(format!(
                "Cannot find a partition spec in Iceberg table {table} that matches the partition columns ([{}]) in \
                 input table",
                columns.join(", ")
            ))
        })
}

/// `validatePartitionFilter`.
fn check_filter(
    spec: &PartitionSpec,
    filter: &[(String, String)],
    table: &str,
) -> Result<(), KrishivError> {
    if filter.is_empty() {
        return Ok(());
    }
    let fields = spec.fields();
    if fields.is_empty() {
        return Err(argument(format!(
            "Cannot use partition filter with an unpartitioned table {table}"
        )));
    }
    if fields.len() < filter.len() {
        return Err(argument(format!(
            "Cannot add data files to target table {table} because that table is partitioned, but the number of columns \
             in the provided partition filter ({}) is greater than the number of partitioned columns in table ({})",
            filter.len(),
            fields.len()
        )));
    }
    let unknown: Vec<&str> = filter
        .iter()
        .map(|(name, _)| name.as_str())
        .filter(|name| fields.iter().all(|f| f.name != *name))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let valid: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
    Err(argument(format!(
        "Cannot add files to target table {table}. {table} is partitioned but the specified partition filter refers to \
         columns that are not partitioned: [{}] . Valid partition columns: [{}]",
        unknown.join(", "),
        valid.join(",")
    )))
}

/// The `key=value` folders of the files, as partitions: the values and the folder. A file without partition folders
/// belongs to none.
fn folders(found: &[Found]) -> Vec<(Vec<Option<&str>>, String)> {
    found
        .iter()
        .filter(|f| !f.segments.is_empty())
        .map(|f| {
            let texts = f.segments.iter().map(|(_, v)| v.as_deref()).collect();
            (texts, f.folder.clone())
        })
        .collect()
}

/// The source's partitions (`candidates`: values as text and folder) the filter keeps, their values in the types of
/// the spec's source columns.
fn partitions(
    meta: &TableMetadata,
    spec: &PartitionSpec,
    candidates: Vec<(Vec<Option<&str>>, String)>,
    filter: &[(String, String)],
) -> Result<Vec<Partition>, KrishivError> {
    let schema = meta.current_schema();
    let mut fields = Vec::with_capacity(spec.fields().len());
    for field in spec.fields() {
        let source = schema.field_by_id(field.source_id).ok_or_else(|| {
            argument(format!(
                "Cannot find source column for partition field: {}",
                field.name
            ))
        })?;
        fields.push(spark_type(&source.field_type)?.to_arrow_field(&field.name, true));
    }
    let typed = |i: usize, text: Option<&str>| -> Result<Option<ScalarValue>, KrishivError> {
        let Some(field) = fields.get(i) else {
            return Ok(None);
        };
        value_at(&[constant_column(field, text, 1)?], 0)
    };
    let mut wanted = Vec::with_capacity(filter.len());
    for (name, text) in filter {
        if let Some(i) = spec.fields().iter().position(|f| f.name == *name) {
            wanted.push((i, typed(i, Some(text))?));
        }
    }
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (texts, folder) in candidates {
        if !seen.insert(texts.clone()) {
            continue;
        }
        let values = texts
            .iter()
            .enumerate()
            .map(|(i, text)| typed(i, *text))
            .collect::<Result<Vec<_>, _>>()?;
        // A NULL partition equals no filter value.
        if wanted
            .iter()
            .all(|(i, v)| v.is_some() && values.get(*i) == Some(v))
        {
            out.push(Partition { values, folder });
        }
    }
    Ok(out)
}

/// The manifest entries of the chosen files, by path, after the duplicates check.
async fn data_files(
    target: &Target<'_>,
    meta: &TableMetadata,
    spec: &PartitionSpec,
    format: &str,
    chosen: Vec<Chosen<'_>>,
    request: &Request,
) -> Result<Vec<(i32, DataFile)>, KrishivError> {
    if chosen.is_empty() {
        return Ok(Vec::new());
    }
    // As written: `PARQUET` names a file source but no format, as in Java.
    let (file_format, format) = if format.contains("avro") {
        (DataFileFormat::Avro, "avro")
    } else if format.contains("parquet") {
        (DataFileFormat::Parquet, "parquet")
    } else if format.contains("orc") {
        (DataFileFormat::Orc, "orc")
    } else {
        return Err(argument(format!("Unknown partition format: {format}")));
    };
    let schema = meta.current_schema();
    let properties = meta.properties();
    let modes = WriterMetrics::from_properties(
        properties.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        &schema_fields(schema),
    );
    let mapping = match properties.get(NAME_MAPPING) {
        Some(text) => parse_name_mapping(text)?,
        None => krishiv_io::NameMapping::new(Vec::new()),
    };
    let reader = FormatRegistry::with_defaults().get(format)?;
    let options = FormatOptions::defaults(reader.options());
    let mut reads = Vec::with_capacity(chosen.len());
    for (found, values) in chosen {
        let partition = partition_tuple(spec, schema, &values)?;
        let (reader, options, modes, mapping) = (&reader, &options, &modes, &mapping);
        reads.push(async move {
            let footer = target
                .registered
                .io
                .read_metadata(
                    reader.as_ref(),
                    &found.file,
                    MetadataNeeds::default(),
                    options,
                )
                .await
                .map_err(|e| unreadable(file_format, &found.uri, &e))?;
            if request.refuse_other_ids
                && let Some(own) = name_mapping::file_ids(&footer.schema())
                && let Some(column) =
                    name_mapping::other_id(&own, mapping.fields(), schema)
            {
                return Err(argument(format!(
                    "Cannot snapshot {}: the file {} has field ids of its own, and the one of its column {column} is \
                     not the new table's. Copy the rows with CREATE TABLE ... AS SELECT instead",
                    request.source, found.uri
                )));
            }
            let metrics = if file_format == DataFileFormat::Avro {
                FileMetrics::default()
            } else {
                metrics::imported_metrics(
                    footer.as_ref(),
                    file_format,
                    schema,
                    mapping.fields(),
                    |id| modes.mode(id),
                )
            };
            let rows = footer.statistics().rows;
            let rows = *rows
                .exact()
                .ok_or_else(|| argument(format!("Cannot read the row count of {}", found.uri)))?;
            let written = WrittenDataFile {
                location: found.uri.clone(),
                size: found.file.size,
                rows,
                metrics,
                partition,
                spec_id: spec.spec_id(),
                split_offsets: None,
                sort_order_id: None,
            };
            Ok::<_, KrishivError>((spec.spec_id(), data_file_as(&written, schema, file_format)?))
        });
    }
    let parallelism = request.parallelism.clamp(1, MAX_PARALLELISM);
    let files: Vec<(i32, DataFile)> = stream::iter(reads)
        .buffered(parallelism)
        .try_collect()
        .await?;
    if request.check_duplicates {
        check_duplicates(target.io, target.max_metadata_bytes, meta, &files).await?;
    }
    Ok(files)
}

/// The error of a file whose footer does not read, in the words of the format's Java reader.
fn unreadable(format: DataFileFormat, uri: &str, cause: &KrishivError) -> KrishivError {
    argument(match format {
        // parquet-java's words for a wrong magic number, which a caller may match on.
        DataFileFormat::Parquet
            if cause
                .cause()
                .is_some_and(|c| c.message().contains("no Parquet magic")) =>
        {
            format!(
                "{uri} is not a Parquet file. Expected magic number at tail, but found other bytes. {cause}"
            )
        }
        DataFileFormat::Parquet => format!("{uri} is not a Parquet file. {cause}"),
        DataFileFormat::Orc => {
            format!("Unable to read the metrics of the Orc file: {uri}: {cause}")
        }
        _ => format!("Unable to read Avro file: {uri}: {cause}"),
    })
}

/// Refuses files the table's current snapshot holds; the message names the first ten.
async fn check_duplicates(
    io: &FileIO,
    max_metadata_bytes: u64,
    meta: &TableMetadata,
    files: &[(i32, DataFile)],
) -> Result<(), KrishivError> {
    let Some(snapshot) = meta.current_snapshot() else {
        return Ok(());
    };
    let new: HashSet<&str> = files.iter().map(|(_, f)| f.file_path()).collect();
    let mut held = BTreeSet::new();
    let manifests = read_manifest_files(
        io,
        snapshot.manifest_list(),
        meta.format_version() as u8,
        max_metadata_bytes,
    )
    .await?;
    for manifest in manifests
        .iter()
        .filter(|m| m.content == ManifestContentType::Data)
    {
        let bytes = read_manifest(
            io,
            manifest,
            "add_files on an Iceberg table with encrypted manifests",
            max_metadata_bytes,
        )
        .await?;
        for entry in parse_manifest(&bytes, manifest.partition_spec_id)? {
            if entry.status != EntryStatus::Deleted && new.contains(entry.file.path.as_str()) {
                held.insert(entry.file.path);
            }
        }
    }
    if held.is_empty() {
        return Ok(());
    }
    let first: Vec<String> = held.into_iter().take(10).collect();
    Err(argument(format!(
        "Cannot complete import because data files to be imported already exist within the target table: {}.  This is \
         disabled by default as Iceberg is not designed for multiple references to the same file within the same \
         table.  If you are sure, you may set 'check_duplicate_files' to false to force the import.",
        first.join(",")
    )))
}

/// Commits the files as one append; no files commit an empty one, as Java. `as_manifests`: Java appends whole
/// manifests, whose partitions its summary does not count, except on a v1 table that must rewrite them.
async fn append(
    target: &Target<'_>,
    meta: &TableMetadata,
    files: Vec<(i32, DataFile)>,
    as_manifests: bool,
    check_duplicates: bool,
) -> Result<Added, KrishivError> {
    let guarded = if check_duplicates {
        files
            .iter()
            .map(|(_, f)| f.file_path().to_owned())
            .collect()
    } else {
        BTreeSet::new()
    };
    let uncounted = as_manifests
        && !files.is_empty()
        && (meta.format_version() != FormatVersion::V1
            || meta
                .properties()
                .get(ID_INHERITANCE)
                .is_some_and(|v| v.eq_ignore_ascii_case("true")));
    let mut written = Written::on_current_runtime(target.io.clone());
    let made = write_new_manifests(
        target.io,
        meta,
        files,
        snapshot_id(meta),
        &random_uuid(),
        &mut written.manifests,
    )
    .await;
    let mut new = match made {
        Ok(new) => new,
        Err(e) => {
            written.delete().await;
            return Err(e);
        }
    };
    if uncounted {
        new.added.retain(|key, _| {
            key != CHANGED_PARTITION_COUNT
                && key != PARTITION_SUMMARIES_INCLUDED
                && !key.starts_with("partitions.")
        });
    }
    // The user's files, not this write's: a failed commit must leave them alone.
    new.data_files.clear();
    let count = |key: &str| new.added.get(key).and_then(|v| v.parse::<i64>().ok());
    let added = Added {
        files: count("added-data-files").unwrap_or(0),
        changed_partitions: count(CHANGED_PARTITION_COUNT),
    };
    // A rebase checks the files again: `check_duplicates` read the base only.
    let mut validation = Validation::none();
    validation.adds = guarded;
    // From here the commit loop owns the manifests.
    written.armed = false;
    let write_id = random_uuid();
    commit_validated(
        target.table,
        CommitContext {
            io: target.io,
            clock: target.clock,
            max_metadata_bytes: target.max_metadata_bytes,
        },
        meta,
        &mut new,
        WriteIds {
            branch: "main",
            write_id: &write_id,
            query_id: None,
            idempotency_key: None,
            extra: &[],
        },
        &validation,
    )
    .await?;
    Ok(added)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg_v0::manifest_read::tests::{EncryptedTable, assert_refused};

    #[tokio::test]
    async fn an_encrypted_manifest_is_refused_by_the_duplicate_check() {
        let t = EncryptedTable::new().await;
        let e = check_duplicates(&t.io, u64::MAX, &t.metadata, &[])
            .await
            .unwrap_err();
        assert_refused(&e, "add_files on an Iceberg table with encrypted manifests");
    }

    #[test]
    fn identifiers_split_at_unquoted_dots() {
        assert_eq!(identifier("db.t"), ["db", "t"]);
        assert_eq!(
            identifier("`parquet`.`s3://b/a.b`"),
            ["parquet", "s3://b/a.b"]
        );
        assert_eq!(identifier("`parquet`.``"), ["parquet", ""]);
        assert_eq!(identifier("`a``b`.c"), ["a`b", "c"]);
    }

    #[test]
    fn segments_stop_at_the_first_other_folder_above_them() {
        let (segments, base) = split_segments(&["x", "p=1", "q=a%2Fb"]);
        assert_eq!(
            segments,
            [
                ("p".to_owned(), Some("1".to_owned())),
                ("q".to_owned(), Some("a/b".to_owned()))
            ]
        );
        assert_eq!(base, ["x"]);
        let (segments, base) = split_segments(&["p=1", "deeper"]);
        assert_eq!(segments.len(), 1);
        assert!(base.is_empty());
        let (segments, base) = split_segments(&["deeper"]);
        assert!(segments.is_empty());
        assert_eq!(base, ["deeper"]);
    }

    #[test]
    fn tracked_values_follow_the_partition_columns() {
        let columns = ["p".to_owned(), "Q".to_owned(), "r".to_owned()];
        let values = [
            ("q".to_owned(), DEFAULT_PARTITION.to_owned()),
            ("P".to_owned(), "1".to_owned()),
        ];
        assert_eq!(tracked_texts(&columns, &values), [Some("1"), None, None]);
    }

    #[test]
    fn a_serde_names_the_format_before_the_provider() {
        let mut t = SourceTable {
            serde: Some("org.apache.hadoop.hive.ql.io.orc.OrcSerde".into()),
            provider: Some("hive".into()),
            ..SourceTable::default()
        };
        assert_eq!(t.format().unwrap(), "orc");
        t.serde = None;
        assert_eq!(t.format().unwrap(), "hive");
        t.provider = None;
        assert!(
            t.format().unwrap_err().to_string().contains(
                "Could not determine table format from serde unknown and no provider set"
            )
        );
    }
}
