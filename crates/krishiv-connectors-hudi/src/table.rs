// SPDX-License-Identifier: Apache-2.0
//! A Hudi table at one instant, as the engine plans it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field, Fields, Schema, SchemaRef, TimeUnit};
use futures::{StreamExt, TryStreamExt};
use hudi_core::config::read::QueryType;
use hudi_core::file_group::file_slice::FileSlice;
use hudi_core::file_group::log_rows::{LogOrder, ordering_type};
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::builder::TableBuilder;
use hudi_core::table::{ReadOptions, Table};
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::planner::{MergeOnRead, NamedMerge, TableProvider};
use krishiv_exec::{FileScan, ScanPushdown};
use krishiv_io::split::SplitConfig;
use krishiv_io::{
    FileConstants, FileFormat, FileRef, FormatOptions, FormatRegistry, IoContext, ScalarValue,
    ScanOptions, StoreId, VersionToken,
};
use krishiv_optimizer::TableStats;
use krishiv_plan::ReadSource;
use krishiv_types::{DataType, StructField};
use object_store::ObjectStore;
use object_store::path::Path;
use url::Url;

use crate::address::Addressed;
use crate::archive;
use crate::error::{from_hudi, internal, refused};
use crate::options::{HudiQuery, HudiReadOptions, PART};
use crate::partitions;
use crate::scan::{Hidden, SliceScan};
use crate::store::IoStore;

/// Base files whose size is asked for at once, when the listing did not tell it.
const SIZING: usize = 16;

/// The value of [`PART`] for the slices without log files, and for the others.
const SETTLED: &str = "settled";
const VERSIONS: &str = "versions";
/// The same two, with the address of each row for a row-level statement.
const SETTLED_ADDRESSED: &str = "settled, addressed";
const VERSIONS_ADDRESSED: &str = "versions, addressed";

/// A Hudi table at one instant. Cheap to clone.
#[derive(Clone)]
pub struct HudiTable {
    pub(crate) inner: Arc<Inner>,
}

/// How the slices with log files are read.
#[derive(Clone, Debug)]
pub(crate) enum LogRead {
    /// The engine merges the versions. The ordering column, for a merge by event time.
    Merge(Option<OrderingColumn>),
    /// The library merges each slice: the engine has no rule for the table.
    Library,
}

/// The column that orders the versions of a row.
#[derive(Clone, Debug)]
pub(crate) struct OrderingColumn {
    pub(crate) name: String,
    /// Its type as the table stores it, whose unit the values compare in.
    pub(crate) stored: ArrowType,
    /// The type they compare as.
    pub(crate) compared: ArrowType,
}

/// A file slice with log files.
#[derive(Debug)]
pub(crate) struct Slice {
    pub(crate) slice: FileSlice,
    pub(crate) base: Option<FileRef>,
}

pub(crate) struct Inner {
    pub(crate) ctx: IoContext,
    pub(crate) store: StoreId,
    pub(crate) root: Path,
    /// The table's name in errors.
    pub(crate) name: String,
    pub(crate) table: Table,
    pub(crate) read: ReadOptions,
    source: ReadSource,
    /// The columns, as the engine reads them.
    pub(crate) schema: SchemaRef,
    /// The columns, as the files store them.
    pub(crate) stored: Schema,
    /// Whether this is the table as it is now, and not a read of its past.
    latest: bool,
    /// The columns of `schema` that a partition's path tells.
    pub(crate) told: Vec<usize>,
    /// Their values, by partition path.
    pub(crate) partitions: HashMap<String, Vec<ScalarValue>>,
    /// The base files without log files.
    settled: Vec<(FileRef, String)>,
    pub(crate) slices: Vec<Slice>,
    pub(crate) logs: LogRead,
    /// The columns of a version that are not the table's, and as the planner's types.
    hidden: Hidden,
    hidden_fields: Vec<StructField>,
    /// Every slice is read by the library, whose rows need no merge: an incremental read.
    whole: bool,
    rows: Option<u64>,
    pub(crate) format: Arc<dyn FileFormat>,
    pub(crate) format_options: FormatOptions,
    pub(crate) scan_options: ScanOptions,
    splits: SplitConfig,
}

impl fmt::Debug for HudiTable {
    /// Names no option: they can hold credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HudiTable")
            .field("name", &self.inner.name)
            .field("settled", &self.inner.settled.len())
            .field("slices", &self.inner.slices.len())
            .finish_non_exhaustive()
    }
}

/// What a [`HudiTable`] is opened from.
#[derive(Debug)]
pub struct HudiOpen<'a> {
    /// The query's I/O.
    pub io: IoContext,
    /// The store the table is in.
    pub store: StoreId,
    /// The table's folder, which the caller has checked.
    pub root: Url,
    /// The read that names the table.
    pub source: ReadSource,
    /// The query's configuration.
    pub config: &'a Config,
    /// How many drivers a scan may have.
    pub worker_slots: u64,
}

impl HudiTable {
    /// Opens the table and plans the files `read` asks for.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a table this build does not read (see the crate's
    /// `CLAUDE.md`), `FAILED_READ_FILE.FILE_NOT_EXIST` when the folder holds no table, and any I/O error.
    pub async fn open(from: HudiOpen<'_>, read: &HudiReadOptions) -> Result<Self, KrishivError> {
        let HudiOpen {
            io: ctx,
            store,
            root: url,
            source,
            config,
            worker_slots,
        } = from;
        let name = url.as_str().trim_end_matches('/').to_owned();
        let failed = |e| from_hudi(&e, &name);
        let root = Path::from_url_path(url.path())
            .map_err(|e| internal(format!("the Hudi table URL {url}: {e}")))?;
        let io = Arc::new(IoStore::new(ctx.clone(), store.clone(), root.clone()));
        let table = TableBuilder::from_base_uri(url.as_str())
            .with_object_store(io as Arc<dyn ObjectStore>)
            .with_hudi_option(
                "hoodie.memory.merge.max.size",
                crate::scan::LIBRARY_MOST.to_string(),
            )
            // As Spark: two base rows with one key are two rows.
            .with_hudi_option("hoodie.merge.use.record.positions", "true")
            .build()
            .await
            .map_err(failed)?;
        let options = table.hudi_options();
        let set = |key: &str| options.get(key).map(|v| v.eq_ignore_ascii_case("true"));
        if set("hoodie.datasource.write.drop.partition.columns") == Some(true) {
            return Err(refused(
                &name,
                "reading a Hudi table whose partition columns are not in its files",
            ));
        }
        let (stored, meta_fields) = library_schema(&table, &name).await?;
        let schema = engine_schema(&stored, &name)?;
        let query = &read.query;
        let latest = matches!(query, HudiQuery::Snapshot);
        let read = read_options(query);
        let whole = matches!(read.query_type(), Ok(QueryType::Incremental));
        refuse_incomplete(&table, query, &name).await?;
        refuse_archived(&table, query, &ctx, &store, &root, &name).await?;
        let slices = table.get_file_slices(&read).await.map_err(failed)?;
        let (told, partitions) = partitions::told(
            &schema,
            &options,
            slices.iter().map(|s| s.partition_path.as_str()),
        );
        let rows = slices.iter().try_fold(0_u64, |sum, s| {
            let known = s.base_file.as_ref()?.file_metadata.as_ref()?.num_records;
            let known = u64::try_from(known).ok().filter(|n| *n > 0)?;
            Some(sum.saturating_add(known))
        });
        let optimized = read.is_read_optimized().unwrap_or(false);
        let located: Vec<Slice> = futures::stream::iter(slices)
            .map(|slice| {
                let (ctx, store, root, name) = (&ctx, &store, &root, &name);
                async move {
                    let base = base_file(ctx, store, root, name, &slice).await?;
                    Ok::<_, KrishivError>(Slice { slice, base })
                }
            })
            .buffered(SIZING)
            .try_collect()
            .await?;
        let (mut settled, mut slices) = (Vec::new(), Vec::new());
        for s in located {
            match s.base {
                Some(base) if !whole && (optimized || !s.slice.has_log_file()) => {
                    settled.push((base, s.slice.partition_path));
                }
                None if optimized => {}
                _ => slices.push(s),
            }
        }
        let logs = if slices.is_empty() || whole {
            LogRead::Library
        } else {
            let reader = table
                .create_file_group_reader_with_options(
                    Some(&read),
                    std::iter::empty::<(&str, &str)>(),
                )
                .await
                .map_err(failed)?;
            log_read(&reader, &stored, &schema, meta_fields).map_err(failed)?
        };
        let hidden = hidden(&logs, &schema);
        let hidden_fields = hidden.fields(&name)?;
        let format = parquet()?;
        let format_options = format.options().parse(&BTreeMap::new(), config)?.0;
        Ok(Self {
            inner: Arc::new(Inner {
                ctx,
                store,
                root,
                name,
                table,
                read,
                source,
                schema,
                stored,
                latest,
                told,
                partitions,
                settled,
                slices,
                logs,
                hidden,
                hidden_fields,
                whole,
                rows,
                format,
                format_options,
                scan_options: ScanOptions::from_config(config),
                splits: SplitConfig::from_config(config, worker_slots),
            }),
        })
    }

    /// The table's columns, as Spark sees them.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.inner.schema
    }

    /// The names of the table's partition columns, in order.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` when the table is partitioned by something else than a column.
    pub fn partition_columns(&self) -> Result<Vec<String>, KrishivError> {
        let inner = &self.inner;
        partitions::names(&inner.table.hudi_options(), &inner.schema, &inner.name)
    }

    /// `options` without the one this crate adds when it splits a read in two.
    #[must_use]
    pub fn user_options(options: &BTreeMap<String, OptionValue>) -> BTreeMap<String, OptionValue> {
        let mut options = options.clone();
        options.remove(PART);
        options
    }

    /// The provider of a planned read of this table with `options`: of the whole table, or of one of the
    /// two reads [`TableProvider::merge_on_read`] split it into.
    #[must_use]
    pub fn provider(&self, options: &BTreeMap<String, OptionValue>) -> Arc<dyn TableProvider> {
        let (part, addressed) = match options.get(PART).and_then(OptionValue::as_plain) {
            Some(SETTLED) => (Part::Settled, false),
            Some(VERSIONS) => (Part::Versions, false),
            Some(SETTLED_ADDRESSED) => (Part::Settled, true),
            Some(VERSIONS_ADDRESSED) => (Part::Versions, true),
            _ => return Arc::new(self.clone()),
        };
        Arc::new(PartProvider {
            table: self.clone(),
            part,
            addressed,
        })
    }

    /// Whether this is the table as it is now: only then can it be written.
    pub(crate) fn is_latest(&self) -> bool {
        self.inner.latest
    }

    /// [`TableProvider::merge_on_read`] with the address of each row.
    pub(crate) fn addressed_reads(&self) -> Option<MergeOnRead> {
        self.reads(SETTLED_ADDRESSED, VERSIONS_ADDRESSED)
    }

    /// The two reads of a table with log files, named `settled` and `versions`.
    fn reads(&self, settled: &str, versions: &str) -> Option<MergeOnRead> {
        let inner = &self.inner;
        if inner.whole || inner.slices.is_empty() {
            return None;
        }
        let part = |name: &str| {
            let mut source = inner.source.clone();
            if let ReadSource::Files { options, .. } = &mut source {
                options.insert(PART.to_owned(), OptionValue::Plain(name.to_owned()));
            }
            source
        };
        Some(MergeOnRead {
            settled: (!inner.settled.is_empty()).then(|| part(settled)),
            versions: part(versions),
            merge: NamedMerge {
                key: inner.hidden.key(),
                sequence: inner.hidden.sequence(),
                kind: inner.hidden.kind(),
                ordering: inner.hidden.ordering_column(),
            },
            hidden: inner.hidden_fields.clone(),
            agreed: inner
                .told
                .iter()
                .map(|&c| inner.schema.field(c).name().clone())
                .collect(),
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Part {
    Settled,
    Versions,
}

/// One of the two reads of a table with log files.
#[derive(Debug)]
struct PartProvider {
    table: HudiTable,
    part: Part,
    /// Whether the rows carry their address.
    addressed: bool,
}

impl TableProvider for PartProvider {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        let inner = &self.table.inner;
        let scan: Arc<dyn ScanPushdown> = match self.part {
            Part::Settled => Arc::new(inner.settled_scan()?),
            Part::Versions => Arc::new(SliceScan::new(
                Arc::clone(inner),
                Some(inner.hidden.clone()),
            )),
        };
        Ok(if self.addressed {
            // A version that deletes by position has no key.
            Arc::new(Addressed::new(scan, matches!(self.part, Part::Versions)))
        } else {
            scan
        })
    }
}

impl TableProvider for HudiTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        // With slices to merge, the planner uses this scan's schema only; it refuses to read.
        Ok(if self.inner.slices.is_empty() {
            Arc::new(self.inner.settled_scan()?)
        } else {
            Arc::new(SliceScan::new(Arc::clone(&self.inner), None))
        })
    }

    fn merge_on_read(&self) -> Option<MergeOnRead> {
        self.reads(SETTLED, VERSIONS)
    }

    /// The base files' rows, when the listing knows them: an estimate that leaves the log files out.
    fn statistics(&self) -> Option<TableStats> {
        Some(TableStats {
            rows: self.inner.rows?,
            ..TableStats::default()
        })
    }
}

impl Inner {
    /// Whether every slice is read by the library, with nothing left to merge.
    pub(crate) fn reads_whole(&self) -> bool {
        self.whole
    }

    /// The engine's own scan of the base files without log files.
    fn settled_scan(&self) -> Result<FileScan, KrishivError> {
        let files = self.settled.iter().map(|(f, _)| f.clone()).collect();
        let scan = FileScan::new(
            Arc::clone(&self.format),
            self.ctx.clone(),
            Arc::clone(&self.schema),
            files,
            self.format_options.clone(),
            self.scan_options,
            self.splits,
        )
        .with_changed_types(differ_in_case(self.schema.fields()));
        if self.told.is_empty() {
            return Ok(scan);
        }
        let mut constants = FileConstants::new();
        for (file, partition) in &self.settled {
            let values = self.values(partition)?.to_vec();
            constants.insert(file.store.clone(), file.path.clone(), values);
        }
        let columns = self
            .told
            .iter()
            .map(|&c| Arc::clone(&self.schema.fields()[c]))
            .collect();
        Ok(scan.with_file_constants(columns, Arc::new(constants)))
    }

    /// The values of the [`told`](Self::told) columns in `partition`.
    pub(crate) fn values(&self, partition: &str) -> Result<&[ScalarValue], KrishivError> {
        if self.told.is_empty() {
            return Ok(&[]);
        }
        self.partitions
            .get(partition)
            .map(Vec::as_slice)
            .ok_or_else(|| internal(format!("the Hudi partition {partition} was not planned")))
    }

    /// The library's reader of this table's slices, its requests through `ctx`.
    pub(crate) async fn reader(&self, ctx: IoContext) -> Result<FileGroupReader, KrishivError> {
        let io = IoStore::new(ctx, self.store.clone(), self.root.clone());
        self.table
            .create_file_group_reader_on(Arc::new(io), &self.read)
            .await
            .map_err(|e| from_hudi(&e, &self.name))
    }

    /// [`Self::reader`] whose merge map holds at most `merge` bytes.
    pub(crate) async fn bounded_reader(
        &self,
        ctx: IoContext,
        merge: usize,
    ) -> Result<FileGroupReader, KrishivError> {
        let io = IoStore::new(ctx, self.store.clone(), self.root.clone());
        let read = self
            .read
            .clone()
            .with_hudi_option("hoodie.memory.merge.max.size", merge.to_string());
        self.table
            .create_file_group_reader_on(Arc::new(io), &read)
            .await
            .map_err(|e| from_hudi(&e, &self.name))
    }
}

/// The columns a version needs next to the table's for `logs`.
fn hidden(logs: &LogRead, schema: &Schema) -> Hidden {
    let ordering = match logs {
        LogRead::Merge(Some(ordering)) => Some(ordering.compared.clone()),
        LogRead::Merge(None) | LogRead::Library => None,
    };
    Hidden::new(ordering, schema)
}

/// Refuses an incremental read of a window in which a commit completed that is archived now: Spark returns
/// its rows, and the library does not read them. On a timeline without completion times (table version 6)
/// Spark leaves them out too.
async fn refuse_archived(
    table: &Table,
    query: &HudiQuery,
    io: &IoContext,
    store: &StoreId,
    root: &Path,
    name: &str,
) -> Result<(), KrishivError> {
    let HudiQuery::Incremental { begin, end } = query else {
        return Ok(());
    };
    if !table.get_timeline().has_completion_times() {
        return Ok(());
    }
    let history = archive::history(root, &table.hudi_options())?;
    if !archive::has_commit_in(io, store, &history, begin, end.as_deref()).await? {
        return Ok(());
    }
    Err(refused(
        name,
        &format!("an incremental read from {begin}, which includes archived commits"),
    ))
}

/// Refuses, as Spark does, a read of the past that a write still running may change: time travel to that
/// write or past it, and on a timeline without completion times (table version 6) an incremental read when a
/// later write completed.
async fn refuse_incomplete(
    table: &Table,
    query: &HudiQuery,
    name: &str,
) -> Result<(), KrishivError> {
    let timeline = table.get_timeline();
    let first = timeline.first_incomplete_commit().await;
    let Some(first) = first.map_err(|e| from_hudi(&e, name))? else {
        return Ok(());
    };
    match query {
        HudiQuery::AsOf(at) if digits(at).as_str() >= first => Err(refused(
            name,
            &format!(
                "time travel to {at}, which is not earlier than the first incomplete commit {first}"
            ),
        )),
        HudiQuery::Incremental { begin, .. } if !timeline.has_completion_times() => {
            let commits = &timeline.completed_commits;
            let last = commits.iter().map(|i| i.timestamp.as_str()).max();
            // Nothing is read after the last commit.
            match last {
                Some(last) if last > first && begin.as_str() < last => Err(refused(
                    name,
                    &format!("an incremental read past the incomplete commit {first}"),
                )),
                _ => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

/// A timestamp or a date in the form of an instant, whose digits sort by time: the end of the time given is
/// not filled in, as an instant sorts after its own prefix.
fn digits(at: &str) -> String {
    at.chars().filter(char::is_ascii_digit).collect()
}

/// The library's options for `query`.
fn read_options(query: &HudiQuery) -> ReadOptions {
    let options = ReadOptions::new();
    match query {
        HudiQuery::Snapshot => options,
        HudiQuery::AsOf(at) => options.with_as_of_timestamp(at),
        HudiQuery::ReadOptimized => {
            options.with_hudi_option("hoodie.read.use.read_optimized.mode", "true")
        }
        HudiQuery::Incremental { begin, end } => {
            let options = options
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp(begin);
            match end {
                Some(end) => options.with_end_timestamp(end),
                None => options,
            }
        }
    }
}

/// How the slices with log files are merged.
fn log_read(
    reader: &FileGroupReader,
    stored: &Schema,
    schema: &Schema,
    meta_fields: bool,
) -> Result<LogRead, hudi_core::error::CoreError> {
    let merge = reader.log_merge()?;
    // Without Hudi's columns there is no record key to merge by.
    if merge.refusal.is_some() || !meta_fields {
        return Ok(LogRead::Library);
    }
    if merge.order == LogOrder::CommitTime {
        return Ok(LogRead::Merge(None));
    }
    let [name] = merge.ordering_fields.as_slice() else {
        return Ok(if merge.ordering_fields.is_empty() {
            LogRead::Merge(None)
        } else {
            LogRead::Library
        });
    };
    let column = stored.field_with_name(name).ok();
    let column = column.filter(|_| schema.column_with_name(name).is_some());
    let ordering = column.and_then(|f| {
        Some(OrderingColumn {
            name: name.clone(),
            stored: f.data_type().clone(),
            compared: ordering_type(f.data_type())?,
        })
    });
    Ok(match ordering {
        Some(ordering) => LogRead::Merge(Some(ordering)),
        None => LogRead::Library,
    })
}

/// The base file of `slice`, if it has one.
async fn base_file(
    ctx: &IoContext,
    store: &StoreId,
    root: &Path,
    table: &str,
    slice: &FileSlice,
) -> Result<Option<FileRef>, KrishivError> {
    let relative = slice.base_file_relative_path();
    let Some(relative) = relative.map_err(|e| from_hudi(&e, table))? else {
        return Ok(None);
    };
    if !relative.ends_with(".parquet") {
        return Err(refused(
            table,
            &format!("reading the Hudi base file {relative}, which is not Parquet"),
        ));
    }
    let path = Path::parse(format!("{root}/{relative}"))
        .map_err(|e| internal(format!("the Hudi base file {relative}: {e}")))?;
    let known = slice.base_file.as_ref();
    let known = known.and_then(|f| f.file_metadata.as_ref()).map(|m| m.size);
    let size = match known.filter(|s| *s > 0) {
        Some(size) => size,
        None => match ctx.head(store, &path).await? {
            Some(meta) => meta.size,
            None => {
                return Err(krishiv_common::error::FailedReadFileFileNotExist {
                    path: path.to_string(),
                }
                .into());
            }
        },
    };
    Ok(Some(FileRef {
        store: store.clone(),
        path,
        size,
        // Hudi never rewrites a base file under its name.
        version: VersionToken::Immutable,
        modified_micros: None,
    }))
}

/// The columns of `table` as it is now, in the engine's types; `name` is for errors.
pub(crate) async fn stored_schema(table: &Table, name: &str) -> Result<SchemaRef, KrishivError> {
    engine_schema(&library_schema(table, name).await?.0, name)
}

/// The columns as the library has them, and whether the table has Hudi's own among them.
async fn library_schema(table: &Table, name: &str) -> Result<(Schema, bool), KrishivError> {
    let meta_fields = table
        .hudi_options()
        .get("hoodie.populate.meta.fields")
        .is_none_or(|set| !set.eq_ignore_ascii_case("false"));
    let stored = if meta_fields {
        table.get_schema_with_meta_fields().await
    } else {
        table.get_schema().await
    };
    Ok((stored.map_err(|e| from_hudi(&e, name))?, meta_fields))
}

/// The table's columns as the engine's types. Nested fields are nullable, as a file read has them.
pub(crate) fn engine_schema(stored: &Schema, table: &str) -> Result<SchemaRef, KrishivError> {
    let fields = stored
        .fields()
        .iter()
        .map(|f| {
            let known = f.as_ref().clone().with_data_type(spark_like(f));
            let spark = DataType::from_arrow_field(&known).map_err(|_| {
                refused(
                    table,
                    &format!("reading the column {} of type {}", f.name(), f.data_type()),
                )
            })?;
            Ok(spark.to_arrow_field(f.name(), f.is_nullable()))
        })
        .collect::<Result<Vec<Field>, KrishivError>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// Whether two of `fields`, or of the fields inside one, have the same name but for its case. Such a table is
/// read by exact names.
pub(crate) fn differ_in_case(fields: &Fields) -> bool {
    let mut seen = HashSet::new();
    fields.iter().any(|f| {
        let inside = match f.data_type() {
            ArrowType::Struct(fields) => differ_in_case(fields),
            ArrowType::List(f) | ArrowType::Map(f, _) => {
                differ_in_case(&Fields::from(vec![Arc::clone(f)]))
            }
            _ => false,
        };
        inside || !seen.insert(f.name().to_lowercase())
    })
}

/// The type of `field` with every timestamp in microseconds and nested fields nullable.
fn spark_like(field: &Field) -> ArrowType {
    let nullable = |f: &Arc<Field>| {
        Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(spark_like(f))
                .with_nullable(true),
        )
    };
    match field.data_type() {
        ArrowType::Timestamp(TimeUnit::Millisecond | TimeUnit::Second, zone) => {
            ArrowType::Timestamp(TimeUnit::Microsecond, zone.clone())
        }
        // An extension type (a variant) has a layout of its own.
        ArrowType::Struct(fields) if field.metadata().is_empty() => {
            ArrowType::Struct(fields.iter().map(nullable).collect())
        }
        ArrowType::List(f) | ArrowType::LargeList(f) => ArrowType::List(nullable(f)),
        ArrowType::Map(entries, sorted) => match entries.data_type() {
            ArrowType::Struct(kv) if kv.len() == 2 => {
                let key = kv[0].as_ref().clone().with_data_type(spark_like(&kv[0]));
                let kv = Fields::from(vec![Arc::new(key), nullable(&kv[1])]);
                let entries = entries
                    .as_ref()
                    .clone()
                    .with_data_type(ArrowType::Struct(kv));
                ArrowType::Map(Arc::new(entries), *sorted)
            }
            _ => field.data_type().clone(),
        },
        other => other.clone(),
    }
}

impl Hidden {
    /// The columns, as the planner's types; `UNSUPPORTED_FEATURE.TABLE_OPERATION` for an ordering column of
    /// a type Spark does not have.
    fn fields(&self, table: &str) -> Result<Vec<StructField>, KrishivError> {
        self.arrow()
            .iter()
            .map(|f| {
                let t = DataType::from_arrow_field(f).map_err(|_| {
                    let what = format!("ordering rows by a column of type {}", f.data_type());
                    refused(table, &what)
                })?;
                Ok(StructField::new(f.name(), t, f.is_nullable()))
            })
            .collect()
    }
}

/// The format of Hudi's base files and timeline history, from the registry.
pub(crate) fn parquet() -> Result<Arc<dyn FileFormat>, KrishivError> {
    FormatRegistry::with_defaults().get("parquet")
}
