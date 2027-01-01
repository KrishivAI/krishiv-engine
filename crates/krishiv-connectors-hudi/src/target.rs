// SPDX-License-Identifier: Apache-2.0
//! The tables a write goes to: [`WritableHudiTable`] for one that exists, [`NewHudiTable`] for one that the
//! write makes.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::Table;
use hudi_core::table::builder::TableBuilder;
use hudi_core::write::TableCreateBuilder;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::planner::{
    MemoryTable, MergeOnRead, RowLevelOperation, RowLevelTable, TableCapabilities, TableProvider,
    WriteMode, WriteRequest,
};
use krishiv_exec::{ScanPushdown, Sink};
use krishiv_io::{IoContext, StoreId};
use krishiv_optimizer::TableStats;
use object_store::ObjectStore;
use object_store::path::Path;
use tokio::runtime::Handle;
use url::Url;

use crate::error::{from_hudi, internal, refused, unsupported};
use crate::fence::Fence;
use crate::lock::Times;
use crate::options::{PART, invalid};
use crate::row_level::HudiRowLevel;
use crate::sink::{Change, HudiWrite, IfExists, Job};
use crate::store::IoStore;
use crate::table::{HudiTable, differ_in_case, stored_schema};
use crate::write_options::{HudiWriteOptions, Operation};

/// The columns Hudi adds to every row.
pub const META: [&str; 5] = [
    "_hoodie_commit_time",
    "_hoodie_commit_seqno",
    "_hoodie_record_key",
    "_hoodie_partition_path",
    "_hoodie_file_name",
];

/// A write option of a write that is only for a new table: [`IF_EXISTS_IGNORE`] does nothing when another
/// write has made the table, any other value fails.
pub const IF_EXISTS: &str = "krishiv.internal.hudi.ifExists";
/// The value of [`IF_EXISTS`] of `ignore`.
pub const IF_EXISTS_IGNORE: &str = "ignore";

/// The write option (any value) of an `INSERT OVERWRITE` that names its partition.
pub const ONE_PARTITION: &str = "__krishiv_hudi_one_partition";

/// Where a table is, or is to be made.
#[derive(Clone)]
pub(crate) struct Place {
    pub(crate) ctx: IoContext,
    pub(crate) store: StoreId,
    pub(crate) root: Path,
    pub(crate) url: Url,
    /// The table's name in errors.
    pub(crate) name: String,
    pub(crate) options: HudiWriteOptions,
    /// Whether the statement names the partition it replaces.
    pub(crate) one_partition: bool,
    /// The columns of the table that the write makes when there is none.
    pub(crate) create: Option<SchemaRef>,
}

impl fmt::Debug for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Place({})", self.name)
    }
}

impl Place {
    /// Whether there is a table at the location.
    pub(crate) async fn exists(&self) -> Result<bool, KrishivError> {
        let properties = self.root.clone().join(".hoodie").join("hoodie.properties");
        Ok(self.ctx.head(&self.store, &properties).await?.is_some())
    }

    /// The table as it is now, made first if this write makes it. `fence` guards what the table writes.
    pub(crate) async fn open_or_create(&self, fence: Arc<Fence>) -> Result<Table, KrishivError> {
        let io: Arc<dyn ObjectStore> = Arc::new(IoStore::writable(
            self.ctx.clone(),
            self.store.clone(),
            self.root.clone(),
            fence,
        ));
        let failed = |e| from_hudi(&e, &self.name);
        let missing = !self.exists().await?;
        if let Some(schema) = self.create.as_ref().filter(|_| missing) {
            let made = self.builder()?.with_schema(schema).map_err(failed)?;
            let made = made.with_object_store(Arc::clone(&io));
            made.create().await.map_err(failed)?;
        }
        let mut open = TableBuilder::from_base_uri(self.url.as_str())
            .with_object_store(io)
            .with_hudi_option("hoodie.merge.use.record.positions", "true")
            .with_hudi_option(
                "hoodie.memory.merge.max.size",
                crate::scan::LIBRARY_MOST.to_string(),
            )
            .with_hudi_options(&self.options.passed);
        if !self.options.passed.contains_key("hoodie.compact.inline") {
            // As Spark's batch writes: after five delta commits the write compacts.
            open = open.with_hudi_option("hoodie.compact.inline", "true");
        }
        let table = open.build().await.map_err(failed)?;
        let properties = table.hudi_options();
        self.options.agree_with(&properties, false)?;
        // In a table with the columns `a` and `A`, a name in another case is another column.
        if let Err(e) = self.options.agree_with(&properties, true)
            && differ_in_case(stored_schema(&table, &self.name).await?.fields())
        {
            return Err(e);
        }
        let fields = |key: &str| {
            let names = properties.get(key).map_or("", String::as_str);
            names.split(',').filter(|n| !n.trim().is_empty()).count()
        };
        self.options.check_key_generator(
            fields("hoodie.table.recordkey.fields"),
            fields("hoodie.table.partition.fields"),
        )?;
        Ok(table)
    }

    fn builder(&self) -> Result<TableCreateBuilder, KrishivError> {
        let o = &self.options;
        let Some(name) = o.table_name.as_deref().filter(|n| !n.is_empty()) else {
            return Err(invalid("hoodie.table.name", "", "it must be set"));
        };
        let count = |names: &Option<Vec<String>>| names.as_ref().map_or(0, Vec::len);
        o.check_key_generator(count(&o.record_key), count(&o.partitions))?;
        let encode = o.url_encode.unwrap_or(false);
        let metadata = o.metadata.unwrap_or(true);
        let mut new = Table::create(self.url.as_str())
            .with_table_name(name)
            .with_table_type(o.table_type.clone().unwrap_or(TableTypeValue::CopyOnWrite))
            .with_table_version(o.version.unwrap_or(9))
            .with_record_key_fields(o.record_key.clone().unwrap_or_default())
            .with_partition_fields(o.partitions.clone().unwrap_or_default())
            .with_ordering_fields(o.ordering.clone().unwrap_or_default())
            .with_hive_style_partitioning(o.hive_style.unwrap_or(false))
            .with_metadata_table_enabled(metadata);
        if metadata {
            new = new
                .with_record_index_enabled(o.record_index.unwrap_or(false))
                .with_column_stats_enabled(o.column_stats.unwrap_or(true));
        }
        if encode {
            new = new.with_option("hoodie.datasource.write.partitionpath.urlencode", "true");
        }
        Ok(new)
    }
}

impl HudiWriteOptions {
    /// Refuses options that say something else than the table's properties do, as Hudi does. Column names are compared with
    /// their case when `exact`.
    fn agree_with(&self, table: &HashMap<String, String>, exact: bool) -> Result<(), KrishivError> {
        let same = |a: &str, b: &str| a == b || (!exact && a.eq_ignore_ascii_case(b));
        let list = |names: &Option<Vec<String>>| names.as_ref().map(|n| n.join(","));
        let kind = self.table_type.as_ref().map(|t| t.as_ref().to_owned());
        let flag = |f: Option<bool>| f.map(|f| f.to_string());
        for (key, given, default) in [
            ("hoodie.table.name", self.table_name.clone(), ""),
            ("hoodie.table.type", kind, "COPY_ON_WRITE"),
            ("hoodie.table.recordkey.fields", list(&self.record_key), ""),
            ("hoodie.table.partition.fields", list(&self.partitions), ""),
            (
                "hoodie.datasource.write.hive_style_partitioning",
                flag(self.hive_style),
                "false",
            ),
            (
                "hoodie.datasource.write.partitionpath.urlencode",
                flag(self.url_encode),
                "false",
            ),
        ] {
            let Some(given) = given else { continue };
            let stored = table.get(key).map_or(default, String::as_str);
            let columns = key.ends_with(".fields");
            if !(same(&given, stored) || !columns && given.eq_ignore_ascii_case(stored)) {
                return Err(invalid(key, &given, &format!("the table has '{stored}'")));
            }
        }
        let stored = ordering_fields(table);
        match (list(&self.ordering), stored) {
            (Some(given), Some(stored)) if !same(&given, stored) => Err(invalid(
                "hoodie.table.ordering.fields",
                &given,
                &format!("the table has '{stored}'"),
            )),
            _ => Ok(()),
        }
    }

    /// The change that a write of `mode` makes, on a table with record keys or without.
    fn change(&self, mode: &WriteMode, keyed: bool) -> Result<Change, KrishivError> {
        let operation = self.operation_on(keyed);
        Ok(match (mode, operation) {
            (WriteMode::Append, Operation::Upsert) => Change::Upsert,
            (WriteMode::Append, Operation::Insert) => Change::Append,
            (WriteMode::Append, Operation::Delete) => Change::Delete,
            (WriteMode::Append, Operation::Overwrite) => Change::Overwrite { combine: false },
            (WriteMode::Truncate | WriteMode::OverwriteDynamic, Operation::Delete) => {
                return Err(unsupported(
                    "the Hudi write operation delete in a save mode but append",
                ));
            }
            (WriteMode::Truncate, operation) => Change::Overwrite {
                combine: operation == Operation::Upsert,
            },
            (WriteMode::Append, Operation::OverwritePartitions)
            | (WriteMode::OverwriteDynamic, _) => Change::OverwritePartitions,
            (WriteMode::OverwriteByFilter(_), _) => {
                return Err(unsupported(
                    "overwriting the rows of a Hudi table that match a filter",
                ));
            }
            _ => return Err(unsupported("this write mode on a Hudi table")),
        })
    }
}

fn capabilities() -> TableCapabilities {
    let mut capabilities = TableCapabilities::default();
    capabilities.batch_write = true;
    capabilities.truncate = true;
    capabilities.overwrite_dynamic = true;
    capabilities
}

/// Refuses to write columns with a decimal of up to 18 digits: the library stores it as an integer, and Hudi's own
/// writer then cannot rewrite the file, so Spark could no longer change the table.
fn refuse_short_decimals(schema: &Schema, table: &str) -> Result<(), KrishivError> {
    fn has(t: &ArrowType) -> bool {
        match t {
            ArrowType::Decimal32(..) | ArrowType::Decimal64(..) => true,
            ArrowType::Decimal128(precision, _) => *precision <= 18,
            ArrowType::Struct(fields) => fields.iter().any(|f| has(f.data_type())),
            ArrowType::List(f)
            | ArrowType::LargeList(f)
            | ArrowType::ListView(f)
            | ArrowType::Map(f, _) => has(f.data_type()),
            _ => false,
        }
    }
    match schema.fields().iter().find(|f| has(f.data_type())) {
        Some(f) => Err(refused(
            table,
            &format!(
                "writing the column {} with a decimal of fewer than 19 digits",
                f.name()
            ),
        )),
        None => Ok(()),
    }
}

/// The columns the library is given for `schema`: it knows no view types.
pub(crate) fn plain(schema: &Schema) -> SchemaRef {
    let fields = schema.fields().iter().map(|f| plain_field(f));
    Arc::new(Schema::new(fields.collect::<Vec<Field>>()))
}

fn plain_field(field: &Field) -> Field {
    let inner = |f: &Arc<Field>| Arc::new(plain_field(f));
    let plain = match field.data_type() {
        ArrowType::Utf8View | ArrowType::LargeUtf8 => ArrowType::Utf8,
        ArrowType::BinaryView | ArrowType::LargeBinary => ArrowType::Binary,
        ArrowType::Struct(fields) => ArrowType::Struct(fields.iter().map(inner).collect()),
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::ListView(f) => {
            ArrowType::List(inner(f))
        }
        ArrowType::Map(f, sorted) => ArrowType::Map(inner(f), *sorted),
        other => other.clone(),
    };
    field.clone().with_data_type(plain)
}

/// `batches` with the types of `columns`, by position: the engine has matched the names. Hudi's own columns
/// go, when the rows have them: the library writes them anew.
pub(crate) fn fit(
    batches: &[RecordBatch],
    columns: &SchemaRef,
) -> Result<Vec<RecordBatch>, KrishivError> {
    // A value that does not fit fails the write; it must not become NULL.
    let strict = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let is_data = |f: &&Arc<Field>| !META.contains(&f.name().as_str());
    let data = columns.fields().iter().filter(is_data).cloned();
    let data = Arc::new(Schema::new(data.collect::<Vec<_>>()));
    let fitted = |batch: &RecordBatch| {
        let given = if batch.num_columns() == data.fields().len() {
            data.fields()
        } else {
            columns.fields()
        };
        if batch.num_columns() != given.len() {
            return Err(internal(format!(
                "{} columns for a Hudi table of {}",
                batch.num_columns(),
                columns.fields().len()
            )));
        }
        let arrays = batch
            .columns()
            .iter()
            .zip(given)
            .filter(|(_, field)| is_data(field))
            .map(|(array, field)| cast_with_options(array, field.data_type(), &strict))
            .collect::<Result<Vec<_>, _>>();
        arrays
            .and_then(|arrays| RecordBatch::try_new(Arc::clone(&data), arrays))
            .map_err(|e| internal(format!("a row for a Hudi table: {e}")))
    };
    batches.iter().map(fitted).collect()
}

/// Where the commits of writes run: each is a task of its own, which a cancelled query does not stop.
#[derive(Clone)]
pub struct WriteTasks {
    /// The runtime of the tasks.
    pub handle: Handle,
    /// Called when a task ends, also when it fails: the table may have changed, and the query that started
    /// the task may be long over.
    pub ended: Arc<dyn Fn() + Send + Sync>,
}

impl fmt::Debug for WriteTasks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteTasks").finish_non_exhaustive()
    }
}

/// Calls [`WriteTasks::ended`] when it is dropped, so after a panic too.
struct Ended(Arc<dyn Fn() + Send + Sync>);

impl Drop for Ended {
    fn drop(&mut self) {
        (self.0)();
    }
}

impl WriteTasks {
    /// Runs `commit` as a task and waits for it. `what` names it in errors. The future is boxed, so that
    /// callers in other crates do not have to prove the library's deep futures `Send`.
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        what: &str,
        commit: BoxFuture<'static, Result<T, KrishivError>>,
    ) -> Result<T, KrishivError> {
        let ended = Ended(Arc::clone(&self.ended));
        let task = self.handle.spawn(async move {
            let _ended = ended;
            commit.await
        });
        task.await
            .map_err(|e| internal(format!("the Hudi {what} task stopped: {e}")))?
    }
}

/// A table that exists, with the tasks its writes run as.
#[derive(Clone, Debug)]
pub struct WritableHudiTable {
    pub(crate) table: HudiTable,
    pub(crate) tasks: WriteTasks,
}

impl HudiTable {
    /// The table as the target of writes, which commit in `tasks`. Only a read of the table as it
    /// is now takes writes.
    #[must_use]
    pub fn writable(&self, tasks: WriteTasks) -> WritableHudiTable {
        WritableHudiTable {
            table: self.clone(),
            tasks,
        }
    }
}

impl WritableHudiTable {
    /// [`HudiTable::provider`], which takes writes when it is of the whole table.
    #[must_use]
    pub fn provider(&self, options: &BTreeMap<String, OptionValue>) -> Arc<dyn TableProvider> {
        if options.contains_key(PART) {
            self.table.provider(options)
        } else {
            Arc::new(self.clone())
        }
    }

    /// Merges the table's log files into new base files, as one commit: its instant and the number of file
    /// groups it rewrote, `None` when no file group has log files.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` on a copy-on-write table, a refused option, and whatever the
    /// commit fails with.
    pub async fn compact(
        &self,
        options: &BTreeMap<String, String>,
    ) -> Result<Option<(String, usize)>, KrishivError> {
        let job = Job {
            tasks: self.tasks.clone(),
            times: Times::default(),
            place: self.place(options)?,
            change: Change::Append,
            if_exists: None,
            columns: self.columns(),
            writer: writer_name(),
        };
        // A task of its own, so that a cancelled statement cannot stop a commit half way.
        let compaction = Box::pin(async move { job.compact().await });
        self.tasks.run("compaction", compaction).await
    }

    pub(crate) fn place(&self, options: &BTreeMap<String, String>) -> Result<Place, KrishivError> {
        let inner = &self.table.inner;
        refuse_short_decimals(&inner.stored, &inner.name)?;
        Ok(Place {
            ctx: inner.ctx.clone(),
            store: inner.store.clone(),
            root: inner.root.clone(),
            url: inner.table.base_url(),
            name: inner.name.clone(),
            options: HudiWriteOptions::parse(options)?,
            one_partition: options.contains_key(ONE_PARTITION),
            create: None,
        })
    }

    /// The table's columns as it stores them, Hudi's own first when it has them.
    pub(crate) fn columns(&self) -> SchemaRef {
        plain(&self.table.inner.stored)
    }

    fn keyed(&self) -> bool {
        keyed(&self.table.inner.table)
    }
}

/// The ordering columns in the options of a table, when it has any.
pub(crate) fn ordering_fields<S: std::hash::BuildHasher>(
    options: &HashMap<String, String, S>,
) -> Option<&String> {
    // Tables before version 9 have them under the second name.
    let names = [
        "hoodie.table.ordering.fields",
        "hoodie.table.precombine.field",
    ];
    let mut named = names.iter().filter_map(|key| options.get(*key));
    named.find(|fields| !fields.trim().is_empty())
}

/// Whether the rows of `table` give their record keys. Otherwise the writer made the keys up.
pub(crate) fn keyed(table: &Table) -> bool {
    let options = table.hudi_options();
    let keys = options.get("hoodie.table.recordkey.fields");
    keys.is_some_and(|k| !k.trim().is_empty())
}

impl TableProvider for WritableHudiTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        self.table.scan()
    }

    fn merge_on_read(&self) -> Option<MergeOnRead> {
        self.table.merge_on_read()
    }

    fn statistics(&self) -> Option<TableStats> {
        self.table.statistics()
    }

    fn capabilities(&self) -> TableCapabilities {
        if self.table.is_latest() {
            capabilities()
        } else {
            TableCapabilities::default()
        }
    }

    fn row_level(&self, op: RowLevelOperation) -> Option<Arc<dyn RowLevelTable>> {
        if !self.table.is_latest() {
            return None;
        }
        Some(Arc::new(HudiRowLevel::new(self, op)?))
    }

    fn writer(&self, request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        self.capabilities()
            .check(&request.mode, &request.table_name)?;
        let place = self.place(&request.options)?;
        let change = place.options.change(&request.mode, self.keyed())?;
        Ok(Arc::new(HudiWrite::new(Job {
            tasks: self.tasks.clone(),
            times: Times::default(),
            place,
            change,
            if_exists: None,
            columns: self.columns(),
            writer: writer_name(),
        })))
    }
}

/// A table that does not exist yet: its first write makes it.
#[derive(Debug)]
pub struct NewHudiTable {
    place: Place,
    schema: SchemaRef,
    tasks: WriteTasks,
}

/// What a [`NewHudiTable`] is made from.
#[derive(Debug)]
pub struct HudiCreate {
    /// The query's I/O.
    pub io: IoContext,
    /// The store the table will be in.
    pub store: StoreId,
    /// The table's folder, which the caller has checked.
    pub root: Url,
    /// The columns.
    pub schema: SchemaRef,
    /// The tasks the write commits in.
    pub tasks: WriteTasks,
}

impl NewHudiTable {
    /// A table with `options` where `new` says.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` without a table name, `UNSUPPORTED_FEATURE.TABLE_OPERATION`
    /// for a key, partition or ordering column that the rows do not have, or for a decimal of fewer than
    /// 19 digits.
    pub fn new(new: HudiCreate, options: HudiWriteOptions) -> Result<Self, KrishivError> {
        let name = new.root.as_str().trim_end_matches('/').to_owned();
        let named = [&options.record_key, &options.partitions, &options.ordering];
        for column in named.into_iter().flatten().flatten() {
            if new.schema.field_with_name(column).is_err() {
                return Err(refused(
                    &name,
                    &format!(
                        "a Hudi key, partition or ordering column {column} that is not a top-level column"
                    ),
                ));
            }
        }
        refuse_short_decimals(&new.schema, &name)?;
        let root = Path::from_url_path(new.root.path())
            .map_err(|e| internal(format!("the Hudi table URL {}: {e}", new.root)))?;
        let place = Place {
            ctx: new.io,
            store: new.store,
            root,
            url: new.root,
            name,
            options,
            one_partition: false,
            create: Some(plain(&new.schema)),
        };
        place.builder()?;
        Ok(Self {
            place,
            schema: new.schema,
            tasks: new.tasks,
        })
    }
}

impl TableProvider for NewHudiTable {
    /// No rows.
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        MemoryTable::new(Arc::clone(&self.schema), Vec::new()).scan()
    }

    fn capabilities(&self) -> TableCapabilities {
        capabilities()
    }

    fn writer(&self, request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        self.capabilities()
            .check(&request.mode, &request.table_name)?;
        let keyed = self.place.options.record_key.as_ref();
        let keyed = keyed.is_some_and(|k| !k.is_empty());
        Ok(Arc::new(HudiWrite::new(Job {
            tasks: self.tasks.clone(),
            times: Times::default(),
            place: self.place.clone(),
            change: self.place.options.change(&request.mode, keyed)?,
            if_exists: request
                .options
                .get(IF_EXISTS)
                .map(|then| match then.as_str() {
                    IF_EXISTS_IGNORE => IfExists::Ignore,
                    _ => IfExists::Fail,
                }),
            columns: plain(&self.schema),
            writer: writer_name(),
        })))
    }
}

/// A name no other write has: a lock's file tells its writer by it.
pub(crate) fn writer_name() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static WRITES: AtomicU64 = AtomicU64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let count = WRITES.fetch_add(1, Ordering::Relaxed);
    format!("krishiv {} {now} {count}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Who waits for the task can go: the task goes on, and its end is still told.
    #[tokio::test]
    async fn a_task_ends_after_its_query_is_gone() {
        let (told, end) = tokio::sync::oneshot::channel();
        let told = std::sync::Mutex::new(Some(told));
        let tasks = WriteTasks {
            handle: Handle::current(),
            ended: Arc::new(move || {
                let told = told.lock().unwrap().take();
                told.unwrap().send(()).unwrap();
            }),
        };
        let (go, wait) = tokio::sync::oneshot::channel::<()>();
        let mut run = Box::pin(tasks.run(
            "commit",
            Box::pin(async move {
                wait.await.unwrap();
                Ok(())
            }),
        ));
        assert!(futures::poll!(run.as_mut()).is_pending());
        drop(run);
        go.send(()).unwrap();
        end.await.unwrap();
    }
}
