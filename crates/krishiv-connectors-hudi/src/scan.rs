// SPDX-License-Identifier: Apache-2.0
//! The scan of file slices with log files.
//!
//! For a table whose versions the engine merges, a slice gives its log records, oldest first, then the rows
//! of its base file, each with the [`Hidden`] columns the planner's keyed merge needs. Rows of one slice are
//! matched by their position in the base file when every log block says it, else by record key; a slice
//! never mixes the two.
//!
//! What the engine has no merge rule for the library merges: such a slice gives rows, not versions, and
//! each passes the merge as a base row of its own.

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, Int8Array, Int32Array, Int64Array, RecordBatch, RecordBatchOptions,
    new_null_array,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use futures::StreamExt;
use futures::stream::BoxStream;
use hudi_core::error::CoreError;
use hudi_core::file_group::log_rows::{LogRowBlock, LogRows};
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::schema::batch_evolution::project_batch_to_schema;
use krishiv_common::error::KrishivError;
use krishiv_exec::{
    FilterPushdown, GlobalState, LocalState, PushedFilter, QueryContext, RowKind, RuntimeFilters,
    ScanPushdown, ScanPushdowns, Source, SourceRows, TaskContext,
};
use krishiv_io::{
    ByteRange, ColumnPath, FieldMapping, FileRef, MetadataCols, ScanGate, ScanRequest, ScanStream,
    project_batch, project_schema, scalar_column,
};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;
use tokio::sync::OnceCell;

use crate::error::{from_hudi, internal};
use crate::table::{Inner, LogRead, OrderingColumn, differ_in_case};

/// Hudi's record key column.
const RECORD_KEY: &str = "_hoodie_record_key";

/// Memory of one slice the library merges, which holds its log records in a map: the size of the log files
/// times [`LIBRARY_EXPANSION`], within these. A map that outgrows the most fails the query; it cannot spill,
/// since the library spills to RocksDB (ADR 0019).
const LIBRARY_LEAST: usize = 64 << 20;
pub(crate) const LIBRARY_MOST: usize = 1 << 30;
const LIBRARY_EXPANSION: usize = 8;

/// The columns of a version that are not the table's.
#[derive(Clone, Debug)]
pub(crate) struct Hidden {
    /// The type ordering values compare as, for a merge by event time.
    pub(crate) ordering: Option<DataType>,
    /// Ends every hidden name, so that none of them is a column of the table.
    suffix: String,
}

impl Hidden {
    const SLICE: &str = "_krishiv_hudi_slice";
    const KEY: &str = "_krishiv_hudi_key";
    const POSITION: &str = "_krishiv_hudi_position";
    const SEQUENCE: &str = "_krishiv_hudi_sequence";
    const KIND: &str = "_krishiv_hudi_kind";
    const ORDERING: &str = "_krishiv_hudi_ordering";

    /// The hidden columns of a table whose columns are `taken`: their names end in the first number with
    /// which no column of the table has one, ignoring case as Spark's resolution does.
    pub(crate) fn new(ordering: Option<DataType>, taken: &Schema) -> Self {
        let names = [
            Self::SLICE,
            Self::KEY,
            Self::POSITION,
            Self::SEQUENCE,
            Self::KIND,
            Self::ORDERING,
        ];
        let used = |suffix: &str| {
            taken.fields().iter().any(|f| {
                names
                    .iter()
                    .any(|n| f.name().eq_ignore_ascii_case(&format!("{n}{suffix}")))
            })
        };
        let mut suffix = String::new();
        let mut n = 0u32;
        while used(&suffix) {
            n += 1;
            suffix = format!("_{n}");
        }
        Self { ordering, suffix }
    }

    fn named(&self, name: &str) -> String {
        format!("{name}{}", self.suffix)
    }

    /// What makes two rows versions of one row: the slice, then the key or the position (the other is NULL).
    pub(crate) fn key(&self) -> Vec<String> {
        [Self::SLICE, Self::KEY, Self::POSITION]
            .map(|n| self.named(n))
            .into()
    }

    pub(crate) fn sequence(&self) -> String {
        self.named(Self::SEQUENCE)
    }

    pub(crate) fn kind(&self) -> String {
        self.named(Self::KIND)
    }

    /// The column of the ordering values; `None` without one.
    pub(crate) fn ordering_column(&self) -> Option<String> {
        self.ordering.as_ref().map(|_| self.named(Self::ORDERING))
    }

    pub(crate) fn arrow(&self) -> Vec<FieldRef> {
        let mut fields = vec![
            Field::new(self.named(Self::SLICE), DataType::Int32, false),
            Field::new(self.named(Self::KEY), DataType::Utf8View, true),
            Field::new(self.named(Self::POSITION), DataType::Int64, true),
            Field::new(self.named(Self::SEQUENCE), DataType::Int64, false),
            Field::new(self.named(Self::KIND), DataType::Int8, false),
        ];
        if let Some(t) = &self.ordering {
            let t = match t {
                DataType::Utf8 => DataType::Utf8View,
                other => other.clone(),
            };
            fields.push(Field::new(self.named(Self::ORDERING), t, true));
        }
        fields.into_iter().map(Arc::new).collect()
    }
}

/// The scan the planner pushes columns into. Without hidden columns it reads rows the library merged.
#[derive(Clone)]
pub(crate) struct SliceScan {
    table: Arc<Inner>,
    hidden: Option<Hidden>,
    schema: SchemaRef,
}

impl SliceScan {
    pub(crate) fn new(table: Arc<Inner>, hidden: Option<Hidden>) -> Self {
        let schema = match &hidden {
            None => Arc::clone(&table.schema),
            // A delete has a key and no values.
            Some(hidden) => {
                let mut fields: Vec<FieldRef> = nullable(&table.schema);
                fields.extend(hidden.arrow());
                Arc::new(Schema::new(fields))
            }
        };
        Self {
            table,
            hidden,
            schema,
        }
    }

    /// The slices whose partition `filters` do not rule out.
    fn kept(&self, filters: &[PushedFilter]) -> Result<Vec<usize>, KrishivError> {
        let all = 0..self.table.slices.len();
        if filters.is_empty() || self.table.told.is_empty() || self.hidden.is_none() {
            return Ok(all.collect());
        }
        let schema = Arc::new(Schema::new(nullable(&self.schema)));
        let mut kept = Vec::new();
        for i in all {
            let values = self
                .table
                .values(&self.table.slices[i].slice.partition_path)?;
            let columns = schema.fields().iter().enumerate().map(|(c, f)| {
                match self.table.told.iter().position(|t| *t == c) {
                    Some(at) => scalar_column(f, &values[at], 1),
                    None => Ok(new_null_array(f.data_type(), 1)),
                }
            });
            let columns = columns.collect::<Result<Vec<_>, _>>()?;
            let row = RecordBatch::try_new(Arc::clone(&schema), columns).map_err(arrow)?;
            // They read partition columns only and cannot raise; one that does is left to the filter above.
            let dropped = filters.iter().any(|f| {
                f.predicate
                    .evaluate(&row)
                    .is_ok_and(|keep| !(keep.is_valid(0) && keep.value(0)))
            });
            if !dropped {
                kept.push(i);
            }
        }
        Ok(kept)
    }
}

fn nullable(schema: &Schema) -> Vec<FieldRef> {
    schema
        .fields()
        .iter()
        .map(|f| Arc::new(f.as_ref().clone().with_nullable(true)))
        .collect()
}

impl ScanPushdown for SliceScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn filter_pushdown(&self, _: &PushedFilter) -> FilterPushdown {
        if self.hidden.is_some() && !self.table.told.is_empty() {
            FilterPushdown::Inexact
        } else {
            FilterPushdown::Unsupported
        }
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if self.hidden.is_none() && !self.table.reads_whole() {
            return Err(internal(
                "a Hudi table with log files was not planned as a merge",
            ));
        }
        if pushdowns.selection.is_some()
            || pushdowns.row_id
            || pushdowns.metadata != MetadataCols::default()
            || !pushdowns.variant_requests.is_empty()
        {
            return Err(crate::error::unsupported(
                "_metadata columns, row ids and row selections over a Hudi table with log files",
            ));
        }
        let projection = pushdowns.projection.unwrap_or_else(|| {
            let fields = self.schema.fields().iter();
            fields.map(|f| ColumnPath::new(f.name())).collect()
        });
        let table_width = self.table.schema.fields().len();
        let mut wide: Vec<usize> = Vec::new();
        for c in &projection {
            let at = self.schema.index_of(c.root()).map_err(arrow)?;
            if at < table_width && !wide.contains(&at) {
                wide.push(at);
            }
        }
        // The library reads no batch without columns.
        if wide.is_empty() {
            wide.push(0);
        }
        let columns: Vec<FieldRef> = wide
            .iter()
            .map(|&c| Arc::clone(&self.schema.fields()[c]))
            .collect();
        let mut all = columns.clone();
        if let Some(hidden) = &self.hidden {
            all.extend(hidden.arrow());
        }
        let full = Arc::new(Schema::new(all));
        Ok(Arc::new(SliceSource {
            kept: self.kept(&pushdowns.filters)?,
            output: project_schema(&full, &projection)?,
            projection,
            told: wide
                .iter()
                .map(|c| self.table.told.iter().position(|t| t == c))
                .collect(),
            columns: Arc::new(Schema::new(columns)),
            full,
            runtime: pushdowns.dynamic,
            versions: self.hidden.is_some(),
            table: Arc::clone(&self.table),
        }))
    }
}

struct SliceSource {
    table: Arc<Inner>,
    kept: Vec<usize>,
    /// The table's columns that are read.
    columns: SchemaRef,
    /// Per column, its place among the ones a partition's path tells.
    told: Vec<Option<usize>>,
    /// [`columns`](Self::columns), then the hidden ones.
    full: SchemaRef,
    projection: Vec<ColumnPath>,
    output: SchemaRef,
    /// Whether the hidden columns are there.
    versions: bool,
    runtime: RuntimeFilters,
}

/// What the scan's drivers share.
struct Global {
    /// Made by the first driver, with the running query's read budget.
    reader: OnceCell<FileGroupReader>,
    next: AtomicUsize,
}

/// One driver's state.
struct Local {
    query: Arc<QueryContext>,
    memory: Reservation,
    gate: Arc<ScanGate>,
    rows: SourceRows,
    /// The first partition id of this driver's scan; slices are numbered from it.
    base: u32,
    current: Option<Open>,
    claimed: u64,
}

/// A slice being read.
struct Open {
    /// Its place in the table's slices.
    slice: usize,
    state: State,
    /// Rows read and not handed out yet.
    ready: VecDeque<RecordBatch>,
    /// What the state holds.
    memory: Reservation,
}

enum State {
    /// Log records, then the base file.
    Logs {
        logs: Box<LogRows>,
        sequence: i64,
        /// Bytes reserved for the log blocks in memory: the largest window of them, fetched and decoded.
        window: usize,
    },
    Base {
        stream: Box<ScanStream>,
        by_position: bool,
    },
    /// Rows the library merged, numbered.
    Library {
        rows: BoxStream<'static, Result<RecordBatch, CoreError>>,
        read: i64,
        /// Bytes of the library's map.
        held: usize,
    },
    Done,
}

/// The hidden columns' values of some rows.
struct Version {
    key: Option<ArrayRef>,
    position: Option<ArrayRef>,
    sequence: ArrayRef,
    kind: ArrayRef,
    ordering: Option<ArrayRef>,
}

/// `work`'s result, unless the query is cancelled first.
async fn or_cancelled<T>(
    query: &QueryContext,
    work: impl Future<Output = Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    tokio::select! {
        biased;
        () = query.cancelled() => Err(query.cancellation()),
        result = work => result,
    }
}

/// Makes `memory` hold `bytes`.
async fn hold(memory: &mut Reservation, bytes: usize) -> Result<(), KrishivError> {
    let have = memory.size();
    if bytes > have {
        memory.grow(bytes - have).await?;
    } else {
        memory.shrink(have - bytes);
    }
    Ok(())
}

impl SliceSource {
    fn hudi(&self, error: &CoreError) -> KrishivError {
        from_hudi(error, &self.table.name)
    }

    fn ordering(&self) -> Option<&OrderingColumn> {
        match &self.table.logs {
            LogRead::Merge(ordering) => ordering.as_ref(),
            LogRead::Library => None,
        }
    }

    async fn next(
        &self,
        local: &mut Local,
        global: &Global,
    ) -> Result<Option<Batch>, KrishivError> {
        let query = Arc::clone(&local.query);
        loop {
            query.check_cancelled()?;
            let reader = or_cancelled(
                &query,
                global.reader.get_or_try_init(|| {
                    self.table
                        .reader(self.table.ctx.charging(query.read_budget()))
                }),
            )
            .await?;
            if let Some(open) = local.current.as_mut() {
                if let Some(batch) = open.ready.pop_front() {
                    let split = u32::try_from(open.slice).unwrap_or(u32::MAX);
                    let split = local.base.saturating_add(split);
                    let batch = Batch::new(local.rows.apply(batch)?);
                    return Ok(Some(batch.with_split(Some(split))));
                }
                if matches!(open.state, State::Done) {
                    local.current = None;
                    continue;
                }
                let read = self.advance(&query, open, &local.gate);
                let Some(batch) = or_cancelled(&query, read).await? else {
                    continue;
                };
                let most = query.config().batch_size.max(1);
                let mut at = 0;
                while at < batch.num_rows() {
                    let rows = most.min(batch.num_rows() - at);
                    open.ready.push_back(batch.slice(at, rows));
                    at += rows;
                }
                continue;
            }
            let at = global.next.fetch_add(1, Ordering::Relaxed);
            let Some(&slice) = self.kept.get(at) else {
                return Ok(None);
            };
            local.claimed += 1;
            local.rows.start_partition();
            let memory = local.memory.split(0);
            local.current =
                Some(or_cancelled(&query, self.open(&query, reader, slice, memory)).await?);
        }
    }

    async fn open(
        &self,
        query: &QueryContext,
        reader: &FileGroupReader,
        slice: usize,
        mut memory: Reservation,
    ) -> Result<Open, KrishivError> {
        let merged = self.versions && matches!(self.table.logs, LogRead::Merge(_));
        let state = if merged {
            let compared = self.ordering().map(|o| o.compared.clone());
            let logs = reader
                .log_rows(
                    &self.table.slices[slice].slice,
                    Arc::clone(&self.columns),
                    compared,
                )
                .await
                .map_err(|e| self.hudi(&e))?;
            if logs.refusal().is_some() {
                self.library(query, slice, &mut memory).await?
            } else {
                let largest = usize::try_from(logs.window_bytes()).unwrap_or(usize::MAX);
                State::Logs {
                    window: largest.saturating_mul(LIBRARY_EXPANSION),
                    logs: Box::new(logs),
                    sequence: 0,
                }
            }
        } else {
            self.library(query, slice, &mut memory).await?
        };
        Ok(Open {
            slice,
            state,
            ready: VecDeque::new(),
            memory,
        })
    }

    /// `slice` merged by the library.
    async fn library(
        &self,
        query: &QueryContext,
        slice: usize,
        memory: &mut Reservation,
    ) -> Result<State, KrishivError> {
        let slice = &self.table.slices[slice].slice;
        let logs = slice.log_size_bytes().unwrap_or(0);
        let held = usize::try_from(logs)
            .unwrap_or(usize::MAX)
            .saturating_mul(LIBRARY_EXPANSION)
            .clamp(LIBRARY_LEAST, LIBRARY_MOST);
        hold(memory, held).await?;
        let names = self.columns.fields().iter().map(|f| f.name().clone());
        let options = self.table.read.clone().with_projection(names);
        // Its own reader, so that the library's map fails where the reservation ends.
        let reader = self
            .table
            .bounded_reader(self.table.ctx.charging(query.read_budget()), held)
            .await?;
        let rows = reader
            .read_file_slice_stream(slice, &options)
            .await
            .map_err(|e| self.hudi(&e))?;
        Ok(State::Library {
            rows,
            read: 0,
            held,
        })
    }

    /// The next rows of `open`; `None` when only its state moved on.
    async fn advance(
        &self,
        query: &QueryContext,
        open: &mut Open,
        gate: &Arc<ScanGate>,
    ) -> Result<Option<RecordBatch>, KrishivError> {
        match &mut open.state {
            State::Logs {
                logs,
                sequence,
                window,
            } => {
                // `window_bytes` counts the windows not yet fetched, and `next` decodes a whole block: the
                // largest window stays reserved while the logs are read.
                let window = *window;
                hold(&mut open.memory, window).await?;
                if let Some(block) = logs.next().await.map_err(|e| self.hudi(&e))? {
                    let rows = i64::try_from(block.keys.len()).unwrap_or(i64::MAX);
                    let first = *sequence;
                    *sequence = first.saturating_add(rows);
                    let batch = self.log_batch(open.slice, block, first)?;
                    let held = window.saturating_add(batch.get_array_memory_size());
                    hold(&mut open.memory, held).await?;
                    return Ok(Some(batch));
                }
                let by_position = logs.by_position();
                hold(&mut open.memory, 0).await?;
                open.state = match self.table.slices[open.slice].base.clone() {
                    None => State::Done,
                    Some(file) => {
                        let memory = open.memory.split(0);
                        let stream = self.base(query, file, by_position, memory).await?;
                        State::Base {
                            stream: Box::new(stream.with_gate(Arc::clone(gate))),
                            by_position,
                        }
                    }
                };
                Ok(None)
            }
            State::Base {
                stream,
                by_position,
            } => {
                if let Some(batch) = stream.next_batch().await? {
                    return self.base_batch(open.slice, &batch, *by_position).map(Some);
                }
                open.state = State::Done;
                Ok(None)
            }
            State::Library { rows, read, held } => {
                if let Some(batch) = rows.next().await {
                    let batch = batch.map_err(|e| self.hudi(&e))?;
                    let n = batch.num_rows();
                    let first = *read;
                    *read = first.saturating_add(i64::try_from(n).unwrap_or(i64::MAX));
                    let batch = project_batch_to_schema(&batch, &self.columns)
                        .map_err(|e| self.hudi(&e))?;
                    let held = held.saturating_add(batch.get_array_memory_size());
                    hold(&mut open.memory, held).await?;
                    // Rows, not versions: each has a key of its own.
                    let version = Version {
                        key: None,
                        position: Some(numbered(first, n)),
                        ..base_version(n)
                    };
                    return self
                        .finish(open.slice, n, batch.columns().to_vec(), version)
                        .map(Some);
                }
                hold(&mut open.memory, 0).await?;
                open.state = State::Done;
                Ok(None)
            }
            State::Done => Ok(None),
        }
    }

    /// Opens the base file: the columns read, then the record key, the ordering column and the position as
    /// far as they are needed.
    async fn base(
        &self,
        query: &QueryContext,
        file: FileRef,
        by_position: bool,
        memory: Reservation,
    ) -> Result<ScanStream, KrishivError> {
        let table = Arc::new(Schema::new(nullable(&self.table.schema)));
        let mut names: Vec<&str> = Vec::new();
        for f in self.columns.fields() {
            names.push(f.name());
        }
        if !by_position && !names.contains(&RECORD_KEY) {
            names.push(RECORD_KEY);
        }
        if let Some(ordering) = self.ordering()
            && !names.contains(&ordering.name.as_str())
        {
            names.push(&ordering.name);
        }
        let paths = names.into_iter().map(ColumnPath::new).collect();
        let mut request = ScanRequest::new(table, paths);
        request.mapping = FieldMapping::ByNameChangedTypes {
            case_sensitive: differ_in_case(self.table.schema.fields()),
        };
        request.metadata_cols.row_index = by_position;
        let size = file.size;
        ScanStream::open(
            &self.table.ctx.charging(query.read_budget()),
            self.table.format.as_ref(),
            file,
            ByteRange::whole(size),
            &request,
            &self.table.format_options,
            memory,
            self.table.scan_options,
        )
        .await
    }

    fn base_batch(
        &self,
        slice: usize,
        batch: &RecordBatch,
        by_position: bool,
    ) -> Result<RecordBatch, KrishivError> {
        let n = batch.num_rows();
        let named = |name: &str| {
            batch
                .column_by_name(name)
                .ok_or_else(|| internal(format!("a Hudi base file read without {name}")))
        };
        let (key, position) = if by_position {
            (
                None,
                Some(Arc::clone(batch.column(batch.num_columns() - 1))),
            )
        } else {
            let key = cast(named(RECORD_KEY)?, &DataType::Utf8View).map_err(arrow)?;
            if key.null_count() > 0 {
                return Err(internal("a Hudi base file row without a record key"));
            }
            (Some(key), None)
        };
        let ordering = match self.ordering() {
            None => None,
            Some(o) => {
                // In the stored unit, as the log records have it.
                let stored = cast(named(&o.name)?, &o.stored).map_err(arrow)?;
                let compared = cast(&stored, &o.compared).map_err(arrow)?;
                Some(if o.stored == DataType::Int32 {
                    no_value_is_zero(compared, |_| true)?
                } else {
                    compared
                })
            }
        };
        let columns = batch.columns()[..self.columns.fields().len()].to_vec();
        let version = Version {
            key,
            position,
            ordering,
            ..base_version(n)
        };
        self.finish(slice, n, columns, version)
    }

    /// The records of one log block, numbered from `first`.
    fn log_batch(
        &self,
        slice: usize,
        block: LogRowBlock,
        first: i64,
    ) -> Result<RecordBatch, KrishivError> {
        let n = block.keys.len();
        let (columns, kinds): (Vec<ArrayRef>, Vec<i8>) = match &block.rows {
            Some(rows) => {
                let kind = |i| match &block.deletes {
                    Some(d) if d.value(i) => RowKind::DeleteRecord as i8,
                    _ => RowKind::Data as i8,
                };
                (rows.columns().to_vec(), (0..n).map(kind).collect())
            }
            None => {
                let fields = self.columns.fields().iter();
                let nulls = fields.map(|f| new_null_array(f.data_type(), n)).collect();
                (nulls, vec![RowKind::Delete as i8; n])
            }
        };
        let (key, position) = match block.positions {
            Some(at) => {
                let at = at.into_iter().map(|p| {
                    i64::try_from(p).map_err(|_| internal(format!("the Hudi row position {p}")))
                });
                let at: Int64Array = at.collect::<Result<Vec<_>, _>>()?.into();
                (None, Some(Arc::new(at) as ArrayRef))
            }
            None => {
                let key = cast(&block.keys, &DataType::Utf8View).map_err(arrow)?;
                (Some(key), None)
            }
        };
        let is_row = |i: usize| kinds.get(i) != Some(&(RowKind::Delete as i8));
        let int = self.ordering().is_some_and(|o| o.stored == DataType::Int32);
        let ordering = match block.ordering {
            Some(values) if int => Some(no_value_is_zero(values, is_row)?),
            other => other,
        };
        let version = Version {
            key,
            position,
            sequence: numbered(first, n),
            ordering,
            kind: Arc::new(Int8Array::from(kinds.clone())),
        };
        self.finish(slice, n, columns, version)
    }

    /// The scan's output for `rows` rows of `slice`.
    fn finish(
        &self,
        slice: usize,
        rows: usize,
        mut columns: Vec<ArrayRef>,
        version: Version,
    ) -> Result<RecordBatch, KrishivError> {
        let partition = &self.table.slices[slice].slice.partition_path;
        let values = self.table.values(partition)?;
        for ((column, told), field) in columns
            .iter_mut()
            .zip(&self.told)
            .zip(self.columns.fields())
        {
            // The value every version agrees on, which a delete does not carry.
            if let Some(value) = told.and_then(|t| values.get(t)) {
                *column = scalar_column(field, value, rows)?;
            }
        }
        if self.versions {
            let slice = i32::try_from(slice).map_err(|_| internal("too many Hudi file slices"))?;
            let hidden = self.full.fields().iter().skip(columns.len());
            let types: Vec<&DataType> = hidden.map(|f| f.data_type()).collect();
            let or_null = |column: Option<ArrayRef>, t: usize| match (column, types.get(t)) {
                (Some(c), Some(t)) if c.data_type() == *t => Ok(c),
                (Some(c), Some(t)) => cast(&c, t).map_err(arrow),
                (None, Some(t)) => Ok(new_null_array(t, rows)),
                (_, None) => Err(internal("a Hudi merge column without a place")),
            };
            let slice: ArrayRef = Arc::new(Int32Array::from(vec![slice; rows]));
            columns.extend([
                slice,
                or_null(version.key, 1)?,
                or_null(version.position, 2)?,
                version.sequence,
                version.kind,
            ]);
            if types.len() > 5 {
                columns.push(or_null(version.ordering, 5)?);
            }
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.full), columns, &options)
            .map_err(arrow)?;
        project_batch(&batch, &self.projection)
    }
}

/// The columns of `rows` base rows without a key: a base row comes after every log record.
fn base_version(rows: usize) -> Version {
    Version {
        key: None,
        position: None,
        sequence: Arc::new(Int64Array::from(vec![i64::MAX; rows])),
        kind: Arc::new(Int8Array::from(vec![RowKind::Base as i8; rows])),
        ordering: None,
    }
}

fn numbered(first: i64, rows: usize) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values((first..).take(rows)))
}

/// `values` of an INT column with 0 where a row that `needs_one` has none: Hudi reads a missing ordering
/// value as the integer 0. Spark cannot compare that with a value of another type and fails; there the
/// merge fails on the NULL (ADR 0079, decision 7).
fn no_value_is_zero(
    values: ArrayRef,
    needs_one: impl Fn(usize) -> bool,
) -> Result<ArrayRef, KrishivError> {
    if values.null_count() == 0 || values.data_type() != &DataType::Int64 {
        return Ok(values);
    }
    let whole = values
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| internal("ordering values that are not whole numbers"))?;
    let filled: Int64Array = whole
        .iter()
        .enumerate()
        .map(|(i, v)| v.or_else(|| needs_one(i).then_some(0)))
        .collect();
    Ok(Arc::new(filled))
}

#[expect(clippy::needless_pass_by_value, reason = "used with map_err")]
fn arrow(error: arrow_schema::ArrowError) -> KrishivError {
    internal(format!("a Hudi scan batch: {error}"))
}

fn state_error(what: &str) -> KrishivError {
    internal(format!(
        "a Hudi scan given the {what} state of another source"
    ))
}

impl Source for SliceSource {
    fn name(&self) -> &'static str {
        "HudiScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, _: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(Global {
            reader: OnceCell::new(),
            next: AtomicUsize::new(0),
        }))
    }

    fn max_parallelism(&self, _: &GlobalState) -> usize {
        self.kept.len().max(1)
    }

    fn local_state(&self, ctx: &TaskContext, _: &GlobalState) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(Local {
            query: Arc::clone(ctx.query()),
            memory: ctx.consumer().reservation(),
            gate: Arc::clone(ctx.query().scan_gate()),
            rows: self.runtime.source_rows(&self.output, ctx.partition()),
            base: ctx.partition_base(),
            current: None,
            claimed: 0,
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> Pin<Box<dyn Future<Output = krishiv_exec::Result<Option<Batch>>> + Send + 'a>> {
        Box::pin(async move {
            let global = (global.as_ref() as &dyn Any)
                .downcast_ref::<Global>()
                .ok_or_else(|| state_error("global"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| state_error("local"))?;
            Box::pin(self.next(local, global)).await
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local.downcast_ref::<Local>().map_or(0, |l| l.claimed)
    }
}
