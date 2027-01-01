// SPDX-License-Identifier: Apache-2.0
//! The decoder: Vortex's scan of one unit after another, as a stream that
//! [`Driven`] polls on the decoding thread and [`AsyncDecoder`] feeds.
//!
//! A unit is a natural row split, scanned with one split in flight. Vortex
//! hands back its rows still encoded; they are sliced to [`BATCH_ROWS`] and
//! each slice is decoded to Arrow on its own, so one step does about one
//! batch of work.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampNanosecondType;
use arrow_array::{
    Array as _, ArrayRef as ArrowArrayRef, BooleanArray, GenericListArray, Int64Array, MapArray,
    OffsetSizeTrait, RecordBatch, RecordBatchOptions, StructArray, TimestampMicrosecondArray,
};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit};
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use krishiv_arrow_bridge::{schema_60_to_59, struct_59_to_60};
use krishiv_io::{
    AsyncDecoder, ColumnPath, Decoder, FormatError, FormatResult, PushReadAt, ROW_INDEX_COLUMN,
    RowSelection, ScanRequest, ScanUnit, ScanUnitMetrics, Step, UnitPlan, project_batch,
};
use vortex_array::dtype::{FieldName, Nullability};
use vortex_array::expr::{get_item, pack, root};
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexResult;
use vortex_file::{Footer, OpenOptionsSessionExt, VortexFile};
use vortex_session::VortexSession;

use crate::error::vortex_error;
use crate::metadata::{VortexMetadata, check_readable};
use crate::read_at::ScanReadAt;
use crate::runtime::{Driven, Tasks};
use crate::session::scan_session;

/// Rows of one output batch at most.
pub(crate) const BATCH_ROWS: u64 = 4096;

/// Bytes per value of a variable-width column besides its data: a view or an
/// offset pair.
const SLOT_BYTES: u64 = 16;

/// Decoded bytes assumed per encoded byte of variable-width data. Provisional:
/// not measured yet; the bench arm of bundle V2 measures it.
const VARIABLE_EXPANSION: u64 = 4;

/// Decodes the planned units of one Vortex file.
pub(crate) struct VortexDecoder {
    inner: AsyncDecoder,
    units: usize,
    /// Encoded bytes of the unit in hand: what was pushed for it, then its
    /// array's own size once the stream has it; 0 between units.
    held: Arc<AtomicU64>,
    /// Estimated decoded bytes of one full batch.
    batch_bytes: u64,
}

impl fmt::Debug for VortexDecoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexDecoder")
            .field("inner", &self.inner)
            .field("units", &self.units)
            .finish_non_exhaustive()
    }
}

impl VortexDecoder {
    pub(crate) fn new(m: &VortexMetadata, plan: UnitPlan, req: &ScanRequest) -> FormatResult<Self> {
        let mut columns: Vec<usize> = Vec::new();
        for path in &req.projection {
            let i = m.schema.index_of(path.root()).map_err(|_| {
                FormatError::Corrupt(format!("projected column {path} is not in the Vortex file"))
            })?;
            check_readable(m.schema.field(i)).map_err(FormatError::Failed)?;
            if !columns.contains(&i) {
                columns.push(i);
            }
        }
        let schema: SchemaRef = Arc::new(
            m.schema
                .project(&columns)
                .map_err(|e| FormatError::Corrupt(e.to_string()))?,
        );
        let exported = m
            .exported
            .project(&columns)
            .map_err(|e| FormatError::Corrupt(e.to_string()))?;
        let encoded: Vec<u64> = columns.iter().map(|&i| m.encoded[i]).collect();
        let batch_bytes = batch_estimate(&schema, &encoded, m.rows);
        let widest = plan.units.iter().map(|u| u.rows).max().unwrap_or(0);
        let batch_bytes = scaled(batch_bytes, widest.min(BATCH_ROWS), BATCH_ROWS);

        let tasks = Tasks::new();
        let push = PushReadAt::new(m.file_size);
        let reader = ScanReadAt::new(Arc::clone(&push));
        let waits = reader.waits();
        let held = Arc::new(AtomicU64::new(0));
        let units = plan.units.len();
        let scan = Scan {
            session: scan_session(tasks.handle()),
            source: Source::Closed {
                footer: m.footer.clone(),
                reader,
            },
            file_size: m.file_size,
            target: Field::new_struct("", exported.fields, false),
            schema,
            projection: req.projection.clone(),
            selection: req.selection.clone(),
            row_index: req.metadata_cols.row_index,
            units: plan.units.into(),
            current: None,
            held: Arc::clone(&held),
        };
        let batches = stream::try_unfold(scan, |mut scan| async move {
            let batch = scan.next().await?;
            Ok::<_, FormatError>(batch.map(|b| (b, scan)))
        });
        let driven = Driven::new(batches.boxed(), tasks, waits);
        Ok(Self {
            inner: AsyncDecoder::new(driven.boxed(), push),
            units,
            held,
            batch_bytes,
        })
    }
}

impl Decoder for VortexDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        let step = self.inner.step();
        if matches!(step, Ok(Step::Done) | Err(_)) {
            self.held.store(0, Ordering::Relaxed);
        }
        step
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        let bytes = data.iter().map(|(_, b)| b.len() as u64).sum();
        self.inner.push(data)?;
        self.held.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        self.inner.upcoming(max_bytes)
    }

    fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    fn working_bytes(&self) -> usize {
        match to_usize(self.held.load(Ordering::Relaxed)) {
            0 => 0,
            // Pushed bytes Vortex has not taken yet are `buffered_bytes`.
            held => held
                .saturating_sub(self.buffered_bytes())
                .saturating_add(to_usize(self.batch_bytes)),
        }
    }

    fn next_decode_bytes(&self) -> usize {
        to_usize(self.batch_bytes)
    }

    fn metrics(&self) -> ScanUnitMetrics {
        let mut metrics = self.inner.metrics();
        metrics.units = self.units as u64;
        metrics
    }
}

/// The file, opened at the first unit that needs its columns. Opening with
/// the footer and the size reads nothing.
enum Source {
    Closed { footer: Footer, reader: ScanReadAt },
    Open(VortexFile),
}

/// The unit in hand.
struct Unit {
    rows: Range<u64>,
    /// The next file row to emit.
    next: u64,
    /// The unit's rows as Vortex returned them; `None` when no column is
    /// projected.
    data: Option<ArrayRef>,
}

/// The state of the stream of batches.
struct Scan {
    session: VortexSession,
    source: Source,
    file_size: u64,
    /// The projected top-level columns in the engine's types.
    schema: SchemaRef,
    /// The struct the export is asked for: `schema`'s columns in the types
    /// Vortex can export.
    target: Field,
    projection: Vec<ColumnPath>,
    selection: Option<RowSelection>,
    row_index: bool,
    units: VecDeque<ScanUnit>,
    current: Option<Unit>,
    held: Arc<AtomicU64>,
}

impl Scan {
    async fn next(&mut self) -> FormatResult<Option<RecordBatch>> {
        loop {
            while let Some(window) = self.window() {
                if let Some(batch) = self.emit(window)? {
                    return Ok(Some(batch));
                }
            }
            self.current = None;
            self.held.store(0, Ordering::Relaxed);
            let Some(unit) = self.units.pop_front() else {
                return Ok(None);
            };
            let rows = unit.first_row..unit.first_row + unit.rows;
            if self.selected(&rows).is_some_and(|s| s.is_empty()) {
                continue;
            }
            let data = if self.schema.fields().is_empty() {
                None
            } else {
                Some(self.fetch(rows.clone()).await?)
            };
            self.current = Some(Unit {
                next: rows.start,
                rows,
                data,
            });
        }
    }

    /// The next [`BATCH_ROWS`] file rows of the unit in hand.
    fn window(&mut self) -> Option<Range<u64>> {
        let unit = self.current.as_mut()?;
        let start = unit.next;
        unit.next = (start + BATCH_ROWS).min(unit.rows.end);
        (start < unit.next).then_some(start..unit.next)
    }

    /// The selected rows of `rows`, relative to its start; `None` without a
    /// selection.
    fn selected(&self, rows: &Range<u64>) -> Option<Vec<Range<u64>>> {
        self.selection.as_ref().map(|s| s.within(rows.clone()))
    }

    /// Reads one unit's projected columns, still encoded.
    async fn fetch(&mut self, rows: Range<u64>) -> FormatResult<ArrayRef> {
        let len = rows.end - rows.start;
        if let Source::Closed { footer, reader } = &self.source {
            let file = self
                .session
                .open_options()
                .with_footer(footer.clone())
                .with_file_size(self.file_size)
                .without_segment_cache()
                .open_read(reader.clone())
                .await
                .map_err(|e| corrupt(&e))?;
            self.source = Source::Open(file);
        }
        let Source::Open(file) = &self.source else {
            return Err(FormatError::Corrupt(
                "the Vortex file is not open".to_owned(),
            ));
        };
        let mut arrays = unit_stream(file, &self.schema, &rows).map_err(|e| corrupt(&e))?;
        let array = arrays
            .next()
            .await
            .ok_or_else(|| FormatError::Corrupt(format!("Vortex returned no rows of {rows:?}")))?
            .map_err(|e| corrupt(&e))?;
        if array.len() as u64 != len {
            return Err(FormatError::Corrupt(format!(
                "Vortex returned {} rows for the {len} of {rows:?}",
                array.len()
            )));
        }
        // Never 0, which would say that the unit ended.
        self.held.store(array.nbytes().max(1), Ordering::Relaxed);
        Ok(array)
    }

    /// Decodes the selected rows of `window`; `None` when none is selected.
    fn emit(&self, window: Range<u64>) -> FormatResult<Option<RecordBatch>> {
        let len = window.end - window.start;
        let selected = self
            .selected(&window)
            .filter(|s| !matches!(s.as_slice(), [all] if *all == (0..len)));
        let rows = selected
            .as_ref()
            .map_or(len, |s| s.iter().map(|r| r.end - r.start).sum());
        if rows == 0 {
            return Ok(None);
        }
        let mut batch = match self
            .current
            .as_ref()
            .and_then(|u| Some((u, u.data.as_ref()?)))
        {
            Some((unit, data)) => {
                let at = |row: u64| to_usize(row - unit.rows.start);
                let slice = data
                    .slice(at(window.start)..at(window.end))
                    .map_err(|e| corrupt(&e))?;
                let batch = self.export(slice)?;
                let batch = match &selected {
                    Some(ranges) => {
                        filter_record_batch(&batch, &mask(len, ranges)).map_err(|e| corrupt(&e))?
                    }
                    None => batch,
                };
                project_batch(&batch, &self.projection)?
            }
            None => with_rows(Arc::new(Schema::empty()), Vec::new(), to_usize(rows))?,
        };
        if self.row_index {
            let every = 0..len;
            let ranges = selected.as_deref().unwrap_or(std::slice::from_ref(&every));
            batch = with_row_index(&batch, window.start, ranges)?;
        }
        Ok(Some(batch))
    }

    fn export(&self, slice: ArrayRef) -> FormatResult<RecordBatch> {
        let rows = slice.len();
        let mut ctx = self.session.create_execution_ctx();
        let target =
            schema_60_to_59(&Schema::new(vec![self.target.clone()])).map_err(|e| corrupt(&e))?;
        let exported = self
            .session
            .arrow()
            .execute_arrow(slice, Some(target.field(0)), &mut ctx)
            .map_err(|e| corrupt(&e))?;
        let arrow = struct_59_to_60(&exported).map_err(|e| corrupt(&e))?;
        let columns = arrow
            .columns()
            .iter()
            .zip(self.schema.fields())
            .map(|(column, field)| widened(column, field.data_type()))
            .collect::<Result<_, _>>()
            .map_err(|e| corrupt(&e))?;
        with_rows(Arc::clone(&self.schema), columns, rows)
    }
}

/// `column` as `to`, its type's carrier in the engine. A value the carrier
/// cannot hold (a timestamp past the microsecond range) is an error, not NULL.
fn widened(column: &ArrowArrayRef, to: &DataType) -> Result<ArrowArrayRef, ArrowError> {
    Ok(match (column.data_type(), to) {
        (from, to) if from == to => Arc::clone(column),
        // Rounded down, as vortex-spark does; Arrow's cast rounds towards 1970.
        (DataType::Timestamp(TimeUnit::Nanosecond, _), DataType::Timestamp(_, tz)) => {
            let micros: TimestampMicrosecondArray = column
                .as_primitive::<TimestampNanosecondType>()
                .unary(|ns| ns.div_euclid(1_000));
            Arc::new(micros.with_timezone_opt(tz.clone()))
        }
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let from = column.as_struct();
            Arc::new(widened_struct(from, fields)?)
        }
        (DataType::List(_), DataType::List(item)) => {
            let from = column.as_list::<i32>();
            Arc::new(widened_list(from, item)?)
        }
        (DataType::LargeList(_), DataType::LargeList(item)) => {
            let from = column.as_list::<i64>();
            Arc::new(widened_list(from, item)?)
        }
        (DataType::Map(..), DataType::Map(entry, sorted)) => {
            let from = column.as_map();
            let DataType::Struct(fields) = entry.data_type() else {
                return Err(ArrowError::SchemaError("a map without entries".to_owned()));
            };
            Arc::new(MapArray::try_new(
                Arc::clone(entry),
                from.offsets().clone(),
                widened_struct(from.entries(), fields)?,
                from.nulls().cloned(),
                *sorted,
            )?)
        }
        _ => {
            let options = CastOptions {
                safe: false,
                ..CastOptions::default()
            };
            cast_with_options(column, to, &options)?
        }
    })
}

fn widened_struct(from: &StructArray, to: &Fields) -> Result<StructArray, ArrowError> {
    let columns = from
        .columns()
        .iter()
        .zip(to)
        .map(|(column, field)| widened(column, field.data_type()))
        .collect::<Result<_, _>>()?;
    StructArray::try_new(to.clone(), columns, from.nulls().cloned())
}

fn widened_list<O: OffsetSizeTrait>(
    from: &GenericListArray<O>,
    item: &FieldRef,
) -> Result<GenericListArray<O>, ArrowError> {
    let values = widened(from.values(), item.data_type())?;
    GenericListArray::try_new(
        Arc::clone(item),
        from.offsets().clone(),
        values,
        from.nulls().cloned(),
    )
}

/// Vortex's scan of `rows` of `file`, `schema`'s columns only, as one array.
fn unit_stream(
    file: &VortexFile,
    schema: &Schema,
    rows: &Range<u64>,
) -> VortexResult<BoxStream<'static, VortexResult<ArrayRef>>> {
    let fields = schema.fields().iter().map(|f| {
        let name = FieldName::from(f.name().as_str());
        (name.clone(), get_item(name, root()))
    });
    let projection = pack(fields, Nullability::NonNullable)
        .bind(file.dtype())?
        .optimize_recursive()?;
    Ok(file
        .scan()?
        .with_projection(projection)
        .with_row_range(rows.clone())
        .with_natural_splits(Arc::from([rows.start, rows.end]))
        .with_concurrency(1)
        .into_stream()?
        .boxed())
}

fn with_rows(
    schema: SchemaRef,
    columns: Vec<ArrowArrayRef>,
    rows: usize,
) -> FormatResult<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(|e| corrupt(&e))
}

/// Appends the file row numbers of `ranges`, which are relative to `first`.
fn with_row_index(
    batch: &RecordBatch,
    first: u64,
    ranges: &[Range<u64>],
) -> FormatResult<RecordBatch> {
    let index: Int64Array = ranges
        .iter()
        .flat_map(|r| first + r.start..first + r.end)
        .map(|row| i64::try_from(row).ok())
        .collect::<Option<Vec<i64>>>()
        .ok_or_else(|| FormatError::Corrupt("a Vortex row number is past i64".to_owned()))?
        .into();
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(
        ROW_INDEX_COLUMN,
        DataType::Int64,
        false,
    )));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(index));
    with_rows(Arc::new(Schema::new(fields)), columns, batch.num_rows())
}

fn mask(len: u64, ranges: &[Range<u64>]) -> BooleanArray {
    let mut keep = vec![false; to_usize(len)];
    for r in ranges {
        keep[to_usize(r.start)..to_usize(r.end)].fill(true);
    }
    keep.into()
}

/// Estimated decoded bytes of [`BATCH_ROWS`] rows of `schema`, whose columns
/// hold `encoded` bytes each over the file's `rows`.
fn batch_estimate(schema: &Schema, encoded: &[u64], rows: u64) -> u64 {
    let columns = schema.fields().iter().zip(encoded);
    columns.fold(0, |sum, (field, &encoded)| {
        let (width, variable) = fixed_width(field.data_type());
        let data = if variable {
            scaled(encoded, BATCH_ROWS, rows).saturating_mul(VARIABLE_EXPANSION)
        } else {
            0
        };
        sum.saturating_add(width * BATCH_ROWS).saturating_add(data)
    })
}

/// Bytes per row that do not depend on the values, and whether more do.
fn fixed_width(dt: &DataType) -> (u64, bool) {
    match dt {
        DataType::Null => (0, false),
        DataType::Boolean => (1, false),
        DataType::Struct(fields) => fields
            .iter()
            .map(|f| fixed_width(f.data_type()))
            .fold((1, false), |(w, v), (fw, fv)| (w + fw, v || fv)),
        // One more byte covers the validity bit.
        other => match other.primitive_width() {
            Some(width) => (width as u64 + 1, false),
            None => (SLOT_BYTES + 1, true),
        },
    }
}

/// `bytes * part / whole`, rounded up; `bytes` when there is no whole.
fn scaled(bytes: u64, part: u64, whole: u64) -> u64 {
    if whole == 0 {
        return bytes;
    }
    let scaled = (u128::from(bytes) * u128::from(part)).div_ceil(u128::from(whole));
    u64::try_from(scaled).unwrap_or(u64::MAX)
}

fn to_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn corrupt(e: &dyn fmt::Display) -> FormatError {
    vortex_error("Vortex scan", FormatError::Corrupt, e)
}
