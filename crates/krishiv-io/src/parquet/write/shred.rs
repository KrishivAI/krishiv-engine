// SPDX-License-Identifier: Apache-2.0
//! Shredded `VARIANT` columns in a written file, as Spark 4.1 and later
//! write them (`ParquetOutputWriterWithVariantShredding`).
//!
//! A file's first rows are held back until there are 4,096 of them or they
//! hold 64 MiB (the row that takes the sum past it is the last one sampled,
//! as in Spark; the rest of its batch is written at once), the file closes,
//! or memory pressure flushes the encoder. An Iceberg table's sample is its
//! buffer size in rows, with the same 64 MiB limit. The
//! shredding schema of every variant column is inferred from them, and the
//! whole file is written with it. Only variants at the top level or inside
//! structs are shredded, as in Spark. A flush before the sample is full
//! infers from the rows held: the file's layout can then differ from
//! Spark's, its values cannot. The file writer counts such a flush in
//! `IoCounters::variant_inference_early`.
//!
//! `spark.sql.variant.forceShreddingSchemaForTest` replaces the inference with
//! one schema for every such variant, whatever `inferShreddingSchema` says.
//! Spark zips the table's columns with the fields of that schema, so it loses
//! or fails on columns past the third; this writer does not.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use krishiv_kernels::variant::{Inference, Rules, ShreddedType, VariantColumn, shred};
use krishiv_types::arrow::is_variant_struct;

use crate::error::{FormatError, FormatResult};
use crate::options::FormatOptions;

/// Spark's `spark.sql.variant.writeShredding.enabled`.
pub(crate) const ENABLED: &str = "spark.sql.variant.writeShredding.enabled";
/// Spark's `spark.sql.variant.inferShreddingSchema`.
pub(crate) const INFER: &str = "spark.sql.variant.inferShreddingSchema";
/// Spark's `spark.sql.variant.shredding.maxSchemaWidth`.
pub(crate) const MAX_WIDTH: &str = "spark.sql.variant.shredding.maxSchemaWidth";
/// Spark's `spark.sql.variant.shredding.maxSchemaDepth`.
pub(crate) const MAX_DEPTH: &str = "spark.sql.variant.shredding.maxSchemaDepth";
/// Spark's `spark.sql.variant.forceShreddingSchemaForTest`.
pub(crate) const FORCED: &str = "spark.sql.variant.forceShreddingSchemaForTest";
/// Which of Spark's two inference algorithms runs (on: 4.3's).
pub(crate) const FIELD_STATISTICS: &str = "krishiv.io.parquet.variant.shredding.fieldStatistics";

/// Set by the Iceberg writer: infer as Iceberg does, from this many first rows,
/// top-level columns only (`variant-inference-buffer-size`).
pub(crate) const ICEBERG_ROWS: &str = "krishiv.io.parquet.variant.shredding.icebergBufferRows";

/// Spark's `maxBufferRows`.
const SAMPLE_ROWS: usize = 4096;
/// Spark's `maxBufferSize`.
const SAMPLE_BYTES: usize = 64 << 20;

/// Where a variant is: the column, then the field of each struct below it.
type Path = Vec<usize>;

/// The shredding of one file.
pub(super) struct Shredding {
    inference: Inference,
    /// The schema of every variant when the session names one.
    forced: Option<ShreddedType>,
    paths: Vec<Path>,
    state: State,
    /// Spark's `maxBufferSize`; a field so a test can shrink it.
    sample_bytes: usize,
    /// The rows the schema is inferred from.
    sample_rows: usize,
}

enum State {
    /// The first rows, held back.
    Sampling {
        batches: Vec<RecordBatch>,
        rows: usize,
        bytes: usize,
    },
    /// The schema of each path, and of the batches as written.
    Chosen {
        types: Vec<ShreddedType>,
        schema: SchemaRef,
    },
}

/// What the encoder does with a batch.
#[derive(Debug)]
pub(super) enum Step {
    /// Nothing yet: the batch is part of the sample.
    Held,
    /// The sample is complete: start the file with this schema and write
    /// these batches.
    Start(SchemaRef, Vec<RecordBatch>),
    /// Write this batch.
    Write(RecordBatch),
}

/// The size of row `i` as Spark's `UnsafeRow` holds it: a null bitset, a
/// word per column and each variable-length value padded to 8 bytes. It
/// counts the row's own data, not the capacity of the buffers it lives in.
fn row_bytes(batch: &RecordBatch, i: usize) -> usize {
    let fixed = batch.num_columns().div_ceil(64) * 8 + batch.num_columns() * 8;
    batch
        .columns()
        .iter()
        .fold(fixed, |n, c| n.saturating_add(value_bytes(c.as_ref(), i)))
}

/// The variable-length part of value `i` of `a`, rounded up to 8 bytes.
fn value_bytes(a: &dyn Array, i: usize) -> usize {
    if a.is_null(i) {
        // Spark's `rowWriter.write(i, (Decimal) null, p, s)` still grows the
        // row by 16 bytes for a decimal above 18 digits (an array's null
        // element adds nothing: the list arm skips it).
        let decimal =
            usize::from(matches!(a.data_type(), DataType::Decimal128(p, _) if *p > 18)) * 16;
        return decimal.saturating_add(null_bytes(a.data_type()));
    }
    match a.data_type() {
        DataType::Utf8 => pad(a.as_string::<i32>().value(i).len()),
        DataType::LargeUtf8 => pad(a.as_string::<i64>().value(i).len()),
        DataType::Utf8View => pad(a.as_string_view().value(i).len()),
        DataType::Binary => pad(a.as_binary::<i32>().value(i).len()),
        DataType::LargeBinary => pad(a.as_binary::<i64>().value(i).len()),
        DataType::BinaryView => pad(a.as_binary_view().value(i).len()),
        // Iceberg's `fixed(n)`, a binary value to Spark.
        DataType::FixedSizeBinary(n) => pad(usize::try_from(*n).unwrap_or(0)),
        // Spark's `UnsafeWriter.write(int, VariantVal)`: a 4-byte length, then
        // the value and the metadata, rounded up to 8 bytes.
        t if is_variant_struct(t) => {
            let s = a.as_struct();
            let raw: usize = s.columns().iter().map(|c| raw_len(c.as_ref(), i)).sum();
            pad(4 + raw)
        }
        DataType::Struct(_) => {
            let s = a.as_struct();
            let fixed = s.num_columns().div_ceil(64) * 8 + s.num_columns() * 8;
            s.columns()
                .iter()
                .fold(fixed, |n, c| n.saturating_add(value_bytes(c.as_ref(), i)))
        }
        DataType::List(_) => array_bytes(a.as_list::<i32>().value(i).as_ref()),
        DataType::LargeList(_) => array_bytes(a.as_list::<i64>().value(i).as_ref()),
        DataType::FixedSizeList(..) => array_bytes(a.as_fixed_size_list().value(i).as_ref()),
        // `UnsafeMapData`: the key array's size in 8 bytes, the keys, the values.
        DataType::Map(..) => {
            let entries = a.as_map().value(i);
            entries
                .columns()
                .iter()
                .fold(8, |n, c| n.saturating_add(array_bytes(c.as_ref())))
        }
        // A decimal above 18 digits keeps its 16 bytes after the slot.
        DataType::Decimal128(p, _) if *p > 18 => 16,
        _ => 0,
    }
}

/// What a null of type `t` holds in a fixed-size array: as much as a value. Spark has no such
/// arrays and counts nothing, but here the sample keeps those bytes in memory.
fn null_bytes(t: &DataType) -> usize {
    match t {
        DataType::FixedSizeBinary(n) => pad(usize::try_from(*n).unwrap_or(0)),
        DataType::FixedSizeList(f, n) => {
            let t = f.data_type();
            let element = t.primitive_width().unwrap_or(0).max(null_bytes(t));
            pad(usize::try_from(*n).unwrap_or(0).saturating_mul(element))
        }
        // A null struct has a slot in each of its children.
        DataType::Struct(fields) => fields
            .iter()
            .fold(0, |n, f| n.saturating_add(null_bytes(f.data_type()))),
        _ => 0,
    }
}

/// The size of `v` as Spark's `UnsafeArrayData`: an 8-byte count, a null bitset
/// of whole words, a slot per element (its width, 8 for a variable-length one)
/// rounded to a word, then the variable-length data; and what its nulls hold
/// ([`null_bytes`]).
fn array_bytes(v: &dyn Array) -> usize {
    let n = v.len();
    // Spark's slot is the type's `defaultSize`: 1 for a boolean, 8 for a
    // decimal that fits a long (more, held after it, in `value_bytes`).
    let slot = match v.data_type() {
        DataType::Boolean => 1,
        DataType::Decimal128(..) | DataType::Decimal256(..) => 8,
        t => t.primitive_width().unwrap_or(8),
    };
    let nulls = v.null_count().saturating_mul(null_bytes(v.data_type()));
    let fixed = (8 + n.div_ceil(64) * 8 + pad(slot * n)).saturating_add(nulls);
    (0..n)
        .filter(|&j| v.is_valid(j))
        .fold(fixed, |m, j| m.saturating_add(value_bytes(v, j)))
}

/// The unpadded length of a binary value (0 for anything else).
fn raw_len(a: &dyn Array, i: usize) -> usize {
    if a.is_null(i) {
        return 0;
    }
    match a.data_type() {
        DataType::Binary => a.as_binary::<i32>().value(i).len(),
        DataType::LargeBinary => a.as_binary::<i64>().value(i).len(),
        DataType::BinaryView => a.as_binary_view().value(i).len(),
        _ => 0,
    }
}

/// `n` rounded up to 8 bytes.
fn pad(n: usize) -> usize {
    n.div_ceil(8) * 8
}

#[cfg(test)]
impl Step {
    fn is_held(&self) -> bool {
        matches!(self, Self::Held)
    }
}

fn failed(e: impl std::fmt::Display) -> FormatError {
    FormatError::WriteFailed(e.to_string())
}

impl Shredding {
    /// The shredding of a file of `schema` written with `o`; `None` when
    /// nothing in it is to be shredded.
    ///
    /// # Errors
    /// A forced schema that is not a shredding schema, also when the file
    /// has no variant: Spark reads it when it prepares the write.
    pub(super) fn new(schema: &Schema, o: &FormatOptions) -> FormatResult<Option<Self>> {
        if !o.bool(ENABLED).unwrap_or(true) {
            return Ok(None);
        }
        let forced = match o.str(FORCED) {
            Some(ddl) if !ddl.is_empty() => {
                Some(ShreddedType::from_ddl(ddl).map_err(FormatError::Other)?)
            }
            _ => None,
        };
        if forced.is_none() && !o.bool(INFER).unwrap_or(true) {
            return Ok(None);
        }
        let iceberg = o
            .int(ICEBERG_ROWS)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0);
        let mut paths = Vec::new();
        find(schema.fields(), &mut Vec::new(), &mut paths);
        if iceberg.is_some() {
            paths.retain(|p| p.len() == 1);
        }
        Ok((!paths.is_empty()).then(|| Self {
            forced,
            inference: Inference {
                rules: if iceberg.is_some() {
                    Rules::Iceberg
                } else if o.bool(FIELD_STATISTICS).unwrap_or(false) {
                    Rules::Tree
                } else {
                    Rules::Fold
                },
                max_width: o.int(MAX_WIDTH).unwrap_or(300),
                max_depth: o.int(MAX_DEPTH).unwrap_or(50),
            },
            paths,
            state: State::Sampling {
                batches: Vec::new(),
                rows: 0,
                bytes: 0,
            },
            // Iceberg counts rows only; the byte limit holds for it too, so that a large
            // buffer of large values is not held whole.
            sample_bytes: SAMPLE_BYTES,
            sample_rows: iceberg.unwrap_or(SAMPLE_ROWS),
        }))
    }

    /// Takes the next batch of the file.
    pub(super) fn push(&mut self, batch: &RecordBatch) -> FormatResult<Step> {
        match &mut self.state {
            State::Chosen { types, schema } => {
                Ok(Step::Write(apply(batch, &self.paths, types, schema)?))
            }
            State::Sampling {
                batches,
                rows,
                bytes,
            } => {
                if self.forced.is_some() {
                    batches.push(batch.clone());
                    *rows += batch.num_rows();
                    let schema = batch.schema();
                    return self.choose(&schema, &[]);
                }
                // Spark adds each row to the sample and stops after the one
                // that makes 4,096 rows or takes the sum past 64 MiB.
                let mut take = 0;
                let mut closed = false;
                while take < batch.num_rows() {
                    *bytes = bytes.saturating_add(row_bytes(batch, take));
                    take += 1;
                    if *rows + take >= self.sample_rows || *bytes > self.sample_bytes {
                        closed = true;
                        break;
                    }
                }
                batches.push(batch.slice(0, take));
                *rows += take;
                if closed {
                    let rest = batch.slice(take, batch.num_rows() - take);
                    let schema = batch.schema();
                    self.choose(&schema, &[rest])
                } else {
                    Ok(Step::Held)
                }
            }
        }
    }

    /// Ends the sample, if it is still open: the schema and the held rows as
    /// they are written. `schema` is the unshredded schema of the file.
    pub(super) fn start(&mut self, schema: &SchemaRef) -> FormatResult<Option<Step>> {
        match self.state {
            State::Sampling { .. } => self.choose(schema, &[]).map(Some),
            State::Chosen { .. } => Ok(None),
        }
    }

    /// Whether a shredding schema is still to be inferred from rows held back.
    pub(super) fn sampling(&self) -> bool {
        self.forced.is_none() && matches!(self.state, State::Sampling { rows, .. } if rows > 0)
    }

    /// The bytes of the rows held back.
    pub(super) fn held_bytes(&self) -> usize {
        match &self.state {
            State::Sampling { bytes, .. } => *bytes,
            State::Chosen { .. } => 0,
        }
    }

    /// Ends the sample: infers the schema from the rows held and shreds them,
    /// then `after`, the rows of the last batch past the sample.
    fn choose(&mut self, schema: &SchemaRef, after: &[RecordBatch]) -> FormatResult<Step> {
        let State::Sampling { batches, .. } = &mut self.state else {
            return Ok(Step::Held);
        };
        let batches = std::mem::take(batches);
        let types = match &self.forced {
            Some(t) => vec![t.clone(); self.paths.len()],
            None => self.infer(&batches)?,
        };
        let empty = RecordBatch::new_empty(Arc::clone(schema));
        let columns = replaced(&empty, &self.paths, &types)?;
        let fields: Vec<Field> = schema
            .fields()
            .iter()
            .zip(&columns)
            .map(|(f, c)| f.as_ref().clone().with_data_type(c.data_type().clone()))
            .collect();
        let shredded = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let written = batches
            .iter()
            .chain(after.iter().filter(|b| b.num_rows() > 0))
            .map(|b| apply(b, &self.paths, &types, &shredded))
            .collect::<FormatResult<_>>()?;
        self.state = State::Chosen {
            types,
            schema: Arc::clone(&shredded),
        };
        Ok(Step::Start(shredded, written))
    }

    /// The inferred schema of each path, from the sampled rows of `batches`.
    fn infer(&self, batches: &[RecordBatch]) -> FormatResult<Vec<ShreddedType>> {
        let mut columns = Vec::with_capacity(self.paths.len());
        for path in &self.paths {
            let mut sample = Vec::new();
            let mut left = self.sample_rows;
            for batch in batches {
                let take = left.min(batch.num_rows());
                left -= take;
                let array = at(batch, path)?.slice(0, take);
                sample.push(VariantColumn::new(array.as_ref()).map_err(FormatError::Other)?);
            }
            columns.push(sample);
        }
        let mut values = Vec::with_capacity(columns.len());
        for sample in &columns {
            let mut rows = Vec::new();
            for column in sample {
                for i in 0..column.len() {
                    rows.extend(column.get(i).map_err(FormatError::Other)?);
                }
            }
            values.push(rows);
        }
        self.inference.infer(values).map_err(FormatError::Other)
    }
}

fn find(fields: &Fields, prefix: &mut Path, out: &mut Vec<Path>) {
    for (i, f) in fields.iter().enumerate() {
        prefix.push(i);
        if is_variant_struct(f.data_type()) {
            out.push(prefix.clone());
        } else if let DataType::Struct(children) = f.data_type() {
            find(children, prefix, out);
        }
        prefix.pop();
    }
}

/// The array at `path`, NULL also where a struct around it is.
fn at(batch: &RecordBatch, path: &[usize]) -> FormatResult<ArrayRef> {
    let Some((first, rest)) = path.split_first() else {
        return Err(failed("an empty variant path"));
    };
    let mut array = Arc::clone(batch.column(*first));
    for i in rest {
        let parent = array.as_struct();
        let child = parent.column(*i);
        array = match child.data_type() {
            DataType::Struct(fields) => {
                let s = child.as_struct();
                let nulls = NullBuffer::union(parent.nulls(), s.nulls());
                Arc::new(
                    StructArray::try_new(fields.clone(), s.columns().to_vec(), nulls)
                        .map_err(failed)?,
                )
            }
            _ => Arc::clone(child),
        };
    }
    Ok(array)
}

/// `array` with the value at `path` below it replaced by `with`.
fn put(array: &ArrayRef, path: &[usize], with: ArrayRef) -> FormatResult<ArrayRef> {
    let Some((first, rest)) = path.split_first() else {
        return Ok(with);
    };
    let s = array.as_struct();
    let mut columns = s.columns().to_vec();
    let mut fields: Vec<_> = s.fields().iter().cloned().collect();
    let (Some(column), Some(field)) = (columns.get_mut(*first), fields.get_mut(*first)) else {
        return Err(failed("a variant path outside its struct"));
    };
    *column = put(column, rest, with)?;
    *field = Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(column.data_type().clone()),
    );
    Ok(Arc::new(
        StructArray::try_new(Fields::from(fields), columns, s.nulls().cloned()).map_err(failed)?,
    ))
}

/// The columns of `batch` with the variant at each path shredded.
fn replaced(
    batch: &RecordBatch,
    paths: &[Path],
    types: &[ShreddedType],
) -> FormatResult<Vec<ArrayRef>> {
    let mut columns = batch.columns().to_vec();
    for (path, t) in paths.iter().zip(types) {
        let variant = VariantColumn::new(at(batch, path)?.as_ref()).map_err(FormatError::Other)?;
        let shredded = shred(&variant, t).map_err(FormatError::Other)?;
        let Some((first, rest)) = path.split_first() else {
            continue;
        };
        if let Some(column) = columns.get_mut(*first) {
            *column = put(column, rest, shredded)?;
        }
    }
    Ok(columns)
}

fn apply(
    batch: &RecordBatch,
    paths: &[Path],
    types: &[ShreddedType],
    schema: &SchemaRef,
) -> FormatResult<RecordBatch> {
    RecordBatch::try_new(Arc::clone(schema), replaced(batch, paths, types)?).map_err(failed)
}

#[cfg(test)]
mod tests;
