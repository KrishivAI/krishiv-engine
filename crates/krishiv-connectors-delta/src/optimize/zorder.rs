// SPDX-License-Identifier: Apache-2.0
//! The z-order of one bin over Arrow batches: a first pass samples the z-order columns
//! ([`ZSampler`]), then the write splits each batch by the file its rows go to
//! ([`ZOrder::split`]).
//!
//! The two passes meet in a cell: the sink is built before the sample is taken, and a write that
//! starts without a finished sample is a bug, not a bin of one file.
//!
//! Limits: `-0.0` and NaN are normalised in a column of floats, not in floats inside a struct or
//! an array. They only decide which file a row lands in, never its values.

use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array as _, ArrayRef, RecordBatch, UInt32Array};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::{DataType, Schema, SchemaRef};
use krishiv_common::error::{InternalError, KrishivError};

use super::curve::Curve;
use super::ranges::{Router, RowKeys, Sample};
use crate::write::files::conform;

/// How a bin's rows are spread over its files.
#[derive(Clone, Debug)]
pub(crate) struct ZOrderConf {
    /// The curve the rows are ordered by.
    pub curve: Curve,
    /// Ranges per column (`spark.databricks.io.skipping.mdc.rangeId.max`).
    pub ranges: usize,
    /// Files the bin is cut into, at least 1.
    pub files: usize,
    /// Whether rows of one curve key may spread over several files
    /// (`spark.databricks.io.skipping.mdc.addNoise`).
    pub noise: bool,
}

/// One z-order column: its path from a top-level column, and the byte format of its values.
#[derive(Debug)]
struct Column {
    path: Vec<String>,
    converter: RowConverter,
}

/// The z-order of one bin, shared by its sampling pass and its sink.
#[derive(Debug)]
pub(crate) struct ZOrder {
    columns: Vec<Column>,
    conf: ZOrderConf,
    router: OnceLock<Router>,
}

impl ZOrder {
    /// The z-order over `paths`, whose names are spelled as in `schema`.
    pub(crate) fn new(
        schema: &Schema,
        paths: &[Vec<String>],
        conf: ZOrderConf,
    ) -> Result<Self, KrishivError> {
        let columns = paths
            .iter()
            .map(|path| {
                let field = SortField::new(type_at(schema, path)?.clone());
                let converter = RowConverter::new(vec![field]).map_err(|e| {
                    internal(&format!("the z-order key of {}: {e}", path.join(".")))
                })?;
                Ok(Column {
                    path: path.clone(),
                    converter,
                })
            })
            .collect::<Result<_, KrishivError>>()?;
        Ok(Self {
            columns,
            conf,
            router: OnceLock::new(),
        })
    }

    /// The sampler of the first pass, or `None` when the bin becomes one file and needs none.
    /// Its batches hold the top-level columns of `schema`.
    pub(crate) fn sampler(self: &Arc<Self>, schema: SchemaRef, seed: u64) -> Option<ZSampler> {
        (self.conf.files > 1).then(|| ZSampler {
            order: Arc::clone(self),
            schema,
            sample: Sample::new(self.conf.ranges, self.conf.files, seed),
            held: 0,
        })
    }

    /// The rows of `batch` by file, in input order within each.
    pub(crate) fn split(
        &self,
        batch: RecordBatch,
    ) -> Result<Vec<(u32, RecordBatch)>, KrishivError> {
        if self.conf.files <= 1 || batch.num_rows() == 0 {
            return Ok(vec![(0, batch)]);
        }
        let router = self
            .router
            .get()
            .ok_or_else(|| internal("a z-order write started before its sample was taken"))?;
        let keys = self.keys(&batch)?;
        let mut noise = router.noise(batch.num_rows());
        let (mut ids, mut key) = (Vec::new(), Vec::new());
        let mut files: Vec<Vec<u32>> = Vec::new();
        for row in 0..batch.num_rows() {
            let values = keys.iter().map(|k| k.value(row));
            let file = router.file(values, &mut noise, &mut ids, &mut key);
            if files.len() <= file {
                files.resize_with(file + 1, Vec::new);
            }
            let at = u32::try_from(row).map_err(|_| internal("a batch row past u32"))?;
            if let Some(rows) = files.get_mut(file) {
                rows.push(at);
            }
        }
        let mut out = Vec::new();
        for (file, rows) in files.into_iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            let file = u32::try_from(file).map_err(|_| internal("a z-order file past u32"))?;
            if rows.len() == batch.num_rows() {
                return Ok(vec![(file, batch)]);
            }
            let rows = arrow_select::take::take_record_batch(&batch, &UInt32Array::from(rows))
                .map_err(|e| internal(&format!("splitting rows by z-order: {e}")))?;
            out.push((file, rows));
        }
        Ok(out)
    }

    fn keys(&self, batch: &RecordBatch) -> Result<Vec<Keys>, KrishivError> {
        self.columns
            .iter()
            .map(|column| {
                let values = normalize(array_at(batch, &column.path)?);
                let rows = column
                    .converter
                    .convert_columns(std::slice::from_ref(&values))
                    .map_err(|e| {
                        internal(&format!(
                            "the z-order keys of {}: {e}",
                            column.path.join(".")
                        ))
                    })?;
                Ok(Keys { values, rows })
            })
            .collect()
    }
}

/// The keys of one column of one batch.
struct Keys {
    values: ArrayRef,
    rows: Rows,
}

impl Keys {
    fn value(&self, row: usize) -> Option<&[u8]> {
        self.values.is_valid(row).then(|| self.rows.row(row).data())
    }
}

/// Samples a bin's rows and, when all are seen, tells its sink how to split them.
#[derive(Debug)]
pub(crate) struct ZSampler {
    order: Arc<ZOrder>,
    schema: SchemaRef,
    sample: Sample,
    held: usize,
}

impl ZSampler {
    /// Offers the rows of `batch` to the sample.
    pub(crate) fn add(&mut self, batch: &RecordBatch) -> Result<(), KrishivError> {
        let keys = self.order.keys(&conform(batch, &self.schema)?)?;
        for row in 0..batch.num_rows() {
            let Some(slot) = self.sample.slot() else {
                continue;
            };
            let kept: RowKeys = keys.iter().map(|k| k.value(row).map(Box::from)).collect();
            self.held += size_of_val(&*kept) + size_of::<(u64, RowKeys)>();
            self.held += kept.iter().flatten().map(|k| k.len()).sum::<usize>();
            self.held -= self.sample.put(slot, kept).map_or(0, |old| {
                size_of_val(&*old)
                    + size_of::<(u64, RowKeys)>()
                    + old.iter().flatten().map(|k| k.len()).sum::<usize>()
            });
        }
        Ok(())
    }

    /// The bytes the sample holds, for the caller's reservation.
    pub(crate) fn held_bytes(&self) -> usize {
        self.held
    }

    /// Ends the pass: the sink may write from now on. Returns the bytes the ranges keep
    /// for as long as the bin lives.
    pub(crate) fn finish(self) -> Result<usize, KrishivError> {
        let conf = self.order.conf.clone();
        let router = self
            .sample
            .router(conf.curve, conf.ranges, conf.files, conf.noise);
        let kept = router.held_bytes();
        self.order
            .router
            .set(router)
            .map_err(|_| internal("a z-order bin was sampled twice"))?;
        Ok(kept)
    }
}

fn type_at<'a>(schema: &'a Schema, path: &[String]) -> Result<&'a DataType, KrishivError> {
    let missing = || internal(&format!("no z-order column {}", path.join(".")));
    let (first, rest) = path.split_first().ok_or_else(missing)?;
    let mut at = schema
        .field_with_name(first)
        .map_err(|_| missing())?
        .data_type();
    for name in rest {
        let DataType::Struct(fields) = at else {
            return Err(missing());
        };
        at = fields.find(name).ok_or_else(missing)?.1.data_type();
    }
    Ok(at)
}

/// The column at `path`; a field of a null struct is null.
fn array_at(batch: &RecordBatch, path: &[String]) -> Result<ArrayRef, KrishivError> {
    let missing = || internal(&format!("no z-order column {}", path.join(".")));
    let (first, rest) = path.split_first().ok_or_else(missing)?;
    let mut at = Arc::clone(batch.column_by_name(first).ok_or_else(missing)?);
    for name in rest {
        let (fields, columns) = at.as_struct_opt().ok_or_else(missing)?.flatten();
        let (index, _) = fields.find(name).ok_or_else(missing)?;
        at = Arc::clone(columns.get(index).ok_or_else(missing)?);
    }
    Ok(at)
}

/// Spark orders `-0.0` with `0.0` and every NaN alike; `arrow-row` does not.
fn normalize(values: ArrayRef) -> ArrayRef {
    if let Some(a) = values.as_primitive_opt::<Float64Type>() {
        Arc::new(a.unary::<_, Float64Type>(|v| if v.is_nan() { f64::NAN } else { v + 0.0 }))
    } else if let Some(a) = values.as_primitive_opt::<Float32Type>() {
        Arc::new(a.unary::<_, Float32Type>(|v| if v.is_nan() { f32::NAN } else { v + 0.0 }))
    } else {
        values
    }
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use arrow_array::{Float64Array, Int32Array, StructArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::Field;

    use super::*;

    fn conf(files: usize) -> ZOrderConf {
        ZOrderConf {
            curve: Curve::ZOrder,
            ranges: 1000,
            files,
            noise: false,
        }
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, c)| (n, c, true)))
            .unwrap()
    }

    fn path(p: &str) -> Vec<String> {
        p.split('.').map(str::to_owned).collect()
    }

    /// Samples `batch` in two parts and splits it.
    fn split(batch: &RecordBatch, paths: &[&str], files: usize) -> Vec<(u32, RecordBatch)> {
        let paths: Vec<_> = paths.iter().map(|p| path(p)).collect();
        let order = Arc::new(ZOrder::new(&batch.schema(), &paths, conf(files)).unwrap());
        if let Some(mut sampler) = order.sampler(batch.schema(), 7) {
            let half = batch.num_rows() / 2;
            sampler.add(&batch.slice(0, half)).unwrap();
            sampler
                .add(&batch.slice(half, batch.num_rows() - half))
                .unwrap();
            assert!(sampler.held_bytes() > 0);
            sampler.finish().unwrap();
        }
        order.split(batch.clone()).unwrap()
    }

    #[test]
    fn rows_split_by_value_in_input_order() {
        let b = batch(vec![(
            "x",
            Arc::new(Int32Array::from_iter_values((0..100).rev())),
        )]);
        let parts = split(&b, &["x"], 2);
        assert_eq!(parts.iter().map(|p| p.0).collect::<Vec<_>>(), [0, 1]);
        let x = |i: usize| {
            parts[i]
                .1
                .column(0)
                .as_primitive::<arrow_array::types::Int32Type>()
                .values()
                .to_vec()
        };
        assert_eq!(x(0), (0..50).rev().collect::<Vec<_>>());
        assert_eq!(x(1), (50..100).rev().collect::<Vec<_>>());
    }

    #[test]
    fn one_file_needs_no_sample() {
        let b = batch(vec![("x", Arc::new(Int32Array::from_iter_values(0..10)))]);
        let order = Arc::new(ZOrder::new(&b.schema(), &[path("x")], conf(1)).unwrap());
        assert!(order.sampler(b.schema(), 7).is_none());
        assert_eq!(order.split(b.clone()).unwrap(), [(0, b)]);
    }

    #[test]
    fn a_write_without_its_sample_fails() {
        let b = batch(vec![("x", Arc::new(Int32Array::from_iter_values(0..10)))]);
        let order = Arc::new(ZOrder::new(&b.schema(), &[path("x")], conf(2)).unwrap());
        assert!(order.split(b).is_err());
    }

    #[test]
    fn a_field_of_a_null_struct_is_null() {
        let a: ArrayRef = Arc::new(Int32Array::from(vec![5, 6, 7]));
        let s = StructArray::new(
            vec![Field::new("a", DataType::Int32, true)].into(),
            vec![a],
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let b = batch(vec![("s", Arc::new(s))]);
        let order = ZOrder::new(&b.schema(), &[path("s.a")], conf(2)).unwrap();
        let keys = order.keys(&b).unwrap();
        let null: Vec<bool> = (0..3).map(|r| keys[0].value(r).is_none()).collect();
        assert_eq!(null, [false, true, false]);
        assert!(ZOrder::new(&b.schema(), &[path("s.b")], conf(2)).is_err());
    }

    #[test]
    fn zeros_and_nans_are_one_value_each() {
        let b = batch(vec![(
            "d",
            Arc::new(Float64Array::from(vec![
                -0.0,
                0.0,
                f64::NAN,
                -f64::NAN,
                f64::INFINITY,
            ])),
        )]);
        let order = ZOrder::new(&b.schema(), &[path("d")], conf(2)).unwrap();
        let keys = order.keys(&b).unwrap();
        let v = |r| keys[0].value(r).unwrap();
        assert_eq!(v(0), v(1));
        assert_eq!(v(2), v(3));
        assert!(v(2) > v(4) && v(4) > v(0));
    }
}
