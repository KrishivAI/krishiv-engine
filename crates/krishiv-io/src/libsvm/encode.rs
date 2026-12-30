// SPDX-License-Identifier: Apache-2.0
//! Writes LIBSVM lines (`label index:value ...`) from a `(label, features)` batch.

use arrow_array::{Array, Float64Array, Int8Array, ListArray, RecordBatch, StructArray};
use arrow_array::{Int32Array, cast::AsArray};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use krishiv_kernels::text::java_double_string;
use krishiv_types::DataType;

use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Encoder, WrittenFile};
use crate::stats::{FileStatistics, Precision};

const VECTOR_UDT: &str = "org.apache.spark.ml.linalg.VectorUDT";

/// Whether `data_type` is Spark ML's `VectorUDT`.
pub(super) fn is_vector(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Udt(u) if u.jvm_class() == Some(VECTOR_UDT))
}

/// Spark's `verifySchema`: exactly `(double, vector)`.
pub(super) fn check_schema(schema: &SchemaRef) -> FormatResult<()> {
    let types = schema
        .fields()
        .iter()
        .map(|f| DataType::from_arrow_field(f))
        .collect::<Result<Vec<_>, _>>()?;
    match types.as_slice() {
        [DataType::Double, features] if is_vector(features) => Ok(()),
        _ => Err(illegal_schema(schema, &types)),
    }
}

/// Spark raises this as a plain `java.io.IOException`.
pub(super) fn illegal_schema(schema: &SchemaRef, types: &[DataType]) -> FormatError {
    let fields: Vec<String> = schema
        .fields()
        .iter()
        .zip(types)
        .map(|(f, t)| {
            // Java's `toString` of the UDT object: the class name and its hash,
            // which is the hash of the class name, so it never changes.
            let t = if is_vector(t) {
                format!("{VECTOR_UDT}@3bfc3ba7")
            } else {
                t.scala_string()
            };
            format!("StructField({},{t},{})", f.name(), f.is_nullable())
        })
        .collect();
    internal(format!(
        "Illegal schema for libsvm data, schema=StructType({})",
        fields.join(",")
    ))
    .into()
}

pub(super) struct LibSvmEncoder {
    out: Vec<u8>,
    taken: u64,
}

impl LibSvmEncoder {
    pub(super) fn new(schema: &SchemaRef) -> FormatResult<Self> {
        check_schema(schema)?;
        Ok(Self {
            out: Vec::new(),
            taken: 0,
        })
    }

    fn row(&mut self, label: f64, features: &StructArray, row: usize) -> FormatResult<()> {
        let bad = || FormatError::from(internal("libsvm features column is not a vector"));
        let kind = features
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(bad)?;
        let indices = features
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(bad)?;
        let values = features
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(bad)?;
        if features.is_null(row) || values.is_null(row) {
            return Err(internal("libsvm cannot write a null feature vector").into());
        }
        let values = values.value(row);
        let values: &Float64Array = values.as_primitive_opt().ok_or_else(bad)?;
        self.out
            .extend_from_slice(java_double_string(label).as_bytes());
        // Type 0 is sparse (indices and values), type 1 is dense (values only).
        if kind.value(row) == 0 {
            let indices = indices.value(row);
            let indices: &Int32Array = indices.as_primitive_opt().ok_or_else(bad)?;
            for (i, v) in indices.values().iter().zip(values.values()) {
                self.entry(i64::from(*i) + 1, *v);
            }
        } else {
            for (i, v) in (1_i64..).zip(values.values()) {
                self.entry(i, *v);
            }
        }
        self.out.push(b'\n');
        Ok(())
    }

    fn entry(&mut self, index: i64, value: f64) {
        self.out
            .extend_from_slice(format!(" {index}:{}", java_double_string(value)).as_bytes());
    }
}

impl Encoder for LibSvmEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        let labels = batch
            .columns()
            .first()
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| FormatError::from(internal("libsvm label column is not a double")))?;
        let features = batch
            .columns()
            .get(1)
            .and_then(|c| c.as_any().downcast_ref::<StructArray>())
            .filter(|f| f.num_columns() == 4)
            .ok_or_else(|| FormatError::from(internal("libsvm features column is not a vector")))?;
        for row in 0..batch.num_rows() {
            // Spark reads a null double as 0.0 and writes it so.
            let label = if labels.is_null(row) {
                0.0
            } else {
                labels.value(row)
            };
            self.row(label, features, row)?;
        }
        Ok(())
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        let out = std::mem::take(&mut self.out);
        self.taken += out.len() as u64;
        (!out.is_empty()).then(|| Bytes::from(out))
    }

    fn finish(self: Box<Self>) -> FormatResult<WrittenFile> {
        let size = self.taken + self.out.len() as u64;
        Ok(WrittenFile::new(
            Bytes::from(self.out),
            FileStatistics {
                bytes: Precision::Exact(size),
                ..FileStatistics::default()
            },
        ))
    }

    fn buffered_bytes(&self) -> usize {
        self.out.capacity()
    }

    fn written_bytes(&self) -> u64 {
        self.taken + self.out.len() as u64
    }
}
