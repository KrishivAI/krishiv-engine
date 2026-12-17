// SPDX-License-Identifier: Apache-2.0
//! The `binaryFile` decoder: at most one row, in a batch of its own (so a
//! batch never holds the content of two files), and one read of the whole
//! file only when `content` is projected.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::BinaryViewBuilder;
use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, SchemaRef};
use bytes::Bytes;
use krishiv_common::error::{LegacyErrorTemp2076, LegacyErrorTemp2077};

use super::{BinaryMetadata, CONTENT, LENGTH, MODIFICATION_TIME, PATH};
use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::request::ScanRequest;

pub(super) struct BinaryDecoder {
    path: String,
    size: u64,
    modified_micros: Option<i64>,
    schema: SchemaRef,
    max_length: i64,
    wants_content: bool,
    content: Option<Bytes>,
    done: bool,
    metrics: ScanUnitMetrics,
}

impl BinaryDecoder {
    pub(super) fn new(
        m: &BinaryMetadata,
        units: &UnitPlan,
        req: &ScanRequest,
        max_length: i64,
    ) -> FormatResult<Self> {
        let schema = req.output_schema()?;
        Ok(Self {
            path: m.path.clone(),
            size: m.size,
            modified_micros: m.modified_micros,
            wants_content: schema.fields().iter().any(|f| f.name() == CONTENT),
            schema,
            max_length,
            content: None,
            done: units.units.is_empty(),
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..ScanUnitMetrics::default()
            },
        })
    }

    fn batch(&mut self) -> FormatResult<RecordBatch> {
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
        for f in self.schema.fields() {
            arrays.push(match (f.name().as_str(), f.data_type()) {
                (PATH, DataType::Utf8View) => {
                    Arc::new(StringViewArray::from(vec![self.path.as_str()]))
                }
                (MODIFICATION_TIME, DataType::Timestamp(_, zone)) => Arc::new(
                    TimestampMicrosecondArray::from(vec![self.modified_micros])
                        .with_timezone_opt(zone.clone()),
                ),
                (LENGTH, DataType::Int64) => Arc::new(Int64Array::from(vec![
                    i64::try_from(self.size).unwrap_or(i64::MAX),
                ])),
                (CONTENT, DataType::BinaryView) => {
                    let bytes = self.content.take().unwrap_or_default();
                    let len = u32::try_from(bytes.len()).map_err(|_| {
                        FormatError::Other(internal("a binaryFile value over 4 GiB"))
                    })?;
                    let mut b = BinaryViewBuilder::with_capacity(1);
                    if len == 0 {
                        b.append_value([]);
                    } else {
                        // The bytes read are the value's buffer: no copy.
                        let block = b.append_block(Buffer::from(bytes));
                        b.try_append_view(block, 0, len)
                            .map_err(|e| FormatError::Other(internal(e.to_string())))?;
                    }
                    Arc::new(b.finish())
                }
                (name, _) => {
                    return Err(FormatError::Failed(
                        LegacyErrorTemp2077 {
                            field_name: name.to_owned(),
                        }
                        .into(),
                    ));
                }
            });
        }
        self.metrics.rows += 1;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .map_err(|e| FormatError::Other(internal(e.to_string())))
    }
}

impl Decoder for BinaryDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if self.done {
            return Ok(Step::Done);
        }
        if self.wants_content && self.content.is_none() {
            let too_long = i64::try_from(self.size).map_or(true, |n| n > self.max_length);
            if too_long {
                return Err(FormatError::Failed(
                    LegacyErrorTemp2076 {
                        path: self.path.clone(),
                        len: self.size.to_string(),
                        max_length: self.max_length.to_string(),
                    }
                    .into(),
                ));
            }
            return Ok(Step::NeedData(std::iter::once(0..self.size).collect()));
        }
        self.done = true;
        Ok(Step::Batch(self.batch()?))
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        for (range, bytes) in data {
            if range != (0..self.size) || bytes.len() as u64 != self.size {
                return Err(FormatError::Corrupt(format!(
                    "{} bytes for the range {range:?} of a {}-byte file",
                    bytes.len(),
                    self.size
                )));
            }
            self.metrics.bytes_pushed += bytes.len() as u64;
            self.content = Some(bytes);
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        self.content.as_ref().map_or(0, Bytes::len)
    }

    fn holds_batches(&self) -> bool {
        true
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
