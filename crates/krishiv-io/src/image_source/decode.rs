// SPDX-License-Identifier: Apache-2.0
//! The `image` decoder: at most one row, in a batch of its own. The file is read whole and decoded only when `image`
//! is projected or invalid files are to be dropped.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryViewArray, Int32Array, RecordBatch, RecordBatchOptions, StringViewArray,
    StructArray,
};
use arrow_schema::{DataType, SchemaRef};
use bytes::Bytes;

use super::pixels::{self, Pixels};
use super::{IMAGE, ImageMetadata, MAX_DECODED_BYTES, MAX_PIXELS};
use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::request::ScanRequest;

pub(super) struct ImageDecoder {
    origin: String,
    size: u64,
    schema: SchemaRef,
    drop_invalid: bool,
    needs_file: bool,
    file: Option<Bytes>,
    done: bool,
    metrics: ScanUnitMetrics,
}

impl ImageDecoder {
    pub(super) fn new(
        m: &ImageMetadata,
        units: &UnitPlan,
        req: &ScanRequest,
        drop_invalid: bool,
    ) -> FormatResult<Self> {
        let schema = req.output_schema()?;
        Ok(Self {
            origin: m.origin.clone(),
            size: m.size,
            needs_file: drop_invalid || schema.fields().iter().any(|f| f.name() == IMAGE),
            schema,
            drop_invalid,
            file: None,
            done: units.units.is_empty(),
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..ScanUnitMetrics::default()
            },
        })
    }

    fn column(&self, t: &DataType, pixels: Option<Pixels>) -> FormatResult<ArrayRef> {
        let DataType::Struct(fields) = t else {
            return Err(FormatError::Other(internal("the image column is a struct")));
        };
        let p = pixels.unwrap_or(Pixels {
            height: -1,
            width: -1,
            channels: -1,
            mode: -1,
            data: Vec::new(),
        });
        let int = |v: i32| -> ArrayRef { Arc::new(Int32Array::from(vec![v])) };
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(fields.len());
        for f in fields {
            arrays.push(match f.name().as_str() {
                "origin" => Arc::new(StringViewArray::from(vec![self.origin.as_str()])),
                "height" => int(p.height),
                "width" => int(p.width),
                "nChannels" => int(p.channels),
                "mode" => int(p.mode),
                "data" => Arc::new(BinaryViewArray::from(vec![p.data.as_slice()])),
                other => return Err(FormatError::Other(internal(format!("image field {other}")))),
            });
        }
        let s = StructArray::try_new(fields.clone(), arrays, None)
            .map_err(|e| FormatError::Other(internal(e.to_string())))?;
        Ok(Arc::new(s))
    }
}

impl Decoder for ImageDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if self.done {
            return Ok(Step::Done);
        }
        if self.needs_file && self.file.is_none() {
            return Ok(Step::NeedData(std::iter::once(0..self.size).collect()));
        }
        self.done = true;
        let pixels = self
            .file
            .take()
            .and_then(|f| pixels::decode(&f, MAX_PIXELS, MAX_DECODED_BYTES));
        if self.drop_invalid && pixels.is_none() {
            return Ok(Step::Done);
        }
        let mut arrays = Vec::with_capacity(self.schema.fields().len());
        if let Some(f) = self.schema.fields().iter().find(|f| f.name() == IMAGE) {
            arrays.push(self.column(f.data_type(), pixels)?);
        }
        self.metrics.rows += 1;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .map(Step::Batch)
        .map_err(|e| FormatError::Other(internal(e.to_string())))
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
            self.file = Some(bytes);
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        self.file.as_ref().map_or(0, Bytes::len)
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
