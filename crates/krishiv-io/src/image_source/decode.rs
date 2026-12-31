// SPDX-License-Identifier: Apache-2.0
//! The `image` decoder: at most one row, in a batch of its own. The file is read whole and decoded only when `image`
//! is projected or invalid files are to be dropped.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::BinaryViewBuilder;
use arrow_array::{
    ArrayRef, BinaryViewArray, Int32Array, RecordBatch, RecordBatchOptions, StringViewArray,
    StructArray,
};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, SchemaRef};
use bytes::Bytes;

use super::pixels::{self, Pixels, Probed};
use super::{IMAGE, ImageMetadata, MAX_DECODED_BYTES};
use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::request::ScanRequest;

/// What [`pixels::probe`] found: the format and size, or nothing for an invalid file.
type Probe = Option<Probed>;

/// Whether the output holds a part of `image` that the file's bytes decide: `origin` alone is the path.
fn reads_pixels(schema: &SchemaRef) -> bool {
    schema.fields().iter().any(|f| {
        f.name() == IMAGE
            && match f.data_type() {
                DataType::Struct(parts) => parts.iter().any(|p| p.name() != "origin"),
                _ => true,
            }
    })
}

pub(super) struct ImageDecoder {
    origin: String,
    size: u64,
    schema: SchemaRef,
    drop_invalid: bool,
    max_pixels: u64,
    needs_file: bool,
    file: Option<Bytes>,
    /// What the file's decode holds beyond the file, once known (the framework reserves it).
    probed: Option<Probe>,
    granted: bool,
    done: bool,
    metrics: ScanUnitMetrics,
}

impl ImageDecoder {
    pub(super) fn new(
        m: &ImageMetadata,
        units: &UnitPlan,
        req: &ScanRequest,
        drop_invalid: bool,
        max_pixels: u64,
    ) -> FormatResult<Self> {
        let schema = req.output_schema()?;
        Ok(Self {
            origin: m.origin.clone(),
            size: m.size,
            needs_file: drop_invalid || reads_pixels(&schema),
            schema,
            drop_invalid,
            max_pixels,
            file: None,
            probed: None,
            granted: false,
            done: units.units.is_empty(),
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..ScanUnitMetrics::default()
            },
        })
    }

    /// What decoding the probed file holds beyond the file itself.
    fn peak(&self) -> usize {
        let wanted = self.probed.flatten().map_or(0, |(_, _, _, peak)| peak);
        usize::try_from(wanted).unwrap_or(usize::MAX)
    }

    /// One value over the pixel buffer itself, not a copy of it.
    fn data(data: Vec<u8>) -> FormatResult<BinaryViewArray> {
        let len = data.len();
        let mut b = BinaryViewBuilder::new();
        let block = b.append_block(Buffer::from_vec(data));
        // A view's length and offset are 32 bits; `step` makes a longer buffer an invalid image first.
        match (u32::try_from(len), len) {
            (Ok(n), 1..) => b
                .try_append_view(block, 0, n)
                .map_err(|e| FormatError::Other(internal(e.to_string())))?,
            _ => b.append_value([]),
        }
        Ok(b.finish())
    }

    fn column(&self, t: &DataType, pixels: Option<Pixels>) -> FormatResult<ArrayRef> {
        let DataType::Struct(fields) = t else {
            return Err(FormatError::Other(internal("the image column is a struct")));
        };
        let mut p = pixels.unwrap_or(Pixels {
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
                "data" => Arc::new(Self::data(std::mem::take(&mut p.data))?),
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
        if let Some(file) = self.file.as_ref().filter(|_| self.probed.is_none()) {
            self.probed = Some(pixels::probe(file, self.max_pixels, MAX_DECODED_BYTES));
        }
        // The decode's peak is reserved before it starts: a refusal is the query's memory error, not
        // an invalid row (that would make the result depend on what else runs).
        if self.peak() > 0 && !self.granted {
            return Ok(Step::NeedData(Vec::new()));
        }
        self.done = true;
        let probed = self.probed.take().flatten();
        // A view's length is 32 bits: a buffer past that (a WBMP has no decoder limit but `maxPixels`) is an
        // invalid image, not a row with valid sizes and empty data.
        let pixels = self
            .file
            .take()
            .zip(probed)
            .and_then(|(f, p)| pixels::decode(&f, p, MAX_DECODED_BYTES))
            .filter(|p| u32::try_from(p.data.len()).is_ok());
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
        let data_is_empty = data.is_empty();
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
        // An empty push answers the empty `NeedData`: the reservation was made.
        self.granted |= data_is_empty;
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        self.file.as_ref().map_or(0, Bytes::len) + self.peak()
    }

    fn holds_batches(&self) -> bool {
        true
    }

    fn give_back(&mut self) -> bool {
        // The probe's result stays: the next request knows the peak before the file is fetched.
        !self.granted && self.probed.is_some() && self.file.take().is_some()
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
