// SPDX-License-Identifier: Apache-2.0

//! The `libsvm` data source of Spark (`org.apache.spark.ml.source.libsvm`).
//!
//! A table has two columns: `label` (double) and `features` (an ML vector whose size is
//! stored as `numFeatures` in the column metadata).

mod decode;
mod encode;
mod infer;
mod options;

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;

use self::options::OPTIONS;
use crate::error::{FormatError, FormatResult};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, MetadataNeeds, Splittable, UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionSchema};
use crate::request::ScanRequest;
use crate::text::TextMetadata;

/// The `libsvm` file format.
#[derive(Debug, Default, Clone, Copy)]
pub struct LibSvmFormat;

impl FileFormat for LibSvmFormat {
    fn name(&self) -> &'static str {
        "libsvm"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::ByCodec);
        c.suffixes = crate::text::codec::CompressionSuffixes::of(o);
        c.write = true;
        c.row_index = true;
        c
    }

    fn file_suffix(&self, o: &FormatOptions) -> String {
        crate::text::output_suffix(".libsvm", o)
    }

    fn infer_schema<'a>(
        &'a self,
        io: &'a IoContext,
        files: &'a [FileRef],
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        Box::pin(infer::infer_schema(io, files, o))
    }

    fn read_metadata<'a>(
        &'a self,
        _io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        Box::pin(std::future::ready(
            TextMetadata::of(file, o)
                .map(|m| Arc::new(m) as Arc<dyn FileMetadata>)
                .map_err(Into::into),
        ))
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        _req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        let any: &dyn std::any::Any = m;
        let m = any
            .downcast_ref::<TextMetadata>()
            .ok_or_else(|| FormatError::Corrupt("not text metadata".to_owned()))?;
        Ok(m.plan(split, false))
    }

    fn open<'a>(
        &'a self,
        _io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        Box::pin(std::future::ready(
            decode::LibSvmDecoder::new(&m, &units, req, o)
                .map(|d| Box::new(d) as Box<dyn Decoder>),
        ))
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(std::future::ready(
            encode::LibSvmEncoder::new(&schema)
                .map(|e| Box::new(e) as Box<dyn Encoder>)
                .and_then(|e| crate::text::compress_output(e, o)),
        ))
    }

    fn check_write(&self, schema: &SchemaRef, o: &FormatOptions) -> FormatResult<()> {
        crate::text::write_codec(o)?;
        encode::check_schema(schema)
    }
}

#[cfg(test)]
mod tests;
