// SPDX-License-Identifier: Apache-2.0
//! Spark's `xml` data source: [`XmlFormat`]. Files are read whole (not
//! splittable), cut into the records named by `rowTag` and read by
//! [`crate::xml::XmlReader`], so a file reads as `from_xml` reads each record.
//! A DTD is never fetched.

mod charset;
mod decode;
mod encode;
mod env;
mod infer;
mod options;
mod records;
#[cfg(test)]
mod rescue_tests;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use futures::future::BoxFuture;

use self::options::OPTIONS;
use crate::error::{FormatError, FormatResult};
use crate::format::{
    Capabilities, Decoder, FileFormat, FileMetadata, MetadataNeeds, Splittable, UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionSchema};
use crate::request::ScanRequest;
use crate::text::TextMetadata;
use arrow_schema::SchemaRef;

/// Spark's `xml` format (see the module docs).
#[derive(Debug, Default, Clone, Copy)]
pub struct XmlFormat;

impl FileFormat for XmlFormat {
    fn name(&self) -> &'static str {
        "xml"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::No);
        c.write = true;
        c.row_index = true;
        c
    }

    fn corrupt_record_column(&self, o: &FormatOptions) -> Option<String> {
        Some(
            o.str("columnNameOfCorruptRecord")
                .unwrap_or(krishiv_kernels::json::DEFAULT_CORRUPT_COLUMN)
                .to_owned(),
        )
    }

    fn file_suffix(&self, o: &FormatOptions) -> String {
        crate::text::output_suffix(".xml", o)
    }

    fn infer_schema<'a>(
        &'a self,
        io: &'a IoContext,
        files: &'a [FileRef],
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        infer::infer(io, files, o)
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
            .ok_or_else(|| FormatError::Corrupt("not XML metadata".to_owned()))?;
        Ok(m.plan(split, true))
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
            decode::XmlDecoder::new(&m, &units, req, o).map(|d| Box::new(d) as Box<dyn Decoder>),
        ))
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn crate::format::Encoder>>> {
        Box::pin(std::future::ready(
            crate::text::refuse_time_without_gate(&schema, o)
                .map_err(FormatError::Other)
                .and_then(|()| encode::XmlEncoder::new(o))
                .and_then(|e| crate::text::compress_output(Box::new(e), o)),
        ))
    }

    fn check_write(&self, schema: &SchemaRef, o: &FormatOptions) -> FormatResult<()> {
        crate::text::refuse_time_without_gate(schema, o).map_err(FormatError::Other)?;
        crate::text::write_codec(o).map_err(FormatError::Other)?;
        encode::XmlEncoder::new(o).map(drop)
    }
}
