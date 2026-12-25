// SPDX-License-Identifier: Apache-2.0
//! Spark's JSON format: [`JsonFormat`], a tokenizer and decoder with Spark's
//! options and parse modes, schema inference with Spark's `samplingRatio`
//! semantics (`infer.rs`), and an encoder with Spark's value renderings.
//!
//! Reads hold structs, arrays and maps (`nested.rs`, with Spark's partial
//! results) as well as scalars; inference finds structs and arrays, with
//! fields sorted by name as Spark sorts them. Top-level arrays of objects
//! read as one row per element. Writes are flat only: a nested column is
//! `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE`. Checked against Spark 4.2.0 in
//! `golden_tests.rs`. Files in the Hadoop codecs (`.gz`, `.deflate`, `.bz2`,
//! `.lz4`, `.snappy`) read and write as in Spark (`text/codec.rs`).

mod convert;
mod count;
mod decode;
mod encode;
mod infer;
mod moved;
mod nested;
mod options;
mod replay;
mod rescue;
mod tree_size;
mod unknown;
mod utf8;

pub(crate) use self::convert::push_json_string;
pub(crate) use self::encode::{check_field, push_any};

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

/// Spark's JSON format for flat records (see the module docs).
#[derive(Debug, Default, Clone, Copy)]
pub struct JsonFormat;

impl FileFormat for JsonFormat {
    fn name(&self) -> &'static str {
        "json"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(if o.bool("multiLine").unwrap_or(false) {
            Splittable::No
        } else {
            Splittable::ByCodec
        });
        c.suffixes = crate::text::codec::CompressionSuffixes::of(o);
        c.write = true;
        // The row index of a split that starts after byte 0 counts the rows
        // before it by reading them.
        c.row_index = true;
        c
    }

    fn corrupt_record_column(&self, o: &FormatOptions) -> Option<String> {
        Some(
            o.str("columnNameOfCorruptRecord")
                .unwrap_or("_corrupt_record")
                .to_owned(),
        )
    }

    fn file_suffix(&self, o: &FormatOptions) -> String {
        crate::text::output_suffix(".json", o)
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
            decode::JsonDecoder::new(&m, &units, req, o).map(|d| Box::new(d) as Box<dyn Decoder>),
        ))
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(std::future::ready(
            encode::JsonEncoder::new(&schema, o)
                .map(|e| Box::new(e) as Box<dyn Encoder>)
                .and_then(|e| crate::text::compress_output(e, o)),
        ))
    }

    fn check_write(&self, schema: &SchemaRef, o: &FormatOptions) -> FormatResult<()> {
        encode::JsonEncoder::new(schema, o).map(drop)
    }
}

#[cfg(test)]
mod charset_tests;
#[cfg(test)]
mod corrupt_tests;
#[cfg(test)]
mod count_tests;
#[cfg(test)]
mod failed_strings_tests;
#[cfg(test)]
mod golden_tests;
#[cfg(test)]
mod infer_tests;
#[cfg(test)]
mod memory_tests;
#[cfg(test)]
mod profile_tests;
#[cfg(test)]
mod rescue_tests;
#[cfg(test)]
mod spark_text_tests;
#[cfg(test)]
mod split_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod time_tests;
#[cfg(test)]
mod unknown_tests;
#[cfg(test)]
mod write_tests;
