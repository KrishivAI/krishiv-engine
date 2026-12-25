// SPDX-License-Identifier: Apache-2.0
//! The text files of a Hive table: [`HiveTextFormat`], read only. `LazySimpleSerDe` (`STORED AS TEXTFILE`)
//! and `OpenCSVSerde`, as Spark reads them through Hive's own classes; what they make of a line is in
//! `tests/fixtures/spark-{3.5.9,4.2.0}/hive-text.json`.
//!
//! It is no data source of its own: a catalog that finds such a table gives the serde's properties as
//! options and the table's columns as the schema. A `CHAR(n)` or `VARCHAR(n)` column is a string field that
//! names its type under `__CHAR_VARCHAR_TYPE_STRING`, on the nested field itself inside an array, map or
//! struct.
//!
//! One difference: Hive reads a timestamp in the zone of the JVM; here that zone is UTC.

mod decode;
mod lazy;
mod opencsv;
mod options;
mod partitions;
mod value;

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;

use self::options::OPTIONS;
pub use self::partitions::{HiveTextPartition, HiveTextPartitions};
use crate::error::{FormatResult, Result, internal, unsupported};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, MetadataNeeds, Splittable, UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionSchema};
use crate::request::ScanRequest;
use crate::text::TextMetadata;
use crate::text::codec::{Codec, CompressionSuffixes};

/// The file suffixes that name a codec: Hive asks Hadoop, whose suffixes no Spark version changes. A `.gzip` file is
/// plain text here, also where Spark's own text sources decompress it.
const SUFFIXES: CompressionSuffixes = CompressionSuffixes::Exact;

/// The metadata of a table's text file.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a `.zst` file.
fn metadata(file: &FileRef) -> Result<TextMetadata> {
    let path = file.path.as_ref();
    if path.ends_with(".zst") {
        return Err(unsupported("a Hive text table with zstd-compressed files"));
    }
    Ok(TextMetadata {
        size: file.size,
        codec: Codec::of_path(path, SUFFIXES),
    })
}

/// The text files of a Hive table (see the module docs).
#[derive(Debug, Default, Clone, Copy)]
pub struct HiveTextFormat;

impl FileFormat for HiveTextFormat {
    fn name(&self) -> &'static str {
        "hive_text"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::ByCodec);
        c.suffixes = SUFFIXES;
        // As for `text`: a later split counts the rows before it by reading them.
        c.row_index = true;
        c
    }

    fn file_suffix(&self, _o: &FormatOptions) -> String {
        // Hive names no suffix, and nothing is written.
        String::new()
    }

    fn infer_schema<'a>(
        &'a self,
        _io: &'a IoContext,
        _files: &'a [FileRef],
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        Box::pin(std::future::ready(Err(internal(
            "a Hive text table takes its columns from the metastore",
        )
        .into())))
    }

    fn read_metadata<'a>(
        &'a self,
        _io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        Box::pin(std::future::ready(
            metadata(file)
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
            .ok_or_else(|| internal("not text metadata"))?;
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
            decode::HiveTextDecoder::new(&m, &units, req, o)
                .map(|d| Box::new(d) as Box<dyn Decoder>),
        ))
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        _schema: SchemaRef,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(std::future::ready(Err(unsupported(
            "writing to a Hive text table",
        )
        .into())))
    }
}

#[cfg(test)]
mod tests;
