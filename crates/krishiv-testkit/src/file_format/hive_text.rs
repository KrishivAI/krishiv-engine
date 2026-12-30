// SPDX-License-Identifier: Apache-2.0
//! The fixture of a Hive table's text files for the conformance suite.
//!
//! The format under test is `krishiv_io::HiveTextFormat`, which only reads. [`TestHiveText`] adds a
//! **test-only** writer of `LazySimpleSerDe` text with `ESCAPED BY '\\'`, the setting in which every
//! string round trips.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_io::{
    ByteRange, Capabilities, Decoder, Encoder, FileFormat, FileMetadata, FileRef, FileStatistics,
    FormatError, FormatOptions, FormatResult, HiveTextFormat, IoContext, MetadataNeeds,
    OptionSchema, Precision, ScanRequest, UnitPlan, WrittenFile,
};
use krishiv_kernels::text::{java_double_string, java_float_string32};

use super::FormatFixture;

/// Between columns, `LazySimpleSerDe`'s default.
const SEPARATOR: u8 = 1;
const ESCAPE: u8 = b'\\';

/// [`HiveTextFormat`] with a writer.
#[derive(Debug, Default, Clone, Copy)]
pub struct TestHiveText;

impl FileFormat for TestHiveText {
    fn name(&self) -> &'static str {
        HiveTextFormat.name()
    }
    fn options(&self) -> &'static OptionSchema {
        HiveTextFormat.options()
    }
    fn capabilities(&self, o: &FormatOptions) -> Capabilities {
        let mut c = HiveTextFormat.capabilities(o);
        c.write = true;
        c
    }
    fn file_suffix(&self, o: &FormatOptions) -> String {
        HiveTextFormat.file_suffix(o)
    }
    fn read_metadata<'a>(
        &'a self,
        io: &'a IoContext,
        file: &'a FileRef,
        needs: MetadataNeeds,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        HiveTextFormat.read_metadata(io, file, needs, o)
    }
    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        HiveTextFormat.plan_units(m, split, req)
    }
    fn open<'a>(
        &'a self,
        io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        HiveTextFormat.open(io, m, units, req, o)
    }
    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        _schema: SchemaRef,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(std::future::ready(Ok(
            Box::new(TextEncoder::default()) as Box<dyn Encoder>
        )))
    }
}

/// Writes rows as lines.
#[derive(Default)]
struct TextEncoder {
    out: Vec<u8>,
    taken: u64,
    rows: u64,
}

impl Encoder for TextEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        for row in 0..batch.num_rows() {
            for (i, column) in batch.columns().iter().enumerate() {
                if i > 0 {
                    self.out.push(SEPARATOR);
                }
                field(column.as_ref(), row, &mut self.out)?;
            }
            self.out.push(b'\n');
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        if self.out.is_empty() {
            return None;
        }
        self.taken += self.out.len() as u64;
        Some(Bytes::from(std::mem::take(&mut self.out)))
    }

    fn finish(self: Box<Self>) -> FormatResult<WrittenFile> {
        let mut statistics = FileStatistics::default();
        statistics.rows = Precision::Exact(self.rows);
        statistics.bytes = Precision::Exact(self.written_bytes());
        Ok(WrittenFile::new(Bytes::from(self.out), statistics))
    }

    fn buffered_bytes(&self) -> usize {
        self.out.len()
    }

    fn written_bytes(&self) -> u64 {
        self.taken + self.out.len() as u64
    }
}

/// Appends the text of the value at `row`, as Hive writes it.
fn field(a: &dyn Array, row: usize, out: &mut Vec<u8>) -> FormatResult<()> {
    if a.is_null(row) {
        out.extend_from_slice(b"\\N");
        return Ok(());
    }
    let text = match a.data_type() {
        DataType::Boolean => a.as_boolean().value(row).to_string(),
        DataType::Int8 => a.as_primitive::<Int8Type>().value(row).to_string(),
        DataType::Int16 => a.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float32 => java_float_string32(a.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => java_double_string(a.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(..) => a.as_primitive::<Decimal128Type>().value_as_string(row),
        DataType::Date32 => {
            let days = a.as_primitive::<Date32Type>().value(row);
            instant(i64::from(days) * 86_400_000_000)?
                .strftime("%Y-%m-%d")
                .to_string()
        }
        DataType::Timestamp(..) => {
            instant(a.as_primitive::<TimestampMicrosecondType>().value(row))?
                .strftime("%Y-%m-%d %H:%M:%S.%6f")
                .to_string()
        }
        DataType::Utf8View => {
            escaped(a.as_string_view().value(row).as_bytes(), out);
            return Ok(());
        }
        // Written for the checks that read nothing back (see `HiveTextFixture::supports`).
        DataType::BinaryView => {
            escaped(a.as_binary_view().value(row), out);
            return Ok(());
        }
        other => return Err(FormatError::Corrupt(format!("no test writer for {other}"))),
    };
    out.extend_from_slice(text.as_bytes());
    Ok(())
}

fn escaped(bytes: &[u8], out: &mut Vec<u8>) {
    for &b in bytes {
        match b {
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            SEPARATOR | ESCAPE => out.extend_from_slice(&[ESCAPE, b]),
            _ => out.push(b),
        }
    }
}

fn instant(micros: i64) -> FormatResult<jiff::Timestamp> {
    jiff::Timestamp::from_microsecond(micros).map_err(|e| FormatError::Corrupt(e.to_string()))
}

/// The fixture (see the module docs).
#[derive(Debug, Clone, Copy, Default)]
pub struct HiveTextFixture;

impl FormatFixture for HiveTextFixture {
    fn format(&self) -> Arc<dyn FileFormat> {
        Arc::new(TestHiveText)
    }

    fn options(&self) -> Vec<(String, String)> {
        vec![("escape.delim".to_owned(), "\\".to_owned())]
    }

    fn unit_rows(&self, _rows: usize) -> Vec<(String, String)> {
        Vec::new()
    }

    fn footerless(&self) -> bool {
        true
    }

    fn supports(&self, dt: &DataType) -> bool {
        // The writer has no nested values, and binary does not round trip (the reader takes a text of
        // base64 letters for base64); Hive has no column of the null type and no timestamp without a zone here.
        matches!(
            dt,
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128(..)
                | DataType::Date32
                | DataType::Timestamp(_, Some(_))
                | DataType::Utf8View
        )
    }
}
