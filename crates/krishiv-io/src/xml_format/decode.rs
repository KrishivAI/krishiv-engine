// SPDX-License-Identifier: Apache-2.0
//! The XML decoder: the whole file is read, split into records and each
//! batch of records read by [`XmlReader`](crate::xml::XmlReader).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::{DataType, Field, Fields, SchemaRef};
use bytes::Bytes;

use super::env::env;
use super::options::XmlOptions;
use super::records::split_records;
use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::io::ByteRange;
use crate::options::FormatOptions;
use crate::request::{ROW_INDEX_COLUMN, ScanRequest};
use crate::text::reader::WholeReader;
use crate::text::{BATCH_ROWS, TextMetadata};
use crate::xml::XmlReader;

pub(crate) struct XmlDecoder {
    source: WholeReader,
    reader: XmlReader,
    /// The index of the column that marks a malformed record in `fields`,
    /// when it is only there to drop rows.
    hidden_corrupt: Option<usize>,
    schema: SchemaRef,
    text: Option<String>,
    ranges: Vec<Range<usize>>,
    next: usize,
    done: bool,
    metrics: ScanUnitMetrics,
    held: usize,
    row_tag: String,
}

impl XmlDecoder {
    pub(crate) fn new(
        m: &Arc<dyn crate::format::FileMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<Self> {
        let m: TextMetadata = crate::text::downcast(m)?;
        let opts = XmlOptions::new(o)?;
        let schema = req.output_schema()?;
        let mut fields: Vec<Arc<Field>> = req.table_schema.fields().iter().cloned().collect();
        let mut hidden_corrupt = None;
        if opts.drop_malformed && !fields.iter().any(|f| f.name() == &opts.corrupt_column) {
            hidden_corrupt = Some(fields.len());
            fields.push(Arc::new(Field::new(
                opts.corrupt_column.clone(),
                DataType::Utf8,
                true,
            )));
        }
        let fields = Fields::from(fields);
        let reader = XmlReader::new("from_xml", fields, &opts.read_pairs(), &env(o)?)
            .map_err(FormatError::Other)?;
        reader.check_types().map_err(FormatError::Other)?;
        let split = units.units.first().map_or(ByteRange::new(0, 0), |u| {
            ByteRange::new(u.bytes.start, u.bytes.end)
        });
        let metrics = ScanUnitMetrics {
            units: units.units.len() as u64,
            ..ScanUnitMetrics::default()
        };
        Ok(Self {
            source: WholeReader::new(m.size, split),
            reader,
            hidden_corrupt,
            schema,
            text: None,
            ranges: Vec::new(),
            next: 0,
            done: units.units.is_empty(),
            metrics,
            held: 0,
            row_tag: opts.row_tag,
        })
    }

    fn batch(&mut self) -> FormatResult<RecordBatch> {
        let Some(text) = self.text.as_deref() else {
            return Err(FormatError::Other(internal("an XML file is not loaded")));
        };
        let end = (self.next + BATCH_ROWS).min(self.ranges.len());
        let docs = StringArray::from_iter_values(
            self.ranges[self.next..end].iter().map(|r| &text[r.clone()]),
        );
        let first = self.next;
        self.next = end;
        let read = self.reader.read(&docs).map_err(FormatError::Failed)?;
        let rows = read.as_struct().clone();
        let corrupt_name = self.reader.corrupt_column().to_owned();
        // Rows whose corrupt column is set are dropped under DROPMALFORMED.
        let keep = self.hidden_corrupt.map(|c| {
            let col = rows.column(c);
            arrow_array::BooleanArray::from_iter((0..rows.len()).map(|i| Some(col.is_null(i))))
        });
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
        for f in self.schema.fields() {
            if f.name() == ROW_INDEX_COLUMN {
                // `_metadata.row_index`: the record's place among the file's records.
                let base = i64::try_from(first).unwrap_or(i64::MAX);
                arrays.push(Arc::new(arrow_array::Int64Array::from_iter_values(
                    (0..rows.len() as i64).map(|i| base + i),
                )));
                continue;
            }
            let col = rows
                .column_by_name(f.name())
                .ok_or_else(|| FormatError::Other(internal(format!("no column {}", f.name()))))?;
            if f.name() == &corrupt_name && col.null_count() < col.len() {
                // Spark's corrupt record is the text it parsed from: the whole file.
                arrays.push(whole_text(col, text));
            } else {
                arrays.push(Arc::clone(col));
            }
        }
        let mut n = rows.len();
        let mut batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(|e| FormatError::Corrupt(e.to_string()))?;
        if let Some(k) = keep {
            batch = arrow_select::filter::filter_record_batch(&batch, &k)
                .map_err(|e| FormatError::Corrupt(e.to_string()))?;
            n = batch.num_rows();
        }
        self.metrics.rows += n as u64;
        Ok(batch)
    }
}

impl Decoder for XmlDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if self.done {
            return Ok(Step::Done);
        }
        if self.text.is_none() {
            if let Some(r) = self.source.need() {
                return Ok(Step::NeedData(vec![r]));
            }
            let Some(bytes) = self.source.take() else {
                self.done = true;
                return Ok(Step::Done);
            };
            let text = String::from_utf8(bytes)
                .unwrap_or_else(|e| crate::text::Charset::Utf8.decode(e.as_bytes()).into_owned());
            let (ranges, _truncated) = split_records(&text, &self.row_tag);
            self.held = text.len();
            self.ranges = ranges;
            self.text = Some(text);
        }
        if self.next >= self.ranges.len() {
            self.done = true;
            self.text = None;
            self.held = 0;
            return Ok(Step::Done);
        }
        Ok(Step::Batch(self.batch()?))
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        for (range, bytes) in data {
            self.metrics.bytes_pushed += bytes.len() as u64;
            self.source.push(&range, &bytes)?;
        }
        Ok(())
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        self.source.upcoming(max_bytes)
    }

    fn buffered_bytes(&self) -> usize {
        self.source.buffered_bytes() + self.held + self.ranges.len() * 16
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}

/// `col` (the corrupt-record column) with the file's text where a record was malformed.
fn whole_text(col: &ArrayRef, text: &str) -> ArrayRef {
    let set = |i: usize| (!col.is_null(i)).then_some(text);
    match col.data_type() {
        DataType::Utf8View => Arc::new(arrow_array::StringViewArray::from_iter(
            (0..col.len()).map(set),
        )),
        DataType::LargeUtf8 => Arc::new(arrow_array::LargeStringArray::from_iter(
            (0..col.len()).map(set),
        )),
        _ => Arc::new(StringArray::from_iter((0..col.len()).map(set))),
    }
}
