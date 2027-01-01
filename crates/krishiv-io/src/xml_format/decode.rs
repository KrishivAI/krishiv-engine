// SPDX-License-Identifier: Apache-2.0
//! The XML decoder: the whole file is read, split into records and each
//! batch of records read by [`XmlReader`](crate::xml::XmlReader).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::{DataType, Field, Fields, SchemaRef};
use bytes::Bytes;
use krishiv_types::bad_record::BadRecord;

use super::charset;
use super::env::env;
use super::options::{Mode, XmlOptions};
use super::records::{Record, split_records};
use crate::bad_record::{Kept, keeps_bad};
use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::io::ByteRange;
use crate::options::FormatOptions;
use crate::request::{FieldMapping, ROW_INDEX_COLUMN, ScanRequest, prune_array};
use crate::rescued::RescuedData;
use crate::text::reader::WholeReader;
use crate::text::{BATCH_ROWS, TextMetadata};
use crate::xml::{Unrescued, XmlReader, check_read_type};

pub(crate) struct XmlDecoder {
    source: WholeReader,
    reader: XmlReader,
    /// The column that marks a malformed record, under `DROPMALFORMED`:
    /// The index of that column, and whether it is only there to drop rows.
    marker: Option<(usize, bool)>,
    schema: SchemaRef,
    text: Option<String>,
    ranges: Vec<Record>,
    charset: crate::text::Charset,
    /// Bytes the batch being built holds beyond the file's text.
    batch_bytes: usize,
    ignore_namespace: bool,
    next: usize,
    done: bool,
    metrics: ScanUnitMetrics,
    kept: Kept,
    held: usize,
    row_tag: String,
}

/// Prepares `fields`, the columns the query reads, for rescued data: when its
/// column is read, the other table columns are read too, and whole structs in
/// place of the members the query asks for, so that the rescued text does not
/// depend on the projection.
fn add_unread(
    fields: &mut Vec<Arc<Field>>,
    req: &ScanRequest,
    rescued: &RescuedData,
    corrupt: &str,
) -> Unrescued {
    let mut known = req.partition_columns.clone();
    known.push(corrupt.to_owned());
    let mut unreadable = Vec::new();
    if !fields.iter().any(|f| f.name() == rescued.column()) {
        return Unrescued { known, unreadable };
    }
    for f in req.table_schema.fields() {
        let name = f.name();
        if name == rescued.column() || name == ROW_INDEX_COLUMN || known.contains(name) {
            continue;
        }
        let readable = check_read_type(f.data_type()).is_ok();
        match fields.iter_mut().find(|read| read.name() == name) {
            Some(read) if readable => *read = Arc::clone(f),
            // Some members can be read and were asked for, others cannot.
            Some(read) if read.data_type() != f.data_type() => unreadable.push(name.clone()),
            Some(_) => {}
            None if readable => fields.push(Arc::clone(f)),
            None => known.push(name.clone()),
        }
    }
    Unrescued { known, unreadable }
}

impl XmlDecoder {
    pub(crate) fn new(
        m: &Arc<dyn crate::format::FileMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<Self> {
        let m: TextMetadata = crate::text::downcast(m)?;
        let opts = XmlOptions::new(o, false)?;
        let schema = req.output_schema()?;
        // Only the columns the query reads are converted (the file's index and
        // the corrupt-record marker aside), so a bad value in a column that is
        // not read changes nothing.
        let mut fields: Vec<Arc<Field>> = schema
            .fields()
            .iter()
            .filter(|f| f.name() != ROW_INDEX_COLUMN)
            .cloned()
            .collect();
        let mut marker = None;
        if opts.mode == Mode::DropMalformed {
            marker = Some(
                match fields.iter().position(|f| f.name() == &opts.corrupt_column) {
                    Some(i) => (i, false),
                    None => {
                        fields.push(Arc::new(Field::new(
                            opts.corrupt_column.clone(),
                            DataType::Utf8,
                            true,
                        )));
                        (fields.len() - 1, true)
                    }
                },
            );
        }
        let rescue = o.rescued_data().map(|r| {
            (
                r.clone(),
                add_unread(&mut fields, req, r, &opts.corrupt_column),
            )
        });
        let fields = Fields::from(fields);
        let mut reader = XmlReader::new("from_xml", fields, &opts.read_pairs(), &env(o)?)
            .map_err(FormatError::Other)?;
        if let Some((settings, unrescued)) = rescue {
            let exact = matches!(
                req.mapping,
                FieldMapping::ByName {
                    case_sensitive: true
                }
            );
            reader = reader.with_rescued(settings, exact, unrescued);
        }
        reader.check_types().map_err(FormatError::Other)?;
        let charset = crate::text::file_charset(o, "XML").map_err(FormatError::Other)?;
        let split = units.units.first().map_or(ByteRange::new(0, 0), |u| {
            ByteRange::new(u.bytes.start, u.bytes.end)
        });
        let metrics = ScanUnitMetrics {
            units: units.units.len() as u64,
            ..ScanUnitMetrics::default()
        };
        Ok(Self {
            source: WholeReader::new(m.size, split).compressed(m.codec),
            reader,
            marker,
            schema,
            text: None,
            ranges: Vec::new(),
            next: 0,
            done: units.units.is_empty(),
            metrics,
            kept: Kept::new(keeps_bad(o)),
            held: 0,
            charset,
            batch_bytes: 0,
            ignore_namespace: opts.ignore_namespace,
            row_tag: opts.row_tag,
        })
    }

    fn batch(&mut self) -> FormatResult<RecordBatch> {
        let Some(text) = self.text.as_deref() else {
            return Err(FormatError::Other(internal("an XML file is not loaded")));
        };
        // A batch holds its records in one string array: bound it by their
        // bytes. The copies of the file's text a bad row carries (Spark's
        // corrupt record is the text it parsed) are bounded after the parse,
        // by the rows that are actually bad, so a file of good records is read
        // in full batches whatever its size.
        let mut end = self.next;
        let mut bytes = 0usize;
        while end < self.ranges.len() && end - self.next < BATCH_ROWS {
            let n = self.ranges[end].range.len();
            if end > self.next && bytes + n > MAX_BATCH_BYTES {
                break;
            }
            bytes += n;
            end += 1;
        }
        if bytes > i32::MAX as usize {
            return Err(FormatError::Corrupt(
                "an XML record is larger than 2 GiB".to_owned(),
            ));
        }
        let docs = StringArray::from_iter_values(
            self.ranges[self.next..end]
                .iter()
                // A broken record is an empty document, which never parses: a
                // bad row, whatever the text after the break looks like.
                .map(|r| if r.broken { "" } else { &text[r.range.clone()] }),
        );
        let first = self.next;
        self.next = end;
        let read = self.reader.read(&docs).map_err(FormatError::Failed)?;
        let mut rows = read.as_struct().clone();
        let corrupt_name = self.reader.corrupt_column().to_owned();
        // Cut the batch before the bad row whose copy of the text would pass
        // the bound (at least one bad row stays), and read the rest next time.
        if let Some(col) = rows.column_by_name(&corrupt_name) {
            let allowed = (MAX_BATCH_BYTES / text.len().max(1)).max(1);
            if col.len() - col.null_count() > allowed {
                let cut = (0..col.len())
                    .filter(|i| !col.is_null(*i))
                    .nth(allowed)
                    .unwrap_or(col.len());
                rows = rows.slice(0, cut);
                self.next = first + cut;
            }
        }
        // Rows whose corrupt column is set are dropped under DROPMALFORMED.
        let keep = self.marker.map(|(c, _)| {
            let col = rows.column(c);
            arrow_array::BooleanArray::from_iter((0..rows.len()).map(|i| Some(col.is_null(i))))
        });
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
        let mut copies = 0usize;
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
            let set = col.len() - col.null_count();
            if f.name() == &corrupt_name && set > 0 {
                // Spark's corrupt record is the text it parsed from: the whole file.
                if text.len().saturating_mul(set) > i32::MAX as usize
                    && matches!(col.data_type(), DataType::Utf8)
                {
                    return Err(FormatError::Corrupt(
                        "the corrupt records of a batch are larger than 2 GiB".to_owned(),
                    ));
                }
                copies += text.len() * set;
                arrays.push(whole_text(col, text));
            } else {
                // A struct read whole for its rescued data is cut to the members asked for.
                arrays.push(prune_array(col, f.data_type()).map_err(FormatError::Other)?);
            }
        }
        self.batch_bytes = bytes + copies;
        let mut n = rows.len();
        let mut batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(|e| FormatError::Corrupt(e.to_string()))?;
        if let Some(k) = keep {
            for (i, record) in self.ranges[first..first + n].iter().enumerate() {
                if !k.value(i) {
                    let at = u64::try_from(first + i).ok();
                    self.kept.text(&text[record.range.clone()], at, None)?;
                }
            }
            batch = arrow_select::filter::filter_record_batch(&batch, &k)
                .map_err(|e| FormatError::Corrupt(e.to_string()))?;
            self.metrics.bad_records += (n - batch.num_rows()) as u64;
            n = batch.num_rows();
        }
        self.metrics.rows += n as u64;
        Ok(batch)
    }
}

/// The most bytes of records, and of corrupt-record copies, one batch builds.
const MAX_BATCH_BYTES: usize = 256 << 20;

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
            let text = charset::decode(bytes, self.charset)?;
            let ranges = split_records(&text, &self.row_tag, self.ignore_namespace);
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
        self.source.buffered_bytes()
            + self.held
            + self.batch_bytes
            + self.ranges.len() * std::mem::size_of::<Record>()
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }

    fn take_bad_records(&self) -> Vec<BadRecord> {
        self.kept.take()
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
