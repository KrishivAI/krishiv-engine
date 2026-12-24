// SPDX-License-Identifier: Apache-2.0
//! The decoder of a Hive table's text files: the lines of a split, each a row.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Fields, SchemaRef};
use bytes::Bytes;

use super::lazy::Group;
use super::opencsv::Csv;
use super::options::{Lazy, Serde};
use crate::csv::convert::{Column, Val};
use crate::error::{FormatError, FormatResult, Result, internal};
use crate::format::{Decoder, FileMetadata, ScanUnitMetrics, Step, UnitPlan};
use crate::io::ByteRange;
use crate::options::FormatOptions;
use crate::request::{ROW_INDEX_COLUMN, ScanRequest};
use crate::text::reader::{LineReader, ReadChunk};
use crate::text::{BATCH_ROWS, Charset, LineSep, TextMetadata};

/// Bytes of lines after which a batch is returned before it has all its rows.
const BATCH_BYTES: usize = 8 << 20;

/// Turns lines into columns.
enum Rows {
    Lazy(Lazy, Group),
    /// Each column read with its position in the table.
    Csv(Csv, Vec<(usize, Column)>),
}

impl Rows {
    fn new(serde: Serde, all: &Fields, read: &Fields) -> Result<Self> {
        Ok(match serde {
            Serde::Lazy(lazy) => {
                let group = Group::new(all, read, &lazy, 0)?;
                Self::Lazy(lazy, group)
            }
            Serde::Csv(csv) => {
                let columns = read
                    .iter()
                    .map(|f| match all.find(f.name()) {
                        // Hive declares every column of such a table a string.
                        Some((at, _))
                            if matches!(
                                f.data_type(),
                                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                            ) =>
                        {
                            Ok((at, Column::new(f.data_type())?))
                        }
                        _ => Err(internal(format!(
                            "column {} of an OpenCSVSerde table is missing or no string",
                            f.name()
                        ))),
                    })
                    .collect::<Result<_>>()?;
                Self::Csv(csv, columns)
            }
        })
    }

    fn append(&mut self, line: &[u8]) -> Result<()> {
        match self {
            Self::Lazy(lazy, group) => {
                let line = match lazy.charset {
                    Charset::Utf8 => Cow::Borrowed(line),
                    other => Cow::Owned(other.decode(line).into_owned().into_bytes()),
                };
                group.append(Some(&line), lazy)
            }
            Self::Csv(csv, columns) => {
                let mut fields = csv.split(&Charset::Utf8.decode(line));
                for (at, column) in columns {
                    match fields.get_mut(*at) {
                        Some(field) => column.append(&Val::Text(std::mem::take(field))),
                        None => column.append_null(),
                    }
                }
                Ok(())
            }
        }
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        match self {
            Self::Lazy(_, group) => group.finish(),
            Self::Csv(_, columns) => Ok(columns.iter_mut().map(|(_, c)| c.finish()).collect()),
        }
    }
}

pub(super) struct HiveTextDecoder {
    lines: LineReader,
    /// Reads the lines before the split, to count them for the row index.
    prefix: Option<LineReader>,
    table: Rows,
    schema: SchemaRef,
    row_index: bool,
    /// Lines read so far in the file, prefix included.
    row_no: i64,
    rows: usize,
    held: usize,
    done: bool,
    /// A reader error held back while the rows read before it are returned.
    failed: Option<FormatError>,
    metrics: ScanUnitMetrics,
}

impl HiveTextDecoder {
    pub(super) fn new(
        m: &Arc<dyn FileMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<Self> {
        let m: TextMetadata = crate::text::downcast(m)?;
        let schema = req.output_schema()?;
        let read: Fields = schema
            .fields()
            .iter()
            .filter(|f| f.name() != ROW_INDEX_COLUMN)
            .cloned()
            .collect();
        let table = Rows::new(Serde::new(o)?, req.table_schema.fields(), &read)?;
        let split = units.units.first().map_or(ByteRange::new(0, 0), |u| {
            ByteRange::new(u.bytes.start, u.bytes.end)
        });
        let row_index = req.metadata_cols.row_index;
        let reader = |range| LineReader::new(m.size, range, true, LineSep::Default);
        Ok(Self {
            lines: reader(split).compressed(m.codec),
            prefix: (row_index && split.start > 0).then(|| reader(ByteRange::new(0, split.start))),
            table,
            schema,
            row_index,
            row_no: 0,
            rows: 0,
            held: 0,
            done: units.units.is_empty(),
            failed: None,
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..ScanUnitMetrics::default()
            },
        })
    }

    /// Reads lines until the batch is full: the bytes needed to go on, or nothing at its end.
    fn fill(&mut self) -> FormatResult<Option<Range<u64>>> {
        while let Some(prefix) = &mut self.prefix {
            match prefix.next_line()? {
                ReadChunk::NeedData(range) => return Ok(Some(range)),
                ReadChunk::Line(..) => self.row_no += 1,
                ReadChunk::End => self.prefix = None,
            }
        }
        while self.rows < BATCH_ROWS && self.held < BATCH_BYTES {
            match self.lines.next_line()? {
                ReadChunk::NeedData(range) => return Ok(Some(range)),
                ReadChunk::End => {
                    self.done = true;
                    break;
                }
                ReadChunk::Line(line, offset) => {
                    // Hadoop's line reader drops a byte order mark at the start of the file.
                    let line = match line.strip_prefix(b"\xEF\xBB\xBF") {
                        Some(rest) if offset == 0 => rest,
                        _ => &line[..],
                    };
                    self.table.append(line)?;
                    self.held += line.len();
                    self.rows += 1;
                    self.row_no += 1;
                }
            }
        }
        Ok(None)
    }

    fn batch(&mut self) -> FormatResult<Step> {
        let rows = std::mem::take(&mut self.rows);
        if rows == 0 {
            return Ok(Step::Done);
        }
        self.held = 0;
        let mut columns = self.table.finish()?;
        if self.row_index {
            let first = self.row_no - i64::try_from(rows).unwrap_or(i64::MAX);
            columns.push(Arc::new(Int64Array::from_iter_values(first..self.row_no)));
        }
        self.metrics.rows += rows as u64;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map(Step::Batch)
        .map_err(|e| FormatError::Other(internal(format!("a Hive text batch: {e}"))))
    }
}

impl Decoder for HiveTextDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if let Some(e) = self.failed.take() {
            self.done = true;
            return Err(e);
        }
        if self.done {
            return Ok(Step::Done);
        }
        match self.fill() {
            Ok(Some(range)) => Ok(Step::NeedData(vec![range])),
            Ok(None) => self.batch(),
            // As in Spark, the rows before a broken part of the file are returned first.
            Err(e) if self.rows > 0 => {
                self.failed = Some(e);
                self.batch()
            }
            Err(e) => Err(e),
        }
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        for (range, bytes) in data {
            self.metrics.bytes_pushed += bytes.len() as u64;
            self.prefix
                .as_mut()
                .unwrap_or(&mut self.lines)
                .push(&range, &bytes)?;
        }
        Ok(())
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        self.prefix
            .as_ref()
            .unwrap_or(&self.lines)
            .upcoming(max_bytes)
    }

    fn buffered_bytes(&self) -> usize {
        self.lines.buffered_bytes()
            + self.prefix.as_ref().map_or(0, LineReader::buffered_bytes)
            + self.held
            + self.rows * 8 * self.schema.fields().len().max(1)
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
