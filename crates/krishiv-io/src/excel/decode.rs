// SPDX-License-Identifier: Apache-2.0
//! [`ExcelDecoder`]: reads a whole workbook, then the cells of its sheet as
//! batches of the request's columns.
//!
//! Steps: ask for the file's bytes; check the workbook and announce the
//! memory its first read needs (an empty [`Step::NeedData`], which the scan
//! reserves before stepping again); read the sheet, announcing more and
//! reading again when the read stops at its budget; then drop the file and
//! emit the frame's data rows, [`BATCH_ROWS`] at a time. Columns are matched
//! by position: the request's file-level schema is the frame's columns in
//! order (inferred, or the user's schema).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray};
use arrow_schema::SchemaRef;
use bytes::Bytes;

use super::convert::{convert, supported};
use super::infer::Frame;
use super::options::ExcelOptions;
use super::workbook::{Grid, Outcome, Prepared, read_names, read_sheet};
use crate::csv::convert::{Column, Kind};
use crate::error::{FormatError, FormatResult, internal, unsupported_column};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::options::FormatOptions;
use crate::request::ScanRequest;
use crate::text::Datetimes;
use krishiv_kernels::datetime_pattern::Purpose;

/// Rows per batch.
const BATCH_ROWS: u32 = 4096;

/// Where the decoder is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// The file's bytes are asked for.
    Fetch,
    /// The bytes are here; the workbook is not checked yet.
    Check,
    /// The announced budget waits for its reservation.
    Reserve,
    /// The reservation is made: read the sheet within it.
    Read,
    /// The grid is read: emit rows.
    Emit,
    Done,
}

/// An output column: the frame column it reads and its type.
struct Out {
    position: usize,
    kind: Kind,
}

pub(crate) struct ExcelDecoder {
    size: u64,
    opts: ExcelOptions,
    dt: Datetimes,
    schema: SchemaRef,
    outs: Vec<Out>,
    /// Frame position to output index.
    wanted: Vec<Option<usize>>,
    state: State,
    bytes: Option<Bytes>,
    prepared: Option<Prepared>,
    /// The bytes announced beyond the file.
    budget: usize,
    grid: Grid,
    frame: Frame,
    /// The next data row to emit, and the first cell not yet passed.
    row: u32,
    cell: usize,
    /// `listSheets`: the names not yet emitted.
    names: Option<Vec<String>>,
    metrics: ScanUnitMetrics,
}

impl ExcelDecoder {
    /// A decoder of the file of `size` bytes, if `units` holds it.
    ///
    /// # Errors
    /// Option errors; `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` for a column
    /// type cells cannot be read as.
    pub(crate) fn new(
        size: u64,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<Self> {
        let opts = ExcelOptions::new(o)?;
        let dt = Datetimes::new(o, Purpose::Parse)?;
        let schema = req.output_schema()?;
        let table = &req.table_schema;
        let mut outs = Vec::with_capacity(schema.fields().len());
        for f in schema.fields() {
            let position = table
                .fields()
                .iter()
                .position(|t| t.name() == f.name())
                .ok_or_else(|| internal(format!("no column {}", f.name())))?;
            let kind = Kind::of_field(f).map_err(FormatError::Other)?;
            if !opts.list_sheets && !supported(&kind) {
                return Err(unsupported_column("Excel", f));
            }
            outs.push(Out { position, kind });
        }
        let mut wanted = vec![None; table.fields().len()];
        for (i, o) in outs.iter().enumerate() {
            wanted[o.position] = Some(i);
        }
        Ok(Self {
            size,
            opts,
            dt,
            schema,
            outs,
            wanted,
            state: if units.units.is_empty() {
                State::Done
            } else {
                State::Fetch
            },
            bytes: None,
            prepared: None,
            budget: 0,
            grid: Grid::default(),
            frame: Frame::default(),
            row: 0,
            cell: 0,
            names: None,
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..ScanUnitMetrics::default()
            },
        })
    }

    /// Reads the sheet (or the names) within the reservation.
    fn read(&mut self) -> FormatResult<()> {
        let (Some(bytes), Some(prepared)) = (&self.bytes, &self.prepared) else {
            return Err(FormatError::Other(internal(
                "an Excel read without its bytes",
            )));
        };
        let outcome = if self.opts.list_sheets {
            read_names(bytes, prepared, &self.opts, self.budget)?
        } else {
            read_sheet(bytes, prepared, &self.opts, self.budget)?
        };
        match outcome {
            Outcome::NeedMemory(n) => {
                self.budget = n;
                self.state = State::Reserve;
            }
            Outcome::Missing if self.opts.ignore_missing_sheet => {
                self.release();
                self.state = State::Done;
            }
            Outcome::Missing => {
                return Err(FormatError::Other(crate::text::invalid_option(
                    "excel",
                    "dataAddress",
                    &self.opts.sheet.to_string(),
                    "the workbook has no such sheet (set ignoreMissingSheet to skip such files)",
                )));
            }
            Outcome::Names(names) => {
                self.release();
                self.names = Some(names);
                self.state = State::Emit;
            }
            Outcome::Sheet(grid) => {
                self.release();
                self.frame = Frame::of(&grid, &self.opts);
                self.row = self.frame.data_start(self.opts.header_rows);
                self.cell = grid.cells.partition_point(|c| c.row < self.row);
                self.grid = grid;
                self.state = State::Emit;
            }
        }
        Ok(())
    }

    /// Drops the file and the budget held for reading it.
    fn release(&mut self) {
        self.bytes = None;
        self.budget = 0;
    }

    fn names_batch(&mut self) -> FormatResult<Step> {
        let Some(names) = self.names.take() else {
            return Ok(Step::Done);
        };
        self.state = State::Done;
        self.metrics.rows += names.len() as u64;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.outs.len());
        for o in &self.outs {
            columns.push(if o.position == 0 {
                Arc::new(Int64Array::from_iter_values(0..names.len() as i64))
            } else {
                Arc::new(StringViewArray::from_iter_values(names.iter()))
            });
        }
        self.batch(columns, names.len())
    }

    fn batch(&self, columns: Vec<ArrayRef>, rows: usize) -> FormatResult<Step> {
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map(Step::Batch)
        .map_err(|e| FormatError::Other(internal(format!("an Excel batch: {e}"))))
    }

    fn rows_batch(&mut self) -> FormatResult<Step> {
        if self.row >= self.frame.end_row {
            self.grid = Grid::default();
            self.state = State::Done;
            return Ok(Step::Done);
        }
        let end = self.frame.end_row.min(self.row.saturating_add(BATCH_ROWS));
        let rows = (end - self.row) as usize;
        let mut columns = self
            .schema
            .fields()
            .iter()
            .map(|f| Column::new(f.data_type()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(FormatError::Other)?;
        let mut values: Vec<Option<usize>> = vec![None; self.outs.len()];
        let cells = &self.grid.cells;
        for row in self.row..end {
            values.iter_mut().for_each(|v| *v = None);
            while let Some(c) = cells.get(self.cell).filter(|c| c.row == row) {
                if let Some(out) = self
                    .frame
                    .position(c.col)
                    .and_then(|p| self.wanted.get(p).copied().flatten())
                {
                    values[out] = Some(self.cell);
                }
                self.cell += 1;
            }
            for (i, o) in self.outs.iter().enumerate() {
                match values[i] {
                    Some(at) => {
                        let v = convert(&self.grid, &cells[at].value, &o.kind, &self.dt)
                            .map_err(FormatError::Other)?;
                        columns[i].append(&v);
                    }
                    None => columns[i].append_null(),
                }
            }
        }
        self.row = end;
        self.metrics.rows += rows as u64;
        let arrays = columns.iter_mut().map(Column::finish).collect();
        self.batch(arrays, rows)
    }
}

impl Decoder for ExcelDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        loop {
            match self.state {
                State::Fetch => {
                    if self.size == 0 {
                        return Err(FormatError::CorruptFooter(
                            "an empty file is not an Excel workbook".to_owned(),
                        ));
                    }
                    return Ok(Step::NeedData(std::iter::once(0..self.size).collect()));
                }
                State::Check => {
                    let bytes = self
                        .bytes
                        .as_ref()
                        .ok_or_else(|| FormatError::Other(internal("no Excel bytes")))?;
                    let p = Prepared::of(bytes)?;
                    self.budget = p.first_budget();
                    self.prepared = Some(p);
                    self.state = State::Reserve;
                }
                State::Reserve => return Ok(Step::NeedData(Vec::new())),
                State::Read => self.read()?,
                State::Emit => {
                    return if self.names.is_some() {
                        self.names_batch()
                    } else {
                        self.rows_batch()
                    };
                }
                State::Done => return Ok(Step::Done),
            }
        }
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        match self.state {
            State::Fetch => {
                let pushed: usize = data.iter().map(|(_, b)| b.len()).sum();
                self.metrics.bytes_pushed += pushed as u64;
                let bytes = if data.len() == 1 {
                    data.into_iter().next().map(|(_, b)| b).unwrap_or_default()
                } else {
                    let mut whole = Vec::with_capacity(pushed);
                    for (_, b) in data {
                        whole.extend_from_slice(&b);
                    }
                    Bytes::from(whole)
                };
                if bytes.len() as u64 != self.size {
                    return Err(FormatError::CorruptFooter(
                        "a short read of the workbook".to_owned(),
                    ));
                }
                self.bytes = Some(bytes);
                self.state = State::Check;
            }
            State::Reserve => self.state = State::Read,
            _ => {}
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        let file = self.bytes.as_ref().map_or(0, Bytes::len);
        file.saturating_add(self.budget)
            .saturating_add(self.grid.bytes)
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
