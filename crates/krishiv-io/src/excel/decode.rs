// SPDX-License-Identifier: Apache-2.0
//! [`ExcelDecoder`]: reads a whole workbook, then the cells of its sheet as
//! batches of the request's columns.
//!
//! Steps: ask for the file's bytes; reserve what checking the workbook
//! takes and check it; reserve what the first read takes and read the sheet,
//! reserving more and reading again when the read stops at its budget; then
//! drop the file and emit the frame's data rows, at most [`BATCH_CELLS`]
//! cells at a time. Columns are matched by position: the request's
//! file-level schema is the frame's columns in order (inferred, or the
//! user's schema).
//!
//! Memory: each reservation is announced with an empty [`Step::NeedData`],
//! for which the scan makes room (it waits, and other operators spill). But
//! a scan's share may be granted without memory behind it (`ScanGate`
//! over-commits), which a format reading one block at a time can afford and
//! a whole workbook cannot. So once the room is made the decoder takes the
//! bytes into a reservation of its own, from the query's pool, and the read
//! fails when the pool does not have them. The file itself is fetched under
//! the scan's share, before that reservation exists: a very large file is
//! held on a share that may be over-committed for as long as the zip check
//! takes (review of 5e8ce8b25, nit).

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
use krishiv_memory::Reservation;

/// The most rows and cells (empty ones included) of a batch.
const BATCH_ROWS: u32 = 4096;
const BATCH_CELLS: u32 = 256 << 10;

/// A batch ends before the row that would take its text past this many
/// bytes (a row alone may): a shared string is held once here but copied into
/// every row that shows it, so each row's text is reserved before it is built.
const BATCH_TEXT: usize = 8 << 20;

/// How often the decoder asks the scan to make room for one reservation:
/// another operator can take the room before the decoder does.
const ROOM_TRIES: u32 = 3;

/// Where the decoder is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// The file's bytes are asked for.
    Fetch,
    /// The announced budget waits for the scan to make room.
    Reserve,
    /// The room is made: take it, then check the workbook or read it.
    Take,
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
    /// The decoder's reservation; `None` when the context has no pool.
    held: Option<Reservation>,
    /// How often the scan made room for the current budget.
    tries: u32,
    grid: Grid,
    frame: Frame,
    /// The next data row to emit, and the first cell not yet passed.
    row: u32,
    cell: usize,
    /// The text of the batch being built, reserved before each row is.
    building: usize,
    /// `listSheets`: the names not yet emitted.
    names: Option<Vec<String>>,
    metrics: ScanUnitMetrics,
}

impl ExcelDecoder {
    /// A decoder of the file of `size` bytes, if `units` holds it; `held`
    /// is its (empty) reservation.
    ///
    /// # Errors
    /// Option errors; `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` for a column
    /// type cells cannot be read as.
    pub(crate) fn new(
        size: u64,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &FormatOptions,
        held: Option<Reservation>,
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
            held,
            tries: 0,
            grid: Grid::default(),
            frame: Frame::default(),
            row: 0,
            cell: 0,
            building: 0,
            names: None,
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..ScanUnitMetrics::default()
            },
        })
    }

    /// What the decoder holds or is about to build.
    fn needed(&self) -> usize {
        self.bytes
            .as_ref()
            .map_or(0, Bytes::len)
            .saturating_add(self.budget)
            .saturating_add(self.grid.bytes)
            .saturating_add(self.building)
    }

    /// Reserves `text` more bytes of the batch being built, before they are
    /// copied: a shared string is held once by the grid but copied into
    /// every cell that shows it.
    ///
    /// # Errors
    /// The pool's, when it has no room for them.
    fn reserve_text(&mut self, text: usize) -> FormatResult<()> {
        self.building = self.building.saturating_add(text);
        let needed = self.needed();
        let Some(held) = &mut self.held else {
            return Ok(());
        };
        held.try_grow(needed.saturating_sub(held.size()))
            .map_err(|e| FormatError::Other(e.into()))
    }

    /// Announces `budget`, for the scan to make room.
    fn announce(&mut self, budget: usize) {
        self.budget = budget;
        self.tries = 0;
        self.state = State::Reserve;
    }

    /// Takes the room the scan made. `false`: the scan is asked again.
    ///
    /// # Errors
    /// The pool's, when it has no room for the workbook.
    fn take(&mut self) -> FormatResult<bool> {
        let needed = self.needed();
        let Some(held) = &mut self.held else {
            return Ok(true);
        };
        self.tries += 1;
        match held.try_grow(needed.saturating_sub(held.size())) {
            Ok(()) => Ok(true),
            Err(_) if self.tries < ROOM_TRIES => {
                self.state = State::Reserve;
                Ok(false)
            }
            Err(e) => Err(FormatError::Other(e.into())),
        }
    }

    /// Checks the workbook, then reads the sheet (or the names) within the
    /// reservation.
    fn read(&mut self) -> FormatResult<()> {
        let Some(bytes) = &self.bytes else {
            return Err(FormatError::Other(internal(
                "an Excel read without its bytes",
            )));
        };
        let Some(prepared) = &self.prepared else {
            let p = Prepared::of(bytes)?;
            let budget = p.first_budget();
            self.prepared = Some(p);
            self.announce(budget);
            return Ok(());
        };
        let outcome = if self.opts.list_sheets {
            read_names(bytes, prepared, &self.opts, self.budget)?
        } else {
            read_sheet(bytes, prepared, &self.opts, self.budget)?
        };
        match outcome {
            Outcome::NeedMemory(n) => self.announce(n),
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
                self.frame = Frame::of(&grid, &self.opts)?;
                self.row = self.frame.data_start(self.opts.header_rows);
                self.cell = grid.cells.partition_point(|c| c.row < self.row);
                self.grid = grid;
                self.release();
                self.state = State::Emit;
            }
        }
        Ok(())
    }

    /// Drops the file and the budget held for reading it; what the grid
    /// takes stays reserved.
    fn release(&mut self) {
        self.bytes = None;
        self.budget = 0;
        let needed = self.needed();
        if let Some(held) = &mut self.held {
            held.shrink(held.size().saturating_sub(needed));
        }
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
            self.release();
            self.state = State::Done;
            return Ok(Step::Done);
        }
        let width = u32::try_from(self.outs.len()).unwrap_or(u32::MAX).max(1);
        let most = (BATCH_CELLS / width).clamp(1, BATCH_ROWS);
        let first = self.row;
        let last = self.frame.end_row.min(first.saturating_add(most));
        let mut columns = self
            .schema
            .fields()
            .iter()
            .map(|f| Column::new(f.data_type()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(FormatError::Other)?;
        let mut values: Vec<Option<usize>> = vec![None; self.outs.len()];
        let mut text = 0usize;
        while self.row < last {
            let row = self.row;
            values.iter_mut().for_each(|v| *v = None);
            let mut end = self.cell;
            while let Some(c) = self.grid.cells.get(end).filter(|c| c.row == row) {
                if let Some(out) = self
                    .frame
                    .position(c.col)
                    .and_then(|p| self.wanted.get(p).copied().flatten())
                {
                    values[out] = Some(end);
                }
                end += 1;
            }
            // The row's text, measured before any of it is copied: a batch
            // ends before a row that would take it past `BATCH_TEXT`, and a
            // row alone is reserved before it is built.
            let row_text = values
                .iter()
                .flatten()
                .map(|&at| {
                    self.grid
                        .text(&self.grid.cells[at].value)
                        .map_or(0, str::len)
                })
                .fold(0usize, usize::saturating_add);
            if self.row > first && text.saturating_add(row_text) > BATCH_TEXT {
                break;
            }
            self.reserve_text(row_text)?;
            text = text.saturating_add(row_text);
            self.cell = end;
            for (i, o) in self.outs.iter().enumerate() {
                match values[i] {
                    Some(at) => {
                        let v = convert(&self.grid, &self.grid.cells[at].value, &o.kind, &self.dt)
                            .map_err(FormatError::Other)?;
                        columns[i].append(&v);
                    }
                    None => columns[i].append_null(),
                }
            }
            self.row += 1;
        }
        let rows = (self.row - first) as usize;
        self.metrics.rows += rows as u64;
        let arrays = columns.iter_mut().map(Column::finish).collect();
        // The batch leaves with this step: its reservation goes back.
        self.building = 0;
        self.release();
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
                State::Reserve => return Ok(Step::NeedData(Vec::new())),
                State::Take => {
                    if self.take()? {
                        self.read()?;
                    }
                }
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
                let budget = Prepared::check_budget(&bytes)?;
                self.bytes = Some(bytes);
                self.announce(budget);
            }
            State::Reserve => self.state = State::Take,
            _ => {}
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        match &self.held {
            // The scan gives its room back for the decoder to take it.
            Some(_) if self.state == State::Take => 0,
            Some(held) => self.needed().saturating_sub(held.size()),
            None => self.needed(),
        }
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
