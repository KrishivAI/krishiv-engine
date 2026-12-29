// SPDX-License-Identifier: Apache-2.0
//! Reading one sheet of a workbook held in memory into [`Grid`]: the
//! non-empty cells inside the read's region, row by row.
//!
//! `.xlsx` and `.xlsm` (a zip package, checked first by [`zip_guard`]) are
//! read with calamine's streaming cell reader, so no dense grid of the sheet
//! is ever built; shared strings are kept once and referenced. `.xls` (a
//! compound file) is parsed whole by calamine, which builds a dense range of
//! every sheet: its cell limit is set to what the read reserved, and raised
//! (up to `krishiv.excel.maxCells`) when the workbook asks for more.
//! Macros (`.xlsm`'s `vbaProject.bin`, `.xls`'s VBA storage) are never read,
//! let alone run.
//!
//! Every read takes a byte budget: what the caller reserved beyond the file
//! itself. What opening the workbook takes is worked out before
//! ([`zip_guard`], [`xls_cost`]); the cells are charged as they are kept. A
//! read that would pass its budget stops with [`Outcome::NeedMemory`], saying
//! how much to reserve before trying again; nothing it built is kept. So
//! each such round opens the workbook again and reads from its first cell;
//! the budget at least doubles, so the rounds together read at most twice
//! the cells of the last one.

use std::collections::HashMap;
use std::io::Cursor;

use chrono::Datelike;

use calamine::{Data, DataRef, ExcelDateTime, Reader, Xls, XlsError, XlsOptions, Xlsx, XlsxError};

use super::address::Region;
use super::infer::EMPTY_FACTOR;
use super::options::{ExcelOptions, MAX_COLUMNS, MAX_ROWS, Sheet};
use super::{xls_cost, zip_guard};
use crate::error::{FormatError, FormatResult};
use crate::text::invalid_option;

/// The bytes one stored cell takes, besides its text.
pub(crate) const CELL_BYTES: usize = size_of::<GridCell>();

/// The bytes one cell of calamine's dense `.xls` ranges takes: a value and a
/// formula text per cell, and the copy of the value range
/// `worksheet_range` returns.
const XLS_DENSE_CELL_BYTES: usize = 2 * size_of::<Data>() + size_of::<String>();

/// The first budget of a read beyond its fixed parts, so a small workbook
/// reads in one pass.
const FIRST_CELL_BUDGET: usize = 4 << 20;

/// A cell value, as read.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Number(f64),
    Text(Box<str>),
    /// A shared string, by its index in [`Grid::strings`].
    Shared(u32),
    Bool(bool),
    /// A date-time as local microseconds since 1970-01-01 (`None`: a serial
    /// Excel shows as a date that does not exist, 1900-02-29).
    DateTime(Option<i64>),
    /// A duration in days.
    Duration(f64),
    /// An error value (`#DIV/0!`, `#N/A`, ...).
    Error,
}

/// One non-empty cell, 0-based.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GridCell {
    pub row: u32,
    pub col: u32,
    pub value: Value,
}

/// The non-empty cells of a read, sorted by row, then column.
#[derive(Debug, Default)]
pub(crate) struct Grid {
    pub cells: Vec<GridCell>,
    pub strings: Vec<Box<str>>,
    /// The bytes the grid holds (cells and text).
    pub bytes: usize,
}

impl Grid {
    /// The text of `v`, for [`Value::Text`] and [`Value::Shared`].
    pub(crate) fn text<'g>(&'g self, v: &'g Value) -> Option<&'g str> {
        match v {
            Value::Text(s) => Some(s),
            Value::Shared(i) => self.strings.get(*i as usize).map(AsRef::as_ref),
            _ => None,
        }
    }

    /// The rectangle of the non-empty cells; `None` when there are none.
    pub(crate) fn used(&self) -> Option<Region> {
        let first = self.cells.first()?;
        let last = self.cells.last()?;
        let (mut first_col, mut last_col) = (first.col, first.col);
        for c in &self.cells {
            first_col = first_col.min(c.col);
            last_col = last_col.max(c.col);
        }
        Some(Region {
            first_row: first.row,
            first_col,
            last_row: last.row,
            last_col,
        })
    }
}

/// What a read of a sheet found.
#[derive(Debug)]
pub(crate) enum Outcome {
    Sheet(Grid),
    /// The workbook's sheet names, in order (`operation=listSheets`).
    Names(Vec<String>),
    /// The workbook has no such sheet.
    Missing,
    /// Reserve this many bytes beyond the file, then read again.
    NeedMemory(usize),
}

/// The kind of a workbook, from its first bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// A zip package: `.xlsx`, `.xlsm`.
    Package,
    /// A compound file: `.xls` (or an encrypted package).
    Compound,
}

fn kind(bytes: &[u8]) -> FormatResult<Kind> {
    if bytes.starts_with(b"PK\x03\x04") || bytes.starts_with(b"PK\x05\x06") {
        Ok(Kind::Package)
    } else if bytes.starts_with(&[0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1]) {
        Ok(Kind::Compound)
    } else {
        Err(FormatError::CorruptFooter(
            "not an Excel workbook (.xlsx, .xlsm or .xls)".to_owned(),
        ))
    }
}

pub(super) fn corrupt(why: impl std::fmt::Display) -> FormatError {
    FormatError::CorruptFooter(format!("not a readable Excel workbook: {why}"))
}

/// The buffers checking a package takes: one for the inflated bytes, and
/// the inflater's window.
const PACKAGE_CHECK_BYTES: usize = 256 << 10;

/// The copies of a cell's text that live at once while calamine reads it:
/// its event buffers and strings, which double as they grow.
const CELL_TEXT_COPIES: u64 = 6;

/// A workbook's kind and what opening it takes: worked out once per file,
/// before any read.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Prepared {
    kind: Kind,
    /// What any read holds beyond the cells it keeps.
    fixed: usize,
}

impl Prepared {
    /// The bytes beyond the file [`of`](Self::of) needs.
    ///
    /// # Errors
    /// For bytes that are no workbook.
    pub(crate) fn check_budget(bytes: &[u8]) -> FormatResult<usize> {
        Ok(match kind(bytes)? {
            Kind::Package => PACKAGE_CHECK_BYTES,
            Kind::Compound => xls_cost::own_bytes(bytes.len()),
        })
    }

    /// Checks the workbook in `bytes` ([`zip_guard::check`],
    /// [`xls_cost::opening`]).
    ///
    /// # Errors
    /// As [`read_sheet`].
    pub(crate) fn of(bytes: &[u8]) -> FormatResult<Self> {
        let kind = kind(bytes)?;
        let fixed = match kind {
            Kind::Package => {
                let p = zip_guard::check(bytes)?;
                let cell = p.longest_cell.saturating_mul(CELL_TEXT_COPIES);
                usize::try_from(p.opened.saturating_add(cell)).unwrap_or(usize::MAX)
            }
            Kind::Compound => xls_cost::opening(bytes)?,
        };
        Ok(Self { kind, fixed })
    }

    /// The budget the first read should have, so a small workbook reads in
    /// one pass.
    pub(crate) fn first_budget(&self) -> usize {
        self.fixed.saturating_add(FIRST_CELL_BUDGET)
    }
}

fn xlsx_error(e: XlsxError) -> FormatError {
    match e {
        XlsxError::Password => FormatError::Other(crate::error::unsupported(
            "an encrypted (password-protected) Excel workbook",
        )),
        other => corrupt(other),
    }
}

fn xls_error(e: XlsError) -> FormatError {
    match e {
        XlsError::Password => FormatError::Other(crate::error::unsupported(
            "an encrypted (password-protected) Excel workbook",
        )),
        other => corrupt(other),
    }
}

/// The error of a sheet with more non-empty cells than allowed.
pub(crate) fn too_many_cells(max: usize, what: &str) -> FormatError {
    FormatError::Other(invalid_option(
        "excel",
        "krishiv.excel.maxCells",
        &max.to_string(),
        &format!("{what} holds more cells than that; raise the limit or narrow dataAddress"),
    ))
}

/// The error of a frame of `area` cells, far more than it holds values.
pub(super) fn too_wide_apart(max: usize, area: u64) -> FormatError {
    FormatError::Other(invalid_option(
        "excel",
        "krishiv.excel.maxCells",
        &max.to_string(),
        &format!(
            "the cells to read span {area} cells, most of them empty, and at most {EMPTY_FACTOR} times the limit are read; raise the limit or narrow dataAddress"
        ),
    ))
}

/// What a [`Stop::Limit`] or [`Stop::Outside`] fails the read with.
fn stopped(stop: &Stop, o: &ExcelOptions, sheet: &str) -> FormatError {
    match stop {
        Stop::Outside => corrupt(format!(
            "sheet '{sheet}' has a cell outside the {MAX_ROWS} rows and {MAX_COLUMNS} columns of a sheet"
        )),
        Stop::Limit | Stop::Budget => too_many_cells(o.max_cells, &format!("sheet '{sheet}'")),
    }
}

/// The names of the sheets of the workbook in `bytes`, in workbook order
/// ([`Outcome::Names`]), using at most `budget` bytes beyond the file.
///
/// # Errors
/// As [`read_sheet`].
pub(crate) fn read_names(
    bytes: &[u8],
    p: &Prepared,
    o: &ExcelOptions,
    budget: usize,
) -> FormatResult<Outcome> {
    match p.kind {
        Kind::Package => {
            let fixed = p.fixed;
            if budget < fixed {
                return Ok(Outcome::NeedMemory(fixed));
            }
            let wb = Xlsx::new(Cursor::new(bytes)).map_err(xlsx_error)?;
            Ok(Outcome::Names(wb.sheet_names()))
        }
        // An `.xls` parses its sheets' cells with their names.
        Kind::Compound => match open_compound(bytes, p, o, budget)? {
            Ok(wb) => Ok(Outcome::Names(wb.sheet_names())),
            Err(need) => Ok(Outcome::NeedMemory(need)),
        },
    }
}

/// The `.xls` workbook in `bytes` with its dense ranges within half of
/// `budget` beyond the file; `Err(bytes)` when it needs that budget.
fn open_compound<'b>(
    bytes: &'b [u8],
    p: &Prepared,
    o: &ExcelOptions,
    budget: usize,
) -> FormatResult<Result<Xls<Cursor<&'b [u8]>>, usize>> {
    let fixed = p.fixed;
    if budget < fixed.saturating_add(FIRST_CELL_BUDGET) {
        return Ok(Err(fixed.saturating_add(FIRST_CELL_BUDGET)));
    }
    let room = budget - fixed;
    let dense = (room / 2 / XLS_DENSE_CELL_BYTES).min(o.max_cells);
    match open_xls(bytes, dense) {
        Ok(wb) => Ok(Ok(wb)),
        Err(XlsError::CellLimitExceeded { requested, .. }) => {
            if requested > o.max_cells {
                return Err(too_many_cells(o.max_cells, "the .xls workbook"));
            }
            let need = requested
                .saturating_mul(XLS_DENSE_CELL_BYTES)
                .saturating_mul(2);
            Ok(Err(fixed.saturating_add(need.max(more(room)))))
        }
        Err(e) => Err(xls_error(e)),
    }
}

fn open_xls(bytes: &[u8], max_cells: usize) -> Result<Xls<Cursor<&[u8]>>, XlsError> {
    let mut o = XlsOptions::default();
    o.max_cells = max_cells;
    Xls::new_with_options(Cursor::new(bytes), o)
}

/// The sheet names, refusing a workbook with none: every workbook has a
/// sheet, so the file is damaged and the address is not at fault.
fn some_sheets(names: Vec<String>) -> FormatResult<Vec<String>> {
    if names.is_empty() {
        return Err(corrupt("it has no sheets"));
    }
    Ok(names)
}

/// The sheet `sheet` names, among `names`.
fn resolve(names: &[String], sheet: &Sheet) -> Option<String> {
    match sheet {
        Sheet::Index(i) => names.get(*i).cloned(),
        Sheet::Name(n) => names.iter().find(|s| *s == n).cloned(),
    }
}

/// The local microseconds of an Excel date-time.
fn micros(d: &ExcelDateTime) -> Option<i64> {
    let (y, mo, day, h, mi, s, ms) = d.to_ymd_hms_milli();
    let date = chrono::NaiveDate::from_ymd_opt(i32::from(y), u32::from(mo), u32::from(day))?;
    let days = i64::from(date.num_days_from_ce()) - 719_163;
    Some(
        days * 86_400_000_000
            + (i64::from(h) * 3600 + i64::from(mi) * 60 + i64::from(s)) * 1_000_000
            + i64::from(ms) * 1000,
    )
}

fn date_time(d: &ExcelDateTime) -> Value {
    if d.is_duration() {
        Value::Duration(d.as_f64())
    } else {
        Value::DateTime(micros(d))
    }
}

/// An ISO 8601 date-time cell (`t="d"`) as local microseconds.
fn iso(s: &str) -> Value {
    match krishiv_kernels::text::spark_string_to_timestamp_ntz(s) {
        Some(v) => Value::DateTime(Some(v)),
        None => Value::Text(s.into()),
    }
}

/// Builds a [`Grid`] within a byte budget.
struct Collect<'o> {
    o: &'o ExcelOptions,
    grid: Grid,
    /// Shared strings already kept, by their address in calamine's table.
    shared: HashMap<usize, u32>,
    budget: usize,
}

/// Why a cell was not added.
#[derive(Debug, PartialEq, Eq)]
enum Stop {
    Budget,
    Limit,
    /// A position no sheet has.
    Outside,
}

impl<'o> Collect<'o> {
    fn new(o: &'o ExcelOptions, budget: usize) -> Self {
        Self {
            o,
            grid: Grid::default(),
            shared: HashMap::new(),
            budget,
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<(), Stop> {
        self.grid.bytes = self.grid.bytes.saturating_add(bytes);
        if self.grid.bytes > self.budget {
            return Err(Stop::Budget);
        }
        Ok(())
    }

    fn push(&mut self, row: u32, col: u32, value: Value) -> Result<(), Stop> {
        // calamine checks the positions a file states, and counts on from
        // them for cells without one.
        if row >= MAX_ROWS || col >= MAX_COLUMNS {
            return Err(Stop::Outside);
        }
        if let Some(r) = &self.o.region
            && !r.contains(row, col)
        {
            return Ok(());
        }
        if self.grid.cells.len() >= self.o.max_cells {
            return Err(Stop::Limit);
        }
        let text = match &value {
            Value::Text(s) => s.len(),
            _ => 0,
        };
        // A growing vector holds up to twice its cells, and `finish`'s
        // stable sort takes scratch of up to as many cells again.
        self.charge(3 * CELL_BYTES + text)?;
        self.grid.cells.push(GridCell { row, col, value });
        Ok(())
    }

    fn push_ref(&mut self, row: u32, col: u32, v: DataRef<'_>) -> Result<(), Stop> {
        let value = match v {
            DataRef::Empty => return Ok(()),
            DataRef::SharedString(s) => {
                if self.o.region.is_some_and(|r| !r.contains(row, col)) {
                    return Ok(());
                }
                let key = s.as_ptr() as usize;
                let index = match self.shared.get(&key) {
                    Some(i) => *i,
                    None => {
                        let i = u32::try_from(self.grid.strings.len()).map_err(|_| Stop::Limit)?;
                        self.charge(
                            s.len() + size_of::<Box<str>>() + 2 * size_of::<(usize, u32)>(),
                        )?;
                        self.grid.strings.push(s.into());
                        self.shared.insert(key, i);
                        i
                    }
                };
                Value::Shared(index)
            }
            // Exact: calamine 0.40.0 makes `Int` only from an `.xls`/`.xlsb`
            // RK record's 30-bit value (`xls.rs:1207`, through
            // `formats.rs` `format_excel_i64_ref`); its `.xlsx` reader never
            // calls that, so an `.xlsx` number is always a float.
            DataRef::Int(i) => Value::Number(i as f64),
            DataRef::Float(f) => Value::Number(f),
            DataRef::String(s) | DataRef::DurationIso(s) => Value::Text(s.into()),
            DataRef::Bool(b) => Value::Bool(b),
            DataRef::DateTime(d) => date_time(&d),
            DataRef::DateTimeIso(s) => iso(&s),
            DataRef::Error(_) => Value::Error,
        };
        self.push(row, col, value)
    }

    fn push_data(&mut self, row: u32, col: u32, v: &Data) -> Result<(), Stop> {
        let value = match v {
            Data::Empty => return Ok(()),
            Data::Int(i) => Value::Number(*i as f64),
            Data::Float(f) => Value::Number(*f),
            Data::String(s) | Data::DurationIso(s) => Value::Text(s.as_str().into()),
            Data::Bool(b) => Value::Bool(*b),
            Data::DateTime(d) => date_time(d),
            Data::DateTimeIso(s) => iso(s),
            Data::Error(_) => Value::Error,
        };
        self.push(row, col, value)
    }

    fn finish(mut self) -> Grid {
        // Stable: of two cells at one position the later one is read
        // (`decode.rs`), so their order is kept. Its scratch (at most one
        // cell per cell) is charged in `push`.
        self.grid.cells.sort_by_key(|c| (c.row, c.col));
        self.grid.cells.shrink_to_fit();
        self.grid
    }
}

/// The next budget after a read stopped at `budget`.
fn more(budget: usize) -> usize {
    budget.saturating_mul(2).max(FIRST_CELL_BUDGET)
}

/// Reads the sheet `o` names from the workbook in `bytes` (see the module
/// docs), using at most `budget` bytes beyond the file.
///
/// # Errors
/// `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` for bytes that are no
/// workbook or a broken one; `KRISHIV_UNSUPPORTED_FEATURE` for an encrypted
/// one; `KRISHIV_INVALID_FORMAT_OPTION_VALUE` (`krishiv.excel.maxCells`)
/// for a sheet with more cells than allowed.
pub(crate) fn read_sheet(
    bytes: &[u8],
    p: &Prepared,
    o: &ExcelOptions,
    budget: usize,
) -> FormatResult<Outcome> {
    match p.kind {
        Kind::Package => read_xlsx(bytes, p, o, budget),
        Kind::Compound => read_xls(bytes, p, o, budget),
    }
}

fn read_xlsx(bytes: &[u8], p: &Prepared, o: &ExcelOptions, budget: usize) -> FormatResult<Outcome> {
    let fixed = p.fixed;
    if budget < p.first_budget() {
        return Ok(Outcome::NeedMemory(p.first_budget()));
    }
    let mut wb = Xlsx::new(Cursor::new(bytes)).map_err(xlsx_error)?;
    let Some(name) = resolve(&some_sheets(wb.sheet_names())?, &o.sheet) else {
        return Ok(Outcome::Missing);
    };
    let mut collect = Collect::new(o, budget - fixed);
    let mut cells = wb.worksheet_cells_reader(&name).map_err(xlsx_error)?;
    while let Some(cell) = cells.next_cell().map_err(xlsx_error)? {
        let (row, col) = cell.get_position();
        match collect.push_ref(row, col, cell.get_value().clone()) {
            Ok(()) => {}
            Err(Stop::Budget) => {
                return Ok(Outcome::NeedMemory(
                    fixed.saturating_add(more(budget - fixed)),
                ));
            }
            Err(stop) => return Err(stopped(&stop, o, &name)),
        }
    }
    Ok(Outcome::Sheet(collect.finish()))
}

fn read_xls(bytes: &[u8], p: &Prepared, o: &ExcelOptions, budget: usize) -> FormatResult<Outcome> {
    let mut wb = match open_compound(bytes, p, o, budget)? {
        Ok(wb) => wb,
        Err(need) => return Ok(Outcome::NeedMemory(need)),
    };
    let fixed = p.fixed;
    let room = budget - fixed;
    let Some(name) = resolve(&some_sheets(wb.sheet_names())?, &o.sheet) else {
        return Ok(Outcome::Missing);
    };
    let range = wb.worksheet_range(&name).map_err(xls_error)?;
    drop(wb);
    let Some((row0, col0)) = range.start() else {
        return Ok(Outcome::Sheet(Grid::default()));
    };
    let mut collect = Collect::new(o, room / 2);
    for (r, c, v) in range.used_cells() {
        let (Ok(r), Ok(c)) = (u32::try_from(r), u32::try_from(c)) else {
            continue;
        };
        match collect.push_data(row0.saturating_add(r), col0.saturating_add(c), v) {
            Ok(()) => {}
            Err(Stop::Budget) => return Ok(Outcome::NeedMemory(fixed.saturating_add(more(room)))),
            Err(stop) => return Err(stopped(&stop, o, &name)),
        }
    }
    Ok(Outcome::Sheet(collect.finish()))
}
