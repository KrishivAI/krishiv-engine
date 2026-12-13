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
//! itself. A read that would pass it stops with [`Outcome::NeedMemory`],
//! saying how much to reserve before trying again; nothing it built is
//! kept.

use std::collections::HashMap;
use std::io::Cursor;

use chrono::Datelike;

use calamine::{Data, DataRef, ExcelDateTime, Reader, Xls, XlsError, XlsOptions, Xlsx, XlsxError};

use super::address::Region;
use super::options::{ExcelOptions, Sheet};
use super::zip_guard;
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

/// A workbook's kind and, for a package, its checked parts: worked out
/// once per file, before any read.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Prepared {
    kind: Kind,
    package: zip_guard::Package,
    file: usize,
}

impl Prepared {
    /// Checks the workbook in `bytes` (for a package, [`zip_guard::check`]).
    ///
    /// # Errors
    /// As [`read_sheet`].
    pub(crate) fn of(bytes: &[u8]) -> FormatResult<Self> {
        let kind = kind(bytes)?;
        let package = match kind {
            Kind::Package => zip_guard::check(bytes)?,
            Kind::Compound => zip_guard::Package::default(),
        };
        Ok(Self {
            kind,
            package,
            file: bytes.len(),
        })
    }

    /// What any read holds beyond its cells: for a package calamine's copy
    /// of its whole parts and the strings kept from them; for an `.xls`
    /// calamine's copy of the workbook stream and its parsed cells.
    fn fixed(&self) -> usize {
        match self.kind {
            Kind::Package => {
                usize::try_from(self.package.whole_parts.saturating_mul(2)).unwrap_or(usize::MAX)
            }
            Kind::Compound => self.file.saturating_mul(2),
        }
    }

    /// The budget the first read should have, so a small workbook reads in
    /// one pass.
    pub(crate) fn first_budget(&self) -> usize {
        self.fixed().saturating_add(FIRST_CELL_BUDGET)
    }
}

fn xlsx_error(e: XlsxError) -> FormatError {
    match e {
        XlsxError::Password => FormatError::Other(crate::error::unsupported(
            "an encrypted (password-protected) Excel workbook",
        )),
        other => FormatError::CorruptFooter(format!("not a readable Excel workbook: {other}")),
    }
}

fn xls_error(e: XlsError) -> FormatError {
    match e {
        XlsError::Password => FormatError::Other(crate::error::unsupported(
            "an encrypted (password-protected) Excel workbook",
        )),
        other => FormatError::CorruptFooter(format!("not a readable Excel workbook: {other}")),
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
            let fixed = p.fixed();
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
    let fixed = p.fixed();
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
enum Stop {
    Budget,
    Limit,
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
        // A growing vector holds up to twice its cells.
        self.charge(2 * CELL_BYTES + text)?;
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
    let fixed = p.fixed();
    if budget < p.first_budget() {
        return Ok(Outcome::NeedMemory(p.first_budget()));
    }
    let mut wb = Xlsx::new(Cursor::new(bytes)).map_err(xlsx_error)?;
    let Some(name) = resolve(&wb.sheet_names(), &o.sheet) else {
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
            Err(Stop::Limit) => {
                return Err(too_many_cells(o.max_cells, &format!("sheet '{name}'")));
            }
        }
    }
    Ok(Outcome::Sheet(collect.finish()))
}

fn read_xls(bytes: &[u8], p: &Prepared, o: &ExcelOptions, budget: usize) -> FormatResult<Outcome> {
    let mut wb = match open_compound(bytes, p, o, budget)? {
        Ok(wb) => wb,
        Err(need) => return Ok(Outcome::NeedMemory(need)),
    };
    let fixed = p.fixed();
    let room = budget - fixed;
    let Some(name) = resolve(&wb.sheet_names(), &o.sheet) else {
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
        match collect.push_data(row0 + r, col0 + c, v) {
            Ok(()) => {}
            Err(Stop::Budget) => return Ok(Outcome::NeedMemory(fixed.saturating_add(more(room)))),
            Err(Stop::Limit) => {
                return Err(too_many_cells(o.max_cells, &format!("sheet '{name}'")));
            }
        }
    }
    Ok(Outcome::Sheet(collect.finish()))
}
