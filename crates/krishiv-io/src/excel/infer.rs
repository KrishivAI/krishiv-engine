// SPDX-License-Identifier: Apache-2.0
//! The frame of a read (which rows and columns are data), its column names
//! from the header rows, and the column types inferred from the cells.
//!
//! **Frame.** With a range in `dataAddress`, the columns are the range's and
//! the rows run from its first row to the last row in it holding a value.
//! Without one, the frame is the rectangle of the sheet's non-empty cells.
//! Empty rows inside the frame read as rows of NULLs; merged cells hold
//! their value in the top-left cell only, the others read NULL.
//!
//! **Names.** The first `headerRows` rows of the frame name the columns:
//! one header row gives a column the text of its cell; more (a Krishiv
//! extension) join the column's non-empty header cells with `_`. A column
//! without a name is `_c<n>` (1-based); a name that
//! repeats (case-insensitively) gets its column's number appended.
//!
//! **Types.** Over the data rows, per column: numbers that are all whole
//! read `INT` (within 32 bits) or `BIGINT`, other numbers `DOUBLE`; booleans
//! `BOOLEAN`; date-times at midnight `DATE`, others `TIMESTAMP_NTZ` (Excel
//! keeps no time zone); text `STRING`, so numbers stored as text stay
//! text; error cells (`#N/A`) count as empty. Integers widen to `DOUBLE`,
//! `DATE` to `TIMESTAMP_NTZ`; any other mix, durations, and columns with
//! no value are `STRING`.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use super::convert::display;
use super::options::ExcelOptions;
use super::workbook::{Grid, Value, too_wide_apart};
use crate::error::FormatResult;

/// How many cells, empty ones included, a frame may hold for each one
/// `krishiv.excel.maxCells` allows.
pub(crate) const EMPTY_FACTOR: u64 = 100;

/// The data rectangle of a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Frame {
    pub first_row: u32,
    /// One past the last row.
    pub end_row: u32,
    pub first_col: u32,
    pub width: u32,
}

impl Frame {
    /// The frame of `grid` read with `o` (see the module docs).
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` (`krishiv.excel.maxCells`) when
    /// the frame holds more than [`EMPTY_FACTOR`] times that many cells: two
    /// cells far apart would otherwise read as billions of NULLs.
    pub(crate) fn of(grid: &Grid, o: &ExcelOptions) -> FormatResult<Self> {
        let frame = Self::unchecked(grid, o);
        let area = u64::from(frame.end_row - frame.first_row) * u64::from(frame.width);
        if area > (o.max_cells as u64).saturating_mul(EMPTY_FACTOR) {
            return Err(too_wide_apart(o.max_cells, area));
        }
        Ok(frame)
    }

    fn unchecked(grid: &Grid, o: &ExcelOptions) -> Self {
        match (&o.region, grid.used()) {
            (Some(r), used) => Self {
                first_row: r.first_row,
                end_row: used.map_or(r.first_row, |u| u.last_row + 1),
                first_col: r.first_col,
                width: r.width(),
            },
            (None, Some(u)) => Self {
                first_row: u.first_row,
                end_row: u.last_row + 1,
                first_col: u.first_col,
                width: u.width(),
            },
            (None, None) => Self::default(),
        }
    }

    /// The first data row, after `header_rows`.
    pub(crate) fn data_start(&self, header_rows: u32) -> u32 {
        self.first_row
            .saturating_add(header_rows)
            .min(self.end_row.max(self.first_row))
    }

    /// The column's position in the frame, if `col` is inside it.
    pub(crate) fn position(&self, col: u32) -> Option<usize> {
        col.checked_sub(self.first_col)
            .filter(|p| *p < self.width)
            .map(|p| p as usize)
    }
}

/// An inferred column type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum T {
    Null,
    Bool,
    Int,
    Long,
    Double,
    Date,
    TimestampNtz,
    Str,
}

/// The widest of two types (see the module docs).
pub(crate) fn merge(a: T, b: T) -> T {
    use T::{Bool, Date, Double, Int, Long, Null, Str, TimestampNtz};
    match (a, b) {
        (x, y) if x == y => x,
        (Null, x) | (x, Null) => x,
        (Int, Long) | (Long, Int) => Long,
        (Int | Long, Double) | (Double, Int | Long) => Double,
        (Date, TimestampNtz) | (TimestampNtz, Date) => TimestampNtz,
        (Bool | Int | Long | Double | Date | TimestampNtz | Str, _) => Str,
    }
}

/// The type one value suggests.
fn type_of(v: &Value) -> T {
    match v {
        Value::Number(x) => {
            if x.fract() != 0.0 || !x.is_finite() {
                T::Double
            } else if (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(x) {
                T::Int
            } else if (-9.223_372_036_854_775e18..9.223_372_036_854_775e18).contains(x) {
                T::Long
            } else {
                T::Double
            }
        }
        Value::Text(_) | Value::Shared(_) | Value::Duration(_) => T::Str,
        Value::Bool(_) => T::Bool,
        Value::DateTime(Some(m)) if m.rem_euclid(86_400_000_000) == 0 => T::Date,
        Value::DateTime(Some(_)) => T::TimestampNtz,
        Value::DateTime(None) | Value::Error => T::Null,
    }
}

/// The Arrow type of an inferred column.
pub(crate) fn arrow_type(t: T) -> DataType {
    match t {
        T::Bool => DataType::Boolean,
        T::Int => DataType::Int32,
        T::Long => DataType::Int64,
        T::Double => DataType::Float64,
        T::Date => DataType::Date32,
        T::TimestampNtz => DataType::Timestamp(TimeUnit::Microsecond, None),
        T::Null | T::Str => DataType::Utf8View,
    }
}

/// The columns of one file: names and inferred types.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Columns {
    pub names: Vec<String>,
    pub types: Vec<T>,
}

/// The most bytes [`display`] gives a cell that is not text (a number,
/// a date and time, a duration).
const SHORT_TEXT: usize = 64;

impl Columns {
    /// What [`Columns::of`] allocates for the header names of `grid`: each
    /// header cell's text, copied once into its part and once more when the
    /// parts are joined. Measured without copying anything: a shared string
    /// is held once by the grid but copied for every header cell that shows
    /// it, so the caller reserves this first.
    ///
    /// # Errors
    /// As [`Frame::of`].
    pub(crate) fn header_bytes(grid: &Grid, o: &ExcelOptions) -> FormatResult<usize> {
        let frame = Frame::of(grid, o)?;
        let start = frame.data_start(o.header_rows);
        Ok(grid
            .cells
            .iter()
            .filter(|c| c.row >= frame.first_row && c.row < start.min(frame.end_row))
            .filter(|c| frame.position(c.col).is_some())
            .map(|c| {
                grid.text(&c.value)
                    .map_or(SHORT_TEXT, str::len)
                    .saturating_mul(2)
            })
            .fold(0, usize::saturating_add))
    }

    /// The columns of `grid` read with `o`; [`Columns::header_bytes`] is
    /// what its names take.
    ///
    /// # Errors
    /// As [`Frame::of`].
    pub(crate) fn of(grid: &Grid, o: &ExcelOptions) -> FormatResult<Self> {
        let frame = Frame::of(grid, o)?;
        let width = frame.width as usize;
        let start = frame.data_start(o.header_rows);
        let mut parts: Vec<Vec<String>> = vec![Vec::new(); width];
        let mut types = vec![T::Null; width];
        for c in &grid.cells {
            let Some(p) = frame.position(c.col) else {
                continue;
            };
            if c.row < frame.first_row || c.row >= frame.end_row {
                continue;
            }
            if c.row < start {
                if let Some(text) = display(grid, &c.value).filter(|t| !t.is_empty()) {
                    parts[p].push(text);
                }
            } else {
                types[p] = merge(types[p], type_of(&c.value));
            }
        }
        let names = parts
            .into_iter()
            .enumerate()
            .map(|(i, p)| {
                if p.is_empty() {
                    format!("_c{}", i + 1)
                } else {
                    p.join("_")
                }
            })
            .collect();
        Ok(Self {
            names: dedupe(names),
            types,
        })
    }

    /// Adds the columns of another file: types widen by position, names
    /// come from the first file that has the column.
    pub(crate) fn merge(&mut self, other: Self) {
        for (i, t) in other.types.into_iter().enumerate() {
            match self.types.get_mut(i) {
                Some(mine) => *mine = merge(*mine, t),
                None => self.types.push(t),
            }
        }
        if other.names.len() > self.names.len() {
            let extra = other.names[self.names.len()..].to_vec();
            self.names.extend(extra);
            self.names = dedupe(std::mem::take(&mut self.names));
        }
    }

    /// The schema of the columns.
    pub(crate) fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(
            self.names
                .iter()
                .zip(&self.types)
                .map(|(n, t)| Field::new(n, arrow_type(*t), true))
                .collect::<Vec<_>>(),
        ))
    }
}

/// `names` with each repeated name (case-insensitively) followed by its
/// column's number; a number that makes another column's name is followed by
/// `_2`, `_3`, ... until the name is free.
fn dedupe(names: Vec<String>) -> Vec<String> {
    use std::collections::{HashMap, HashSet};
    let lower: Vec<String> = names.iter().map(|n| n.to_lowercase()).collect();
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for l in &lower {
        *counts.entry(l.as_str()).or_default() += 1;
    }
    let repeated = |i: usize| counts.get(lower[i].as_str()).copied().unwrap_or(0) > 1;
    // Names kept as they are first, so a generated one never takes them.
    let mut taken: HashSet<String> = (0..names.len())
        .filter(|&i| !repeated(i))
        .map(|i| lower[i].clone())
        .collect();
    let mut out = Vec::with_capacity(names.len());
    for (i, n) in names.into_iter().enumerate() {
        if !repeated(i) {
            out.push(n);
            continue;
        }
        let base = format!("{n}{}", i + 1);
        let mut name = base.clone();
        let mut k = 1;
        while taken.contains(&name.to_lowercase()) {
            k += 1;
            name = format!("{base}_{k}");
        }
        taken.insert(name.to_lowercase());
        out.push(name);
    }
    out
}

/// The schema of `operation=listSheets`.
pub(crate) fn list_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("sheetIndex", DataType::Int64, false),
        Field::new("sheetName", DataType::Utf8View, false),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn widening() {
        assert_eq!(merge(T::Int, T::Long), T::Long);
        assert_eq!(merge(T::Long, T::Double), T::Double);
        assert_eq!(merge(T::Null, T::Bool), T::Bool);
        assert_eq!(merge(T::Date, T::TimestampNtz), T::TimestampNtz);
        assert_eq!(merge(T::Int, T::Str), T::Str);
        assert_eq!(merge(T::Bool, T::Int), T::Str);
        assert_eq!(merge(T::Date, T::Double), T::Str);
    }

    #[test]
    fn value_types() {
        assert_eq!(type_of(&Value::Number(3.0)), T::Int);
        assert_eq!(type_of(&Value::Number(3e10)), T::Long);
        assert_eq!(type_of(&Value::Number(1e19)), T::Double);
        assert_eq!(type_of(&Value::Number(0.5)), T::Double);
        assert_eq!(type_of(&Value::DateTime(Some(86_400_000_000))), T::Date);
        assert_eq!(type_of(&Value::DateTime(Some(-86_400_000_000))), T::Date);
        assert_eq!(type_of(&Value::DateTime(Some(1))), T::TimestampNtz);
        assert_eq!(type_of(&Value::Error), T::Null);
    }

    #[test]
    fn duplicate_names() {
        assert_eq!(
            dedupe(vec!["a".into(), "A".into(), "b".into()]),
            ["a1", "A2", "b"]
        );
    }

    #[test]
    fn generated_names_do_not_take_other_names() {
        assert_eq!(
            dedupe(vec!["a".into(), "a".into(), "a1".into()]),
            ["a1_2", "a2", "a1"]
        );
        assert_eq!(
            dedupe(vec!["a".into(), "A".into(), "a1".into(), "a1_2".into()]),
            ["a1_3", "A2", "a1", "a1_2"]
        );
        // Merging the names of a wider file dedupes again: still distinct.
        let mut c = Columns {
            names: vec!["x".into(), "x2".into()],
            types: vec![T::Int, T::Int],
        };
        c.merge(Columns {
            names: vec!["x".into(), "x2".into(), "x".into()],
            types: vec![T::Int, T::Int, T::Int],
        });
        let lower: std::collections::HashSet<String> =
            c.names.iter().map(|n| n.to_lowercase()).collect();
        assert_eq!(lower.len(), 3, "{:?}", c.names);
        assert_eq!(c.names, ["x1", "x2", "x3"]);
    }
}
