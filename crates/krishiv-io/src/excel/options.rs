// SPDX-License-Identifier: Apache-2.0
//! The options of the Excel format and the parsed [`ExcelOptions`] the
//! reader uses.
//!
//! The names follow the Excel reader of Databricks Runtime 17.1 (see the
//! module docs of [`super`]), as its documentation lists them:
//! <https://docs.databricks.com/aws/en/query/formats/excel> (last updated
//! 2026-09-11) and the Excel table of
//! <https://docs.databricks.com/aws/en/spark/api-options> (last updated
//! 2026-12-10), both read on 2026-12-14: `dataAddress`, `headerRows`, `operation`,
//! `ignoreMissingSheet`, `includePhoneticRuns`, `dateFormat`,
//! `timestampNTZFormat`. Krishiv extensions: `headerRows` above 1 (the
//! header cells of a column joined with `_`), `sheetIndex` (a sheet by
//! position when `dataAddress` names none), `krishiv.excel.maxCells`, and
//! `timeZone` for `TIMESTAMP` columns. Differences: `includePhoneticRuns=true`
//! is refused; type inference and value conversion follow `infer.rs` and
//! `convert.rs`, which that reader does not document.

use std::sync::LazyLock;

use crate::error::{Result, unsupported};
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};
use crate::text::invalid_option;

use super::address::{DataAddress, Region};

/// The most rows an Excel sheet holds (`.xlsx`; `.xls` holds 65,536).
pub(crate) const MAX_ROWS: u32 = 1_048_576;

/// The most columns an Excel sheet holds (`XFD`; `.xls` holds 256).
pub(crate) const MAX_COLUMNS: u32 = 16_384;

/// The default of `krishiv.excel.maxCells`.
pub(crate) const DEFAULT_MAX_CELLS: i64 = 10_000_000;

const OPERATIONS: &[&str] = &["readSheet", "listSheets"];

fn flag(name: &'static str, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::Bool,
        default: OptionDefault::Bool(false),
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

fn string(name: &'static str, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::String,
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

static SPECS: LazyLock<Vec<OptionSpec>> = LazyLock::new(|| {
    vec![
        string(
            "dataAddress",
            "The cells to read: `Sheet1!B3:F200` (a range of a sheet), `B3:F200` (a range of the first sheet) or `Sheet1` (the used cells of a sheet). A sheet name with `!` or `'` is quoted as `'It''s'`. Unset: the used cells of the first sheet.",
        ),
        OptionSpec {
            name: "headerRows",
            kind: OptionKind::Int {
                min: 0,
                max: i64::from(MAX_ROWS),
            },
            default: OptionDefault::Int(0),
            conf_fallback: None,
            metadata_key: false,
            doc: "How many leading rows of the data hold the column names: 0 (names `_c1`, `_c2`, ...) or 1. More than 1 is a Krishiv extension: each column's header cells are joined with `_`.",
        },
        OptionSpec {
            name: "sheetIndex",
            kind: OptionKind::Int {
                min: 0,
                max: i64::from(u16::MAX),
            },
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: false,
            doc: "Krishiv extension: the sheet to read by its position in the workbook, from 0, when `dataAddress` names no sheet.",
        },
        OptionSpec {
            name: "operation",
            kind: OptionKind::Enum(OPERATIONS),
            default: OptionDefault::Str("readSheet"),
            conf_fallback: None,
            metadata_key: false,
            doc: "readSheet (the default) reads cells; listSheets reads one row per sheet: sheetIndex BIGINT, sheetName STRING.",
        },
        flag(
            "ignoreMissingSheet",
            "Read no rows from a file without the sheet `dataAddress` or `sheetIndex` names, instead of failing.",
        ),
        flag(
            "includePhoneticRuns",
            "Only false (the default) is supported: phonetic runs are not read.",
        ),
        string(
            "dateFormat",
            "The pattern of DATE values held as text (default: Spark's date grammar).",
        ),
        string(
            "timestampNTZFormat",
            "The pattern of TIMESTAMP_NTZ values held as text (default: Spark's timestamp grammar).",
        ),
        OptionSpec {
            name: "timeZone",
            kind: OptionKind::String,
            default: OptionDefault::Str("UTC"),
            conf_fallback: Some("spark.sql.session.timeZone"),
            metadata_key: false,
            doc: "The time zone a TIMESTAMP column reads Excel's zone-less date-times in.",
        },
        OptionSpec {
            name: "krishiv.excel.maxCells",
            kind: OptionKind::Int {
                min: 1,
                max: i64::MAX,
            },
            default: OptionDefault::Int(DEFAULT_MAX_CELLS),
            conf_fallback: None,
            metadata_key: false,
            doc: "The most non-empty cells read from one sheet; a larger sheet fails the read instead of using the memory. For .xls the limit counts the rectangles around the used cells of every sheet of the workbook, values and formulas apart and empty cells included, since all of them are read at once. A read may span at most 100 times as many cells when empty ones are counted.",
        },
    ]
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "excel",
    options: SPECS.as_slice(),
});

/// Which sheet a read takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Sheet {
    /// By position, from 0 (the first sheet when nothing is named).
    Index(usize),
    /// By name, as the workbook spells it.
    Name(String),
}

impl std::fmt::Display for Sheet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Index(i) => write!(f, "sheet {i}"),
            Self::Name(n) => write!(f, "sheet '{n}'"),
        }
    }
}

/// The parsed options of a read.
#[derive(Debug, Clone)]
pub(crate) struct ExcelOptions {
    pub sheet: Sheet,
    /// The cells to read; `None`: the sheet's used cells.
    pub region: Option<Region>,
    pub header_rows: u32,
    pub list_sheets: bool,
    pub ignore_missing_sheet: bool,
    pub max_cells: usize,
}

impl ExcelOptions {
    /// The options of a read.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a `dataAddress` that does
    /// not parse, or one naming a sheet with `sheetIndex` set;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for `includePhoneticRuns=true`.
    pub(crate) fn new(o: &FormatOptions) -> Result<Self> {
        if o.bool("includePhoneticRuns") == Some(true) {
            return Err(unsupported(
                "the Excel option includePhoneticRuns=true (phonetic runs are not read)",
            ));
        }
        let address = match o.str("dataAddress") {
            Some(text) => DataAddress::parse(text)
                .map_err(|why| invalid_option("excel", "dataAddress", text, &why))?,
            None => DataAddress::default(),
        };
        let index = o.int("sheetIndex").map(|i| usize::try_from(i).unwrap_or(0));
        let sheet = match (address.sheet, index) {
            (Some(name), Some(i)) => {
                return Err(invalid_option(
                    "excel",
                    "sheetIndex",
                    &i.to_string(),
                    &format!("dataAddress already names the sheet '{name}'"),
                ));
            }
            (Some(name), None) => Sheet::Name(name),
            (None, i) => Sheet::Index(i.unwrap_or(0)),
        };
        let header_rows = o
            .int("headerRows")
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0);
        Ok(Self {
            sheet,
            region: address.region,
            header_rows,
            list_sheets: o.str("operation") == Some("listSheets"),
            ignore_missing_sheet: o.bool("ignoreMissingSheet").unwrap_or(false),
            max_cells: o
                .int("krishiv.excel.maxCells")
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(usize::MAX),
        })
    }
}
