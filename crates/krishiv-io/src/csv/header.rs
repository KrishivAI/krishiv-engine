// SPDX-License-Identifier: Apache-2.0
//! What a file's first record says about its columns, for reads whose files
//! may have different ones: columns by header name
//! ([`crate::FormatOptions::with_columns_by_header`]) and the failure at a
//! column the table schema does not have
//! ([`crate::FormatOptions::with_unknown_fields_error`]).
//!
//! With rescued data ([`crate::FormatOptions::with_rescued_data`]) columns are
//! found by name too, as an unknown one is rescued under its name.
//!
//! Names are the ones schema inference gives (`infer.rs`, `column_names`), so
//! an unknown one is a column that inferring this file adds. Spark infers the
//! names from one file only: a caller that evolves a schema infers each file.

use krishiv_common::error::KrishivUnknownFieldInRecord;
use krishiv_common::names::{NameRule, quote_if_needed};

use super::infer::column_names;
use super::options::CsvOptions;
use super::tokenizer::Token;
use crate::error::{FormatError, FormatResult};
use crate::options::FormatOptions;
use crate::request::ScanRequest;

/// How a scan uses its files' first record.
pub(super) struct FirstRecord {
    /// Columns are found by their header name.
    pub(super) by_name: bool,
    /// A column outside the schema fails the read.
    refuse_unknown: bool,
    /// Columns that are not read from the file, so not new ones.
    other: Vec<String>,
    case_sensitive: bool,
}

impl FirstRecord {
    pub(super) fn new(
        o: &FormatOptions,
        opts: &CsvOptions,
        req: &ScanRequest,
        case_sensitive: bool,
    ) -> Self {
        let mut other: Vec<String> = req.partition_columns.clone();
        other.push(opts.corrupt_column.clone());
        other.extend(o.rescued_data().map(|r| r.column().to_owned()));
        Self {
            by_name: opts.header && (o.columns_by_header() || o.rescued_data().is_some()),
            refuse_unknown: o.unknown_fields_error(),
            other,
            case_sensitive,
        }
    }

    /// Whether the read needs the first record even of a split that starts
    /// after it.
    pub(super) fn needed(&self) -> bool {
        self.by_name || self.refuse_unknown
    }

    fn same(&self, a: &str, b: &str) -> bool {
        a == b || (!self.case_sensitive && a.to_lowercase() == b.to_lowercase())
    }

    /// `KRISHIV_UNKNOWN_FIELD_IN_RECORD` for the first column of the file that
    /// is not one of `data`, the table's data columns. Without a header,
    /// columns have positions and no names, so only one after the last is new.
    pub(super) fn check(
        &self,
        o: &CsvOptions,
        first: &[Token],
        data: &[String],
    ) -> FormatResult<()> {
        if !self.refuse_unknown {
            return Ok(());
        }
        let names = column_names(o, first);
        let unknown = if o.header {
            names
                .iter()
                .find(|n| !data.iter().chain(&self.other).any(|d| self.same(d, n)))
        } else {
            names.get(data.len())
        };
        match unknown {
            None => Ok(()),
            Some(n) => Err(FormatError::Other(
                KrishivUnknownFieldInRecord {
                    field: quote_if_needed(n, NameRule::Spark4).into_owned(),
                }
                .into(),
            )),
        }
    }

    /// Whether `name` is a column that is known and not read from the file.
    pub(super) fn is_other(&self, name: &str) -> bool {
        self.other.iter().any(|o| self.same(o, name))
    }

    /// Where each of `data` is in the file, by its header.
    pub(super) fn positions(
        &self,
        o: &CsvOptions,
        header: &[Token],
        data: &[String],
    ) -> Vec<Option<usize>> {
        let names = column_names(o, header);
        data.iter()
            .map(|d| {
                // The exact name first: a header may have both `a` and `A`.
                names
                    .iter()
                    .position(|n| n == d)
                    .or_else(|| names.iter().position(|n| self.same(d, n)))
            })
            .collect()
    }
}
