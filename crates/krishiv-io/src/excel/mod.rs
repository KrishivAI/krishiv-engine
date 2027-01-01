// SPDX-License-Identifier: Apache-2.0
//! The Excel format: `spark.read.format("excel")` reads `.xlsx`, `.xlsm`
//! (cell values only: macros are never read or run) and `.xls` workbooks
//! with the calamine crate, no Office or LibreOffice involved.
//!
//! A Krishiv extension, not an Apache Spark source: the option names follow
//! the Excel reader of Databricks Runtime 17.1 (`options.rs`), so code
//! written for it runs unchanged; the differences are listed there.
//! Databricks is a trademark of Databricks, Inc.; Krishiv is not affiliated
//! with or endorsed by it. Not splittable: a workbook is read whole by one task.
//! Files carry no schema: inference reads every file and widens the types
//! by column position (`infer.rs`); a user schema is matched by position.
//! Memory: the file's bytes and what calamine and the reader build are
//! reserved from the query's pool before they are held (`workbook.rs`), and a
//! pool without room fails the read (`decode.rs`). What opening a workbook
//! takes is measured on the file first, so a crafted one cannot build more
//! than was reserved (`zip_guard.rs`, `markup.rs`, `xls_cost.rs`).
//! A write (`encode.rs`) makes `.xlsx` only; `.xls` is read only.

mod address;
mod convert;
mod decode;
mod encode;
mod infer;
mod markup;
mod options;
mod workbook;
mod xls_cost;
mod zip_guard;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;

use self::infer::Columns;
use self::options::{ExcelOptions, OPTIONS};
use self::workbook::{Outcome, Prepared, read_sheet};
use crate::error::{FormatError, FormatResult};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, MetadataNeeds, ScanUnit, Splittable,
    UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionSchema};
use crate::request::ScanRequest;
use crate::stats::{FileStatistics, Precision};

/// The Excel format (see the module docs).
#[derive(Debug, Default, Clone, Copy)]
pub struct ExcelFormat;

/// What the reader knows of a file before reading it: its size.
#[derive(Debug)]
pub(crate) struct ExcelMetadata {
    size: u64,
}

impl FileMetadata for ExcelMetadata {
    fn schema(&self) -> SchemaRef {
        Arc::new(arrow_schema::Schema::empty())
    }

    fn statistics(&self) -> FileStatistics {
        FileStatistics {
            bytes: Precision::Exact(self.size),
            ..FileStatistics::default()
        }
    }

    fn heap_size(&self) -> usize {
        size_of::<Self>()
    }
}

/// The bytes of `file`, with their reservation held as long as they are.
async fn whole_file(
    io: &IoContext,
    file: &FileRef,
    held: &mut Option<krishiv_memory::Reservation>,
) -> FormatResult<bytes::Bytes> {
    if file.size == 0 {
        return Err(FormatError::CorruptFooter(
            "an empty file is not an Excel workbook".to_owned(),
        ));
    }
    io.resize_reservation(held, usize::try_from(file.size).unwrap_or(usize::MAX))
        .await
        .map_err(FormatError::Other)?;
    let parts = io
        .get_ranges(file, std::slice::from_ref(&(0..file.size)))
        .await
        .map_err(FormatError::Other)?;
    let bytes = parts.into_iter().next().unwrap_or_default();
    if bytes.len() as u64 != file.size {
        return Err(FormatError::CorruptFooter(
            "a short read of the workbook".to_owned(),
        ));
    }
    Ok(bytes)
}

/// The columns of one file; `None` for a file without the sheet under
/// `ignoreMissingSheet`.
async fn columns_of(
    io: &IoContext,
    file: &FileRef,
    o: &ExcelOptions,
) -> FormatResult<Option<Columns>> {
    let mut held = io.reservation();
    let bytes = whole_file(io, file, &mut held).await?;
    let check = Prepared::check_budget(&bytes)?;
    io.resize_reservation(&mut held, bytes.len().saturating_add(check))
        .await
        .map_err(FormatError::Other)?;
    let prepared = Prepared::of(&bytes)?;
    let mut budget = prepared.first_budget();
    loop {
        io.resize_reservation(&mut held, bytes.len().saturating_add(budget))
            .await
            .map_err(FormatError::Other)?;
        match read_sheet(&bytes, &prepared, o, budget)? {
            Outcome::NeedMemory(n) => budget = n,
            Outcome::Sheet(grid) => {
                // The header names copy their text: reserved before they do.
                let names = Columns::header_bytes(&grid, o)?;
                io.resize_reservation(
                    &mut held,
                    bytes.len().saturating_add(budget).saturating_add(names),
                )
                .await
                .map_err(FormatError::Other)?;
                return Ok(Some(Columns::of(&grid, o)?));
            }
            Outcome::Missing if o.ignore_missing_sheet => return Ok(None),
            Outcome::Missing | Outcome::Names(_) => {
                return Err(FormatError::Other(crate::text::invalid_option(
                    "excel",
                    "dataAddress",
                    &o.sheet.to_string(),
                    "the workbook has no such sheet (set ignoreMissingSheet to skip such files)",
                )));
            }
        }
    }
}

impl FileFormat for ExcelFormat {
    fn name(&self) -> &'static str {
        "excel"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut capabilities = Capabilities::new(Splittable::No);
        capabilities.write = true;
        capabilities
    }

    fn file_suffix(&self, _o: &FormatOptions) -> String {
        ".xlsx".to_owned()
    }

    fn infer_schema<'a>(
        &'a self,
        io: &'a IoContext,
        files: &'a [FileRef],
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        Box::pin(async move {
            let opts = ExcelOptions::new(o).map_err(FormatError::Other)?;
            if opts.list_sheets {
                return Ok(infer::list_schema());
            }
            let mut merged: Option<Columns> = None;
            for file in files {
                let found = columns_of(io, file, &opts)
                    .await
                    .map_err(|e| e.at(&file.display_path()))?;
                match (&mut merged, found) {
                    (_, None) => {}
                    (None, Some(c)) => merged = Some(c),
                    (Some(m), Some(c)) => m.merge(c),
                }
            }
            Ok(merged.unwrap_or_default().schema())
        })
    }

    fn read_metadata<'a>(
        &'a self,
        _io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        Box::pin(std::future::ready(Ok(
            Arc::new(ExcelMetadata { size: file.size }) as Arc<dyn FileMetadata>,
        )))
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        _req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        let any: &dyn std::any::Any = m;
        let m = any
            .downcast_ref::<ExcelMetadata>()
            .ok_or_else(|| FormatError::Corrupt("not Excel metadata".to_owned()))?;
        let mut plan = UnitPlan::default();
        // The whole file belongs to the split that starts it.
        if split.start == 0 {
            plan.owned = 1;
            plan.units.push(ScanUnit {
                index: 0,
                first_row: 0,
                rows: 0,
                bytes: 0..m.size,
            });
        }
        Ok(plan)
    }

    fn open<'a>(
        &'a self,
        io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        Box::pin(async move {
            let any: Arc<dyn std::any::Any + Send + Sync> = m;
            let m = any
                .downcast::<ExcelMetadata>()
                .map_err(|_| FormatError::Corrupt("not Excel metadata".to_owned()))?;
            let d = decode::ExcelDecoder::new(m.size, &units, req, o, io.reservation())?;
            Ok(Box::new(d) as Box<dyn Decoder>)
        })
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        let encoder = encode::ExcelEncoder::new(&schema, o)
            .map(|encoder| Box::new(encoder) as Box<dyn Encoder>);
        Box::pin(std::future::ready(encoder))
    }

    fn check_write(&self, schema: &SchemaRef, o: &FormatOptions) -> FormatResult<()> {
        encode::check(schema, o)
    }
}
