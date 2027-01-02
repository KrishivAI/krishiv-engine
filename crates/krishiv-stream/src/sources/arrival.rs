// SPDX-License-Identifier: Apache-2.0
//! `krishiv.fileSource.dedupKeys` and `krishiv.fileSource.dedupWindow`: rows of a file source are dropped when a row
//! with the same key arrived less than the window before them (`crate::dedup::arrival` drops them).
//!
//! The time that counts is the arrival time: when the source selected the files, by its own clock, never earlier than
//! the arrival time of the batch before. It is written into the log entry of the batch
//! ([`super::source_log::SourceLogEntry::arrival_us`]) and read from there when an epoch is replayed, so a replay
//! drops the same rows. All rows of an epoch arrive together, at the arrival time of the epoch's last batch.
//!
//! The rows carry it in one more column, [`ARRIVAL_COLUMN`], which the deduplication removes.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;

use crate::dedup::DedupKeyPart;

use super::file::invalid_for;
use super::time_string_ms;

/// The option that names the key columns, separated by commas.
pub const DEDUP_KEYS: &str = "krishiv.fileSource.dedupKeys";
/// The option that says how long a key is remembered after its first row arrived.
pub const DEDUP_WINDOW: &str = "krishiv.fileSource.dedupWindow";
/// The column that carries the arrival time from the source to the deduplication.
pub const ARRIVAL_COLUMN: &str = "_krishiv_arrival";

/// The deduplication by key that the options ask for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupOptions {
    /// The key columns, as they are written in the option.
    pub keys: Vec<String>,
    /// How long a key is remembered after its first row arrived, in microseconds; above zero.
    pub window_us: i64,
}

/// Whether `name` is one of the two options, which are not options of the file format.
pub(super) fn is_option(name: &str) -> bool {
    [DEDUP_KEYS, DEDUP_WINDOW]
        .iter()
        .any(|option| option.eq_ignore_ascii_case(name))
}

/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when only one of the two options is there, for an empty or repeated key name
/// and for a window that is not a duration above zero.
pub(super) fn parse_options(
    format: &str,
    options: &BTreeMap<String, String>,
) -> Result<Option<DedupOptions>> {
    let get = |name: &str| {
        let mut found = options.iter().rev();
        found
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    };
    let (names, window) = match (get(DEDUP_KEYS), get(DEDUP_WINDOW)) {
        (None, None) => return Ok(None),
        (Some(names), Some(window)) => (names, window),
        (Some(names), None) => {
            let reason = format!("it needs '{DEDUP_WINDOW}' as well");
            return Err(invalid_for(format, DEDUP_KEYS, names, &reason));
        }
        (None, Some(window)) => {
            let reason = format!("it needs '{DEDUP_KEYS}' as well");
            return Err(invalid_for(format, DEDUP_WINDOW, window, &reason));
        }
    };
    let keys: Vec<String> = names.split(',').map(|k| k.trim().to_owned()).collect();
    if keys.iter().any(String::is_empty) {
        let reason = "it must be column names separated by commas";
        return Err(invalid_for(format, DEDUP_KEYS, names, reason));
    }
    if let Some(twice) = (1..keys.len()).find(|&i| keys[..i].contains(&keys[i])) {
        let reason = format!("it names the column '{}' twice", keys[twice]);
        return Err(invalid_for(format, DEDUP_KEYS, names, &reason));
    }
    let window_us = time_string_ms(window)
        .ok()
        .and_then(|ms| ms.checked_mul(1000))
        .filter(|us| *us > 0)
        .ok_or_else(|| {
            let reason = "it must be a duration of at least 1 ms, such as '1h'";
            invalid_for(format, DEDUP_WINDOW, window, reason)
        })?;
    Ok(Some(DedupOptions { keys, window_us }))
}

impl DedupOptions {
    /// The key columns in `schema`, the schema of the rows. Only whole columns can be keys, no fields of a struct.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a name that is no column, that fits more than one, or that is the
    /// same column as another name, and for a column whose type has no Spark type.
    pub fn key_parts(
        &self,
        format: &str,
        schema: &Schema,
        case_sensitive: bool,
    ) -> Result<Vec<DedupKeyPart>> {
        let refuse = |reason: &str| invalid_for(format, DEDUP_KEYS, &self.keys.join(","), reason);
        let mut parts: Vec<DedupKeyPart> = Vec::with_capacity(self.keys.len());
        for key in &self.keys {
            let same = |name: &str| match case_sensitive {
                true => name == key,
                false => name.to_lowercase() == key.to_lowercase(),
            };
            let columns = schema.fields().iter().enumerate();
            let mut found = columns.filter(|(_, f)| f.name() != ARRIVAL_COLUMN && same(f.name()));
            let (ordinal, field) = match (found.next(), found.next()) {
                (Some(column), None) => column,
                (None, _) => return Err(refuse(&format!("the data has no column '{key}'"))),
                (Some(_), Some(_)) => {
                    return Err(refuse(&format!(
                        "the data has more than one column '{key}'"
                    )));
                }
            };
            if parts.iter().any(|part| part.ordinal == ordinal) {
                return Err(refuse(&format!("it names the column '{key}' twice")));
            }
            let data_type = krishiv_types::DataType::from_arrow_field(field)
                .map_err(|e| refuse(&format!("the column '{key}' cannot be a key: {e}")))?;
            parts.push(DedupKeyPart {
                ordinal,
                field: None,
                data_type,
            });
        }
        Ok(parts)
    }
}

fn arrival_field() -> Field {
    let time = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Field::new(ARRIVAL_COLUMN, time, false)
}

/// `schema` with the arrival time as its last column.
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when the data has a column of that name, in any case.
pub(super) fn with_arrival(format: &str, schema: &SchemaRef, keys: &[String]) -> Result<SchemaRef> {
    let mut fields = schema.fields().iter();
    if fields.any(|f| f.name().eq_ignore_ascii_case(ARRIVAL_COLUMN)) {
        let reason = format!("the data has a column '{ARRIVAL_COLUMN}', which it needs itself");
        return Err(invalid_for(format, DEDUP_KEYS, &keys.join(","), &reason));
    }
    Ok(append_field(schema))
}

fn append_field(schema: &SchemaRef) -> SchemaRef {
    let fields = schema.fields().iter().cloned();
    let fields: Vec<_> = fields.chain([Arc::new(arrival_field())]).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The rows of `batch`, all of them arrived at `arrival_us`.
///
/// # Errors
/// An internal error for a batch with weights, which no file has.
pub(super) fn stamp(batch: &Batch, arrival_us: i64) -> Result<Batch> {
    if !batch.is_unweighted() {
        return Err(internal("a file gave rows with weights".to_owned()));
    }
    let data = batch.data();
    let times = TimestampMicrosecondArray::from_value(arrival_us, data.num_rows());
    let times: ArrayRef = Arc::new(times.with_timezone("UTC"));
    let columns = data.columns().iter().cloned().chain([times]).collect();
    RecordBatch::try_new(append_field(&data.schema()), columns)
        .map(Batch::new)
        .map_err(|e| internal(format!("the arrival time of a file's rows: {e}")))
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}
