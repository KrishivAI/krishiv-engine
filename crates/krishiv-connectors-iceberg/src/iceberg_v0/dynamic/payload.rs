// SPDX-License-Identifier: Apache-2.0
//! Rows that bring their own schema: a payload column read as the type that the schema column names.
//!
//! Both columns are data that anyone who writes the topic controls. A schema is therefore limited
//! before it is parsed or read ([`MAX_SCHEMA_BYTES`], [`MAX_SCHEMA_DEPTH`], the sink's column
//! limit), and nothing in a row stops the query here: a row that cannot be read is returned as
//! [`Unread`] with the reason. The caller sends it to the dead letter table or stops the query
//! ([`Unread::into_error`]).
//!
//! A JSON payload is read as `from_json` reads it in `FAILFAST` mode, a VARIANT as `variant_get`
//! casts it. A value that does not fit is never a silent NULL. A field that the schema does not
//! name is ignored, as `from_json` ignores it.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, StringArray, UInt32Array};
use arrow_schema::{ArrowError, DataType as ArrowType};
use krishiv_common::error::{
    ErrorClass, InternalError, KrishivError, KrishivStreamDynamicPayloadInvalid,
};
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::json::{JsonOptions, ParseMode, read_json};
use krishiv_kernels::variant::cast_from_variant;
use krishiv_types::{DataType, StructType, TypeGrammar, parse_data_type_in};

use super::evolve;

/// The longest schema text of a row.
const MAX_SCHEMA_BYTES: usize = 64 * 1024;
/// The deepest nesting of a row's schema: 0 has only columns without fields or elements.
const MAX_SCHEMA_DEPTH: usize = 16;
/// The cached schemas are dropped when their texts are longer than this together, or when there
/// are more than [`MAX_CACHED`].
const MAX_CACHED_BYTES: usize = 1024 * 1024;
const MAX_CACHED: usize = 1_024;
/// The longest part of a row's text that a reason quotes, in characters.
const MAX_QUOTED: usize = 200;

/// How the payload column holds its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PayloadKind {
    /// A string of JSON.
    Json,
    /// A VARIANT.
    Variant,
}

impl PayloadKind {
    /// The kind of a payload column of type `t`; `None` when it is neither.
    pub(crate) fn of(t: &DataType) -> Option<Self> {
        match t {
            DataType::String => Some(Self::Json),
            DataType::Variant => Some(Self::Variant),
            _ => None,
        }
    }
}

/// The rows of one batch that have one schema.
#[derive(Debug)]
pub(crate) struct SameSchema {
    /// The columns, all nullable.
    pub(crate) schema: Arc<StructType>,
    /// The rows' numbers in the batch, ascending.
    pub(crate) rows: Vec<u32>,
    /// A struct array with one value per entry of `rows`, none of them NULL.
    pub(crate) values: ArrayRef,
}

/// A row that cannot be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unread {
    /// The row's number in the batch.
    pub(crate) row: u32,
    /// Why, for a person.
    pub(crate) reason: String,
}

impl Unread {
    /// The error of a query without a dead letter table.
    pub(crate) fn into_error(self, table: &str) -> KrishivError {
        KrishivStreamDynamicPayloadInvalid {
            table: table.to_owned(),
            reason: self.reason,
        }
        .into()
    }
}

/// What a batch held.
#[derive(Debug, Default)]
pub(crate) struct PayloadRows {
    /// The rows that were read, by schema, in the order in which the schemas appear.
    pub(crate) read: Vec<SameSchema>,
    /// The other rows, ascending.
    pub(crate) unread: Vec<Unread>,
}

/// A schema text that was accepted.
#[derive(Debug)]
struct Declared {
    schema: Arc<StructType>,
    data_type: DataType,
    /// The type of the arrays that the readers return.
    arrow: ArrowType,
}

/// Reads payload columns. One per task: it keeps the schemas that it has parsed.
#[derive(Debug)]
pub(crate) struct PayloadReader {
    kind: PayloadKind,
    rules: evolve::Rules,
    grammar: TypeGrammar,
    json: JsonOptions,
    zone: Arc<dyn TimeZoneRules>,
    schemas: HashMap<String, Result<Arc<Declared>, String>>,
    /// The length of the texts in `schemas`.
    cached: usize,
}

impl PayloadReader {
    /// A reader for one payload column. `grammar` and `zone` are the session's.
    pub(crate) fn new(
        kind: PayloadKind,
        rules: evolve::Rules,
        grammar: TypeGrammar,
        zone: Arc<dyn TimeZoneRules>,
    ) -> Self {
        let json = JsonOptions {
            mode: ParseMode::FailFast,
            // As `from_json`: Spark before 4.3 reads six fraction digits of a TIME.
            time_micros_only: grammar == TypeGrammar::V4_2,
            ..JsonOptions::default()
        };
        Self {
            kind,
            rules,
            grammar,
            json,
            zone,
            schemas: HashMap::new(),
            cached: 0,
        }
    }

    /// Reads `rows` of a batch, given its payload and schema columns. `now_micros` is the epoch's
    /// fixed time, which completes a time without a date, so a replay reads the same values.
    ///
    /// # Errors
    /// A fault of the engine. What is wrong with a row is in [`PayloadRows::unread`].
    pub(crate) fn read(
        &mut self,
        payload: &ArrayRef,
        schemas: &ArrayRef,
        rows: &[u32],
        now_micros: i64,
    ) -> Result<PayloadRows, KrishivError> {
        let schemas = arrow_cast::cast(schemas, &ArrowType::Utf8).map_err(arrow)?;
        let schemas = schemas.as_string::<i32>();
        let mut out = PayloadRows::default();
        let mut groups: Vec<(Arc<Declared>, Vec<u32>)> = Vec::new();
        let mut group_of: HashMap<&str, Result<usize, String>> = HashMap::new();
        for &row in rows {
            let i = row as usize;
            let group = if schemas.is_null(i) {
                Err("the schema column is NULL".to_owned())
            } else if payload.is_null(i) {
                Err("the payload column is NULL".to_owned())
            } else {
                let text = schemas.value(i);
                if let Some(found) = group_of.get(text) {
                    found.clone()
                } else {
                    let found = self.declared(text).map(|declared| {
                        groups.push((declared, Vec::new()));
                        groups.len() - 1
                    });
                    group_of.insert(text, found.clone());
                    found
                }
            };
            match group {
                Ok(at) => {
                    if let Some((_, rows)) = groups.get_mut(at) {
                        rows.push(row);
                    }
                }
                Err(reason) => out.unread.push(Unread { row, reason }),
            }
        }
        for (declared, rows) in groups {
            self.read_group(payload, &declared, &rows, now_micros, &mut out)?;
        }
        out.unread.sort_unstable_by_key(|u| u.row);
        Ok(out)
    }

    /// The schema that `text` names, or why it is refused.
    fn declared(&mut self, text: &str) -> Result<Arc<Declared>, String> {
        if let Some(found) = self.schemas.get(text) {
            return found.clone();
        }
        let found = declare(text, self.grammar, self.rules).map(Arc::new);
        // A text that is too long is refused without parsing it, so it needs no cache.
        if text.len() <= MAX_SCHEMA_BYTES {
            if self.schemas.len() >= MAX_CACHED || self.cached + text.len() > MAX_CACHED_BYTES {
                self.schemas.clear();
                self.cached = 0;
            }
            self.cached += text.len();
            self.schemas.insert(text.to_owned(), found.clone());
        }
        found
    }

    /// Reads the rows of one schema into `out`.
    fn read_group(
        &self,
        payload: &ArrayRef,
        declared: &Declared,
        rows: &[u32],
        now_micros: i64,
        out: &mut PayloadRows,
    ) -> Result<(), KrishivError> {
        let numbers = UInt32Array::from(rows.to_vec());
        let mut taken = arrow_select::take::take(payload, &numbers, None).map_err(arrow)?;
        if self.kind == PayloadKind::Json {
            taken = arrow_cast::cast(&taken, &ArrowType::Utf8).map_err(arrow)?;
        }
        let mut kept = Vec::with_capacity(rows.len());
        let mut parts = Vec::new();
        // The readers stop at the first bad row and do not say which one it is. Half of the rows
        // is tried again until the bad ones are alone; a batch without one is read once.
        let mut open = vec![(0, rows.len())];
        while let Some((from, len)) = open.pop() {
            let Some(numbers) = rows.get(from..from + len).filter(|r| !r.is_empty()) else {
                continue;
            };
            match self.parse(&taken.slice(from, len), declared, now_micros) {
                Ok(values) => {
                    for (i, &row) in numbers.iter().enumerate() {
                        if values.is_null(i) {
                            let reason = "the payload holds no object".to_owned();
                            out.unread.push(Unread { row, reason });
                        } else {
                            kept.push(row);
                        }
                    }
                    parts.push(without_nulls(values)?);
                }
                Err(e) if e.error_class() == ErrorClass::InternalError => return Err(e),
                Err(e) => {
                    if let [row] = *numbers {
                        let reason = unreadable(&e, &declared.data_type);
                        out.unread.push(Unread { row, reason });
                    } else {
                        let half = len / 2;
                        open.push((from + half, len - half));
                        open.push((from, half));
                    }
                }
            }
        }
        if kept.is_empty() {
            return Ok(());
        }
        let parts: Vec<&dyn Array> = parts.iter().map(AsRef::as_ref).collect();
        out.read.push(SameSchema {
            schema: Arc::clone(&declared.schema),
            rows: kept,
            values: arrow_select::concat::concat(&parts).map_err(arrow)?,
        });
        Ok(())
    }

    /// All of `payload` as structs of the declared type.
    fn parse(
        &self,
        payload: &ArrayRef,
        declared: &Declared,
        now_micros: i64,
    ) -> Result<ArrayRef, KrishivError> {
        let zone = self.zone.as_ref();
        let values = match self.kind {
            PayloadKind::Json => {
                let text: &StringArray = payload.as_string::<i32>();
                read_json(text, &declared.arrow, &self.json, zone, now_micros)?
            }
            PayloadKind::Variant => cast_from_variant(payload, &declared.data_type, true, zone)?,
        };
        if values.data_type() == &declared.arrow {
            return Ok(values);
        }
        // The VARIANT cast may use a narrower decimal storage.
        arrow_cast::cast(&values, &declared.arrow).map_err(arrow)
    }
}

/// Parses and checks one schema text.
fn declare(text: &str, grammar: TypeGrammar, rules: evolve::Rules) -> Result<Declared, String> {
    if text.len() > MAX_SCHEMA_BYTES {
        return Err(format!(
            "its schema is {} bytes long, and the limit is {MAX_SCHEMA_BYTES}",
            text.len()
        ));
    }
    let shown = quoted(text);
    let parse = |t: &str| parse_data_type_in(t, grammar).and_then(DataType::refuse_collations);
    // As `from_json`: a type, or the columns of a struct.
    let parsed = parse(text)
        .or_else(|first| parse(&format!("struct<{text}>")).map_err(|_| first))
        .map_err(|e| format!("its schema `{shown}` is not valid: {}", quoted(e.message())))?;
    let data_type = parsed.as_nullable();
    let DataType::Struct(schema) = &data_type else {
        return Err(format!("its schema `{shown}` is not a list of columns"));
    };
    if schema.fields().is_empty() {
        return Err("its schema has no columns".to_owned());
    }
    // The outer struct is the row itself.
    let depth = data_type.nesting_depth().saturating_sub(1);
    if depth > MAX_SCHEMA_DEPTH {
        return Err(format!(
            "its schema is nested {depth} levels deep, and the limit is {MAX_SCHEMA_DEPTH}"
        ));
    }
    // What no table can hold, and more columns than the sink allows, before any value is read.
    evolve::created(schema, rules).map_err(|c| {
        format!(
            "its schema has the column {} with {}, and a table can have {}",
            quoted(&c.column),
            quoted(&c.rows),
            quoted(&c.table)
        )
    })?;
    let schema = Arc::new(schema.clone());
    let arrow = krishiv_types::arrow::client_arrow_type(&data_type.to_arrow());
    Ok(Declared {
        schema,
        data_type,
        arrow,
    })
}

/// The reason of a row that a reader refused. The readers' own texts advise options and functions
/// that this sink does not have, so of the usual errors only the value is quoted.
fn unreadable(e: &KrishivError, declared: &DataType) -> String {
    let declared = quoted(&declared.sql());
    let part = |name: &str| {
        let mut all = e.message_parameters().iter();
        all.find(|(n, _)| *n == name).map(|(_, v)| quoted(v))
    };
    let known = match e.error_class() {
        ErrorClass::InvalidVariantCast => {
            part("value").map(|v| format!("; the value {v} does not fit"))
        }
        _ => part("badRecord").map(|v| format!("; what could be read is {v}")),
    };
    match known {
        Some(known) => format!("the payload cannot be read as {declared}{known}"),
        None => format!(
            "the payload cannot be read as {declared}: {}",
            quoted(e.message())
        ),
    }
}

/// The start of a text that comes from a row.
fn quoted(text: &str) -> String {
    match text.char_indices().nth(MAX_QUOTED) {
        Some((end, _)) => format!("{}…", text.get(..end).unwrap_or_default()),
        None => text.to_owned(),
    }
}

/// `values` without its NULL rows.
fn without_nulls(values: ArrayRef) -> Result<ArrayRef, KrishivError> {
    if values.null_count() == 0 {
        return Ok(values);
    }
    let keep: BooleanArray = (0..values.len())
        .map(|i| Some(values.is_valid(i)))
        .collect();
    arrow_select::filter::filter(&values, &keep).map_err(arrow)
}

/// An Arrow kernel that failed on arrays which the engine made.
#[expect(clippy::needless_pass_by_value, reason = "it is used with map_err")]
pub(super) fn arrow(e: ArrowError) -> KrishivError {
    InternalError {
        message: format!("dynamic sink, payload: {e}"),
    }
    .into()
}

#[cfg(test)]
mod tests;
