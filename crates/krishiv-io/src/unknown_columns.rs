// SPDX-License-Identifier: Apache-2.0
//! Finds columns of a self-describing file (Parquet, Avro, ORC) that the table
//! schema does not have
//! ([`crate::FormatOptions::with_unknown_fields_error`]).
//!
//! The file's schema is compared with the whole table schema, not only with
//! the columns the scan reads. A column of another shape than the table's is a
//! type mismatch, which the schema mapper reports when it is read, and not a
//! new column. With Avro's `avroSchema` the file is read in that schema, so a
//! field only its writer knew is not seen.

use arrow_schema::{DataType, Field, Fields, Schema};
use krishiv_common::error::{KrishivError, KrishivUnknownFieldInRecord};
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_types::DataType as SparkType;

use crate::error::Result;
use crate::request::{FieldMapping, ScanRequest, WithoutFieldIds};
use crate::schema_map::{DELTA_ID, DELTA_PHYSICAL_NAME, FIELD_ID_KEY, has_field_ids};

/// `KRISHIV_UNKNOWN_FIELD_IN_RECORD` for the first column of `file`, at any
/// depth, that is not in the table schema of `req`. Columns are matched as
/// the request's [`FieldMapping`] matches them, so a column renamed under an
/// id or a physical name is not a new one.
pub(crate) fn check(req: &ScanRequest, file: &Schema) -> Result<()> {
    let mut positional = false;
    let mapped;
    let mut file = file;
    if let FieldMapping::FieldIdOr(without) = &req.mapping
        && !has_field_ids(file.fields())
    {
        match without {
            WithoutFieldIds::Position => positional = true,
            WithoutFieldIds::Names(names) => {
                mapped = names.apply(file);
                file = &mapped;
            }
            // The mapper refuses the file.
            WithoutFieldIds::Refuse => return Ok(()),
        }
    }
    // As the mapper matches: these two ignore case.
    let exact = !matches!(
        req.mapping,
        FieldMapping::ByName {
            case_sensitive: false
        } | FieldMapping::ByNameChangedTypes {
            case_sensitive: false
        }
    );
    let rule = Rule {
        mapping: &req.mapping,
        exact,
        positional,
    };
    for (at, f) in file.fields().iter().enumerate() {
        let name = f.name();
        // A partition column's value comes from the path, whatever the file
        // holds.
        if (req.partition_columns.iter()).any(|p| same(p, name, exact)) {
            continue;
        }
        if let Some(mut path) = rule.field(req.table_schema.fields(), f, Some(at)) {
            path.reverse();
            return Err(unknown(&path));
        }
    }
    Ok(())
}

/// How a file field is matched to a table field.
struct Rule<'a> {
    mapping: &'a FieldMapping,
    exact: bool,
    /// The file has no field ids and its top-level column k has id k.
    positional: bool,
}

impl Rule<'_> {
    /// Whether the mapper reads `file` as `table`. `top` is the position of a
    /// top-level file column.
    fn reads(&self, table: &Field, file: &Field, top: Option<usize>) -> bool {
        let by_name = || same(table.name(), file.name(), self.exact);
        let by_id = |key: &str| match table.metadata().get(key) {
            // Nested fields have no fallback id; the name stands for them.
            Some(id) if self.positional => match top {
                Some(at) => id.parse::<usize>().ok() == Some(at + 1),
                None => by_name(),
            },
            Some(id) => file.metadata().get(FIELD_ID_KEY) == Some(id),
            None => by_name(),
        };
        match self.mapping {
            FieldMapping::ByName { .. } | FieldMapping::ByNameChangedTypes { .. } => by_name(),
            FieldMapping::FieldId | FieldMapping::FieldIdOr(_) => by_id(FIELD_ID_KEY),
            FieldMapping::DeltaColumnMapping { by_id: true } => by_id(DELTA_ID),
            FieldMapping::DeltaColumnMapping { by_id: false } => {
                let physical = table.metadata().get(DELTA_PHYSICAL_NAME);
                physical.unwrap_or(table.name()) == file.name()
            }
        }
    }

    /// The path, last step first, of `file` or of the first field inside it
    /// that no field of `table` reads.
    fn field(&self, table: &Fields, file: &Field, top: Option<usize>) -> Option<Vec<String>> {
        let Some(known) = table.iter().find(|t| self.reads(t, file, top)) else {
            return Some(vec![shown(file.name())]);
        };
        let mut path = self.nested(known, file)?;
        path.push(shown(known.name()));
        Some(path)
    }

    /// The path of the first field inside `file` that `known` does not have.
    fn nested(&self, known: &Field, file: &Field) -> Option<Vec<String>> {
        // A Variant is stored as a struct, and a type Spark does not have is
        // the mapper's to report.
        if !matches!(
            SparkType::from_arrow_field(known),
            Ok(SparkType::Struct(_) | SparkType::Array(_) | SparkType::Map(_))
        ) {
            return None;
        }
        let (step, mut path) = match (known.data_type(), file.data_type()) {
            (DataType::Struct(known), DataType::Struct(file)) => {
                return file.iter().find_map(|f| self.field(known, f, None));
            }
            (
                DataType::List(k) | DataType::LargeList(k) | DataType::FixedSizeList(k, _),
                DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _),
            ) => ("element", self.nested(k, f)?),
            // As for JSON, a map's keys are data and never gain fields.
            (DataType::Map(k, _), DataType::Map(f, _)) => match (k.data_type(), f.data_type()) {
                (DataType::Struct(k), DataType::Struct(f)) => {
                    ("value", self.nested(k.get(1)?, f.get(1)?)?)
                }
                _ => return None,
            },
            _ => return None,
        };
        path.push(step.to_owned());
        Some(path)
    }
}

/// Whether the mapper takes `a` and `b` for the same name.
pub(crate) fn same(a: &str, b: &str, exact: bool) -> bool {
    a == b || (!exact && a.to_lowercase() == b.to_lowercase())
}

fn shown(name: &str) -> String {
    quote_if_needed(name, NameRule::Spark4).into_owned()
}

fn unknown(path: &[String]) -> KrishivError {
    KrishivUnknownFieldInRecord {
        field: path.join("."),
    }
    .into()
}

#[cfg(test)]
#[path = "unknown_columns_tests.rs"]
mod tests;
