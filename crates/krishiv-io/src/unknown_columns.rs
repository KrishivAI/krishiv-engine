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

use arrow_schema::Schema;
use krishiv_common::error::{KrishivError, KrishivUnknownFieldInRecord};
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_types::DataType;

use crate::error::Result;
use crate::request::{FieldMapping, ScanRequest};

/// `KRISHIV_UNKNOWN_FIELD_IN_RECORD` for the first column of `file`, at any
/// depth, that is not in the table schema of `req`.
pub(crate) fn check(req: &ScanRequest, file: &Schema) -> Result<()> {
    let exact = !matches!(
        req.mapping,
        FieldMapping::ByName {
            case_sensitive: false
        }
    );
    let table = req.table_schema.fields();
    for f in file.fields() {
        let name = f.name();
        // A partition column's value comes from the path, whatever the file
        // holds.
        if (req.partition_columns.iter()).any(|p| same(p, name, exact)) {
            continue;
        }
        let Some(known) = table.iter().find(|t| same(t.name(), name, exact)) else {
            return Err(unknown(&[shown(name)]));
        };
        // A type Spark does not have is the mapper's to report.
        let (Ok(known), Ok(found)) = (
            DataType::from_arrow_field(known),
            DataType::from_arrow_field(f),
        ) else {
            continue;
        };
        if let Some(mut path) = nested(&known, &found, exact) {
            path.push(shown(name));
            path.reverse();
            return Err(unknown(&path));
        }
    }
    Ok(())
}

/// The path of the first field of `found` that `known` does not have, last
/// step first.
fn nested(known: &DataType, found: &DataType, exact: bool) -> Option<Vec<String>> {
    let (step, mut path) = match (known, found) {
        (DataType::Struct(known), DataType::Struct(found)) => {
            return found.fields().iter().find_map(|f| {
                let name = f.name();
                let mut path = match (known.fields().iter()).find(|k| same(k.name(), name, exact)) {
                    Some(k) => nested(k.data_type(), f.data_type(), exact)?,
                    None => Vec::new(),
                };
                path.push(shown(name));
                Some(path)
            });
        }
        (DataType::Array(k), DataType::Array(f)) => (
            "element",
            nested(k.element_type(), f.element_type(), exact)?,
        ),
        // As for JSON, a map's keys are data and never gain fields.
        (DataType::Map(k), DataType::Map(f)) => {
            ("value", nested(k.value_type(), f.value_type(), exact)?)
        }
        _ => return None,
    };
    path.push(step.to_owned());
    Some(path)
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
