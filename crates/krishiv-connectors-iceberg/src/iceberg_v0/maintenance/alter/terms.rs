// SPDX-License-Identifier: Apache-2.0
//! A statement's partition and sort transforms as Iceberg's terms, bound to the table's schema: Iceberg's
//! `Spark3Util.toIcebergTerm`, `NamedReference.bind` and `UnboundTransform.bind`, with their error texts.

use std::fmt;

use iceberg::spec::{Schema, Transform, Type};
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{FieldTransform, TransformArg};

use super::columns::{struct_text, type_text};
use super::unsupported;

/// A transform of a named column, not looked up yet.
pub(super) struct Term {
    pub(super) transform: Transform,
    /// The column's full name as written.
    pub(super) column: String,
}

/// A term's column in the schema.
pub(super) struct Bound {
    pub(super) source_id: i32,
    pub(super) transform: Transform,
}

/// As Java prints an unbound term.
impl fmt::Display for Term {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let column = &self.column;
        if self.transform == Transform::Identity {
            write!(f, "ref(name=\"{column}\")")
        } else {
            write!(f, "{}(ref(name=\"{column}\"))", self.transform)
        }
    }
}

impl Term {
    /// The term of a transform as written.
    pub(super) fn read(table: &str, written: &FieldTransform) -> Result<Self, KrishivError> {
        let refuse = |reason: &str| Err(unsupported(table, format!("{reason}: {written}")));
        let mut columns = written.columns();
        let column = match (columns.next(), columns.next()) {
            (Some(path), None) => path.join("."),
            _ if written.name.eq_ignore_ascii_case("zorder") => String::new(),
            _ => return refuse("Cannot convert transform with more than one column reference"),
        };
        let name = written.name.to_ascii_lowercase();
        let takes = match name.as_str() {
            "bucket" | "truncate" => 2,
            "zorder" => written.args.len(),
            _ => 1,
        };
        let transform = match name.as_str() {
            "identity" => Transform::Identity,
            "bucket" | "truncate" => {
                let width = written.args.iter().find_map(|arg| match arg {
                    TransformArg::Integer(n) => Some(*n),
                    _ => None,
                });
                let Some(width) = width else {
                    return refuse("Cannot find width for transform");
                };
                let width = match i32::try_from(width).map(u32::try_from) {
                    Ok(Ok(width)) if width > 0 => width,
                    _ => return refuse("Unsupported width for transform"),
                };
                if name == "bucket" {
                    Transform::Bucket(width)
                } else {
                    Transform::Truncate(width)
                }
            }
            "year" | "years" => Transform::Year,
            "month" | "months" => Transform::Month,
            "date" | "day" | "days" => Transform::Day,
            "date_hour" | "hour" | "hours" => Transform::Hour,
            "zorder" => return Err(unsupported(table, "Term must be unbound".to_owned())),
            _ => return refuse("Transform is not supported"),
        };
        if written.args.len() != takes {
            return refuse("Wrong number of arguments for transform");
        }
        Ok(Self { transform, column })
    }

    /// Finds the term's column in `schema` and checks that the transform applies to it. `purpose` is the verb Java
    /// uses for a column that is not of a primitive type.
    pub(super) fn bind(
        &self,
        table: &str,
        schema: &Schema,
        case_sensitive: bool,
        purpose: &str,
    ) -> Result<Bound, KrishivError> {
        let refuse = |message: String| Err(unsupported(table, message));
        let column = &self.column;
        let found = if case_sensitive {
            schema.field_by_name(column)
        } else {
            schema.field_by_name_case_insensitive(column)
        };
        let Some(field) = found else {
            return refuse(format!(
                "Cannot find field '{column}' in struct: {}",
                struct_text(schema)
            ));
        };
        let ty = type_text(&field.field_type);
        if self.transform == Transform::Identity {
            if !matches!(*field.field_type, Type::Primitive(_)) {
                return refuse(format!(
                    "Cannot {purpose} by non-primitive source field: {ty}"
                ));
            }
            if self.transform.result_type(&field.field_type).is_err() {
                return refuse(format!(
                    "Invalid source type {ty} for transform: {}",
                    self.transform
                ));
            }
        } else if self.transform.result_type(&field.field_type).is_err() {
            return refuse(format!(
                "Cannot bind: {} cannot transform {ty} values from '{column}'",
                self.transform
            ));
        }
        Ok(Bound {
            source_id: field.id,
            transform: self.transform,
        })
    }
}
