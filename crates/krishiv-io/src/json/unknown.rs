// SPDX-License-Identifier: Apache-2.0
//! Finds record members the table schema does not have
//! ([`crate::FormatOptions::with_unknown_fields_error`]).
//!
//! A member counts only when schema inference would make a column of it
//! (`infer.rs`, `canonical`): one without a name, or whose value is an object
//! with no named members, does not. The check sees one record at a time while
//! inference merges all of them, so a caller that infers after this error may
//! still find no new column (`{"x": null}` beside `{"x": {}}`) and must then
//! read without the check instead of failing again.

use std::collections::HashMap;

use krishiv_common::error::KrishivUnknownFieldInRecord;
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_types::DataType;

use super::decode::{JVal, Top, shown_name};
use super::options::JsonOptions;
use crate::error::{FormatError, FormatResult};
use crate::request::ScanRequest;

/// The names a value may hold, by the type that reads it.
enum Known {
    Struct(HashMap<String, Known>),
    /// An array's elements.
    Element(Box<Known>),
    /// A map's values: its keys are data, not names.
    Value(Box<Known>),
    /// Everything read as one value. An object in a string or variant column
    /// has no names of its own.
    Leaf,
}

/// The check of one scan.
pub(super) struct UnknownFields {
    columns: HashMap<String, Known>,
    keyed: bool,
    drop_all_null: bool,
}

/// What inference makes of a value.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Only nulls: a string column, or none with `dropFieldIfAllNull`.
    Null,
    /// No column.
    Gone,
    /// A column.
    Keep,
}

impl UnknownFields {
    /// The check against the whole table schema of `req`, not only the
    /// columns it reads.
    pub(super) fn new(req: &ScanRequest, opts: &JsonOptions) -> FormatResult<Self> {
        let mut columns = HashMap::new();
        for f in req.table_schema.fields() {
            let t = DataType::from_arrow_field(f).map_err(FormatError::Other)?;
            columns.insert(f.name().clone(), Known::of(&t));
        }
        // Not data columns, so a member of that name is not a new one.
        for name in req.partition_columns.iter().chain([&opts.corrupt_column]) {
            columns.entry(name.clone()).or_insert(Known::Leaf);
        }
        Ok(Self {
            columns,
            keyed: super::options::Syntax::from(opts).keyed_names(),
            drop_all_null: opts.drop_field_if_all_null,
        })
    }

    /// `KRISHIV_UNKNOWN_FIELD_IN_RECORD` for the first member of `top` that is
    /// not in the schema.
    pub(super) fn check(&self, top: &Top) -> FormatResult<()> {
        let found = match top {
            Top::Object(o) => self.members(&o.fields, &self.columns),
            // Rows only when every item is an object.
            Top::Array(items) if items.iter().all(|i| matches!(i, JVal::Object(..))) => {
                items.iter().find_map(|i| match i {
                    JVal::Object(fields, _) => self.members(fields, &self.columns),
                    _ => None,
                })
            }
            Top::Array(_) | Top::Other(_) => None,
        };
        match found {
            None => Ok(()),
            Some(mut path) => {
                path.reverse();
                Err(FormatError::Other(
                    KrishivUnknownFieldInRecord {
                        field: path.join("."),
                    }
                    .into(),
                ))
            }
        }
    }

    /// The path of the first unknown member, last step first.
    fn members(
        &self,
        fields: &[(String, JVal)],
        known: &HashMap<String, Known>,
    ) -> Option<Vec<String>> {
        fields.iter().find_map(|(name, v)| {
            let mut path = match known.get(name) {
                Some(k) => self.value(v, k)?,
                None if self.is_column(name, v) => Vec::new(),
                None => return None,
            };
            let shown = shown_name(name, self.keyed);
            path.push(quote_if_needed(&shown, NameRule::Spark4).into_owned());
            Some(path)
        })
    }

    /// As [`Self::members`] for the value of a known column. A value of
    /// another shape than its type is a type mismatch, not a new field.
    fn value(&self, v: &JVal, known: &Known) -> Option<Vec<String>> {
        let (step, mut path) = match (known, v) {
            (Known::Struct(names), JVal::Object(fields, _)) => return self.members(fields, names),
            (Known::Element(k), JVal::Array(items, _)) => {
                ("element", items.iter().find_map(|i| self.value(i, k))?)
            }
            (Known::Value(k), JVal::Object(fields, _)) => {
                ("value", fields.iter().find_map(|(_, v)| self.value(v, k))?)
            }
            _ => return None,
        };
        path.push(step.to_owned());
        Some(path)
    }

    /// Whether inference makes a column of the member `name`.
    fn is_column(&self, name: &str, v: &JVal) -> bool {
        !name.is_empty()
            && match self.kind(v) {
                Kind::Keep => true,
                Kind::Null => !self.drop_all_null,
                Kind::Gone => false,
            }
    }

    fn kind(&self, v: &JVal) -> Kind {
        match v {
            JVal::Null => Kind::Null,
            JVal::Str(s, _) if s.is_empty() => Kind::Null,
            JVal::Object(fields, _) => {
                if fields.iter().any(|(n, v)| self.is_column(n, v)) {
                    Kind::Keep
                } else {
                    Kind::Gone
                }
            }
            JVal::Array(items, _) => {
                let mut all = Kind::Null;
                for i in items {
                    match self.kind(i) {
                        Kind::Keep => return Kind::Keep,
                        Kind::Gone => all = Kind::Gone,
                        Kind::Null => {}
                    }
                }
                all
            }
            _ => Kind::Keep,
        }
    }
}

impl Known {
    fn of(t: &DataType) -> Self {
        match t {
            DataType::Struct(s) => Self::Struct(
                (s.fields().iter())
                    .map(|f| (f.name().to_owned(), Self::of(f.data_type())))
                    .collect(),
            ),
            DataType::Array(a) => Self::Element(Box::new(Self::of(a.element_type()))),
            DataType::Map(m) => Self::Value(Box::new(Self::of(m.value_type()))),
            _ => Self::Leaf,
        }
    }
}
