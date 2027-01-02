// SPDX-License-Identifier: Apache-2.0
//! The rescued data of JSON records ([`crate::RescuedData`]).
//!
//! The record is compared with the whole table schema, not only with the
//! columns the scan reads, so the column's text does not depend on the
//! projection. Of a struct only the members without a place are rescued, as
//! a nested object; an array or a map with anything to rescue in it is
//! rescued whole, as a part of one has no name to go by.

use std::collections::{HashMap, HashSet};

use krishiv_common::error::KrishivError;

use super::convert::{JsonConverter, push_compact};
use super::decode::JVal;
use super::nested::{Fail, Shape};
use super::options::JsonOptions;
use crate::request::ScanRequest;
use crate::rescued::{RescuedData, RescuedObject};

/// What finds the rescued data of one scan's records.
pub(super) struct Rescue {
    /// The data columns by name. `None` is a member that is known but holds no
    /// data column: its value is not rescued.
    columns: HashMap<String, Option<Shape>>,
    /// The columns of which the scan reads only some members: that those
    /// convert says nothing of the others.
    pruned: HashSet<String>,
    settings: RescuedData,
}

impl Rescue {
    pub(super) fn new(req: &ScanRequest, opts: &JsonOptions, settings: &RescuedData) -> Self {
        // A column of a type the reader does not have fails the scan that
        // reads it; a scan that does not is no reason to.
        let mut columns: HashMap<_, _> = (req.table_schema.fields().iter())
            .map(|f| (f.name().clone(), Shape::of(f).ok()))
            .collect();
        for name in req.partition_columns.iter().chain([&opts.corrupt_column]) {
            columns.insert(name.clone(), None);
        }
        // A member of the rescued column's own name has no place in the row.
        columns.remove(settings.column());
        let pruned = (req.projection.iter().filter(|p| p.0.len() > 1))
            .map(|p| p.root().to_owned())
            .collect();
        Self {
            columns,
            pruned,
            settings: settings.clone(),
        }
    }

    /// The rescued data of the record with the members `fields`: `None` when
    /// every value has its place. `converted` tells of a member's position
    /// whether what the scan reads of its value is known to convert, or `None` when the
    /// member is not to be looked at.
    pub(super) fn record(
        &self,
        conv: &JsonConverter<'_>,
        fields: &[(String, JVal)],
        converted: impl Fn(usize) -> Option<bool>,
        raw: &str,
    ) -> Result<Option<String>, KrishivError> {
        let mut out = RescuedObject::default();
        for (n, (name, v)) in fields.iter().enumerate() {
            let Some(ok) = converted(n) else { continue };
            let text = match self.columns.get(name) {
                Some(None) => None,
                Some(Some(shape)) => value(conv, shape, v, ok && !self.pruned.contains(name), raw)?,
                None => whole(conv, v),
            };
            match text {
                Some(text) => out.add(name, text),
                // The last of a repeated member counts.
                None => out.remove(name),
            }
        }
        Ok(out.finish_record(self.settings.path()))
    }
}

/// The JSON text of what `v` holds that a column of `shape` does not.
fn value(
    conv: &JsonConverter<'_>,
    shape: &Shape,
    v: &JVal,
    ok: bool,
    raw: &str,
) -> Result<Option<String>, KrishivError> {
    let lost = match (shape, v) {
        (_, JVal::Null | JVal::Broken(_)) => false,
        (Shape::Struct(parts, index), JVal::Object(fields, ..)) => {
            let mut out = RescuedObject::default();
            for (name, v) in fields {
                let part = index.get(name).and_then(|at| parts.get(*at));
                let text = match part {
                    Some((_, shape)) => value(conv, shape, v, ok, raw)?,
                    None => whole(conv, v),
                };
                match text {
                    Some(text) => out.add(name, text),
                    None => out.remove(name),
                }
            }
            return Ok(out.finish());
        }
        (Shape::List(shape), JVal::Array(items, _)) => {
            any(conv, shape, &mut items.iter(), ok, raw)?
        }
        (Shape::Map(shape), JVal::Object(fields, ..)) => {
            any(conv, shape, &mut fields.iter().map(|(_, v)| v), ok, raw)?
        }
        _ if ok => false,
        _ => match conv.value(shape, None, Some(v), raw) {
            Ok(_) => false,
            Err(Fail::Partial(..) | Fail::Whole(_)) => true,
            Err(Fail::Fatal(e)) => return Err(e),
        },
    };
    Ok(if lost { whole(conv, v) } else { None })
}

/// Whether any of `items` holds something to rescue.
fn any(
    conv: &JsonConverter<'_>,
    shape: &Shape,
    items: &mut dyn Iterator<Item = &JVal>,
    ok: bool,
    raw: &str,
) -> Result<bool, KrishivError> {
    for v in items {
        if value(conv, shape, v, ok, raw)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The JSON text of `v`; a null has nothing to rescue.
fn whole(conv: &JsonConverter<'_>, v: &JVal) -> Option<String> {
    if matches!(v, JVal::Null | JVal::Broken(_)) {
        return None;
    }
    let mut out = String::new();
    push_compact(v, conv.keyed_names, &mut out);
    Some(out)
}
