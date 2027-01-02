// SPDX-License-Identifier: Apache-2.0

//! Rescued data of Parquet and Avro files: what a file holds and the table
//! schema cannot take, found once per file from the two schemas and written
//! per row as a JSON object.
//!
//! - A file column (or struct member) without a table column is rescued, and
//!   so is one whose type cannot be read as the table's type. The value read
//!   is then NULL instead of an error.
//! - An integer read into a narrower one counts as a mismatch: a plain read
//!   wraps such values, which would lose data without a trace. For the same
//!   reason a Parquet file's values are never read as another type's (a decimal
//!   as its digits, a date as its day number), which a plain read does.
//! - A mismatched column is NULL even when the table has an initial default
//!   for files without the column.
//! - A struct keeps the members that fit and rescues the others as a nested
//!   object. A list or map with anything to rescue in it is rescued whole,
//!   because a part of it could not be placed again.
//! - A timestamp keeps its digits below the millisecond, which a JSON write cuts off.
//! - A NULL is not rescued. Names are the file's names.

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, FieldRef, IntervalUnit};
use krishiv_kernels::datetime_pattern::Purpose;
use krishiv_types::arrow::is_variant_struct;

use super::{Conv, Resolver, convert};
use crate::error::{Result, internal};
use crate::json::{check_field, push_any};
use crate::options::FormatOptions;
use crate::request::FieldMapping;
use crate::rescued::{RescuedData, RescuedObject};
use crate::text::Datetimes;
use crate::unknown_columns::same;

/// The parts of a file column that the table cannot take.
#[derive(Debug)]
pub(super) enum Lost {
    /// The value as a whole.
    Whole,
    /// Members of a struct, by position in the file's struct.
    Struct(Vec<(usize, Lost)>),
    /// Parts of the elements; the list is then rescued whole.
    List(Box<Lost>),
    /// Parts of the keys and of the values; the map is then rescued whole.
    Map(Option<Box<Lost>>, Option<Box<Lost>>),
}

/// Whether a leaf cast of the mapper can change the value of an integer.
pub(super) fn narrowing(file: &DataType, table: &DataType) -> bool {
    matches!(
        (file, table),
        (
            DataType::Int32 | DataType::Interval(IntervalUnit::YearMonth),
            DataType::Int16 | DataType::Int8
        ) | (DataType::Int16, DataType::Int8)
    )
}

impl Resolver {
    /// The top-level file columns with something to rescue, by position in
    /// the file schema. Partition columns are known: the directory names
    /// give their values.
    pub(super) fn lost_columns(&self, partitions: &[String]) -> Result<Vec<(usize, Lost)>> {
        let files = self.file.fields();
        let mut taken_by: Vec<Option<&FieldRef>> = vec![None; files.len()];
        for tf in self.table.fields() {
            if self.rescued.as_deref() == Some(tf.name().as_str()) {
                continue;
            }
            if let Some(slot) = (self.find(files, tf, true)?).and_then(|j| taken_by.get_mut(j)) {
                *slot = Some(tf);
            }
        }
        let exact = !matches!(
            self.mapping,
            FieldMapping::ByName {
                case_sensitive: false
            } | FieldMapping::ByNameChangedTypes {
                case_sensitive: false
            }
        );
        let mut out = Vec::new();
        for (j, (ff, tf)) in files.iter().zip(taken_by).enumerate() {
            if partitions.iter().any(|p| same(ff.name(), p, exact)) {
                continue;
            }
            let lost = match tf {
                // Read by the rules for changed types, so nothing of it is lost.
                Some(tf) if self.changed(tf, ff) => None,
                Some(tf) => self.lost(tf, ff, &[tf.name().clone()])?,
                None => Some(Lost::Whole),
            };
            out.extend(lost.map(|l| (j, l)));
        }
        Ok(out)
    }

    /// What is lost of the file field `ff` when it is read as `tf`.
    fn lost(&self, tf: &Field, ff: &Field, at: &[String]) -> Result<Option<Lost>> {
        if self.resolve(tf, ff, at, false)?.is_none() {
            return Ok(Some(Lost::Whole));
        }
        let (t, f) = (tf.data_type(), ff.data_type());
        if is_variant_struct(t) && is_variant_struct(f) {
            return Ok(None);
        }
        Ok(match (t, f) {
            (DataType::Struct(tc), DataType::Struct(fc)) => {
                let mut taken_by: Vec<Option<&FieldRef>> = vec![None; fc.len()];
                for child in tc {
                    if let Some(slot) =
                        (self.find(fc, child, false)?).and_then(|j| taken_by.get_mut(j))
                    {
                        *slot = Some(child);
                    }
                }
                let mut members = Vec::new();
                for (j, (child, table)) in fc.iter().zip(taken_by).enumerate() {
                    let lost = match table {
                        Some(table) => self.lost(table, child, at)?,
                        None => Some(Lost::Whole),
                    };
                    members.extend(lost.map(|l| (j, l)));
                }
                (!members.is_empty()).then_some(Lost::Struct(members))
            }
            (
                DataType::List(te) | DataType::LargeList(te),
                DataType::List(fe) | DataType::LargeList(fe) | DataType::FixedSizeList(fe, _),
            ) => (self.lost(te, fe, at)?).map(|l| Lost::List(Box::new(l))),
            (DataType::Map(te, _), DataType::Map(fe, _)) => {
                let (DataType::Struct(tkv), DataType::Struct(fkv)) =
                    (te.data_type(), fe.data_type())
                else {
                    return Ok(None);
                };
                let part = |i: usize| -> Result<Option<Box<Lost>>> {
                    let (Some(t), Some(f)) = (tkv.get(i), fkv.get(i)) else {
                        return Ok(None);
                    };
                    Ok(self.lost(t, f, at)?.map(Box::new))
                };
                let (keys, values) = (part(0)?, part(1)?);
                (keys.is_some() || values.is_some()).then_some(Lost::Map(keys, values))
            }
            _ => None,
        })
    }
}

/// Writes the rescued column of one file.
#[derive(Debug)]
pub(super) struct Rescue {
    datetimes: Datetimes,
    /// Position in the decoded batch, the file's field and its lost parts.
    columns: Vec<(usize, FieldRef, Lost)>,
    /// The path stored with the values; `None` leaves it out.
    path: Option<String>,
    /// The file's path for errors.
    file: String,
}

impl Rescue {
    /// `file` is the path that errors print.
    ///
    /// # Errors
    /// A column that has to be rescued has a type JSON cannot hold.
    pub(super) fn new(
        rescued: &RescuedData,
        o: &FormatOptions,
        columns: Vec<(usize, FieldRef, Lost)>,
        file: &str,
    ) -> Result<Self> {
        for (_, field, lost) in &columns {
            check(field, lost, file)?;
        }
        Ok(Self {
            datetimes: Datetimes::new(o, Purpose::Format)?.with_every_digit()?,
            columns,
            path: rescued.path().map(str::to_owned),
            file: file.to_owned(),
        })
    }

    /// The rescued column of a decoded batch as `target`.
    pub(super) fn column(&self, batch: &RecordBatch, target: &DataType) -> Result<ArrayRef> {
        let mut parts = Vec::with_capacity(self.columns.len());
        for (at, field, lost) in &self.columns {
            let array = (batch.columns().get(*at))
                .ok_or_else(|| internal(format!("no decoded column {at} to rescue")))?;
            parts.push((field.name().as_str(), self.part(array, field, lost)?));
        }
        let mut out = StringBuilder::new();
        for row in 0..batch.num_rows() {
            let mut object = RescuedObject::default();
            for (name, part) in &parts {
                if let Some(v) = self.value(part, row)? {
                    object.add(name, v);
                }
            }
            out.append_option(object.finish_record(self.path.as_deref()));
        }
        let out: ArrayRef = Arc::new(out.finish());
        if target == out.data_type() {
            return Ok(out);
        }
        convert(&out, &Conv::Cast, target)
    }

    fn part<'a>(&self, array: &'a ArrayRef, field: &'a Field, lost: &'a Lost) -> Result<Part<'a>> {
        Ok(match lost {
            Lost::Whole if is_variant_struct(field.data_type()) => Part::Variant(
                krishiv_kernels::variant::to_json(array.as_ref(), self.datetimes.rules()?)?,
            ),
            Lost::Whole => Part::Value(array, field, None),
            Lost::List(_) | Lost::Map(..) => Part::Value(array, field, Some(lost)),
            Lost::Struct(members) => {
                let (Some(s), DataType::Struct(fields)) =
                    (array.as_struct_opt(), field.data_type())
                else {
                    return Err(internal(format!("{} is not a struct", field.name())));
                };
                let mut parts = Vec::with_capacity(members.len());
                for (j, lost) in members {
                    let (Some(child), Some(f)) = (s.columns().get(*j), fields.get(*j)) else {
                        return Err(internal(format!("no member {j} in {}", field.name())));
                    };
                    parts.push((f.name().as_str(), self.part(child, f, lost)?));
                }
                Part::Struct(array, parts)
            }
        })
    }

    /// The JSON text of what row `i` loses in this part.
    fn value(&self, part: &Part<'_>, i: usize) -> Result<Option<String>> {
        match part {
            Part::Variant(json) => {
                Ok((!json.is_null(i)).then(|| json.as_string_view().value(i).to_owned()))
            }
            Part::Value(array, field, lost) => {
                if array.is_null(i) || lost.is_some_and(|l| !has(l, array, i)) {
                    return Ok(None);
                }
                let mut buf = String::new();
                let some = push_any(&self.datetimes, &mut buf, array.as_ref(), field, i)
                    .map_err(|e| e.into_error(&self.file))?;
                Ok(some.map(|()| buf))
            }
            Part::Struct(array, members) => {
                if array.is_null(i) {
                    return Ok(None);
                }
                let mut object = RescuedObject::default();
                for (name, part) in members {
                    if let Some(v) = self.value(part, i)? {
                        object.add(name, v);
                    }
                }
                Ok(object.finish())
            }
        }
    }
}

/// A column of one batch, ready to be written row by row.
enum Part<'a> {
    /// A Variant, already as JSON text.
    Variant(ArrayRef),
    /// A value written whole, when the lost parts (all of it for `None`)
    /// hold something in the row.
    Value(&'a ArrayRef, &'a Field, Option<&'a Lost>),
    /// The lost members of a struct.
    Struct(&'a ArrayRef, Vec<(&'a str, Part<'a>)>),
}

/// Refuses a rescued value that the JSON writer has no form for.
fn check(field: &Field, lost: &Lost, file: &str) -> Result<()> {
    match (lost, field.data_type()) {
        (Lost::Whole, t) if is_variant_struct(t) => Ok(()),
        (Lost::Struct(members), DataType::Struct(fields)) => (members.iter())
            .filter_map(|(j, l)| fields.get(*j).map(|f| (f, l)))
            .try_for_each(|(f, l)| check(f, l, file)),
        _ => check_field(field).map_err(|e| e.into_error(file)),
    }
}

/// Whether row `i` holds a value in the lost parts.
fn has(lost: &Lost, array: &ArrayRef, i: usize) -> bool {
    if array.is_null(i) {
        return false;
    }
    match lost {
        Lost::Whole => true,
        Lost::Struct(members) => array.as_struct_opt().is_some_and(|s| {
            (members.iter()).any(|(j, l)| s.columns().get(*j).is_some_and(|c| has(l, c, i)))
        }),
        Lost::List(l) => {
            let elements = match array.data_type() {
                DataType::List(_) => array.as_list_opt::<i32>().map(|a| a.value(i)),
                DataType::LargeList(_) => array.as_list_opt::<i64>().map(|a| a.value(i)),
                _ => array.as_fixed_size_list_opt().map(|a| a.value(i)),
            };
            elements.is_some_and(|e| any(l, &e))
        }
        Lost::Map(keys, values) => array.as_map_opt().is_some_and(|m| {
            let entries = m.value(i);
            let part = |l: &Option<Box<Lost>>, at: usize| {
                l.as_ref()
                    .is_some_and(|l| entries.columns().get(at).is_some_and(|c| any(l, c)))
            };
            part(keys, 0) || part(values, 1)
        }),
    }
}

fn any(lost: &Lost, array: &ArrayRef) -> bool {
    (0..array.len()).any(|i| has(lost, array, i))
}
