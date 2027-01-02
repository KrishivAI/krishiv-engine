// SPDX-License-Identifier: Apache-2.0
//! Values of JSON records as typed columns of any shape: structs from
//! objects, arrays from arrays and maps from objects, with Spark's partial
//! results (`spark.sql.json.enablePartialResults`, on by default since 3.4).
//!
//! Spark's `JacksonParser` rules, read at tag `v4.2.0` and checked against
//! `tests/fixtures/spark-4.2.0/json-nested.json`:
//! - a struct (`convertObject`) takes the members it names (exact names; of
//!   duplicate keys the last that converts), ignores the others; a member
//!   that does not convert is null or keeps its earlier value, and the struct
//!   is kept as a partial result;
//! - an array (`convertArray`) keeps a partial element (a struct or array
//!   with a bad part), but any element that fails outright fails the whole
//!   array;
//! - a map (`convertMap`) keeps every member, duplicate keys included, and
//!   partial values; a value that fails outright fails the whole map (it is
//!   null);
//! - a value of the wrong JSON kind for its type fails outright; `null` is
//!   null at any level.
//!
//! A partial result anywhere makes the record malformed (its raw text goes
//! to the corrupt column), but its values are kept.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, LargeListArray, ListArray, MapArray, StructArray, new_null_array};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields};
use krishiv_common::error::KrishivError;
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_kernels::datetime_pattern::is_parse_by_new_parser;

use super::convert::{Cause, JsonConverter, kind_of};
use super::decode::{JVal, shown_name};
use crate::csv::convert::{Column, Conv, Kind, Val};
use crate::error::{internal, unsupported};
use crate::text::spark_type_name;

/// What a column (or a part of one) converts to.
#[derive(Debug)]
pub(crate) enum Shape {
    /// A scalar: its kind and its type's SQL name (for errors).
    Leaf(Kind, String),
    /// A struct: its fields, and each name's position (the first field of a
    /// name).
    Struct(Vec<(String, Shape)>, HashMap<String, usize>),
    /// An array of the element shape.
    List(Box<Shape>),
    /// A map with string keys, of the value shape.
    Map(Box<Shape>),
}

impl Shape {
    /// Whether a date or timestamp is read anywhere in it.
    pub(crate) fn dated(&self) -> bool {
        match self {
            Self::Leaf(kind, _) => matches!(
                kind,
                Kind::Date
                    | Kind::Timestamp
                    | Kind::TimestampNtz
                    | Kind::TimestampNanos(_)
                    | Kind::TimestampNtzNanos(_)
            ),
            Self::Struct(fields, _) => fields.iter().any(|(_, s)| s.dated()),
            Self::List(inner) | Self::Map(inner) => inner.dated(),
        }
    }

    /// The shape of a column of `f`'s type.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a type the JSON reader cannot hold
    /// (a map with non-string keys, a variant, a calendar interval, a
    /// spatial type).
    pub(crate) fn of(f: &Field) -> Result<Self, KrishivError> {
        use krishiv_types::DataType as T;
        let spark = T::from_arrow_field(f).ok();
        if matches!(
            spark,
            Some(T::Variant | T::CalendarInterval | T::Geometry { .. } | T::Geography { .. })
        ) {
            return Err(refused(f));
        }
        Ok(match f.data_type() {
            DataType::Struct(fields) => {
                let shapes: Vec<(String, Shape)> = fields
                    .iter()
                    .map(|c| Ok((c.name().clone(), Self::of(c)?)))
                    .collect::<Result<_, KrishivError>>()?;
                let mut index = HashMap::with_capacity(shapes.len());
                for (i, (n, _)) in shapes.iter().enumerate() {
                    index.entry(n.clone()).or_insert(i);
                }
                Self::Struct(shapes, index)
            }
            DataType::List(e) | DataType::LargeList(e) => Self::List(Box::new(Self::of(e)?)),
            DataType::Map(entries, _) => {
                let DataType::Struct(kv) = entries.data_type() else {
                    return Err(refused(f));
                };
                match (kv.first(), kv.get(1)) {
                    (Some(k), Some(v))
                        if matches!(
                            k.data_type(),
                            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                        ) =>
                    {
                        Self::Map(Box::new(Self::of(v)?))
                    }
                    _ => return Err(refused(f)),
                }
            }
            _ => {
                let name = spark.map_or_else(|| f.data_type().to_string(), |t| t.sql());
                Self::Leaf(kind_of(f)?, name)
            }
        })
    }

    /// The type's SQL name, for errors.
    pub(crate) fn sql(&self) -> String {
        match self {
            Self::Leaf(_, name) => name.clone(),
            Self::Struct(fields, _) => {
                let fields: Vec<String> = fields
                    .iter()
                    .map(|(n, s)| format!("{}: {}", quote_if_needed(n, NameRule::Spark4), s.sql()))
                    .collect();
                format!("STRUCT<{}>", fields.join(", "))
            }
            Self::List(element) => format!("ARRAY<{}>", element.sql()),
            Self::Map(value) => format!("MAP<STRING, {}>", value.sql()),
        }
    }

    /// Whether the shape is a scalar (built by the flat column builders).
    pub(crate) fn is_leaf(&self) -> bool {
        matches!(self, Self::Leaf(..))
    }
}

fn refused(f: &Field) -> KrishivError {
    unsupported(format!(
        "the JSON data source with a column of type {}",
        spark_type_name(f.data_type())
    ))
}

/// One converted value of any shape.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum NVal {
    Null,
    Leaf(Val),
    Struct(Vec<NVal>),
    List(Vec<NVal>),
    Map(Vec<(String, NVal)>),
}

/// Why a value did not convert.
#[derive(Debug)]
pub(crate) enum Fail<'r> {
    /// Kept with its bad parts null; the record is malformed (the error is
    /// the first cause, for FAILFAST).
    Partial(NVal, Option<Cause<'r>>),
    /// Not kept: the value is null and the record malformed.
    Whole(Option<Cause<'r>>),
    /// The scan fails (an unsupported conversion, a region time zone).
    Fatal(KrishivError),
}

impl From<KrishivError> for Fail<'_> {
    fn from(e: KrishivError) -> Self {
        // `JacksonParser.parse` lets a `SparkUpgradeException` through
        // whatever the parse mode (`timeParserPolicy=EXCEPTION`).
        if matches!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE" | "INVALID_TIMEZONE"
        ) || is_parse_by_new_parser(&e)
        {
            Self::Fatal(e)
        } else {
            Self::Whole(Some(Cause::Raised(Box::new(e))))
        }
    }
}

impl From<Conv> for Fail<'_> {
    fn from(c: Conv) -> Self {
        match c {
            Conv::Malformed => Self::Whole(None),
            Conv::Fatal(e) => e.into(),
        }
    }
}

/// The first cause seen in a value.
pub(crate) fn first<'r>(bad: &mut Option<Option<Cause<'r>>>, cause: Option<Cause<'r>>) {
    if bad.is_none() {
        *bad = Some(cause);
    }
}

impl JsonConverter<'_> {
    /// `v` (absent when the member is missing) as a value of `shape`, for
    /// the member `name` (`None` in an array) of a record whose text is `record`.
    ///
    /// # Errors
    /// [`Fail`], as the module docs describe.
    pub(crate) fn value<'r>(
        &self,
        shape: &'r Shape,
        name: Option<&'r str>,
        v: Option<&'r JVal>,
        record: &str,
    ) -> Result<NVal, Fail<'r>> {
        let Some(v) = v else {
            return Ok(NVal::Null);
        };
        if matches!(v, JVal::Null) {
            return Ok(NVal::Null);
        }
        match (shape, v) {
            (Shape::Leaf(kind, target), _) => {
                match self.convert(kind, name, target, Some(v), record)? {
                    Val::Null => Ok(NVal::Null),
                    val => Ok(NVal::Leaf(val)),
                }
            }
            (Shape::Struct(fields, index), JVal::Object(members, ..)) => {
                self.object(fields, index, members, record)
            }
            (Shape::List(element), JVal::Array(items, _)) => {
                let mut out = Vec::with_capacity(items.len());
                let mut bad = None;
                for item in items {
                    match self.value(element, None, Some(item), record) {
                        Ok(x) => out.push(x),
                        Err(Fail::Partial(x, cause)) => {
                            out.push(x);
                            first(&mut bad, cause);
                        }
                        Err(e) => return Err(e),
                    }
                }
                match bad {
                    Some(cause) => Err(Fail::Partial(NVal::List(out), cause)),
                    None => Ok(NVal::List(out)),
                }
            }
            (Shape::Map(value), JVal::Object(members, ..)) => {
                let mut out = Vec::with_capacity(members.len());
                let mut bad = None;
                for (k, item) in members {
                    // A key shows a lone surrogate as `?`, as Spark's UTF-8 string does.
                    let key = || shown_name(k, self.keyed_names).into_owned();
                    match self.value(value, Some(k), Some(item), record) {
                        Ok(x) => out.push((key(), x)),
                        Err(Fail::Partial(x, cause)) => {
                            out.push((key(), x));
                            first(&mut bad, cause);
                        }
                        // A value that fails fails the map, with the count
                        // check's error (below): no class.
                        Err(Fail::Whole(_)) => return Err(Fail::Whole(None)),
                        // `JacksonParser.convertMap` catches every `NonFatal` value error under
                        // `spark.sql.json.enablePartialResults` (always on here), the upgrade
                        // error of `timeParserPolicy=EXCEPTION` too, and skips the value; the
                        // map's `ArrayBasedMapData` then fails its key and value count check,
                        // which the enclosing field reads as a bad value: NULL, the record
                        // malformed (Spark 4.3.0 and 3.5.7 runs; `from_json` alike). When the
                        // value is a struct or array and the error comes
                        // from inside it, Jackson stays inside the value and the converters
                        // above read on from there, so later members of the enclosing objects
                        // read NULL or another object's value (Spark 4.3.0 run of
                        // `tests/scripts/probe_time_parser_exception_5.scala`): the decoder
                        // reads such a record again (`super::moved`).
                        Err(Fail::Fatal(e)) if is_parse_by_new_parser(&e) => {
                            if !value.is_leaf() {
                                self.moved.set(true);
                            }
                            return Err(Fail::Whole(None));
                        }
                        Err(e) => return Err(e),
                    }
                }
                match bad {
                    Some(cause) => Err(Fail::Partial(NVal::Map(out), cause)),
                    None => Ok(NVal::Map(out)),
                }
            }
            (_, JVal::Broken(_)) => Err(Fail::Whole(None)),
            // The wrong JSON kind for a struct, array or map.
            _ => Err(Fail::Whole(Some(Cause::Nested(name, shape, v)))),
        }
    }

    /// An object's members as a struct of `fields`: a member that fails
    /// outright is null (or keeps the earlier value of a repeated one), and
    /// the struct is then partial.
    pub(crate) fn object<'r>(
        &self,
        fields: &'r [(String, Shape)],
        index: &HashMap<String, usize>,
        members: &'r [(String, JVal)],
        record: &str,
    ) -> Result<NVal, Fail<'r>> {
        let mut out = vec![NVal::Null; fields.len()];
        let mut bad = None;
        for (k, v) in members {
            let Some(&i) = index.get(k) else {
                continue;
            };
            match self.value(&fields[i].1, Some(k), Some(v), record) {
                Ok(x) => out[i] = x,
                Err(Fail::Partial(x, cause)) => {
                    out[i] = x;
                    first(&mut bad, cause);
                }
                // An earlier value of a repeated member stays, unless the
                // failed one is rescued: the column must not show both.
                Err(Fail::Whole(cause)) => {
                    if self.rescuing {
                        out[i] = NVal::Null;
                    }
                    first(&mut bad, cause);
                }
                Err(e @ Fail::Fatal(_)) => return Err(e),
            }
        }
        match bad {
            Some(cause) => Err(Fail::Partial(NVal::Struct(out), cause)),
            None => Ok(NVal::Struct(out)),
        }
    }
}

/// An approximate size of a value, for the decoder's memory account.
pub(crate) fn size_of(v: &NVal) -> usize {
    match v {
        NVal::Null => 1,
        NVal::Leaf(Val::Text(s)) => s.len() + 16,
        NVal::Leaf(Val::Bytes(b)) => b.len() + 16,
        NVal::Leaf(_) => 16,
        NVal::Struct(vs) | NVal::List(vs) => 24 + vs.iter().map(size_of).sum::<usize>(),
        NVal::Map(kv) => {
            24 + kv
                .iter()
                .map(|(k, v)| k.len() + 16 + size_of(v))
                .sum::<usize>()
        }
    }
}

/// The Arrow array of `dt` holding `vals` (one per row).
///
/// # Errors
/// An internal error when Arrow refuses the arrays (a schema the shape
/// check let through).
pub(crate) fn build(dt: &DataType, vals: Vec<NVal>) -> Result<ArrayRef, KrishivError> {
    let rows = vals.len();
    if rows == 0 {
        return Ok(new_null_array(dt, 0));
    }
    let arrow = |e: arrow_schema::ArrowError| internal(format!("a JSON {dt} column: {e}"));
    Ok(match dt {
        DataType::Struct(fields) => {
            let valid: Vec<bool> = vals.iter().map(|v| matches!(v, NVal::Struct(_))).collect();
            let mut children: Vec<Vec<NVal>> = (0..fields.len())
                .map(|_| Vec::with_capacity(rows))
                .collect();
            for v in vals {
                match v {
                    NVal::Struct(parts) => {
                        for (child, part) in children.iter_mut().zip(parts) {
                            child.push(part);
                        }
                    }
                    _ => children.iter_mut().for_each(|c| c.push(NVal::Null)),
                }
            }
            let arrays = fields
                .iter()
                .zip(children)
                .map(|(f, c)| build(f.data_type(), c))
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(
                StructArray::try_new_with_length(fields.clone(), arrays, nulls(&valid), rows)
                    .map_err(arrow)?,
            )
        }
        DataType::List(element) => {
            let (lengths, valid, items) = flatten(vals, |v| match v {
                NVal::List(items) => Some(items),
                _ => None,
            });
            let offsets = i32_offsets(lengths, items.len())?;
            let child = build(element.data_type(), items)?;
            Arc::new(
                ListArray::try_new(Arc::clone(element), offsets, child, nulls(&valid))
                    .map_err(arrow)?,
            )
        }
        DataType::LargeList(element) => {
            let (lengths, valid, items) = flatten(vals, |v| match v {
                NVal::List(items) => Some(items),
                _ => None,
            });
            let child = build(element.data_type(), items)?;
            Arc::new(
                LargeListArray::try_new(
                    Arc::clone(element),
                    OffsetBuffer::from_lengths(lengths),
                    child,
                    nulls(&valid),
                )
                .map_err(arrow)?,
            )
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(internal("a map without key and value fields"));
            };
            let (Some(kf), Some(vf)) = (kv.first(), kv.get(1)) else {
                return Err(internal("a map without key and value fields"));
            };
            let (lengths, valid, pairs) = flatten(vals, |v| match v {
                NVal::Map(pairs) => Some(pairs),
                _ => None,
            });
            let offsets = i32_offsets(lengths, pairs.len())?;
            let (keys, values): (Vec<NVal>, Vec<NVal>) = pairs
                .into_iter()
                .map(|(k, v)| (NVal::Leaf(Val::Text(k)), v))
                .unzip();
            let n = keys.len();
            let entries_array = StructArray::try_new_with_length(
                Fields::from(vec![Arc::clone(kf), Arc::clone(vf)]),
                vec![build(kf.data_type(), keys)?, build(vf.data_type(), values)?],
                None,
                n,
            )
            .map_err(arrow)?;
            Arc::new(
                MapArray::try_new(
                    Arc::clone(entries),
                    offsets,
                    entries_array,
                    nulls(&valid),
                    *sorted,
                )
                .map_err(arrow)?,
            )
        }
        _ => {
            let mut c = Column::new(dt)?;
            for v in &vals {
                match v {
                    NVal::Leaf(x) => c.append(x),
                    _ => c.append_null(),
                }
            }
            c.finish()
        }
    })
}

/// List-like values flattened: the length and validity of each value, the
/// items.
type Flat<T> = (Vec<usize>, Vec<bool>, Vec<T>);

/// The lengths, validity and flattened items of list-like values.
fn flatten<T>(vals: Vec<NVal>, items_of: impl Fn(NVal) -> Option<Vec<T>>) -> Flat<T> {
    let mut lengths = Vec::with_capacity(vals.len());
    let mut valid = Vec::with_capacity(vals.len());
    let mut out = Vec::new();
    for v in vals {
        match items_of(v) {
            Some(items) => {
                lengths.push(items.len());
                valid.push(true);
                out.extend(items);
            }
            None => {
                lengths.push(0);
                valid.push(false);
            }
        }
    }
    (lengths, valid, out)
}

/// 32-bit offsets of `lengths` (totalling `total` items).
///
/// # Errors
/// Internal error past 2^31 items in one batch.
fn i32_offsets(lengths: Vec<usize>, total: usize) -> Result<OffsetBuffer<i32>, KrishivError> {
    if i32::try_from(total).is_err() {
        return Err(internal(
            "a JSON array column over 2^31 elements in one batch",
        ));
    }
    Ok(OffsetBuffer::from_lengths(lengths))
}

/// The null buffer of `valid`, or none when every row is valid.
fn nulls(valid: &[bool]) -> Option<NullBuffer> {
    (!valid.iter().all(|v| *v)).then(|| NullBuffer::from(valid.to_vec()))
}
