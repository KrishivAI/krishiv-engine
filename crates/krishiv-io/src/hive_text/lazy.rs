// SPDX-License-Identifier: Apache-2.0
//! The columns of one line as `LazySimpleSerDe` cuts them: every level of nesting has its own separator
//! byte, an array or struct takes one level and a map two.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, LargeListArray, ListArray, MapArray, StructArray};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, FieldRef, Fields};
use krishiv_common::error::KrishivError;

use super::options::{LEVELS, Lazy};
use super::value::Cell;
use crate::csv::convert::{Column, Val};
use crate::error::{Result, internal, unsupported};
use crate::text::spark_type_name;

/// The lengths and validity of a list or map column built so far.
struct Runs {
    offsets: Vec<i32>,
    valid: BooleanBufferBuilder,
}

impl Runs {
    fn new() -> Self {
        Self {
            offsets: vec![0],
            valid: BooleanBufferBuilder::new(0),
        }
    }

    fn push(&mut self, end: usize, valid: bool) -> Result<()> {
        let end = i32::try_from(end).map_err(|_| internal("a batch of more than 2^31 items"))?;
        self.offsets.push(end);
        self.valid.append(valid);
        Ok(())
    }

    fn finish(&mut self) -> (OffsetBuffer<i32>, NullBuffer) {
        let offsets = std::mem::replace(&mut self.offsets, vec![0]);
        (
            OffsetBuffer::new(offsets.into()),
            NullBuffer::new(self.valid.finish()),
        )
    }
}

/// Builds one column, or a part of one.
enum Node {
    Leaf(Cell, Column),
    List {
        field: FieldRef,
        large: bool,
        separator: u8,
        runs: Runs,
        len: usize,
        item: Box<Node>,
    },
    Map {
        entries: FieldRef,
        sorted: bool,
        separator: u8,
        key_separator: u8,
        runs: Runs,
        len: usize,
        key: (Cell, Column),
        value: Box<Node>,
    },
    Struct(Group, BooleanBufferBuilder),
}

/// The fields of a struct, or the columns of the table.
pub(super) struct Group {
    separator: u8,
    /// The table's fields in order: the builder of one that is read, nothing for the others.
    parts: Vec<Option<(usize, Node)>>,
    /// The fields read.
    fields: Fields,
    /// The last field takes the rest of the text: only the table's own columns, never a nested struct.
    last_takes_rest: bool,
}

fn refused(f: &Field) -> KrishivError {
    unsupported(format!(
        "a Hive text table with a column of type {}",
        spark_type_name(f.data_type())
    ))
}

/// The separator of a nesting level.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` past the last level, which Hive refuses in `CREATE TABLE`.
fn separator(lazy: &Lazy, level: usize) -> Result<u8> {
    lazy.separators.get(level).copied().ok_or_else(|| {
        unsupported(format!(
            "a Hive text table with columns nested past {LEVELS} separators"
        ))
    })
}

/// The cell of a scalar field, a map's key included.
fn leaf_cell(field: &Field, lazy: &Lazy) -> Result<Cell> {
    let cell = Cell::of(field)?;
    if cell == Cell::Timestamp && lazy.timestamp_formats {
        return Err(unsupported(
            "a Hive text table with timestamp.formats and a timestamp column",
        ));
    }
    Ok(cell)
}

impl Node {
    /// The builder of `out`, the read part of the table's field `table`.
    fn new(table: &Field, out: &Field, lazy: &Lazy, level: usize) -> Result<Self> {
        Ok(match (table.data_type(), out.data_type()) {
            (DataType::Struct(all), DataType::Struct(read)) => Self::Struct(
                Group::new(all, read, lazy, level)?,
                BooleanBufferBuilder::new(0),
            ),
            (DataType::List(all), DataType::List(read))
            | (DataType::LargeList(all), DataType::LargeList(read)) => Self::List {
                field: Arc::clone(read),
                large: matches!(out.data_type(), DataType::LargeList(_)),
                separator: separator(lazy, level)?,
                runs: Runs::new(),
                len: 0,
                item: Box::new(Self::new(all, read, lazy, level + 1)?),
            },
            (DataType::Map(all, _), DataType::Map(read, sorted)) => {
                let (DataType::Struct(all), DataType::Struct(kv)) =
                    (all.data_type(), read.data_type())
                else {
                    return Err(refused(out));
                };
                let ([_, all_value], [key, value]) = (&all[..], &kv[..]) else {
                    return Err(refused(out));
                };
                // Hive has no other keys than scalars.
                let cell = leaf_cell(key, lazy)?;
                Self::Map {
                    entries: Arc::clone(read),
                    sorted: *sorted,
                    separator: separator(lazy, level)?,
                    key_separator: separator(lazy, level + 1)?,
                    runs: Runs::new(),
                    len: 0,
                    key: (cell, Column::new(key.data_type())?),
                    value: Box::new(Self::new(all_value, value, lazy, level + 2)?),
                }
            }
            _ => {
                let cell = leaf_cell(out, lazy)?;
                Self::Leaf(cell, Column::new(out.data_type())?)
            }
        })
    }

    /// Appends the value of `raw`; `None` is a field the line does not have.
    fn append(&mut self, raw: Option<&[u8]>, lazy: &Lazy) -> Result<()> {
        // The NULL text is compared before escapes are taken out.
        let raw = raw.filter(|r| *r != &lazy.null[..]);
        match self {
            Self::Leaf(cell, column) => match raw.and_then(|r| cell.read(r, lazy.escape)) {
                Some(v) => column.append(&v),
                None => column.append_null(),
            },
            Self::List {
                separator,
                runs,
                len,
                item,
                ..
            } => {
                if let Some(raw) = raw.filter(|r| !r.is_empty()) {
                    for part in parts(raw, *separator, lazy.escape) {
                        item.append(Some(part), lazy)?;
                        *len += 1;
                    }
                }
                runs.push(*len, raw.is_some())?;
            }
            Self::Map {
                separator,
                key_separator,
                runs,
                len,
                key: (cell, keys),
                value,
                ..
            } => {
                if let Some(raw) = raw.filter(|r| !r.is_empty()) {
                    let mut seen = HashSet::new();
                    for entry in parts(raw, *separator, lazy.escape) {
                        let k = parts(entry, *key_separator, lazy.escape).next();
                        let k = k.unwrap_or_default();
                        // An entry without a key is dropped, and one whose key came before.
                        let Some(v) = Some(k)
                            .filter(|k| *k != &lazy.null[..])
                            .and_then(|k| cell.read(k, lazy.escape))
                        else {
                            continue;
                        };
                        if identity(&v).is_some_and(|k| !seen.insert(k)) {
                            continue;
                        }
                        keys.append(&v);
                        value.append(entry.get(k.len() + 1..), lazy)?;
                        *len += 1;
                    }
                }
                runs.push(*len, raw.is_some())?;
            }
            Self::Struct(group, valid) => {
                valid.append(raw.is_some());
                group.append(raw, lazy)?;
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<ArrayRef> {
        Ok(match self {
            Self::Leaf(_, column) => column.finish(),
            Self::List {
                field,
                large,
                runs,
                len,
                item,
                ..
            } => {
                *len = 0;
                let (offsets, nulls) = runs.finish();
                let (field, items) = (Arc::clone(field), item.finish()?);
                if *large {
                    let offsets = OffsetBuffer::from_lengths(offsets.lengths());
                    Arc::new(
                        LargeListArray::try_new(field, offsets, items, Some(nulls))
                            .map_err(|e| arrow(&e))?,
                    )
                } else {
                    Arc::new(
                        ListArray::try_new(field, offsets, items, Some(nulls))
                            .map_err(|e| arrow(&e))?,
                    )
                }
            }
            Self::Map {
                entries,
                sorted,
                runs,
                len,
                key: (_, keys),
                value,
                ..
            } => {
                *len = 0;
                let (offsets, nulls) = runs.finish();
                let DataType::Struct(kv) = entries.data_type() else {
                    return Err(internal("a map without key and value fields"));
                };
                let pairs =
                    StructArray::try_new(kv.clone(), vec![keys.finish(), value.finish()?], None)
                        .map_err(|e| arrow(&e))?;
                Arc::new(
                    MapArray::try_new(Arc::clone(entries), offsets, pairs, Some(nulls), *sorted)
                        .map_err(|e| arrow(&e))?,
                )
            }
            Self::Struct(group, valid) => {
                let nulls = NullBuffer::new(valid.finish());
                let rows = nulls.len();
                let columns = group.finish()?;
                Arc::new(
                    StructArray::try_new_with_length(
                        group.fields.clone(),
                        columns,
                        Some(nulls),
                        rows,
                    )
                    .map_err(|e| arrow(&e))?,
                )
            }
        })
    }
}

fn arrow(e: &arrow_schema::ArrowError) -> KrishivError {
    internal(format!("a Hive text column: {e}"))
}

/// What makes two map keys the same: the equality of Hive's key objects, where a NaN equals nothing
/// (`None`) and the two zeros are one key as doubles, but two as floats.
fn identity(v: &Val) -> Option<String> {
    Some(match v {
        Val::F32(f) if f.is_nan() => return None,
        Val::F64(f) if f.is_nan() => return None,
        Val::F64(f) => format!("{}", f + 0.0),
        _ => format!("{v:?}"),
    })
}

/// The pieces of `raw` between separators, at least one. A byte after an escape separates nothing.
fn parts(raw: &[u8], separator: u8, escape: Option<u8>) -> impl Iterator<Item = &[u8]> {
    let mut rest = Some(raw);
    std::iter::from_fn(move || {
        let now = rest?;
        let end = find(now, separator, escape);
        rest = end.and_then(|e| now.get(e + 1..));
        now.get(..end.unwrap_or(now.len()))
    })
}

fn find(raw: &[u8], separator: u8, escape: Option<u8>) -> Option<usize> {
    let Some(escape) = escape else {
        return memchr::memchr(separator, raw);
    };
    let mut at = 0;
    while let Some(&b) = raw.get(at) {
        // The separator is looked for first, so a separator that is also the escape separates.
        if b == separator {
            return Some(at);
        }
        at += if b == escape && at + 1 < raw.len() {
            2
        } else {
            1
        };
    }
    None
}

impl Group {
    /// The builders of the fields `read` of a struct (or table) that has `all` and separates them at `level`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a type a Hive text table cannot hold, `INTERNAL_ERROR` for a
    /// field that is not there.
    pub(super) fn new(all: &Fields, read: &Fields, lazy: &Lazy, level: usize) -> Result<Self> {
        let mut parts: Vec<Option<(usize, Node)>> = all.iter().map(|_| None).collect();
        for (out, f) in read.iter().enumerate() {
            let found = all
                .iter()
                .zip(&mut parts)
                .find(|(t, part)| t.name() == f.name() && part.is_none());
            let Some((table, part)) = found else {
                return Err(internal(format!("no column {} in a Hive table", f.name())));
            };
            *part = Some((out, Node::new(table, f, lazy, level + 1)?));
        }
        Ok(Self {
            separator: separator(lazy, level)?,
            parts,
            fields: read.clone(),
            last_takes_rest: level == 0 && lazy.last_takes_rest,
        })
    }

    /// Appends one row: fields the text does not have are NULL, more than the table has are dropped.
    pub(super) fn append(&mut self, raw: Option<&[u8]>, lazy: &Lazy) -> Result<()> {
        let mut rest = raw;
        let last = self.parts.len().saturating_sub(1);
        for (i, part) in self.parts.iter_mut().enumerate() {
            let field = rest.and_then(|now| {
                let end = if self.last_takes_rest && i == last {
                    None
                } else {
                    find(now, self.separator, lazy.escape)
                };
                rest = end.and_then(|e| now.get(e + 1..));
                now.get(..end.unwrap_or(now.len()))
            });
            if let Some((_, node)) = part {
                node.append(field, lazy)?;
            }
        }
        Ok(())
    }

    /// The columns read so far, in the order they were asked for.
    pub(super) fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let mut out: Vec<(usize, ArrayRef)> = self
            .parts
            .iter_mut()
            .flatten()
            .map(|(at, node)| Ok((*at, node.finish()?)))
            .collect::<Result<_>>()?;
        out.sort_by_key(|(at, _)| *at);
        Ok(out.into_iter().map(|(_, a)| a).collect())
    }
}
