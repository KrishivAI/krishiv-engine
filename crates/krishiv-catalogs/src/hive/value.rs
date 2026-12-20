// SPDX-License-Identifier: Apache-2.0
//! A Thrift value of any shape, read and written field for field (design `0.4-hms-glue.md` §4). The metastore's
//! `alter_table` replaces the whole `Table`, so a writer that read it through the typed structs of
//! [`types`](super::types), which keep only what a read needs, would drop every field it skipped (privileges,
//! owner type, catalog name, sort columns, skew, a newer metastore's additions). The swap reads the table as a
//! [`TValue`] instead, changes the two fields it owns (`sd` and `parameters`) and sends the rest back as it came.
//!
//! Reading spends the call's element budget before anything is allocated, as the typed readers do, and refuses
//! nesting past the client's depth limit. Strings are kept as bytes, so a value that is not UTF-8 goes back
//! unchanged.

use std::collections::BTreeMap;

use thrift::protocol::{
    TFieldIdentifier, TInputProtocol, TListIdentifier, TMapIdentifier, TOutputProtocol,
    TSetIdentifier, TStructIdentifier, TType,
};
use thrift::{ProtocolError, ProtocolErrorKind, Result};

use super::limits::Budget;

/// One Thrift value.
#[derive(Debug, Clone, PartialEq)]
pub enum TValue {
    /// `bool`.
    Bool(bool),
    /// `byte`.
    I8(i8),
    /// `i16`.
    I16(i16),
    /// `i32` (and enums).
    I32(i32),
    /// `i64`.
    I64(i64),
    /// `double`.
    Double(f64),
    /// `string` or `binary`, as the bytes on the wire.
    Bytes(Vec<u8>),
    /// A struct: its fields in the order they came, by id.
    Struct(Vec<(i16, TValue)>),
    /// `list<T>`: the element type and the elements.
    List(TType, Vec<TValue>),
    /// `set<T>`.
    Set(TType, Vec<TValue>),
    /// `map<K, V>`: the key and value types and the entries in wire order.
    Map(TType, TType, Vec<(TValue, TValue)>),
}

impl TValue {
    /// A string value.
    #[must_use]
    pub fn string(s: &str) -> Self {
        Self::Bytes(s.as_bytes().to_vec())
    }

    /// A `map<string, string>`.
    #[must_use]
    pub fn string_map(map: &BTreeMap<String, String>) -> Self {
        Self::Map(
            TType::String,
            TType::String,
            map.iter()
                .map(|(k, v)| (Self::string(k), Self::string(v)))
                .collect(),
        )
    }

    /// The wire type of this value.
    #[must_use]
    pub fn ttype(&self) -> TType {
        match self {
            Self::Bool(_) => TType::Bool,
            Self::I8(_) => TType::I08,
            Self::I16(_) => TType::I16,
            Self::I32(_) => TType::I32,
            Self::I64(_) => TType::I64,
            Self::Double(_) => TType::Double,
            Self::Bytes(_) => TType::String,
            Self::Struct(_) => TType::Struct,
            Self::List(..) => TType::List,
            Self::Set(..) => TType::Set,
            Self::Map(..) => TType::Map,
        }
    }

    /// A struct's field `id`.
    #[must_use]
    pub fn field(&self, id: i16) -> Option<&TValue> {
        match self {
            Self::Struct(fields) => fields.iter().find(|(i, _)| *i == id).map(|(_, v)| v),
            _ => None,
        }
    }

    /// Sets a struct's field `id` (replacing it in place, or appending it); a non-struct is left as it is.
    pub fn set_field(&mut self, id: i16, value: TValue) {
        if let Self::Struct(fields) = self {
            match fields.iter_mut().find(|(i, _)| *i == id) {
                Some(slot) => slot.1 = value,
                None => fields.push((id, value)),
            }
        }
    }

    /// The value as a UTF-8 string.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Bytes(b) => std::str::from_utf8(b).ok(),
            _ => None,
        }
    }

    /// A `map<string, string>` as a map; `None` for any other shape or an entry that is not UTF-8.
    #[must_use]
    pub fn as_string_map(&self) -> Option<BTreeMap<String, String>> {
        let Self::Map(key_type, value_type, entries) = self else {
            return None;
        };
        // An empty map has no entry to check: its header says what it was declared to hold.
        if *key_type != TType::String || *value_type != TType::String {
            return None;
        }
        entries
            .iter()
            .map(|(k, v)| Some((k.as_str()?.to_owned(), v.as_str()?.to_owned())))
            .collect()
    }

    /// Reads one value of wire type `t`, at most `depth` levels deep.
    pub(crate) fn read(
        p: &mut dyn TInputProtocol,
        t: TType,
        budget: &Budget,
        depth: usize,
    ) -> Result<Self> {
        let deeper = || {
            depth.checked_sub(1).ok_or_else(|| {
                thrift::Error::Protocol(ProtocolError::new(
                    ProtocolErrorKind::DepthLimit,
                    "a value nested too deep",
                ))
            })
        };
        Ok(match t {
            TType::Bool => Self::Bool(p.read_bool()?),
            TType::I08 => Self::I8(p.read_i8()?),
            TType::I16 => Self::I16(p.read_i16()?),
            TType::I32 => Self::I32(p.read_i32()?),
            TType::I64 => Self::I64(p.read_i64()?),
            TType::Double => Self::Double(p.read_double()?),
            TType::String => Self::Bytes(p.read_bytes()?),
            TType::Struct => {
                let depth = deeper()?;
                p.read_struct_begin()?;
                let mut fields = Vec::new();
                loop {
                    let f = p.read_field_begin()?;
                    if f.field_type == TType::Stop {
                        break;
                    }
                    budget.take_elements(1)?;
                    let v = Self::read(p, f.field_type, budget, depth)?;
                    fields.push((f.id.unwrap_or(0), v));
                    p.read_field_end()?;
                }
                p.read_struct_end()?;
                Self::Struct(fields)
            }
            TType::List => {
                let depth = deeper()?;
                let h = p.read_list_begin()?;
                let items = read_items(p, h.size, h.element_type, budget, depth)?;
                p.read_list_end()?;
                Self::List(h.element_type, items)
            }
            TType::Set => {
                let depth = deeper()?;
                let h = p.read_set_begin()?;
                let items = read_items(p, h.size, h.element_type, budget, depth)?;
                p.read_set_end()?;
                Self::Set(h.element_type, items)
            }
            TType::Map => {
                let depth = deeper()?;
                let h = p.read_map_begin()?;
                let n = usize::try_from(h.size).map_err(|_| negative())?;
                let (Some(k), Some(v)) = (h.key_type, h.value_type) else {
                    if n == 0 {
                        p.read_map_end()?;
                        return Ok(Self::Map(TType::String, TType::String, Vec::new()));
                    }
                    return Err(invalid("a map without element types"));
                };
                budget.take_elements(n)?;
                let mut entries = Vec::with_capacity(n.min(1024));
                for _ in 0..n {
                    let key = Self::read(p, k, budget, depth)?;
                    let value = Self::read(p, v, budget, depth)?;
                    entries.push((key, value));
                }
                p.read_map_end()?;
                Self::Map(k, v, entries)
            }
            other => return Err(invalid(&format!("a value of wire type {other:?}"))),
        })
    }

    /// Writes this value (a struct's fields in their order).
    pub(crate) fn write(&self, o: &mut dyn TOutputProtocol) -> Result<()> {
        match self {
            Self::Bool(b) => o.write_bool(*b),
            Self::I8(b) => o.write_i8(*b),
            Self::I16(n) => o.write_i16(*n),
            Self::I32(n) => o.write_i32(*n),
            Self::I64(n) => o.write_i64(*n),
            Self::Double(d) => o.write_double(*d),
            Self::Bytes(b) => o.write_bytes(b),
            Self::Struct(fields) => {
                o.write_struct_begin(&TStructIdentifier::new("value"))?;
                write_fields(o, fields)?;
                o.write_field_stop()?;
                o.write_struct_end()
            }
            Self::List(t, items) => {
                o.write_list_begin(&TListIdentifier::new(*t, len(items.len())?))?;
                for item in items {
                    check_type(*t, item)?;
                    item.write(o)?;
                }
                o.write_list_end()
            }
            Self::Set(t, items) => {
                o.write_set_begin(&TSetIdentifier::new(*t, len(items.len())?))?;
                for item in items {
                    check_type(*t, item)?;
                    item.write(o)?;
                }
                o.write_set_end()
            }
            Self::Map(k, v, entries) => {
                o.write_map_begin(&TMapIdentifier::new(*k, *v, len(entries.len())?))?;
                for (key, value) in entries {
                    check_type(*k, key)?;
                    check_type(*v, value)?;
                    key.write(o)?;
                    value.write(o)?;
                }
                o.write_map_end()
            }
        }
    }
}

/// Writes `fields` as the fields of the struct being written (no begin, no stop).
pub(crate) fn write_fields(o: &mut dyn TOutputProtocol, fields: &[(i16, TValue)]) -> Result<()> {
    for (id, value) in fields {
        o.write_field_begin(&TFieldIdentifier::new("f", value.ttype(), *id))?;
        value.write(o)?;
        o.write_field_end()?;
    }
    Ok(())
}

fn read_items(
    p: &mut dyn TInputProtocol,
    size: i32,
    t: TType,
    budget: &Budget,
    depth: usize,
) -> Result<Vec<TValue>> {
    let n = usize::try_from(size).map_err(|_| negative())?;
    budget.take_elements(n)?;
    let mut items = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        items.push(TValue::read(p, t, budget, depth)?);
    }
    Ok(items)
}

fn check_type(expected: TType, value: &TValue) -> Result<()> {
    if value.ttype() == expected {
        Ok(())
    } else {
        Err(invalid(
            "a container element of another type than its header",
        ))
    }
}

fn len(n: usize) -> Result<i32> {
    i32::try_from(n).map_err(|_| invalid("a container too long to send"))
}

fn negative() -> thrift::Error {
    thrift::Error::Protocol(ProtocolError::new(
        ProtocolErrorKind::NegativeSize,
        "a container with a negative length",
    ))
}

fn invalid(what: &str) -> thrift::Error {
    thrift::Error::Protocol(ProtocolError::new(
        ProtocolErrorKind::InvalidData,
        what.to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use thrift::protocol::{TBinaryInputProtocol, TBinaryOutputProtocol};

    use super::*;

    fn round_trip(v: &TValue, max_elements: usize, depth: usize) -> Result<TValue> {
        let mut bytes = Vec::new();
        {
            let mut o = TBinaryOutputProtocol::new(Cursor::new(&mut bytes), true);
            v.write(&mut o)?;
        }
        let budget = Budget::new(std::time::Duration::from_secs(5), 1 << 20, max_elements);
        budget.begin();
        let mut p = TBinaryInputProtocol::new(Cursor::new(bytes), true);
        TValue::read(&mut p, v.ttype(), &budget, depth)
    }

    fn sample() -> TValue {
        TValue::Struct(vec![
            (1, TValue::string("t")),
            (4, TValue::I32(7)),
            (14, TValue::Bool(true)),
            (19, TValue::I64(-1)),
            (22, TValue::I8(3)),
            (30, TValue::Double(1.5)),
            (31, TValue::I16(2)),
            (
                8,
                TValue::List(
                    TType::Struct,
                    vec![TValue::Struct(vec![(1, TValue::string("dt"))])],
                ),
            ),
            (
                9,
                TValue::string_map(&BTreeMap::from([("k".to_owned(), "v".to_owned())])),
            ),
            (
                40,
                TValue::Set(TType::String, vec![TValue::Bytes(vec![0xff])]),
            ),
        ])
    }

    #[test]
    fn every_shape_comes_back_as_it_went() {
        let v = sample();
        assert_eq!(round_trip(&v, 100, 8).unwrap(), v);
        assert_eq!(v.field(1).and_then(TValue::as_str), Some("t"));
        assert_eq!(
            v.field(9).and_then(TValue::as_string_map).unwrap()["k"],
            "v"
        );
        // Not UTF-8: kept as bytes, not a string.
        let set = v.field(40).unwrap();
        assert!(matches!(set, TValue::Set(..)));
        assert_eq!(TValue::Bytes(vec![0xff]).as_str(), None);
    }

    #[test]
    fn set_field_replaces_in_place_or_appends() {
        let mut v = sample();
        v.set_field(4, TValue::I32(8));
        v.set_field(50, TValue::Bool(false));
        let TValue::Struct(fields) = &v else { panic!() };
        assert_eq!(fields[1], (4, TValue::I32(8)));
        assert_eq!(fields.last().unwrap(), &(50, TValue::Bool(false)));
        let mut not_struct = TValue::I32(1);
        not_struct.set_field(1, TValue::I32(2));
        assert_eq!(not_struct, TValue::I32(1));
        assert_eq!(not_struct.field(1), None);
        assert_eq!(TValue::I32(1).as_string_map(), None);
    }

    #[test]
    fn limits_hold_while_reading() {
        let v = sample();
        // Too many elements: refused before anything is allocated.
        assert!(round_trip(&v, 3, 8).is_err());
        // Too deep: the list inside a struct inside a struct needs three levels.
        assert!(round_trip(&v, 100, 2).is_err());
    }

    #[test]
    fn a_mistyped_element_is_not_sent() {
        let bad = TValue::List(TType::I32, vec![TValue::string("x")]);
        let mut bytes = Vec::new();
        let mut o = TBinaryOutputProtocol::new(Cursor::new(&mut bytes), true);
        assert!(bad.write(&mut o).is_err());
        let bad_map = TValue::Map(
            TType::String,
            TType::String,
            vec![(TValue::I32(1), TValue::string("v"))],
        );
        assert!(bad_map.write(&mut o).is_err());
        let bad_set = TValue::Set(TType::I64, vec![TValue::I32(1)]);
        assert!(bad_set.write(&mut o).is_err());
    }

    #[test]
    fn an_empty_map_without_types_reads_as_empty() {
        let empty = TValue::Map(TType::String, TType::String, Vec::new());
        assert_eq!(round_trip(&empty, 10, 4).unwrap(), empty);
    }
}
