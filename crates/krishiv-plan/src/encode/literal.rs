// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding of a literal value.

use std::sync::Arc;

use krishiv_common::secret::{OptionValue, SecretUrl};

use super::Encoder;
use crate::{DayTimeField, Literal, YearMonthField};

impl Encoder<'_, '_> {
    /// A literal: its kind's tag, then its value.
    pub(super) fn literal(&mut self, v: &Literal) {
        match v {
            Literal::Null(t) => {
                self.u8(1);
                match t {
                    None => self.u8(0),
                    Some(t) => {
                        self.u8(1);
                        self.data_type(t);
                    }
                }
            }
            Literal::Boolean(b) => {
                self.u8(2);
                self.bool(*b);
            }
            Literal::Byte(x) => {
                self.u8(3);
                self.put(&x.to_le_bytes());
            }
            Literal::Short(x) => {
                self.u8(4);
                self.put(&x.to_le_bytes());
            }
            Literal::Integer(x) => {
                self.u8(5);
                self.put(&x.to_le_bytes());
            }
            Literal::Long(x) => {
                self.u8(6);
                self.i64(*x);
            }
            Literal::Float(x) => {
                self.u8(7);
                self.u32(x.to_bits());
            }
            Literal::Double(x) => {
                self.u8(8);
                self.put(&x.to_bits().to_le_bytes());
            }
            Literal::Decimal {
                unscaled,
                data_type,
            } => {
                self.u8(9);
                self.put(&unscaled.to_le_bytes());
                self.u8(data_type.precision());
                self.u8(data_type.scale());
            }
            // A URL's credentials enter as keyed fingerprints, like an
            // option's (see the module docs).
            Literal::String(s) => match SecretUrl::parse(s) {
                Some(url) => {
                    self.u8(17);
                    self.option_value(&OptionValue::Url(url));
                }
                None => {
                    self.u8(10);
                    self.str(s);
                }
            },
            Literal::Binary(b) => {
                self.u8(11);
                self.bytes(b);
            }
            Literal::Map(pairs) => {
                self.u8(18);
                self.len(pairs.len());
                for (k, v) in pairs {
                    self.str(k);
                    self.str(v);
                }
            }
            Literal::Date(d) => {
                self.u8(12);
                self.put(&d.to_le_bytes());
            }
            Literal::Timestamp(us) => {
                self.u8(13);
                self.i64(*us);
            }
            Literal::TimestampNtz(us) => {
                self.u8(14);
                self.i64(*us);
            }
            Literal::YearMonthInterval { months, start, end } => {
                self.u8(15);
                self.put(&months.to_le_bytes());
                for f in [start, end] {
                    self.u8(match f {
                        YearMonthField::Year => 1,
                        YearMonthField::Month => 2,
                    });
                }
            }
            Literal::DayTimeInterval { micros, start, end } => {
                self.u8(16);
                self.i64(*micros);
                for f in [start, end] {
                    self.u8(match f {
                        DayTimeField::Day => 1,
                        DayTimeField::Hour => 2,
                        DayTimeField::Minute => 3,
                        DayTimeField::Second => 4,
                    });
                }
            }
            Literal::CalendarInterval {
                months,
                days,
                micros,
            } => {
                self.u8(19);
                self.put(&months.to_le_bytes());
                self.put(&days.to_le_bytes());
                self.i64(*micros);
            }
            // Nested values: the type, then the values (the type bounds the
            // depth, `Literal::array` and friends check it).
            Literal::Array {
                data_type,
                elements,
            } => {
                self.u8(20);
                self.lossless_type(&krishiv_types::DataType::Array(Arc::clone(data_type)));
                self.len(elements.len());
                for e in elements {
                    self.literal(e);
                }
            }
            Literal::KeyValueMap { data_type, entries } => {
                self.u8(21);
                self.lossless_type(&krishiv_types::DataType::Map(Arc::clone(data_type)));
                self.len(entries.len());
                for (k, v) in entries {
                    self.literal(k);
                    self.literal(v);
                }
            }
            Literal::Struct { data_type, fields } => {
                self.u8(22);
                self.lossless_type(&krishiv_types::DataType::Struct((**data_type).clone()));
                self.len(fields.len());
                for f in fields {
                    self.literal(f);
                }
            }
        }
    }
}
