// SPDX-License-Identifier: Apache-2.0
//! The single-field mutations of a [`Literal`].

use krishiv_types::{DataType, DecimalType};

use super::{Walk, flip};
use crate::{DayTimeField, Literal, YearMonthField};

pub(super) fn m_literal(v: &mut Literal, w: &mut Walk) -> bool {
    site!(w, flip(v, Literal::Integer(7), Literal::Integer(8)));
    match v {
        Literal::Null(t) => site!(
            w,
            *t = if t.is_some() {
                None
            } else {
                Some(DataType::Long)
            }
        ),
        Literal::Boolean(b) => site!(w, *b = !*b),
        Literal::Byte(x) => site!(w, *x = x.wrapping_add(1)),
        Literal::Short(x) => site!(w, *x = x.wrapping_add(1)),
        Literal::Integer(x) | Literal::Date(x) => site!(w, *x = x.wrapping_add(1)),
        Literal::Long(x) | Literal::Timestamp(x) | Literal::TimestampNtz(x) => {
            site!(w, *x = x.wrapping_add(1));
        }
        Literal::Float(x) => site!(w, *x = f32::from_bits(x.to_bits() ^ 1)),
        Literal::Double(x) => site!(w, *x = f64::from_bits(x.to_bits() ^ 1)),
        Literal::Decimal {
            unscaled,
            data_type,
        } => {
            site!(w, *unscaled += 1);
            site!(w, *data_type = DecimalType::try_new(12, 3).unwrap());
        }
        Literal::String(s) => site!(w, s.push('x')),
        Literal::Binary(b) => site!(w, b.push(0)),
        Literal::Map(pairs) => site!(w, pairs.push(("k".to_owned(), "v".to_owned()))),
        Literal::YearMonthInterval { months, start, end } => {
            site!(w, *months += 1);
            site!(w, flip(start, YearMonthField::Year, YearMonthField::Month));
            site!(w, flip(end, YearMonthField::Year, YearMonthField::Month));
        }
        Literal::DayTimeInterval { micros, start, end } => {
            site!(w, *micros += 1);
            site!(w, flip(start, DayTimeField::Day, DayTimeField::Hour));
            site!(w, flip(end, DayTimeField::Second, DayTimeField::Minute));
        }
        Literal::CalendarInterval {
            months,
            days,
            micros,
        } => {
            site!(w, *months += 1);
            site!(w, *days += 1);
            site!(w, *micros += 1);
        }
        Literal::Array { elements, .. } => {
            site!(w, elements.push(Literal::Integer(1)));
            for e in elements.iter_mut() {
                if m_literal(e, w) {
                    return true;
                }
            }
        }
        Literal::KeyValueMap { entries, .. } => {
            site!(w, entries.push((Literal::Integer(1), Literal::Integer(2))));
            for (k, v) in entries.iter_mut() {
                if m_literal(k, w) || m_literal(v, w) {
                    return true;
                }
            }
        }
        Literal::Struct { fields, .. } => {
            site!(w, fields.push(Literal::Integer(1)));
            for f in fields.iter_mut() {
                if m_literal(f, w) {
                    return true;
                }
            }
        }
    }
    false
}
