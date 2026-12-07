// SPDX-License-Identifier: Apache-2.0
//! `INTERVAL` literals: values, units and `FROM ... TO ...` ranges.

use super::{Fail, PR, Parser};
use crate::ast::{Interval, IntervalValue, Literal, NumKind};
use crate::lexer::{Sym, TokenKind, unescape_string};

/// Spark's `unitInUnitToUnit`.
const UNIT_TO_UNIT: &[&str] = &["SECOND", "MINUTE", "HOUR", "DAY", "MONTH", "YEAR"];

const INTERVAL_UNITS: &[&str] = &[
    "NANOSECOND",
    "NANOSECONDS",
    "MICROSECOND",
    "MICROSECONDS",
    "MILLISECOND",
    "MILLISECONDS",
    "SECOND",
    "SECONDS",
    "MINUTE",
    "MINUTES",
    "HOUR",
    "HOURS",
    "DAY",
    "DAYS",
    "WEEK",
    "WEEKS",
    "MONTH",
    "MONTHS",
    "YEAR",
    "YEARS",
];

impl Parser<'_> {
    /// `INTERVAL` followed by a value (`intervalValue`: an integer, a
    /// decimal or a string).
    /// A signed number with no unit after it is no interval: `interval - 1`
    /// is the column `interval` minus one, as Spark reads it (`INTERVAL` is
    /// not reserved even when keywords are enforced).
    pub(super) fn interval_follows(&self) -> bool {
        let Some(len) = self.interval_value_len(1) else {
            return false;
        };
        let signed_number = (self.sym_at(1, Sym::Plus) || self.sym_at(1, Sym::Minus))
            && matches!(self.kind(2), Some(TokenKind::Number(_)));
        !signed_number || self.any_kw_at(1 + len, INTERVAL_UNITS)
    }

    /// `[+|-] (integer | decimal | string)` at offset `n`: its length in
    /// tokens.
    fn interval_value_len(&self, n: usize) -> Option<usize> {
        let sign = usize::from(self.sym_at(n, Sym::Plus) || self.sym_at(n, Sym::Minus));
        let number = matches!(
            self.kind(n + sign),
            Some(TokenKind::Number(NumKind::Int | NumKind::Decimal))
        );
        let mut len = sign + usize::from(number);
        if !number {
            while self.single_string_at(n + len) {
                len += 1;
            }
        }
        (len > sign).then_some(len)
    }

    fn interval_value(&mut self) -> PR<IntervalValue> {
        let start = self.start();
        let negative = self.sym_at(0, Sym::Minus);
        self.pos += usize::from(negative || self.sym_at(0, Sym::Plus));
        let (value, is_string) = match self.kind(0) {
            Some(TokenKind::Number(_)) => {
                let v = self.text(0).to_owned();
                self.bump();
                (v, false)
            }
            // `interval_follows` / `interval_value_len` checked the shape.
            _ => (self.string_lit().ok_or(Fail::Syntax)?, true),
        };
        Ok(IntervalValue {
            negative,
            value,
            is_string,
            span: self.span_from(start),
        })
    }

    fn interval_unit(&mut self) -> PR<String> {
        if !self.any_kw_at(0, INTERVAL_UNITS) {
            return self.fail();
        }
        let unit = self.text(0).to_ascii_lowercase();
        self.bump();
        Ok(unit)
    }

    /// `INTERVAL value unit [value unit ...]`, `INTERVAL value unit TO
    /// unit`, or the typed literal `INTERVAL 'text'`. A second interval
    /// after the first (Spark's `errorCapturing...Interval`) is kept as
    /// `trailing`.
    #[inline(never)]
    pub(super) fn interval(&mut self) -> PR<Literal> {
        let start = self.start();
        let keyword = self.keyword_ident();
        let single = self.interval_value_len(0) == Some(1) && self.single_string_at(0);
        if single && !self.any_kw_at(1, INTERVAL_UNITS) {
            let value = unescape_string(self.text(0), !self.opts.escaped_string_literals, false);
            self.bump();
            return Ok(Literal::Typed {
                type_name: keyword,
                value,
            });
        }
        let ranged = self.interval_range_at(0);
        let mut interval = self.interval_part(start)?;
        let trailing = if ranged {
            self.interval_range_at(0) || self.interval_group_at(0)
        } else {
            self.interval_range_at(0)
        };
        if trailing {
            let at = self.start();
            interval.trailing = Some(Box::new(self.interval_part(at)?));
        }
        interval.span = self.span_from(start);
        Ok(Literal::Interval(Box::new(interval)))
    }

    /// `value from TO to` at offset `n`.
    fn interval_range_at(&self, n: usize) -> bool {
        self.interval_value_len(n).is_some_and(|k| {
            self.any_kw_at(n + k, UNIT_TO_UNIT)
                && self.kw_at(n + k + 1, "TO")
                && self.any_kw_at(n + k + 2, UNIT_TO_UNIT)
        })
    }

    /// `value unit` at offset `n`.
    fn interval_group_at(&self, n: usize) -> bool {
        self.interval_value_len(n)
            .is_some_and(|k| self.any_kw_at(n + k, INTERVAL_UNITS))
    }

    /// One `value from TO to`, or `value unit` groups up to a range.
    fn interval_part(&mut self, start: usize) -> PR<Interval> {
        let mut units = vec![];
        let mut range = None;
        if self.interval_range_at(0) {
            let value = self.interval_value()?;
            let from = self.interval_unit()?;
            self.bump();
            range = Some((value, from, self.interval_unit()?));
        } else {
            loop {
                let value = self.interval_value()?;
                units.push((value, self.interval_unit()?));
                if !self.interval_group_at(0) || self.interval_range_at(0) {
                    break;
                }
            }
        }
        Ok(Interval {
            units,
            range,
            trailing: None,
            span: self.span_from(start),
        })
    }
}
