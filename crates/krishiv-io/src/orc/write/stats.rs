// SPDX-License-Identifier: Apache-2.0
//! Column statistics of the ORC files Krishiv writes: collected per stripe, merged for the file.
//!
//! Readers skip data by them, so a value that cannot be given exactly (a NaN, a sum that
//! overflows) is left out and never approximated, except the bounds ORC has for long strings.

use super::proto::Message;

/// Longest string kept as an exact minimum or maximum (ORC's Java writer: 1,024 bytes).
const MAX_STRING: usize = 1024;

/// Statistics of one column over a stripe or a file.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ColumnStats {
    /// Rows that are not null.
    pub(super) values: u64,
    pub(super) has_null: bool,
    pub(super) typed: TypedStats,
}

impl ColumnStats {
    /// Bytes held: the struct, and the smallest and largest string in full.
    pub(super) fn held_bytes(&self) -> usize {
        let range = match &self.typed {
            TypedStats::String {
                range: Some((low, high)),
                ..
            } => low.capacity() + high.capacity(),
            _ => 0,
        };
        std::mem::size_of::<Self>() + range
    }
}

/// The part that depends on the type. `None` ranges mean that there was no value.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum TypedStats {
    /// A struct: only counts.
    None,
    Boolean {
        trues: u64,
    },
    Integer {
        range: Option<(i64, i64)>,
        /// `None` once it overflowed.
        sum: Option<i64>,
    },
    Double {
        range: Option<(f64, f64)>,
        sum: f64,
        nans: u64,
    },
    String {
        range: Option<(Vec<u8>, Vec<u8>)>,
        /// Total length in bytes.
        sum: i64,
    },
    Binary {
        sum: i64,
    },
    Decimal {
        range: Option<(i128, i128)>,
        /// `None` once it overflowed.
        sum: Option<i128>,
        scale: u32,
    },
    Date {
        range: Option<(i64, i64)>,
    },
    /// Microseconds since the Unix epoch.
    Timestamp {
        range: Option<(i64, i64)>,
    },
    /// Lengths of lists and maps.
    Collection {
        range: Option<(u64, u64)>,
        total: u64,
    },
}

fn widen<T: PartialOrd + Copy>(range: &mut Option<(T, T)>, low: T, high: T) {
    *range = Some(range.map_or((low, high), |(min, max)| {
        (
            if low < min { low } else { min },
            if high > max { high } else { max },
        )
    }));
}

fn widen_bytes(range: &mut Option<(Vec<u8>, Vec<u8>)>, low: &[u8], high: &[u8]) {
    match range {
        None => *range = Some((low.to_vec(), high.to_vec())),
        Some((min, max)) => {
            if low < min.as_slice() {
                *min = low.to_vec();
            }
            if high > max.as_slice() {
                *max = high.to_vec();
            }
        }
    }
}

impl TypedStats {
    /// The same kind of statistics, of no value.
    fn empty(&self) -> Self {
        match self {
            Self::None => Self::None,
            Self::Boolean { .. } => Self::Boolean { trues: 0 },
            Self::Integer { .. } => Self::integer(),
            Self::Double { .. } => Self::double(),
            Self::String { .. } => Self::string(),
            Self::Binary { .. } => Self::Binary { sum: 0 },
            Self::Decimal { scale, .. } => Self::decimal(*scale),
            Self::Date { .. } => Self::Date { range: None },
            Self::Timestamp { .. } => Self::Timestamp { range: None },
            Self::Collection { .. } => Self::collection(),
        }
    }

    pub(super) fn integer() -> Self {
        Self::Integer {
            range: None,
            sum: Some(0),
        }
    }

    pub(super) fn double() -> Self {
        Self::Double {
            range: None,
            sum: 0.0,
            nans: 0,
        }
    }

    pub(super) fn string() -> Self {
        Self::String {
            range: None,
            sum: 0,
        }
    }

    pub(super) fn decimal(scale: u32) -> Self {
        Self::Decimal {
            range: None,
            sum: Some(0),
            scale,
        }
    }

    pub(super) fn collection() -> Self {
        Self::Collection {
            range: None,
            total: 0,
        }
    }

    /// Adds integers: of an integer, date or timestamp column.
    pub(super) fn add_integers(&mut self, values: impl Iterator<Item = i64>) {
        match self {
            Self::Integer { range, sum } => {
                for v in values {
                    widen(range, v, v);
                    *sum = sum.and_then(|s| s.checked_add(v));
                }
            }
            Self::Date { range } | Self::Timestamp { range } => {
                values.for_each(|v| widen(range, v, v));
            }
            _ => {}
        }
    }

    pub(super) fn add_doubles(&mut self, values: impl Iterator<Item = f64>) {
        if let Self::Double { range, sum, nans } = self {
            for v in values {
                if v.is_nan() {
                    *nans += 1;
                } else {
                    widen(range, v, v);
                    *sum += v;
                }
            }
        }
    }

    pub(super) fn add_decimal(&mut self, v: i128) {
        if let Self::Decimal { range, sum, .. } = self {
            widen(range, v, v);
            *sum = sum.and_then(|s| s.checked_add(v));
        }
    }

    /// Adds a string or binary value.
    pub(super) fn add_bytes(&mut self, v: &[u8]) {
        match self {
            Self::String { range, sum } => {
                widen_bytes(range, v, v);
                *sum = sum.saturating_add_unsigned(v.len() as u64);
            }
            Self::Binary { sum } => *sum = sum.saturating_add_unsigned(v.len() as u64),
            _ => {}
        }
    }

    pub(super) fn add_trues(&mut self, n: usize) {
        if let Self::Boolean { trues } = self {
            *trues += n as u64;
        }
    }

    /// Adds the length of a list or map.
    pub(super) fn add_length(&mut self, n: u64) {
        if let Self::Collection { range, total } = self {
            widen(range, n, n);
            *total += n;
        }
    }

    fn merge(&mut self, other: &Self) {
        match (self, other) {
            (Self::Boolean { trues }, Self::Boolean { trues: t }) => *trues += t,
            (Self::Integer { range, sum }, Self::Integer { range: r, sum: s }) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
                *sum = sum.zip(*s).and_then(|(a, b)| a.checked_add(b));
            }
            (
                Self::Double { range, sum, nans },
                Self::Double {
                    range: r,
                    sum: s,
                    nans: n,
                },
            ) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
                *sum += s;
                *nans += n;
            }
            (Self::String { range, sum }, Self::String { range: r, sum: s }) => {
                if let Some((low, high)) = r {
                    widen_bytes(range, low, high);
                }
                *sum = sum.saturating_add(*s);
            }
            (Self::Binary { sum }, Self::Binary { sum: s }) => *sum = sum.saturating_add(*s),
            (
                Self::Decimal { range, sum, .. },
                Self::Decimal {
                    range: r, sum: s, ..
                },
            ) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
                *sum = sum.zip(*s).and_then(|(a, b)| a.checked_add(b));
            }
            (Self::Date { range }, Self::Date { range: r })
            | (Self::Timestamp { range }, Self::Timestamp { range: r }) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
            }
            (Self::Collection { range, total }, Self::Collection { range: r, total: t }) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
                *total += t;
            }
            _ => {}
        }
    }

    /// The typed message and its tag in `ColumnStatistics`. Without a value, or with a value
    /// readers could not compare with (NaN), there is none.
    fn message(&self) -> Option<(u32, Message)> {
        let mut m = Message::default();
        let tag = match self {
            Self::None => return None,
            Self::Boolean { trues } => {
                m.packed(1, [*trues]);
                5
            }
            Self::Integer { range, sum } => {
                let (min, max) = (*range)?;
                m.sint(1, min).sint(2, max);
                if let Some(sum) = sum {
                    m.sint(3, *sum);
                }
                2
            }
            Self::Double { range, sum, nans } => {
                if *nans > 0 {
                    return None;
                }
                let (min, max) = (*range)?;
                // -0.0 and 0.0 are equal here but not to every reader: cover both.
                m.double(1, if min == 0.0 { -0.0 } else { min });
                m.double(2, if max == 0.0 { 0.0 } else { max });
                m.double(3, *sum);
                3
            }
            Self::String { range, sum } => {
                let (min, max) = range.as_ref()?;
                // The statistics are protobuf strings, and Java readers take a missing bound
                // as a value, not as unknown: without both there is no message.
                let text = |s: &[u8]| std::str::from_utf8(s).is_ok();
                if !text(min) || !text(max) {
                    return None;
                }
                // The tag and bytes of each bound; a long one is shortened.
                let (low_tag, low) = if min.len() <= MAX_STRING {
                    (1, min.clone())
                } else {
                    (4, prefix(min).as_bytes().to_vec())
                };
                let (high_tag, high) = if max.len() <= MAX_STRING {
                    (2, max.clone())
                } else {
                    (5, upper_bound(max)?.into_bytes())
                };
                m.bytes(low_tag, &low).bytes(high_tag, &high).sint(3, *sum);
                4
            }
            Self::Binary { sum } => {
                m.sint(1, *sum);
                8
            }
            Self::Decimal { range, sum, scale } => {
                let (min, max) = (*range)?;
                m.bytes(1, decimal_text(min, *scale).as_bytes());
                m.bytes(2, decimal_text(max, *scale).as_bytes());
                if let Some(sum) = sum {
                    m.bytes(3, decimal_text(*sum, *scale).as_bytes());
                }
                6
            }
            Self::Date { range } => {
                let (min, max) = (*range)?;
                m.sint(1, min).sint(2, max);
                7
            }
            Self::Timestamp { range } => {
                // Milliseconds in UTC; readers take the maximum as the end of its millisecond.
                let (min, max) = (*range)?;
                m.sint(3, min.div_euclid(1000))
                    .sint(4, max.div_euclid(1000));
                9
            }
            Self::Collection { range, total } => {
                let (min, max) = (*range)?;
                m.uint(1, min).uint(2, max).uint(3, *total);
                12
            }
        };
        Some((tag, m))
    }
}

impl ColumnStats {
    pub(super) fn new(typed: TypedStats) -> Self {
        Self {
            values: 0,
            has_null: false,
            typed,
        }
    }

    /// Takes the statistics and starts again from none.
    pub(super) fn take(&mut self) -> Self {
        let empty = Self::new(self.typed.empty());
        std::mem::replace(self, empty)
    }

    pub(super) fn merge(&mut self, other: &Self) {
        self.values += other.values;
        self.has_null |= other.has_null;
        self.typed.merge(&other.typed);
    }

    /// The `ColumnStatistics` message.
    pub(super) fn message(&self) -> Message {
        let mut m = Message::default();
        m.uint(1, self.values);
        // Java readers take typed statistics without a range as "every value is null".
        if self.values > 0
            && let Some((tag, typed)) = self.typed.message()
        {
            m.message(tag, &typed);
        }
        m.uint(10, u64::from(self.has_null));
        m
    }
}

/// The longest prefix of `s` within [`MAX_STRING`] bytes that ends at a character.
fn prefix(s: &[u8]) -> &str {
    let cut = &s[..s.len().min(MAX_STRING)];
    match std::str::from_utf8(cut) {
        Ok(text) => text,
        Err(e) => std::str::from_utf8(&cut[..e.valid_up_to()]).unwrap_or_default(),
    }
}

/// A string above every string that starts with the prefix of `s`: its last character that has
/// a successor, raised by one. `None` when there is none.
fn upper_bound(s: &[u8]) -> Option<String> {
    let mut text = prefix(s).to_owned();
    while let Some(last) = text.pop() {
        // `char` ranges skip the surrogates.
        if let Some(next) = (last..=char::MAX).nth(1) {
            text.push(next);
            return Some(text);
        }
    }
    None
}

/// `v` with `scale` digits after the point.
fn decimal_text(v: i128, scale: u32) -> String {
    let digits = v.unsigned_abs().to_string();
    let scale = scale as usize;
    let sign = if v < 0 { "-" } else { "" };
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orc::proto;
    use crate::orc::proto::wire::Decode;

    fn stats(values: u64, typed: TypedStats) -> ColumnStats {
        ColumnStats {
            values,
            has_null: false,
            typed,
        }
    }

    #[test]
    fn decimals_as_text() {
        assert_eq!(decimal_text(-5, 2), "-0.05");
        assert_eq!(decimal_text(12345, 2), "123.45");
        assert_eq!(decimal_text(7, 0), "7");
    }

    #[test]
    fn a_nan_drops_the_range() {
        let mut t = TypedStats::double();
        t.add_doubles([1.0, f64::NAN].into_iter());
        assert_eq!(t.message(), None);
        let mut other = TypedStats::double();
        other.add_doubles([1.0].into_iter());
        assert!(other.message().is_some());
        other.merge(&t);
        assert_eq!(other.message(), None);
    }

    #[test]
    fn a_sum_that_overflows_is_left_out() {
        let mut t = TypedStats::integer();
        t.add_integers([i64::MAX, 1].into_iter());
        let c = proto::ColumnStatistics::decode(stats(2, t).message().as_bytes()).unwrap();
        let i = c.int_statistics.unwrap();
        assert_eq!(
            (i.minimum, i.maximum, i.sum),
            (Some(1), Some(i64::MAX), None)
        );
    }

    #[test]
    fn long_strings_become_bounds() {
        let long = "é".repeat(600);
        let mut t = TypedStats::string();
        t.add_bytes(long.as_bytes());
        let c = proto::ColumnStatistics::decode(stats(1, t).message().as_bytes()).unwrap();
        let s = c.string_statistics.unwrap();
        assert_eq!((s.minimum, s.maximum), (None, None));
        assert_eq!(s.lower_bound, Some("é".repeat(512)));
        let upper = s.upper_bound.unwrap();
        assert!(upper.as_str() > long.as_str() && upper.len() <= MAX_STRING);
        assert_eq!(upper_bound(char::MAX.to_string().as_bytes()), None);
    }

    #[test]
    fn a_string_column_without_both_bounds_has_no_string_statistics() {
        // No maximum, no minimum, and a long maximum with no string above its prefix.
        let top = char::MAX.to_string().repeat(300);
        for values in [
            [b"a".as_slice(), b"\xff"],
            [b"\xff", b"\xff"],
            [b"a", top.as_bytes()],
        ] {
            let mut t = TypedStats::string();
            values.into_iter().for_each(|v| t.add_bytes(v));
            let c = proto::ColumnStatistics::decode(stats(2, t).message().as_bytes()).unwrap();
            assert!(c.string_statistics.is_none(), "{values:?}");
            assert_eq!(c.number_of_values, Some(2));
        }
    }

    #[test]
    fn a_column_of_nulls_has_no_typed_statistics() {
        let mut s = ColumnStats::new(TypedStats::integer());
        s.has_null = true;
        let c = proto::ColumnStatistics::decode(s.message().as_bytes()).unwrap();
        assert!(c.int_statistics.is_none());
        assert_eq!((c.number_of_values, c.has_null), (Some(0), Some(true)));
    }
}
