// SPDX-License-Identifier: Apache-2.0
//! The columns of a table as the log describes them, and their values.
//!
//! The first copy of a table must give the same value for the same row, so a type is either equal on both ways or
//! refused with its name.

use bytes::Bytes;
use krishiv_types::{DataType, DecimalType};

use super::bytes::{Cursor, Short};
use super::event::TableMap;
use super::json;

/// Days from the first day of year 0 to 1970.
const EPOCH_DAYS: i64 = 719_528;
const SECOND: i64 = 1_000_000;

/// How the text of a column is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Charset {
    Utf8,
    Latin1,
    Binary,
}

impl Charset {
    /// By the number of a collation.
    fn of(collation: u32) -> Option<Self> {
        Some(match collation {
            // ascii, utf8mb3 and utf8mb4.
            11 | 65 | 33 | 76 | 83 | 192..=215 | 223 | 45 | 46 | 224..=247 | 255..=323 => {
                Self::Utf8
            }
            5 | 8 | 15 | 31 | 47 | 48 | 49 | 94 => Self::Latin1,
            63 => Self::Binary,
            _ => return None,
        })
    }

    /// The text of a value. The server's `latin1` is Windows' code page 1252, where five bytes have no letter.
    fn text(self, bytes: &[u8]) -> Option<String> {
        const HIGH: [char; 32] = [
            '€', '\u{81}', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\u{8d}', 'Ž',
            '\u{8f}', '\u{90}', '‘', '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ',
            '\u{9d}', 'ž', 'Ÿ',
        ];
        match self {
            Self::Utf8 => std::str::from_utf8(bytes).ok().map(str::to_owned),
            Self::Latin1 => Some(
                bytes
                    .iter()
                    .map(|&b| {
                        b.checked_sub(0x80)
                            .and_then(|high| HIGH.get(usize::from(high)).copied())
                            .unwrap_or(char::from(b))
                    })
                    .collect(),
            ),
            Self::Binary => None,
        }
    }
}

/// A column's type, with what is needed to read its values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Kind {
    Integer {
        bytes: u8,
        unsigned: bool,
    },
    /// `BIGINT UNSIGNED`, which no whole number of the engine holds.
    UnsignedLong(DecimalType),
    Year,
    Float,
    Double,
    Decimal {
        precision: u8,
        scale: u8,
        kind: DecimalType,
    },
    Boolean,
    /// More than one bit, as this many bytes with the highest first.
    Bits(usize),
    Date,
    DateTime {
        decimals: u8,
    },
    Timestamp {
        decimals: u8,
    },
    /// `prefix` bytes of length stand before the value.
    Text {
        prefix: u8,
        charset: Charset,
    },
    /// `BINARY(n)` is filled up to `fill`: the log leaves zeros at the end out.
    Binary {
        prefix: u8,
        fill: usize,
    },
    Enum {
        bytes: u8,
        names: Vec<String>,
    },
    Set {
        bytes: u8,
        names: Vec<String>,
    },
    Json {
        prefix: u8,
    },
}

/// One value of a row.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Value {
    Null,
    Boolean(bool),
    /// A whole number, an unscaled decimal, days or microseconds since 1970.
    Number(i128),
    Float(f32),
    Double(f64),
    Text(String),
    Binary(Bytes),
}

/// Why a value cannot be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BadValue {
    /// The row ends inside it, so what comes next is not known either.
    Short,
    /// It is not one of its type, or one that has no counterpart, such as the date zero.
    Invalid,
}

impl From<Short> for BadValue {
    fn from(_: Short) -> Self {
        Self::Short
    }
}

impl Kind {
    pub(super) fn data_type(&self) -> DataType {
        match self {
            Self::Integer { bytes, unsigned } => match (bytes, unsigned) {
                (1, false) => DataType::Byte,
                (1, true) | (2, false) => DataType::Short,
                (2, true) | (3, _) | (4, false) => DataType::Integer,
                _ => DataType::Long,
            },
            Self::Year => DataType::Integer,
            Self::Float => DataType::Float,
            Self::Double => DataType::Double,
            Self::UnsignedLong(kind) | Self::Decimal { kind, .. } => DataType::Decimal(*kind),
            Self::Boolean => DataType::Boolean,
            Self::Date => DataType::Date,
            Self::DateTime { .. } => DataType::TimestampNtz,
            Self::Timestamp { .. } => DataType::Timestamp,
            Self::Bits(_) | Self::Binary { .. } => DataType::Binary,
            Self::Text { .. } | Self::Enum { .. } | Self::Set { .. } | Self::Json { .. } => {
                DataType::String
            }
        }
    }

    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Integer { .. } | Self::UnsignedLong(_) => "whole number",
            Self::Year => "YEAR",
            Self::Float => "FLOAT",
            Self::Double => "DOUBLE",
            Self::Decimal { .. } => "DECIMAL",
            Self::Boolean | Self::Bits(_) => "BIT",
            Self::Date => "DATE",
            Self::DateTime { .. } => "DATETIME",
            Self::Timestamp { .. } => "TIMESTAMP",
            Self::Text { .. } => "text in its character set",
            Self::Binary { .. } => "BINARY",
            Self::Enum { .. } => "ENUM",
            Self::Set { .. } => "SET",
            Self::Json { .. } => "JSON",
        }
    }

    /// Reads one value that is not NULL.
    pub(super) fn read(&self, from: &mut Cursor) -> Result<Value, BadValue> {
        Ok(match self {
            Self::Integer { bytes, unsigned } => {
                let raw = little(&from.take(usize::from(*bytes))?);
                let bits = 8 * u32::from(*bytes);
                let negative = !unsigned && raw >> (bits - 1) == 1;
                let number = i128::from(raw);
                Value::Number(if negative {
                    number - (1 << bits)
                } else {
                    number
                })
            }
            Self::UnsignedLong(_) => Value::Number(i128::from(from.u64()?)),
            Self::Year => Value::Number(match from.u8()? {
                0 => 0,
                year => 1900 + i128::from(year),
            }),
            Self::Float => Value::Float(f32::from_bits(from.u32()?)),
            Self::Double => Value::Double(f64::from_bits(from.u64()?)),
            Self::Decimal {
                precision, scale, ..
            } => {
                let packed = from.take(decimal_size(*precision, *scale))?;
                Value::Number(unscaled(*precision, *scale, &packed).ok_or(BadValue::Invalid)?)
            }
            Self::Boolean => match from.u8()? {
                0 => Value::Boolean(false),
                1 => Value::Boolean(true),
                _ => return Err(BadValue::Invalid),
            },
            Self::Bits(bytes) => Value::Binary(from.take(*bytes)?),
            Self::Date => {
                let packed = little(&from.take(3)?);
                let days = days(packed >> 9, (packed >> 5) & 15, packed & 31)?;
                Value::Number(i128::from(days))
            }
            Self::DateTime { decimals } => {
                let packed = big(&from.take(5)?);
                let micros = fraction(from, *decimals)?;
                // The highest bit is the sign, and no date is negative.
                let packed = packed.checked_sub(1 << 39).ok_or(BadValue::Invalid)?;
                let (date, time) = (packed >> 17, packed & 0x1_ffff);
                let months = date >> 5;
                let days = days(months / 13, months % 13, date & 31)?;
                let (hour, minute, second) = (time >> 12, (time >> 6) & 63, time & 63);
                if hour > 23 || minute > 59 || second > 59 {
                    return Err(BadValue::Invalid);
                }
                let seconds = hour * 3600 + minute * 60 + second;
                let seconds =
                    days * 86_400 + i64::try_from(seconds).map_err(|_| BadValue::Invalid)?;
                Value::Number(i128::from(seconds * SECOND + micros))
            }
            Self::Timestamp { decimals } => {
                let seconds = big(&from.take(4)?);
                let micros = fraction(from, *decimals)?;
                // Zero stands for the date zero, not for 1970.
                if seconds == 0 {
                    return Err(BadValue::Invalid);
                }
                Value::Number(i128::from(seconds) * i128::from(SECOND) + i128::from(micros))
            }
            Self::Text { prefix, charset } => {
                let bytes = sized(from, *prefix)?;
                Value::Text(charset.text(&bytes).ok_or(BadValue::Invalid)?)
            }
            Self::Binary { prefix, fill } => {
                let bytes = sized(from, *prefix)?;
                if bytes.len() < *fill {
                    let mut filled = bytes.to_vec();
                    filled.resize(*fill, 0);
                    Value::Binary(filled.into())
                } else {
                    Value::Binary(bytes)
                }
            }
            Self::Enum { bytes, names } => {
                let index = little(&from.take(usize::from(*bytes))?);
                // Zero is what the server stores for a value that is not in the list.
                let name = match index.checked_sub(1) {
                    None => String::new(),
                    Some(index) => usize::try_from(index)
                        .ok()
                        .and_then(|index| names.get(index))
                        .ok_or(BadValue::Invalid)?
                        .clone(),
                };
                Value::Text(name)
            }
            Self::Set { bytes, names } => {
                let members = little(&from.take(usize::from(*bytes))?);
                if names.len() < 64 && members >> names.len() != 0 {
                    return Err(BadValue::Invalid);
                }
                let chosen: Vec<&str> = names
                    .iter()
                    .take(64)
                    .enumerate()
                    .filter(|(i, _)| members >> i & 1 == 1)
                    .map(|(_, name)| name.as_str())
                    .collect();
                Value::Text(chosen.join(","))
            }
            Self::Json { prefix } => {
                let bytes = sized(from, *prefix)?;
                Value::Text(json::text(&bytes).map_err(|_| BadValue::Invalid)?)
            }
        })
    }
}

fn sized(from: &mut Cursor, prefix: u8) -> Result<Bytes, Short> {
    let len = little(&from.take(usize::from(prefix))?);
    from.take(usize::try_from(len).map_err(|_| Short)?)
}

/// A number of up to eight bytes.
fn little(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .rev()
        .fold(0, |number, &byte| number << 8 | u64::from(byte))
}

fn big(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .fold(0, |number, &byte| number << 8 | u64::from(byte))
}

/// Microseconds from a fraction of a second with this many decimals.
fn fraction(from: &mut Cursor, decimals: u8) -> Result<i64, BadValue> {
    let bytes = decimals.div_ceil(2);
    let unit = match bytes {
        0 => return Ok(0),
        1 => 10_000,
        2 => 100,
        _ => 1,
    };
    let micros = big(&from.take(usize::from(bytes))?) * unit;
    match i64::try_from(micros) {
        Ok(micros) if micros < SECOND => Ok(micros),
        _ => Err(BadValue::Invalid),
    }
}

/// Days since 1970. The server also stores dates such as the 0th of a month; they are refused.
fn days(year: u64, month: u64, day: u64) -> Result<i64, BadValue> {
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let last = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        _ => return Err(BadValue::Invalid),
    };
    if day == 0 || day > last || year > 9999 {
        return Err(BadValue::Invalid);
    }
    // Years that start in March have the leap day at their end. Year 0's January belongs to year -1.
    let years = i64::try_from(year).map_err(|_| BadValue::Invalid)? - i64::from(month < 3);
    let (month, day) = (
        i64::try_from(month).map_err(|_| BadValue::Invalid)?,
        i64::try_from(day).map_err(|_| BadValue::Invalid)?,
    );
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let to_year = 365 * years + years.div_euclid(4) - years.div_euclid(100) + years.div_euclid(400);
    // The 1st of March of year 0 is its day 60.
    Ok(to_year + of_year + 60 - EPOCH_DAYS)
}

/// Bytes for digits that do not fill a group of nine.
const PART: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

fn group(digits: u8) -> usize {
    usize::from(digits / 9) * 4 + PART.get(usize::from(digits % 9)).copied().unwrap_or(0)
}

fn decimal_size(precision: u8, scale: u8) -> usize {
    group(precision.saturating_sub(scale)) + group(scale)
}

/// The digits of a packed decimal, without the point, and whether it is negative.
fn digits(precision: u8, scale: u8, packed: &[u8]) -> Option<(bool, String)> {
    let whole = precision.checked_sub(scale)?;
    if precision == 0 || packed.len() != decimal_size(precision, scale) {
        return None;
    }
    let negative = packed.first()? & 0x80 == 0;
    let flip = if negative { 0xff } else { 0 };
    let mut bytes = packed
        .iter()
        .enumerate()
        .map(|(i, b)| b ^ flip ^ if i == 0 { 0x80 } else { 0 });
    let mut out = String::with_capacity(usize::from(precision));
    // The part group comes first before the point, and last after it.
    let before = std::iter::once(whole % 9).chain((0..whole / 9).map(|_| 9));
    let after = (0..scale / 9).map(|_| 9).chain(std::iter::once(scale % 9));
    for count in before.chain(after).filter(|count| *count > 0) {
        let mut number = 0_u32;
        for _ in 0..group(count) {
            number = number << 8 | u32::from(bytes.next()?);
        }
        if number >= 10_u32.pow(u32::from(count)) {
            return None;
        }
        out.push_str(&format!("{number:0width$}", width = usize::from(count)));
    }
    Some((negative, out))
}

fn unscaled(precision: u8, scale: u8, packed: &[u8]) -> Option<i128> {
    let (negative, digits) = digits(precision, scale, packed)?;
    let number: i128 = digits.parse().ok()?;
    Some(if negative { -number } else { number })
}

/// The text of a packed decimal, and the bytes after it.
pub(super) fn decimal(precision: u8, scale: u8, data: &[u8]) -> Option<(String, &[u8])> {
    let (packed, rest) = data.split_at_checked(decimal_size(precision, scale))?;
    let (negative, digits) = digits(precision, scale, packed)?;
    let (whole, after) = digits.split_at_checked(usize::from(precision - scale))?;
    let whole = whole.trim_start_matches('0');
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    out.push_str(if whole.is_empty() { "0" } else { whole });
    if !after.is_empty() {
        out.push('.');
        out.push_str(after);
    }
    Some((out, rest))
}

/// A column of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Column {
    pub(super) name: String,
    pub(super) key: bool,
    pub(super) kind: Kind,
}

/// Why the columns of a table cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum BadColumns {
    /// The description cannot be read.
    Damaged,
    /// It has no names: the server does not log them.
    NoNames,
    Unsupported {
        column: String,
        type_id: u8,
    },
    Charset {
        column: String,
        collation: u32,
    },
}

impl From<Short> for BadColumns {
    fn from(_: Short) -> Self {
        Self::Damaged
    }
}

/// What the server adds to a description, still packed.
#[derive(Default)]
struct Optional {
    signs: Bytes,
    names: Option<Bytes>,
    text: Collations,
    lists: Collations,
    sets: Bytes,
    enums: Bytes,
    key: Vec<u64>,
}

/// The collations of the columns that have one, in their order.
#[derive(Default)]
struct Collations {
    default: Option<u32>,
    others: Vec<(u64, u32)>,
    each: Vec<u32>,
}

impl Collations {
    fn read_default(&mut self, mut value: Cursor) -> Result<(), BadColumns> {
        self.default = Some(collation(&mut value)?);
        while !value.is_empty() {
            self.others.push((value.packed()?, collation(&mut value)?));
        }
        Ok(())
    }

    fn read_each(&mut self, mut value: Cursor) -> Result<(), BadColumns> {
        while !value.is_empty() {
            self.each.push(collation(&mut value)?);
        }
        Ok(())
    }

    fn of(&self, index: usize) -> Result<u32, BadColumns> {
        let at = u64::try_from(index).map_err(|_| BadColumns::Damaged)?;
        self.others
            .iter()
            .find(|(column, _)| *column == at)
            .map(|(_, collation)| *collation)
            .or(self.default)
            .or_else(|| self.each.get(index).copied())
            .ok_or(BadColumns::NoNames)
    }
}

fn collation(from: &mut Cursor) -> Result<u32, BadColumns> {
    u32::try_from(from.packed()?).map_err(|_| BadColumns::Damaged)
}

impl Optional {
    fn read(map: &TableMap) -> Result<Self, BadColumns> {
        let mut all = Self::default();
        let mut fields = Cursor::new(map.optional.clone());
        while !fields.is_empty() {
            let code = fields.u8()?;
            let value = fields.packed_bytes()?;
            let mut cursor = Cursor::new(value.clone());
            match code {
                1 => all.signs = value,
                2 => all.text.read_default(cursor)?,
                3 => all.text.read_each(cursor)?,
                4 => all.names = Some(value),
                5 => all.sets = value,
                6 => all.enums = value,
                8 => {
                    while !cursor.is_empty() {
                        all.key.push(cursor.packed()?);
                    }
                }
                9 => {
                    while !cursor.is_empty() {
                        all.key.push(cursor.packed()?);
                        cursor.packed()?;
                    }
                }
                10 => all.lists.read_default(cursor)?,
                11 => all.lists.read_each(cursor)?,
                // A field of a later server adds to what is known, and changes none of it.
                _ => {}
            }
        }
        Ok(all)
    }
}

/// The names of the next `ENUM` or `SET` column.
fn list(from: &mut Cursor, charset: Charset) -> Result<Vec<String>, BadColumns> {
    let count = from.packed()?;
    let mut names = Vec::new();
    for _ in 0..count {
        let name = from.packed_bytes()?;
        names.push(charset.text(&name).ok_or(BadColumns::Damaged)?);
    }
    Ok(names)
}

/// The columns that a table's description gives.
pub(super) fn columns(map: &TableMap) -> Result<Vec<Column>, BadColumns> {
    let optional = Optional::read(map)?;
    let mut names = Cursor::new(optional.names.clone().ok_or(BadColumns::NoNames)?);
    let mut settings = Cursor::new(map.settings.clone());
    let mut enums = Cursor::new(optional.enums.clone());
    let mut sets = Cursor::new(optional.sets.clone());
    let (mut numbers, mut texts, mut lists) = (0_usize, 0_usize, 0_usize);
    let mut columns = Vec::with_capacity(map.types.len());
    for (i, &code) in map.types.iter().enumerate() {
        let name =
            String::from_utf8(names.packed_bytes()?.to_vec()).map_err(|_| BadColumns::Damaged)?;
        let charset = |collation| {
            Charset::of(collation).ok_or_else(|| BadColumns::Charset {
                column: name.clone(),
                collation,
            })
        };
        let unsupported = || BadColumns::Unsupported {
            column: name.clone(),
            type_id: code,
        };
        let unsigned = |number: usize| {
            let signs = optional.signs.get(number / 8).ok_or(BadColumns::Damaged)?;
            Ok::<_, BadColumns>(signs >> (7 - number % 8) & 1 == 1)
        };
        let kind = match code {
            8 if unsigned(numbers)? => {
                numbers += 1;
                Kind::UnsignedLong(DecimalType::try_new(20, 0).map_err(|_| unsupported())?)
            }
            1 | 2 | 3 | 8 | 9 => {
                let bytes = match code {
                    9 => 3,
                    3 => 4,
                    same => same,
                };
                let unsigned = unsigned(numbers)?;
                numbers += 1;
                Kind::Integer { bytes, unsigned }
            }
            // These have a sign too, but no use for it.
            13 => {
                numbers += 1;
                Kind::Year
            }
            4 => {
                numbers += 1;
                settings.u8()?;
                Kind::Float
            }
            5 => {
                numbers += 1;
                settings.u8()?;
                Kind::Double
            }
            246 => {
                numbers += 1;
                let (precision, scale) = (settings.u8()?, settings.u8()?);
                Kind::Decimal {
                    precision,
                    scale,
                    kind: DecimalType::try_new(u32::from(precision), u32::from(scale))
                        .map_err(|_| unsupported())?,
                }
            }
            16 => {
                let bits = usize::from(settings.u8()?) + 8 * usize::from(settings.u8()?);
                match bits {
                    1 => Kind::Boolean,
                    2..=64 => Kind::Bits(bits.div_ceil(8)),
                    _ => return Err(BadColumns::Damaged),
                }
            }
            10 | 14 => Kind::Date,
            17 | 18 => {
                let decimals = settings.u8()?;
                if decimals > 6 {
                    return Err(BadColumns::Damaged);
                }
                if code == 17 {
                    Kind::Timestamp { decimals }
                } else {
                    Kind::DateTime { decimals }
                }
            }
            245 => Kind::Json {
                prefix: prefix(settings.u8()?)?,
            },
            252 => {
                let prefix = prefix(settings.u8()?)?;
                let charset = charset(optional.text.of(texts)?)?;
                texts += 1;
                strings(prefix, charset, 0)
            }
            15 | 253 => {
                let longest = settings.u16()?;
                let charset = charset(optional.text.of(texts)?)?;
                texts += 1;
                strings(if longest > 255 { 2 } else { 1 }, charset, 0)
            }
            254 => {
                let (first, second) = (settings.u8()?, settings.u8()?);
                match first {
                    247 | 248 => {
                        let charset = charset(optional.lists.of(lists)?)?;
                        lists += 1;
                        if first == 247 {
                            Kind::Enum {
                                bytes: integer_size(second, 2)?,
                                names: list(&mut enums, charset)?,
                            }
                        } else {
                            Kind::Set {
                                bytes: integer_size(second, 8)?,
                                names: list(&mut sets, charset)?,
                            }
                        }
                    }
                    _ => {
                        // Two bits of the length are hidden, turned over, in the type.
                        let longest = usize::from((first & 0x30) ^ 0x30) << 4 | usize::from(second);
                        let charset = charset(optional.text.of(texts)?)?;
                        texts += 1;
                        strings(if longest > 255 { 2 } else { 1 }, charset, longest)
                    }
                }
            }
            _ => return Err(unsupported()),
        };
        let key = u64::try_from(i).is_ok_and(|i| optional.key.contains(&i));
        columns.push(Column { name, key, kind });
    }
    if names.is_empty() && settings.is_empty() {
        Ok(columns)
    } else {
        Err(BadColumns::Damaged)
    }
}

fn prefix(bytes: u8) -> Result<u8, BadColumns> {
    integer_size(bytes, 4)
}

fn integer_size(bytes: u8, most: u8) -> Result<u8, BadColumns> {
    if (1..=most).contains(&bytes) {
        Ok(bytes)
    } else {
        Err(BadColumns::Damaged)
    }
}

fn strings(prefix: u8, charset: Charset, fill: usize) -> Kind {
    match charset {
        Charset::Binary => Kind::Binary { prefix, fill },
        charset => Kind::Text { prefix, charset },
    }
}

#[cfg(test)]
#[path = "columns_tests.rs"]
mod tests;
