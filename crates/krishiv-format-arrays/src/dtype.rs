// SPDX-License-Identifier: Apache-2.0
//! Element types: the V2 NumPy type strings and the V3 data type names.

use krishiv_io::FormatResult;
use serde_json::{Map, Value};

use crate::error::{bad_metadata, printable, unsupported};

/// Most bytes one element of a fixed size may take.
const MAX_ELEMENT: usize = 1 << 20;

/// The unit of a NumPy `datetime64` or `timedelta64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(missing_docs, reason = "the names are NumPy's units")]
pub enum TimeUnit {
    Year,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
    Picosecond,
    Femtosecond,
    Attosecond,
    /// No unit: the numbers have no time meaning.
    Generic,
}

impl TimeUnit {
    fn parse(name: &str) -> FormatResult<Self> {
        Ok(match name {
            "Y" => Self::Year,
            "M" => Self::Month,
            "W" => Self::Week,
            "D" => Self::Day,
            "h" => Self::Hour,
            "m" => Self::Minute,
            "s" => Self::Second,
            "ms" => Self::Millisecond,
            "us" | "μs" => Self::Microsecond,
            "ns" => Self::Nanosecond,
            "ps" => Self::Picosecond,
            "fs" => Self::Femtosecond,
            "as" => Self::Attosecond,
            "generic" => Self::Generic,
            _ => {
                let name = printable(name);
                return Err(bad_metadata(format!("unknown NumPy time unit `{name}`")));
            }
        })
    }
}

/// The type of one array element. Decoded values are little-endian.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(missing_docs, reason = "the plain variants are the Zarr V3 names")]
pub enum ElementType {
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float16,
    Float32,
    Float64,
    Complex64,
    Complex128,
    /// Opaque bytes of this length (`r<bits>`, NumPy `V`).
    Raw(usize),
    /// Text padded with NUL bytes to this length (NumPy `S`).
    FixedBytes(usize),
    /// UTF-32 text padded with NUL to this many characters (NumPy `U`).
    FixedUtf32(usize),
    /// NumPy `datetime64`: a 64-bit count of `scale` units; the minimum is NaT.
    DateTime {
        /// The unit.
        unit: TimeUnit,
        /// Units per count.
        scale: u32,
    },
    /// NumPy `timedelta64`, stored as [`Self::DateTime`] is.
    TimeDelta {
        /// The unit.
        unit: TimeUnit,
        /// Units per count.
        scale: u32,
    },
    /// UTF-8 text of any length.
    String,
    /// Bytes of any length.
    Bytes,
}

impl ElementType {
    /// Bytes per element; `None` for the variable-length types.
    #[must_use]
    pub fn size(&self) -> Option<usize> {
        Some(match self {
            Self::Bool | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 | Self::Float16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 => 4,
            Self::Int64
            | Self::UInt64
            | Self::Float64
            | Self::Complex64
            | Self::DateTime { .. }
            | Self::TimeDelta { .. } => 8,
            Self::Complex128 => 16,
            Self::Raw(n) | Self::FixedBytes(n) => *n,
            Self::FixedUtf32(chars) => chars.saturating_mul(4),
            Self::String | Self::Bytes => return None,
        })
    }

    /// Bytes reversed together when the stored byte order is big-endian;
    /// 1 when the order does not matter.
    pub(crate) fn swap_width(&self) -> usize {
        match self {
            Self::Raw(_) | Self::FixedBytes(_) | Self::String | Self::Bytes => 1,
            Self::FixedUtf32(_) | Self::Complex64 => 4,
            Self::Complex128 => 8,
            other => other.size().unwrap_or(1),
        }
    }

    /// Refuses an element without bytes, or with more than [`MAX_ELEMENT`].
    fn checked(self) -> FormatResult<Self> {
        match self.size() {
            Some(n) if n == 0 || n > MAX_ELEMENT => {
                Err(unsupported(format!("Zarr elements of {n} bytes")))
            }
            _ => Ok(self),
        }
    }

    /// A NumPy type string of V2 metadata (`<f8`, `|S5`, `<M8[ns]`) and
    /// whether it is big-endian. `None` for `|O`, whose type the filters give.
    pub(crate) fn from_numpy(text: &str) -> FormatResult<Option<(Self, bool)>> {
        let bad = || bad_metadata(format!("invalid Zarr V2 dtype `{}`", printable(text)));
        let mut chars = text.chars();
        let big = match chars.next().ok_or_else(bad)? {
            '>' => true,
            '<' | '|' => false,
            _ => return Err(bad()),
        };
        let kind = chars.next().ok_or_else(bad)?;
        let rest = chars.as_str();
        if kind == 'O' {
            return if rest.is_empty() {
                Ok(None)
            } else {
                Err(bad())
            };
        }
        let (digits, unit) = match rest.split_once('[') {
            Some((digits, unit)) => (digits, Some(unit.strip_suffix(']').ok_or_else(bad)?)),
            None => (rest, None),
        };
        let timed = matches!(kind, 'M' | 'm');
        if !digits.bytes().all(|b| b.is_ascii_digit()) || (unit.is_some() && !timed) {
            return Err(bad());
        }
        let n: usize = digits.parse().map_err(|_e| bad())?;
        let ty = match (kind, n) {
            ('b', 1) => Self::Bool,
            ('i', 1) => Self::Int8,
            ('i', 2) => Self::Int16,
            ('i', 4) => Self::Int32,
            ('i', 8) => Self::Int64,
            ('u', 1) => Self::UInt8,
            ('u', 2) => Self::UInt16,
            ('u', 4) => Self::UInt32,
            ('u', 8) => Self::UInt64,
            ('f', 2) => Self::Float16,
            ('f', 4) => Self::Float32,
            ('f', 8) => Self::Float64,
            ('c', 8) => Self::Complex64,
            ('c', 16) => Self::Complex128,
            ('S', n) => Self::FixedBytes(n),
            ('U', n) => Self::FixedUtf32(n),
            ('V', n) => Self::Raw(n),
            ('M' | 'm', 8) => {
                let (unit, scale) = numpy_unit(unit.unwrap_or("generic"))?;
                if kind == 'M' {
                    Self::DateTime { unit, scale }
                } else {
                    Self::TimeDelta { unit, scale }
                }
            }
            _ => {
                return Err(unsupported(format!(
                    "the Zarr V2 dtype {}",
                    printable(text)
                )));
            }
        };
        Ok(Some((ty.checked()?, big)))
    }

    /// A V3 `data_type`: a name, or an object with a name and a configuration.
    pub(crate) fn from_v3(value: &Value) -> FormatResult<Self> {
        let empty = Map::new();
        let (name, config) = match value {
            Value::String(name) => (name.as_str(), &empty),
            Value::Object(map) => (
                map.get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| bad_metadata("a Zarr `data_type` has no name"))?,
                match map.get("configuration") {
                    None => &empty,
                    Some(config) => config.as_object().ok_or_else(|| {
                        bad_metadata("a Zarr `data_type` configuration is not an object")
                    })?,
                },
            ),
            _ => return Err(bad_metadata("the Zarr `data_type` is not a name")),
        };
        let length = || {
            config
                .get("length_bytes")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| bad_metadata(format!("the data type {name} has no `length_bytes`")))
        };
        let ty = match name {
            "bool" => Self::Bool,
            "int8" => Self::Int8,
            "int16" => Self::Int16,
            "int32" => Self::Int32,
            "int64" => Self::Int64,
            "uint8" => Self::UInt8,
            "uint16" => Self::UInt16,
            "uint32" => Self::UInt32,
            "uint64" => Self::UInt64,
            "float16" => Self::Float16,
            "float32" => Self::Float32,
            "float64" => Self::Float64,
            "complex64" => Self::Complex64,
            "complex128" => Self::Complex128,
            "string" => Self::String,
            "bytes" | "variable_length_bytes" => Self::Bytes,
            "raw_bytes" => Self::Raw(length()?),
            "null_terminated_bytes" => Self::FixedBytes(length()?),
            "fixed_length_utf32" => match length()? {
                n if n % 4 == 0 => Self::FixedUtf32(n / 4),
                n => return Err(bad_metadata(format!("{n} bytes are not UTF-32 text"))),
            },
            "numpy.datetime64" | "numpy.timedelta64" => {
                let unit = config
                    .get("unit")
                    .and_then(Value::as_str)
                    .ok_or_else(|| bad_metadata(format!("the data type {name} has no unit")))?;
                let unit = TimeUnit::parse(unit)?;
                let scale = match config.get("scale_factor") {
                    None => 1,
                    Some(v) => v
                        .as_u64()
                        .and_then(|n| u32::try_from(n).ok())
                        .filter(|n| *n > 0)
                        .ok_or_else(|| bad_metadata(format!("invalid scale of {name}")))?,
                };
                if name == "numpy.datetime64" {
                    Self::DateTime { unit, scale }
                } else {
                    Self::TimeDelta { unit, scale }
                }
            }
            _ => match name
                .strip_prefix('r')
                .filter(|bits| bits.bytes().all(|b| b.is_ascii_digit()))
                .map(str::parse::<usize>)
            {
                Some(Ok(bits)) if bits > 0 && bits % 8 == 0 => Self::Raw(bits / 8),
                _ => {
                    let name = printable(name);
                    return Err(unsupported(format!("the Zarr data type {name}")));
                }
            },
        };
        ty.checked()
    }
}

/// The unit and multiple of `M8[25s]`: `25s`.
fn numpy_unit(text: &str) -> FormatResult<(TimeUnit, u32)> {
    let digits = text.bytes().take_while(u8::is_ascii_digit).count();
    let (count, unit) = text.split_at_checked(digits).unwrap_or(("", text));
    let scale = if count.is_empty() {
        1
    } else {
        count
            .parse()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| bad_metadata("invalid multiple in a NumPy time unit"))?
    };
    Ok((TimeUnit::parse(unit)?, scale))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{ElementType as T, TimeUnit};

    #[test]
    fn numpy_types() {
        let parse = |s| T::from_numpy(s).unwrap();
        assert_eq!(parse("<f8"), Some((T::Float64, false)));
        assert_eq!(parse(">i2"), Some((T::Int16, true)));
        assert_eq!(parse("|S5"), Some((T::FixedBytes(5), false)));
        assert_eq!(parse("<U3"), Some((T::FixedUtf32(3), false)));
        assert_eq!(parse("|O"), None);
        let (unit, scale) = (TimeUnit::Second, 25);
        assert_eq!(
            parse("<M8[25s]"),
            Some((T::DateTime { unit, scale }, false))
        );
        for bad in [
            "",
            "f8",
            "<f",
            "<f16",
            "<M8[parsec]",
            "<M8[s",
            "<M8[0s]",
            "|S0",
            "|V9999999",
            "|Otrailing",
            "<i4[s]",
            "<i+4",
        ] {
            assert!(T::from_numpy(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn v3_types() {
        assert_eq!(T::from_v3(&json!("r24")).unwrap(), T::Raw(3));
        let utf32 = json!({"name": "fixed_length_utf32", "configuration": {"length_bytes": 40}});
        assert_eq!(T::from_v3(&utf32).unwrap(), T::FixedUtf32(10));
        for bad in [
            json!("r7"),
            json!("int4"),
            json!(3),
            json!({"name": "raw_bytes"}),
            json!("r+8"),
            json!({"name": "int8", "configuration": 1}),
        ] {
            assert!(T::from_v3(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn swap_widths() {
        assert_eq!(T::Complex128.swap_width(), 8);
        assert_eq!(T::FixedUtf32(9).swap_width(), 4);
        assert_eq!(T::Raw(8).swap_width(), 1);
    }
}
