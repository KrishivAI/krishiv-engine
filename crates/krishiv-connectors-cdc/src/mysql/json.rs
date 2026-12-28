// SPDX-License-Identifier: Apache-2.0
//! The text of a JSON value from the binary form that the server stores and logs.
//!
//! The text has the server's own form: `, ` and `: ` between the parts, and the keys in the stored order, which is by
//! length and then by bytes. Only a number with a fraction or exponent can be written differently from the server.

use super::columns::decimal;

/// The server allows 100 levels.
const DEPTH: u32 = 100;

/// The value cannot be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BadJson;

type Read<T> = Result<T, BadJson>;

/// The text of `value`. An empty value is JSON's null.
pub(super) fn text(value: &[u8]) -> Read<String> {
    let Some((&kind, data)) = value.split_first() else {
        return Ok("null".to_owned());
    };
    let mut writer = Writer {
        out: String::with_capacity(value.len()),
        // Parts of a damaged value can point to the same bytes, so that few bytes make much text.
        limit: value.len().saturating_mul(16).saturating_add(64),
    };
    writer.value(kind, data, DEPTH)?;
    Ok(writer.out)
}

struct Writer {
    out: String,
    limit: usize,
}

impl Writer {
    fn value(&mut self, kind: u8, data: &[u8], depth: u32) -> Read<()> {
        match kind {
            0..=3 => {
                let depth = depth.checked_sub(1).ok_or(BadJson)?;
                self.container(kind < 2, kind % 2 == 1, data, depth)?;
            }
            4 => self.out.push_str(match array::<1>(data, 0)? {
                [0] => "null",
                [1] => "true",
                [2] => "false",
                _ => return Err(BadJson),
            }),
            5 => self.number(&i16::from_le_bytes(array(data, 0)?)),
            6 => self.number(&u16::from_le_bytes(array(data, 0)?)),
            7 => self.number(&i32::from_le_bytes(array(data, 0)?)),
            8 => self.number(&u32::from_le_bytes(array(data, 0)?)),
            9 => self.number(&i64::from_le_bytes(array(data, 0)?)),
            10 => self.number(&u64::from_le_bytes(array(data, 0)?)),
            11 => {
                let double = f64::from_le_bytes(array(data, 0)?);
                if !double.is_finite() {
                    return Err(BadJson);
                }
                self.out.push_str(&format!("{double:?}"));
            }
            12 => self.string(sized(data)?)?,
            15 => {
                let (&field, data) = data.split_first().ok_or(BadJson)?;
                self.opaque(field, sized(data)?)?;
            }
            _ => return Err(BadJson),
        }
        if self.out.len() > self.limit {
            return Err(BadJson);
        }
        Ok(())
    }

    fn number(&mut self, number: &impl ToString) {
        self.out.push_str(&number.to_string());
    }

    /// An object or array. Its offsets count from its own first byte and have two bytes, or four in a large one.
    fn container(&mut self, object: bool, large: bool, data: &[u8], depth: u32) -> Read<()> {
        let width = if large { 4 } else { 2 };
        let count = offset(data, 0, large)?;
        let data = data.get(..offset(data, width, large)?).ok_or(BadJson)?;
        let keys = 2 * width;
        let values = if object {
            keys.checked_add(count.checked_mul(width + 2).ok_or(BadJson)?)
                .ok_or(BadJson)?
        } else {
            keys
        };
        self.out.push(if object { '{' } else { '[' });
        for i in 0..count {
            if i > 0 {
                self.out.push_str(", ");
            }
            if object {
                let entry = keys + i * (width + 2);
                let at = offset(data, entry, large)?;
                let len = usize::from(u16::from_le_bytes(array(data, entry + width)?));
                self.string(part(data, at, len)?)?;
                self.out.push_str(": ");
            }
            let entry = i
                .checked_mul(width + 1)
                .and_then(|size| size.checked_add(values))
                .ok_or(BadJson)?;
            let [kind] = array(data, entry)?;
            // What fits the place of the offset is there itself.
            let own = match kind {
                4..=6 => true,
                7 | 8 => large,
                _ => false,
            };
            let at = if own {
                entry + 1
            } else {
                offset(data, entry + 1, large)?
            };
            self.value(kind, data.get(at..).ok_or(BadJson)?, depth)?;
        }
        self.out.push(if object { '}' } else { ']' });
        Ok(())
    }

    fn string(&mut self, bytes: &[u8]) -> Read<()> {
        let text = std::str::from_utf8(bytes).map_err(|_| BadJson)?;
        self.out.push('"');
        for c in text.chars() {
            match c {
                '"' => self.out.push_str("\\\""),
                '\\' => self.out.push_str("\\\\"),
                '\n' => self.out.push_str("\\n"),
                '\r' => self.out.push_str("\\r"),
                '\t' => self.out.push_str("\\t"),
                '\u{8}' => self.out.push_str("\\b"),
                '\u{c}' => self.out.push_str("\\f"),
                c if c < ' ' => self.out.push_str(&format!("\\u{:04x}", u32::from(c))),
                c => self.out.push(c),
            }
        }
        self.out.push('"');
        Ok(())
    }

    /// A value of a column type that JSON does not have.
    fn opaque(&mut self, field: u8, data: &[u8]) -> Read<()> {
        match field {
            // NEWDECIMAL: its precision and scale, then its digits.
            246 => {
                let [precision, scale] = array(data, 0)?;
                let (digits, rest) =
                    decimal(precision, scale, data.get(2..).ok_or(BadJson)?).ok_or(BadJson)?;
                if !rest.is_empty() {
                    return Err(BadJson);
                }
                self.out.push_str(&digits);
            }
            // TIMESTAMP, DATE, TIME, DATETIME.
            7 | 10..=12 => {
                let packed = i64::from_le_bytes(array(data, 0)?);
                let size = packed.unsigned_abs();
                let (whole, micros) = (size >> 24, size & 0xff_ffff);
                let (days, time) = (whole >> 17, whole & 0x1_ffff);
                let (months, day) = (days >> 5, days & 31);
                let date = format!("{:04}-{:02}-{day:02}", months / 13, months % 13);
                let (minute, second) = ((time >> 6) & 63, time & 63);
                let text = match field {
                    10 => date,
                    11 => {
                        let sign = if packed < 0 { "-" } else { "" };
                        // A time has up to 838 hours.
                        let hour = (whole >> 12) & 0x3ff;
                        format!("{sign}{hour:02}:{minute:02}:{second:02}.{micros:06}")
                    }
                    _ => format!(
                        "{date} {:02}:{minute:02}:{second:02}.{micros:06}",
                        time >> 12
                    ),
                };
                self.out.push('"');
                self.out.push_str(&text);
                self.out.push('"');
            }
            _ => {
                self.out.push_str(&format!("\"base64:type{field}:"));
                base64(data, &mut self.out);
                self.out.push('"');
            }
        }
        Ok(())
    }
}

fn base64(data: &[u8], out: &mut String) {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for (group, three) in data.chunks(3).enumerate() {
        // As the server writes it: lines of 76 characters, escaped here for JSON.
        if group > 0 && group % 19 == 0 {
            out.push_str("\\n");
        }
        let mut bits = 0_u32;
        for i in 0..3 {
            bits = (bits << 8) | u32::from(three.get(i).copied().unwrap_or(0));
        }
        for i in 0..4 {
            let digit = (bits >> (18 - 6 * i)) & 63;
            out.push(match DIGITS.get(digit as usize) {
                Some(digit) if i <= three.len() => char::from(*digit),
                _ => '=',
            });
        }
    }
}

fn part(data: &[u8], at: usize, len: usize) -> Read<&[u8]> {
    data.get(at..)
        .and_then(|rest| rest.get(..len))
        .ok_or(BadJson)
}

fn array<const N: usize>(data: &[u8], at: usize) -> Read<[u8; N]> {
    part(data, at, N)?.try_into().map_err(|_| BadJson)
}

fn offset(data: &[u8], at: usize, large: bool) -> Read<usize> {
    if large {
        usize::try_from(u32::from_le_bytes(array(data, at)?)).map_err(|_| BadJson)
    } else {
        Ok(usize::from(u16::from_le_bytes(array(data, at)?)))
    }
}

/// Bytes behind their length, which has seven bits in each byte and the lowest first.
fn sized(data: &[u8]) -> Read<&[u8]> {
    let mut len = 0_usize;
    for (i, byte) in data.iter().enumerate().take(5) {
        len |= usize::from(byte & 0x7f)
            .checked_shl(7 * u32::try_from(i).map_err(|_| BadJson)?)
            .ok_or(BadJson)?;
        if byte & 0x80 == 0 {
            return part(data, i + 1, len);
        }
    }
    Err(BadJson)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn string(text: &str) -> Vec<u8> {
        let mut out = vec![u8::try_from(text.len()).unwrap()];
        out.extend_from_slice(text.as_bytes());
        out
    }

    #[test]
    fn scalars() {
        assert_eq!(text(b"").unwrap(), "null");
        assert_eq!(text(&[4, 1]).unwrap(), "true");
        assert_eq!(text(&[5, 0xff, 0xff]).unwrap(), "-1");
        assert_eq!(
            text(&[10, 255, 255, 255, 255, 255, 255, 255, 255]).unwrap(),
            "18446744073709551615"
        );
        let mut double = vec![11];
        double.extend_from_slice(&2.0_f64.to_le_bytes());
        assert_eq!(text(&double).unwrap(), "2.0");
        let mut quoted = vec![12];
        quoted.extend(string("a\"\\\n\u{1}é"));
        assert_eq!(text(&quoted).unwrap(), "\"a\\\"\\\\\\n\\u0001é\"");
    }

    #[test]
    fn an_object_with_an_array() {
        // {"a": 1, "bc": ["x", null]}
        let mut array = vec![2, 0, 12, 0, 12, 10, 0, 4, 0, 0];
        array.extend(string("x"));
        let mut object = vec![0, 2, 0, 0, 0];
        object.extend([18, 0, 1, 0, 19, 0, 2, 0]);
        object.extend([5, 1, 0, 2, 21, 0]);
        object.extend(b"abc");
        object.extend(array);
        let size = u8::try_from(object.len() - 1).unwrap();
        *object.get_mut(3).unwrap() = size;
        assert_eq!(text(&object).unwrap(), r#"{"a": 1, "bc": ["x", null]}"#);
        for cut in 1..object.len() {
            assert!(text(object.get(..cut).unwrap()).is_err(), "{cut}");
        }
    }

    #[test]
    fn values_of_other_column_types() {
        let mut date = vec![15, 10, 8];
        let days = ((2024_i64 * 13 + 2) << 5) | 29;
        date.extend((days << 41).to_le_bytes());
        assert_eq!(text(&date).unwrap(), "\"2024-02-29\"");
        let time = ((12_i64 << 12) | (34 << 6) | 56) << 24;
        let mut value = vec![15, 11, 8];
        value.extend((-time).to_le_bytes());
        assert_eq!(text(&value).unwrap(), "\"-12:34:56.000000\"");
        assert_eq!(text(&[15, 246, 4, 3, 2, 0x81, 0x32]).unwrap(), "1.50");
        assert_eq!(
            text(&[15, 252, 4, 0, 1, 2, 3]).unwrap(),
            "\"base64:type252:AAECAw==\""
        );
        // The server breaks its base64 after every 76 characters, but not at the end.
        let opaque = |len: u8| {
            let mut value = vec![15, 252, len];
            value.resize(value.len() + usize::from(len), 0);
            text(&value).unwrap()
        };
        let line = "A".repeat(76);
        assert_eq!(opaque(57), format!("\"base64:type252:{line}\""));
        assert_eq!(opaque(58), format!("\"base64:type252:{line}\\nAA==\""));
    }

    #[test]
    fn a_value_inside_itself_ends() {
        // An array of two arrays, both of them itself.
        let value = [2, 2, 0, 10, 0, 2, 0, 0, 2, 0, 0];
        assert_eq!(text(&value), Err(BadJson));
    }
}
