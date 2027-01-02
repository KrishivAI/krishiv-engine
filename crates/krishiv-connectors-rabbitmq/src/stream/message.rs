// SPDX-License-Identifier: Apache-2.0
//! Messages in the encoding of AMQP 1.0, which is how a stream holds them.

use bytes::{Bytes, BytesMut};

use crate::error::RabbitError;
use crate::input::{DEEPEST, Input, text};
use crate::value::Value;

/// How many elements without bytes the arrays of one message may have together.
const MOST_EMPTY: u32 = 1 << 16;

const DAMAGED: RabbitError =
    RabbitError::Protocol("a message of the stream is not in the encoding of AMQP 1.0");

/// The parts of a message that become columns.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Message {
    /// None when the body is a value that is neither bytes nor text.
    pub(crate) body: Option<Bytes>,
    pub(crate) message_id: Option<String>,
    pub(crate) correlation_id: Option<String>,
    pub(crate) content_type: Option<String>,
    /// The application properties.
    pub(crate) headers: Vec<(String, Value)>,
}

impl Message {
    pub(crate) fn decode(bytes: Bytes) -> Result<Self, RabbitError> {
        let mut input = Input::new(bytes);
        let mut message = Self::default();
        let mut data: Vec<Bytes> = Vec::new();
        let mut empty = MOST_EMPTY;
        while !input.is_empty() {
            if input.u8()? != 0 {
                return Err(DAMAGED);
            }
            let section = match value(&mut input, 0, &mut empty)? {
                Value::Unsigned(section) => section,
                Value::Bytes(name) => named(&name).ok_or(DAMAGED)?,
                _ => return Err(DAMAGED),
            };
            let content = value(&mut input, 0, &mut empty)?;
            match (section, content) {
                (0x73, Value::List(fields)) => {
                    let mut fields = fields.into_iter();
                    message.message_id = fields.next().and_then(|v| word(&v));
                    // Skipped: user-id, to, subject, reply-to.
                    message.correlation_id = fields.nth(4).and_then(|v| word(&v));
                    message.content_type = fields.next().and_then(|v| word(&v));
                }
                (0x74, Value::Map(entries)) => {
                    message.headers = entries
                        .into_iter()
                        .map(|(name, value)| (name.key(), value))
                        .collect();
                }
                (0x75, Value::Bytes(part)) => data.push(part),
                (0x77, content) => message.body = content.into_bytes(),
                // Header, annotations, footer, and a body that is a list.
                (0x70..=0x72 | 0x76 | 0x78, _) => {}
                _ => return Err(DAMAGED),
            }
        }
        if data.len() > 1 {
            let mut body = BytesMut::new();
            for part in &data {
                body.extend_from_slice(part);
            }
            message.body = Some(body.freeze());
        } else if let Some(part) = data.pop() {
            message.body = Some(part);
        }
        Ok(message)
    }
}

/// The number of the section that `name` names: a descriptor may be either.
fn named(name: &[u8]) -> Option<u64> {
    Some(match name {
        b"amqp:header:list" => 0x70,
        b"amqp:delivery-annotations:map" => 0x71,
        b"amqp:message-annotations:map" => 0x72,
        b"amqp:properties:list" => 0x73,
        b"amqp:application-properties:map" => 0x74,
        b"amqp:data:binary" => 0x75,
        b"amqp:amqp-sequence:list" => 0x76,
        b"amqp:amqp-value:*" => 0x77,
        b"amqp:footer:map" => 0x78,
        _ => return None,
    })
}

/// The text of a field; None for null.
fn word(value: &Value) -> Option<String> {
    (*value != Value::Null).then(|| value.key())
}

/// The next value of `input`, which is `depth` values deep.
fn value(input: &mut Input, depth: usize, empty: &mut u32) -> Result<Value, RabbitError> {
    let code = input.u8()?;
    plain(code, input, depth, empty)
}

/// The value of the kind `code` whose bytes are next.
fn plain(code: u8, input: &mut Input, depth: usize, empty: &mut u32) -> Result<Value, RabbitError> {
    if depth > DEEPEST {
        return Err(RabbitError::Protocol(
            "a value in a message is nested too deep",
        ));
    }
    Ok(match code {
        // A described value: what describes it is not needed.
        0x00 => {
            value(input, depth + 1, empty)?;
            value(input, depth + 1, empty)?
        }
        0x40 => Value::Null,
        0x41 => Value::Bool(true),
        0x42 => Value::Bool(false),
        0x43 | 0x44 => Value::Unsigned(0),
        0x45 => Value::List(Vec::new()),
        0x50 | 0x52 | 0x53 => Value::Unsigned(u64::from(input.u8()?)),
        0x51 | 0x54 | 0x55 => Value::Int(i64::from(i8::from_be_bytes(input.array()?))),
        0x56 => Value::Bool(input.u8()? != 0),
        0x60 => Value::Unsigned(u64::from(input.u16()?)),
        0x61 => Value::Int(i64::from(i16::from_be_bytes(input.array()?))),
        0x70 => Value::Unsigned(u64::from(input.u32()?)),
        0x71 => Value::Int(i64::from(i32::from_be_bytes(input.array()?))),
        0x72 => Value::Double(f64::from(f32::from_be_bytes(input.array()?))),
        0x73 => {
            let letter = char::from_u32(input.u32()?).ok_or(DAMAGED)?;
            Value::text(letter.encode_utf8(&mut [0; 4]))
        }
        0x80 => Value::Unsigned(input.u64()?),
        // A long, and a time in milliseconds.
        0x81 | 0x83 => Value::Int(input.i64()?),
        0x82 => Value::Double(f64::from_be_bytes(input.array()?)),
        // Decimals, as their bytes.
        0x74 => Value::Bytes(input.take(4)?),
        0x84 => Value::Bytes(input.take(8)?),
        0x94 => Value::Bytes(input.take(16)?),
        0x98 => Value::text(&uuid(input.array()?)),
        0xa0 | 0xa1 | 0xa3 => {
            let length = input.u8()?;
            bytes(code, input, u32::from(length))?
        }
        0xb0 | 0xb1 | 0xb3 => {
            let length = input.u32()?;
            bytes(code, input, length)?
        }
        0xc0 | 0xc1 | 0xd0 | 0xd1 => {
            let (mut inner, count) = compound(code < 0xd0, input)?;
            let mut values = Vec::new();
            for _ in 0..count {
                values.push(value(&mut inner, depth + 1, empty)?);
            }
            if code & 1 == 0 {
                Value::List(values)
            } else {
                Value::Map(pairs(values)?)
            }
        }
        0xe0 | 0xf0 => {
            let (mut inner, count) = compound(code == 0xe0, input)?;
            let mut code = inner.u8()?;
            if code == 0 {
                value(&mut inner, depth + 1, empty)?;
                code = inner.u8()?;
            }
            // Values without bytes would let a short message ask for four thousand million of them.
            let without_bytes = (0x40..=0x45).contains(&code);
            if without_bytes {
                *empty = empty.checked_sub(count).ok_or(DAMAGED)?;
            }
            let mut values = Vec::new();
            for _ in 0..count {
                if !without_bytes && inner.is_empty() {
                    return Err(DAMAGED);
                }
                values.push(plain(code, &mut inner, depth + 1, empty)?);
            }
            Value::List(values)
        }
        _ => return Err(DAMAGED),
    })
}

fn bytes(code: u8, input: &mut Input, length: u32) -> Result<Value, RabbitError> {
    let bytes = input.take(usize::try_from(length).map_err(|_| DAMAGED)?)?;
    if code & 0x0f != 0 {
        text(&bytes)?;
    }
    Ok(Value::Bytes(bytes))
}

/// The bytes of a list, map or array and the number of its values.
fn compound(short: bool, input: &mut Input) -> Result<(Input, u32), RabbitError> {
    let length = if short {
        u32::from(input.u8()?)
    } else {
        input.u32()?
    };
    let mut inner = Input::new(input.take(usize::try_from(length).map_err(|_| DAMAGED)?)?);
    let count = if short {
        u32::from(inner.u8()?)
    } else {
        inner.u32()?
    };
    Ok((inner, count))
}

fn pairs(values: Vec<Value>) -> Result<Vec<(Value, Value)>, RabbitError> {
    let mut pairs = Vec::with_capacity(values.len() / 2);
    let mut values = values.into_iter();
    while let Some(name) = values.next() {
        pairs.push((name, values.next().ok_or(DAMAGED)?));
    }
    Ok(pairs)
}

fn uuid(bytes: [u8; 16]) -> String {
    use std::fmt::Write;
    let mut text = String::with_capacity(36);
    for (i, byte) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            text.push('-');
        }
        let _ = write!(text, "{byte:02x}");
    }
    text
}

#[cfg(test)]
mod tests;
