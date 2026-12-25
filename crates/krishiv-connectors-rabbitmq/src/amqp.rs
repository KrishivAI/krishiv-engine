// SPDX-License-Identifier: Apache-2.0
//! Frames of AMQP 0.9.1: the methods, content headers and values that the connector uses.

pub(crate) mod consumer;
pub(crate) mod link;
pub(crate) mod publisher;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::RabbitError;
use crate::input::{DEEPEST, Input, text};
use crate::value::Value;

/// What a client says first.
pub(crate) const GREETING: &[u8; 8] = b"AMQP\x00\x00\x09\x01";
/// A frame's bytes around its payload.
pub(crate) const FRAME_OVERHEAD: usize = 8;
/// The largest frame that is accepted or asked for.
pub(crate) const MAX_FRAME: u32 = 131_072;
/// Persistent messages survive a restart of the broker.
pub(crate) const PERSISTENT: u8 = 2;

const END: u8 = 0xce;
const BASIC: u16 = 60;

/// A header table, in the order of the message.
pub(crate) type Table = Vec<(String, Value)>;

/// A frame.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Frame {
    Method(u16, Method),
    Header(u16, Header),
    Body(u16, Bytes),
    Heartbeat,
}

/// The header of a message.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Header {
    pub(crate) size: u64,
    pub(crate) properties: Properties,
}

/// The properties of a message.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Properties {
    pub(crate) content_type: Option<String>,
    pub(crate) content_encoding: Option<String>,
    pub(crate) headers: Table,
    pub(crate) delivery_mode: Option<u8>,
    pub(crate) correlation_id: Option<String>,
    pub(crate) message_id: Option<String>,
    /// Seconds since 1970.
    pub(crate) timestamp: Option<u64>,
}

/// Why a connection or a channel was closed, or a message came back.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Reply {
    pub(crate) code: u16,
    pub(crate) text: String,
}

/// A method. The fields that the connector never sets are written as zero and skipped at reading.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Method {
    Start {
        mechanisms: String,
    },
    StartOk {
        properties: Table,
        mechanism: String,
        response: Bytes,
    },
    Secure,
    Tune {
        channels: u16,
        frame: u32,
        heartbeat: u16,
    },
    TuneOk {
        channels: u16,
        frame: u32,
        heartbeat: u16,
    },
    Open {
        virtual_host: String,
    },
    OpenOk,
    Close(Reply),
    CloseOk,
    Blocked,
    Unblocked,
    ChannelOpen,
    ChannelOpenOk,
    Flow {
        active: bool,
    },
    FlowOk {
        active: bool,
    },
    ChannelClose(Reply),
    ChannelCloseOk,
    Qos {
        prefetch: u16,
    },
    QosOk,
    Consume {
        queue: String,
        tag: String,
    },
    ConsumeOk {
        tag: String,
    },
    Cancel {
        tag: String,
    },
    Publish {
        exchange: String,
        routing_key: String,
        mandatory: bool,
    },
    Return(Reply),
    Deliver {
        delivery: u64,
        redelivered: bool,
        exchange: String,
        routing_key: String,
    },
    Ack {
        delivery: u64,
        multiple: bool,
    },
    Nack {
        delivery: u64,
        multiple: bool,
    },
    ConfirmSelect,
    ConfirmSelectOk,
}

impl Frame {
    /// The first frame of `input`, removed from it; None while it is incomplete.
    pub(crate) fn decode(input: &mut BytesMut) -> Result<Option<Self>, RabbitError> {
        // A broker that does not speak 0.9.1 answers with the version it speaks, in place of a frame.
        if input.starts_with(b"AMQP") {
            return Err(RabbitError::Protocol(
                "the broker speaks another version of AMQP",
            ));
        }
        let Some(&[kind, c0, c1, s0, s1, s2, s3]) = input.first_chunk() else {
            return Ok(None);
        };
        let size = u32::from_be_bytes([s0, s1, s2, s3]);
        if size > MAX_FRAME {
            return Err(RabbitError::Protocol("a frame is too large"));
        }
        let whole = usize::try_from(size)
            .unwrap_or(usize::MAX)
            .saturating_add(FRAME_OVERHEAD);
        if input.len() < whole {
            return Ok(None);
        }
        let mut frame = input.split_to(whole).freeze();
        if frame.last() != Some(&END) {
            return Err(RabbitError::Protocol("a frame has no end"));
        }
        frame.truncate(whole - 1);
        frame.advance(FRAME_OVERHEAD - 1);
        let channel = u16::from_be_bytes([c0, c1]);
        let mut payload = Input::new(frame);
        Ok(Some(match kind {
            1 => Self::Method(channel, Method::decode(&mut payload)?),
            2 => Self::Header(channel, Header::decode(&mut payload)?),
            3 => Self::Body(channel, payload.rest()),
            8 => Self::Heartbeat,
            _ => return Err(RabbitError::Protocol("a frame has an unknown type")),
        }))
    }

    pub(crate) fn encode(&self, output: &mut BytesMut) -> Result<(), RabbitError> {
        let (kind, channel) = match self {
            Self::Method(channel, _) => (1, *channel),
            Self::Header(channel, _) => (2, *channel),
            Self::Body(channel, _) => (3, *channel),
            Self::Heartbeat => (8, 0),
        };
        output.put_u8(kind);
        output.put_u16(channel);
        long(output, |out| match self {
            Self::Method(_, method) => method.encode(out),
            Self::Header(_, header) => header.encode(out),
            Self::Body(_, body) => {
                out.put_slice(body);
                Ok(())
            }
            Self::Heartbeat => Ok(()),
        })?;
        output.put_u8(END);
        Ok(())
    }
}

/// Whether bit `n` is set, counted from the lowest.
fn bit(bits: u8, n: u8) -> bool {
    bits >> n & 1 == 1
}

impl Method {
    fn decode(input: &mut Input) -> Result<Self, RabbitError> {
        let id = (input.u16()?, input.u16()?);
        Ok(match id {
            (10, 10) => {
                input.take(2)?;
                input.take_long()?;
                Self::Start {
                    mechanisms: text(&input.take_long()?)?,
                }
            }
            (10, 11) => Self::StartOk {
                properties: table(input, 0)?,
                mechanism: short(input)?,
                response: input.take_long()?,
            },
            (10, 20) => Self::Secure,
            (10, 30) => Self::Tune {
                channels: input.u16()?,
                frame: input.u32()?,
                heartbeat: input.u16()?,
            },
            (10, 31) => Self::TuneOk {
                channels: input.u16()?,
                frame: input.u32()?,
                heartbeat: input.u16()?,
            },
            (10, 40) => Self::Open {
                virtual_host: short(input)?,
            },
            (10, 41) => Self::OpenOk,
            (10, 50) => Self::Close(reply(input)?),
            (10, 51) => Self::CloseOk,
            (10, 60) => Self::Blocked,
            (10, 61) => Self::Unblocked,
            (20, 10) => Self::ChannelOpen,
            (20, 11) => Self::ChannelOpenOk,
            (20, 20) => Self::Flow {
                active: bit(input.u8()?, 0),
            },
            (20, 21) => Self::FlowOk {
                active: bit(input.u8()?, 0),
            },
            (20, 40) => Self::ChannelClose(reply(input)?),
            (20, 41) => Self::ChannelCloseOk,
            (BASIC, 10) => {
                input.take(4)?;
                Self::Qos {
                    prefetch: input.u16()?,
                }
            }
            (BASIC, 11) => Self::QosOk,
            (BASIC, 20) => {
                input.take(2)?;
                Self::Consume {
                    queue: short(input)?,
                    tag: short(input)?,
                }
            }
            (BASIC, 21) => Self::ConsumeOk { tag: short(input)? },
            (BASIC, 30) => Self::Cancel { tag: short(input)? },
            (BASIC, 40) => {
                input.take(2)?;
                Self::Publish {
                    exchange: short(input)?,
                    routing_key: short(input)?,
                    mandatory: bit(input.u8()?, 0),
                }
            }
            (BASIC, 50) => Self::Return(reply(input)?),
            (BASIC, 60) => {
                short(input)?;
                Self::Deliver {
                    delivery: input.u64()?,
                    redelivered: bit(input.u8()?, 0),
                    exchange: short(input)?,
                    routing_key: short(input)?,
                }
            }
            (BASIC, 80) => Self::Ack {
                delivery: input.u64()?,
                multiple: bit(input.u8()?, 0),
            },
            (BASIC, 120) => Self::Nack {
                delivery: input.u64()?,
                multiple: bit(input.u8()?, 0),
            },
            (85, 10) => Self::ConfirmSelect,
            (85, 11) => Self::ConfirmSelectOk,
            _ => return Err(RabbitError::Protocol("a method is unknown")),
        })
    }

    fn id(&self) -> (u16, u16) {
        match self {
            Self::Start { .. } => (10, 10),
            Self::StartOk { .. } => (10, 11),
            Self::Secure => (10, 20),
            Self::Tune { .. } => (10, 30),
            Self::TuneOk { .. } => (10, 31),
            Self::Open { .. } => (10, 40),
            Self::OpenOk => (10, 41),
            Self::Close(_) => (10, 50),
            Self::CloseOk => (10, 51),
            Self::Blocked => (10, 60),
            Self::Unblocked => (10, 61),
            Self::ChannelOpen => (20, 10),
            Self::ChannelOpenOk => (20, 11),
            Self::Flow { .. } => (20, 20),
            Self::FlowOk { .. } => (20, 21),
            Self::ChannelClose(_) => (20, 40),
            Self::ChannelCloseOk => (20, 41),
            Self::Qos { .. } => (BASIC, 10),
            Self::QosOk => (BASIC, 11),
            Self::Consume { .. } => (BASIC, 20),
            Self::ConsumeOk { .. } => (BASIC, 21),
            Self::Cancel { .. } => (BASIC, 30),
            Self::Publish { .. } => (BASIC, 40),
            Self::Return(_) => (BASIC, 50),
            Self::Deliver { .. } => (BASIC, 60),
            Self::Ack { .. } => (BASIC, 80),
            Self::Nack { .. } => (BASIC, 120),
            Self::ConfirmSelect => (85, 10),
            Self::ConfirmSelectOk => (85, 11),
        }
    }

    fn encode(&self, out: &mut BytesMut) -> Result<(), RabbitError> {
        let (class, method) = self.id();
        out.put_u16(class);
        out.put_u16(method);
        match self {
            Self::Start { mechanisms } => {
                out.put_slice(&[0, 9]);
                put_table(out, &[])?;
                put_long(out, mechanisms.as_bytes())?;
                put_long(out, b"en_US")?;
            }
            Self::StartOk {
                properties,
                mechanism,
                response,
            } => {
                put_table(out, properties)?;
                put_short(out, mechanism)?;
                put_long(out, response)?;
                put_short(out, "en_US")?;
            }
            Self::Secure => put_long(out, b"")?,
            Self::Tune {
                channels,
                frame,
                heartbeat,
            }
            | Self::TuneOk {
                channels,
                frame,
                heartbeat,
            } => {
                out.put_u16(*channels);
                out.put_u32(*frame);
                out.put_u16(*heartbeat);
            }
            Self::Open { virtual_host } => {
                put_short(out, virtual_host)?;
                out.put_slice(&[0, 0]);
            }
            Self::OpenOk | Self::Blocked | Self::ChannelOpen | Self::ConfirmSelect => out.put_u8(0),
            Self::ChannelOpenOk => out.put_u32(0),
            Self::Close(reply) | Self::ChannelClose(reply) => {
                put_reply(out, reply)?;
                out.put_u32(0);
            }
            Self::CloseOk
            | Self::Unblocked
            | Self::ChannelCloseOk
            | Self::QosOk
            | Self::ConfirmSelectOk => {}
            Self::Flow { active } | Self::FlowOk { active } => out.put_u8(u8::from(*active)),
            Self::Qos { prefetch } => {
                out.put_u32(0);
                out.put_u16(*prefetch);
                out.put_u8(0);
            }
            Self::Consume { queue, tag } => {
                out.put_u16(0);
                put_short(out, queue)?;
                put_short(out, tag)?;
                out.put_u8(0);
                put_table(out, &[])?;
            }
            Self::ConsumeOk { tag } => put_short(out, tag)?,
            Self::Cancel { tag } => {
                put_short(out, tag)?;
                out.put_u8(1);
            }
            Self::Publish {
                exchange,
                routing_key,
                mandatory,
            } => {
                out.put_u16(0);
                put_short(out, exchange)?;
                put_short(out, routing_key)?;
                out.put_u8(u8::from(*mandatory));
            }
            Self::Return(reply) => {
                put_reply(out, reply)?;
                out.put_slice(&[0, 0]);
            }
            Self::Deliver {
                delivery,
                redelivered,
                exchange,
                routing_key,
            } => {
                put_short(out, "")?;
                out.put_u64(*delivery);
                out.put_u8(u8::from(*redelivered));
                put_short(out, exchange)?;
                put_short(out, routing_key)?;
            }
            Self::Ack { delivery, multiple } => {
                out.put_u64(*delivery);
                out.put_u8(u8::from(*multiple));
            }
            // The second bit asks the broker to give the message out again.
            Self::Nack { delivery, multiple } => {
                out.put_u64(*delivery);
                out.put_u8(u8::from(*multiple) | 2);
            }
        }
        Ok(())
    }
}

impl Header {
    fn decode(input: &mut Input) -> Result<Self, RabbitError> {
        input.take(4)?;
        let size = input.u64()?;
        let flags = input.u16()?;
        if flags & 1 == 1 {
            return Err(RabbitError::Protocol("a message has unknown properties"));
        }
        let mut found = Properties::default();
        let has = |n: u16| flags >> (15 - n) & 1 == 1;
        let words = |n: u16, input: &mut Input| has(n).then(|| short(input)).transpose();
        found.content_type = words(0, input)?;
        found.content_encoding = words(1, input)?;
        if has(2) {
            found.headers = table(input, 0)?;
        }
        found.delivery_mode = has(3).then(|| input.u8()).transpose()?;
        if has(4) {
            input.u8()?;
        }
        found.correlation_id = words(5, input)?;
        words(6, input)?;
        words(7, input)?;
        found.message_id = words(8, input)?;
        found.timestamp = has(9).then(|| input.u64()).transpose()?;
        Ok(Self {
            size,
            properties: found,
        })
    }

    fn encode(&self, out: &mut BytesMut) -> Result<(), RabbitError> {
        let found = &self.properties;
        out.put_u16(BASIC);
        out.put_u16(0);
        out.put_u64(self.size);
        let set = [
            (0, found.content_type.is_some()),
            (1, found.content_encoding.is_some()),
            (2, !found.headers.is_empty()),
            (3, found.delivery_mode.is_some()),
            (5, found.correlation_id.is_some()),
            (8, found.message_id.is_some()),
            (9, found.timestamp.is_some()),
        ];
        let flags = set.iter().map(|(n, set)| u16::from(*set) << (15 - n));
        out.put_u16(flags.sum());
        for words in [&found.content_type, &found.content_encoding]
            .into_iter()
            .flatten()
        {
            put_short(out, words)?;
        }
        if !found.headers.is_empty() {
            put_table(out, &found.headers)?;
        }
        if let Some(mode) = found.delivery_mode {
            out.put_u8(mode);
        }
        for words in [&found.correlation_id, &found.message_id]
            .into_iter()
            .flatten()
        {
            put_short(out, words)?;
        }
        if let Some(seconds) = found.timestamp {
            out.put_u64(seconds);
        }
        Ok(())
    }
}

fn reply(input: &mut Input) -> Result<Reply, RabbitError> {
    let code = input.u16()?;
    let length = input.u8()?;
    // For the log only, so damaged text is no reason to lose the code.
    let text = String::from_utf8_lossy(&input.take(length.into())?).into_owned();
    Ok(Reply { code, text })
}

fn put_reply(out: &mut BytesMut, reply: &Reply) -> Result<(), RabbitError> {
    out.put_u16(reply.code);
    put_short(out, &reply.text)
}

fn short(input: &mut Input) -> Result<String, RabbitError> {
    let length = input.u8()?;
    text(&input.take(length.into())?)
}

fn put_short(out: &mut BytesMut, text: &str) -> Result<(), RabbitError> {
    let length = u8::try_from(text.len());
    out.put_u8(length.map_err(|_| RabbitError::client("a name is longer than 255 bytes"))?);
    out.put_slice(text.as_bytes());
    Ok(())
}

fn put_long(out: &mut BytesMut, bytes: &[u8]) -> Result<(), RabbitError> {
    long(out, |out| {
        out.put_slice(bytes);
        Ok(())
    })
}

/// Writes what `fill` writes, with its length in front.
fn long(
    out: &mut BytesMut,
    fill: impl FnOnce(&mut BytesMut) -> Result<(), RabbitError>,
) -> Result<(), RabbitError> {
    let at = out.len();
    out.put_u32(0);
    fill(out)?;
    let length = u32::try_from(out.len() - at - 4);
    let length = length.map_err(|_| RabbitError::client("a message is too large"))?;
    if let Some(place) = out.get_mut(at..at + 4) {
        place.copy_from_slice(&length.to_be_bytes());
    }
    Ok(())
}

fn table(input: &mut Input, depth: usize) -> Result<Table, RabbitError> {
    let mut input = Input::new(input.take_long()?);
    let mut found = Vec::new();
    while !input.is_empty() {
        let key = short(&mut input)?;
        found.push((key, field(&mut input, depth)?));
    }
    Ok(found)
}

fn put_table(out: &mut BytesMut, table: &[(String, Value)]) -> Result<(), RabbitError> {
    long(out, |out| {
        for (key, value) in table {
            put_short(out, key)?;
            put_field(out, value)?;
        }
        Ok(())
    })
}

/// A value, with the type letters as RabbitMQ uses them.
fn field(input: &mut Input, depth: usize) -> Result<Value, RabbitError> {
    if depth > DEEPEST {
        return Err(RabbitError::Protocol("a header is nested too deep"));
    }
    Ok(match input.u8()? {
        b't' => Value::Bool(input.u8()? != 0),
        b'b' => Value::Int(i8::from_be_bytes(input.array()?).into()),
        b'B' => Value::Int(input.u8()?.into()),
        b's' => Value::Int(i16::from_be_bytes(input.array()?).into()),
        b'u' => Value::Int(input.u16()?.into()),
        b'I' => Value::Int(i32::from_be_bytes(input.array()?).into()),
        b'i' => Value::Int(input.u32()?.into()),
        b'l' => Value::Int(input.i64()?),
        b'T' => Value::Unsigned(input.u64()?),
        b'f' => Value::Double(f32::from_be_bytes(input.array()?).into()),
        b'd' => Value::Double(f64::from_be_bytes(input.array()?)),
        b'D' => {
            let scale = input.u8()?;
            Value::text(&decimal(i32::from_be_bytes(input.array()?), scale))
        }
        b'S' | b'x' => Value::Bytes(input.take_long()?),
        b'A' => {
            let mut items = Input::new(input.take_long()?);
            let mut found = Vec::new();
            while !items.is_empty() {
                found.push(field(&mut items, depth + 1)?);
            }
            Value::List(found)
        }
        b'F' => {
            let entries = table(input, depth + 1)?;
            Value::Map(
                entries
                    .into_iter()
                    .map(|(k, v)| (Value::text(&k), v))
                    .collect(),
            )
        }
        b'V' => Value::Null,
        _ => return Err(RabbitError::Protocol("a header has an unknown type")),
    })
}

/// `unscaled` with `scale` digits after the point.
fn decimal(unscaled: i32, scale: u8) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let scale = usize::from(scale);
    let digits = format!("{:0>width$}", unscaled.unsigned_abs(), width = scale + 1);
    let (whole, part) = digits.split_at(digits.len() - scale);
    let point = if scale == 0 { "" } else { "." };
    format!("{sign}{whole}{point}{part}")
}

fn put_field(out: &mut BytesMut, value: &Value) -> Result<(), RabbitError> {
    match value {
        Value::Null => out.put_u8(b'V'),
        Value::Bool(v) => out.put_slice(&[b't', u8::from(*v)]),
        Value::Int(v) => {
            out.put_u8(b'l');
            out.put_i64(*v);
        }
        Value::Unsigned(v) => {
            out.put_u8(b'T');
            out.put_u64(*v);
        }
        Value::Double(v) => {
            out.put_u8(b'd');
            out.put_f64(*v);
        }
        Value::Bytes(v) => {
            out.put_u8(b'S');
            put_long(out, v)?;
        }
        Value::List(items) => {
            out.put_u8(b'A');
            long(out, |out| {
                items.iter().try_for_each(|item| put_field(out, item))
            })?;
        }
        Value::Map(entries) => {
            out.put_u8(b'F');
            long(out, |out| {
                entries.iter().try_for_each(|(key, value)| {
                    put_short(out, &key.key())?;
                    put_field(out, value)
                })
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
