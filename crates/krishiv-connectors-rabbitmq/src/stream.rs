// SPDX-License-Identifier: Apache-2.0
//! The frames of the RabbitMQ stream protocol, as far as reading needs them.

pub(crate) mod chunk;
pub(crate) mod client;
pub(crate) mod message;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::broker::Packet;
use crate::error::{RabbitError, response};
use crate::input::{Input, text};

/// The largest frame that is accepted. A chunk can be larger than the limit that the two sides agree on.
const LARGEST: usize = 256 << 20;
/// The bit that marks the key of an answer.
const ANSWER: u16 = 0x8000;

mod key {
    pub(super) const SUBSCRIBE: u16 = 7;
    pub(super) const DELIVER: u16 = 8;
    pub(super) const CREDIT: u16 = 9;
    pub(super) const METADATA: u16 = 15;
    pub(super) const METADATA_UPDATE: u16 = 16;
    pub(super) const PEER_PROPERTIES: u16 = 17;
    pub(super) const SASL_HANDSHAKE: u16 = 18;
    pub(super) const SASL_AUTHENTICATE: u16 = 19;
    pub(super) const TUNE: u16 = 20;
    pub(super) const OPEN: u16 = 21;
    pub(super) const CLOSE: u16 = 22;
    pub(super) const HEARTBEAT: u16 = 23;
    pub(super) const PARTITIONS: u16 = 25;
    pub(super) const STREAM_STATS: u16 = 28;
}

/// Where a subscription starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Begin {
    First,
    /// The last chunk with messages.
    Last,
    Offset(u64),
    /// Milliseconds since 1970: the chunk that holds the time.
    Time(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Request {
    PeerProperties(Vec<(String, String)>),
    SaslHandshake,
    SaslAuthenticate {
        mechanism: String,
        response: Bytes,
    },
    Open {
        virtual_host: String,
    },
    Close {
        code: u16,
        reason: String,
    },
    Metadata {
        stream: String,
    },
    Partitions {
        super_stream: String,
    },
    Subscribe {
        subscription: u8,
        stream: String,
        begin: Begin,
        credit: u16,
    },
    Stats {
        stream: String,
    },
}

/// What an answer holds besides its code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Answer {
    Nothing,
    Mechanisms(Vec<String>),
    Streams(Vec<String>),
    Stats(Vec<(String, i64)>),
    /// The address of the leader, when there is one.
    Leader(Option<(String, u32)>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Frame {
    /// With its number.
    Request(u32, Request),
    /// With the number of its request, the key of the request and the code.
    Answer(u32, u16, u16, Answer),
    Tune {
        frame: u32,
        heartbeat: u32,
    },
    Credit {
        subscription: u8,
        credit: u16,
    },
    CreditRefused {
        code: u16,
    },
    Deliver {
        subscription: u8,
        chunk: Bytes,
    },
    /// The stream moved or was deleted.
    Changed {
        code: u16,
    },
    Heartbeat,
    /// A frame that this client has no use for.
    Other,
}

const DAMAGED: RabbitError = RabbitError::Protocol("a frame of the stream protocol is damaged");

fn string(input: &mut Input) -> Result<String, RabbitError> {
    match input.u16()? {
        u16::MAX => Ok(String::new()),
        length => text(&input.take(usize::from(length))?),
    }
}

fn list<T>(
    input: &mut Input,
    mut each: impl FnMut(&mut Input) -> Result<T, RabbitError>,
) -> Result<Vec<T>, RabbitError> {
    let count = input.u32()?;
    // Every entry takes at least a byte, so a wrong count ends with the input.
    let mut entries = Vec::new();
    for _ in 0..count {
        entries.push(each(input)?);
    }
    Ok(entries)
}

fn put_string(output: &mut BytesMut, value: &str) -> Result<(), RabbitError> {
    let length =
        i16::try_from(value.len()).map_err(|_| RabbitError::client("a name is too long"))?;
    output.put_i16(length);
    output.put_slice(value.as_bytes());
    Ok(())
}

fn put_count(output: &mut BytesMut, count: usize) -> Result<(), RabbitError> {
    output.put_i32(i32::try_from(count).map_err(|_| RabbitError::client("a request is too long"))?);
    Ok(())
}

impl Request {
    pub(crate) fn key(&self) -> u16 {
        match self {
            Self::PeerProperties(_) => key::PEER_PROPERTIES,
            Self::SaslHandshake => key::SASL_HANDSHAKE,
            Self::SaslAuthenticate { .. } => key::SASL_AUTHENTICATE,
            Self::Open { .. } => key::OPEN,
            Self::Close { .. } => key::CLOSE,
            Self::Metadata { .. } => key::METADATA,
            Self::Partitions { .. } => key::PARTITIONS,
            Self::Subscribe { .. } => key::SUBSCRIBE,
            Self::Stats { .. } => key::STREAM_STATS,
        }
    }

    fn decode(key: u16, input: &mut Input) -> Result<Option<Self>, RabbitError> {
        Ok(Some(match key {
            key::PEER_PROPERTIES => {
                Self::PeerProperties(list(input, |input| Ok((string(input)?, string(input)?)))?)
            }
            key::SASL_HANDSHAKE => Self::SaslHandshake,
            key::SASL_AUTHENTICATE => {
                let mechanism = string(input)?;
                let length = input.u32()?;
                let length = if length == u32::MAX { 0 } else { length };
                let response = input.take(usize::try_from(length).map_err(|_| DAMAGED)?)?;
                Self::SaslAuthenticate {
                    mechanism,
                    response,
                }
            }
            key::OPEN => Self::Open {
                virtual_host: string(input)?,
            },
            key::CLOSE => Self::Close {
                code: input.u16()?,
                reason: string(input)?,
            },
            key::METADATA => {
                let mut streams = list(input, string)?;
                Self::Metadata {
                    stream: streams.pop().ok_or(DAMAGED)?,
                }
            }
            key::PARTITIONS => Self::Partitions {
                super_stream: string(input)?,
            },
            key::STREAM_STATS => Self::Stats {
                stream: string(input)?,
            },
            key::SUBSCRIBE => {
                let (subscription, stream) = (input.u8()?, string(input)?);
                let begin = match input.u16()? {
                    1 => Begin::First,
                    2 => Begin::Last,
                    4 => Begin::Offset(input.u64()?),
                    5 => Begin::Time(input.i64()?),
                    _ => return Err(DAMAGED),
                };
                Self::Subscribe {
                    subscription,
                    stream,
                    begin,
                    credit: input.u16()?,
                }
            }
            _ => return Ok(None),
        }))
    }

    fn encode(&self, output: &mut BytesMut) -> Result<(), RabbitError> {
        match self {
            Self::PeerProperties(properties) => {
                put_count(output, properties.len())?;
                for (name, value) in properties {
                    put_string(output, name)?;
                    put_string(output, value)?;
                }
            }
            Self::SaslHandshake => {}
            Self::SaslAuthenticate {
                mechanism,
                response,
            } => {
                put_string(output, mechanism)?;
                put_count(output, response.len())?;
                output.put_slice(response);
            }
            Self::Open { virtual_host: name }
            | Self::Partitions { super_stream: name }
            | Self::Stats { stream: name } => {
                put_string(output, name)?;
            }
            Self::Close { code, reason } => {
                output.put_u16(*code);
                put_string(output, reason)?;
            }
            Self::Metadata { stream } => {
                put_count(output, 1)?;
                put_string(output, stream)?;
            }
            Self::Subscribe {
                subscription,
                stream,
                begin,
                credit,
            } => {
                output.put_u8(*subscription);
                put_string(output, stream)?;
                match begin {
                    Begin::First => output.put_u16(1),
                    Begin::Last => output.put_u16(2),
                    Begin::Offset(offset) => {
                        output.put_u16(4);
                        output.put_u64(*offset);
                    }
                    Begin::Time(time) => {
                        output.put_u16(5);
                        output.put_i64(*time);
                    }
                }
                output.put_u16(*credit);
                put_count(output, 0)?;
            }
        }
        Ok(())
    }
}

/// The answer about one stream: its code and its leader.
fn metadata(input: &mut Input) -> Result<(u16, Answer), RabbitError> {
    let brokers = list(input, |input| {
        Ok((input.u16()?, string(input)?, input.u32()?))
    })?;
    let mut streams = list(input, |input| {
        string(input)?;
        let (code, leader) = (input.u16()?, input.u16()?);
        list(input, Input::u16)?;
        Ok((code, leader))
    })?;
    let (code, leader) = streams.pop().ok_or(DAMAGED)?;
    let leader = brokers
        .into_iter()
        .find(|(id, ..)| *id == leader)
        .map(|(_, host, port)| (host, port));
    Ok((code, Answer::Leader(leader)))
}

impl Frame {
    fn decode(input: &mut Input) -> Result<Self, RabbitError> {
        let (key, version) = (input.u16()?, input.u16()?);
        Ok(match key {
            key::TUNE => Self::Tune {
                frame: input.u32()?,
                heartbeat: input.u32()?,
            },
            key::HEARTBEAT => Self::Heartbeat,
            key::CREDIT => Self::Credit {
                subscription: input.u8()?,
                credit: input.u16()?,
            },
            key::METADATA_UPDATE => Self::Changed { code: input.u16()? },
            key::DELIVER => {
                let subscription = input.u8()?;
                if version >= 2 {
                    // The offset up to which the stream is safe.
                    input.u64()?;
                }
                Self::Deliver {
                    subscription,
                    chunk: input.take(input.len())?,
                }
            }
            key if key & ANSWER == 0 => {
                let number = input.u32()?;
                match Request::decode(key, input)? {
                    Some(request) => Self::Request(number, request),
                    None => Self::Other,
                }
            }
            key => match key & !ANSWER {
                key::CREDIT => Self::CreditRefused { code: input.u16()? },
                key::METADATA => {
                    let number = input.u32()?;
                    let (code, answer) = metadata(input)?;
                    Self::Answer(number, key::METADATA, code, answer)
                }
                key => {
                    let (number, code) = (input.u32()?, input.u16()?);
                    let answer = match key {
                        _ if code != response::OK => Answer::Nothing,
                        key::SASL_HANDSHAKE => Answer::Mechanisms(list(input, string)?),
                        key::PARTITIONS => Answer::Streams(list(input, string)?),
                        key::STREAM_STATS => {
                            Answer::Stats(list(input, |input| Ok((string(input)?, input.i64()?)))?)
                        }
                        _ => Answer::Nothing,
                    };
                    Self::Answer(number, key, code, answer)
                }
            },
        })
    }

    fn encode(&self, output: &mut BytesMut) -> Result<(), RabbitError> {
        let mut head = |key: u16| {
            output.put_u16(key);
            output.put_u16(1);
        };
        match self {
            Self::Request(number, request) => {
                head(request.key());
                output.put_u32(*number);
                request.encode(output)?;
            }
            Self::Tune { frame, heartbeat } => {
                head(key::TUNE);
                output.put_u32(*frame);
                output.put_u32(*heartbeat);
            }
            Self::Credit {
                subscription,
                credit,
            } => {
                head(key::CREDIT);
                output.put_u8(*subscription);
                output.put_u16(*credit);
            }
            Self::Heartbeat => head(key::HEARTBEAT),
            Self::Deliver {
                subscription,
                chunk,
            } => {
                head(key::DELIVER);
                output.put_u8(*subscription);
                output.put_slice(chunk);
            }
            Self::Changed { code } => {
                head(key::METADATA_UPDATE);
                output.put_u16(*code);
                put_string(output, "")?;
            }
            Self::CreditRefused { code } => {
                head(key::CREDIT | ANSWER);
                output.put_u16(*code);
                output.put_u8(0);
            }
            Self::Answer(number, key, code, answer) => {
                head(key | ANSWER);
                output.put_u32(*number);
                if let Answer::Leader(leader) = answer {
                    put_count(output, leader.iter().len())?;
                    if let Some((host, port)) = leader {
                        output.put_u16(0);
                        put_string(output, host)?;
                        output.put_u32(*port);
                    }
                    put_count(output, 1)?;
                    put_string(output, "")?;
                    output.put_u16(*code);
                    output.put_u16(if leader.is_some() { 0 } else { u16::MAX });
                    return put_count(output, 0);
                }
                output.put_u16(*code);
                match answer {
                    Answer::Nothing | Answer::Leader(_) => {}
                    Answer::Mechanisms(names) | Answer::Streams(names) => {
                        put_count(output, names.len())?;
                        for name in names {
                            put_string(output, name)?;
                        }
                    }
                    Answer::Stats(stats) => {
                        put_count(output, stats.len())?;
                        for (name, value) in stats {
                            put_string(output, name)?;
                            output.put_i64(*value);
                        }
                    }
                }
            }
            Self::Other => {
                return Err(RabbitError::client("a frame without a meaning is not sent"));
            }
        }
        Ok(())
    }
}

impl Packet for Frame {
    fn take(input: &mut BytesMut) -> Result<Option<Self>, RabbitError> {
        let Some(size) = input.first_chunk::<4>() else {
            return Ok(None);
        };
        let size = usize::try_from(u32::from_be_bytes(*size)).map_err(|_| DAMAGED)?;
        if size > LARGEST {
            return Err(RabbitError::Protocol(
                "the broker sent a frame that is too large",
            ));
        }
        if input.len() - 4 < size {
            return Ok(None);
        }
        input.advance(4);
        Self::decode(&mut Input::new(input.split_to(size).freeze())).map(Some)
    }

    fn put(&self, output: &mut BytesMut) -> Result<(), RabbitError> {
        let mut frame = BytesMut::new();
        self.encode(&mut frame)?;
        put_count(output, frame.len())?;
        output.put_slice(&frame);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
