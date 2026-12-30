// SPDX-License-Identifier: Apache-2.0
//! The control packets of MQTT 3.1.1 and 5 as bytes. The bytes of a broker are untrusted: a bad length or a string that
//! is not UTF-8 is an error.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::{MqttError, reason};

/// The protocol of a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Version {
    /// 3.1.1, protocol level 4.
    V311,
    /// 5.0, protocol level 5.
    V5,
}

/// The delivery promise of one message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[expect(
    clippy::enum_variant_names,
    reason = "the names the MQTT specification uses"
)]
pub(crate) enum Qos {
    AtMostOnce,
    AtLeastOnce,
    ExactlyOnce,
}

impl Qos {
    pub(crate) fn of(bits: u8) -> Option<Self> {
        match bits {
            0 => Some(Self::AtMostOnce),
            1 => Some(Self::AtLeastOnce),
            2 => Some(Self::ExactlyOnce),
            _ => None,
        }
    }

    pub(crate) fn bits(self) -> u8 {
        match self {
            Self::AtMostOnce => 0,
            Self::AtLeastOnce => 1,
            Self::ExactlyOnce => 2,
        }
    }
}

/// The largest remaining length the protocol can write.
pub(crate) const MAX_LENGTH: usize = 268_435_455;

/// The properties of MQTT 5 the connector reads or writes; the others are checked for their form and left out.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Properties {
    pub(crate) session_expiry: Option<u32>,
    pub(crate) server_keep_alive: Option<u16>,
    pub(crate) receive_maximum: Option<u16>,
    pub(crate) maximum_qos: Option<u8>,
    pub(crate) retain_available: Option<bool>,
    pub(crate) maximum_packet_size: Option<u32>,
    pub(crate) shared_available: Option<bool>,
    pub(crate) topic_alias: Option<u16>,
    pub(crate) content_type: Option<String>,
    pub(crate) reason: Option<String>,
    pub(crate) user: Vec<(String, String)>,
}

/// A message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Publish {
    pub(crate) dup: bool,
    pub(crate) qos: Qos,
    pub(crate) retain: bool,
    pub(crate) topic: String,
    /// 0 with QoS 0.
    pub(crate) id: u16,
    pub(crate) properties: Properties,
    pub(crate) payload: Bytes,
}

/// The first packet of a connection.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Connect {
    pub(crate) clean: bool,
    pub(crate) keep_alive: u16,
    pub(crate) client_id: String,
    pub(crate) user: Option<String>,
    pub(crate) password: Option<Bytes>,
    pub(crate) properties: Properties,
}

impl std::fmt::Debug for Connect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Connect({}, clean: {})", self.client_id, self.clean)
    }
}

/// A topic filter with what is asked for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Filter {
    pub(crate) filter: String,
    pub(crate) qos: Qos,
    /// Retained messages come only when the subscription is new (MQTT 5).
    pub(crate) retained_once: bool,
}

/// One control packet. The acknowledgements carry a reason code, which 3.1.1 does not have: it reads as success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Packet {
    Connect(Connect),
    ConnAck {
        session_present: bool,
        code: u8,
        properties: Properties,
    },
    Publish(Publish),
    PubAck {
        id: u16,
        code: u8,
    },
    PubRec {
        id: u16,
        code: u8,
    },
    PubRel {
        id: u16,
        code: u8,
    },
    PubComp {
        id: u16,
        code: u8,
    },
    Subscribe {
        id: u16,
        filters: Vec<Filter>,
    },
    SubAck {
        id: u16,
        codes: Vec<u8>,
    },
    Unsubscribe {
        id: u16,
        filters: Vec<String>,
    },
    UnsubAck {
        id: u16,
        /// One reason code per filter; none with MQTT 3.1.1.
        codes: Vec<u8>,
    },
    PingReq,
    PingResp,
    Disconnect {
        code: u8,
        properties: Properties,
    },
}

impl Packet {
    /// Adds the packet to `out`.
    pub(crate) fn encode(&self, version: Version, out: &mut BytesMut) -> Result<(), MqttError> {
        let v5 = version == Version::V5;
        let mut body = BytesMut::new();
        let mut payload = Bytes::new();
        let first = match self {
            Self::Connect(c) => {
                put_text(&mut body, "MQTT")?;
                body.put_u8(if v5 { 5 } else { 4 });
                let flag = |on: bool, bit: u8| if on { 1 << bit } else { 0 };
                body.put_u8(
                    flag(c.clean, 1) | flag(c.password.is_some(), 6) | flag(c.user.is_some(), 7),
                );
                body.put_u16(c.keep_alive);
                if v5 {
                    c.properties.encode(&mut body)?;
                }
                put_text(&mut body, &c.client_id)?;
                if let Some(user) = &c.user {
                    put_text(&mut body, user)?;
                }
                if let Some(password) = &c.password {
                    put_bytes(&mut body, password)?;
                }
                0x10
            }
            Self::ConnAck {
                session_present,
                code,
                properties,
            } => {
                body.put_u8(u8::from(*session_present));
                body.put_u8(*code);
                if v5 {
                    properties.encode(&mut body)?;
                }
                0x20
            }
            Self::Publish(p) => {
                put_text(&mut body, &p.topic)?;
                if p.qos != Qos::AtMostOnce {
                    body.put_u16(p.id);
                }
                if v5 {
                    p.properties.encode(&mut body)?;
                }
                payload = p.payload.clone();
                0x30 | (u8::from(p.dup) << 3) | (p.qos.bits() << 1) | u8::from(p.retain)
            }
            Self::PubAck { id, code } => ack(&mut body, v5, *id, *code, 0x40),
            Self::PubRec { id, code } => ack(&mut body, v5, *id, *code, 0x50),
            Self::PubRel { id, code } => ack(&mut body, v5, *id, *code, 0x62),
            Self::PubComp { id, code } => ack(&mut body, v5, *id, *code, 0x70),
            Self::Subscribe { id, filters } => {
                body.put_u16(*id);
                if v5 {
                    body.put_u8(0);
                }
                for f in filters {
                    put_text(&mut body, &f.filter)?;
                    let once = if v5 && f.retained_once { 1 << 4 } else { 0 };
                    body.put_u8(f.qos.bits() | once);
                }
                0x82
            }
            Self::SubAck { id, codes } => {
                body.put_u16(*id);
                if v5 {
                    body.put_u8(0);
                }
                body.put_slice(codes);
                0x90
            }
            Self::Unsubscribe { id, filters } => {
                body.put_u16(*id);
                if v5 {
                    body.put_u8(0);
                }
                for f in filters {
                    put_text(&mut body, f)?;
                }
                0xa2
            }
            Self::UnsubAck { id, codes } => {
                body.put_u16(*id);
                if v5 {
                    body.put_u8(0);
                    body.put_slice(codes);
                }
                0xb0
            }
            Self::PingReq => 0xc0,
            Self::PingResp => 0xd0,
            Self::Disconnect { code, properties } => {
                if v5 {
                    body.put_u8(*code);
                    properties.encode(&mut body)?;
                }
                0xe0
            }
        };
        out.put_u8(first);
        put_length(out, body.len() + payload.len())?;
        out.put_slice(&body);
        out.put_slice(&payload);
        Ok(())
    }

    /// Takes one packet off the front of `input`; none when it is not complete yet.
    pub(crate) fn decode(
        version: Version,
        input: &mut BytesMut,
    ) -> Result<Option<Self>, MqttError> {
        let Some(&first) = input.first() else {
            return Ok(None);
        };
        let mut rest = input.get(1..).unwrap_or_default();
        let before = rest.len();
        let Some(length) = length(&mut rest)? else {
            return Ok(None);
        };
        let header = 1 + before - rest.len();
        if rest.len() < length {
            // The header is not proof that the body comes, so little is reserved ahead.
            input.reserve((length - rest.len()).min(64 * 1024));
            return Ok(None);
        }
        input.advance(header);
        let body = input.split_to(length).freeze();
        Self::body(version, first, body).map(Some)
    }

    fn body(version: Version, first: u8, mut b: Bytes) -> Result<Self, MqttError> {
        let v5 = version == Version::V5;
        let kind = first >> 4;
        let flags = first & 0x0f;
        if kind != 3 && flags != if matches!(kind, 6 | 8 | 10) { 2 } else { 0 } {
            return Err(MqttError::Protocol("wrong flags in a packet header"));
        }
        let properties = |b: &mut Bytes| {
            if v5 {
                Properties::decode(b)
            } else {
                Ok(Properties::default())
            }
        };
        let packet = match kind {
            1 => Self::Connect(connect(&mut b)?),
            2 => {
                let session_present = u8_of(&mut b)? & 1 == 1;
                let code = u8_of(&mut b)?;
                Self::ConnAck {
                    session_present,
                    code: if v5 { code } else { old_code(code) },
                    properties: properties(&mut b)?,
                }
            }
            3 => {
                let qos = Qos::of((flags >> 1) & 3)
                    .ok_or(MqttError::Protocol("a message with an unknown QoS"))?;
                let topic = text(&mut b)?;
                let id = if qos == Qos::AtMostOnce {
                    0
                } else {
                    id_of(&mut b)?
                };
                let properties = properties(&mut b)?;
                return Ok(Self::Publish(Publish {
                    dup: flags & 8 != 0,
                    qos,
                    retain: flags & 1 != 0,
                    topic,
                    id,
                    properties,
                    payload: b,
                }));
            }
            4..=7 => {
                let id = id_of(&mut b)?;
                let code = if v5 && b.has_remaining() {
                    let code = u8_of(&mut b)?;
                    if b.has_remaining() {
                        Properties::decode(&mut b)?;
                    }
                    code
                } else {
                    reason::SUCCESS
                };
                match kind {
                    4 => Self::PubAck { id, code },
                    5 => Self::PubRec { id, code },
                    6 => Self::PubRel { id, code },
                    _ => Self::PubComp { id, code },
                }
            }
            8 => {
                let id = id_of(&mut b)?;
                properties(&mut b)?;
                let mut filters = Vec::new();
                while b.has_remaining() {
                    let filter = text(&mut b)?;
                    let options = u8_of(&mut b)?;
                    filters.push(Filter {
                        filter,
                        qos: Qos::of(options & 3).ok_or(MqttError::Protocol("unknown QoS"))?,
                        retained_once: options & 0x30 == 0x10,
                    });
                }
                Self::Subscribe { id, filters }
            }
            9 => {
                let id = id_of(&mut b)?;
                properties(&mut b)?;
                let codes = b.split_off(0).to_vec();
                Self::SubAck { id, codes }
            }
            10 => {
                let id = id_of(&mut b)?;
                properties(&mut b)?;
                let mut filters = Vec::new();
                while b.has_remaining() {
                    filters.push(text(&mut b)?);
                }
                Self::Unsubscribe { id, filters }
            }
            11 => {
                let id = id_of(&mut b)?;
                properties(&mut b)?;
                let codes = b.split_off(0).to_vec();
                Self::UnsubAck { id, codes }
            }
            12 => Self::PingReq,
            13 => Self::PingResp,
            14 => {
                let code = if v5 && b.has_remaining() {
                    u8_of(&mut b)?
                } else {
                    reason::SUCCESS
                };
                let properties = if b.has_remaining() {
                    properties(&mut b)?
                } else {
                    Properties::default()
                };
                Self::Disconnect { code, properties }
            }
            _ => return Err(MqttError::Protocol("an unknown packet type")),
        };
        if b.has_remaining() {
            return Err(MqttError::Protocol("bytes after the end of a packet"));
        }
        Ok(packet)
    }
}

impl Properties {
    fn encode(&self, out: &mut BytesMut) -> Result<(), MqttError> {
        let mut b = BytesMut::new();
        if let Some(v) = &self.content_type {
            b.put_u8(0x03);
            put_text(&mut b, v)?;
        }
        if let Some(v) = self.session_expiry {
            b.put_u8(0x11);
            b.put_u32(v);
        }
        if let Some(v) = self.server_keep_alive {
            b.put_u8(0x13);
            b.put_u16(v);
        }
        if let Some(v) = &self.reason {
            b.put_u8(0x1f);
            put_text(&mut b, v)?;
        }
        for (id, value) in [(0x21, self.receive_maximum), (0x23, self.topic_alias)] {
            if let Some(v) = value {
                b.put_u8(id);
                b.put_u16(v);
            }
        }
        let bytes = [
            (0x24, self.maximum_qos),
            (0x25, self.retain_available.map(u8::from)),
            (0x2a, self.shared_available.map(u8::from)),
        ];
        for (id, value) in bytes {
            if let Some(v) = value {
                b.put_u8(id);
                b.put_u8(v);
            }
        }
        if let Some(v) = self.maximum_packet_size {
            b.put_u8(0x27);
            b.put_u32(v);
        }
        for (name, value) in &self.user {
            b.put_u8(0x26);
            put_text(&mut b, name)?;
            put_text(&mut b, value)?;
        }
        put_length(out, b.len())?;
        out.put_slice(&b);
        Ok(())
    }

    fn decode(input: &mut Bytes) -> Result<Self, MqttError> {
        let mut view = &input[..];
        let before = view.len();
        let length = length(&mut view)?.ok_or(SHORT)?;
        input.advance(before - view.len());
        if input.remaining() < length {
            return Err(SHORT);
        }
        let mut b = input.split_to(length);
        let mut out = Self::default();
        while b.has_remaining() {
            match u8_of(&mut b)? {
                0x01 | 0x17 | 0x19 | 0x28 | 0x29 => {
                    u8_of(&mut b)?;
                }
                0x02 | 0x18 => {
                    u32_of(&mut b)?;
                }
                0x03 => out.content_type = Some(text(&mut b)?),
                0x08 | 0x12 | 0x15 | 0x1a | 0x1c => {
                    text(&mut b)?;
                }
                0x09 | 0x16 => {
                    bytes_of(&mut b)?;
                }
                0x0b => {
                    let mut view = &b[..];
                    let before = view.len();
                    crate::packet::length(&mut view)?.ok_or(SHORT)?;
                    let used = before - view.len();
                    b.advance(used);
                }
                0x11 => out.session_expiry = Some(u32_of(&mut b)?),
                0x13 => out.server_keep_alive = Some(u16_of(&mut b)?),
                0x1f => out.reason = Some(text(&mut b)?),
                0x21 => out.receive_maximum = Some(u16_of(&mut b)?),
                0x22 => {
                    u16_of(&mut b)?;
                }
                0x23 => out.topic_alias = Some(u16_of(&mut b)?),
                0x24 => out.maximum_qos = Some(u8_of(&mut b)?),
                0x25 => out.retain_available = Some(u8_of(&mut b)? != 0),
                0x26 => {
                    let name = text(&mut b)?;
                    out.user.push((name, text(&mut b)?));
                }
                0x27 => out.maximum_packet_size = Some(u32_of(&mut b)?),
                0x2a => out.shared_available = Some(u8_of(&mut b)? != 0),
                _ => return Err(MqttError::Protocol("an unknown property")),
            }
        }
        Ok(out)
    }
}

const SHORT: MqttError = MqttError::Protocol("a packet ends too early");

/// The return codes of 3.1.1's CONNACK as those of 5.
fn old_code(code: u8) -> u8 {
    match code {
        0 => reason::SUCCESS,
        1 => 0x84,
        2 => 0x85,
        3 => reason::SERVER_UNAVAILABLE,
        4 => reason::BAD_LOGIN,
        5 => reason::NOT_AUTHORIZED,
        _ => 0x83,
    }
}

fn connect(b: &mut Bytes) -> Result<Connect, MqttError> {
    let name = text(b)?;
    let level = u8_of(b)?;
    if name != "MQTT" || !matches!(level, 4 | 5) {
        return Err(MqttError::Protocol("another protocol"));
    }
    let flags = u8_of(b)?;
    if flags & 0b0011_1101 != 0 {
        return Err(MqttError::Protocol("a will message is not supported"));
    }
    let keep_alive = u16_of(b)?;
    let properties = if level == 5 {
        Properties::decode(b)?
    } else {
        Properties::default()
    };
    Ok(Connect {
        clean: flags & 2 != 0,
        keep_alive,
        client_id: text(b)?,
        user: (flags & 0x80 != 0).then(|| text(b)).transpose()?,
        password: (flags & 0x40 != 0).then(|| bytes_of(b)).transpose()?,
        properties,
    })
}

fn ack(body: &mut BytesMut, v5: bool, id: u16, code: u8, first: u8) -> u8 {
    body.put_u16(id);
    if v5 && code != reason::SUCCESS {
        body.put_u8(code);
    }
    first
}

fn put_text(out: &mut BytesMut, text: &str) -> Result<(), MqttError> {
    if text.contains('\0') {
        return Err(MqttError::client("a text holds a zero character"));
    }
    put_bytes(out, text.as_bytes())
}

fn put_bytes(out: &mut BytesMut, bytes: &[u8]) -> Result<(), MqttError> {
    let length = u16::try_from(bytes.len()).map_err(|_| {
        MqttError::client("a topic, header or credential is longer than 65535 bytes")
    })?;
    out.put_u16(length);
    out.put_slice(bytes);
    Ok(())
}

fn put_length(out: &mut BytesMut, length: usize) -> Result<(), MqttError> {
    if length > MAX_LENGTH {
        return Err(MqttError::client("a message is longer than MQTT allows"));
    }
    let mut left = length;
    loop {
        let byte = u8::try_from(left & 0x7f).unwrap_or_default();
        left >>= 7;
        out.put_u8(if left > 0 { byte | 0x80 } else { byte });
        if left == 0 {
            return Ok(());
        }
    }
}

/// A variable byte integer; none when `input` ends inside it.
fn length(input: &mut &[u8]) -> Result<Option<usize>, MqttError> {
    let mut value = 0;
    for shift in [0, 7, 14, 21] {
        let Some((&byte, rest)) = input.split_first() else {
            return Ok(None);
        };
        *input = rest;
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(Some(value));
        }
    }
    Err(MqttError::Protocol("a length of more than four bytes"))
}

fn u8_of(b: &mut Bytes) -> Result<u8, MqttError> {
    b.try_get_u8().map_err(|_| SHORT)
}

fn u16_of(b: &mut Bytes) -> Result<u16, MqttError> {
    b.try_get_u16().map_err(|_| SHORT)
}

fn u32_of(b: &mut Bytes) -> Result<u32, MqttError> {
    b.try_get_u32().map_err(|_| SHORT)
}

fn id_of(b: &mut Bytes) -> Result<u16, MqttError> {
    match u16_of(b)? {
        0 => Err(MqttError::Protocol("packet identifier 0")),
        id => Ok(id),
    }
}

fn bytes_of(b: &mut Bytes) -> Result<Bytes, MqttError> {
    let length = usize::from(u16_of(b)?);
    if b.remaining() < length {
        return Err(SHORT);
    }
    Ok(b.split_to(length))
}

fn text(b: &mut Bytes) -> Result<String, MqttError> {
    let bytes = bytes_of(b)?;
    match std::str::from_utf8(&bytes) {
        Ok(text) if text.contains('\0') => Err(MqttError::Protocol("a text with a NUL")),
        Ok(text) => Ok(text.to_owned()),
        Err(_) => Err(MqttError::Protocol("a text that is not UTF-8")),
    }
}

#[cfg(test)]
mod tests;
