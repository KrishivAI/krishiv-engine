// SPDX-License-Identifier: Apache-2.0
//! The events of the binary log: the header, the checksum and what each kind says.
//!
//! An error names the kind and the position, never what the event holds: that is the customer's data.

use std::io::Read as _;

use bytes::{BufMut as _, Bytes, BytesMut};
use mysql_common::binlog::events::TransactionPayloadReader;

use super::bytes::{Cursor, Short};

/// The bytes of every event's header.
pub(super) const HEADER: usize = 19;
/// The bytes of a checksum.
const CHECKSUM: usize = 4;
/// The bytes of a server's version in the description of a file.
const VERSION: usize = 50;

const QUERY: u8 = 0x02;
const STOP: u8 = 0x03;
const ROTATE: u8 = 0x04;
const INTVAR: u8 = 0x05;
const RAND: u8 = 0x0d;
const USER_VAR: u8 = 0x0e;
const FORMAT: u8 = 0x0f;
const XID: u8 = 0x10;
const BEGIN_LOAD: u8 = 0x11;
const EXECUTE_LOAD: u8 = 0x12;
const TABLE_MAP: u8 = 0x13;
const WRITE_ROWS_V1: u8 = 0x17;
const UPDATE_ROWS_V1: u8 = 0x18;
const DELETE_ROWS_V1: u8 = 0x19;
const INCIDENT: u8 = 0x1a;
const HEARTBEAT: u8 = 0x1b;
const IGNORABLE: u8 = 0x1c;
const ROWS_QUERY: u8 = 0x1d;
const WRITE_ROWS: u8 = 0x1e;
const UPDATE_ROWS: u8 = 0x1f;
const DELETE_ROWS: u8 = 0x20;
const GTID: u8 = 0x21;
const ANONYMOUS_GTID: u8 = 0x22;
const PREVIOUS_GTIDS: u8 = 0x23;
const TRANSACTION_CONTEXT: u8 = 0x24;
const VIEW_CHANGE: u8 = 0x25;
const XA_PREPARE: u8 = 0x26;
const PARTIAL_UPDATE: u8 = 0x27;
const PAYLOAD: u8 = 0x28;
const HEARTBEAT_V2: u8 = 0x29;
const TAGGED_GTID: u8 = 0x2a;

/// The header's mark of an event that the server made up for this reader and that is in no file.
const ARTIFICIAL: u16 = 0x20;
/// The header's mark of an event that a reader may pass over without knowing it.
const MAY_IGNORE: u16 = 0x80;

/// Why an event cannot be read.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EventError {
    /// The event has another length than its header says, or is shorter than a header.
    #[error("an event of the binary log has another length than it says")]
    Length,
    /// The checksum does not match.
    #[error("an event of kind {0} in the binary log does not match its checksum")]
    Checksum(u8),
    /// The event ends inside a field, or has a value that is not allowed there.
    #[error("an event of kind {0} in the binary log cannot be read")]
    Damaged(u8),
    /// A kind this reader does not know, which the server does not say may be passed over.
    #[error("the binary log has an event of the unknown kind {0}")]
    Unknown(u8),
    /// The file is written in a form older than MySQL 5.0, or with a checksum this reader does not know.
    #[error("the binary log is written in a form that this reader does not know")]
    Form,
    /// Events before the description of their file.
    #[error("the binary log does not start with the description of its file")]
    NoFormat,
    /// The server says that changes are missing in its log.
    #[error("the server says that its binary log lost changes (an incident event)")]
    Incident,
    /// A transaction written in a compressed form this reader does not know.
    #[error("the binary log has a transaction with the unknown compression {0}")]
    Compression(u64),
    /// A compressed transaction larger than the limit.
    #[error("a compressed transaction has {size} bytes, over the limit of {limit}")]
    TooLarge {
        /// The size the transaction says it has.
        size: u64,
        /// The largest allowed.
        limit: u64,
    },
}

/// The header of an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Header {
    /// Seconds since 1970.
    pub(super) time: u32,
    pub(super) kind: u8,
    pub(super) size: u32,
    /// The low 32 bits of the position after the event, or zero.
    pub(super) end: u32,
    pub(super) flags: u16,
}

impl Header {
    fn read(cursor: &mut Cursor) -> Result<Self, Short> {
        let (time, kind) = (cursor.u32()?, cursor.u8()?);
        let _server = cursor.u32()?;
        Ok(Self {
            time,
            kind,
            size: cursor.u32()?,
            end: cursor.u32()?,
            flags: cursor.u16()?,
        })
    }

    /// Whether the server made the event up for this reader: it is in no file.
    pub(super) fn artificial(&self) -> bool {
        self.flags & ARTIFICIAL != 0
    }
}

/// What a statement event has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Query {
    pub(super) database: Bytes,
    pub(super) text: Bytes,
    /// The `sql_mode` it ran with, which says how it is quoted.
    pub(super) mode: u64,
}

/// What one event says.
#[derive(Debug, Clone)]
pub(super) enum Event {
    /// The log goes on in another file.
    Rotate { offset: u64, name: Bytes },
    /// The description at a file's start. `time` of its header is when the file was made.
    Format { version: String },
    /// Nothing happened for a while.
    Heartbeat,
    /// The next event belongs to the transaction or statement named here.
    Gtid,
    /// A statement.
    Query(Query),
    /// The rows of a `LOAD DATA` that is logged as a statement.
    Load,
    /// The name and columns behind a table's number.
    Table(TableMap),
    /// Rows of one table.
    Rows(Rows),
    /// Rows that hold only parts of their JSON values.
    PartialRows { table: u64 },
    /// The transaction is committed.
    Commit,
    /// The transaction is prepared; whether it is committed comes later.
    Prepare,
    /// A whole transaction, compressed.
    Payload(Payload),
    /// Nothing for this reader.
    Nothing,
}

/// Which change the rows of an event had.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    Insert,
    Update,
    Delete,
}

/// Rows of one table, still as the server wrote them.
#[derive(Debug, Clone)]
pub(super) struct Rows {
    pub(super) action: Action,
    /// The number that the table's map gave.
    pub(super) table: u64,
    /// The columns of a row.
    pub(super) width: usize,
    /// Which columns the first image has: a bit per column, the lowest first.
    pub(super) before: Bytes,
    /// Which columns the second image of an update has.
    pub(super) after: Bytes,
    pub(super) data: Bytes,
}

/// A table's name and columns, given before its rows. The columns are read only for a watched table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TableMap {
    /// The number the rows give. It holds until the transaction ends.
    pub(super) id: u64,
    pub(super) database: Bytes,
    pub(super) table: Bytes,
    /// A type code per column.
    pub(super) types: Bytes,
    /// The settings of the types, one after the other.
    pub(super) settings: Bytes,
    /// The columns' names, signs, character sets and key, as the server sent them.
    pub(super) optional: Bytes,
}

/// A whole transaction in one compressed event.
#[derive(Debug, Clone)]
pub(super) struct Payload {
    data: Bytes,
    size: u64,
    compressed: bool,
}

/// Reads events one after the other. It keeps what the description of the file says of the checksums.
#[derive(Debug, Default)]
pub(super) struct Decoder {
    checksum: Option<bool>,
}

impl Decoder {
    /// Reads one event with its header and checksum.
    pub(super) fn read(&mut self, bytes: &Bytes) -> Result<(Header, Event), EventError> {
        let mut cursor = Cursor::new(bytes.clone());
        let header = Header::read(&mut cursor).map_err(|Short| EventError::Length)?;
        if usize::try_from(header.size) != Ok(bytes.len()) {
            return Err(EventError::Length);
        }
        let mut body = cursor.rest();
        let sealed = sealed(bytes);
        if header.kind == FORMAT {
            // The description always has room for a checksum; the byte before it says whether there is one.
            let at = body
                .len()
                .checked_sub(CHECKSUM + 1)
                .ok_or(EventError::Damaged(FORMAT))?;
            let checksum = match body.get(at) {
                Some(0) => false,
                Some(1) => true,
                _ => return Err(EventError::Form),
            };
            if checksum && !sealed {
                return Err(EventError::Checksum(FORMAT));
            }
            body.truncate(at);
            let event = format(body)?;
            self.checksum = Some(checksum);
            return Ok((header, event));
        }
        let checksum = match self.checksum {
            // The made-up event before the description follows a setting that this reader has not seen yet.
            _ if header.kind == ROTATE && header.artificial() => sealed,
            Some(checksum) => checksum,
            None => return Err(EventError::NoFormat),
        };
        if checksum {
            if !sealed {
                return Err(EventError::Checksum(header.kind));
            }
            body.truncate(body.len().saturating_sub(CHECKSUM));
        }
        Ok((header, event(&header, body)?))
    }
}

/// Reads an event of a compressed transaction: it has no checksum of its own.
pub(super) fn inner(bytes: &Bytes) -> Result<(Header, Event), EventError> {
    let mut cursor = Cursor::new(bytes.clone());
    let header = Header::read(&mut cursor).map_err(|Short| EventError::Length)?;
    if usize::try_from(header.size) != Ok(bytes.len()) {
        return Err(EventError::Length);
    }
    match header.kind {
        // None of these can be in a transaction.
        PAYLOAD | FORMAT | ROTATE | STOP => Err(EventError::Damaged(PAYLOAD)),
        _ => Ok((header, event(&header, cursor.rest())?)),
    }
}

/// Whether the last four bytes are the checksum of those before them.
fn sealed(bytes: &[u8]) -> bool {
    bytes
        .split_last_chunk::<CHECKSUM>()
        .is_some_and(|(data, sum)| {
            data.len() >= HEADER && crc32fast::hash(data) == u32::from_le_bytes(*sum)
        })
}

fn event(header: &Header, body: Bytes) -> Result<Event, EventError> {
    let kind = header.kind;
    let mut cursor = Cursor::new(body);
    let read = match kind {
        QUERY => query(&mut cursor),
        ROTATE => rotate(&mut cursor),
        BEGIN_LOAD | EXECUTE_LOAD => Ok(Event::Load),
        TABLE_MAP => table_map(&mut cursor),
        WRITE_ROWS_V1 => rows(&mut cursor, Action::Insert, false),
        UPDATE_ROWS_V1 => rows(&mut cursor, Action::Update, false),
        DELETE_ROWS_V1 => rows(&mut cursor, Action::Delete, false),
        WRITE_ROWS => rows(&mut cursor, Action::Insert, true),
        UPDATE_ROWS => rows(&mut cursor, Action::Update, true),
        DELETE_ROWS => rows(&mut cursor, Action::Delete, true),
        PARTIAL_UPDATE => cursor.u48().map(|table| Event::PartialRows { table }),
        XID => Ok(Event::Commit),
        XA_PREPARE => match cursor.u8() {
            // `XA COMMIT … ONE PHASE`: prepared and committed at once.
            Ok(0) => Ok(Event::Prepare),
            Ok(1) => Ok(Event::Commit),
            _ => Err(Short),
        },
        PAYLOAD => return payload(&mut cursor),
        GTID | ANONYMOUS_GTID | TAGGED_GTID => Ok(Event::Gtid),
        HEARTBEAT | HEARTBEAT_V2 => Ok(Event::Heartbeat),
        INCIDENT => return Err(EventError::Incident),
        STOP | INTVAR | RAND | USER_VAR | IGNORABLE | ROWS_QUERY | PREVIOUS_GTIDS
        | TRANSACTION_CONTEXT | VIEW_CHANGE => Ok(Event::Nothing),
        _ if header.flags & MAY_IGNORE != 0 => Ok(Event::Nothing),
        _ => return Err(EventError::Unknown(kind)),
    };
    read.map_err(|Short| EventError::Damaged(kind))
}

fn format(body: Bytes) -> Result<Event, EventError> {
    let mut cursor = Cursor::new(body);
    let mut read = || {
        let form = cursor.u16()?;
        let version = cursor.take(VERSION)?;
        // When the server started, if it did with this file: the file's own time is in the header.
        let _started = cursor.u32()?;
        Ok((form, version, cursor.u8()?))
    };
    let (form, version, header) = read().map_err(|Short| EventError::Damaged(FORMAT))?;
    // The lengths of the fixed parts, by kind. Only servers before 5.1 have others than those read here.
    let lengths = cursor.rest();
    let fixed = |kind: u8| lengths.get(usize::from(kind).wrapping_sub(1)).copied();
    if form != 4 || usize::from(header) != HEADER || fixed(TABLE_MAP) != Some(8) {
        return Err(EventError::Form);
    }
    let end = version.iter().position(|b| *b == 0).unwrap_or(VERSION);
    let version = String::from_utf8_lossy(version.get(..end).unwrap_or_default()).into_owned();
    Ok(Event::Format { version })
}

fn rotate(cursor: &mut Cursor) -> Result<Event, Short> {
    Ok(Event::Rotate {
        offset: cursor.u64()?,
        name: cursor.rest(),
    })
}

fn query(cursor: &mut Cursor) -> Result<Event, Short> {
    let _thread = cursor.u32()?;
    let _seconds = cursor.u32()?;
    let database = usize::from(cursor.u8()?);
    let _error = cursor.u16()?;
    let variables = usize::from(cursor.u16()?);
    let mode = sql_mode(cursor.take(variables)?);
    let database = cursor.take(database)?;
    if cursor.u8()? != 0 {
        return Err(Short);
    }
    Ok(Event::Query(Query {
        database,
        text: cursor.rest(),
        mode,
    }))
}

/// The `sql_mode` among a statement's variables. The server writes it first or second.
fn sql_mode(variables: Bytes) -> u64 {
    let mut cursor = Cursor::new(variables);
    let mut read = || {
        let mut code = cursor.u8()?;
        if code == 0 {
            let _flags = cursor.u32()?;
            code = cursor.u8()?;
        }
        if code == 1 { cursor.u64() } else { Ok(0) }
    };
    read().unwrap_or(0)
}

fn table_map(cursor: &mut Cursor) -> Result<Event, Short> {
    let id = cursor.u48()?;
    let _flags = cursor.u16()?;
    let database = cursor.name()?;
    let table = cursor.name()?;
    let types = cursor.packed_bytes()?;
    let settings = cursor.packed_bytes()?;
    let _nullable = cursor.take(types.len().div_ceil(8))?;
    Ok(Event::Table(TableMap {
        id,
        database,
        table,
        types,
        settings,
        optional: cursor.rest(),
    }))
}

fn rows(cursor: &mut Cursor, action: Action, extra: bool) -> Result<Event, Short> {
    let table = cursor.u48()?;
    let _flags = cursor.u16()?;
    if extra {
        // The length counts its own two bytes.
        let len = usize::from(cursor.u16()?).checked_sub(2).ok_or(Short)?;
        cursor.take(len)?;
    }
    let width = usize::try_from(cursor.packed()?).map_err(|_| Short)?;
    let before = cursor.take(width.div_ceil(8))?;
    let after = match action {
        Action::Update => cursor.take(width.div_ceil(8))?,
        Action::Insert | Action::Delete => Bytes::new(),
    };
    Ok(Event::Rows(Rows {
        action,
        table,
        width,
        before,
        after,
        data: cursor.rest(),
    }))
}

fn payload(cursor: &mut Cursor) -> Result<Event, EventError> {
    let mut read = || {
        let (mut size, mut compression, mut unpacked) = (None, None, None);
        loop {
            let field = cursor.packed()?;
            if field == 0 {
                break;
            }
            let mut value = Cursor::new(cursor.packed_bytes()?);
            match field {
                1 => size = Some(value.packed()?),
                2 => compression = Some(value.packed()?),
                3 => unpacked = Some(value.packed()?),
                _ => {}
            }
        }
        let data = cursor.rest();
        if size != u64::try_from(data.len()).ok() {
            return Err(Short);
        }
        let size = unpacked.or(size).ok_or(Short)?;
        Ok((data, size, compression.ok_or(Short)?))
    };
    let (data, size, compression) = read().map_err(|Short| EventError::Damaged(PAYLOAD))?;
    let compressed = match compression {
        0 => true,
        255 => false,
        other => return Err(EventError::Compression(other)),
    };
    Ok(Event::Payload(Payload {
        data,
        size,
        compressed,
    }))
}

impl Payload {
    /// The events in it, unpacked one by one, if they have at most `limit` bytes.
    pub(super) fn events(&self, limit: u64) -> Result<Unpacked<'_>, EventError> {
        if self.size > limit {
            return Err(EventError::TooLarge {
                size: self.size,
                limit,
            });
        }
        let reader = if self.compressed {
            // The decoder refuses a window over 128 MiB by itself.
            TransactionPayloadReader::new_zstd(&self.data)
                .map_err(|_| EventError::Damaged(PAYLOAD))?
        } else {
            TransactionPayloadReader::new_uncompressed(&self.data)
        };
        Ok(Unpacked {
            reader,
            left: self.size,
        })
    }
}

/// The events of a compressed transaction.
#[derive(Debug)]
pub(super) struct Unpacked<'a> {
    reader: TransactionPayloadReader<'a>,
    /// The bytes that must still come: no more and no fewer.
    left: u64,
}

impl Unpacked<'_> {
    /// The next event with its header, or `None` after the last.
    pub(super) fn next(&mut self) -> Result<Option<Bytes>, EventError> {
        self.read().map_err(|_| EventError::Damaged(PAYLOAD))
    }

    fn read(&mut self) -> std::io::Result<Option<Bytes>> {
        if self.left == 0 {
            return match self.reader.read(&mut [0])? {
                0 => Ok(None),
                _ => Err(std::io::ErrorKind::InvalidData.into()),
            };
        }
        let mut header = [0; HEADER];
        self.reader.read_exact(&mut header)?;
        let size = Header::read(&mut Cursor::new(Bytes::copy_from_slice(&header)))
            .map_err(|Short| std::io::ErrorKind::InvalidData)?
            .size;
        self.left = self
            .left
            .checked_sub(u64::from(size))
            .ok_or(std::io::ErrorKind::InvalidData)?;
        let body = u64::from(size)
            .checked_sub(HEADER as u64)
            .ok_or(std::io::ErrorKind::InvalidData)?;
        // It grows with what is really there, not with what the header claims.
        let mut event = BytesMut::new().writer();
        std::io::Write::write_all(&mut event, &header)?;
        if std::io::copy(&mut (&mut self.reader).take(body), &mut event)? != body {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        Ok(Some(event.into_inner().freeze()))
    }
}

/// Events as a server writes them, for the tests of the reader.
#[cfg(test)]
pub(super) mod written {
    use super::{Action, HEADER};

    pub(in crate::mysql) const TIME: u32 = 1_766_000_000;

    /// An event, with a checksum if asked.
    pub(in crate::mysql) fn event(
        kind: u8,
        end: u32,
        flags: u16,
        body: &[u8],
        sum: bool,
    ) -> Vec<u8> {
        let size = HEADER + body.len() + if sum { 4 } else { 0 };
        let mut event = TIME.to_le_bytes().to_vec();
        event.push(kind);
        event.extend(7_u32.to_le_bytes());
        event.extend(u32::try_from(size).expect("small").to_le_bytes());
        event.extend(end.to_le_bytes());
        event.extend(flags.to_le_bytes());
        event.extend(body);
        if sum {
            event.extend(crc32fast::hash(&event).to_le_bytes());
        }
        event
    }

    pub(in crate::mysql) fn format() -> Vec<u8> {
        let mut body = 4_u16.to_le_bytes().to_vec();
        let mut version = b"8.4.3".to_vec();
        version.resize(50, 0);
        body.extend(version);
        body.extend([0; 4]);
        body.push(19);
        let mut lengths = vec![0; 0x2a];
        lengths[0x12] = 8;
        body.extend(lengths);
        body.push(1);
        body
    }

    pub(in crate::mysql) fn rotate(name: &str) -> Vec<u8> {
        [&4_u64.to_le_bytes(), name.as_bytes()].concat()
    }

    pub(in crate::mysql) fn query(database: &str, text: &str) -> Vec<u8> {
        let mut body = vec![0; 8];
        body.push(u8::try_from(database.len()).expect("short"));
        body.extend([0, 0]);
        // Flags, then the `sql_mode`.
        body.extend(14_u16.to_le_bytes());
        body.extend([0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0]);
        body.extend(database.as_bytes());
        body.push(0);
        body.extend(text.as_bytes());
        body
    }

    /// The optional field `code` of a table's map.
    pub(in crate::mysql) fn field(code: u8, value: &[u8]) -> Vec<u8> {
        let mut field = vec![code, u8::try_from(value.len()).expect("short")];
        field.extend(value);
        field
    }

    pub(in crate::mysql) fn names(names: &[&str]) -> Vec<u8> {
        let mut value = Vec::new();
        for name in names {
            value.push(u8::try_from(name.len()).expect("short"));
            value.extend(name.as_bytes());
        }
        field(4, &value)
    }

    pub(in crate::mysql) fn table(
        id: u8,
        database: &str,
        table: &str,
        types: &[u8],
        settings: &[u8],
        optional: &[u8],
    ) -> Vec<u8> {
        let mut body = vec![id, 0, 0, 0, 0, 0, 1, 0];
        for name in [database, table] {
            body.push(u8::try_from(name.len()).expect("short"));
            body.extend(name.as_bytes());
            body.push(0);
        }
        for part in [types, settings] {
            body.push(u8::try_from(part.len()).expect("short"));
            body.extend(part);
        }
        body.extend(vec![0xff; types.len().div_ceil(8)]);
        body.extend(optional);
        body
    }

    pub(in crate::mysql) fn rows(id: u8, action: Action, width: u8, data: &[u8]) -> (u8, Vec<u8>) {
        let mut body = vec![id, 0, 0, 0, 0, 0, 1, 0, 2, 0, width];
        let images = if action == Action::Update { 2 } else { 1 };
        body.extend(vec![0xff; usize::from(width).div_ceil(8) * images]);
        body.extend(data);
        let kind = match action {
            Action::Insert => 0x1e,
            Action::Update => 0x1f,
            Action::Delete => 0x20,
        };
        (kind, body)
    }

    /// Whole events as one uncompressed transaction event.
    pub(in crate::mysql) fn payload(events: &[u8], compression: u8) -> Vec<u8> {
        packed(events, events.len(), compression)
    }

    /// `data` as the payload that has `unpacked` bytes of events.
    pub(in crate::mysql) fn packed(data: &[u8], unpacked: usize, compression: u8) -> Vec<u8> {
        let size = |size: usize| {
            let size = u16::try_from(size).expect("small").to_le_bytes();
            [&[0xfc][..], &size].concat()
        };
        let kind: &[u8] = if compression == 255 {
            &[0xfc, 255, 0]
        } else {
            &[0]
        };
        let mut body = field(1, &size(data.len()));
        body.extend(field(2, kind));
        body.extend(field(3, &size(unpacked)));
        body.push(0);
        body.extend(data);
        body
    }
}

#[cfg(test)]
#[path = "event_tests.rs"]
mod tests;
