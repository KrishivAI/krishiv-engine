// SPDX-License-Identifier: Apache-2.0
//! The messages of `pgoutput`, protocol version 1 (whole transactions, sent after their commit).
//!
//! Values stay in Postgres's text form; the row builder converts them. The buffers share the memory of the
//! message they came in.

use bytes::Bytes;

use super::reader::Reader;
use super::{Lsn, ProtocolError};

/// One plugin message.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// A transaction starts.
    Begin {
        /// The LSN of the commit record. It is **not** the position to resume from: see
        /// [`Message::Commit::end`].
        commit: Lsn,
        /// Commit time, microseconds since 2000-01-01 UTC.
        time: i64,
        /// Transaction id.
        xid: u32,
    },
    /// The transaction is complete.
    Commit {
        /// The LSN of the commit record.
        commit: Lsn,
        /// The end of the transaction: the position to store and resume from.
        end: Lsn,
        /// Commit time, microseconds since 2000-01-01 UTC.
        time: i64,
    },
    /// The transaction was replicated to this server from another one.
    Origin {
        /// Commit LSN on the origin.
        commit: Lsn,
        /// Name of the origin.
        name: String,
    },
    /// The shape of a table; sent before its first change on a connection and again after a schema change.
    Relation(Relation),
    /// A type that is not built in; sent before the relation that uses it.
    Type {
        /// Type id.
        id: u32,
        /// Schema; empty for `pg_catalog`.
        schema: String,
        /// Name.
        name: String,
    },
    /// A new row.
    Insert {
        /// Table id.
        relation: u32,
        /// The row.
        new: Vec<Value>,
    },
    /// A changed row.
    Update {
        /// Table id.
        relation: u32,
        /// The row before the change. Absent when the key did not change.
        old: Option<OldRow>,
        /// The row after it.
        new: Vec<Value>,
    },
    /// A removed row.
    Delete {
        /// Table id.
        relation: u32,
        /// What is known of the row.
        old: OldRow,
    },
    /// Tables emptied by one statement.
    Truncate {
        /// Table ids.
        relations: Vec<u32>,
        /// `CASCADE` was given.
        cascade: bool,
        /// `RESTART IDENTITY` was given.
        restart_identity: bool,
    },
}

/// A table as the publication sends it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    /// Table id.
    pub id: u32,
    /// Schema; empty for `pg_catalog`.
    pub schema: String,
    /// Name.
    pub name: String,
    /// Which old values updates and deletes carry.
    pub replica_identity: ReplicaIdentity,
    /// The published columns, in order.
    pub columns: Vec<Column>,
}

/// A column of a [`Relation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// Name.
    pub name: String,
    /// The column is part of the replica identity. With [`ReplicaIdentity::Full`] every column is.
    pub key: bool,
    /// Type id.
    pub type_id: u32,
    /// Type modifier, for example the precision and scale of a `numeric`; -1 for none.
    pub type_modifier: i32,
}

/// `REPLICA IDENTITY` of a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaIdentity {
    /// The primary key, if there is one.
    Default,
    /// Nothing.
    Nothing,
    /// The whole row.
    Full,
    /// A chosen unique index.
    Index,
}

/// The old side of an update or delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OldRow {
    /// Key columns only; every other column reads [`Value::Null`] **whatever it held**.
    Key(Vec<Value>),
    /// The whole row ([`ReplicaIdentity::Full`]).
    Full(Vec<Value>),
}

/// One column of a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    /// NULL.
    Null,
    /// A large value the statement did not change; the server does not send it. It is **not** NULL.
    Unchanged,
    /// Text form.
    Text(Bytes),
    /// Binary form; sent only when asked for.
    Binary(Bytes),
}

impl Message {
    /// Reads one plugin message.
    ///
    /// # Errors
    /// The bytes are not a message of protocol version 1 without the `messages` option.
    pub fn decode(message: Bytes) -> Result<Self, ProtocolError> {
        let mut r = Reader::new(message);
        let decoded = match r.u8()? {
            b'B' => Self::Begin {
                commit: r.lsn()?,
                time: r.i64()?,
                xid: r.u32()?,
            },
            b'C' => {
                r.u8()?; // flags, unused
                Self::Commit {
                    commit: r.lsn()?,
                    end: r.lsn()?,
                    time: r.i64()?,
                }
            }
            b'O' => Self::Origin {
                commit: r.lsn()?,
                name: r.name()?,
            },
            b'R' => Self::Relation(relation(&mut r)?),
            b'Y' => Self::Type {
                id: r.u32()?,
                schema: r.name()?,
                name: r.name()?,
            },
            b'I' => {
                let relation = r.u32()?;
                match r.u8()? {
                    b'N' => Self::Insert {
                        relation,
                        new: row(&mut r)?,
                    },
                    byte => return Err(unknown("row marker of an insert", byte)),
                }
            }
            b'U' => {
                let relation = r.u32()?;
                let (old, marker) = match r.u8()? {
                    b'N' => (None, b'N'),
                    byte => (Some(old_row(&mut r, byte)?), r.u8()?),
                };
                if marker != b'N' {
                    return Err(unknown("row marker of an update", marker));
                }
                Self::Update {
                    relation,
                    old,
                    new: row(&mut r)?,
                }
            }
            b'D' => {
                let relation = r.u32()?;
                let marker = r.u8()?;
                Self::Delete {
                    relation,
                    old: old_row(&mut r, marker)?,
                }
            }
            b'T' => {
                let count = usize::try_from(r.u32()?).map_err(|_| ProtocolError::Truncated)?;
                let options = r.u8()?;
                Self::Truncate {
                    relations: r.list(count, 4, Reader::u32)?,
                    cascade: options & 1 != 0,
                    restart_identity: options & 2 != 0,
                }
            }
            byte => return Err(unknown("pgoutput message type", byte)),
        };
        r.end()?;
        Ok(decoded)
    }
}

fn unknown(what: &'static str, byte: u8) -> ProtocolError {
    ProtocolError::UnknownByte { what, byte }
}

fn relation(r: &mut Reader) -> Result<Relation, ProtocolError> {
    let id = r.u32()?;
    let schema = r.name()?;
    let name = r.name()?;
    let replica_identity = match r.u8()? {
        b'd' => ReplicaIdentity::Default,
        b'n' => ReplicaIdentity::Nothing,
        b'f' => ReplicaIdentity::Full,
        b'i' => ReplicaIdentity::Index,
        byte => return Err(unknown("replica identity", byte)),
    };
    let count = usize::from(r.u16()?);
    // Flags, an empty name's terminator, type id and modifier.
    let columns = r.list(count, 10, |r| {
        Ok(Column {
            key: r.u8()? & 1 != 0,
            name: r.name()?,
            type_id: r.u32()?,
            type_modifier: r.i32()?,
        })
    })?;
    Ok(Relation {
        id,
        schema,
        name,
        replica_identity,
        columns,
    })
}

fn old_row(r: &mut Reader, marker: u8) -> Result<OldRow, ProtocolError> {
    match marker {
        b'K' => Ok(OldRow::Key(row(r)?)),
        b'O' => Ok(OldRow::Full(row(r)?)),
        byte => Err(unknown("marker of an old row", byte)),
    }
}

fn row(r: &mut Reader) -> Result<Vec<Value>, ProtocolError> {
    let count = usize::from(r.u16()?);
    r.list(count, 1, |r| {
        Ok(match r.u8()? {
            b'n' => Value::Null,
            b'u' => Value::Unchanged,
            b't' => {
                let len = r.u32()?;
                Value::Text(r.bytes(len)?)
            }
            b'b' => {
                let len = r.u32()?;
                Value::Binary(r.bytes(len)?)
            }
            byte => return Err(unknown("column marker", byte)),
        })
    })
}

#[cfg(test)]
mod tests {
    //! What the recording in `tests/data` does not hold.
    use super::*;

    fn decode(parts: &[&[u8]]) -> Message {
        Message::decode(parts.concat().into()).unwrap()
    }

    #[test]
    fn origin() {
        assert_eq!(
            decode(&[b"O", &7u64.to_be_bytes(), b"upstream\0"]),
            Message::Origin {
                commit: Lsn(7),
                name: "upstream".into(),
            }
        );
    }

    #[test]
    fn truncate_flags_are_separate() {
        for (options, flags) in [
            (0, (false, false)),
            (1, (true, false)),
            (2, (false, true)),
            (3, (true, true)),
        ] {
            assert_eq!(
                decode(&[b"T", &[0, 0, 0, 1, options], &9u32.to_be_bytes()]),
                Message::Truncate {
                    relations: vec![9],
                    cascade: flags.0,
                    restart_identity: flags.1,
                }
            );
        }
    }

    #[test]
    fn update_with_the_whole_old_row_and_a_binary_value() {
        assert_eq!(
            decode(&[
                b"U",
                &9u32.to_be_bytes(),
                b"O\0\x02nt\0\0\0\x01a",
                b"N\0\x02ub\0\0\0\x02\0\xFF",
            ]),
            Message::Update {
                relation: 9,
                old: Some(OldRow::Full(vec![
                    Value::Null,
                    Value::Text(Bytes::from_static(b"a")),
                ])),
                new: vec![
                    Value::Unchanged,
                    Value::Binary(Bytes::from_static(b"\0\xFF")),
                ],
            }
        );
    }
}
