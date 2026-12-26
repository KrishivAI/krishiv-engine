// SPDX-License-Identifier: Apache-2.0
//! Entry ids and the replies of `XINFO STREAM` and `XRANGE`. A server is not trusted: a reply of another shape is an
//! error, never a panic.

use redis::Value;

use crate::error::RedisFailure;

/// The id of a stream entry: a time in milliseconds and a number within it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub(crate) struct EntryId {
    pub(crate) ms: u64,
    pub(crate) seq: u64,
}

impl EntryId {
    /// Before every entry: a server gives no entry this id.
    pub(crate) const ZERO: Self = Self { ms: 0, seq: 0 };

    /// Reads `<ms>-<seq>`, or `<ms>` alone for the first number of that millisecond.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (ms, seq) = text.split_once('-').unwrap_or((text, "0"));
        let number = |digits: &str| {
            digits
                .bytes()
                .all(|b| b.is_ascii_digit())
                .then(|| digits.parse().ok())
                .flatten()
        };
        Some(Self {
            ms: number(ms)?,
            seq: number(seq)?,
        })
    }

    /// The last id before the time `ms`.
    pub(crate) fn before_time(ms: u64) -> Self {
        Self { ms, seq: 0 }.before()
    }

    /// The id right before this one; `0-0` has none and stays.
    pub(crate) fn before(self) -> Self {
        match (self.ms, self.seq) {
            (0, 0) => self,
            (ms, 0) => Self {
                ms: ms - 1,
                seq: u64::MAX,
            },
            (ms, seq) => Self { ms, seq: seq - 1 },
        }
    }
}

impl std::fmt::Display for EntryId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

/// What the server says about a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct StreamInfo {
    /// How many entries were ever added; none from a server before 7.0.
    pub(crate) added: Option<u64>,
    /// How many entries there are.
    pub(crate) length: u64,
    /// The greatest id that was deleted or trimmed; `0-0` when none was, or the server does not say.
    pub(crate) max_deleted: EntryId,
    /// The greatest id ever given to an entry.
    pub(crate) last: EntryId,
}

impl StreamInfo {
    /// Reads the reply of `XINFO STREAM <key>`: names and values in turn.
    pub(crate) fn parse(reply: &Value) -> Result<Self, RedisFailure> {
        let bad = RedisFailure::Protocol("the description of the stream is not valid");
        let Value::Array(items) = reply else {
            return Err(bad);
        };
        let (mut length, mut last, mut added, mut max_deleted) = (None, None, None, EntryId::ZERO);
        for [name, value] in items.as_chunks::<2>().0 {
            match text(name) {
                Some("length") => length = count(value),
                Some("last-generated-id") => last = id(value),
                Some("entries-added") => added = Some(count(value).ok_or_else(|| bad.clone())?),
                Some("max-deleted-entry-id") => {
                    max_deleted = id(value).ok_or_else(|| bad.clone())?;
                }
                _ => {}
            }
        }
        match (length, last) {
            (Some(length), Some(last)) if added.is_none_or(|a| a >= length) => Ok(Self {
                added,
                length,
                max_deleted,
                last,
            }),
            _ => Err(bad),
        }
    }

    /// How many entries were deleted or trimmed.
    pub(crate) fn removed(&self) -> Option<u64> {
        self.added.map(|added| added.saturating_sub(self.length))
    }
}

/// An entry of a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) id: EntryId,
    /// The names and the values in the order they were written; a name may come more than once.
    pub(crate) fields: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Reads the reply of `XRANGE`. The ids must grow and lie after `after`, so that a reader always moves on.
pub(crate) fn entries(reply: Value, after: EntryId) -> Result<Vec<Entry>, RedisFailure> {
    let bad = || RedisFailure::Protocol("the list of entries is not valid");
    let Value::Array(items) = reply else {
        return Err(bad());
    };
    let mut previous = after;
    let mut entries = Vec::with_capacity(items.len());
    for item in items {
        let Value::Array(parts) = item else {
            return Err(bad());
        };
        let Ok([entry_id, Value::Array(flat)]) = <[Value; 2]>::try_from(parts) else {
            return Err(bad());
        };
        let entry_id = id(&entry_id).filter(|id| *id > previous).ok_or_else(bad)?;
        previous = entry_id;
        let mut fields = Vec::with_capacity(flat.len() / 2);
        let mut flat = flat.into_iter();
        while let Some(name) = flat.next() {
            match (name, flat.next()) {
                (Value::BulkString(name), Some(Value::BulkString(value))) => {
                    fields.push((name, value));
                }
                _ => return Err(bad()),
            }
        }
        entries.push(Entry {
            id: entry_id,
            fields,
        });
    }
    Ok(entries)
}

/// Text of a reply, when it is text.
pub(crate) fn text(value: &Value) -> Option<&str> {
    match value {
        Value::BulkString(bytes) => std::str::from_utf8(bytes).ok(),
        Value::SimpleString(text) => Some(text),
        _ => None,
    }
}

fn count(value: &Value) -> Option<u64> {
    match value {
        Value::Int(n) => u64::try_from(*n).ok(),
        _ => None,
    }
}

fn id(value: &Value) -> Option<EntryId> {
    text(value).and_then(EntryId::parse)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    fn entry(id: &str, fields: &[&str]) -> Value {
        Value::Array(vec![
            bulk(id),
            Value::Array(fields.iter().map(|f| bulk(f)).collect()),
        ])
    }

    #[test]
    fn ids_are_read_and_ordered() {
        let id = |ms, seq| Some(EntryId { ms, seq });
        assert_eq!(EntryId::parse("17-3"), id(17, 3));
        assert_eq!(EntryId::parse("17"), id(17, 0));
        assert_eq!(
            EntryId::parse("18446744073709551615-18446744073709551615"),
            id(u64::MAX, u64::MAX)
        );
        for bad in [
            "",
            "-",
            "1-",
            "-1",
            "+1-2",
            "1-2-3",
            "a-1",
            "18446744073709551616-0",
            "$",
            "1 -2",
        ] {
            assert_eq!(EntryId::parse(bad), None, "{bad}");
        }
        assert!(EntryId::parse("9-5") < EntryId::parse("10-0"));
        assert_eq!(
            EntryId { ms: 5, seq: 2 }.before(),
            EntryId { ms: 5, seq: 1 }
        );
        assert_eq!(
            EntryId::before_time(5),
            EntryId {
                ms: 4,
                seq: u64::MAX
            }
        );
        assert_eq!(EntryId::before_time(0), EntryId::ZERO);
        assert_eq!(EntryId { ms: 5, seq: 2 }.to_string(), "5-2");
    }

    #[test]
    fn a_stream_is_described() {
        let mut reply = vec![
            bulk("length"),
            Value::Int(3),
            bulk("last-generated-id"),
            bulk("9-1"),
            bulk("first-entry"),
            Value::Nil,
        ];
        let old = StreamInfo::parse(&Value::Array(reply.clone())).unwrap();
        assert_eq!((old.added, old.removed(), old.length), (None, None, 3));
        reply.extend([
            bulk("max-deleted-entry-id"),
            bulk("4-0"),
            bulk("entries-added"),
            Value::Int(5),
        ]);
        let new = StreamInfo::parse(&Value::Array(reply)).unwrap();
        assert_eq!(new.removed(), Some(2));
        assert_eq!(new.max_deleted, EntryId { ms: 4, seq: 0 });
        assert_eq!(new.last, EntryId { ms: 9, seq: 1 });
    }

    #[test]
    fn a_description_of_another_shape_is_an_error() {
        let last = || [bulk("last-generated-id"), bulk("9-1")];
        for reply in [
            Value::Nil,
            Value::Array(vec![]),
            Value::Array(vec![bulk("length"), Value::Int(-1)]),
            Value::Array([vec![bulk("length"), Value::Int(-1)], last().to_vec()].concat()),
            Value::Array(
                [
                    vec![
                        bulk("length"),
                        Value::Int(4),
                        bulk("entries-added"),
                        Value::Int(3),
                    ],
                    last().to_vec(),
                ]
                .concat(),
            ),
        ] {
            assert!(StreamInfo::parse(&reply).is_err(), "{reply:?}");
        }
    }

    #[test]
    fn entries_keep_the_order_and_the_repeated_names() {
        let reply = Value::Array(vec![entry("1-1", &["a", "1", "a", "2"]), entry("1-2", &[])]);
        let read = entries(reply, EntryId { ms: 1, seq: 0 }).unwrap();
        assert_eq!(read.len(), 2);
        assert_eq!(
            read[0].fields,
            [
                (b"a".to_vec(), b"1".to_vec()),
                (b"a".to_vec(), b"2".to_vec())
            ]
        );
        assert_eq!(read[1].id, EntryId { ms: 1, seq: 2 });
    }

    #[test]
    fn entries_of_another_shape_are_an_error() {
        for reply in [
            Value::Nil,
            Value::Array(vec![Value::Nil]),
            Value::Array(vec![Value::Array(vec![bulk("1-1"), Value::Nil])]),
            Value::Array(vec![entry("1-1", &["name without a value"])]),
            Value::Array(vec![entry("x", &[])]),
            Value::Array(vec![entry("0-0", &[])]),
            Value::Array(vec![entry("1-2", &[]), entry("1-1", &[])]),
        ] {
            assert!(entries(reply.clone(), EntryId::ZERO).is_err(), "{reply:?}");
        }
    }
}
