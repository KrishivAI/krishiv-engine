// SPDX-License-Identifier: Apache-2.0
//! The wide-key header (format v1, S8 design D2) and the row envelope. A header holds the key's
//! counters (`rows`, `bytes`), `next_seq`, the earliest `expiry` and the form: inline (the rows
//! themselves) or rows (the rows are the `0x01` entries under the key). A reader refuses a newer
//! version (ADR 0026).

use bytes::{BufMut as _, Bytes, BytesMut};
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, CannotLoadStateStoreUnexpectedVersion, KrishivError,
};

use crate::backend::{Result, internal};

/// The header format this build writes and reads.
pub const HEADER_VERSION: u8 = 1;

const FORM_INLINE: u8 = 0;
const FORM_ROWS: u8 = 1;

const FLAG_CUT: u8 = 1;
const FLAG_MATCHED: u8 = 2;
const FLAG_EXPIRY: u8 = 4;
const KNOWN_FLAGS: u8 = FLAG_CUT | FLAG_MATCHED | FLAG_EXPIRY;

/// One row: its (cut) `sort` as in the row key, its `seq` and its value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    /// The `sort` as it is in the row key (cut at 256 encoded bytes).
    pub sort: Bytes,
    /// The row's `seq` (0 for an uncut counted or map entry).
    pub seq: u64,
    /// The row's value.
    pub value: RowValue,
}

impl Row {
    /// The bytes the row counts in its header's `bytes`: key `sort`, `seq` and the value envelope
    /// (the matched bit is free in both forms).
    #[must_use]
    pub fn size(&self) -> u64 {
        (self.sort.len() + 8 + self.value.encoded_len()) as u64
    }

    /// The row's full `sort` (from the row when the key's was cut).
    #[must_use]
    pub fn full_sort(&self) -> &[u8] {
        self.value.full_sort.as_deref().unwrap_or(&self.sort)
    }
}

/// The value of a row entry: flags, an optional expiry (per-entry TTL), the full `sort` when the
/// key's was cut, and the operator's payload.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RowValue {
    /// The full `sort`, when the row key's was cut.
    pub full_sort: Option<Bytes>,
    /// The row's own expiry, µs (per-entry TTL, design D5).
    pub expiry: Option<i64>,
    /// Whether a join row is matched (inline form only; the rows form uses a marker entry).
    pub matched: bool,
    /// The operator's bytes.
    pub payload: Bytes,
}

impl RowValue {
    /// A value with `payload` only.
    #[must_use]
    pub fn new(payload: Bytes) -> Self {
        Self {
            payload,
            ..Self::default()
        }
    }

    fn encoded_len(&self) -> usize {
        1 + self.expiry.map_or(0, |_| 8)
            + self.full_sort.as_ref().map_or(0, |s| 4 + s.len())
            + self.payload.len()
    }

    /// The encoded value.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut b = BytesMut::with_capacity(self.encoded_len());
        self.encode_into(&mut b);
        b.freeze()
    }

    fn encode_into(&self, b: &mut BytesMut) {
        let mut flags = 0;
        if self.full_sort.is_some() {
            flags |= FLAG_CUT;
        }
        if self.matched {
            flags |= FLAG_MATCHED;
        }
        if self.expiry.is_some() {
            flags |= FLAG_EXPIRY;
        }
        b.put_u8(flags);
        if let Some(e) = self.expiry {
            b.put_i64(e);
        }
        if let Some(s) = &self.full_sort {
            b.put_u32(len_u32(s.len()));
            b.put_slice(s);
        }
        b.put_slice(&self.payload);
    }

    /// Decodes a row value.
    ///
    /// # Errors
    /// `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` when `b` is not one.
    pub fn decode(b: &Bytes) -> Result<Self> {
        let mut r = Reader { b, at: 0 };
        let flags = r.u8()?;
        if flags & !KNOWN_FLAGS != 0 {
            return Err(malformed(&format!("unknown row flags {flags:#04x}")));
        }
        let expiry = if flags & FLAG_EXPIRY == 0 {
            None
        } else {
            Some(r.i64()?)
        };
        let full_sort = if flags & FLAG_CUT == 0 {
            None
        } else {
            let n = r.u32()? as usize;
            Some(r.bytes(n)?)
        };
        Ok(Self {
            full_sort,
            expiry,
            matched: flags & FLAG_MATCHED != 0,
            payload: b.slice(r.at..),
        })
    }
}

/// Where a key's rows are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Form {
    /// In the header, in `(sort, seq)` order.
    Inline(Vec<Row>),
    /// In the `0x01` entries under the key.
    Rows,
}

/// A key's header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    /// Rows of the key.
    pub rows: u64,
    /// Bytes of the key's rows ([`Row::size`]).
    pub bytes: u64,
    /// The `seq` of the next list row or cut entry; starts at 1.
    pub next_seq: u64,
    /// The earliest expiry of the key's rows, µs (per-key expiry index, design D5).
    pub expiry: Option<i64>,
    /// Where the rows are.
    pub form: Form,
}

impl Default for Header {
    fn default() -> Self {
        Self {
            rows: 0,
            bytes: 0,
            next_seq: 1,
            expiry: None,
            form: Form::Inline(Vec::new()),
        }
    }
}

impl Header {
    /// The encoded header (format [`HEADER_VERSION`]).
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut b = BytesMut::with_capacity(36);
        b.put_u8(HEADER_VERSION);
        b.put_u8(match self.form {
            Form::Inline(_) => FORM_INLINE,
            Form::Rows => FORM_ROWS,
        });
        b.put_u64(self.rows);
        b.put_u64(self.bytes);
        b.put_u64(self.next_seq);
        match self.expiry {
            Some(e) => {
                b.put_u8(1);
                b.put_i64(e);
            }
            None => b.put_u8(0),
        }
        if let Form::Inline(rows) = &self.form {
            for row in rows {
                b.put_u16(len_u16(row.sort.len()));
                b.put_slice(&row.sort);
                b.put_u64(row.seq);
                b.put_u32(len_u32(row.value.encoded_len()));
                row.value.encode_into(&mut b);
            }
        }
        b.freeze()
    }

    /// Decodes a header.
    ///
    /// # Errors
    /// `CANNOT_LOAD_STATE_STORE.UNEXPECTED_VERSION` for a newer format;
    /// `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` when `b` is not a header.
    pub fn decode(b: &Bytes) -> Result<Self> {
        let mut r = Reader { b, at: 0 };
        let version = r.u8()?;
        if version > HEADER_VERSION {
            return Err(KrishivError::from(CannotLoadStateStoreUnexpectedVersion {
                version: version.to_string(),
            })
            .with_cause(internal(format!(
                "wide-key header format {version} is newer than {HEADER_VERSION}"
            ))));
        }
        if version != HEADER_VERSION {
            return Err(malformed(&format!(
                "unknown wide-key header format {version}"
            )));
        }
        let form = r.u8()?;
        let rows = r.u64()?;
        let bytes = r.u64()?;
        let next_seq = r.u64()?;
        let expiry = match r.u8()? {
            0 => None,
            1 => Some(r.i64()?),
            other => return Err(malformed(&format!("expiry tag {other}"))),
        };
        let form = match form {
            FORM_ROWS => Form::Rows,
            FORM_INLINE => {
                let mut inline = Vec::new();
                while r.at < b.len() {
                    let n = usize::from(r.u16()?);
                    let sort = r.bytes(n)?;
                    let seq = r.u64()?;
                    let n = r.u32()? as usize;
                    let value = RowValue::decode(&r.bytes(n)?)?;
                    inline.push(Row { sort, seq, value });
                }
                if inline.len() as u64 != rows {
                    return Err(malformed("inline row count differs from the header's"));
                }
                Form::Inline(inline)
            }
            other => return Err(malformed(&format!("form {other}"))),
        };
        if r.at != b.len() {
            return Err(malformed("trailing bytes"));
        }
        Ok(Self {
            rows,
            bytes,
            next_seq,
            expiry,
            form,
        })
    }
}

fn len_u16(n: usize) -> u16 {
    // A cut `sort` is at most 256 bytes (encode::SORT_CUT_BYTES).
    u16::try_from(n).unwrap_or(u16::MAX)
}

fn len_u32(n: usize) -> u32 {
    // A state value is far below 4 GiB (the inline form stays under its limit).
    u32::try_from(n).unwrap_or(u32::MAX)
}

fn malformed(why: &str) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {})
        .with_cause(internal(format!("malformed wide-key state: {why}")))
}

struct Reader<'a> {
    b: &'a Bytes,
    at: usize,
}

impl Reader<'_> {
    fn bytes(&mut self, n: usize) -> Result<Bytes> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.b.len());
        let Some(end) = end else {
            return Err(malformed("truncated"));
        };
        let out = self.b.slice(self.at..end);
        self.at = end;
        Ok(out)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let b = self.bytes(N)?;
        b.as_ref().try_into().map_err(|_| malformed("truncated"))
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.array()?))
    }
}
