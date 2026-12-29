// SPDX-License-Identifier: Apache-2.0
//! The framing of `COPY ... TO STDOUT (FORMAT binary)`: the header, the rows and the trailer
//! (design 3). The bytes are the server's and are not trusted.

use std::ops::Range;

const SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";
/// The signature, the flags and the length of the header extension.
const HEADER_LENGTH: usize = SIGNATURE.len() + 8;

/// Flag bits a reader must understand; none is defined that this one reads.
const CRITICAL_FLAGS: u32 = 0xffff_0000;

/// What is wrong with a `COPY` stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CopyError {
    /// The stream does not start with the binary `COPY` signature.
    #[error("the server did not answer COPY in the binary format")]
    Signature,
    /// The header asks for a feature this reader does not have.
    #[error("the COPY header has flags this reader does not know")]
    Flags,
    /// A length or a count in the stream is impossible.
    #[error("the COPY stream holds an impossible length or field count")]
    Malformed,
    /// One row is longer than the caller allows.
    #[error("a row is longer than {0} bytes")]
    RowTooLong(usize),
    /// Bytes follow the trailer.
    #[error("the server sent data after the end of the COPY")]
    AfterEnd,
    /// The stream ended before its trailer.
    #[error("the COPY ended before its trailer")]
    Truncated,
}

/// One row: the bytes of each field, `None` for NULL.
#[derive(Debug)]
pub struct Row<'a> {
    data: &'a [u8],
    fields: &'a [Option<Range<usize>>],
}

impl<'a> Row<'a> {
    /// The field at `index`; `None` for NULL or an index past the row.
    #[must_use]
    pub fn field(&self, index: usize) -> Option<&'a [u8]> {
        let range = self.fields.get(index)?.clone()?;
        self.data.get(range)
    }

    /// The number of fields.
    #[must_use]
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// Whether the row has no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Header,
    Rows,
    Done,
}

/// Splits a `COPY` stream into rows, whatever the chunks it arrives in.
#[derive(Debug)]
pub struct CopyRows {
    columns: usize,
    max_row: usize,
    state: State,
    /// The start of a header or row whose end has not arrived.
    pending: Vec<u8>,
    fields: Vec<Option<Range<usize>>>,
}

/// The next `n` bytes of `data` from `*at`, `None` if they have not all arrived.
fn take<'a>(data: &'a [u8], at: &mut usize, n: usize) -> Option<&'a [u8]> {
    let end = at.checked_add(n)?;
    let part = data.get(*at..end)?;
    *at = end;
    Some(part)
}

fn i16_at(data: &[u8], at: &mut usize) -> Option<i16> {
    Some(i16::from_be_bytes(take(data, at, 2)?.try_into().ok()?))
}

fn u32_at(data: &[u8], at: &mut usize) -> Option<u32> {
    Some(u32::from_be_bytes(take(data, at, 4)?.try_into().ok()?))
}

impl CopyRows {
    /// Rows of `columns` fields, none longer than `max_row` bytes.
    #[must_use]
    pub fn new(columns: usize, max_row: usize) -> Self {
        Self {
            columns,
            max_row,
            state: State::Header,
            pending: Vec::new(),
            fields: Vec::with_capacity(columns),
        }
    }

    /// Takes the next bytes of the stream and hands every row they complete to `row`.
    pub fn push<E: From<CopyError>>(
        &mut self,
        chunk: &[u8],
        mut row: impl FnMut(Row<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        if self.pending.is_empty() {
            let used = self.consume(chunk, &mut row)?;
            self.pending
                .extend_from_slice(chunk.get(used..).unwrap_or_default());
        } else {
            let mut joined = std::mem::take(&mut self.pending);
            joined.extend_from_slice(chunk);
            let used = self.consume(&joined, &mut row)?;
            joined.drain(..used);
            self.pending = joined;
        }
        // The header is not a row: its fixed part comes on top of the limit.
        let limit = match self.state {
            State::Header => self.max_row.saturating_add(HEADER_LENGTH),
            State::Rows | State::Done => self.max_row,
        };
        if self.pending.len() > limit {
            return Err(CopyError::RowTooLong(self.max_row).into());
        }
        Ok(())
    }

    /// Checks that the stream reached its trailer.
    pub fn finish(&self) -> Result<(), CopyError> {
        if self.state == State::Done {
            Ok(())
        } else {
            Err(CopyError::Truncated)
        }
    }

    /// Reads whole units from `data` and says how many bytes they took.
    fn consume<E: From<CopyError>>(
        &mut self,
        data: &[u8],
        row: &mut impl FnMut(Row<'_>) -> Result<(), E>,
    ) -> Result<usize, E> {
        let mut used = 0;
        loop {
            let rest = data.get(used..).unwrap_or_default();
            if rest.is_empty() {
                return Ok(used);
            }
            let step = match self.state {
                State::Header => self.header(rest)?,
                State::Rows => self.tuple(rest)?,
                State::Done => return Err(CopyError::AfterEnd.into()),
            };
            let Some((length, is_row)) = step else {
                return Ok(used);
            };
            if is_row && length > self.max_row {
                return Err(CopyError::RowTooLong(self.max_row).into());
            }
            if is_row {
                row(Row {
                    data: rest,
                    fields: &self.fields,
                })?;
            }
            used += length;
        }
    }

    /// The header's length, `None` if it has not all arrived.
    fn header(&mut self, data: &[u8]) -> Result<Option<(usize, bool)>, CopyError> {
        let seen = data.len().min(SIGNATURE.len());
        if data.get(..seen) != SIGNATURE.get(..seen) {
            return Err(CopyError::Signature);
        }
        let mut at = SIGNATURE.len();
        let (Some(flags), Some(extension)) = (u32_at(data, &mut at), u32_at(data, &mut at)) else {
            return Ok(None);
        };
        if flags & CRITICAL_FLAGS != 0 {
            return Err(CopyError::Flags);
        }
        let extension = usize::try_from(extension).map_err(|_| CopyError::Malformed)?;
        if extension > self.max_row {
            return Err(CopyError::Malformed);
        }
        if take(data, &mut at, extension).is_none() {
            return Ok(None);
        }
        self.state = State::Rows;
        Ok(Some((at, false)))
    }

    /// One row or the trailer: its length, and whether it is a row.
    fn tuple(&mut self, data: &[u8]) -> Result<Option<(usize, bool)>, CopyError> {
        let mut at = 0;
        let Some(count) = i16_at(data, &mut at) else {
            return Ok(None);
        };
        if count == -1 {
            self.state = State::Done;
            return Ok(Some((at, false)));
        }
        if usize::try_from(count) != Ok(self.columns) {
            return Err(CopyError::Malformed);
        }
        self.fields.clear();
        for _ in 0..self.columns {
            let Some(length) = u32_at(data, &mut at) else {
                return Ok(None);
            };
            if length == u32::MAX {
                self.fields.push(None);
                continue;
            }
            // Any other length with the top bit set is a negative one.
            let length = i32::try_from(length)
                .ok()
                .and_then(|length| usize::try_from(length).ok())
                .ok_or(CopyError::Malformed)?;
            if length > self.max_row {
                return Err(CopyError::RowTooLong(self.max_row));
            }
            let start = at;
            if take(data, &mut at, length).is_none() {
                return Ok(None);
            }
            self.fields.push(Some(start..at));
        }
        Ok(Some((at, true)))
    }
}

#[cfg(test)]
#[path = "copy_tests.rs"]
mod tests;
