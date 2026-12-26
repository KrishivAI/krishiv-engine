// SPDX-License-Identifier: Apache-2.0
//! Bounds-checked reads over one message.

use bytes::{Buf, Bytes};

use super::Lsn;

/// The server sent bytes that are not the protocol this client asked for.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    /// The message ends inside a field.
    #[error("Postgres replication message ends too early")]
    Truncated,
    /// Bytes are left after the last field.
    #[error("Postgres replication message has {0} bytes after its last field")]
    TrailingBytes(usize),
    /// A type or marker byte this client does not know.
    #[error("unknown {what} {byte:#04x} in a Postgres replication message")]
    UnknownByte {
        /// What the byte stands for.
        what: &'static str,
        /// The byte.
        byte: u8,
    },
    /// A name is not UTF-8, although the client asks for `client_encoding=UTF8`.
    #[error("a name in a Postgres replication message is not UTF-8")]
    NotUtf8,
}

#[derive(Debug)]
pub(super) struct Reader(Bytes);

impl Reader {
    pub(super) fn new(message: Bytes) -> Self {
        Self(message)
    }

    pub(super) fn u8(&mut self) -> Result<u8, ProtocolError> {
        self.0.try_get_u8().map_err(|_| ProtocolError::Truncated)
    }

    pub(super) fn u16(&mut self) -> Result<u16, ProtocolError> {
        self.0.try_get_u16().map_err(|_| ProtocolError::Truncated)
    }

    pub(super) fn u32(&mut self) -> Result<u32, ProtocolError> {
        self.0.try_get_u32().map_err(|_| ProtocolError::Truncated)
    }

    pub(super) fn i32(&mut self) -> Result<i32, ProtocolError> {
        self.0.try_get_i32().map_err(|_| ProtocolError::Truncated)
    }

    pub(super) fn i64(&mut self) -> Result<i64, ProtocolError> {
        self.0.try_get_i64().map_err(|_| ProtocolError::Truncated)
    }

    pub(super) fn lsn(&mut self) -> Result<Lsn, ProtocolError> {
        self.0
            .try_get_u64()
            .map(Lsn)
            .map_err(|_| ProtocolError::Truncated)
    }

    /// `len` bytes that share the message's buffer.
    pub(super) fn bytes(&mut self, len: u32) -> Result<Bytes, ProtocolError> {
        let len = usize::try_from(len).map_err(|_| ProtocolError::Truncated)?;
        if len > self.0.len() {
            return Err(ProtocolError::Truncated);
        }
        Ok(self.0.split_to(len))
    }

    fn until_zero(&mut self) -> Result<Bytes, ProtocolError> {
        let end = self
            .0
            .iter()
            .position(|b| *b == 0)
            .ok_or(ProtocolError::Truncated)?;
        let found = self.0.split_to(end);
        self.0.advance(1);
        Ok(found)
    }

    /// A zero-terminated name.
    pub(super) fn name(&mut self) -> Result<String, ProtocolError> {
        std::str::from_utf8(&self.until_zero()?)
            .map(str::to_owned)
            .map_err(|_| ProtocolError::NotUtf8)
    }

    /// A zero-terminated text for people; bytes that are not UTF-8 are replaced.
    pub(super) fn text(&mut self) -> Result<String, ProtocolError> {
        Ok(String::from_utf8_lossy(&self.until_zero()?).into_owned())
    }

    /// `count` items of at least `min` bytes each; a count the message cannot hold is refused before
    /// anything is allocated for it.
    pub(super) fn list<T>(
        &mut self,
        count: usize,
        min: usize,
        mut item: impl FnMut(&mut Self) -> Result<T, ProtocolError>,
    ) -> Result<Vec<T>, ProtocolError> {
        if count > self.0.len() / min.max(1) {
            return Err(ProtocolError::Truncated);
        }
        (0..count).map(|_| item(self)).collect()
    }

    pub(super) fn rest(self) -> Bytes {
        self.0
    }

    pub(super) fn end(self) -> Result<(), ProtocolError> {
        match self.0.len() {
            0 => Ok(()),
            n => Err(ProtocolError::TrailingBytes(n)),
        }
    }
}
