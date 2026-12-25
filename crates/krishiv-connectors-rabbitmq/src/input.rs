// SPDX-License-Identifier: Apache-2.0
//! Reads numbers and text from bytes of the network. Every read checks the length.

use bytes::{Buf, Bytes};

use crate::error::RabbitError;

/// How deep lists and tables may nest.
pub(crate) const DEEPEST: usize = 16;

/// Bytes that are read from the front.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Input(Bytes);

impl Input {
    pub(crate) fn new(bytes: Bytes) -> Self {
        Self(bytes)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn rest(self) -> Bytes {
        self.0
    }

    /// The next `n` bytes, without a copy.
    pub(crate) fn take(&mut self, n: usize) -> Result<Bytes, RabbitError> {
        if n > self.0.len() {
            return Err(RabbitError::Protocol("it is cut short"));
        }
        Ok(self.0.split_to(n))
    }

    /// The next `n` bytes, where a `u32` gives the number.
    pub(crate) fn take_long(&mut self) -> Result<Bytes, RabbitError> {
        let n = self.u32()?;
        self.take(usize::try_from(n).unwrap_or(usize::MAX))
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], RabbitError> {
        let mut out = [0; N];
        let bytes = self.take(N)?;
        out.copy_from_slice(&bytes);
        Ok(out)
    }

    pub(crate) fn u8(&mut self) -> Result<u8, RabbitError> {
        self.0
            .try_get_u8()
            .map_err(|_| RabbitError::Protocol("it is cut short"))
    }

    pub(crate) fn u16(&mut self) -> Result<u16, RabbitError> {
        self.array().map(u16::from_be_bytes)
    }

    pub(crate) fn u32(&mut self) -> Result<u32, RabbitError> {
        self.array().map(u32::from_be_bytes)
    }

    pub(crate) fn u64(&mut self) -> Result<u64, RabbitError> {
        self.array().map(u64::from_be_bytes)
    }

    pub(crate) fn i64(&mut self) -> Result<i64, RabbitError> {
        self.array().map(i64::from_be_bytes)
    }
}

/// `bytes` as text.
pub(crate) fn text(bytes: &[u8]) -> Result<String, RabbitError> {
    let text = std::str::from_utf8(bytes);
    let text = text.map_err(|_| RabbitError::Protocol("a text is not UTF-8"))?;
    Ok(text.to_owned())
}
