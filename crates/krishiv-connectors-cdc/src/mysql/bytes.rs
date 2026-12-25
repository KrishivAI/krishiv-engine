// SPDX-License-Identifier: Apache-2.0
//! Bounds-checked reads over one event of the binary log.

use bytes::{Buf, Bytes};

/// The bytes end inside a field, or a number does not fit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Short;

/// Reads one event from its start. What it gives shares the event's buffer.
#[derive(Debug, Clone)]
pub(super) struct Cursor(Bytes);

impl Cursor {
    pub(super) fn new(bytes: Bytes) -> Self {
        Self(bytes)
    }

    pub(super) fn u8(&mut self) -> Result<u8, Short> {
        self.0.try_get_u8().map_err(|_| Short)
    }

    pub(super) fn u16(&mut self) -> Result<u16, Short> {
        self.0.try_get_u16_le().map_err(|_| Short)
    }

    pub(super) fn u32(&mut self) -> Result<u32, Short> {
        self.0.try_get_u32_le().map_err(|_| Short)
    }

    pub(super) fn u64(&mut self) -> Result<u64, Short> {
        self.0.try_get_u64_le().map_err(|_| Short)
    }

    /// The six bytes of a table's number.
    pub(super) fn u48(&mut self) -> Result<u64, Short> {
        self.0.try_get_uint_le(6).map_err(|_| Short)
    }

    /// A number with its length in its first byte.
    pub(super) fn packed(&mut self) -> Result<u64, Short> {
        match self.u8()? {
            small @ 0..=0xfa => Ok(u64::from(small)),
            0xfc => self.u16().map(u64::from),
            0xfd => self.0.try_get_uint_le(3).map_err(|_| Short),
            0xfe => self.u64(),
            _ => Err(Short),
        }
    }

    pub(super) fn take(&mut self, len: usize) -> Result<Bytes, Short> {
        if len > self.0.len() {
            return Err(Short);
        }
        Ok(self.0.split_to(len))
    }

    /// Bytes behind a packed length.
    pub(super) fn packed_bytes(&mut self) -> Result<Bytes, Short> {
        let len = usize::try_from(self.packed()?).map_err(|_| Short)?;
        self.take(len)
    }

    /// A name with its length in one byte before it and a zero after it.
    pub(super) fn name(&mut self) -> Result<Bytes, Short> {
        let len = usize::from(self.u8()?);
        let name = self.take(len)?;
        if self.u8()? != 0 {
            return Err(Short);
        }
        Ok(name)
    }

    pub(super) fn rest(&mut self) -> Bytes {
        std::mem::take(&mut self.0)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}
