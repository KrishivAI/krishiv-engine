// SPDX-License-Identifier: Apache-2.0
//! The disk charge of a file whose format another crate owns.
//!
//! The exchange keeps its map outputs in a spill scope in its own format.
//! Their bytes count against `krishiv.spill.maxBytes` as a spill file's do:
//! through a [`SpillCharge`] held next to the file.

use super::dir::SpillScope;
use super::error::SpillError;

/// Bytes of one file charged against the spill cap; returned on drop.
/// Drop it after the file is removed.
#[derive(Debug)]
pub struct SpillCharge {
    /// Keeps the scope's directory for as long as the file may be in it.
    scope: SpillScope,
    bytes: u64,
}

impl SpillCharge {
    pub(super) fn new(scope: SpillScope) -> Self {
        Self { scope, bytes: 0 }
    }

    /// Charges `bytes` more, before they are written. A refusal charges
    /// nothing.
    ///
    /// # Errors
    /// [`SpillError::Cancelled`] after [`SpillScope::cancel`];
    /// [`SpillError::CapExceeded`] when the cap has no room for them.
    pub fn grow(&mut self, bytes: u64) -> Result<(), SpillError> {
        self.scope.inner().check_cancelled()?;
        self.scope.inner().manager().try_charge(bytes)?;
        self.bytes += bytes;
        Ok(())
    }

    /// The bytes charged.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for SpillCharge {
    fn drop(&mut self) {
        self.scope.inner().manager().uncharge(self.bytes);
    }
}
