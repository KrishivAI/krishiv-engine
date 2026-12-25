// SPDX-License-Identifier: Apache-2.0
//! Decoded elements, the output of every reader here.

/// Decoded elements in C order (the last dimension fastest).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Elements {
    /// Little-endian values of one size, back to back.
    Fixed(Vec<u8>),
    /// Values of any length.
    Variable {
        /// Where each value starts, then the end of the last one.
        offsets: Vec<usize>,
        /// The values back to back.
        bytes: Vec<u8>,
    },
}

impl Elements {
    /// The variable-length value `i`; `None` for fixed values and past the end.
    #[must_use]
    pub fn value(&self, i: usize) -> Option<&[u8]> {
        match self {
            Self::Fixed(_) => None,
            Self::Variable { offsets, bytes } => {
                bytes.get(*offsets.get(i)?..*offsets.get(i.checked_add(1)?)?)
            }
        }
    }
}
