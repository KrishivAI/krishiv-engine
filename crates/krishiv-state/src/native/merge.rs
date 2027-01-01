// SPDX-License-Identifier: Apache-2.0
//! Compaction. So far only which slots have windows ([`windowed`]): their rows get files of their own.

mod windowed;

pub(crate) use windowed::{WindowSlots, whole};
