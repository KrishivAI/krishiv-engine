// SPDX-License-Identifier: Apache-2.0
//! Our own state store: one store for each query and process, whose handles share immutable files
//! and one manifest an epoch (`docs/own-store.md`). Not selectable yet.

pub(crate) mod file;
