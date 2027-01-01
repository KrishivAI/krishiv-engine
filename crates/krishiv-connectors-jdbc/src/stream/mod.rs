// SPDX-License-Identifier: Apache-2.0
//! The streaming sink of PostgreSQL: rows are staged under the checkpoint, and each commit group is
//! applied in one transaction that also moves the sink's mark row.

pub mod checks;
pub mod destination;
pub mod group;
pub mod mark;
pub mod options;
pub mod retry;
pub mod server;
pub mod sink;
pub mod stage;
pub mod statement;
pub mod types;
