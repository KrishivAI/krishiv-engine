// SPDX-License-Identifier: Apache-2.0
//! The coordinator's log: a one-member Raft log on the coordinator's own
//! volume.
//!
//! Release 0.4 has one coordinator and nothing to replicate. It writes the
//! log all the same, in the format that 0.5 opens with `openraft`, so that a
//! cluster keeps its id and its terms when it goes from one coordinator to
//! three.
//!
//! - [`entry`]: the entries and how their bytes are made and read.
//! - `log`: the files, their checksums and the order in which they become
//!   durable.
//! - `start`: what a start does with what it finds. It only decides, it
//!   touches no file.
//! - [`Coordinator`]: one start of the coordinator, from the lock to the
//!   last sync.
//!
//! The format is frozen from 0.4.0-rc.1 on: the goldens are in
//! `src/goldens.rs`.
#![forbid(unsafe_code)]

mod coordinator;
#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod damage_tests;
#[cfg(test)]
mod disk;
pub mod entry;
mod error;
#[cfg(test)]
mod goldens;
mod log;
mod proto;
mod start;
mod state;

pub use coordinator::{Coordinator, LogView, read};
pub use error::LogError;
pub use state::State;

/// The id of the only member that release 0.4 has.
pub const NODE_ID: u64 = 1;
