// SPDX-License-Identifier: Apache-2.0
//! Streaming runtime (layer L4; 0.4 S0 §2, §3, §5, §6).
//!
//! The interfaces of the streaming runtime: what a task acks at a barrier ([`BarrierAck`]), the
//! per-task context ([`StreamTaskContext`]), stateful operators ([`StreamStateOp`]), sources
//! ([`StreamSource`]) and sinks ([`StreamSink`]), and the checkpoint manifest ([`Manifest`]).
//! These traits are internal (ADR 0026: no stability promise); the checkpoint files they write
//! carry a format version and a checksum.

#![forbid(unsafe_code)]

pub mod ack;
pub mod aggregate;
#[cfg(all(unix, feature = "native"))]
pub mod anchored_files;
pub mod bad_records;
pub mod checkpoint_file;
pub mod checkpoint_level;
pub mod checkpoint_log;
pub mod checkpoint_root;
mod columns;
pub mod context;
pub mod coordinator;
pub mod data_loss;
pub mod dedup;
mod definition;
pub mod delivery;
pub mod delta_join;
pub mod delta_scan;
pub mod distinct;
pub mod future_rows;
pub mod generation;
pub mod guarantee;
pub mod inbox;
pub mod ivm;
mod ivm_state;
pub mod join;
pub mod join_bounds;
pub mod join_key_first;
pub mod key_load;
pub mod late;
pub mod late_rows;
pub mod limit;
pub mod local;
pub mod log_entry;
pub mod log_view;
pub mod lower;
pub mod manifest;
pub mod marker;
pub mod match_join;
pub mod metadata;
pub mod operator;
pub mod output_mode;
pub mod plan_check;
pub mod propagate;
pub mod query;
pub mod recompute;
pub mod record;
pub mod recovery;
pub mod refresh;
pub mod released;
pub mod session;
pub mod sink;
pub mod sinks;
pub mod source;
pub mod source_ids;
pub mod source_log;
pub mod sources;
pub mod state_layout;
pub mod stateful;
mod tally;
pub mod task;
pub mod topn;
pub mod trigger;
pub mod ttl;
pub mod watermark;
pub mod window;

pub use ack::exports::*;
pub use bad_records::exports::*;
pub use checkpoint_file::exports::*;
pub use checkpoint_log::exports::*;
pub use context::exports::*;
pub use data_loss::exports::*;
pub use delivery::exports::*;
pub use future_rows::exports::*;
pub use key_load::exports::*;
pub use late::exports::*;
pub use late_rows::exports::*;
pub use manifest::exports::*;
pub use operator::exports::*;
pub use output_mode::exports::*;
pub use propagate::exports::*;
pub use released::exports::*;
pub use sink::exports::*;
pub use source::exports::*;
pub use watermark::exports::*;
