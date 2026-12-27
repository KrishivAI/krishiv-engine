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
pub mod checkpoint_file;
pub mod checkpoint_log;
pub mod checkpoint_root;
mod columns;
pub mod context;
pub mod coordinator;
pub mod generation;
pub mod join;
pub mod local;
pub mod log_entry;
pub mod log_view;
pub mod lower;
pub mod manifest;
pub mod marker;
pub mod metadata;
pub mod operator;
pub mod plan_check;
pub mod query;
pub mod record;
pub mod recovery;
pub mod released;
pub mod sink;
pub mod sinks;
pub mod source;
pub mod source_ids;
pub mod source_log;
pub mod sources;
pub mod task;
pub mod trigger;
pub mod ttl;

pub use ack::{BarrierAck, EventTimeStats};
pub use checkpoint_file::WriterId;
pub use checkpoint_log::CheckpointLog;
pub use context::StreamTaskContext;
pub use manifest::{MANIFEST_FORMAT_VERSION, Manifest, SinkGroup, SinkManifest};
pub use operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
pub use released::ReleasedThrough;
pub use sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};
pub use source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
