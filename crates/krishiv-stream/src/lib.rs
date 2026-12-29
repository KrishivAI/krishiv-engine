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
pub mod checkpoint_file;
pub mod checkpoint_log;
pub mod checkpoint_root;
pub mod context;
pub mod coordinator;
pub mod delivery;
pub mod generation;
pub mod join_bounds;
pub mod late;
pub mod late_rows;
pub mod local;
pub mod log_entry;
pub mod log_view;
pub mod lower;
pub mod manifest;
pub mod marker;
pub mod metadata;
pub mod operator;
pub mod output_mode;
pub mod plan_check;
pub mod propagate;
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
pub mod stateful;
pub mod task;
pub mod trigger;
pub mod ttl;
pub mod watermark;

pub use ack::{BarrierAck, EventTimeStats};
pub use checkpoint_file::WriterId;
pub use checkpoint_log::CheckpointLog;
pub use context::StreamTaskContext;
pub use delivery::{
    DeliveryMode, SINK_DELIVERY_OPTION, effective_delivery, requested_delivery,
    requested_delivery_key,
};
pub use late::{EventTimeColumn, LateFiltered, LateSplit, late_filter, late_split};
pub use late_rows::{
    LateRowsAlert, LateRowsPolicy, LateRowsTally, QuerySurface, side_output_rows,
    side_output_schema, side_output_table,
};
pub use manifest::{MANIFEST_FORMAT_VERSION, Manifest, SinkGroup, SinkManifest};
pub use operator::{EmitStep, EmitTrigger, StreamStateOp};
pub use output_mode::{JoinKind, OutputMode, ShapeNode, check_streaming};
pub use propagate::{OutputWatermark, PropNode, StatefulOpId, operator_views};
pub use released::ReleasedThrough;
pub use sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};
pub use source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
pub use watermark::{START_WATERMARK_US, WatermarkPolicy, WatermarkTracker, floor_to_ms};
