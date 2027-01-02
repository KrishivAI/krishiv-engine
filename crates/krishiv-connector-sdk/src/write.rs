// SPDX-License-Identifier: Apache-2.0
//! Batch writes: begin once, write per task, commit once.

use crate::{BoxFuture, ConnectorError};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use std::fmt;

/// What a write does to existing data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WriteMode {
    /// Add rows.
    Append,
    /// Replace the table's rows.
    Overwrite,
}

/// Which write modes a table supports.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct WriteCapabilities {
    /// `Append` is supported.
    pub append: bool,
    /// `Overwrite` is supported.
    pub overwrite: bool,
}

impl WriteCapabilities {
    /// A read-only table.
    pub const NONE: Self = Self {
        append: false,
        overwrite: false,
    };

    /// Whether `mode` is supported.
    #[must_use]
    pub fn allows(&self, mode: WriteMode) -> bool {
        match mode {
            WriteMode::Append => self.append,
            WriteMode::Overwrite => self.overwrite,
        }
    }
}

/// How commit behaves when retried or interrupted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CommitSemantics {
    /// One atomic commit; a retry with the same `write_id` is a no-op.
    Atomic,
    /// Safe to retry with the same `write_id`, not atomic across tasks.
    Idempotent,
    /// Per-task effects; a failed job may leave partial data.
    PerTask,
}

/// A write request.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct WriteRequest {
    /// Append or overwrite.
    pub mode: WriteMode,
    /// Schema of the batches the tasks will write.
    pub schema: SchemaRef,
    /// A stable id for this write job; commit is idempotent per id.
    pub write_id: String,
}

impl WriteRequest {
    /// A request.
    #[must_use]
    pub fn new(mode: WriteMode, schema: SchemaRef, write_id: impl Into<String>) -> Self {
        Self {
            mode,
            schema,
            write_id: write_id.into(),
        }
    }
}

/// Opaque per-job write state, handed to every task writer.
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct WriteHandle(pub Vec<u8>);

// Connector bytes may hold secrets: only their length is shown.
impl std::fmt::Debug for WriteHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WriteHandle({} bytes)", self.0.len())
    }
}

impl WriteHandle {
    /// A handle holding `bytes`.
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

/// What one task reports on `finish`; opaque to the engine.
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct CommitMessage(pub Vec<u8>);

// Connector bytes may hold secrets: only their length is shown.
impl std::fmt::Debug for CommitMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CommitMessage({} bytes)", self.0.len())
    }
}

impl CommitMessage {
    /// A message holding `bytes`.
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

/// A commit failure.
#[derive(Debug)]
#[non_exhaustive]
pub enum CommitError {
    /// The commit definitely did not happen.
    Failed(ConnectorError),
    /// The outcome is unknown (a timeout after the request left); the engine must not abort.
    StateUnknown(ConnectorError),
}

impl fmt::Display for CommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(e) => write!(f, "commit failed: {e}"),
            Self::StateUnknown(e) => write!(f, "commit state unknown: {e}"),
        }
    }
}

impl std::error::Error for CommitError {}

/// The job-level writer, created once by `begin_write`.
pub trait Write: Send + Sync {
    /// The commit guarantee.
    fn commit_semantics(&self) -> CommitSemantics;
    /// Commit the job. Idempotent per `write_id`. `msgs` has one entry per partition, `None` for an empty one.
    fn commit<'a>(
        &'a self,
        write_id: &'a str,
        msgs: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), CommitError>>;
    /// Undo the job after a failure. Called once per job, and `msgs` may be empty (or hold only `None`) when
    /// no task finished. `abort_task` may be called before, during or after it: for an attempt that lost to
    /// another, and for a finished task whose message this call did not carry.
    fn abort<'a>(
        &'a self,
        write_id: &'a str,
        msgs: Vec<Option<CommitMessage>>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>>;
    /// Undo one task attempt: one that lost to another, or a finished one whose message `abort` did not
    /// carry. May run while `abort` does.
    fn abort_task<'a>(&'a self, msg: CommitMessage) -> BoxFuture<'a, Result<(), ConnectorError>>;
}

/// The per-task writer.
pub trait TaskWriter: Send {
    /// Write a batch (awaiting is back-pressure).
    fn write<'a>(&'a mut self, batch: RecordBatch) -> BoxFuture<'a, Result<(), ConnectorError>>;
    /// Finish the task and report what it wrote.
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<CommitMessage, ConnectorError>>;
    /// Drop the task's output.
    fn abort(self: Box<Self>) -> BoxFuture<'static, Result<(), ConnectorError>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_gate_modes() {
        assert!(!WriteCapabilities::NONE.allows(WriteMode::Append));
        let mut c = WriteCapabilities::NONE;
        c.append = true;
        assert!(c.allows(WriteMode::Append));
        assert!(!c.allows(WriteMode::Overwrite));
    }

    #[test]
    fn opaque_write_values_are_built_from_bytes() {
        assert_eq!(WriteHandle::new(vec![1, 2]).0, [1, 2]);
        assert_eq!(CommitMessage::new(vec![3]).0, [3]);
        assert!(CommitMessage::default().0.is_empty());
    }

    #[test]
    fn commit_error_text_names_the_state() {
        let e = CommitError::StateUnknown(ConnectorError::io("timeout"));
        assert!(e.to_string().starts_with("commit state unknown"));
    }
}
