// SPDX-License-Identifier: Apache-2.0
//! The messages of a stateful task (G19): calls the server starts one after another, each with its keys, rows on
//! demand, results and, for `applyInPandasWithState`, the group states read and changed.

use std::collections::BTreeMap;
use std::os::fd::{AsFd, BorrowedFd};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::KrishivError;
use serde_json::{Value, json};

use super::{Worker, decode_checked, write_input};
use crate::wire;

/// What the worker of a stateful task sends.
#[derive(Debug)]
pub(crate) enum StatefulEvent {
    /// In a call: the next rows. Between calls: the next call.
    Want,
    /// The states of the call's keys from this one on.
    WantStates(usize),
    /// Changed group states ([`change_schema`]).
    Changes(RecordBatch),
    /// Rows the user's code returned.
    Result(RecordBatch),
    /// The call is over; its results and changes were sent before.
    Finished,
    /// The task is over.
    Done,
}

/// The start of a stateful task.
#[derive(Debug)]
pub(crate) struct StatefulStart<'a> {
    pub(crate) udf: u64,
    /// The key and state schemas, the timeout and the input's columns, as `stateful.py` reads them.
    pub(crate) spec: &'a Value,
    pub(crate) conf: &'a BTreeMap<String, String>,
    pub(crate) max_rows: usize,
}

/// The columns of a [`StatefulEvent::Changes`] batch: the key's place in the call, what happened to its state
/// (0 nothing, 1 set, 2 removed), the new state and its timeout.
pub(crate) fn change_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("change", DataType::Int8, false),
        Field::new("value", DataType::Binary, true),
        Field::new("timeout", DataType::Int64, true),
    ]))
}

impl Worker {
    /// Starts a stateful task; `state` is the worker's end of the state socket.
    pub(crate) fn start_stateful(
        &mut self,
        start: &StatefulStart<'_>,
        state: BorrowedFd<'_>,
    ) -> Result<(), KrishivError> {
        let spec = serde_json::to_vec(start.spec)
            .map_err(|e| self.server_failure(&format!("cannot encode a stateful task: {e}")))?;
        let file = wire::sealed_memfd("krishiv-udf-stateful", &spec)
            .map_err(|e| self.server_failure(&format!("cannot pass a stateful task: {e}")))?;
        let header = json!({
            "t": "stateful",
            "udf": start.udf,
            "len": spec.len(),
            "conf": start.conf,
            "max_rows": start.max_rows,
        });
        self.send_message(&header, &[file.as_fd(), state])
    }

    /// Answers a want between calls with the next call: `header` without the length of `keys`.
    pub(crate) fn send_call(
        &mut self,
        mut header: Value,
        keys: Option<&RecordBatch>,
    ) -> Result<(), KrishivError> {
        let Some(keys) = keys else {
            return self.send_message(&header, &[]);
        };
        let (file, len) = write_input(keys)
            .map_err(|e| self.server_failure(&format!("cannot pass a call's keys: {e}")))?;
        if let Some(fields) = header.as_object_mut() {
            fields.insert("len".to_owned(), json!(len));
        }
        self.send_message(&header, &[file.as_fd()])
    }

    /// Answers [`StatefulEvent::WantStates`]: one nullable binary column, a row per key.
    pub(crate) fn send_states(&mut self, states: &RecordBatch) -> Result<(), KrishivError> {
        let (file, len) = write_input(states)
            .map_err(|e| self.server_failure(&format!("cannot pass group states: {e}")))?;
        let header = json!({"t": "states", "count": states.num_rows(), "len": len});
        self.send_message(&header, &[file.as_fd()])
    }

    /// The next message of a stateful task; `output` is what the user's code must return.
    pub(crate) fn stateful_event(
        &mut self,
        output: &SchemaRef,
        max_result: u64,
    ) -> Result<StatefulEvent, KrishivError> {
        let mut msg = match wire::recv(self.control.as_fd()) {
            Ok(Some(msg)) => msg,
            Ok(None) => return Err(self.exited("while it ran a UDF")),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {
                return Err(self.exited("while it ran a UDF"));
            }
            Err(e) => return Err(self.protocol(&e.to_string())),
        };
        let kind = msg.kind().to_owned();
        match kind.as_str() {
            "want" | "want_state" | "finished" | "done" if !msg.fds.is_empty() => {
                Err(self.protocol("a task message with a descriptor"))
            }
            "want" => Ok(StatefulEvent::Want),
            "want_state" => match msg.u64_field("from").map(usize::try_from) {
                Some(Ok(from)) => Ok(StatefulEvent::WantStates(from)),
                _ => Err(self.protocol("a request for states without a key")),
            },
            "finished" => Ok(StatefulEvent::Finished),
            "done" => Ok(StatefulEvent::Done),
            "result" | "state" => {
                let (Some(len), Some(fd), true) =
                    (msg.u64_field("len"), msg.fds.pop(), msg.fds.is_empty())
                else {
                    return Err(
                        self.protocol("a result without exactly one descriptor and a length")
                    );
                };
                let bytes = wire::read_untrusted(fd, len, max_result)
                    .map_err(|e| self.protocol(&e.to_string()))?;
                // As for a relation's results: a refused batch leaves the worker out of step.
                let read = if kind == "result" {
                    decode_checked(bytes, output, None).map(StatefulEvent::Result)
                } else {
                    decode_checked(bytes, &change_schema(), None).map(StatefulEvent::Changes)
                };
                read.inspect_err(|_| self.healthy = false)
            }
            "error" => Err(self.python_error(&msg)),
            other => Err(self.protocol(&format!("unexpected message {other:?} in a task"))),
        }
    }
}
