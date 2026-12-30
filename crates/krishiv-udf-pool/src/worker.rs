// SPDX-License-Identifier: Apache-2.0
//! One worker process: its start, its handshake, and the `udf` and `batch` exchanges of wire v1.
//!
//! A [`Worker`] is used by one call at a time (the pool hands it out exclusively). Every method blocks on the
//! worker, so it runs only on the pool's own threads, never on a compute worker.

use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Read, Write as _};
use std::os::fd::{AsFd, OwnedFd};
use std::process::{Child, ExitStatus};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow_array::RecordBatchOptions;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Schema, SchemaRef};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivPythonDataSourceLimit, KrishivPythonWorkerExited,
    OperationCanceled, PythonDataSourceError, PythonException,
    TableValuedFunctionFailedToAnalyzeInPython,
};
use krishiv_exec::python_relation::Frame;
use krishiv_memory::{ConsumerHandle, Reservation};
use krishiv_udf_sandbox::{EXIT_SANDBOX_FAILED, SandboxError};
use rustix::process::{Pid, PidfdFlags, Signal};
use serde_json::{Value, json};

use crate::memory::{IdleBytes, reserve};
pub(crate) mod stateful;

use crate::pool::CallWatch;
use crate::runtime::Registered;
use crate::sources::{MAX_STEP_JSON, StepAnswer, StepJson};
use crate::wire::{self, Message};
use krishiv_exec::python_relation::SchemaCheck;

/// How long a new worker may take to import its packages and greet the server.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(120);

/// The most of a worker's standard error kept for an error message.
const STDERR_TAIL: usize = 8 * 1024;

/// A started worker process, before its handshake.
pub(crate) struct Started {
    pub(crate) child: Child,
    pub(crate) control: OwnedFd,
    pub(crate) private_dir: tempfile::TempDir,
    /// Started through the sandbox trampoline, whose reserved exit status means it could not enter the sandbox.
    pub(crate) sandboxed: bool,
    /// The session's artifacts the worker reads, kept while it lives.
    pub(crate) artifacts: Option<Arc<crate::artifacts::Prepared>>,
}

/// A worker that greeted the server.
pub(crate) struct Worker {
    child: Child,
    pid: Pid,
    /// Signals go through this pidfd, never the pid: a pidfd never names a reused pid, so a late kill (a
    /// cancel racing the worker's own exit) cannot reach another process.
    pidfd: Arc<OwnedFd>,
    control: OwnedFd,
    /// Removed when the worker is dropped (after the process is gone).
    _private_dir: tempfile::TempDir,
    /// The payload ids this worker has loaded.
    loaded: HashSet<u64>,
    stderr: Arc<Mutex<String>>,
    /// Disconnects when the stderr thread has read to end of file.
    stderr_done: Option<std::sync::mpsc::Receiver<()>>,
    /// False once an exchange failed in a way that leaves the worker unusable.
    healthy: bool,
    /// Started through the trampoline (`Started::sandboxed`).
    sandboxed: bool,
    /// True once the worker greeted the server: the trampoline is gone, so an exit status is the worker's own.
    greeted: bool,
    /// The session's artifacts the worker reads (`Started::artifacts`): their directory is removed only once
    /// no worker reads it.
    _artifacts: Option<Arc<crate::artifacts::Prepared>>,
    /// Its bytes while it waits for a call.
    pub(crate) idle_memory: Option<IdleBytes>,
    /// The query that pays for the server's copies of what goes to and from the worker, while it is leased.
    pub(crate) charge: Option<Arc<ConsumerHandle>>,
    /// The copy of the frame the worker reads, until its next message.
    pub(crate) frame_memory: Option<Reservation>,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("pid", &self.pid)
            .field("loaded", &self.loaded.len())
            .field("healthy", &self.healthy)
            .finish_non_exhaustive()
    }
}

/// What a worker is asked to load: Spark's `command` bytes and how to call them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonPayload {
    /// Spark's `PythonUDF.command`: cloudpickled `(func, return_type)`.
    pub command: Arc<[u8]>,
    /// Spark's eval type (100, 101, 200 or 250 for the scalar kinds).
    pub eval_type: i32,
    /// The client's Python `major.minor`.
    pub python_ver: String,
}

/// What a running relation task's worker sent.
#[derive(Debug)]
pub(crate) enum TaskEvent {
    /// It waits for the next frame.
    Want,
    /// A result batch, checked against the declared schema, and the reservation of its bytes.
    Result(RecordBatch, Option<Reservation>),
    /// The UDF finished (possibly before the last frame).
    Done,
}

impl Worker {
    /// Waits for the worker's greeting and checks its wire version. `watch` gets the worker's pidfd before
    /// the wait, so a call cancelled meanwhile kills the starting worker (review 2026-11-13 n3): the wait
    /// then ends at once, and the worker is reaped when this returns.
    pub(crate) fn handshake(started: Started, watch: &dyn CallWatch) -> Result<Self, KrishivError> {
        let Started {
            mut child,
            control,
            private_dir,
            sandboxed,
            artifacts,
        } = started;
        let pid = Pid::from_child(&child);
        // The child is not reaped yet, so `pid` is still its own.
        let pidfd = match rustix::process::pidfd_open(pid, PidfdFlags::empty()) {
            Ok(fd) => Arc::new(fd),
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(InternalError {
                    message: format!("cannot open a pidfd for a Python UDF worker: {e}"),
                }
                .into());
            }
        };
        let stderr = Arc::new(Mutex::new(String::new()));
        let stderr_done = child
            .stderr
            .take()
            .and_then(|pipe| drain_stderr(pipe, pid, Arc::clone(&stderr)));
        let mut worker = Worker {
            child,
            pid,
            pidfd,
            control,
            _private_dir: private_dir,
            loaded: HashSet::new(),
            stderr,
            stderr_done,
            healthy: false,
            sandboxed,
            greeted: false,
            _artifacts: artifacts,
            idle_memory: None,
            charge: None,
            frame_memory: None,
        };
        if !watch.starting(&worker.pidfd) {
            // Dropping the worker kills and reaps it.
            return Err(OperationCanceled {}.into());
        }
        let greeting = rustix::net::sockopt::set_socket_timeout(
            worker.control.as_fd(),
            rustix::net::sockopt::Timeout::Recv,
            Some(STARTUP_TIMEOUT),
        )
        .map_err(std::io::Error::from)
        .and_then(|()| wire::recv(worker.control.as_fd()));
        let msg = match greeting {
            Ok(Some(msg)) => msg,
            Ok(None) => return Err(worker.exited("before it started")),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                return Err(worker.exited(&format!(
                    "it did not start within {} s",
                    STARTUP_TIMEOUT.as_secs()
                )));
            }
            Err(e) => return Err(worker.protocol(&e.to_string())),
        };
        match msg.kind() {
            "hello" if msg.u64_field("wire") == Some(wire::WIRE_VERSION) => {}
            "hello" => {
                return Err(worker.protocol(&format!(
                    "it speaks wire version {:?}, the server {}",
                    msg.body.get("wire"),
                    wire::WIRE_VERSION
                )));
            }
            "error" => return Err(worker.python_error(&msg)),
            other => return Err(worker.protocol(&format!("unexpected greeting {other:?}"))),
        }
        rustix::net::sockopt::set_socket_timeout(
            worker.control.as_fd(),
            rustix::net::sockopt::Timeout::Recv,
            None,
        )
        .map_err(|e| worker.server_failure(&e.to_string()))?;
        tracing::debug!(
            pid = pid.as_raw_nonzero().get(),
            python = msg.str_field("python"),
            pyspark = msg.str_field("pyspark"),
            "Python UDF worker started"
        );
        worker.healthy = true;
        worker.greeted = true;
        Ok(worker)
    }

    /// The worker's pidfd, for a cancel to kill it from another thread.
    pub(crate) fn pidfd(&self) -> Arc<OwnedFd> {
        Arc::clone(&self.pidfd)
    }

    /// The worker's process id, to read its memory (never to signal it).
    pub(crate) fn raw_pid(&self) -> i32 {
        self.pid.as_raw_nonzero().get()
    }

    /// Whether the worker can take another call.
    pub(crate) fn healthy(&self) -> bool {
        self.healthy
    }

    /// Loads payload `id` unless this worker already has it.
    pub(crate) fn ensure_loaded(
        &mut self,
        id: u64,
        payload: &PythonPayload,
    ) -> Result<(), KrishivError> {
        if self.loaded.contains(&id) {
            return Ok(());
        }
        let len = payload.command.len();
        let _copy = reserve(self.charge.as_ref(), len)?;
        let file = wire::sealed_memfd("krishiv-udf-command", &payload.command)
            .map_err(|e| self.server_failure(&format!("cannot pass the UDF: {e}")))?;
        let header = json!({
            "t": "udf",
            "id": id,
            "eval_type": payload.eval_type,
            "python_ver": payload.python_ver,
            "len": len,
        });
        let reply = self.exchange(&header, &file)?;
        match reply.kind() {
            "ready" => {
                self.loaded.insert(id);
                Ok(())
            }
            "error" => Err(self.python_error(&reply)),
            other => Err(self.protocol(&format!("unexpected answer {other:?} to a UDF"))),
        }
    }

    /// Reserves the bytes of a result the worker says is `len` long. One over `max` is not read at all
    /// (`wire::read_untrusted` refuses it), so nothing is reserved for it.
    fn reserve_result(&self, len: u64, max: u64) -> Result<Option<Reservation>, KrishivError> {
        match usize::try_from(len) {
            Ok(bytes) if len <= max => reserve(self.charge.as_ref(), bytes),
            _ => Ok(None),
        }
    }

    /// Runs loaded payload `id` over `args` and returns its result column with the reservation of its bytes
    /// (kept until the operator has the column), checked against `return_type` and the row count. `max_result` caps the result's size in bytes.
    pub(crate) fn run_batch(
        &mut self,
        id: u64,
        args: &RecordBatch,
        conf: &BTreeMap<String, String>,
        return_type: &DataType,
        max_result: u64,
    ) -> Result<(ArrayRef, Option<Reservation>), KrishivError> {
        refuse_variant(args)?;
        let input = reserve(self.charge.as_ref(), batch_bytes(args))?;
        let (file, len) = write_input(args)
            .map_err(|e| self.server_failure(&format!("cannot pass a batch: {e}")))?;
        let mut conf = conf.clone();
        conf.insert(
            "krishiv.python.udf.rows".to_owned(),
            args.num_rows().to_string(),
        );
        let header = json!({"t": "batch", "udf": id, "len": len, "conf": conf});
        let mut reply = self.exchange(&header, &file)?;
        drop((file, input));
        match reply.kind() {
            "result" => {}
            // A Python error leaves the worker usable: it answered and waits for the next message.
            "error" => return Err(self.python_error(&reply)),
            other => return Err(self.protocol(&format!("unexpected answer {other:?} to a batch"))),
        }
        let (Some(len), Some(fd), true) = (
            reply.u64_field("len"),
            reply.fds.pop(),
            reply.fds.is_empty(),
        ) else {
            return Err(self.protocol("a result without exactly one descriptor and a length"));
        };
        // The worker answered in step, so a refusal here leaves it usable.
        let held = self.reserve_result(len, max_result)?;
        let bytes =
            wire::read_untrusted(fd, len, max_result).map_err(|e| self.protocol(&e.to_string()))?;
        decode_result(bytes, return_type, args.num_rows())
            .map(|column| (column, held))
            .inspect_err(|_| self.healthy = false)
    }

    /// Starts a relation task over loaded payload `id` (wire `task`) run as `eval_type` (the payload's own, or
    /// the window kind of a grouped-aggregate payload): `key_count` key columns lead each frame, `arity` data
    /// columns follow (an aggregate's arguments); `max_rows` bounds the rows of the results an aggregate keeps
    /// before it sends them; `udtf` is a UDTF call's part of the message (`relation.rs` `udtf_message`), passed
    /// in a sealed memfd (`udtf_len` its length).
    #[expect(
        clippy::too_many_arguments,
        reason = "the task message's fields, each from the call site"
    )]
    pub(crate) fn start_task(
        &mut self,
        id: u64,
        eval_type: i32,
        key_count: usize,
        arity: usize,
        max_rows: usize,
        conf: &BTreeMap<String, String>,
        udtf: Option<&Value>,
    ) -> Result<(), KrishivError> {
        let mut header = json!({
            "t": "task",
            "udf": id,
            "eval_type": eval_type,
            "key_count": key_count,
            "arity": arity,
            "max_rows": max_rows,
            "conf": conf,
        });
        // A UDTF call's part goes in a sealed memfd: its declared struct and `analyze`'s pickled result have
        // no bound a control message could keep.
        let Some(udtf) = udtf else {
            return self.send_message(&header, &[]);
        };
        let bytes = serde_json::to_vec(udtf)
            .map_err(|e| self.server_failure(&format!("cannot encode a UDTF call: {e}")))?;
        self.frame_memory = reserve(self.charge.as_ref(), bytes.len())?;
        let file = wire::sealed_memfd("krishiv-udtf-call", &bytes)
            .map_err(|e| self.server_failure(&format!("cannot pass a UDTF call: {e}")))?;
        if let Some(map) = header.as_object_mut() {
            map.insert("udtf_len".to_owned(), json!(bytes.len()));
        }
        self.send_message(&header, &[file.as_fd()])
    }

    /// Runs loaded UDTF payload `id`'s static `analyze` (wire `analyze`) over `input` (`udtf.rs`
    /// `analyze_input`, passed in a sealed memfd) and returns its result: the JSON the worker wrote into the
    /// memfd of its `analyzed` answer, at most `max` bytes. A Python failure, or a result over `max`, is
    /// `TABLE_VALUED_FUNCTION_FAILED_TO_ANALYZE_IN_PYTHON`, a Python failure with Spark's message: the
    /// traceback's text after its last `PySparkValueError:` (`UserDefinedPythonFunction.scala`
    /// `receiveFromPython`, v4.2.0). The worker stays usable either way.
    pub(crate) fn analyze(
        &mut self,
        id: u64,
        input: &RecordBatch,
        max: u64,
    ) -> Result<Value, KrishivError> {
        refuse_variant(input)?;
        let (file, len) = write_input(input)
            .map_err(|e| self.server_failure(&format!("cannot pass an analyze call: {e}")))?;
        let header = json!({"t": "analyze", "udf": id, "len": len, "max": max});
        let mut reply = self.exchange(&header, &file)?;
        match reply.kind() {
            "analyzed" => {}
            "error" if reply.str_field("kind") == "python" => {
                return Err(TableValuedFunctionFailedToAnalyzeInPython {
                    msg: analyze_message(reply.str_field("message")),
                }
                .into());
            }
            "error" => return Err(self.python_error(&reply)),
            other => {
                return Err(self.protocol(&format!("unexpected answer {other:?} to analyze")));
            }
        }
        let (Some(len), Some(fd), true) = (
            reply.u64_field("len"),
            reply.fds.pop(),
            reply.fds.is_empty(),
        ) else {
            return Err(
                self.protocol("an analyze answer without exactly one descriptor and a length")
            );
        };
        if len > max {
            // The worker refuses to send this; it answered in step all the same.
            return Err(TableValuedFunctionFailedToAnalyzeInPython {
                msg: format!("the analyze result of {len} bytes is over the limit of {max} bytes"),
            }
            .into());
        }
        let bytes =
            wire::read_untrusted(fd, len, max).map_err(|e| self.protocol(&e.to_string()))?;
        serde_json::from_slice(bytes.as_slice())
            .map_err(|e| self.protocol(&format!("an analyze result that is not JSON: {e}")))
    }

    /// Runs `step` of loaded data source `source` (wire `source`) over `blob` and the JSON `request`, both in a
    /// sealed memfd, and returns the answer's two parts, at most `max` bytes in all. A Python failure is
    /// `PYTHON_DATA_SOURCE_ERROR` when the worker names the action that failed (`create` and `plan`), else
    /// `PYTHON_EXCEPTION`; a read over its limit is `KRISHIV_PYTHON_DATA_SOURCE_LIMIT`. The worker stays usable.
    pub(crate) fn source_step(
        &mut self,
        source: &Registered,
        step: &str,
        blob: &[u8],
        request: &Value,
        max: u64,
    ) -> Result<StepAnswer, KrishivError> {
        let text = request.to_string();
        let file = wire::memfd("krishiv-udf-source")
            .and_then(|mut file| {
                file.write_all(blob)?;
                file.write_all(text.as_bytes())?;
                wire::seal(&file)?;
                Ok(file)
            })
            .map_err(|e| self.server_failure(&format!("cannot pass a data source: {e}")))?;
        let header = json!({
            "t": "source", "step": step, "udf": source.id, "blob": blob.len(), "len": text.len(),
        });
        let over = |bytes: String| {
            KrishivError::from(KrishivPythonDataSourceLimit {
                source: source.name.clone(),
                bytes,
                limit: max.to_string(),
            })
        };
        // An instance or a reader over its bound, as the step's failure.
        let too_large = |held: u64, max: u64| {
            let (action, what) = if step == "create" {
                ("create", "instance")
            } else {
                ("generate", "read partitions")
            };
            KrishivError::from(PythonDataSourceError {
                action: action.to_owned(),
                r#type: what.to_owned(),
                msg: format!(
                    "the pickled result takes {held} bytes, over the server's bound of {max} bytes"
                ),
            })
        };
        let mut reply = self.exchange(&header, &file)?;
        match reply.kind() {
            "sourced" => {}
            "error" if step == "read" && reply.str_field("kind") == "limit" => {
                return Err(match reply.str_field("message").parse::<u64>() {
                    Ok(bytes) => over(bytes.to_string()),
                    Err(_) => self.protocol("a data source limit without its bytes"),
                });
            }
            "error"
                if reply.str_field("kind") == "python" && !reply.str_field("action").is_empty() =>
            {
                return Err(PythonDataSourceError {
                    action: reply.str_field("action").to_owned(),
                    r#type: reply.str_field("type").to_owned(),
                    msg: reply.str_field("message").to_owned(),
                }
                .into());
            }
            "error" => return Err(self.python_error(&reply)),
            other => {
                return Err(self.protocol(&format!("unexpected answer {other:?} to a data source")));
            }
        }
        let (Some(blob_len), Some(len), Some(fd), true) = (
            reply.u64_field("blob"),
            reply.u64_field("len"),
            reply.fds.pop(),
            reply.fds.is_empty(),
        ) else {
            return Err(self
                .protocol("a data source answer without exactly one descriptor and its lengths"));
        };
        let total = blob_len.saturating_add(len);
        if step == "read" {
            if len != 0 {
                return Err(self.protocol("a read's answer with JSON"));
            }
            if total > max {
                return Err(over(total.to_string()));
            }
        } else {
            if len > MAX_STEP_JSON {
                return Err(too_large(len, MAX_STEP_JSON));
            }
            if total > max {
                return Err(too_large(total, max));
            }
        }
        let bytes =
            wire::read_untrusted(fd, total, max).map_err(|e| self.protocol(&e.to_string()))?;
        let split = usize::try_from(blob_len).map_err(|e| self.protocol(&e.to_string()))?;
        let json = StepJson::parse(step, bytes.as_slice().get(split..).unwrap_or_default())
            .map_err(|e| self.protocol(&e))?;
        Ok(StepAnswer {
            blob: bytes.slice_with_length(0, split),
            json,
        })
    }

    /// The next message of a running task: a request for a frame, a result batch (checked against
    /// `schema`, at most `max_result` bytes), or the end. A Python error ends the task with the worker in
    /// step (it is reused); anything else leaves it unusable.
    pub(crate) fn task_event(
        &mut self,
        schema: &SchemaRef,
        check: Option<&SchemaCheck>,
        max_result: u64,
    ) -> Result<TaskEvent, KrishivError> {
        let mut msg = match wire::recv(self.control.as_fd()) {
            Ok(Some(msg)) => msg,
            Ok(None) => return Err(self.exited("while it ran a UDF")),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {
                return Err(self.exited("while it ran a UDF"));
            }
            Err(e) => return Err(self.protocol(&e.to_string())),
        };
        self.frame_memory = None;
        match msg.kind() {
            "want" | "done" if !msg.fds.is_empty() => {
                Err(self.protocol("a task message with a descriptor"))
            }
            "want" => Ok(TaskEvent::Want),
            "done" => Ok(TaskEvent::Done),
            "result" => {
                let (Some(len), Some(fd), true) =
                    (msg.u64_field("len"), msg.fds.pop(), msg.fds.is_empty())
                else {
                    return Err(
                        self.protocol("a result without exactly one descriptor and a length")
                    );
                };
                // The task stops at a refused result, so the worker is out of step: never reused.
                let held = self
                    .reserve_result(len, max_result)
                    .inspect_err(|_| self.healthy = false)?;
                let bytes = wire::read_untrusted(fd, len, max_result)
                    .map_err(|e| self.protocol(&e.to_string()))?;
                decode_checked(bytes, schema, check)
                    .map(|batch| TaskEvent::Result(batch, held))
                    .inspect_err(|_| self.healthy = false)
            }
            "error" => Err(self.python_error(&msg)),
            other => Err(self.protocol(&format!("unexpected message {other:?} in a task"))),
        }
    }

    /// Sends `frame`, the answer to a [`TaskEvent::Want`].
    pub(crate) fn send_frame(
        &mut self,
        frame: &Frame,
        takes_variant: bool,
    ) -> Result<(), KrishivError> {
        match frame {
            Frame::Batch { side, batch } => {
                if !takes_variant {
                    refuse_variant(batch)?;
                }
                // Without its frame the task cannot go on: the worker is not reused.
                self.frame_memory = reserve(self.charge.as_ref(), batch_bytes(batch))
                    .inspect_err(|_| self.healthy = false)?;
                let (file, len) = write_input(batch)
                    .map_err(|e| self.server_failure(&format!("cannot pass a frame: {e}")))?;
                self.send_message(
                    &json!({"t": "frame", "side": side, "len": len}),
                    &[file.as_fd()],
                )
            }
            Frame::EndGroup => self.send_message(&json!({"t": "end_group"}), &[]),
            Frame::End => self.send_message(&json!({"t": "end"}), &[]),
        }
    }

    /// The task stopped mid-way (its operator went away): the worker waits for a frame that never comes, so
    /// it is killed and not reused.
    pub(crate) fn abandon(&mut self) {
        self.healthy = false;
        self.kill();
    }

    fn send_message(
        &mut self,
        header: &Value,
        fds: &[std::os::fd::BorrowedFd<'_>],
    ) -> Result<(), KrishivError> {
        wire::send(self.control.as_fd(), header, fds).map_err(|e| {
            if e.kind() == std::io::ErrorKind::BrokenPipe {
                self.exited("while it was sent work")
            } else {
                self.server_failure(&e.to_string())
            }
        })
    }

    /// Sends `header` with `file` attached and waits for the answer.
    fn exchange(&mut self, header: &Value, file: &File) -> Result<Message, KrishivError> {
        if let Err(e) = wire::send(self.control.as_fd(), header, &[file.as_fd()]) {
            return Err(if e.kind() == std::io::ErrorKind::BrokenPipe {
                self.exited("while it was sent work")
            } else {
                self.server_failure(&e.to_string())
            });
        }
        match wire::recv(self.control.as_fd()) {
            Ok(Some(msg)) => Ok(msg),
            Ok(None) => Err(self.exited("while it ran a UDF")),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {
                Err(self.exited("while it ran a UDF"))
            }
            Err(e) => Err(self.protocol(&e.to_string())),
        }
    }

    /// `PYTHON_EXCEPTION` from an `error` message: a Python error the worker reported.
    fn python_error(&mut self, msg: &Message) -> KrishivError {
        if msg.str_field("kind") == "spark" {
            if let Some(e) = spark_error(msg.str_field("message")) {
                return e;
            }
            return self.protocol(&format!(
                "the worker reported an unknown Spark error: {}",
                msg.str_field("message")
            ));
        }
        if msg.str_field("kind") != "python" {
            return self.protocol(&format!(
                "the worker reported: {}",
                msg.str_field("message")
            ));
        }
        PythonException {
            msg: "An exception was thrown from the Python worker".to_owned(),
            traceback: msg.str_field("message").to_owned(),
        }
        .into()
    }

    /// The worker broke the task protocol as `what` says (a `want` after `end`): it is killed and not reused.
    pub(crate) fn broke(&mut self, what: &str) -> KrishivError {
        self.protocol(what)
    }

    /// The worker broke the protocol (code in it wrote to its control socket, or sent a result it then
    /// changed): `KRISHIV_PYTHON_WORKER_EXITED`, since it is killed and not reused. Not `INTERNAL_ERROR`, which
    /// would read as an engine bug when user code caused it.
    fn protocol(&mut self, what: &str) -> KrishivError {
        self.healthy = false;
        self.kill();
        KrishivPythonWorkerExited {
            reason: format!("it broke the worker protocol: {what}"),
        }
        .into()
    }

    /// The server could not talk to the worker (a memfd or socket call failed on the server's side):
    /// `INTERNAL_ERROR`; the worker is killed and not reused.
    fn server_failure(&mut self, what: &str) -> KrishivError {
        self.healthy = false;
        self.kill();
        InternalError {
            message: format!("Python UDF worker {}: {what}", self.pid.as_raw_nonzero()),
        }
        .into()
    }

    /// The worker is gone (end of stream on its control socket): the error says how it ended.
    fn exited(&mut self, when: &str) -> KrishivError {
        self.healthy = false;
        // It may be closing its socket and still running: make sure it is gone before it is waited for.
        self.kill();
        let status = self.child.wait();
        // The process is gone, but its last output may still be in the pipe: let the stderr thread read it
        // to end of file first (bounded, in case something else still holds the pipe).
        if let Some(done) = self.stderr_done.take() {
            let _ = done.recv_timeout(Duration::from_secs(1));
        }
        let tail = self.stderr_tail();
        // Only the trampoline exits with the reserved status, and only before the worker greets the server:
        // after that (or without the sandbox) the same code is the UDF's own `os._exit(125)`.
        if self.sandboxed
            && !self.greeted
            && let Ok(status) = status
            && status.code() == Some(i32::from(EXIT_SANDBOX_FAILED))
        {
            let reason = if tail.is_empty() {
                "the trampoline could not enter the sandbox".to_owned()
            } else {
                tail
            };
            // A Connect client reads the reason redacted, so the server's log is where it can be read.
            tracing::warn!(
                pid = self.pid.as_raw_nonzero().get(),
                "a Python UDF worker could not run sandboxed: {reason}"
            );
            return KrishivError::from(&SandboxError::Unavailable { reason });
        }
        let how = status.map_or_else(|e| format!("cannot wait for it: {e}"), describe);
        let mut reason = format!("it ended {when} ({how})");
        if !tail.is_empty() {
            reason.push_str("; its last output: ");
            reason.push_str(&tail);
        }
        KrishivPythonWorkerExited { reason }.into()
    }

    fn stderr_tail(&self) -> String {
        self.stderr
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .trim()
            .to_owned()
    }

    /// Sends `SIGKILL` through the pidfd (the worker may already be gone, or reaped: then nothing happens).
    pub(crate) fn kill(&self) {
        kill_via(&self.pidfd);
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Closing the control socket ends an idle worker; a busy one is killed. Either way it is reaped here.
        // Signals go through the pidfd, so one sent after this (a late cancel) reaches no other process.
        self.kill();
        let _ = self.child.wait();
    }
}

/// Spark's message of a failed `analyze`: the worker's traceback text after its last `PySparkValueError:`
/// (Java's `split(...).last` drops trailing empty parts), trimmed.
pub(crate) fn analyze_message(traceback: &str) -> String {
    traceback
        .split("PySparkValueError:")
        .filter(|part| !part.is_empty())
        .last()
        .unwrap_or_default()
        .trim()
        .to_owned()
}

/// Sends `SIGKILL` to the process of `pidfd`; after that process exited (or was reaped) the call fails
/// harmlessly, since a pidfd never names a reused pid.
pub(crate) fn kill_via(pidfd: &OwnedFd) {
    let _ = rustix::process::pidfd_send_signal(pidfd, Signal::KILL);
}

fn describe(status: ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exit code {code}"),
        (None, Some(signal)) => format!("signal {signal}"),
        (None, None) => status.to_string(),
    }
}

/// Logs a worker's standard error and keeps its last [`STDERR_TAIL`] bytes, on a thread of its own that ends
/// when the worker does. The receiver disconnects when the thread has read to end of file.
fn drain_stderr(
    mut pipe: impl Read + Send + 'static,
    pid: Pid,
    tail: Arc<Mutex<String>>,
) -> Option<std::sync::mpsc::Receiver<()>> {
    let (done, finished) = std::sync::mpsc::channel::<()>();
    let spawned = std::thread::Builder::new()
        .name("krishiv-udf-stderr".to_owned())
        .spawn(move || {
            let _done = done;
            let mut buf = [0_u8; 4096];
            loop {
                let n = match pipe.read(&mut buf) {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                let text = String::from_utf8_lossy(buf.get(..n).unwrap_or_default());
                tracing::debug!(
                    pid = pid.as_raw_nonzero().get(),
                    output = %text.trim_end(),
                    "Python UDF worker output"
                );
                let mut kept = tail.lock().unwrap_or_else(PoisonError::into_inner);
                kept.push_str(&text);
                if kept.len() > STDERR_TAIL {
                    let mut cut = kept.len() - STDERR_TAIL;
                    while !kept.is_char_boundary(cut) {
                        cut += 1;
                    }
                    kept.drain(..cut);
                }
            }
        });
    match spawned {
        Ok(_) => Some(finished),
        Err(e) => {
            tracing::warn!("cannot start the thread that reads a Python UDF worker's output: {e}");
            None
        }
    }
}

/// The bytes `batch` takes in a memfd, near enough to reserve them before it is written: its rows' own buffers,
/// not the larger ones they may be slices of.
fn batch_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|c| {
            c.to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| c.get_array_memory_size())
        })
        .fold(0, usize::saturating_add)
}

/// [`krishiv_exec::python_eval::refuse_variant_input`] for each column of `args`.
fn refuse_variant(args: &RecordBatch) -> Result<(), KrishivError> {
    for field in args.schema().fields() {
        krishiv_exec::python_eval::refuse_variant_input(field.data_type())?;
    }
    Ok(())
}

/// `args` as an Arrow IPC stream in a sealed memfd, and its length.
fn write_input(args: &RecordBatch) -> std::io::Result<(File, u64)> {
    let file = wire::memfd("krishiv-udf-input")?;
    {
        let mut writer = StreamWriter::try_new(BufWriter::new(&file), &args.schema())
            .map_err(std::io::Error::other)?;
        writer.write(args).map_err(std::io::Error::other)?;
        writer.finish().map_err(std::io::Error::other)?;
        let mut inner = writer.into_inner().map_err(std::io::Error::other)?;
        std::io::Write::flush(&mut inner)?;
    }
    let len = file.metadata()?.len();
    wire::seal(&file)?;
    Ok((file, len))
}

/// Decodes a worker's result stream as the pool does: the framing checked first ([`check_frames`]), then
/// arrow-ipc's validating decoder, then one column of `return_type`, one batch and `rows` rows. Every failure
/// is `PYTHON_EXCEPTION` naming what was wrong. Public for the `udf_result_ipc` fuzz target only, so hidden
/// from the documentation; not a supported interface.
///
/// The decoder slices the column's buffers out of `bytes` rather than copying them (review 2026-11-13 n1):
/// the pool reads a result into one 64-byte-aligned buffer ([`wire::read_untrusted`]), so it is copied once,
/// from the memfd. A buffer arrow-ipc finds misaligned (only from a caller that passes unaligned bytes) is
/// copied into an aligned one.
///
/// # Errors
/// Anything but a well-formed, uncompressed stream of that shape.
#[doc(hidden)]
pub fn decode_result(
    bytes: impl Into<Buffer>,
    return_type: &DataType,
    rows: usize,
) -> Result<ArrayRef, KrishivError> {
    let batch = decode_stream(bytes.into(), std::slice::from_ref(return_type))?;
    if batch.num_rows() != rows {
        return Err(invalid(format!(
            "{} rows, expected {rows}",
            batch.num_rows()
        )));
    }
    Ok(Arc::clone(batch.column(0)))
}

/// A relation task's result batch, decoded as [`decode_result`] decodes a scalar result: framing checked,
/// arrow-ipc's validating decoder, one batch, and a column of each of `schema`'s types, in order. The batch
/// gets `schema` (its names and nullability; a null in a non-nullable column is refused). Public for the
/// `udf_result_ipc` fuzz target only, so hidden from the documentation; not a supported interface.
///
/// # Errors
/// Anything but a well-formed, uncompressed stream of one batch of that schema's types.
#[doc(hidden)]
pub fn decode_batch(
    bytes: impl Into<Buffer>,
    schema: &SchemaRef,
) -> Result<RecordBatch, KrishivError> {
    decode_checked(bytes.into(), schema, None)
}

/// [`decode_batch`], the stream's schema first passed through Spark's map-kind check when the session turned
/// it on (`ARROW_TYPE_MISMATCH` before the stricter checks).
fn decode_checked(
    bytes: Buffer,
    schema: &SchemaRef,
    check: Option<&SchemaCheck>,
) -> Result<RecordBatch, KrishivError> {
    if let Some(check) = check
        && let Some(actual) = stream_schema(bytes.as_slice())?
    {
        check.check(&actual)?;
    }
    let types: Vec<DataType> = schema
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    let batch = decode_stream(bytes, &types)?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), batch.columns().to_vec(), &options)
        .map_err(|e| invalid(format!("a result unlike the declared schema: {e}")))
}

/// `PYTHON_EXCEPTION` for a result the server refuses.
fn invalid(detail: String) -> KrishivError {
    PythonException {
        msg: "The Python worker returned an invalid result".to_owned(),
        traceback: detail,
    }
    .into()
}

/// The one batch of the stream in `bytes`, whose columns have `types`: the schema checked from the first
/// message's header before any batch is decoded (review 2026-11-14 m5).
/// The schema the stream in `bytes` starts with (its framing checked first); `None` for an empty stream.
fn stream_schema(bytes: &[u8]) -> Result<Option<Schema>, KrishivError> {
    let first = check_frames(bytes).map_err(invalid)?;
    let Some(header) = bytes.get(8..first) else {
        return Ok(None);
    };
    let message = arrow_ipc::root_as_message(header)
        .map_err(|e| invalid(format!("an invalid message header: {e}")))?;
    let Some(schema) = message.header_as_schema() else {
        return Err(invalid(
            "the stream does not start with a schema".to_owned(),
        ));
    };
    arrow_ipc::convert::try_fb_to_schema(schema)
        .map(Some)
        .map_err(|e| invalid(format!("an unreadable schema: {e}")))
}

fn decode_stream(bytes: Buffer, types: &[DataType]) -> Result<RecordBatch, KrishivError> {
    let mut one = None;
    decode_each(bytes, types, |batch| match one.replace(batch) {
        None => Ok(()),
        Some(_) => Err(invalid("more than one batch".to_owned())),
    })?;
    one.ok_or_else(|| invalid("no batch".to_owned()))
}

/// A data source read's batches, decoded as [`decode_batch`] decodes one: any number, each given `schema`.
/// Batches without columns hold no bytes per row, so `max_rows_without_columns` bounds their rows in all. Public
/// for the `udf_result_ipc` fuzz target only, so hidden from the documentation; not a supported interface.
///
/// # Errors
/// Anything but a well-formed, uncompressed stream of batches of that schema's types, within that bound.
#[doc(hidden)]
pub fn decode_batches(
    bytes: impl Into<Buffer>,
    schema: &SchemaRef,
    max_rows_without_columns: u64,
) -> Result<Vec<RecordBatch>, KrishivError> {
    let types: Vec<DataType> = schema
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    let mut batches = Vec::new();
    let mut rows = 0_u64;
    decode_each(bytes.into(), &types, |batch| {
        if types.is_empty() {
            rows = rows.saturating_add(batch.num_rows() as u64);
            if rows > max_rows_without_columns {
                return Err(invalid(format!(
                    "over {max_rows_without_columns} rows without columns"
                )));
            }
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(schema),
            batch.columns().to_vec(),
            &options,
        )
        .map_err(|e| invalid(format!("a result unlike the declared schema: {e}")))?;
        batches.push(batch);
        Ok(())
    })?;
    Ok(batches)
}

/// Gives `each` every batch of the stream in `bytes`, whose columns have `types`.
fn decode_each(
    mut bytes: Buffer,
    types: &[DataType],
    mut each: impl FnMut(RecordBatch) -> Result<(), KrishivError>,
) -> Result<(), KrishivError> {
    if let Some(schema) = stream_schema(bytes.as_slice())? {
        if schema.fields().len() != types.len() {
            return Err(invalid(format!(
                "{} columns, expected {}",
                schema.fields().len(),
                if types.len() == 1 {
                    "one".to_owned()
                } else {
                    types.len().to_string()
                }
            )));
        }
        for (field, expected) in schema.fields().iter().zip(types) {
            if field.data_type() != expected {
                return Err(invalid(format!(
                    "a column of type {}, expected {expected}",
                    field.data_type()
                )));
            }
        }
    }
    let mut decoder = StreamDecoder::new();
    // `check_frames` saw a whole stream, so the decoder sees every message whole and keeps body slices.
    while !bytes.is_empty() {
        let decoded = decoder
            .decode(&mut bytes)
            .map_err(|e| invalid(format!("unreadable Arrow stream: {e}")))?;
        if let Some(decoded) = decoded {
            each(decoded)?;
        }
    }
    decoder
        .finish()
        .map_err(|e| invalid(format!("unreadable Arrow stream: {e}")))
}

/// Walks the stream's messages before arrow-ipc decodes them: each has the continuation marker and a
/// verified flatbuffer header (`root_as_message`), is a schema, record batch or dictionary batch, has a body
/// inside the stream, and, for a batch, no compression and buffers inside its body.
///
/// Compression is refused because arrow-ipc 60 allocates a compressed buffer's declared uncompressed length
/// before reading it: a worker could declare 2^45 bytes in a 16 KiB stream and abort the server (review
/// 2026-11-13 M1). The server never asks for a compressed result, and the worker writes without compression.
///
/// Returns where the first message's header ends (it starts at byte 8), so the schema can be checked before
/// any batch is decoded; 0 for an empty stream.
fn check_frames(bytes: &[u8]) -> Result<usize, String> {
    const CONTINUATION: u32 = 0xFFFF_FFFF;
    let word = |at: usize| -> Option<u32> {
        Some(u32::from_le_bytes(
            bytes.get(at..at.checked_add(4)?)?.try_into().ok()?,
        ))
    };
    let mut at = 0_usize;
    let mut first = None;
    while at < bytes.len() {
        if word(at) != Some(CONTINUATION) {
            return Err(format!("no continuation marker at byte {at}"));
        }
        let len = word(at + 4).ok_or_else(|| format!("a truncated message at byte {at}"))?;
        at += 8;
        if len == 0 {
            // End of stream: nothing may follow.
            return if at == bytes.len() {
                Ok(first.unwrap_or(0))
            } else {
                Err(format!(
                    "{} bytes after the end of the stream",
                    bytes.len() - at
                ))
            };
        }
        let len = usize::try_from(len).map_err(|e| e.to_string())?;
        let meta_end = at
            .checked_add(len)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| format!("a message header past the end at byte {at}"))?;
        let meta = bytes.get(at..meta_end).unwrap_or_default();
        let message = arrow_ipc::root_as_message(meta)
            .map_err(|e| format!("an invalid message header at byte {at}: {e}"))?;
        let body_len = usize::try_from(message.bodyLength())
            .map_err(|_| format!("a negative body length at byte {at}"))?;
        let body_end = meta_end
            .checked_add(body_len)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| format!("a message body past the end at byte {at}"))?;
        let batch = match message.header_type() {
            arrow_ipc::MessageHeader::Schema => None,
            arrow_ipc::MessageHeader::RecordBatch => message.header_as_record_batch(),
            arrow_ipc::MessageHeader::DictionaryBatch => {
                message.header_as_dictionary_batch().and_then(|d| d.data())
            }
            other => return Err(format!("an unexpected {other:?} message at byte {at}")),
        };
        if let Some(batch) = batch {
            if batch.length() < 0 {
                return Err(format!("a negative row count at byte {at}"));
            }
            if batch.compression().is_some() {
                return Err("a compressed batch (results must be uncompressed)".to_owned());
            }
            for buffer in batch.buffers().into_iter().flatten() {
                let end = u64::try_from(buffer.offset())
                    .ok()
                    .zip(u64::try_from(buffer.length()).ok())
                    .and_then(|(o, l)| o.checked_add(l));
                if end.is_none_or(|end| end > body_len as u64) {
                    return Err(format!("a buffer outside its message body at byte {at}"));
                }
            }
        }
        first.get_or_insert(meta_end);
        at = body_end;
    }
    Ok(first.unwrap_or(0))
}

/// The error Spark's JVM raises converting a 300 UDTF's row (`EvaluatePython.makeFromJava`, v4.2.0), from a
/// worker's `spark` error (`{class, parameters}`): only the classes that conversion raises; `None` for others.
fn spark_error(text: &str) -> Option<KrishivError> {
    let v: serde_json::Value = serde_json::from_str(text).ok()?;
    let p = |k: &str| v["parameters"][k].as_str().map(str::to_owned);
    match v["class"].as_str()? {
        "STRUCT_ARRAY_LENGTH_MISMATCH" => Some(
            krishiv_common::error::StructArrayLengthMismatch {
                expected: p("expected")?,
                actual: p("actual")?,
            }
            .into(),
        ),
        "NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION" => Some(
            krishiv_common::error::NumericValueOutOfRangeWithoutSuggestion {
                rounded_value: p("roundedValue")?,
                original_value: p("originalValue")?,
                precision: p("precision")?,
                scale: p("scale")?,
            }
            .into(),
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringViewArray};
    use arrow_schema::Field;

    /// A 300 UDTF row the JVM refuses comes back as Spark's class; an unknown class is no error here.
    #[test]
    fn a_spark_error_from_the_worker_is_its_class() {
        let e = spark_error(r#"{"class":"STRUCT_ARRAY_LENGTH_MISMATCH","parameters":{"expected":"2","actual":"1"}}"#)
            .expect("known");
        assert_eq!(e.error_class(), ErrorClass::StructArrayLengthMismatch);
        assert!(
            e.to_string()
                .contains("2 fields are required while 1 values are provided"),
            "{e}"
        );
        assert!(spark_error(r#"{"class":"NOPE","parameters":{}}"#).is_none());
        assert!(spark_error("not json").is_none());
    }
    use arrow_schema::Schema;
    use krishiv_common::error::ErrorClass;

    fn stream(batches: &[RecordBatch]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut w = StreamWriter::try_new(&mut out, &batches[0].schema()).expect("writer");
        for b in batches {
            w.write(b).expect("write");
        }
        w.finish().expect("finish");
        drop(w);
        out
    }

    fn longs(values: Vec<i64>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("_0", DataType::Int64, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).expect("batch")
    }

    #[test]
    fn a_valid_result_decodes() {
        let col = decode_result(stream(&[longs(vec![1, 2])]), &DataType::Int64, 2).expect("ok");
        assert_eq!(col.len(), 2);
    }

    #[test]
    fn a_result_is_decoded_without_a_copy() {
        // Review 2026-11-13 n1: the column's values are a slice of the buffer the result was read into.
        let bytes = stream(&[longs((0..1024).collect())]);
        let mut aligned = arrow_buffer::MutableBuffer::new(bytes.len());
        aligned.extend_from_slice(&bytes);
        let buffer = Buffer::from(aligned);
        let start = buffer.as_ptr().addr();
        let range = start..start + buffer.len();
        let col = decode_result(buffer, &DataType::Int64, 1024).expect("ok");
        let data = col.to_data();
        let values = data.buffers()[0].as_ptr().addr();
        assert!(range.contains(&values), "the values were copied");
    }

    #[test]
    fn an_empty_stream_has_no_batch() {
        let schema_only = {
            let batch = longs(vec![]);
            let mut out = Vec::new();
            let mut w = StreamWriter::try_new(&mut out, &batch.schema()).expect("writer");
            w.finish().expect("finish");
            drop(w);
            out
        };
        let err = decode_result(schema_only, &DataType::Int64, 0).expect_err("no batch");
        assert!(err.to_string().contains("no batch"), "{err}");
        let err = decode_result(Vec::<u8>::new(), &DataType::Int64, 0).expect_err("nothing");
        assert!(err.to_string().contains("no batch"), "{err}");
    }

    #[test]
    fn wrong_results_are_refused() {
        let class = |r: Result<ArrayRef, KrishivError>| r.expect_err("refused").error_class();
        assert_eq!(
            class(decode_result(
                stream(&[longs(vec![1])]),
                &DataType::Utf8View,
                1
            )),
            ErrorClass::PythonException
        );
        assert!(decode_result(stream(&[longs(vec![1])]), &DataType::Int64, 2).is_err());
        assert!(
            decode_result(
                stream(&[longs(vec![1]), longs(vec![2])]),
                &DataType::Int64,
                1
            )
            .is_err()
        );
        assert!(decode_result(b"garbage".to_vec(), &DataType::Int64, 1).is_err());
        let two = RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("b", Arc::new(StringViewArray::from(vec!["x"])) as ArrayRef),
        ])
        .expect("batch");
        assert!(decode_result(stream(&[two]), &DataType::Int64, 1).is_err());
    }

    #[test]
    fn a_task_result_gets_the_declared_schema_and_is_checked_against_it() {
        let declared: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "total",
            DataType::Int64,
            true,
        )]));
        let batch = decode_batch(stream(&[longs(vec![1, 2])]), &declared).expect("ok");
        assert_eq!(
            batch.schema(),
            declared,
            "the declared names, not the worker's"
        );
        assert_eq!(batch.num_rows(), 2);
        let strings: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)]));
        let err = decode_batch(stream(&[longs(vec![1])]), &strings).expect_err("another type");
        assert_eq!(err.error_class(), ErrorClass::PythonException);
        assert!(err.to_string().contains("expected Utf8View"), "{err}");
        let two: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let err = decode_batch(stream(&[longs(vec![1])]), &two).expect_err("one column");
        assert!(err.to_string().contains("1 columns, expected 2"), "{err}");
        let not_null: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let nulls = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("_0", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![None, Some(1)]))],
        )
        .expect("batch");
        assert!(decode_batch(stream(&[nulls]), &not_null).is_err());
    }

    /// An LZ4 stream whose first compressed buffer declares `declared` uncompressed bytes.
    fn compressed(declared: u64) -> Vec<u8> {
        use arrow_ipc::CompressionType;
        use arrow_ipc::writer::IpcWriteOptions;
        let batch = longs((0..2048).collect());
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::LZ4_FRAME))
            .expect("lz4");
        let mut out = Vec::new();
        let mut w =
            StreamWriter::try_new_with_options(&mut out, &batch.schema(), options).expect("writer");
        w.write(&batch).expect("write");
        w.finish().expect("finish");
        drop(w);
        // The batch message's body starts after its header; its first non-empty compressed buffer begins with
        // the 8-byte uncompressed length. Patch every occurrence of the true length (2048 * 8).
        let true_len = (2048_u64 * 8).to_le_bytes();
        let mut patched = 0;
        for i in 0..out.len().saturating_sub(8) {
            if out[i..i + 8] == true_len {
                out[i..i + 8].copy_from_slice(&declared.to_le_bytes());
                patched += 1;
            }
        }
        assert!(patched > 0, "found the length prefix");
        out
    }

    #[test]
    fn a_compressed_result_is_refused_before_any_allocation() {
        // Review 2026-11-13 M1: arrow-ipc would allocate 2^45 bytes and abort the process.
        for declared in [2048 * 8, 1_u64 << 45, 1_u64 << 62] {
            let err =
                decode_result(compressed(declared), &DataType::Int64, 2048).expect_err("refused");
            assert_eq!(err.error_class(), ErrorClass::PythonException);
            assert!(err.to_string().contains("compressed"), "{err}");
        }
    }

    #[test]
    fn framing_errors_are_refused() {
        let good = stream(&[longs(vec![1])]);
        let first = check_frames(&good).expect("framed");
        let header = arrow_ipc::root_as_message(&good[8..first]).expect("the first header");
        assert!(header.header_as_schema().is_some());
        let batch_first = stream(&[longs(vec![1])])
            .split_off(first + usize::try_from(header.bodyLength()).expect("small"));
        let err = decode_result(batch_first, &DataType::Int64, 1).expect_err("no schema");
        assert!(
            err.to_string().contains("does not start with a schema"),
            "{err}"
        );
        let mut no_marker = good.clone();
        no_marker[0] = 0;
        assert!(
            check_frames(&no_marker)
                .unwrap_err()
                .contains("continuation")
        );
        let mut trailing = good.clone();
        trailing.extend_from_slice(&[0; 3]);
        assert!(
            check_frames(&trailing)
                .unwrap_err()
                .contains("after the end")
        );
        let mut huge_header = good.clone();
        huge_header[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(check_frames(&huge_header).is_err());
        for cut in [3, 9, good.len() - 9] {
            assert!(check_frames(&good[..cut]).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn a_truncated_stream_is_refused() {
        let mut bytes = stream(&[longs((0..1000).collect())]);
        bytes.truncate(bytes.len() / 2);
        assert!(decode_result(bytes, &DataType::Int64, 1000).is_err());
    }

    #[test]
    fn a_variant_input_is_refused_at_any_depth() {
        let variant = krishiv_types::DataType::Variant.to_arrow();
        let item = Arc::new(Field::new("item", variant.clone(), true));
        for ty in [
            variant.clone(),
            DataType::List(Arc::clone(&item)),
            DataType::Struct(vec![Field::new("v", variant, true)].into()),
        ] {
            let schema = Arc::new(Schema::new(vec![Field::new("a", ty, true)]));
            let batch = RecordBatch::new_empty(schema);
            let error = refuse_variant(&batch).expect_err("refused");
            assert_eq!(error.error_class(), ErrorClass::KrishivUnsupportedFeature);
        }
        refuse_variant(&longs(vec![1])).expect("a long passes");
    }

    #[test]
    fn input_goes_into_a_sealed_memfd() {
        let (file, len) = write_input(&longs(vec![7, 8])).expect("write");
        assert!(len > 0);
        assert!(std::os::unix::fs::FileExt::write_at(&file, b"x", 0).is_err());
    }
}
