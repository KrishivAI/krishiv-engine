// SPDX-License-Identifier: Apache-2.0
//! Krishiv's isolated Python UDF worker pool (P3-T014, PR-26b; design
//! `design/P3-T014-connect-udfs-sandbox.md` §3 in krishiv-internal).
//!
//! In server mode, Python UDFs run in **worker processes**, never in the server: each worker serves one
//! principal and one session, runs inside the OS sandbox of `krishiv-udf-sandbox` (started through the
//! server binary's hidden [`WORKER_SUBCOMMAND`]), and exchanges data with the server through memfds (wire
//! `krishiv.udf.wire.v2`, [`wire`]). The worker program is Python code embedded in this crate
//! (`python/krishiv/_udf`), so worker interpreters need `pyspark-client`, `pyarrow` and `pandas` but not the
//! `krishiv` wheel.
//!
//! - [`Pool`]: the workers, keyed by [`Owner`] and interpreter, with caps, reuse and an idle timeout.
//! - [`SessionUdfs`]: a session's registered UDFs as an executor `UdfRuntime`, for the scalar and the relation
//!   kinds (map, grouped map, cogrouped map, grouped aggregate).
//! - [`StatefulHost`]: where the code of a stateful operator runs; an embedded session implements it for its own
//!   process, on every platform.
//! - [`Interpreter`]: the administrator's interpreters, recorded at startup.
//! - [`run_trampoline_if_requested`]: the binary's dispatch of the hidden subcommand.
#![forbid(unsafe_code)]

use std::ffi::OsString;
use std::process::ExitCode;

#[cfg(target_os = "linux")]
mod artifacts;
#[cfg(target_os = "linux")]
mod calls;
#[cfg(target_os = "linux")]
mod foreach;
#[cfg(target_os = "linux")]
mod inspection;
#[cfg(target_os = "linux")]
mod interpreter;
#[cfg(target_os = "linux")]
mod memory;
#[cfg(target_os = "linux")]
mod package;
#[cfg(target_os = "linux")]
mod pool;
#[cfg(target_os = "linux")]
mod relation;
#[cfg(target_os = "linux")]
mod runtime;
#[cfg(target_os = "linux")]
mod source_read;
#[cfg(target_os = "linux")]
mod sources;
mod stateful;
#[cfg(all(target_os = "linux", feature = "streaming"))]
mod stream_adapter;
#[cfg(all(target_os = "linux", feature = "streaming"))]
mod stream_sink;
#[cfg(target_os = "linux")]
mod stream_writes;
#[cfg(target_os = "linux")]
mod streams;
#[cfg(target_os = "linux")]
mod udtf;
#[cfg(target_os = "linux")]
pub mod wire;
#[cfg(target_os = "linux")]
mod worker;

#[cfg(target_os = "linux")]
pub use artifacts::PythonArchive;
#[cfg(target_os = "linux")]
pub use foreach::{ForeachFunction, ForeachRpc, RemoteBatch, RpcFailure};
#[cfg(target_os = "linux")]
pub use interpreter::{Interpreter, choose};
#[cfg(target_os = "linux")]
pub use pool::{
    DEFAULT_ARTIFACT_LIMIT, Launcher, Owner, OwnerWorkers, Pool, PoolConfig, PoolMonitor,
    PoolSnapshot,
};
#[cfg(target_os = "linux")]
pub use runtime::{ConfSource, SessionUdfs};
#[cfg(target_os = "linux")]
pub use source_read::PartitionRead;
#[cfg(target_os = "linux")]
pub use sources::{SourceClass, SourceInstance, SourcePayload, SourceRead, SourceReadLimits};
pub use stateful::{
    LaunchTask, LaunchedTask, SchemaParser, StatefulCallSpec, StatefulHost, TaskCall, TaskPort,
    change_schema, prepare_batch, stream_callers,
};
#[cfg(all(target_os = "linux", feature = "streaming"))]
pub use stream_adapter::PythonStreamSource;
#[cfg(all(target_os = "linux", feature = "streaming"))]
pub use stream_sink::PythonStreamSink;
#[cfg(target_os = "linux")]
pub use stream_writes::{StreamCommitMessage, StreamWriteRows, StreamWriter};
#[cfg(target_os = "linux")]
pub use streams::{PythonStream, StreamBatch, StreamTrigger};
#[cfg(target_os = "linux")]
pub use worker::{PythonPayload, decode_batch, decode_result};

/// The hidden subcommand of the server's binary that runs the sandbox trampoline.
pub const WORKER_SUBCOMMAND: &str = "__udf-worker";

/// Runs the sandbox trampoline when the process was started as a UDF worker (`<binary> __udf-worker ...`)
/// and returns its exit code; `None` otherwise. A binary that hosts a [`Pool`] calls this first thing in
/// `main`, before it starts any thread or runtime: the trampoline confines the calling thread and then
/// replaces the process.
pub fn run_trampoline_if_requested() -> Option<ExitCode> {
    let mut args = std::env::args_os();
    let _program = args.next();
    if args.next().as_deref() != Some(std::ffi::OsStr::new(WORKER_SUBCOMMAND)) {
        return None;
    }
    let rest: Vec<OsString> = args.collect();
    Some(krishiv_udf_sandbox::trampoline_main(rest))
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_normal_start_is_not_the_trampoline() {
        // The test binary's arguments never start with the subcommand.
        assert!(super::run_trampoline_if_requested().is_none());
    }
}
