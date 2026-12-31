// SPDX-License-Identifier: Apache-2.0
//! The kinds of envelopes: their numbers, their names, and which protocol
//! versions a reader takes for each. A number is never used again.

use super::Supported;

/// The first message on a connection.
pub const HELLO: u32 = 1;
/// The answer to [`HELLO`].
pub const HELLO_REPLY: u32 = 2;
/// What all tasks of a stage share.
pub const RUN_STAGE: u32 = 3;
/// A batch of tasks of one stage.
pub const RUN_TASKS: u32 = 4;
/// How tasks ended.
pub const TASK_REPORTS: u32 = 5;
/// Stops tasks.
pub const CANCEL_TASKS: u32 = 6;
/// The end of a query on a worker.
pub const RELEASE_QUERY: u32 = 7;
/// Asks for user code.
pub const FETCH_UDF: u32 = 9;
/// A piece of user code.
pub const UDF_CHUNK: u32 = 10;
/// An error as an answer.
pub const ERROR: u32 = 11;
/// Stored: the active protocol version.
pub const CLUSTER_VERSION: u32 = 100;
/// Stored: the first record of a leader.
pub const TERM_START: u32 = 102;
/// Stored: where the cluster comes from.
pub const CLUSTER_ORIGIN: u32 = 103;
/// Where the inputs of a stage are.
pub const STAGE_INPUTS: u32 = 200;
/// The answer to [`TASK_REPORTS`].
pub const REPORTS_ACK: u32 = 201;

/// The kinds of the records that are stored in the coordinator's log. A
/// connection refuses them, and the log refuses every other kind.
pub const STORED_KINDS: std::ops::RangeInclusive<u32> = 100..=199;

/// Every kind that this release knows, in the order of the numbers.
pub const KINDS: &[u32] = &[
    HELLO,
    HELLO_REPLY,
    RUN_STAGE,
    RUN_TASKS,
    TASK_REPORTS,
    CANCEL_TASKS,
    RELEASE_QUERY,
    FETCH_UDF,
    UDF_CHUNK,
    ERROR,
    CLUSTER_VERSION,
    TERM_START,
    CLUSTER_ORIGIN,
    STAGE_INPUTS,
    REPORTS_ACK,
];

/// The name of a kind, for traces and logs; `None` for one that this release
/// does not know.
#[must_use]
pub const fn kind_name(kind: u32) -> Option<&'static str> {
    Some(match kind {
        HELLO => "Hello",
        HELLO_REPLY => "HelloReply",
        RUN_STAGE => "RunStage",
        RUN_TASKS => "RunTasks",
        TASK_REPORTS => "TaskReports",
        CANCEL_TASKS => "CancelTasks",
        RELEASE_QUERY => "ReleaseQuery",
        FETCH_UDF => "FetchUdf",
        UDF_CHUNK => "UdfChunk",
        ERROR => "Error",
        CLUSTER_VERSION => "ClusterVersion",
        TERM_START => "TermStart",
        CLUSTER_ORIGIN => "ClusterOrigin",
        STAGE_INPUTS => "StageInputs",
        REPORTS_ACK => "ReportsAck",
        _ => return None,
    })
}

/// Whether the kind is always written in protocol 1, so that two nodes
/// without a common version can still say so.
#[must_use]
pub const fn is_frozen(kind: u32) -> bool {
    matches!(kind, HELLO | HELLO_REPLY | ERROR)
}

/// Whether the kind is a message that this release can read from a
/// connection.
#[must_use]
pub const fn is_message(kind: u32) -> bool {
    kind_name(kind).is_some() && !is_stored(kind)
}

/// Whether the kind belongs in the coordinator's log.
#[must_use]
pub const fn is_stored(kind: u32) -> bool {
    *STORED_KINDS.start() <= kind && kind <= *STORED_KINDS.end()
}

/// The protocol versions in which a build that reads `supported` takes the
/// kind: only 1 for the frozen ones, and never 1 for the other messages,
/// which begin with protocol 2. A kind that is not known is measured against
/// the build's own range.
#[must_use]
pub const fn versions_of(kind: u32, supported: Supported) -> Supported {
    if is_frozen(kind) {
        Supported { min: 1, max: 1 }
    } else if is_message(kind) && supported.min < 2 && supported.max >= 2 {
        Supported {
            min: 2,
            max: supported.max,
        }
    } else {
        supported
    }
}
