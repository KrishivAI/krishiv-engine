// SPDX-License-Identifier: Apache-2.0
//! The control messages. Every call is one [`Envelope`] each way: the
//! protocol number, the features the receiver must know, the leader's term
//! and the kind say how to read the body, so an old peer refuses a message it
//! would misread instead of guessing.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use prost::Message;
use tonic::transport::Channel;
use tonic::{Request, Status};

use crate::version;

#[expect(
    unreachable_pub,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::clone_on_ref_ptr,
    reason = "derived from generated code"
)]
mod grpc {
    include!("node.v1.grpc.rs");
}
pub(crate) use grpc::node_client::NodeClient;
pub(crate) use grpc::node_server::{Node, NodeServer};

/// The largest control message either side accepts.
pub(crate) const MAX_MESSAGE: usize = 64 << 20;
/// How long a control call may take.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// The feature that a [`Submit`] with a target needs: an older leader would run it as a plain query.
pub const WRITES: &str = "writes";

/// The features this process knows: those of version 2 and those of its build, comma-separated in `KRISHIV_PROTO_FEATURES`
/// at build time.
pub fn features() -> impl Iterator<Item = &'static str> {
    let own = (version::own() >= 2).then_some(WRITES);
    option_env!("KRISHIV_PROTO_FEATURES")
        .unwrap_or("")
        .split(',')
        .filter(|f| !f.is_empty())
        .chain(own)
}

/// What a body holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum Kind {
    /// No body: an acknowledgement.
    Ack = 0,
    /// [`Register`], answered by [`Registered`].
    Register = 1,
    /// [`Heartbeat`], answered by [`HeartbeatReply`].
    Heartbeat = 2,
    /// [`RunStage`].
    RunStage = 3,
    /// [`RunTasks`].
    RunTasks = 4,
    /// [`TaskReports`].
    TaskReports = 5,
    /// [`HeldOutputs`].
    HeldOutputs = 18,
    /// [`ReleaseQuery`].
    ReleaseQuery = 7,
    /// [`CancelTasks`].
    CancelTasks = 8,
    /// [`Submit`], answered by [`Submitted`].
    Submit = 9,
    /// A call to the metadata store and its answer (`store_net`).
    Store = 20,
}

/// The outer message of every call and reply.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Envelope {
    /// The version it is written in (see [`version`]).
    #[prost(uint32, tag = "1")]
    pub protocol: u32,
    /// What the body holds.
    #[prost(enumeration = "Kind", tag = "2")]
    pub kind: i32,
    /// Features the receiver must know to read the body.
    #[prost(string, repeated, tag = "3")]
    pub required_features: Vec<String>,
    /// The leader's term, as far as the sender knows it.
    #[prost(uint64, tag = "4")]
    pub term: u64,
    /// The W3C trace context of the query, or empty.
    #[prost(string, tag = "5")]
    pub traceparent: String,
    /// The encoded body.
    #[prost(bytes = "vec", tag = "6")]
    pub body: Vec<u8>,
}

impl Envelope {
    /// `body` as a message of `kind` from this build.
    #[must_use]
    pub fn new(kind: Kind, term: u64, body: &impl Message) -> Self {
        Self {
            protocol: version::active(),
            kind: kind.into(),
            required_features: Vec::new(),
            term,
            traceparent: String::new(),
            body: body.encode_to_vec(),
        }
    }

    /// An empty reply.
    #[must_use]
    pub fn ack(term: u64) -> Self {
        Self::new(Kind::Ack, term, &())
    }

    /// This message as the answer to one of `version`.
    #[must_use]
    pub fn answering(mut self, version: u32) -> Self {
        self.protocol = version::answer(version);
        self
    }

    /// Refuses a message of a version this process does not read, one that
    /// needs a feature this build does not know, and one of a term older than
    /// `known`.
    ///
    /// # Errors
    /// `FAILED_PRECONDITION`, beginning with the class of the refusal.
    pub fn check(&self, known: u64) -> Result<(), Status> {
        version::readable("a control message", self.protocol)
            .map_err(Status::failed_precondition)?;
        for f in &self.required_features {
            if !features().any(|known| known == f) {
                let why = format!("required feature {f} is not known");
                return Err(Status::failed_precondition(version::refused(
                    version::FEATURE,
                    &why,
                )));
            }
        }
        if self.term < known {
            let why = format!("term {} is older than {known}", self.term);
            return Err(Status::failed_precondition(version::refused(
                version::STALE_TERM,
                &why,
            )));
        }
        Ok(())
    }

    /// The body as `M`.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` when it is not one.
    pub fn open<M: Message + Default>(&self) -> Result<M, Status> {
        M::decode(self.body.as_slice())
            .map_err(|e| Status::invalid_argument(format!("message kind {}: {e}", self.kind)))
    }
}

/// The highest leader term this process has seen.
#[derive(Debug, Default)]
pub struct Term(AtomicU64);

impl Term {
    /// The highest term seen so far.
    pub fn known(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    /// Checks `envelope` against the term and takes its term if newer.
    ///
    /// # Errors
    /// As [`Envelope::check`].
    pub fn admit(&self, envelope: &Envelope) -> Result<(), Status> {
        // The maximum decides, so two racing messages cannot lower the term.
        let before = self.known();
        envelope.check(before)?;
        let seen = self.0.fetch_max(envelope.term, Ordering::AcqRel);
        envelope.check(seen)
    }
}

/// Sends `envelope` to the node behind `channel` and returns its reply.
///
/// # Errors
/// The status of the call, or of a reply this build cannot read.
pub async fn call(channel: Channel, envelope: Envelope) -> Result<Envelope, Status> {
    let mut client = NodeClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE);
    let mut request = Request::new(envelope);
    request.set_timeout(CALL_TIMEOUT);
    let reply = client.call(request).await?.into_inner();
    reply.check(0)?;
    Ok(reply)
}

/// A worker offers itself to the leader.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Register {
    /// Where its control and Flight calls are served, `host:port`.
    #[prost(string, tag = "1")]
    pub address: String,
    /// How many tasks it runs at once.
    #[prost(uint32, tag = "2")]
    pub slots: u32,
    /// Distinguishes two processes that had the same address.
    #[prost(uint64, tag = "3")]
    pub incarnation: u64,
    /// The id a leader of an earlier term gave it, or 0.
    #[prost(uint64, tag = "4")]
    pub worker: u64,
    /// The worker's own version; 0 is a worker from before the field.
    #[prost(uint32, tag = "5")]
    pub version: u32,
}

/// The leader's answer to [`Register`].
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Registered {
    /// The worker's id with this leader.
    #[prost(uint64, tag = "1")]
    pub worker: u64,
    /// The queries that go on; the worker drops what it has of any other.
    #[prost(uint64, repeated, tag = "2")]
    pub keep: Vec<u64>,
}

/// What a worker still has of the queries a new leader goes on with.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct HeldOutputs {
    /// Its id.
    #[prost(uint64, tag = "1")]
    pub worker: u64,
    /// Its incarnation.
    #[prost(uint64, tag = "2")]
    pub incarnation: u64,
    /// One entry per query.
    #[prost(message, repeated, tag = "3")]
    pub queries: Vec<HeldQuery>,
}

/// What a worker has of one query.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct HeldQuery {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The committed outputs.
    #[prost(message, repeated, tag = "2")]
    pub outputs: Vec<HeldTask>,
    /// The task attempts that run.
    #[prost(message, repeated, tag = "3")]
    pub running: Vec<HeldTask>,
}

/// A task attempt that runs at a worker or whose output it holds.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct HeldTask {
    /// The stage.
    #[prost(uint32, tag = "1")]
    pub stage: u32,
    /// The attempt of the stage.
    #[prost(uint32, tag = "2")]
    pub stage_attempt: u32,
    /// The partition.
    #[prost(uint32, tag = "3")]
    pub partition: u32,
    /// The attempt.
    #[prost(uint32, tag = "4")]
    pub attempt: u32,
}

/// A worker is alive.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Heartbeat {
    /// Its id.
    #[prost(uint64, tag = "1")]
    pub worker: u64,
    /// The incarnation it registered with.
    #[prost(uint64, tag = "2")]
    pub incarnation: u64,
    /// What its tasks read from each worker since the last heartbeat. For the search for slow workers only: what a
    /// lost heartbeat carried is not sent again.
    #[prost(message, repeated, tag = "3")]
    pub reads: Vec<PeerRead>,
}

/// Rows that came from one worker.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct PeerRead {
    /// The worker that served them.
    #[prost(uint64, tag = "1")]
    pub worker: u64,
    /// The bytes.
    #[prost(uint64, tag = "2")]
    pub bytes: u64,
    /// The nanoseconds the readers waited for them, all streams together.
    #[prost(uint64, tag = "3")]
    pub nanos: u64,
}

/// The leader's answer to [`Heartbeat`].
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct HeartbeatReply {
    /// Whether the leader still knows the worker; if not, it registers again.
    #[prost(bool, tag = "1")]
    pub known: bool,
}

/// A stage a worker is about to get tasks of, sent once per stage attempt.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RunStage {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The stage in it.
    #[prost(uint32, tag = "2")]
    pub stage: u32,
    /// The attempt of the stage.
    #[prost(uint32, tag = "3")]
    pub stage_attempt: u32,
    /// The stage's fragment, as plan-codec bytes.
    #[prost(bytes = "vec", tag = "4")]
    pub plan: Vec<u8>,
    /// A task descriptor holding the query's settings and the filters of the
    /// stages before.
    #[prost(bytes = "vec", tag = "5")]
    pub settings: Vec<u8>,
    /// Where the stage's inputs are.
    #[prost(message, repeated, tag = "6")]
    pub locations: Vec<Locations>,
    /// The workers those locations name.
    #[prost(message, repeated, tag = "7")]
    pub peers: Vec<Peer>,
    /// Which of its rows move over streams while the stages at both ends run; none for a stage that runs alone.
    #[prost(message, optional, tag = "8")]
    pub pipes: Option<StagePipes>,
}

/// The pipelined exchanges of a stage in one start of its group.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct StagePipes {
    /// Which start of the group this is.
    #[prost(uint32, tag = "1")]
    pub generation: u32,
    /// The buffer of one pair of tasks in bytes, the same for the whole group.
    #[prost(uint64, tag = "2")]
    pub pair: u64,
    /// The exchanges its tasks read from streams.
    #[prost(uint64, repeated, tag = "3")]
    pub inputs: Vec<u64>,
    /// The worker of each task that reads its output, by partition; empty when the output is kept as usual.
    #[prost(uint64, repeated, tag = "4")]
    pub targets: Vec<u64>,
}

/// The committed map outputs of one exchange.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Locations {
    /// The exchange.
    #[prost(uint64, tag = "1")]
    pub exchange: u64,
    /// One entry per map partition.
    #[prost(message, repeated, tag = "3")]
    pub maps: Vec<MapLocation>,
}

/// Which attempt of a map partition was committed, and where.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct MapLocation {
    /// The map partition.
    #[prost(uint32, tag = "1")]
    pub map: u32,
    /// The committed attempt.
    #[prost(uint32, tag = "2")]
    pub attempt: u32,
    /// The worker that holds it.
    #[prost(uint64, tag = "3")]
    pub worker: u64,
    /// The attempt of the stage that wrote it: maps of one exchange differ
    /// after some of them were lost and ran again.
    #[prost(uint32, tag = "4")]
    pub stage_attempt: u32,
}

/// A worker's address.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Peer {
    /// The worker.
    #[prost(uint64, tag = "1")]
    pub worker: u64,
    /// Its `host:port`.
    #[prost(string, tag = "2")]
    pub address: String,
}

/// Tasks of one stage attempt, at most [`crate::sched::MAX_BATCH`].
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RunTasks {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The stage.
    #[prost(uint32, tag = "2")]
    pub stage: u32,
    /// The attempt of the stage.
    #[prost(uint32, tag = "3")]
    pub stage_attempt: u32,
    /// The tasks.
    #[prost(message, repeated, tag = "4")]
    pub tasks: Vec<Task>,
}

/// One attempt of a task.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Task {
    /// The partition it computes.
    #[prost(uint32, tag = "1")]
    pub partition: u32,
    /// The attempt.
    #[prost(uint32, tag = "2")]
    pub attempt: u32,
    /// Its task descriptor, without the filters and settings of the stage.
    #[prost(bytes = "vec", tag = "3")]
    pub spec: Vec<u8>,
}

/// Outcomes of task attempts.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct TaskReports {
    /// The outcomes.
    #[prost(message, repeated, tag = "2")]
    pub reports: Vec<TaskReport>,
    /// The incarnation the worker had when it ran them.
    #[prost(uint64, tag = "3")]
    pub incarnation: u64,
}

/// The outcome of one task attempt.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct TaskReport {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The stage.
    #[prost(uint32, tag = "2")]
    pub stage: u32,
    /// The attempt of the stage.
    #[prost(uint32, tag = "3")]
    pub stage_attempt: u32,
    /// The partition.
    #[prost(uint32, tag = "4")]
    pub partition: u32,
    /// The attempt this reports.
    #[prost(uint32, tag = "5")]
    pub attempt: u32,
    /// The attempt whose output the worker keeps: the first that committed,
    /// which may be an earlier one than `attempt`.
    #[prost(uint32, tag = "6")]
    pub committed: u32,
    /// The bytes its scans read.
    #[prost(uint64, tag = "7")]
    pub bytes_read: u64,
    /// The parts of runtime filters it built.
    #[prost(bytes = "vec", tag = "8")]
    pub partials: Vec<u8>,
    /// Why it failed; empty when it succeeded.
    #[prost(string, tag = "9")]
    pub error: String,
    /// The map output it could not read, when that is why it failed.
    #[prost(message, optional, tag = "10")]
    pub lost: Option<LostOutput>,
    /// Whether another attempt would fail in the same way.
    #[prost(bool, tag = "11")]
    pub last: bool,
    /// Whether a stream to or from another task broke: that task may have the reason.
    #[prost(bool, tag = "12")]
    pub broken: bool,
}

/// A map output that a task could not read.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct LostOutput {
    /// The exchange.
    #[prost(uint64, tag = "1")]
    pub exchange: u64,
    /// The stage attempt that wrote it.
    #[prost(uint32, tag = "2")]
    pub stage_attempt: u32,
    /// The worker that was asked for it.
    #[prost(uint64, tag = "3")]
    pub worker: u64,
    /// The map partition; none when nothing of that worker can be read.
    #[prost(uint32, optional, tag = "4")]
    pub map: Option<u32>,
}

/// A query is over: drop its map outputs.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct ReleaseQuery {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
}

/// Stop the running tasks of a query, or one of them.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct CancelTasks {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The only attempt to stop; it does not start either if its order is still on the way.
    #[prost(message, optional, tag = "2")]
    pub task: Option<HeldTask>,
}

/// A client's query. Its rows are read with a Flight `DoGet` of `key`.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Submit {
    /// The client's name for the query; sending it again starts nothing new.
    #[prost(string, tag = "1")]
    pub key: String,
    /// The file with the plan, in the shared directory.
    #[prost(string, tag = "2")]
    pub location: String,
    /// The SHA-256 of that file.
    #[prost(bytes = "vec", tag = "3")]
    pub digest: Vec<u8>,
    /// A task descriptor holding the query's settings.
    #[prost(bytes = "vec", tag = "4")]
    pub settings: Vec<u8>,
    /// The directory to commit the rows to, as an absolute path; empty for a query that sends its rows to the client.
    #[prost(string, tag = "5")]
    pub into: String,
}

/// The leader's answer to [`Submit`].
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct Submitted {
    /// The query's id.
    #[prost(uint64, tag = "1")]
    pub query: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_of_another_protocol_feature_or_older_term_is_refused() {
        let term = Term::default();
        let ok = Envelope::new(
            Kind::Heartbeat,
            3,
            &Heartbeat {
                worker: 7,
                incarnation: 1,
                reads: Vec::new(),
            },
        );
        term.admit(&ok).unwrap();
        assert_eq!(term.known(), 3);
        assert_eq!(ok.open::<Heartbeat>().unwrap().worker, 7);

        let old = Envelope::ack(2);
        assert!(term.admit(&old).unwrap_err().message().contains("term 2"));
        let mut other = ok.clone();
        other.protocol = version::own() + 1;
        assert!(
            term.admit(&other)
                .unwrap_err()
                .message()
                .contains(version::MISMATCH)
        );
        let mut feature = ok;
        feature.required_features.push("x14.unknown".into());
        assert!(
            term.admit(&feature)
                .unwrap_err()
                .message()
                .contains("x14.unknown")
        );
        assert_eq!(term.known(), 3);
    }
}
