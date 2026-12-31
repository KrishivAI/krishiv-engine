// SPDX-License-Identifier: Apache-2.0
//! The messages that are not about running a task: the greeting, cancelling,
//! the end of a query, and fetching user code.

use krishiv_types::stream::QueryId;

use super::error::{self, RemoteError};
use super::parts::{Digest, read_digest, read_query, require, some, write_query};
use super::secret::{OpaqueBytes, Token};
use super::{Supported, TaskError, proto};

/// What a node does in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum NodeRole {
    /// Plans queries and hands out tasks.
    Coordinator,
    /// Runs tasks.
    Worker,
    /// Compacts streaming state.
    Compactor,
}

/// Kind 1: who connects, and what it can read. Every protocol version reads
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hello {
    /// The node, from 1.
    pub node_id: u64,
    /// Its name, for people.
    pub node_name: String,
    /// What it does.
    pub role: NodeRole,
    /// The protocol versions that it reads.
    pub reads: Supported,
    /// The epoch of the plans that it reads.
    pub plan_epoch: u32,
    /// The plan features that it knows; sorted, each once.
    pub plan_features: Vec<String>,
}

/// Kind 2: the answer to [`Hello`].
#[derive(Debug, Clone)]
pub enum HelloReply {
    /// The node may join.
    Accepted {
        /// The version of the messages that belong to no query.
        active_protocol: u32,
    },
    /// The node may not join.
    Refused(Box<RemoteError>),
}

/// One attempt of one task of a stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AttemptKey {
    /// The attempt of the stage.
    pub stage_attempt: u32,
    /// The partition.
    pub partition: u32,
    /// The attempt of the task.
    pub attempt: u64,
}

/// What a [`CancelTasks`] stops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelScope {
    /// Every task of the query.
    Query,
    /// Every task of one stage.
    Stage(u32),
    /// Single attempts of one stage. An empty list stops nothing.
    Attempts {
        /// The stage.
        stage: u32,
        /// The attempts.
        attempts: Vec<AttemptKey>,
    },
}

/// Kind 6: stop tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelTasks {
    /// The query.
    pub query: QueryId,
    /// Which of its tasks.
    pub scope: CancelScope,
}

/// Why a query is released.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ReleaseReason {
    /// It ended well.
    Finished,
    /// It failed.
    Failed,
    /// Someone stopped it.
    Cancelled,
    /// Its result was not fetched for too long.
    Idle,
}

/// Kind 7: a worker may forget the query and delete its files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReleaseQuery {
    /// The query.
    pub query: QueryId,
    /// Why.
    pub reason: ReleaseReason,
}

/// Kind 9: asks for the bytes of a function or an artifact.
#[derive(Debug, Clone)]
pub struct FetchUdf {
    /// The query that needs it.
    pub query: QueryId,
    /// What is asked for.
    pub digest: Digest,
    /// From which byte on.
    pub offset: u64,
    /// The token of the query's `RunStage`.
    pub fetch_token: Token,
}

/// Kind 10: one piece of the answer to [`FetchUdf`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdfChunk {
    /// The size of the whole.
    pub total: u64,
    /// Where this piece begins.
    pub offset: u64,
    /// The piece; never empty.
    pub data: OpaqueBytes,
}

pub(super) fn write_hello(hello: &Hello) -> proto::Hello {
    proto::Hello {
        node_id: hello.node_id,
        node_name: hello.node_name.clone(),
        role: match hello.role {
            NodeRole::Coordinator => proto::NodeRole::Coordinator,
            NodeRole::Worker => proto::NodeRole::Worker,
            NodeRole::Compactor => proto::NodeRole::Compactor,
        }
        .into(),
        min_protocol: hello.reads.min,
        max_protocol: hello.reads.max,
        plan_epoch: hello.plan_epoch,
        plan_features: hello.plan_features.clone(),
    }
}

fn role(role: i32) -> Result<NodeRole, TaskError> {
    match proto::NodeRole::try_from(role) {
        Ok(proto::NodeRole::Coordinator) => Ok(NodeRole::Coordinator),
        Ok(proto::NodeRole::Worker) => Ok(NodeRole::Worker),
        Ok(proto::NodeRole::Compactor) => Ok(NodeRole::Compactor),
        Ok(proto::NodeRole::Unspecified) | Err(_) => Err(TaskError::corrupt(format!(
            "the role {role} of the node is not known"
        ))),
    }
}

pub(super) fn check_hello(hello: &proto::Hello) -> Result<(), TaskError> {
    require(hello.node_id != 0, "the node id is 0")?;
    require(!hello.node_name.is_empty(), "the node has no name")?;
    role(hello.role)?;
    require(
        0 < hello.min_protocol && hello.min_protocol <= hello.max_protocol,
        "the node reads no protocol version",
    )?;
    require(
        hello.plan_features.is_sorted_by(|a, b| a < b),
        "the plan features are not sorted, or one is there twice",
    )
}

pub(super) fn read_hello(hello: proto::Hello) -> Result<Hello, TaskError> {
    Ok(Hello {
        node_id: hello.node_id,
        node_name: hello.node_name,
        role: role(hello.role)?,
        reads: Supported {
            min: hello.min_protocol,
            max: hello.max_protocol,
        },
        plan_epoch: hello.plan_epoch,
        plan_features: hello.plan_features,
    })
}

pub(super) fn write_reply(reply: &HelloReply) -> proto::HelloReply {
    use proto::hello_reply::Answer;
    proto::HelloReply {
        answer: Some(match reply {
            HelloReply::Accepted { active_protocol } => Answer::ActiveProtocol(*active_protocol),
            HelloReply::Refused(refusal) => Answer::Refused(Box::new(error::write(refusal))),
        }),
    }
}

pub(super) fn check_reply(reply: &proto::HelloReply) -> Result<(), TaskError> {
    use proto::hello_reply::Answer;
    match some(reply.answer.as_ref(), "the answer to Hello")? {
        Answer::ActiveProtocol(version) => {
            require(*version != 0, "the active protocol version is 0")
        }
        Answer::Refused(refusal) => error::check(refusal),
    }
}

pub(super) fn read_reply(reply: proto::HelloReply) -> Result<HelloReply, TaskError> {
    use proto::hello_reply::Answer;
    Ok(match some(reply.answer, "the answer to Hello")? {
        Answer::ActiveProtocol(active_protocol) => HelloReply::Accepted { active_protocol },
        Answer::Refused(refusal) => HelloReply::Refused(Box::new(error::read(*refusal)?)),
    })
}

pub(super) fn write_cancel(cancel: &CancelTasks) -> proto::CancelTasks {
    proto::CancelTasks {
        query_id: write_query(cancel.query),
        stage: match &cancel.scope {
            CancelScope::Query => None,
            CancelScope::Stage(stage) => Some(proto::CancelStage {
                stage: *stage,
                attempts: None,
            }),
            CancelScope::Attempts { stage, attempts } => Some(proto::CancelStage {
                stage: *stage,
                attempts: Some(proto::Attempts {
                    attempts: attempts
                        .iter()
                        .map(|a| proto::AttemptKey {
                            stage_attempt: a.stage_attempt,
                            partition: a.partition,
                            attempt: a.attempt,
                        })
                        .collect(),
                }),
            }),
        },
    }
}

pub(super) fn check_cancel(cancel: &proto::CancelTasks) -> Result<(), TaskError> {
    read_query(&cancel.query_id).map(drop)
}

pub(super) fn read_cancel(cancel: proto::CancelTasks) -> Result<CancelTasks, TaskError> {
    Ok(CancelTasks {
        query: read_query(&cancel.query_id)?,
        scope: match cancel.stage {
            None => CancelScope::Query,
            Some(proto::CancelStage {
                stage,
                attempts: None,
            }) => CancelScope::Stage(stage),
            Some(proto::CancelStage {
                stage,
                attempts: Some(list),
            }) => CancelScope::Attempts {
                stage,
                attempts: list
                    .attempts
                    .into_iter()
                    .map(|a| AttemptKey {
                        stage_attempt: a.stage_attempt,
                        partition: a.partition,
                        attempt: a.attempt,
                    })
                    .collect(),
            },
        },
    })
}

pub(super) fn write_release(release: ReleaseQuery) -> proto::ReleaseQuery {
    use proto::release_query::Reason;
    proto::ReleaseQuery {
        query_id: write_query(release.query),
        reason: match release.reason {
            ReleaseReason::Finished => Reason::Finished,
            ReleaseReason::Failed => Reason::Failed,
            ReleaseReason::Cancelled => Reason::Cancelled,
            ReleaseReason::Idle => Reason::Idle,
        }
        .into(),
    }
}

fn reason(reason: i32) -> Result<ReleaseReason, TaskError> {
    use proto::release_query::Reason;
    match Reason::try_from(reason) {
        Ok(Reason::Finished) => Ok(ReleaseReason::Finished),
        Ok(Reason::Failed) => Ok(ReleaseReason::Failed),
        Ok(Reason::Cancelled) => Ok(ReleaseReason::Cancelled),
        Ok(Reason::Idle) => Ok(ReleaseReason::Idle),
        Ok(Reason::Unspecified) | Err(_) => Err(TaskError::corrupt(format!(
            "the reason {reason} for releasing a query is not known"
        ))),
    }
}

pub(super) fn check_release(release: &proto::ReleaseQuery) -> Result<(), TaskError> {
    read_query(&release.query_id)?;
    reason(release.reason).map(drop)
}

pub(super) fn read_release(release: &proto::ReleaseQuery) -> Result<ReleaseQuery, TaskError> {
    Ok(ReleaseQuery {
        query: read_query(&release.query_id)?,
        reason: reason(release.reason)?,
    })
}

pub(super) fn write_fetch(fetch: &FetchUdf) -> proto::FetchUdf {
    proto::FetchUdf {
        query_id: write_query(fetch.query),
        digest: fetch.digest.to_vec(),
        offset: fetch.offset,
        fetch_token: fetch.fetch_token.write(),
    }
}

pub(super) fn check_fetch(fetch: &proto::FetchUdf) -> Result<(), TaskError> {
    read_fetch(fetch).map(drop)
}

pub(super) fn read_fetch(fetch: &proto::FetchUdf) -> Result<FetchUdf, TaskError> {
    Ok(FetchUdf {
        query: read_query(&fetch.query_id)?,
        digest: read_digest(&fetch.digest, "the asked code")?,
        offset: fetch.offset,
        fetch_token: Token::read(&fetch.fetch_token, "the fetch token")?,
    })
}

pub(super) fn write_chunk(chunk: &UdfChunk) -> proto::UdfChunk {
    proto::UdfChunk {
        total: chunk.total,
        offset: chunk.offset,
        data: chunk.data.0.clone(),
    }
}

pub(super) fn check_chunk(chunk: &proto::UdfChunk) -> Result<(), TaskError> {
    require(!chunk.data.is_empty(), "a piece of user code is empty")?;
    let end = u64::try_from(chunk.data.len())
        .ok()
        .and_then(|length| chunk.offset.checked_add(length));
    require(
        end.is_some_and(|end| end <= chunk.total),
        "a piece of user code goes past its end",
    )
}

pub(super) fn read_chunk(chunk: proto::UdfChunk) -> UdfChunk {
    UdfChunk {
        total: chunk.total,
        offset: chunk.offset,
        data: OpaqueBytes(chunk.data),
    }
}
