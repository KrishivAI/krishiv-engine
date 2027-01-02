// SPDX-License-Identifier: Apache-2.0
//! The checkpoint roots of a pipeline's streaming flows, with what the head of each checkpoint log says (ADR 0085).
//!
//! It reads the newest entry of each log and writes nothing, so it answers while no run is active and beside one that
//! is. A root that cannot be read is listed with its error, never left out: a missing row would read as "no such flow".

use std::collections::BTreeSet;

use krishiv_common::error::KrishivError;

use super::run_record::{FlowRun, RunRecord as StoredRun};
use super::{PipelineKey, lifecycle};
use crate::Session;

/// The checkpoint of one streaming flow, as the newest run that started the flow recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RootState {
    /// The flow.
    pub flow: String,
    /// The id of its streaming query.
    pub query_id: String,
    /// Where the query keeps its checkpoint.
    pub checkpoint_root: String,
    /// The newest run that recorded a start of the flow.
    pub run_id: String,
    /// Whether that start's checkpoint and every sink of it refuse an older writer.
    pub enforced: bool,
    /// The number of the newest entry in the checkpoint log; none for a log without entries, and when the log
    /// could not be listed.
    pub newest_slot: Option<u64>,
    /// The highest writer token in the log; none when no writer with a token wrote to it, and when the newest entry
    /// could not be read or holds a token above `i64::MAX`.
    pub max_token: Option<u64>,
    /// Whether the log is sealed, so that no start follows; none when that could not be read.
    pub sealed: Option<bool>,
    /// The class of the error that kept the log from being read.
    pub error_class: Option<String>,
}

/// What the newest entry of a checkpoint log says.
#[derive(Debug, Default)]
struct Head {
    newest_slot: Option<u64>,
    max_token: Option<u64>,
    sealed: Option<bool>,
    error: Option<KrishivError>,
}

impl From<KrishivError> for Head {
    fn from(error: KrishivError) -> Self {
        Self {
            error: Some(error),
            ..Self::default()
        }
    }
}

impl RootState {
    fn of(run_id: String, flow: FlowRun, head: Head) -> Self {
        Self {
            enforced: flow.is_enforced(),
            flow: flow.flow,
            query_id: flow.query_id,
            checkpoint_root: flow.checkpoint_root,
            run_id,
            newest_slot: head.newest_slot,
            max_token: head.max_token,
            sealed: head.sealed,
            error_class: head.error.map(|e| e.error_class().name().to_owned()),
        }
    }
}

/// Each flow that `runs` (oldest first) recorded, by name, with the id of the newest run that did.
fn newest_flows(runs: &[StoredRun]) -> Vec<(String, FlowRun)> {
    let mut seen = BTreeSet::new();
    let mut flows = Vec::new();
    for run in runs.iter().rev() {
        for flow in &run.flows {
            if seen.insert(flow.flow.as_str()) {
                flows.push((run.run_id.clone(), flow.clone()));
            }
        }
    }
    flows.sort_by(|a, b| a.1.flow.cmp(&b.1.flow));
    flows
}

/// The roots of the pipeline `key` names, ordered by flow.
pub(super) async fn roots(
    session: &Session,
    key: &PipelineKey,
) -> Result<Vec<RootState>, KrishivError> {
    let target = lifecycle::resolve(session, key).await?;
    let store = &session.state.runtime.catalog_store;
    let flows = store.pipelines(|catalog| newest_flows(catalog.runs_of(&target.id)));
    let heads = heads(session, &flows).await?;
    let rows = flows.into_iter().zip(heads);
    Ok(rows
        .map(|((run_id, flow), head)| RootState::of(run_id, flow, head))
        .collect())
}

/// One head per flow, in the order of `flows`.
#[cfg(feature = "streaming")]
async fn heads(session: &Session, flows: &[(String, FlowRun)]) -> Result<Vec<Head>, KrishivError> {
    let env = session.query_env();
    let mut logs = Vec::with_capacity(flows.len());
    for (_, flow) in flows {
        let root = &flow.checkpoint_root;
        logs.push((root.clone(), log::open(session, root, &env).await));
    }
    let io = session.state.runtime.executor().io_handle();
    log::heads(io, logs, log::Limits::default()).await
}

/// A build without streaming cannot read a checkpoint log; the catalog's part is still told.
#[cfg(not(feature = "streaming"))]
#[expect(
    clippy::unused_async,
    reason = "the signature of the build with streaming"
)]
async fn heads(_session: &Session, flows: &[(String, FlowRun)]) -> Result<Vec<Head>, KrishivError> {
    let unread = |_| Head::from(super::unsupported("reading a streaming checkpoint"));
    Ok(flows.iter().map(unread).collect())
}

#[cfg(feature = "streaming")]
mod log {
    use std::collections::BTreeMap;
    use std::sync::OnceLock;
    use std::time::{Duration, Instant};

    use futures::StreamExt as _;
    use futures::future::{Either, select};
    use krishiv_common::error::{
        KrishivError, KrishivPipelineCheckpointTimeout, KrishivPipelineWriterInvalidTokenTooLarge,
    };
    use krishiv_exec::TokioClock;
    use krishiv_memory::Clock as _;
    use krishiv_sql::StatementClass;
    use krishiv_stream::checkpoint_root::CheckpointRoot;
    use krishiv_stream::log_entry::EntryKind;
    use krishiv_stream::log_view::LogView;
    use krishiv_stream::{CheckpointLog, WriterId};

    use super::Head;
    use crate::access::{authorize_checked, physical, still_physical};
    use crate::pipelines::writer::MAX_TOKEN;
    use crate::session::QueryEnv;
    use crate::{Privilege, Session};

    /// Reads from different stores that wait at the same time.
    const AT_ONCE: usize = 8;

    /// How long the logs may take.
    #[derive(Debug, Clone, Copy)]
    pub(super) struct Limits {
        /// One log.
        pub(super) each: Duration,
        /// All of them, below the 30 s the admin API gives a request: the rows that were read are still told.
        pub(super) all: Duration,
    }

    impl Default for Limits {
        fn default() -> Self {
            Self {
                each: Duration::from_secs(10),
                all: Duration::from_secs(25),
            }
        }
    }

    /// The head of each log, in order. Dropping the future stops the reads.
    pub(super) async fn heads(
        io: &tokio::runtime::Handle,
        logs: Vec<(String, Result<CheckpointLog, KrishivError>)>,
        limits: Limits,
    ) -> Result<Vec<Head>, KrishivError> {
        let end = TokioClock.now() + limits.all;
        let read = async move {
            futures::stream::iter(logs)
                .map(|(root, log)| async move {
                    match log {
                        Ok(log) => head_by(&log, root, end, limits.each).await,
                        Err(e) => Head::from(e),
                    }
                })
                .buffered(AT_ONCE)
                .collect()
                .await
        };
        // The set aborts its task when it is dropped.
        let mut task = tokio::task::JoinSet::new();
        task.spawn_on(read, io);
        match task.join_next().await {
            Some(Ok(heads)) => Ok(heads),
            Some(Err(e)) => Err(crate::partitions::internal(format!(
                "reading the checkpoint logs did not end: {e}"
            ))),
            None => Ok(Vec::new()),
        }
    }

    /// The head of the log at `root`, or an error once it took longer than `each` or `end` has come, with the newest
    /// slot when that was found before. A log whose turn comes after `end` is not asked at all.
    async fn head_by(log: &CheckpointLog, root: String, end: Instant, each: Duration) -> Head {
        let started = TokioClock.now();
        let until = end.min(started + each);
        let found = OnceLock::new();
        if started < until {
            let late = match TokioClock.sleep_until(until) {
                Ok(late) => late,
                Err(e) => return KrishivError::from(e).into(),
            };
            if let Either::Left((head, _)) = select(Box::pin(head(log, &found)), late).await {
                return head;
            }
        }
        let error = KrishivPipelineCheckpointTimeout {
            path: root,
            limit: format!("{:?}", until.saturating_duration_since(started)),
        };
        Head {
            newest_slot: found.get().copied(),
            ..KrishivError::from(error).into()
        }
    }

    /// The checkpoint log at `root`, for reading.
    ///
    /// The caller may see the pipeline, which says nothing of the place: the policy is asked whether it may read
    /// there, with the links of the path resolved.
    pub(super) async fn open(
        session: &Session,
        root: &str,
        env: &QueryEnv,
    ) -> Result<CheckpointLog, KrishivError> {
        let (privilege, class) = (Privilege::Select, StatementClass::Read);
        let at = session.locate_write_text(root, &BTreeMap::new(), env)?;
        let checked = physical(session, at, privilege, class)?;
        authorize_checked(session, &checked, &[privilege], class).await?;
        still_physical(session, &checked, privilege, class)?;
        let store = session.state.io.object_store(&checked.at.store)?;
        let root = CheckpointRoot::new(store, checked.at.path);
        // The writer's id is only in what a log writes, and nothing is written here.
        Ok(CheckpointLog::new(root, WriterId::random()))
    }

    /// What the newest entry of `log` says; a failure is part of the answer. `found` gets the number of that entry
    /// before it is read.
    async fn head(log: &CheckpointLog, found: &OnceLock<u64>) -> Head {
        let mut view = match newest(log).await {
            Ok(view) => view,
            Err(e) => return e.into(),
        };
        let newest_slot = view.head_slot();
        if let Some(slot) = newest_slot {
            found.get_or_init(|| slot);
        }
        let read = match log.read_next(&mut view).await {
            Ok(_) => view.head_entry().map_err(KrishivError::from),
            Err(e) => Err(e),
        };
        let read = read.and_then(|entry| {
            let token = entry.as_ref().and_then(|(_, e)| e.header.max_token);
            match token.filter(|token| *token > MAX_TOKEN) {
                Some(token) => Err(KrishivPipelineWriterInvalidTokenTooLarge {
                    token: token.to_string(),
                    max: MAX_TOKEN.to_string(),
                }
                .into()),
                None => Ok(entry),
            }
        });
        match read {
            Ok(entry) => Head {
                newest_slot,
                max_token: entry.and_then(|(_, entry)| entry.header.max_token),
                sealed: Some(entry.is_some_and(|(_, entry)| entry.kind == EntryKind::Sealed)),
                error: None,
            },
            Err(e) => Head {
                newest_slot,
                ..e.into()
            },
        }
    }

    /// The log's entries from its hint on, or all of them when the hint leads to none.
    async fn newest(log: &CheckpointLog) -> Result<LogView, KrishivError> {
        let hint = log.hint().await?;
        let mut slots = log.slots(hint).await?;
        if slots.is_empty() && hint.is_some() {
            slots = log.slots(None).await?;
        }
        Ok(LogView::new(slots, hint))
    }
}

#[cfg(test)]
#[path = "roots_tests.rs"]
mod tests;
