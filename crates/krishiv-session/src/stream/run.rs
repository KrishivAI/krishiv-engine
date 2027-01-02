// SPDX-License-Identifier: Apache-2.0
//! Starts a lowered streaming query: its checkpoint, its settings and its query context, then the
//! thread that runs `krishiv_stream::query::run_query` (design DS-2 §3, §3.2).
//!
//! The caller has planned, authorized and lowered the query, so every refusal of the plan comes
//! before anything is created.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};

use krishiv_common::config::{
    Config, ConfigEntry, ConfigValue, PIPELINES_REQUEST_ID, STREAM_RECOVERY_MAX_ANCESTORS,
    STREAM_RECOVERY_MAX_FAILED_STARTS, STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT,
    STREAM_RECOVERY_VERIFY_STATE, STREAM_STATE_FORMAT_UPGRADE, STREAM_WRITER_SCOPE,
    STREAM_WRITER_TOKEN,
};
use krishiv_common::error::{InvalidConfValueRequirement, KrishivError};
use krishiv_exec::mv_table::SinkFence;
use krishiv_exec::{ExecConfig, QueryContext, QueryId, WorkloadClass};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{SpillConfig, SpillManager, SystemClock};
use krishiv_plan_codec::ReaderFeatures;
use krishiv_stream::checkpoint_log::CheckpointLog;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::coordinator::drive::{DriveEnd, SourceFacts};
use krishiv_stream::generation::{OnCorruptCheckpoint, VerifyDepth};
use krishiv_stream::local::LocalCancel;
use krishiv_stream::lower::LoweredQuery;
use krishiv_stream::metadata::{CheckpointMetadata, new_query_id};
use krishiv_stream::plan_check::{Matching, OnDefinitionChange};
use krishiv_stream::query::{QueryRun, Stateless, run_query};
use krishiv_stream::recovery::{
    CheckpointLocation, FallBackFacts, QueryState, StartConfig, StateFormatUpgrade, StatePlan,
    StateStart, WriterClaim, instance_budget,
};
use krishiv_stream::source_ids::PlanSources;
use krishiv_stream::trigger::StreamTrigger;
use krishiv_stream::{ReadLimit, StreamSink, WriterId};
use krishiv_types::stream::SinkId;
use object_store::local::LocalFileSystem;
use object_store::path::Path;

use super::StreamingQuery;
use super::env::{Env, Reported};
use super::registry::{Launch, NewQuery, launch};
use super::rights::Rights;
use super::scan_budget::BatchScans;
use crate::partitions::internal;
use crate::session::SessionState;
use crate::streams::DeliveryGuarantee;

/// Deletes a temporary checkpoint even when its query failed.
const FORCE_DELETE_TEMP: &str = "spark.sql.streaming.forceDeleteTempCheckpointLocation";

/// Whether a restart checks the state's schema against the checkpoint's (default `true`).
const STATE_SCHEMA_CHECK: &str = "spark.sql.streaming.stateStore.stateSchemaCheck";

/// Makes the sink on the query's thread, where a `foreachBatch` function can be told whose thread
/// it runs on ([`Launch::enter`]).
pub(super) type SinkFactory =
    Box<dyn FnOnce(&Launch, SinkRun) -> Result<Arc<dyn StreamSink>, KrishivError> + Send>;

/// The run a sink is made for, as a lake table records it.
pub(super) struct SinkRun {
    /// The query's id from its checkpoint.
    pub(super) query_id: krishiv_types::stream::QueryId,
    /// `krishiv.stream.writerToken`, the one the checkpoint compares too.
    pub(super) token: Option<u64>,
    /// `krishiv.stream.writerScope`.
    pub(super) scope: Option<String>,
}

/// Where a query keeps its checkpoint.
pub(super) enum Checkpoint {
    /// The location the user gave, already authorized: the root its files are written through,
    /// and the same place for the query's state.
    At(CheckpointRoot, CheckpointLocation),
    /// A folder of the session's scratch space, for sinks that need no location.
    Temporary,
}

/// A query ready to start.
pub(super) struct Starting {
    pub(super) name: Option<String>,
    pub(super) lowered: LoweredQuery,
    pub(super) source: SourceFacts,
    pub(super) limit: ReadLimit,
    pub(super) sink: SinkFactory,
    pub(super) guarantee: DeliveryGuarantee,
    pub(super) trigger: StreamTrigger,
    /// The plan's text, for `explain()`.
    pub(super) plan: String,
    /// The encoded physical plan, for a sink whose replay must write the same rows; empty for the others.
    pub(super) plan_identity: Vec<u8>,
    pub(super) checkpoint: Checkpoint,
    /// Its rights, checked between epochs.
    pub(super) rights: Rights,
    /// What its scans of a table may read in one micro-batch.
    pub(super) scans: Arc<BatchScans>,
    /// What progress reports say about the source and the sink.
    pub(super) reported: Reported,
}

/// A temporary checkpoint folder, removed when this is dropped. It holds the spill directory it
/// lies in, which a later process removes if this one dies.
pub(super) struct TempCheckpoint {
    dir: PathBuf,
    _spill: SpillManager,
}

impl TempCheckpoint {
    fn create(state: &SessionState, run_id: &str) -> Result<(Self, CheckpointRoot), KrishivError> {
        let spill = spill_manager(state)?;
        let dir = spill.session_dir().join("stream-checkpoints").join(run_id);
        let failed = |e: &dyn std::fmt::Display| {
            internal(format!(
                "cannot create the temporary checkpoint folder of a streaming query (set \
                 `krishiv.spill.dir` to a writable local directory): {e}"
            ))
        };
        std::fs::create_dir_all(&dir).map_err(|e| failed(&e))?;
        let temp = Self { dir, _spill: spill };
        let store = LocalFileSystem::new_with_prefix(&temp.dir).map_err(|e| failed(&e))?;
        let root = CheckpointRoot::new(Arc::new(store), Path::default());
        Ok((temp, root))
    }
}

impl Drop for TempCheckpoint {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.dir) {
            tracing::warn!(
                dir = %self.dir.display(),
                "cannot remove the temporary checkpoint of a streaming query: {e}"
            );
        }
    }
}

/// The runtime's spill directory, opened if no query has needed it yet.
fn spill_manager(state: &SessionState) -> Result<SpillManager, KrishivError> {
    let mut slot = state
        .runtime
        .spill
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(manager) = slot.as_ref() {
        return Ok(manager.clone());
    }
    let config = SpillConfig::from_config(&state.runtime.config);
    let manager = SpillManager::open(&config).map_err(|e| {
        internal(format!(
            "cannot set up the spill directory (set `krishiv.spill.dir` to a writable local \
             directory): {e}"
        ))
    })?;
    *slot = Some(manager.clone());
    Ok(manager)
}

/// The recovery settings of a query started through the Spark API: unset, `onCorruptCheckpoint`
/// is `fail` and the two limits are off, as Spark behaves.
fn start_config(config: &Config, started_at_ms: i64) -> StartConfig {
    let count = |entry: &ConfigEntry| {
        config
            .get(entry)
            .and_then(ConfigValue::as_int)
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0)
    };
    let on_corrupt_checkpoint = match config
        .get(&STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT)
        .and_then(ConfigValue::as_str)
    {
        Some("previous") => OnCorruptCheckpoint::Previous,
        _ => OnCorruptCheckpoint::Fail,
    };
    StartConfig {
        on_corrupt_checkpoint,
        verify_state: match config
            .get(&STREAM_RECOVERY_VERIFY_STATE)
            .and_then(ConfigValue::as_str)
        {
            Some("full") => VerifyDepth::Full,
            _ => VerifyDepth::Structure,
        },
        max_failed_starts: count(&STREAM_RECOVERY_MAX_FAILED_STARTS),
        max_ancestors: count(&STREAM_RECOVERY_MAX_ANCESTORS),
        // S0 §5.4 step 3a: destructive source hooks are held back exactly under `previous`.
        destructive_hold_back: on_corrupt_checkpoint == OnCorruptCheckpoint::Previous,
        state_format_version: 1,
        state_backends: Vec::new(),
        key_group_hash: 1,
        key_groups: KEY_GROUPS,
        plan_features: ReaderFeatures::all(),
        // The query has one source, and the API has no source names yet.
        sources: PlanSources::Unnamed(1),
        txn_ids: Vec::new(),
        started_at_ms,
        claim: writer_claim(config),
    }
}

/// The writer the session's settings name for the query's checkpoint location. The scope is not
/// part of it: only the sink's table needs one ([`writer_scope`]).
fn writer_claim(config: &Config) -> WriterClaim {
    WriterClaim {
        token: config
            .get(&STREAM_WRITER_TOKEN)
            .and_then(ConfigValue::as_int)
            .and_then(|n| u64::try_from(n).ok()),
        update_id: config
            .get(&PIPELINES_REQUEST_ID)
            .and_then(ConfigValue::as_str)
            .map(ToOwned::to_owned),
        state_format_upgrade: config
            .get(&STREAM_STATE_FORMAT_UPGRADE)
            .and_then(ConfigValue::as_str)
            .map(|choice| match choice {
                "allow" => StateFormatUpgrade::Allow,
                _ => StateFormatUpgrade::Refuse,
            }),
        ..WriterClaim::default()
    }
}

/// `krishiv.stream.writerScope`, refused when no sink could record it.
fn writer_scope(config: &Config) -> Result<Option<String>, KrishivError> {
    let Some(scope) = config
        .get(&STREAM_WRITER_SCOPE)
        .and_then(ConfigValue::as_str)
    else {
        return Ok(None);
    };
    if SinkFence::is_scope(scope) {
        return Ok(Some(scope.to_owned()));
    }
    Err(InvalidConfValueRequirement {
        conf_value: scope.to_owned(),
        conf_name: STREAM_WRITER_SCOPE.key.to_owned(),
        conf_requirement: "The scope must be 1 to 128 letters, digits, `_` or `-`.".to_owned(),
    }
    .into())
}

/// Starts a query and returns once its source and sink are open.
///
/// # Errors
/// What stopped the start, as it is: a checkpoint that does not fit, a source or sink that does
/// not open, a limit on active queries.
pub(super) async fn start(
    state: &SessionState,
    starting: Starting,
) -> Result<StreamingQuery, KrishivError> {
    let Starting {
        name,
        lowered,
        source,
        limit,
        sink,
        guarantee,
        trigger,
        plan,
        plan_identity,
        checkpoint,
        rights,
        scans,
        reported,
    } = starting;
    let config = state.conf.snapshot();
    let settings: BTreeMap<String, String> = state.conf.explicit_entries().into_iter().collect();
    // Before the checkpoint is touched; the run checks it again.
    trigger.check_at_start(&settings)?;
    let scope = writer_scope(&config)?;
    lowered.check_at_start(&settings)?;
    let started_at_ms = crate::system::now_ms();
    let run_id = new_query_id().to_string();
    let executor = Arc::clone(state.runtime.executor());

    let (temp, root, location) = match checkpoint {
        Checkpoint::At(root, location) => (None, root, Some(location)),
        Checkpoint::Temporary => {
            let (temp, root) = TempCheckpoint::create(state, &run_id)?;
            // No location: a query that cannot be restarted keeps its state in memory.
            (Some(temp), root, None)
        }
    };
    // The checkpoint knows the query's id: a restart from it is the same query.
    let log = CheckpointLog::new(root.clone(), WriterId::random());
    let new = CheckpointMetadata {
        query_id: new_query_id(),
        created_at_ms: started_at_ms,
    };
    let metadata = executor
        .io_handle()
        .spawn(async move { log.open_metadata(new).await })
        .await
        .map_err(|e| internal(format!("reading a checkpoint's metadata did not end: {e}")))??;

    scans.name(&metadata.query_id.to_string());

    let query_id = QueryId(state.runtime.next_index());
    let pool = state
        .memory
        .child(&format!("stream-query-{}", query_id.0), None);
    let query = QueryContext::new(
        query_id,
        WorkloadClass::Interactive,
        ExecConfig::from_config(&state.conf.effective()),
        Arc::clone(&pool),
    );
    let force_delete = state
        .conf
        .value(FORCE_DELETE_TEMP)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let mut start = start_config(&config, started_at_ms);
    let operators = lowered.stateful();
    let (parallelism, state_start) = if operators.is_empty() {
        let parallelism = u32::try_from(executor.parallelism()).unwrap_or(u32::MAX);
        (parallelism, None)
    } else {
        // After the metadata is written: the state store opens a directory that exists.
        let query_state =
            QueryState::choose(location.as_ref(), true, &config, &state.runtime.state_cache)?;
        start.state_backends = query_state.names();
        let plan = StatePlan {
            query: metadata.query_id,
            operators,
            matching: Matching::Ordinal,
            schema_check: state
                .conf
                .value(STATE_SCHEMA_CHECK)
                .is_none_or(|v| !v.eq_ignore_ascii_case("false")),
            on_definition_change: OnDefinitionChange::from_config(&config),
            partitions: 1,
            fall_back: FallBackFacts::default(),
            // `run_query` compares the source with the checkpoint's itself.
            sources: Vec::new(),
        };
        let budget = instance_budget(&config);
        // One task owns every key group until the driver has a keyed exchange.
        (
            1,
            Some(StateStart::new(query_state, plan, budget, pool, None)),
        )
    };
    let sink_run = SinkRun {
        query_id: metadata.query_id,
        token: start.claim.token,
        scope,
    };
    let spark_line = state.conf.profile().line().to_owned();
    let streams = Arc::clone(&state.streams);

    let new = NewQuery {
        id: metadata.query_id.to_string(),
        run_id,
        name,
        guarantee,
    };
    launch(state, new, move |launch: Launch| {
        launch.set_plan(plan);
        // A stop that comes before the tasks run cancels the query itself. Afterwards only the
        // coordinator is told: tasks that see a cancelled query first end as lost tasks, and the
        // stop would be recorded as a failure. The query is cancelled once the run has ended.
        let tasks_run = Arc::new(AtomicBool::new(false));
        launch.on_stop({
            let query = Arc::clone(&query);
            let tasks_run = Arc::clone(&tasks_run);
            move || {
                if !tasks_run.load(Ordering::Acquire) {
                    query.cancel();
                }
            }
        });
        let run = QueryRun {
            lowered,
            sink: sink(&launch, sink_run)?,
            sink_id: SinkId::default_single(),
            trigger,
            source,
            limit,
            parallelism,
            settings,
            spark_line,
            plan_identity,
            root,
            metadata,
            start,
            // With state the one task owns them all. Without state no key group has an owner to
            // look up; the manifest still names them.
            key_group_ranges: parallelism.clamp(1, KEY_GROUPS),
            plan_features: BTreeSet::new(),
            query: Arc::clone(&query),
            executor: Arc::clone(&executor),
            clock: Arc::new(SystemClock::default()),
        };
        let env = Env {
            launch: launch.clone(),
            rights,
            scans,
            reported,
        };
        let started = Cell::new(false);
        let on_started = |cancel: LocalCancel| {
            // Before the hook below: a stop between the two still reaches it, because a hook
            // added after a stop runs at once.
            tasks_run.store(true, Ordering::Release);
            launch.on_stop(move || cancel.cancel());
            started.set(true);
            launch.started();
        };
        let io = executor.io_handle();
        let ended = match &state_start {
            Some(state) => io.block_on(run_query(run, state, &env, on_started)),
            None => io.block_on(run_query(run, &Stateless, &env, on_started)),
        };
        // The run aborted its tasks, which end at their next await; work between two awaits looks
        // at the query.
        query.cancel();
        let ended = match ended {
            Err(_) if launch.is_session_gone() => Ok(DriveEnd::Stopped),
            ended => ended,
        };
        if let Some(temp) = temp
            && ended.is_err()
            && started.get()
            && !force_delete
        {
            streams.keep(temp);
        }
        ended
    })
    .await
}

#[cfg(test)]
mod tests;
