// SPDX-License-Identifier: Apache-2.0
//! What a start checks before it takes a generation when the sink's tasks commit with marks (design
//! P4-kafka-transactions §3, recovery step 1): the records it will replay were made by the same
//! query with the same delivery, and every committed mark belongs to one of them. A refusal here
//! leaves the checkpoint as it was.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_types::stream::{
    EpochId, EpochRecord, MarkTarget, QueryId, RecordId, ReplayFacts, SinkFacts, SinkId,
};
use sha2::{Digest as _, Sha256};

use crate::checkpoint_log::CheckpointLog;
use crate::generation::TxnIdCount;
use crate::marked::{MarkRead, MarkedSink, refused};
use crate::recovery::replay::plan_replay;
use crate::txn_mark::{MarkVerdict, MarkView};

/// The version of how a recorded epoch is read, transformed and written. A change that gives an
/// epoch other rows, or its rows to other tasks, must raise it: a commit repeated in part would
/// otherwise lose or repeat rows.
const REPLAY_VERSION: u32 = 1;

/// What the records and marks above the newest manifest ask of a start.
#[derive(Debug, Clone)]
pub(crate) struct MarkReplay {
    /// The newest manifest's epoch, M.
    pub(crate) durable: Option<EpochId>,
    /// The records above it that run again.
    pub(crate) recorded: BTreeMap<EpochId, RecordId>,
    /// The other epochs above it with a file: skipped, or of a run that was rolled back.
    pub(crate) left_out: BTreeSet<EpochId>,
    /// The facts this run's new records hold; the sink's parallelism is the recorded one while
    /// there are records to replay.
    pub(crate) facts: ReplayFacts,
    /// The number of tasks this run has.
    pub(crate) parallelism: u32,
    /// The task numbers this run uses.
    pub(crate) txn_ids: Vec<TxnIdCount>,
}

/// The start as the checks see it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReplayOf<'a> {
    pub(crate) query: QueryId,
    pub(crate) sink: &'a SinkId,
    /// What tells this plan from another one, see [`fingerprint`].
    pub(crate) plan: &'a [u8],
    /// The number of tasks the plan asks for.
    pub(crate) parallelism: u32,
}

/// A hash over what decides an epoch's rows and which task writes each: the plan with its source,
/// and where and how the sink writes.
fn fingerprint(plan: &[u8], output: &str) -> Arc<str> {
    let mut hash = Sha256::new();
    hash.update(REPLAY_VERSION.to_le_bytes());
    // The length keeps the two parts apart.
    hash.update(plan.len().to_le_bytes());
    hash.update(plan);
    hash.update(output.as_bytes());
    hash.finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>()
        .into()
}

/// The parallelism `record` was made with, once its facts fit this start.
fn recorded_parallelism(
    record: &EpochRecord,
    of: &ReplayOf<'_>,
    target: &MarkTarget,
    plan: &str,
) -> Result<(RecordId, u32), KrishivError> {
    let epoch = record.context.epoch.0;
    let Some(replay) = &record.replay else {
        return Err(refused(format!(
            "epoch {epoch} was started without exactly-once delivery and has no checkpoint yet"
        )));
    };
    let facts = &replay.facts;
    let marks = facts
        .sinks
        .get(of.sink)
        .and_then(|s| Some((s, s.marks.as_ref()?)));
    let Some((sink, marks)) = marks else {
        return Err(refused(format!(
            "epoch {epoch} was started without exactly-once delivery to sink {} and has no \
             checkpoint yet",
            of.sink
        )));
    };
    if marks != target {
        return Err(refused(format!(
            "epoch {epoch}, which has no checkpoint yet, keeps its progress in topic {} of Kafka \
             cluster {}, and this start in topic {} of cluster {}",
            marks.topic, marks.cluster, target.topic, target.cluster
        )));
    }
    if *facts.fingerprint != *plan {
        return Err(refused(format!(
            "epoch {epoch} has no checkpoint yet and was started by a query with another plan, \
             source or output, in another output mode, or by a Krishiv version that plans it differently; start the \
             earlier query once more until it makes a checkpoint, then change it"
        )));
    }
    Ok((replay.id, sink.parallelism))
}

/// What the checkpoint says of the start: M, the records to run again, and the epochs above M that
/// are left out.
struct Found {
    durable: Option<EpochId>,
    records: Vec<EpochRecord>,
    left_out: BTreeSet<EpochId>,
}

/// Reads the newest checkpoint and plans the replay after it as [`crate::recovery::start`] will.
/// `None` when the newest checkpoint does not read: the start itself refuses then, or falls back,
/// which a run refuses.
async fn find(log: &CheckpointLog) -> Result<Option<Found>, KrishivError> {
    let mut view = log.view().await?;
    while view.candidates().next().is_none() && log.read_next(&mut view).await? {}
    // Listed before the files are read: a record another run adds meanwhile is then in the chain or
    // unknown, never one that counts as left out.
    let names = log.record_epochs().await?;
    let head = view.head()?;
    let rollback_slot = head.and_then(|h| h.rollback_slot);
    let rebuilt_slot = head.and_then(|h| h.rebuilt_slot);
    let (slot, manifest) = match view.candidates().next() {
        None => (None, None),
        Some(newest) => match newest.manifest {
            Ok(manifest) => (Some(newest.slot), Some(manifest)),
            Err(_) => return Ok(None),
        },
    };
    let durable = manifest.map(|m| m.epoch);
    let mut files = log.replay_files(manifest, None, rollback_slot).await?;
    files.operator_fence = rebuilt_slot.is_some_and(|fence| Some(fence) > slot.max(rollback_slot));
    let chain = plan_replay(&files)?.chain;
    let left_out = names
        .into_iter()
        .map(EpochId)
        .filter(|epoch| durable.is_none_or(|m| *epoch > m) && !chain.contains(epoch))
        .collect();
    let records = chain
        .iter()
        .filter_map(|epoch| files.records.remove(epoch)?.ok())
        .map(|stored| stored.record)
        .collect();
    Ok(Some(Found {
        durable,
        records,
        left_out,
    }))
}

/// Recovery step 1: reads the records above the newest manifest that will run again, and the marks
/// committed so far.
///
/// # Errors
/// The store's or the sink's error, and a refusal when the records or marks cannot be replayed
/// exactly once by this start.
pub(crate) async fn check_replay(
    log: &CheckpointLog,
    sink: &dyn MarkedSink,
    of: &ReplayOf<'_>,
) -> Result<MarkReplay, KrishivError> {
    let found = find(log).await?;
    let readable = found.is_some();
    let Found {
        durable,
        records,
        left_out,
    } = found.unwrap_or(Found {
        durable: None,
        records: Vec::new(),
        left_out: BTreeSet::new(),
    });
    let target = sink.target(&of.query, of.sink).await?;
    let plan = fingerprint(of.plan, &sink.output_identity());
    let mut recorded = BTreeMap::new();
    let mut parallelisms = BTreeSet::new();
    for record in &records {
        let (id, parallelism) = recorded_parallelism(record, of, &target, &plan)?;
        recorded.insert(record.context.epoch, id);
        parallelisms.insert(parallelism);
    }
    if parallelisms.len() > 1 {
        return Err(refused(format!(
            "the epochs without a checkpoint were started with different numbers of sink tasks \
             ({parallelisms:?})"
        )));
    }
    let parallelism = parallelisms.first().copied().unwrap_or(of.parallelism);

    // Nothing is fenced and there is no generation yet, so only what no other start could explain
    // is refused here; `open_marks` judges in full.
    let view = MarkView {
        restored: durable,
        recorded: &recorded,
        left_out: &left_out,
        generation: u32::MAX,
        fenced: u32::MAX,
    };
    let marks = if readable {
        sink.read_marks(&of.query, of.sink, MarkRead::Committed)
            .await?
    } else {
        Vec::new()
    };
    for mark in marks {
        let mut verdict = view.judge(&mark);
        if verdict == MarkVerdict::ListAgain {
            verdict = MarkView::relisted(&mark, log.has_record(mark.epoch).await?);
        }
        if let MarkVerdict::Refused(refusal) = verdict {
            return Err(refusal.into());
        }
    }

    let ids = TxnIdCount {
        sink: of.sink.to_string(),
        cluster: target.cluster.to_string(),
        topic: target.topic.to_string(),
        ids: parallelism.max(of.parallelism),
    };
    Ok(MarkReplay {
        durable,
        recorded,
        left_out,
        facts: ReplayFacts {
            fingerprint: plan,
            stages: vec![parallelism],
            sinks: BTreeMap::from([(
                of.sink.clone(),
                SinkFacts {
                    parallelism,
                    marks: Some(target),
                },
            )]),
        },
        parallelism,
        txn_ids: vec![ids],
    })
}
