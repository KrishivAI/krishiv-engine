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
use crate::txn_mark::{MarkVerdict, MarkView};

/// The version of how a recorded epoch is read, transformed and written. A change that gives an
/// epoch other rows, or its rows to other tasks, must raise it: a commit repeated in part would
/// otherwise lose or repeat rows.
const REPLAY_VERSION: u32 = 1;

/// What the records and marks above the newest manifest ask of a start.
#[derive(Debug, Clone)]
pub(crate) struct Replay {
    /// The newest manifest's epoch, M.
    pub(crate) durable: Option<EpochId>,
    /// The records above it.
    pub(crate) recorded: BTreeMap<EpochId, RecordId>,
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
             source or output, or by a Krishiv version that plans it differently; start the \
             earlier query once more until it makes a checkpoint, then change it"
        )));
    }
    Ok((replay.id, sink.parallelism))
}

/// Recovery step 1: reads every record above the newest manifest and the marks committed so far.
///
/// # Errors
/// The store's or the sink's error, and a refusal when the records or marks cannot be replayed
/// exactly once by this start.
pub(crate) async fn check_replay(
    log: &CheckpointLog,
    sink: &dyn MarkedSink,
    of: &ReplayOf<'_>,
) -> Result<Replay, KrishivError> {
    let durable = log.manifest_epochs().await?.last().copied().map(EpochId);
    let target = sink.target(&of.query, of.sink).await?;
    let plan = fingerprint(of.plan, &sink.output_identity());
    let mut recorded = BTreeMap::new();
    let mut parallelisms = BTreeSet::new();
    for (epoch, record) in log.records_above(durable).await? {
        let record = record.map_err(|unread| {
            refused(format!(
                "the record of epoch {}, which has no checkpoint yet, cannot be read: {unread}",
                epoch.0
            ))
        })?;
        let (id, parallelism) = recorded_parallelism(&record, of, &target, &plan)?;
        recorded.insert(epoch, id);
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
        generation: u32::MAX,
        fenced: u32::MAX,
    };
    for mark in sink
        .read_marks(&of.query, of.sink, MarkRead::Committed)
        .await?
    {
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
    Ok(Replay {
        durable,
        recorded,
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
