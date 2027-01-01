// SPDX-License-Identifier: Apache-2.0
//! Reading the state of a streaming query as a table: Spark's `statestore` source over our own checkpoint, and its
//! `state-metadata` source ([`read_metadata`]), which lists the stateful operators.
//!
//! [`StateRead::plan`] checks the options ([`GivenOptions`]), picks the batch and describes the table;
//! [`StateRead::open`] reads one partition. A read writes nothing, claims no writer token and takes no instance of the
//! query's state, so it can run beside the query. Retention may remove the batch meanwhile: the read then fails, and
//! never ends early as if it were complete.
//!
//! - **Batch.** Spark's batch id is the epoch. An epoch can be read when its checkpoint is in the log, a commit marker
//!   covers it, and no later start rolled it back. An epoch without one of these is an error and never the next older
//!   state.
//! - **Partition.** `partition_id` is the index of the key-group range that holds the key at that checkpoint. A key can
//!   have another number than in Spark.
//! - **Operators.** The deduplications. The other kinds are refused by name until their state can be shown in Spark's
//!   schemas.

mod metadata;
mod options;
mod rows;

use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use futures::stream::BoxStream;
use krishiv_common::error::{
    KrishivError, KrishivStreamCheckpointPlanFeatures, KrishivUnsupportedFeature,
    StdsFailedToReadStateSchema, StdsOffsetLogUnavailable,
};
use krishiv_kernels::hash::routing::{KEY_GROUPS, key_group_range};
use krishiv_memory::{ConsumerHandle, MemoryPool};
use krishiv_plan_codec::ReaderFeatures;
use krishiv_state::StateSnapshot;
use krishiv_types::batch::Batch;
use krishiv_types::{DataType, StructField, StructType};
use object_store::ObjectStore;
use object_store::path::Path;

pub use krishiv_state::SnapshotSource;
pub use metadata::{PREFIX_KEY_COLUMN, metadata_columns, metadata_schema, read_metadata};
pub use options::{GivenOptions, JoinSide, Mode, StateReadOptions, check_metadata_options};

use crate::checkpoint_file::{WriterId, refused_file};
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::log_entry::{EntryBody, EntryKind, decode_entry, entry_path};
use crate::manifest::Manifest;
use crate::plan_check::{OperatorKind, StoredOperator};
use options::{invalid, no_committed_batch, required};
use rows::{Piece, RowReader};

type Result<T> = std::result::Result<T, KrishivError>;

/// How often a read looks again for the newest batch when retention removed what it listed.
const LISTINGS: usize = 3;

/// A planned read of one operator's state at one batch.
#[derive(Debug)]
pub struct StateRead {
    options: StateReadOptions,
    reader: Arc<RowReader>,
    snapshots: Vec<StateSnapshot>,
    partitions: u32,
}

/// The commit markers of a checkpoint.
#[derive(Debug, Clone, Copy)]
struct Committed {
    /// The oldest group with a marker; retention removed those before it.
    oldest: u64,
    /// The newest group whose marker reads: every epoch up to it is committed.
    newest: u64,
}

/// What a look through the log found.
enum Found {
    Batch(Box<Manifest>),
    /// No such batch; `removed` when an entry went away between the listing and its read.
    None {
        removed: bool,
    },
}

/// Reads the state files of the checkpoint at `root` in `store`, for [`StateRead::open`]. It never writes to the store.
/// The blocks it caches count in `pool`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` in a build without the `slatedb` feature, which cannot read durable state.
#[cfg(feature = "slatedb")]
pub fn durable_source(
    store: Arc<dyn ObjectStore>,
    root: Path,
    pool: Arc<dyn MemoryPool>,
) -> Result<Arc<dyn SnapshotSource>> {
    Ok(krishiv_state::snapshot_source(store, root, pool))
}

/// As with the `slatedb` feature, which this build lacks.
///
/// # Errors
/// Always `KRISHIV_UNSUPPORTED_FEATURE`.
#[cfg(not(feature = "slatedb"))]
pub fn durable_source(
    _: Arc<dyn ObjectStore>,
    _: Path,
    _: Arc<dyn MemoryPool>,
) -> Result<Arc<dyn SnapshotSource>> {
    Err(unsupported(
        "reading the state of a streaming query in a build without the `slatedb` feature, which keeps state durable"
            .to_owned(),
    ))
}

/// Spark's error for a read without one checkpoint path.
#[must_use]
pub fn no_path() -> KrishivError {
    required("path")
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

impl StateRead {
    /// Plans the read of `given` from the checkpoint at `root`, which errors call `location`.
    ///
    /// # Errors
    /// Spark's `STDS_*` errors for the options, a batch that is not there and an unknown operator or store;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a checkpoint of Apache Spark, another kind of operator and the options that
    /// this source does not have yet; an error for a checkpoint that does not read or that a newer build wrote.
    pub async fn plan(root: CheckpointRoot, location: &str, given: GivenOptions) -> Result<Self> {
        let log = CheckpointLog::new(root.clone(), WriterId::random());
        check_own_checkpoint(&root, &log).await?;
        let newest = match given.batch() {
            Some(_) => None,
            None => newest_batch(&root, &log).await?,
        };
        let options = given.resolve(location, newest.as_ref().map(epoch_id))?;
        match options.mode {
            Mode::AtBatch => {}
            Mode::FromSnapshot { .. } => return Err(unsupported_option("snapshotStartBatchId")),
            Mode::ChangeFeed { .. } => return Err(unsupported_option("readChangeFeed")),
        }
        let manifest = match newest {
            Some(manifest) => manifest,
            None => batch(&root, &log, &options).await?,
        };
        Self::of_manifest(options, manifest)
    }

    fn of_manifest(mut options: StateReadOptions, manifest: Manifest) -> Result<Self> {
        check_readable(&manifest)?;
        let (id, operator) = (manifest.operators.iter())
            .find(|(_, op)| i64::from(op.ordinal) == i64::from(options.operator_id))
            .ok_or_else(|| {
                no_schema(
                    &options,
                    format!("the query has no stateful operator {}", options.operator_id),
                )
            })?;
        options.name_state_by_store();
        check_operator(&options, operator)?;
        let reader = RowReader::new(operator)?;
        let mut snapshots = manifest.state.get(id).cloned().unwrap_or_default();
        snapshots.retain(|s| !s.groups.is_empty());
        snapshots.sort_by_key(|s| s.groups.start);
        check_cover(&snapshots)?;
        Ok(Self {
            options,
            reader: Arc::new(reader),
            snapshots,
            partitions: manifest.key_group_ranges,
        })
    }

    /// The options of the read, with its batch.
    #[must_use]
    pub fn options(&self) -> &StateReadOptions {
        &self.options
    }

    /// The table's columns: `key`, `value` and `partition_id`.
    #[must_use]
    pub fn columns(&self) -> Vec<StructField> {
        self.reader.columns()
    }

    /// The Arrow schema of [`Self::columns`], which the batches have.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(self.reader.schema())
    }

    /// How many partitions the state has: the key-group ranges of the checkpoint.
    #[must_use]
    pub fn partitions(&self) -> u32 {
        self.partitions
    }

    /// The rows of `partition`, read through `source`; the rows on hand count in `pool`. Nothing is read before the
    /// first poll. No rows for a partition past the last one.
    ///
    /// # Errors
    /// In the stream: a state file that is damaged, missing or removed by the query's retention, and the store's
    /// errors. The rows before an error are not the whole state.
    #[must_use]
    pub fn open(
        &self,
        partition: u32,
        source: &Arc<dyn SnapshotSource>,
        pool: Arc<dyn MemoryPool>,
    ) -> BoxStream<'static, Result<Batch>> {
        let groups = key_group_range(partition, self.partitions);
        let pieces = (self.snapshots.iter())
            .filter_map(|snapshot| {
                let groups = meet(&groups, &snapshot.groups);
                (!groups.is_empty()).then(|| Piece {
                    source: Arc::clone(source),
                    snapshot: snapshot.clone(),
                    groups,
                })
            })
            .collect();
        let memory = ConsumerHandle::register(pool, "state reader", None).reservation();
        Arc::clone(&self.reader).read(partition, self.options.batch_id, pieces, memory)
    }
}

fn meet(a: &Range<u32>, b: &Range<u32>) -> Range<u32> {
    a.start.max(b.start)..a.end.min(b.end)
}

fn epoch_id(manifest: &Manifest) -> i64 {
    i64::try_from(manifest.epoch.0).unwrap_or(i64::MAX)
}

fn unsupported_option(name: &str) -> KrishivError {
    unsupported(format!("the option `{name}` of the statestore source"))
}

fn no_schema(options: &StateReadOptions, why: String) -> KrishivError {
    KrishivError::from(StdsFailedToReadStateSchema {
        source_options: options.to_string(),
    })
    .with_cause(rows::internal(why))
}

/// Refuses a checkpoint of Apache Spark, whose offset log this engine does not write.
async fn check_own_checkpoint(root: &CheckpointRoot, log: &CheckpointLog) -> Result<()> {
    if log.slots(None).await?.is_empty() && !root.list("offsets").await?.is_empty() {
        return Err(unsupported(
            "reading the state of a checkpoint that Apache Spark wrote".to_owned(),
        ));
    }
    Ok(())
}

/// The commit markers; none when no marker reads.
async fn committed(log: &CheckpointLog) -> Result<Option<Committed>> {
    let groups = log.commit_epochs().await?;
    let Some(&oldest) = groups.first() else {
        return Ok(None);
    };
    for &newest in groups.iter().rev() {
        match log.marker(krishiv_types::stream::EpochId(newest)).await? {
            Some(Ok(_)) => return Ok(Some(Committed { oldest, newest })),
            Some(Err(e)) if !e.is_corrupt() => return Err(e.into()),
            // Damaged, or removed since the listing.
            Some(Err(_)) | None => {}
        }
    }
    Ok(None)
}

/// The newest batch that can be read; none when there is none.
async fn newest_batch(root: &CheckpointRoot, log: &CheckpointLog) -> Result<Option<Manifest>> {
    for _ in 0..LISTINGS {
        // The markers first: the checkpoint of an epoch is there before its marker.
        let Some(committed) = committed(log).await? else {
            return Ok(None);
        };
        match look(root, log, |epoch| epoch <= committed.newest, true).await? {
            Found::Batch(manifest) => return Ok(Some(*manifest)),
            Found::None { removed: false } => return Ok(None),
            Found::None { removed: true } => {}
        }
    }
    Ok(None)
}

/// The batch the options name.
async fn batch(
    root: &CheckpointRoot,
    log: &CheckpointLog,
    options: &StateReadOptions,
) -> Result<Manifest> {
    let not_committed = || no_committed_batch(&options.location);
    let wanted = u64::try_from(options.batch_id).map_err(|_| not_committed())?;
    let committed = committed(log).await?.ok_or_else(not_committed)?;
    let why = |text: &str| rows::internal(format!("batch {wanted} {text}"));
    if wanted > committed.newest {
        return Err(not_committed().with_cause(why("is not committed")));
    }
    match look(root, log, |epoch| epoch == wanted, false).await? {
        Found::Batch(manifest) => Ok(*manifest),
        // As in Spark, where retention removes a batch from both logs.
        Found::None { .. } if wanted < committed.oldest => {
            Err(not_committed().with_cause(why("is older than the batches the query keeps")))
        }
        Found::None { .. } => Err(KrishivError::from(StdsOffsetLogUnavailable {
            batch_id: wanted.to_string(),
            checkpoint_location: options.location.clone(),
        })
        .with_cause(why(
            "has no checkpoint: none was taken at it, it was removed, or the query was rolled back to an older one",
        ))),
    }
}

/// The newest checkpoint of an epoch that `wanted` takes, which no later start rolled back.
///
/// A file that does not read may be the checkpoint looked for. With `strict` it is an error at once, and otherwise
/// only when the log has no other entry for the epoch.
async fn look(
    root: &CheckpointRoot,
    log: &CheckpointLog,
    wanted: impl Fn(u64) -> bool + Send,
    strict: bool,
) -> Result<Found> {
    let mut slots = log.slots(None).await?;
    slots.sort_unstable();
    let mut removed = false;
    let mut unreadable = None;
    // Of every rollback seen so far: the start's slot and the epoch it went back to.
    let mut rollbacks: Vec<(u64, u64)> = Vec::new();
    for slot in slots.into_iter().rev() {
        let path = entry_path(slot);
        let Some(bytes) = root.get(&path).await? else {
            removed = true;
            continue;
        };
        let refused = |e| {
            refused_file(
                format!("the checkpoint log's entry `{path}` does not read"),
                Some(e),
            )
        };
        let entry = match decode_entry(&bytes) {
            Ok(entry) => entry,
            Err(e) if strict => return Err(refused(e)),
            Err(e) => {
                unreadable.get_or_insert_with(|| refused(e));
                continue;
            }
        };
        let header = &entry.header;
        if let (Some(start), Some(epoch)) = (header.rollback_slot, header.rollback_epoch)
            && !rollbacks.contains(&(start, epoch))
        {
            rollbacks.push((start, epoch));
        }
        if entry.kind != EntryKind::Checkpoint {
            continue;
        }
        let given_up = |epoch: u64| rollbacks.iter().any(|(s, e)| slot < *s && epoch > *e);
        let Some(epoch) = header.epoch.filter(|e| wanted(*e) && !given_up(*e)) else {
            continue;
        };
        match entry.body {
            Ok(EntryBody::Checkpoint(manifest)) => return Ok(Found::Batch(manifest)),
            // The codec gives a checkpoint no other body.
            Ok(_) => {}
            Err(e) => {
                return Err(refused_file(
                    format!("the checkpoint of batch {epoch}, `{path}`, does not read"),
                    Some(e),
                ));
            }
        }
    }
    match unreadable {
        Some(e) => Err(e),
        None => Ok(Found::None { removed }),
    }
}

/// Whether this build knows what the checkpoint holds.
fn check_readable(manifest: &Manifest) -> Result<()> {
    let missing = manifest.missing_plan_features(&ReaderFeatures::all());
    if !missing.is_empty() {
        return Err(KrishivStreamCheckpointPlanFeatures {
            file: format!("the checkpoint of batch {}", manifest.epoch.0),
            missing: missing.join(", "),
            version: manifest.engine_version.clone(),
        }
        .into());
    }
    if manifest.key_groups != KEY_GROUPS || manifest.key_group_ranges > KEY_GROUPS {
        return Err(unsupported(format!(
            "reading state of {} key groups in {} ranges",
            manifest.key_groups, manifest.key_group_ranges
        )));
    }
    Ok(())
}

/// Spark's checks of the options against the operator, then whether its state can be shown.
fn check_operator(options: &StateReadOptions, operator: &StoredOperator) -> Result<()> {
    let kind = operator.descriptor.kind;
    let name = kind.spark_name();
    let only_with_state = |option: &str, what: &str| {
        invalid(
            option,
            format!(
                "{what} is only supported with the transformWithState operator. Found operator={name}. \
                 Please remove this option and re-run the query."
            ),
        )
    };
    let has_variables = kind == OperatorKind::TransformWithState;
    let names_state = options.state_var_name.is_some();
    if has_variables && !names_state && !options.read_registered_timers {
        return Err(required("stateVarName"));
    }
    // A join takes the option for the names of its stores.
    if names_state && !has_variables && kind != OperatorKind::SymmetricHashJoin {
        return Err(only_with_state(
            "stateVarName",
            "Providing state variable names",
        ));
    }
    if options.read_registered_timers && !has_variables {
        return Err(only_with_state(
            "readRegisteredTimers",
            "Providing readRegisteredTimers=true",
        ));
    }
    if !matches!(
        kind,
        OperatorKind::Dedupe | OperatorKind::DedupeWithinWatermark
    ) {
        return Err(unsupported(format!(
            "reading the state of the operator `{name}` with the statestore source"
        )));
    }
    if options.join_side != JoinSide::None {
        let why = format!(
            "the operator `{name}` is not a join and has no state for joinSide={}",
            options.join_side
        );
        return Err(no_schema(options, why));
    }
    if operator.ttl.is_some() {
        return Err(unsupported(
            "reading state that has a TTL with the statestore source".to_owned(),
        ));
    }
    Ok(())
}

/// Whether the snapshots, in the order of their key groups, hold each key group once. An operator without any has no
/// state yet.
fn check_cover(snapshots: &[StateSnapshot]) -> Result<()> {
    let mut next = 0;
    for snapshot in snapshots {
        if snapshot.groups.start != next {
            next = next.min(snapshot.groups.start);
            return Err(not_covered(next));
        }
        next = snapshot.groups.end;
    }
    if snapshots.is_empty() || next == KEY_GROUPS {
        Ok(())
    } else {
        Err(not_covered(next))
    }
}

fn not_covered(group: u32) -> KrishivError {
    refused_file(
        format!("the checkpoint's snapshots do not hold key group {group} exactly once"),
        None,
    )
}

/// The Arrow schema of `columns`.
fn arrow_schema(columns: &[StructField]) -> SchemaRef {
    let fields: Vec<_> = (columns.iter())
        .map(|c| c.data_type().to_arrow_field(c.name(), c.nullable()))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Spark's schema of the source: the key's fields, the value's, and the partition.
fn source_columns(key: Vec<StructField>, value: Vec<StructField>) -> Vec<StructField> {
    vec![
        StructField::new("key", DataType::Struct(StructType::new(key)), true),
        StructField::new("value", DataType::Struct(StructType::new(value)), true),
        StructField::new("partition_id", DataType::Integer, true),
    ]
}

#[cfg(test)]
mod tests;
