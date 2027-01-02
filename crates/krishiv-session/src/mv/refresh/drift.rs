// SPDX-License-Identifier: Apache-2.0
//! The drift check of a materialized view (`krishiv.ivm.driftCheckInterval`): the view's table
//! compared with a recompute of its query at the source versions of its last refresh.
//!
//! Rows are compared as a bag, whole row by whole row, in [`GROUPS`] groups by the hash of the
//! row. A first pass over both sides sums the hashes of each group; only the rows of the groups
//! that differ are kept, in a second pass, and only the rows that differ are committed.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use arrow_array::BooleanArray;
use futures::StreamExt;
use krishiv_common::config::{ConfigValue, IVM_DRIFT_CHECK_INTERVAL};
use krishiv_connectors_delta::commit::RetryLimits;
use krishiv_connectors_delta::mv::{DeltaMvTable, MvWriter};
use krishiv_exec::mv_table::{KeyEncoder, MvDelta, TableVersion, commit_delta};
use krishiv_memory::Reservation;
use krishiv_types::batch::{Batch, Weights};
use twox_hash::XxHash3_128;

use super::*;
use crate::delta::pins::{self, Pins};
use crate::mv::store::{CheckOutcome, CheckRecord};
use crate::mv::upkeep::RowSum;

/// The groups the rows are compared in: one per value of the top byte of a row's hash.
const GROUPS: usize = 256;

/// What one side holds in one group.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Sum {
    rows: u64,
    hashes: u128,
}

/// What one side holds, by group.
type Sums = Vec<Sum>;

/// What comparing the view found.
enum Compared {
    NotChecked(&'static str),
    /// The table holds the rows of the recompute, this many.
    Same(u64),
    Differs(Box<Difference>),
}

/// The rows to commit so the table holds those of the recompute.
struct Difference {
    rows: u64,
    groups: u32,
    missing: u64,
    extra: u64,
    delta: MvDelta,
    /// Holds the memory of `delta`.
    _reservation: Reservation,
}

/// One side of the comparison.
struct Side {
    frame: DataFrame,
    /// The view's columns, which both sides' rows are cast to.
    schema: SchemaRef,
}

impl Side {
    /// Runs the side's query and hands each batch to `visit` with its rows' encodings.
    async fn each(
        &self,
        encoder: &KeyEncoder,
        mut visit: impl FnMut(RecordBatch, Vec<Vec<u8>>) -> Result<(), KrishivError>,
    ) -> Result<(), KrishivError> {
        // Never cached rows: a stale relation would read as drift and be written by the repair.
        let mut stream = self
            .frame
            .clone()
            .refreshing()
            .internal()
            .execute_stream()
            .await?;
        while let Some(batch) = stream.next().await {
            let batch = as_view_rows(&batch?, &self.schema)?;
            let keys = encoder.encode_batch(&batch)?;
            visit(batch, keys)?;
        }
        Ok(())
    }

    async fn sums(&self, encoder: &KeyEncoder) -> Result<Sums, KrishivError> {
        let mut sums = vec![Sum::default(); GROUPS];
        self.each(encoder, |_, keys| {
            for key in &keys {
                add(&mut sums, key);
            }
            Ok(())
        })
        .await?;
        Ok(sums)
    }

    /// The rows of the groups `wanted` marks, each counted `sign` times in `net`.
    ///
    /// Fails when the groups do not hold what `before` says: the query gives other rows each time.
    async fn rows_of(
        &self,
        encoder: &KeyEncoder,
        wanted: &[bool],
        before: &Sums,
        sign: i64,
        net: &mut HashMap<Vec<u8>, i64>,
        reservation: &mut Reservation,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        let mut kept = Vec::new();
        let mut sums = vec![Sum::default(); GROUPS];
        self.each(encoder, |batch, keys| {
            let mask: Vec<bool> = keys
                .iter()
                .map(|k| wanted.get(group(hash(k))).copied().unwrap_or(false))
                .collect();
            if !mask.contains(&true) {
                return Ok(());
            }
            let rows = Batch::new(batch)
                .filter(&mask.clone().into())?
                .into_parts()
                .0;
            let mut bytes = rows.get_array_memory_size();
            for (key, _) in keys.into_iter().zip(mask).filter(|(_, wanted)| *wanted) {
                add(&mut sums, &key);
                // The key, its allocation and its slot of the map.
                bytes = bytes.saturating_add(key.len().saturating_add(64));
                *net.entry(key).or_default() += sign;
            }
            reservation.try_grow(bytes).map_err(KrishivError::from)?;
            kept.push(rows);
            Ok(())
        })
        .await?;
        let same = sums
            .iter()
            .zip(before)
            .zip(wanted)
            .all(|((now, before), wanted)| !wanted || now == before);
        if !same {
            return Err(unsupported(
                "A drift check of a materialized view whose query gives other rows each time it runs",
            ));
        }
        Ok(kept)
    }
}

fn hash(key: &[u8]) -> u128 {
    XxHash3_128::oneshot(key)
}

/// The group of a row by its hash.
fn group(hash: u128) -> usize {
    usize::from(hash.to_be_bytes()[0])
}

fn add(sums: &mut Sums, key: &[u8]) {
    let hash = hash(key);
    if let Some(sum) = sums.get_mut(group(hash)) {
        sum.rows += 1;
        sum.hashes = sum.hashes.wrapping_add(hash);
    }
}

/// Whether the table, which holds `held`, has the row sum its refreshes kept; `None` when they kept none that this
/// build can read.
fn has_kept_sum(kept: Option<&str>, held: &Sums) -> Option<bool> {
    let kept = RowSum::parse(kept?)?;
    let (rows, hashes) = held.iter().fold((0_u64, 0_u128), |(rows, hashes), s| {
        (rows.wrapping_add(s.rows), hashes.wrapping_add(s.hashes))
    });
    Some(kept == RowSum::of(rows, hashes))
}

/// The rows of `batches` that `net` still counts on the side of `sign`, with that weight; takes
/// them from `net`. Also how many they are.
fn differing(
    batches: Vec<RecordBatch>,
    encoder: &KeyEncoder,
    sign: i64,
    net: &mut HashMap<Vec<u8>, i64>,
) -> Result<(Vec<Batch>, u64), KrishivError> {
    let mut found = Vec::new();
    let mut count = 0_u64;
    for batch in batches {
        let mask: BooleanArray = encoder
            .encode_batch(&batch)?
            .iter()
            .map(|key| {
                let left = net.get_mut(key).filter(|n| n.signum() == sign);
                Some(left.map(|n| *n -= sign).is_some())
            })
            .collect();
        let taken = mask.true_count();
        if taken > 0 {
            count += taken as u64;
            found.push(Batch::with_weights(batch, Weights::Const(sign))?.filter(&mask)?);
        }
    }
    Ok((found, count))
}

/// Whether a check is due `interval` after the one that started at `last`.
fn due(last: Option<i64>, now: i64, interval: Duration) -> bool {
    let interval = i64::try_from(interval.as_micros()).unwrap_or(i64::MAX);
    // A clock set back does not put the checks off until it has caught up.
    interval > 0 && last.is_none_or(|last| last > now || now.saturating_sub(last) >= interval)
}

impl Session {
    /// Checks the view for drift when `krishiv.ivm.driftCheckInterval` says one is due, repairs what
    /// it finds and records the result. `started_us` is the time now, in microseconds since the epoch.
    ///
    /// The caller holds the view's refresh lock and has just found nothing to refresh. A check that
    /// fails is recorded as such and does not fail the refresh.
    ///
    /// # Errors
    /// The materialized view store cannot be read or written; the refresh that called has succeeded
    /// all the same.
    pub(in crate::mv) async fn check_drift_when_due(
        &self,
        name: &MvName,
        started_us: i64,
    ) -> Result<(), KrishivError> {
        let interval = self
            .state
            .conf
            .effective()
            .get(&IVM_DRIFT_CHECK_INTERVAL)
            .and_then(ConfigValue::as_duration)
            .unwrap_or_default();
        if interval.is_zero() {
            return Ok(());
        }
        let store = &self.runtime().mvs.store;
        let last = store.checks(name)?.last().map(|c| c.started_us);
        if !due(last, started_us, interval) {
            return Ok(());
        }
        let Some(stored) = store.get(name)? else {
            return Ok(());
        };
        let start = Instant::now();
        let id = stored.entry.id.clone();
        let table_version = stored.entry.state.table_version;
        let source_versions = stored.entry.state.source_versions.clone();
        let (rows, outcome) = match Box::pin(self.check_drift(stored)).await {
            Ok(checked) => checked,
            Err(e) => {
                let (class, message) = recorded_error(name, "drift check", &e);
                (0, CheckOutcome::Failed { class, message })
            }
        };
        if let CheckOutcome::Drifted {
            groups,
            missing,
            extra,
            repaired,
        } = &outcome
        {
            tracing::warn!(
                target: "krishiv::mv",
                view = %quoted(name),
                groups,
                missing,
                extra,
                repaired = repaired.is_some(),
                "a materialized view's table did not hold the rows of its query"
            );
        }
        let record = CheckRecord {
            started_us,
            duration_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            table_version,
            source_versions,
            rows,
            outcome,
        };
        store.record_check(name, &id, record, HISTORY_KEEP)
    }

    /// Compares the view with its query and repairs its table: the rows of the recompute, and how
    /// the check ended.
    async fn check_drift(&self, stored: StoredMv) -> Result<(u64, CheckOutcome), KrishivError> {
        let StoredMv { entry, revision } = stored;
        let not_checked = |reason: &str| {
            Ok((
                0,
                CheckOutcome::NotChecked {
                    reason: reason.to_owned(),
                },
            ))
        };
        let location = self.check_refresh(&entry).await?;
        let (Some(since), Some(table_id)) = (entry.state.table_version, entry.table_id.clone())
        else {
            return not_checked("never_refreshed");
        };
        if entry.state.refreshed_def.as_ref() != Some(&entry.definition.query) {
            return not_checked("definition_changed");
        }
        if entry.state.source_versions.is_empty() {
            return not_checked("no_source_versions");
        }
        let since = u64::try_from(since).map_err(|_| internal("a negative table version"))?;
        let env = Arc::new(self.query_env());
        let sink = sink_state(&entry, &StoreHome::new(self, &location, Arc::clone(&env))).await?;
        if sink != SinkState::AsRecorded {
            let reason = sink.reason().map(|r| r.to_string());
            return not_checked(reason.as_deref().unwrap_or("commit_not_recorded"));
        }
        let root = env
            .catalog
            .delta
            .root_text(&crate::table_commands::delta_source(&location))?;
        let own = BTreeMap::from([(root, format!("{table_id}@{since}"))]);
        let sources = Arc::new(Pins::parse(&entry.state.source_versions)?);
        let own = Arc::new(Pins::parse(&own)?);
        let found = match Box::pin(self.compare(&entry, &location, sources, own)).await? {
            Compared::NotChecked(reason) => return not_checked(reason),
            Compared::Same(rows) => return Ok((rows, CheckOutcome::Clean)),
            Compared::Differs(found) => found,
        };
        // The drift is what the check found, whether or not the repair commits.
        let repaired = match self
            .repair(entry, revision, &location, since, &table_id, &found.delta)
            .await
        {
            Ok(version) => version,
            Err(e) => {
                tracing::warn!(target: "krishiv::mv", error = %e, "the repair of a materialized view failed");
                None
            }
        };
        Ok((
            found.rows,
            CheckOutcome::Drifted {
                groups: found.groups,
                missing: found.missing,
                extra: found.extra,
                repaired,
            },
        ))
    }

    /// Compares the view's query at the source versions `sources` with its table at `own`.
    async fn compare(
        &self,
        entry: &MvEntry,
        location: &str,
        sources: Arc<Pins>,
        own: Arc<Pins>,
    ) -> Result<Compared, KrishivError> {
        let opened = pins::scope(Arc::clone(&sources), async {
            let frame = self
                .mv_frame(&entry.definition.query, Some(&quoted(&entry.name)))
                .await?;
            let analysis = frame.analysis().await?;
            self.authorize_shown_definer_reads(&analysis.analyzed)
                .await?;
            let inputs = inputs_of(&analysis).await?;
            if inputs.source_versions.is_none() {
                return Ok(Err("nondeterministic"));
            }
            // The pins hold for Delta tables only: another source could change between two reads of the check.
            let plan = analysis.analyzed.plan.root();
            if analysis.env.catalog.delta_versions(plan).await?.is_none() {
                return Ok(Err("sources_not_delta"));
            }
            // The plan differs when a function, a view or a setting the query uses has changed.
            if unchanged(entry, &inputs).is_none() {
                return Ok(Err("inputs_changed"));
            }
            let schema = frame.schema().await?;
            let schema = nullable_schema(&schema);
            Ok::<_, KrishivError>(Ok(Side { frame, schema }))
        });
        let query = match Box::pin(opened).await? {
            Ok(side) => side,
            Err(reason) => return Ok(Compared::NotChecked(reason)),
        };
        let text = format!("SELECT * FROM delta.{}", quoted(&[location.to_owned()]));
        let table = Side {
            frame: Box::pin(pins::scope(Arc::clone(&own), self.mv_frame(&text, None))).await?,
            schema: Arc::clone(&query.schema),
        };
        let view = quoted(&entry.name);
        let empty = Batch::new(RecordBatch::new_empty(Arc::clone(&query.schema)));
        let encoder = MvDelta::new(view.clone(), None, vec![empty])?.encoder()?;

        let expected = Box::pin(pins::scope(Arc::clone(&sources), query.sums(&encoder))).await?;
        let held = Box::pin(pins::scope(Arc::clone(&own), table.sums(&encoder))).await?;
        let rows = expected.iter().map(|s| s.rows).sum();
        let wanted: Vec<bool> = expected.iter().zip(&held).map(|(a, b)| a != b).collect();
        let groups = wanted.iter().filter(|w| **w).count();
        let kept = has_kept_sum(entry.state.row_sum.as_deref(), &held);
        if kept == Some(false) {
            tracing::warn!(target: "krishiv::mv", view, "a materialized view's table does not hold the row sum its refreshes kept: something else changed it");
        } else if kept == Some(true) && groups > 0 {
            tracing::warn!(target: "krishiv::mv", view, "a refresh wrote other rows than the materialized view's query gives");
        }
        if groups == 0 {
            return Ok(Compared::Same(rows));
        }

        let pool = self.state.memory.child("mv_check", None);
        let consumer = pool.register("mv_check", None);
        let mut reservation = Reservation::new(Arc::clone(&pool), consumer);
        let mut net = HashMap::new();
        let recomputed = Box::pin(pins::scope(
            sources,
            query.rows_of(&encoder, &wanted, &expected, 1, &mut net, &mut reservation),
        ))
        .await?;
        let stored = Box::pin(pins::scope(
            own,
            table.rows_of(&encoder, &wanted, &held, -1, &mut net, &mut reservation),
        ))
        .await?;
        let (mut changes, missing) = differing(recomputed, &encoder, 1, &mut net)?;
        let (removed, extra) = differing(stored, &encoder, -1, &mut net)?;
        changes.extend(removed);
        let delta = MvDelta::with_reservation(view, None, changes, &mut reservation)?;
        Ok(Compared::Differs(Box::new(Difference {
            rows,
            groups: u32::try_from(groups).unwrap_or(u32::MAX),
            missing,
            extra,
            delta,
            _reservation: reservation,
        })))
    }

    /// Commits `delta` to the view's table over version `since`, and records the new version; `None`
    /// when another writer got there first.
    async fn repair(
        &self,
        mut entry: MvEntry,
        revision: u64,
        location: &str,
        since: u64,
        table_id: &str,
        delta: &MvDelta,
    ) -> Result<Option<i64>, KrishivError> {
        let source = crate::table_commands::delta_source(location);
        let writer = MvWriter::new(Arc::clone(&self.state.memory), RetryLimits::default())
            .with_retention(RETENTION);
        let env = self.query_env();
        let table: DeltaMvTable = env.catalog.delta.mv_table(&source)?.with_writer(writer);
        let mark = SinkMark::new(entry.id.clone(), "0".to_owned())?;
        // The epoch right after the recorded one, never past a newer commit of the view: when
        // another runtime has refreshed it since the comparison, that commit holds this epoch and
        // the sink takes this one for a replay, so a stale repair writes nothing.
        let epoch = entry
            .state
            .epoch
            .checked_add(1)
            .ok_or_else(|| internal("the materialized view's epochs are used up"))?;
        let commit = MvCommit::new(mark, epoch, BTreeMap::new());
        let checked = TableVersion::Delta { version: since };
        let done = commit_delta(&table, &commit, checked, table_id, delta).await?;
        let SinkCommit::Committed {
            version: TableVersion::Delta { version },
        } = done
        else {
            return Ok(None);
        };
        // Right after the commit: the table changed even when a later step fails.
        self.refresh_files();
        let version = i64::try_from(version)
            .map_err(|_| internal("the table version does not fit the catalog entry"))?;
        entry.state.table_version = Some(version);
        entry.state.row_sum = None;
        entry.state.epoch = epoch;
        // The state holds what made the rows the repair replaced.
        entry.state.abandon_roots(now_us());
        self.save(entry, revision)?;
        Ok(Some(version))
    }
}

#[cfg(test)]
mod tests;
