// SPDX-License-Identifier: Apache-2.0
//! Spilling: when the budget runs full, the largest buffers go to storage before their epoch is sealed
//! (`docs/own-store.md`, 3.4). Until a seal names the files, a crash leaves only garbage.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::try_join_all;
use krishiv_common::error::KrishivError;
use krishiv_types::stream::EpochId;

use super::buffer::Run;
use super::shared::{Held, Record, Shared, Spill, lock, sorted_rows, write_err};
use super::types::{Fragment, Stamp};
use crate::backend::{Result, internal};

/// Which rows may share a file, in the order of their age inside one handle: those committed for an epoch, then those
/// written after it. The seal gives all of them one epoch.
type Mark = (Option<EpochId>, bool);

/// The runs that share files.
type Groups = BTreeMap<Mark, Vec<(Arc<Record>, Arc<Run>)>>;

/// Makes room if the budget is half full. If it is full, waits until that is done.
pub(crate) async fn make_room(shared: &Arc<Shared>) -> Result<()> {
    shared.check()?;
    let limit = shared.budget.full_at();
    if shared.budget.used() < limit / 2 {
        return Ok(());
    }
    // It goes on when the caller gives up, so no run is ever left half moved.
    let task = tokio::spawn({
        let shared = Arc::clone(shared);
        async move {
            let _one = if shared.budget.used() < limit {
                match shared.spilling.try_lock() {
                    Ok(one) => one,
                    Err(_) => return Ok(()),
                }
            } else {
                shared.spilling.lock().await
            };
            let used = shared.budget.used();
            if used < limit / 2 {
                return Ok(());
            }
            spill(&shared, used - limit / 4)
                .await
                .map_err(|e| shared.fail(e))
        }
    });
    task.await
        .unwrap_or_else(|e| Err(shared.fail(internal(format!("state spill: {e}")))))
}

/// Moves runs of at least `want` bytes to storage, or all there are. The caller holds `spilling`.
async fn spill(shared: &Shared, want: usize) -> Result<()> {
    let groups = pick(shared, want);
    let mut writes = Vec::with_capacity(groups.len());
    for (_, runs) in groups {
        let part = shared.next_part()?;
        writes.push(async move {
            let at = Stamp {
                epoch: EpochId(0),
                part,
            };
            let rows = sorted_rows(runs.iter().map(|(_, run)| run));
            // Range deletes alone move too, so that they do not stay in memory below newer spilled rows.
            let files = if rows.is_empty() {
                Vec::new()
            } else {
                let cuts = Vec::new();
                (shared.data)
                    .write(at, Fragment { rows, cuts }, shared.names())
                    .await
                    .map_err(|e| write_err("spill", &e))?
            };
            let owners = runs.iter().map(|(r, _)| r.id).collect();
            Ok::<_, KrishivError>((
                runs,
                Arc::new(Spill::new(part, files, owners, &shared.doomed)),
            ))
        });
    }
    // All of them move together: a run may never lie in memory below a spilled one.
    let written = try_join_all(writes).await?;
    let mut inner = lock(&shared.inner);
    inner.take_over(&shared.uses, &shared.budget);
    let mut freed = 0;
    let mut touched = BTreeMap::new();
    for (runs, spill) in &written {
        for (record, run) in runs {
            let mut state = lock(&record.state);
            let state = &mut *state;
            let place = (state.open_held.iter_mut())
                .chain(state.layers.iter_mut().flat_map(|l| &mut l.held))
                .find(|h| matches!(h, Held::Memory(r) if Arc::ptr_eq(r, run)));
            // Not there: the handle was closed and gave its bytes back.
            if let Some(place) = place {
                let ranges = Run {
                    rows: Vec::new(),
                    ranges: run.ranges.clone(),
                    bytes: run.range_bytes(),
                };
                freed += run.bytes - ranges.bytes;
                *place = Held::Spilled {
                    spill: Arc::clone(spill),
                    ranges: Arc::new(ranges),
                };
                touched.insert(record.id, Arc::clone(record));
            }
        }
    }
    for record in touched.values() {
        lock(&record.state).refresh(&inner.base, inner.sealed, &shared.uses);
    }
    drop(inner);
    shared.budget.release(freed);
    // A commit may wait for the runs that have moved.
    shared.announce();
    Ok(())
}

/// The runs to move, of the handles with the most bytes first. A handle gives all its runs, oldest first, so that
/// nothing older than a spilled row stays in memory. One that a seal works on gives only its open writes, and its next
/// commit waits until the older ones are gone (`Shared::commit`).
fn pick(shared: &Shared, want: usize) -> Groups {
    let inner = lock(&shared.inner);
    let mut sizes: Vec<(usize, &Arc<Record>)> = (inner.records.values())
        .map(|r| (lock(&r.state).movable_bytes(), r))
        .filter(|(bytes, _)| *bytes > 0)
        .collect();
    sizes.sort_unstable_by_key(|(bytes, r)| (std::cmp::Reverse(*bytes), r.id));
    let mut groups: Groups = BTreeMap::new();
    let mut picked = 0;
    for (bytes, record) in sizes {
        if picked >= want {
            break;
        }
        picked += bytes;
        let mut state = lock(&record.state);
        let state = &mut *state;
        // While a seal stores the oldest layer from memory, the newer layers stay there too.
        if state.layers.iter().all(|l| !l.sealing) {
            for layer in &state.layers {
                for held in &layer.held {
                    if let Held::Memory(run) = held {
                        let runs = groups.entry((Some(layer.epoch), false)).or_default();
                        runs.push((Arc::clone(record), Arc::clone(run)));
                    }
                }
            }
        }
        if !state.open.is_empty() {
            let run = Arc::new(state.open.take());
            state.open_held.insert(0, Held::Memory(Arc::clone(&run)));
            let runs = groups.entry((state.committed, true)).or_default();
            runs.push((Arc::clone(record), run));
        }
    }
    groups
}

/// Moves everything that can move, for tests.
#[cfg(test)]
pub(crate) async fn now(shared: &Shared) -> Result<()> {
    let _one = shared.spilling.lock().await;
    spill(shared, usize::MAX).await
}
