// SPDX-License-Identifier: Apache-2.0
//! Spilling: when the budget runs full, the largest buffers go to storage before their epoch is sealed
//! (`docs/own-store.md`, 3.4). Until a seal names the files, a crash leaves only garbage.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::try_join_all;
use krishiv_common::error::KrishivError;
use krishiv_types::stream::EpochId;

use super::buffer::{Run, cut_bytes, cuts_of};
use super::shared::{Held, Record, Shared, Spill, lock, sorted_rows, write_err};
use super::types::{Cut, CutStamp, Fragment, Stamp};
use super::version::sort_block;
use crate::backend::{Result, internal};

/// Which rows may share a file, in the order of their age inside one handle: those committed for an epoch, then those
/// written after it. The seal gives all of them one epoch.
type Mark = (Option<EpochId>, bool);

/// The range deletes of spills that are in memory, and the handle of each.
type Kept = Vec<(Arc<Record>, Arc<[Cut]>)>;

/// The runs that share files.
type Groups = BTreeMap<Mark, Vec<(Arc<Record>, Arc<Run>)>>;

/// Makes room if the budget is half full and at least an eighth of it can move. If it is full, waits until that is done.
/// The range deletes of spills leave only once the budget is full and they alone take half of it: then there is too little
/// room for other writes, and every flush would make a small file.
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
            if used < limit / 2 || (used < limit && movable(&shared) < limit / 8) {
                return Ok(());
            }
            let moved = async {
                spill(&shared, used - limit / 4).await?;
                // The real limit, also in tests whose writes spill earlier.
                let limit = shared.budget.limit();
                if used < limit {
                    return Ok(());
                }
                spill_cuts(&shared, limit / 2).await
            };
            moved.await.map_err(|e| shared.fail(e))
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
            let spill = Arc::new(Spill::new(part, files, owners, &shared.doomed));
            Ok::<_, KrishivError>((runs, spill))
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
                let cuts = cuts_of(&run.ranges, CutStamp::OfFile { part: spill.part });
                freed += run.bytes.saturating_sub(cut_bytes(&cuts));
                *place = Held::Spilled {
                    spill: Arc::clone(spill),
                    cuts: cuts.into(),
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

/// Moves the range deletes of all spills to files, if they take at least `least` bytes. They would fill the budget until
/// the seal. Those files have no rows, so merges can join them without memory.
/// The caller holds `spilling`.
async fn spill_cuts(shared: &Shared, least: usize) -> Result<()> {
    let groups = pick_cuts(shared);
    let all = groups.values().flatten();
    if all.map(|(_, cuts)| cut_bytes(cuts)).sum::<usize>() < least {
        return Ok(());
    }
    for kept in groups.into_values() {
        // Newer than the spills, as a file has to be than its cuts.
        let part = shared.next_part()?;
        let at = Stamp {
            epoch: EpochId(0),
            part,
        };
        let mut cuts: Vec<Cut> = kept.iter().flat_map(|(_, c)| c.iter().cloned()).collect();
        sort_block(&mut cuts);
        let rows = Vec::new();
        let files = (shared.data)
            .write(at, Fragment { rows, cuts }, shared.names())
            .await
            .map_err(|e| write_err("spill", &e))?;
        let mut owners: Vec<u64> = kept.iter().map(|(r, _)| r.id).collect();
        owners.dedup();
        let spill = Arc::new(Spill::new(part, files, owners, &shared.doomed));
        let mut freed = 0;
        let mut inner = lock(&shared.inner);
        inner.take_over(&shared.uses, &shared.budget);
        for of_record in kept.chunk_by(|(a, _), (b, _)| a.id == b.id) {
            let Some((record, _)) = of_record.first() else {
                continue;
            };
            let mut state = lock(&record.state);
            let state = &mut *state;
            // A commit may have made a layer of the open writes. A closed handle gave its bytes back.
            let lists = std::iter::once(&mut state.open_held)
                .chain(state.layers.iter_mut().map(|l| &mut l.held));
            for held in lists {
                let mut first = None;
                for (i, h) in held.iter_mut().enumerate() {
                    if let Held::Spilled { cuts, .. } = h
                        && of_record.iter().any(|(_, moved)| Arc::ptr_eq(moved, cuts))
                    {
                        freed += cut_bytes(cuts);
                        *cuts = Arc::default();
                        first.get_or_insert(i);
                    }
                }
                if let Some(i) = first {
                    let (spill, cuts) = (Arc::clone(&spill), Arc::default());
                    held.insert(i, Held::Spilled { spill, cuts });
                }
            }
            state.refresh(&inner.base, inner.sealed, &shared.uses);
        }
        drop(inner);
        shared.budget.release(freed);
    }
    Ok(())
}

/// The range deletes that [`spill_cuts`] moves, those of a handle together. A seal writes those it works on itself.
fn pick_cuts(shared: &Shared) -> BTreeMap<Mark, Kept> {
    let inner = lock(&shared.inner);
    let mut groups: BTreeMap<Mark, Kept> = BTreeMap::new();
    for record in inner.records.values() {
        let state = lock(&record.state);
        let layers = state.layers.iter().filter(|l| !l.sealing);
        let layers = layers.map(|l| ((Some(l.epoch), false), &l.held));
        for (mark, held) in layers.chain([((state.committed, true), &state.open_held)]) {
            for h in held {
                if let Held::Spilled { cuts, .. } = h
                    && !cuts.is_empty()
                {
                    let kept = groups.entry(mark).or_default();
                    kept.push((Arc::clone(record), Arc::clone(cuts)));
                }
            }
        }
    }
    groups
}

/// What a spill could move.
fn movable(shared: &Shared) -> usize {
    let inner = lock(&shared.inner);
    (inner.records.values())
        .map(|r| lock(&r.state).movable_bytes())
        .sum()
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
    spill(shared, usize::MAX).await?;
    spill_cuts(shared, 1).await
}
