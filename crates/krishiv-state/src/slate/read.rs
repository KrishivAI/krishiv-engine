// SPDX-License-Identifier: Apache-2.0
//! [`SnapshotSource`] of the SlateDB backend: a `DbReader` on the snapshot's own checkpoint.
//!
//! In `DbReaderMode::Checkpoint` SlateDB only looks the checkpoint up in the instance's latest manifest and reads the
//! manifest version it names: it makes no checkpoint, writes no manifest and polls nothing. So a read needs no write
//! access, and a writer of the instance does not notice it. It does not pin the files either: once retention has
//! removed the checkpoint, a read still going on fails.

use std::ops::Range;
use std::sync::Arc;

use ::slatedb::config::{DbReaderOptions, ScanOptions};
use ::slatedb::db_cache::DbCache;
use ::slatedb::{DbIterator, DbReader, DbReaderMode};
use bytes::Bytes;
use futures::stream::{self, StreamExt as _};
use krishiv_memory::MemoryPool;
use object_store::ObjectStore;
use object_store::path::Path;
use uuid::Uuid;

use super::{SlateDbBackend, check_snapshot, load_err};
use crate::cache::{StateCache, StateCacheClaim};
use crate::key::{StateSlot, key_group_of, slot_end, slot_of, slot_start};
use crate::read::{SnapshotRows, SnapshotSource};
use crate::snapshot::{KeyGroup, StateSnapshot, overlap};
use crate::verify::{VerifyDepth, VerifyError};

/// Retries of one failed store request; SlateDB's default has no end.
const STORE_RETRIES: u32 = 8;

/// Bytes one scan request asks for. A scan reads a state from end to end, and SlateDB's default is a request per block.
const READ_AHEAD_BYTES: usize = 1 << 20;

/// The block cache of a [`snapshot_source`]. A scan asks for each block once, so it only holds the indexes and filters.
const CACHE_BYTES: u64 = 8 << 20;

/// Reads the snapshots that a SlateDB backend keeps under `root` in `store`, for a reader that is not the query: no
/// instance is opened and nothing is written, so a store that only reads is enough. While a read is open its small
/// block cache counts in `pool`; the cache of the engine's queries is not touched.
#[must_use]
pub fn snapshot_source(
    store: Arc<dyn ObjectStore>,
    root: Path,
    pool: Arc<dyn MemoryPool>,
) -> Arc<dyn SnapshotSource> {
    Arc::new(SlateDbBackend {
        store,
        root,
        cache: StateCache::new(CACHE_BYTES, Some(pool)),
        // The rest is for writers, which this backend never opens.
        max_unflushed_bytes: 0,
        instance_ids: Arc::new(|| Uuid::new_v4().as_u128()),
        tune: None,
        max_unflushed_rows: 0,
        range_deletes_per_commit: 1,
        #[cfg(feature = "test-slatedb")]
        simulation: None,
        passes: Arc::default(),
    })
}

/// What a read of one state needs.
struct Plan {
    backend: SlateDbBackend,
    snapshot: StateSnapshot,
    groups: Range<u32>,
    slot: StateSlot,
}

/// An open scan. The fields drop in order: the iterator, its reader, and the memory of their blocks.
struct Open {
    plan: Plan,
    rows: DbIterator,
    reader: DbReader,
    _cache: StateCacheClaim,
}

enum State {
    Start(Box<Plan>),
    Open(Box<Open>),
}

impl SnapshotSource for SlateDbBackend {
    fn rows(&self, snapshot: &StateSnapshot, groups: Range<u32>, slot: StateSlot) -> SnapshotRows {
        let plan = Plan {
            backend: self.clone(),
            snapshot: snapshot.clone(),
            groups: overlap(&groups, &snapshot.groups),
            slot,
        };
        stream::try_unfold(State::Start(Box::new(plan)), |state| async move {
            let mut open = match state {
                State::Start(plan) => match plan.open().await? {
                    Some(open) => Box::new(open),
                    None => return Ok(None),
                },
                State::Open(open) => open,
            };
            match open.next().await {
                Ok(Some(row)) => Ok(Some((row, State::Open(open)))),
                Ok(None) => {
                    let Open {
                        rows,
                        reader,
                        _cache,
                        ..
                    } = *open;
                    drop(rows);
                    // Every row was read: a failed close loses nothing.
                    let _ = reader.close().await;
                    Ok(None)
                }
                Err(e) => Err(open.plan.failed(&e).await),
            }
        })
        .boxed()
    }
}

impl Plan {
    /// The scan over the slot's rows, or `None` when there is no group to read.
    async fn open(self) -> Result<Option<Open>, VerifyError> {
        let handle = match check_snapshot(&self.snapshot.namespace, &self.snapshot) {
            Ok(handle) => handle,
            // The check of the snapshot says whether it is damage or another build's.
            Err(e) => {
                let depth = VerifyDepth::Structure;
                let check = self.backend.verify_snapshot(&self.snapshot, depth).await;
                return Err(check.err().unwrap_or(VerifyError::Store(e)));
            }
        };
        let bounds = KeyGroup::new(self.groups.start)
            .zip(self.groups.end.checked_sub(1).and_then(KeyGroup::new))
            .filter(|_| !self.groups.is_empty());
        let Some((first, last)) = bounds else {
            return Ok(None);
        };
        let cache = self.backend.cache.claim().map_err(VerifyError::Store)?;
        let options = DbReaderOptions {
            // The instances run without a WAL.
            skip_wal_replay: true,
            object_store_max_retries: Some(STORE_RETRIES),
            ..DbReaderOptions::default()
        };
        let path = self.backend.full(&Path::from(handle.path.as_str()));
        let builder = DbReader::builder(path, Arc::clone(&self.backend.store))
            .with_reader_mode(DbReaderMode::Checkpoint(handle.checkpoint))
            .with_options(options)
            .with_db_cache(
                Arc::clone(&self.backend.cache) as Arc<dyn DbCache>,
                self.backend.cache.next_scope(),
            );
        #[cfg(feature = "test-slatedb")]
        let builder = match &self.backend.simulation {
            Some(sim) => builder
                .with_system_clock(Arc::clone(&sim.clock))
                .with_seed(sim.seed),
            None => builder,
        };
        let reader = match builder.build().await {
            Ok(reader) => reader,
            Err(e) => return Err(self.failed(&e).await),
        };
        let range = slot_start(first, self.slot)..slot_end(last, self.slot);
        let scan = ScanOptions::default().with_read_ahead_bytes(READ_AHEAD_BYTES);
        match reader.scan_with_options(range, &scan).await {
            Ok(rows) => Ok(Some(Open {
                plan: self,
                rows,
                reader,
                _cache: cache,
            })),
            Err(e) => Err(self.failed(&e).await),
        }
    }

    /// Why the read failed with `e`. SlateDB's error does not tell a removed or damaged file from a store failure; the
    /// check of the snapshot does.
    async fn failed(&self, e: &::slatedb::Error) -> VerifyError {
        let check = self
            .backend
            .verify_snapshot(&self.snapshot, VerifyDepth::Structure);
        match check.await {
            Err(why) => why,
            Ok(()) if e.kind() == ::slatedb::ErrorKind::Data => VerifyError::Damaged {
                file: format!("state snapshot of {:?}", self.snapshot.namespace),
                cause: e.to_string(),
            },
            Ok(()) => {
                let what = format!("read of {:?}", self.snapshot.namespace);
                VerifyError::Store(load_err(&what, e))
            }
        }
    }
}

impl Open {
    /// The next row of the slot. A key group holds the rows of every state of the operator, so the scan jumps over those
    /// of the other slots.
    async fn next(&mut self) -> Result<Option<(Bytes, Bytes)>, ::slatedb::Error> {
        let wanted = self.plan.slot;
        while let Some(row) = self.rows.next().await? {
            let place = key_group_of(&row.key).zip(slot_of(&row.key));
            let Some((group, slot)) = place else {
                continue;
            };
            let to = match slot.cmp(&wanted) {
                std::cmp::Ordering::Equal => return Ok(Some((row.key, row.value))),
                std::cmp::Ordering::Less => slot_start(group, wanted),
                std::cmp::Ordering::Greater => {
                    let next = u32::from(group.get()) + 1;
                    match KeyGroup::new(next).filter(|_| next < self.plan.groups.end) {
                        Some(next) => slot_start(next, wanted),
                        None => return Ok(None),
                    }
                }
            };
            self.rows.seek(to).await?;
        }
        Ok(None)
    }
}
