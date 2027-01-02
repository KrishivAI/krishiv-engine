// SPDX-License-Identifier: Apache-2.0
//! Reopening an instance in place (0.4 F14): a restart after a clean end goes on in the instance that wrote the
//! snapshot, without the clone, its pin on the parent and one more level of ancestry.
//!
//! An instance holds more than its last checkpoint as soon as something is written after it, and nothing in it tells
//! the two apart. So the caller must bring the proof, [`Restore::in_place`](crate::Restore): every handle's `close`
//! returned the snapshot that is restored now, and no other run started since.
//!
//! What is checked here is the rest: the snapshot is the whole of one instance of this state, the instance is still
//! there, and the files it reads beyond the checkpoint (of a compaction after the last commit) are whole. Where a check or the open fails, the caller clones, which is right in every case.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use ::slatedb::VersionedManifest;
use krishiv_types::stream::EpochId;
use object_store::path::Path;
use uuid::Uuid;

use super::handle_bytes::SlateHandle;
use super::retention::generation_of;
use super::{SLATEDB_FORMAT_VERSION, STATE_DIR, SlateDbBackend, SlateDbHandle, Unflushed, View};
use crate::backend::StateSlots;
use crate::snapshot::{StateNamespace, StateSnapshot};
use crate::verify::VerifyDepth;

/// The instance path `path`, if it is one of the state of `ns` over `groups`. It comes from a file, and a writer is
/// opened on it.
fn own_instance(ns: &StateNamespace, groups: &Range<u32>, path: &str) -> Option<Path> {
    let path = Path::parse(path).ok()?;
    let dir = Path::from_iter([
        STATE_DIR.to_owned(),
        ns.operator.to_string(),
        format!("{}-{}", groups.start, groups.end),
    ]);
    let mut below = path.prefix_match(&dir)?;
    let name = below.next()?;
    let last = below.next().is_none();
    drop(below);
    (last && generation_of(name.as_ref()).is_some()).then_some(path)
}

/// The epoch in the name `commit_epoch` gives a checkpoint.
fn epoch_of(name: Option<&str>) -> Option<EpochId> {
    name?.strip_prefix('e')?.parse().ok().map(EpochId)
}

impl SlateDbBackend {
    /// Whether a writer may go on in the instance with this manifest: it still has the checkpoint `id`, and no parent
    /// outside this root. A copied root's instance has one, and the writer would remove the pin that protects the
    /// original's files once it no longer reads them.
    fn goes_on(&self, manifest: &VersionedManifest, id: Uuid) -> bool {
        manifest.checkpoints().iter().any(|c| c.id == id)
            && self.foreign_parent_in(manifest).is_none()
    }

    /// The handle that goes on at `epoch` in the instance that wrote `snapshot` (decoded: `src`), or `None` where only
    /// a clone will do. `verify`: how deep to check the files the checkpoint does not name; with `None` there
    /// may be none.
    #[expect(
        clippy::too_many_arguments,
        reason = "the parts of one `open` call, already checked there"
    )]
    pub(super) async fn reopen(
        &self,
        ns: &StateNamespace,
        groups: &Range<u32>,
        slots: &StateSlots,
        epoch: EpochId,
        src: &SlateHandle,
        snapshot: &StateSnapshot,
        verify: Option<VerifyDepth>,
    ) -> Option<SlateDbHandle> {
        if src.groups != *groups || snapshot.format_version != SLATEDB_FORMAT_VERSION {
            return None;
        }
        let rel = own_instance(ns, groups, &src.path)?;
        let admin = Arc::new(self.admin(self.full(&rel)));
        // A writer creates an instance that is not there, so look before.
        let found = admin.read_manifest(None).await.ok()??;
        if !self.goes_on(&found, src.checkpoint) {
            return None;
        }
        let later = self.later_files(self.full(&rel), &found, src);
        let later = later.await.ok()?;
        match verify {
            Some(depth) => self.check_files(later, depth).await.ok()?,
            None if later.is_empty() => {}
            None => return None,
        }
        let db = self.open_writer(&rel).await.ok()?;
        // And after: a later run may have removed the instance in between. This one is then empty, never the state.
        let opened = db.manifest();
        let snap = db.snapshot().ok();
        let Some(snap) = snap.filter(|_| self.goes_on(&opened, src.checkpoint)) else {
            drop(db.close().await);
            return None;
        };
        let mut checkpoints: Vec<_> = opened
            .checkpoints()
            .iter()
            .filter_map(|c| Some((epoch_of(c.name.as_deref())?, c.id)))
            .filter(|(e, _)| *e <= epoch)
            .collect();
        checkpoints.sort_unstable_by_key(|(e, _)| *e);
        // The instance still holds the rows of these ranges: without them, deleted rows would come back.
        let pending = src.pending.clone();
        let hidden = Arc::new(pending.clone());
        let mut handle = SlateDbHandle {
            db,
            admin,
            releasing: None,
            rel,
            ns: ns.clone(),
            groups: groups.clone(),
            slots: slots.clone(),
            retire: true,
            snapshots: VecDeque::from([(epoch, View { snap, hidden })]),
            called: VecDeque::from([epoch]),
            stored: None,
            checkpoints: checkpoints.into(),
            history_complete: false,
            depth: src.depth,
            pending,
            range_deletes: self.range_deletes_per_commit,
            min_range_deletes: self.range_deletes_per_commit,
            buffer: Vec::new(),
            buffered: 0,
            unflushed: Unflushed {
                rows: 0,
                max: self.max_unflushed_rows,
                wrote: false,
            },
            invalid: None,
            broken: None,
            closed: false,
        };
        // A snapshot from a manifest has no size, and an idle commit returns it again.
        let bytes = handle.stored_bytes();
        handle.stored = Some(snapshot.clone().with_stored_bytes(bytes));
        Some(handle)
    }
}

#[cfg(test)]
mod tests;
