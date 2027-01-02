// SPDX-License-Identifier: Apache-2.0
//! A stream sink's table put back to an earlier snapshot (`P4-FEB-1-writer-token.md` §4), the
//! [`MvSink::restore`](krishiv_exec::mv_table::MvSink::restore) of [`IcebergMvTable`].
//!
//! One commit does all of it: a new snapshot on the sink's branch whose parent is the restored
//! snapshot and whose manifest list names that snapshot's manifests, its summary carrying the
//! sink's mark at the restored epoch and the start's writer token, and the token's table property.
//! The commit is made on a table whose head is still that snapshot too, so it always shows that
//! this start took the table over. The branch moves with it, so a commit an older run has in
//! flight loses its base, reads the token again and is refused.
//!
//! - The snapshots after the restored one leave the branch's ancestry, and with them their marks:
//!   the newest mark is the restore's own, so the epochs after it are written again.
//! - Everything after the restored snapshot is undone, other writers' commits too, those that
//!   land while the restore is retried included (as `RESTORE TABLE` does).
//! - The restored snapshot's schema is made current again. A partition or sort field over a
//!   column it lacks is refused, one that lands while the restore is retried too.
//! - The restored snapshot must not hold a later epoch of the sink than the start's. The newest
//!   mark in its ancestry tells; when an expired ancestor comes first, the restore is refused.
//! - The operation is `overwrite`: files leave the branch and none is added.
//! - A repeated restore of the same start (scope, sink, token, generation, ref, snapshot) finds
//!   the first by its idempotency key and answers `NoOp`.

use std::collections::HashSet;
use std::sync::Arc;

use iceberg::spec::{Snapshot, TableMetadata};
use krishiv_common::error::{KrishivError, KrishivTimeTravelNotFound, KrishivUnsupportedFeature};
use krishiv_exec::mv_table::{MetadataChange, MvCommit, SinkCommit, TableCheck, TableVersion};

use super::append::{IDEMPOTENCY_KEY_PROP, WRITE_ID_PROP, WriteIds, write_new_manifests};
use super::commit::{CommitContext, commit_validated};
use super::mv::{IcebergMvTable, head_id, internal, mark_of, version_at};
use super::mv_sink::summary_of;
use super::sink::{random_uuid, snapshot_id};
use super::validate::{Validation, ref_ancestry};

fn refused(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

impl IcebergMvTable {
    /// Puts the sink's branch back to the snapshot `to` names (module docs).
    pub(super) async fn run_restore(
        &self,
        commit: &MvCommit,
        table_id: &str,
        to: &TableVersion,
    ) -> Result<SinkCommit, KrishivError> {
        let w = self.writer()?;
        let table = self.committer.name();
        let Some(fence) = commit.fence().filter(|f| f.token().is_some()) else {
            return Err(refused(format!(
                "restoring the Iceberg table {table} for a stream without a writer token"
            )));
        };
        let TableVersion::Iceberg {
            table_uuid,
            ref_name,
            snapshot_id: Some(target),
        } = to
        else {
            return Err(refused(format!(
                "restoring the Iceberg table {table} to a version without a snapshot"
            )));
        };
        if *ref_name != self.ref_name {
            return Err(internal(format!(
                "the restore of the Iceberg table {table} names the ref {ref_name}, its sink \
                 writes {}",
                self.ref_name
            )));
        }
        let base = self.committer.load(true).await?;
        let uuid = base.uuid().to_string();
        if [table_id.trim(), table_uuid.as_str()]
            .iter()
            .any(|id| !uuid.eq_ignore_ascii_case(id))
        {
            let head = version_at(&base, &self.ref_name, head_id(&base, &self.ref_name)?);
            return Ok(SinkCommit::NotClean(TableCheck::MetadataChanged {
                version: head.clone(),
                head,
                change: MetadataChange::TableReplaced,
                writer: None,
            }));
        }
        let mut validation = Validation {
            fence: Some(fence.clone()),
            ..Validation::none()
        };
        // Before the search by key: a replaced start does not learn "already done".
        validation.admit_fence(&base, &table)?;
        let restored = base.snapshot_by_id(*target).ok_or_else(|| {
            KrishivError::from(KrishivTimeTravelNotFound {
                message: format!("Cannot restore to unknown snapshot id: {target}"),
            })
        })?;
        check_mark(&base, restored, commit, &table)?;
        let schema = restored.schema_id().and_then(|id| base.schema_by_id(id));
        validation.restoring = schema.map(|s| (*target, Arc::clone(s)));
        validation.admit_layout(&base, &table)?;
        let schema = schema.map(|s| s.as_ref().clone());

        let write_id = random_uuid();
        let mut new = write_new_manifests(
            &w.file_io,
            &base,
            Vec::new(),
            snapshot_id(&base),
            &random_uuid(),
            &mut Vec::new(),
        )
        .await?;
        new.restores = Some(*target);
        new.schema = schema;
        new.properties.push((fence.property(), fence.to_text()));
        let key = format!(
            "restore:{}={}:{}:{target}",
            fence.property(),
            fence.to_text(),
            self.ref_name
        );
        let (query_id, extra) = summary_of(commit);
        let ids = WriteIds {
            branch: &self.ref_name,
            write_id: &write_id,
            query_id: Some(&query_id),
            idempotency_key: Some(&key),
            extra: &extra,
        };
        let cx = CommitContext {
            io: &w.file_io,
            clock: w.clock.as_ref(),
            max_metadata_bytes: w.max_metadata_bytes,
        };
        let m = commit_validated(
            self.committer.as_ref(),
            cx,
            &base,
            &mut new,
            ids,
            &validation,
        )
        .await?;
        let by = |prop: &str, value: &str| {
            m.snapshots()
                .find(|s| {
                    let props = &s.summary().additional_properties;
                    props.get(prop).is_some_and(|v| v == value)
                })
                .map(|s| s.snapshot_id())
        };
        if let Some(id) = by(WRITE_ID_PROP, &write_id) {
            return Ok(SinkCommit::Committed {
                version: version_at(&m, &self.ref_name, Some(id)),
            });
        }
        // The key is looked up in the whole table: the restore it finds counts only while the
        // branch still goes on from it.
        by(IDEMPOTENCY_KEY_PROP, &key)
            .filter(|id| ref_ancestry(&m, &self.ref_name).contains(id))
            .map(|id| SinkCommit::NoOp {
                version: version_at(&m, &self.ref_name, Some(id)),
            })
            .ok_or_else(|| {
                internal(format!(
                    "the Iceberg table {table} was restored to snapshot {target} by this start \
                     before, and its branch {} has been moved off that restore since",
                    self.ref_name
                ))
            })
    }
}

/// Refuses a snapshot that holds an epoch of `commit`'s sink above `commit`'s, or may hold one in
/// expired history: the start would write that epoch's rows a second time.
fn check_mark(
    m: &TableMetadata,
    restored: &Snapshot,
    commit: &MvCommit,
    table: &str,
) -> Result<(), KrishivError> {
    let mut at = restored;
    let mut seen = HashSet::new();
    loop {
        if !seen.insert(at.snapshot_id()) {
            return Err(refused(format!(
                "restoring the Iceberg table {table} to snapshot {}, whose ancestors form a \
                 cycle, so the epochs of the stream it holds cannot be checked",
                restored.snapshot_id()
            )));
        }
        if let Some((mark, epoch)) = mark_of(at)
            && mark == *commit.mark()
        {
            if epoch > commit.epoch() {
                return Err(refused(format!(
                    "restoring the Iceberg table {table} to snapshot {}, which holds epoch \
                     {epoch} of the stream, for a start after epoch {}",
                    restored.snapshot_id(),
                    commit.epoch()
                )));
            }
            return Ok(());
        }
        let Some(id) = at.parent_snapshot_id() else {
            return Ok(());
        };
        at = m.snapshot_by_id(id).ok_or_else(|| {
            refused(format!(
                "restoring the Iceberg table {table} to snapshot {}, whose ancestor {id} has \
                 expired, so the epochs of the stream it holds cannot be checked",
                restored.snapshot_id()
            ))
        })?;
    }
}
