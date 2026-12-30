// SPDX-License-Identifier: Apache-2.0
//! The restore commit of a rewind on Iceberg (design `0.4-M4-rewind.md` §3): one `overwrite`
//! snapshot whose parent is the head and whose manifest list names the target snapshot's
//! manifests, so the table reads as the target did and its history stays.
//!
//! - The target's own manifest list file is not reused: the new one gives v3 its row range (from
//!   the current `next-row-id` on every attempt; a manifest written before a v2 to v3 upgrade
//!   gets row ids assigned). No data file, delete file or manifest is written, so a failed commit
//!   deletes its manifest lists only, never a file of the target's.
//! - The same commit makes the target's schema current and puts back the properties a full refresh
//!   does ([`MvWriter::table_properties`](super::mv_sink::MvWriter)). The sort order is left as it
//!   is, as a full refresh leaves it (P4-T043).
//! - The default partition spec stays the table's: nothing Krishiv commits to an MV table changes
//!   it, and another partitioning replaces the table, which is refused here. A default spec whose
//!   source column the target's schema lacks is refused, as a full refresh refuses it.
//! - The commit is only right on the planned head: any other commit on the branch, an append too,
//!   ends it (`Validation::exact_head`) and the answer is [`RestoreOutcome::HeadMoved`].
//! - The mark stands under [`ICEBERG_REWIND`] in the summary, never under the sink's keys, so the
//!   sink's own lookup does not take a restore for an epoch's write.
//! - A target snapshot that is no longer in the metadata is `HistoryExpired`. A restore that has
//!   landed does not need it: the head's manifest list keeps the target's files referenced.

use iceberg::spec::TableMetadata;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{ICEBERG_REWIND, RestoreOutcome, RestoreRequest, TableCheck};

use super::append::{NewManifests, WRITE_ID_PROP, WriteIds};
use super::commit::{CommitContext, commit_validated};
use super::mv::{IcebergMvTable, head_id, internal, newest_rewind, version_at};
use super::mv_sink::{refused_head, refused_unrecognized, unbindable_default_spec};
use super::sink::{random_uuid, snapshot_id};
use super::validate::Validation;

impl IcebergMvTable {
    /// Whether `metadata` already answers `req`: its restore has landed, the table is another one,
    /// or the head is not the planned one. `None`: the head is as planned.
    fn restore_settled(
        &self,
        metadata: &TableMetadata,
        req: &RestoreRequest,
    ) -> Result<Option<RestoreOutcome>, KrishivError> {
        // Another table first: a mark in it is not this member's.
        let refused = refused_head(metadata, &self.ref_name, &req.table_id)?;
        if !metadata
            .uuid()
            .to_string()
            .eq_ignore_ascii_case(req.table_id.trim())
        {
            return Ok(refused.map(RestoreOutcome::NotClean));
        }
        if let Some(own) = newest_rewind(metadata, &self.ref_name, &req.mark)? {
            return Ok(Some(RestoreOutcome::NoOp {
                version: own.version,
            }));
        }
        let head = head_id(metadata, &self.ref_name)?;
        if head != self.head_snapshot(&req.head)? {
            return Ok(Some(RestoreOutcome::HeadMoved {
                head: version_at(metadata, &self.ref_name, head),
            }));
        }
        Ok(refused.map(RestoreOutcome::NotClean))
    }

    /// [`MvSink::restore`](krishiv_exec::mv_table::MvSink::restore).
    pub(super) async fn run_restore(
        &self,
        req: &RestoreRequest,
    ) -> Result<RestoreOutcome, KrishivError> {
        let w = self.writer()?;
        let base = self.committer.load(true).await?;
        if let Some(settled) = self.restore_settled(&base, req)? {
            return Ok(settled);
        }
        let head = head_id(&base, &self.ref_name)?;
        let target = self.head_snapshot(&req.target)?;
        if target == head {
            return Ok(RestoreOutcome::Unchanged {
                version: version_at(&base, &self.ref_name, head),
            });
        }
        let Some(target) = target else {
            return Err(internal(format!(
                "a rewind of the Iceberg table {} names no snapshot to restore",
                self.committer.name()
            )));
        };
        let Some(snapshot) = base.snapshot_by_id(target) else {
            return Ok(RestoreOutcome::NotClean(TableCheck::HistoryExpired {
                head: version_at(&base, &self.ref_name, head),
            }));
        };
        let schema = match snapshot.schema_id() {
            Some(id) => base.schema_by_id(id).ok_or_else(|| {
                internal(format!(
                    "the snapshot {target} of the Iceberg table {} cites the schema {id}, which \
                     the metadata does not have",
                    self.committer.name()
                ))
            })?,
            None => base.current_schema(),
        };
        if let Some(what) = unbindable_default_spec(&base, schema) {
            return Ok(RestoreOutcome::NotClean(refused_unrecognized(
                &base,
                &self.ref_name,
                what,
            )?));
        }

        let schema = schema.as_ref().clone();
        let set_schema = schema.as_struct().clone();
        let mut new = NewManifests::restore(snapshot_id(&base), random_uuid(), target, schema);
        new.properties = w.table_properties();
        let write_id = random_uuid();
        let extra = [(ICEBERG_REWIND, req.mark.to_string())];
        let ids = WriteIds {
            branch: &self.ref_name,
            write_id: &write_id,
            query_id: None,
            idempotency_key: None,
            extra: &extra,
        };
        let cx = CommitContext {
            io: &w.file_io,
            clock: w.clock.as_ref(),
            max_metadata_bytes: w.max_metadata_bytes,
        };
        let validation = Validation {
            exact_head: true,
            no_required_fields: true,
            staged_schema_id: Some(base.current_schema_id()),
            ..Validation::none()
        };
        let committed = commit_validated(
            self.committer.as_ref(),
            cx,
            &base,
            &mut new,
            ids,
            &validation,
        )
        .await;
        let m = match committed {
            Ok(m) => m,
            // The head moved, or another run of this rewind landed first. Any other failure, an
            // unknown outcome above all, stays an error: the caller looks the mark up.
            Err(e) if e.error_class() == ErrorClass::KrishivIcebergCommitConflict => {
                let now = self.committer.load(true).await?;
                return self.restore_settled(&now, req)?.ok_or(e);
            }
            Err(e) => return Err(e),
        };
        let ours = m
            .snapshots()
            .find(|s| s.summary().additional_properties.get(WRITE_ID_PROP) == Some(&write_id))
            .ok_or_else(|| {
                internal(format!(
                    "the restore of the Iceberg table {} committed, but its snapshot is not in \
                     the metadata",
                    self.committer.name()
                ))
            })?;
        // As for a full refresh: no requirement can see a foreign `add-schema` that took the id.
        let cited = ours.schema_id().and_then(|id| m.schema_by_id(id));
        if cited.is_none_or(|c| *c.as_struct() != set_schema) {
            return Err(internal(format!(
                "the restore of the Iceberg table {} committed, but its snapshot {} cites another \
                 schema than the one it set (a concurrent schema change took the id)",
                self.committer.name(),
                ours.snapshot_id()
            )));
        }
        Ok(RestoreOutcome::Committed {
            version: version_at(&m, &self.ref_name, Some(ours.snapshot_id())),
        })
    }
}
