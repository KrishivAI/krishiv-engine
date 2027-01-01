// SPDX-License-Identifier: Apache-2.0
//! What an Iceberg commit did, as the sinks report it (`write.outcome`, design
//! `0.4-commit-protocol.md` §8.3): read from the metadata the commit returned, never from the
//! table's current state looked up later.

use iceberg::spec::{Snapshot, TableMetadata};
use krishiv_exec::planner::{SkipReason, TableVersion, TableWriteOutcome};

use super::append::carries_key;

fn version(table: &TableMetadata, branch: &str, snapshot_id: Option<i64>) -> TableVersion {
    TableVersion::Iceberg {
        table_uuid: table.uuid().to_string(),
        ref_name: branch.to_owned(),
        snapshot_id,
    }
}

/// The snapshot of `table` that is the statement's write of the idempotency key `key` to
/// `branch` (E34, [`carries_key`]): the lowest id, as the commit loop picks.
fn keyed<'t>(table: &'t TableMetadata, branch: &str, key: Option<&str>) -> Option<&'t Snapshot> {
    let key = key?;
    table
        .snapshots()
        .map(AsRef::as_ref)
        .filter(|s| carries_key(s, key, branch))
        .min_by_key(|s| s.snapshot_id())
}

/// The outcome of a statement whose key `base` already holds for `branch`: `None` when no
/// snapshot has it.
pub(crate) fn deduplicated(
    base: &TableMetadata,
    branch: &str,
    key: Option<&str>,
) -> Option<TableWriteOutcome> {
    keyed(base, branch, key).map(|s| TableWriteOutcome::Deduplicated {
        version: version(base, branch, Some(s.snapshot_id())),
    })
}

/// The outcome of a commit loop that returned `table` for the staged snapshot `snapshot_id`:
/// that snapshot when it landed, else the one an earlier attempt landed under the same key.
/// `None` when neither is in `table`.
pub(crate) fn landed(
    table: &TableMetadata,
    branch: &str,
    snapshot_id: i64,
    key: Option<&str>,
) -> Option<TableWriteOutcome> {
    let Some(s) = table.snapshot_by_id(snapshot_id) else {
        return deduplicated(table, branch, key);
    };
    let props = &s.summary().additional_properties;
    let count = |name: &str| {
        props
            .get(name)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    Some(TableWriteOutcome::Committed {
        version: version(table, branch, Some(snapshot_id)),
        rows: None,
        files_added: count("added-data-files").saturating_add(count("added-delete-files")),
        files_removed: count("deleted-data-files").saturating_add(count("removed-delete-files")),
        bytes_added: props.get("added-files-size").and_then(|v| v.parse().ok()),
    })
}

/// The outcome of a write that had nothing to commit on `base`.
pub(crate) fn skipped(base: &TableMetadata, branch: &str) -> TableWriteOutcome {
    TableWriteOutcome::Skipped {
        reason: SkipReason::EmptyCommit,
        base: version(
            base,
            branch,
            base.snapshot_for_ref(branch).map(|s| s.snapshot_id()),
        ),
    }
}
