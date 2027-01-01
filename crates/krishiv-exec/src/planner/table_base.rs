// SPDX-License-Identifier: Apache-2.0
//! The table state a write was planned against and what it reports back
//! (design `0.4-commit-protocol.md` §4 and §8.3): [`TableBase`] (the pinned
//! version, schema and spec ids), [`ReadContext`] (what the statement read of
//! its own target, for the format's conflict check) and [`TableWriteOutcome`]
//! (committed, deduplicated or skipped), whose compact JSON is the
//! `write.outcome` metric of a `TableWrite` node.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, PoisonError};

use krishiv_plan::Expr;
use serde_json::Value;

use crate::metrics::{ExtraMetrics, Metric};

/// The name of the operator metric that carries a write's [`TableWriteOutcome`].
pub const WRITE_OUTCOME_METRIC: &str = "write.outcome";

/// The name of the operator metric that carries the id of the table written, when the outcome's
/// [`TableVersion`] does not (Delta's `metaData.id`).
pub const WRITE_TABLE_UUID_METRIC: &str = "write.table_uuid";

/// Identifies one state of a table (commit protocol §4). Distinct from the
/// user-facing time-travel spec.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TableVersion {
    /// No table yet: the write creates it. Also every request's default until the session
    /// pins a base (`with_base`), and what a plan encoded without one decodes to: a sink must
    /// not read it as "the table must not exist" before the session pins every write's base.
    Absent,
    /// An Iceberg table at a ref.
    Iceberg {
        /// `table-uuid` of the table metadata.
        table_uuid: String,
        /// The ref the write targets (`main` unless a branch is named).
        ref_name: String,
        /// The ref's snapshot; `None` for an empty table or a ref the write creates.
        snapshot_id: Option<i64>,
    },
    /// A Delta table at a version.
    Delta {
        /// The table version.
        version: u64,
    },
}

/// The isolation level of an Iceberg row-level write
/// (`write.{delete,update,merge}.isolation-level`), read when the write is planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Isolation {
    /// `serializable` (the default).
    Serializable,
    /// `snapshot`.
    Snapshot,
}

/// The table as the planner pinned it (ADR 0037); always present in a write request.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TableBase {
    /// The pinned state.
    pub version: TableVersion,
    /// Iceberg schema id the input was bound to; `None` for Delta.
    pub schema_id: Option<i32>,
    /// Iceberg partition spec id; `None` for Delta.
    pub spec_id: Option<i32>,
    /// Iceberg format version at the pin.
    pub format_version: Option<u8>,
    /// Delta `metaData.id` (the table's identity, not its schema).
    pub metadata_id: Option<String>,
    /// Row-level writes only: the isolation level read at planning.
    pub isolation: Option<Isolation>,
}

impl TableBase {
    /// A base at `version` with no ids, format version or isolation.
    #[must_use]
    pub fn new(version: TableVersion) -> Self {
        Self {
            version,
            schema_id: None,
            spec_id: None,
            format_version: None,
            metadata_id: None,
            isolation: None,
        }
    }
}

/// The files a statement read from its target.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadFiles {
    /// Exactly these file paths, each once.
    Exact(Vec<String>),
    /// Not known: every file counts as read.
    Unknown,
}

/// What a statement read from its own target, at the base (commit protocol §4, X3).
/// A request without one did not scan its target.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ReadContext {
    /// The OR over every scan of the target; `None` = some scan read the whole table.
    pub filter: Option<Arc<Expr>>,
    /// The union of the files every scan read.
    pub files: ReadFiles,
}

impl ReadContext {
    /// A read of `files` under `filter`.
    #[must_use]
    pub fn new(filter: Option<Arc<Expr>>, files: ReadFiles) -> Self {
        Self { filter, files }
    }
}

/// Rows a write changed, Spark's counts per action (commit protocol §8.3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct WriteRows {
    /// Append and overwrite: input rows written; MERGE: inserted.
    pub inserted: u64,
    /// UPDATE and MERGE matched-update.
    pub updated: u64,
    /// DELETE and MERGE matched-delete.
    pub deleted: u64,
}

impl WriteRows {
    /// The given counts.
    #[must_use]
    pub fn new(inserted: u64, updated: u64, deleted: u64) -> Self {
        Self {
            inserted,
            updated,
            deleted,
        }
    }

    /// Spark's `num_affected_rows`: the sum, `None` when it overflows.
    #[must_use]
    pub fn affected(&self) -> Option<u64> {
        self.inserted
            .checked_add(self.updated)?
            .checked_add(self.deleted)
    }
}

/// Why a write made no commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SkipReason {
    /// The commit would have carried nothing but bookkeeping (`krishiv.write.skipEmptyCommits`).
    EmptyCommit,
}

/// What one table write did (commit protocol §8.3, D-11).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TableWriteOutcome {
    /// A new version landed.
    Committed {
        /// The landed version.
        version: TableVersion,
        /// The landed commit's counts; `None` when not known.
        rows: Option<WriteRows>,
        /// Data and delete files the commit added.
        files_added: u64,
        /// Data and delete files the commit removed.
        files_removed: u64,
        /// The bytes of the files the commit added; `None` when not known.
        bytes_added: Option<u64>,
    },
    /// The user key or the streaming mark found the write already landed.
    Deduplicated {
        /// The version that holds it.
        version: TableVersion,
    },
    /// No commit was made.
    Skipped {
        /// Why.
        reason: SkipReason,
        /// The unchanged version.
        base: TableVersion,
    },
}

impl TableWriteOutcome {
    /// The outcome as one compact JSON object (no whitespace), the value of
    /// [`WRITE_OUTCOME_METRIC`].
    #[must_use]
    pub fn to_metric_json(&self) -> String {
        let mut s = String::new();
        match self {
            Self::Committed {
                version,
                rows,
                files_added,
                files_removed,
                bytes_added,
            } => {
                s.push_str(r#"{"kind":"committed","version":"#);
                version_json(version, &mut s);
                s.push_str(r#","rows":"#);
                match rows {
                    Some(r) => {
                        let _ = write!(
                            s,
                            r#"{{"inserted":{},"updated":{},"deleted":{}}}"#,
                            r.inserted, r.updated, r.deleted
                        );
                    }
                    None => s.push_str("null"),
                }
                let _ = write!(
                    s,
                    r#","files_added":{files_added},"files_removed":{files_removed}"#
                );
                // Left out when not known, as the writers before it did.
                if let Some(bytes) = bytes_added {
                    let _ = write!(s, r#","bytes_added":{bytes}"#);
                }
                s.push('}');
            }
            Self::Deduplicated { version } => {
                s.push_str(r#"{"kind":"deduplicated","version":"#);
                version_json(version, &mut s);
                s.push('}');
            }
            Self::Skipped { reason, base } => {
                let reason = match reason {
                    SkipReason::EmptyCommit => "empty_commit",
                };
                let _ = write!(s, r#"{{"kind":"skipped","reason":"{reason}","base":"#);
                version_json(base, &mut s);
                s.push('}');
            }
        }
        s
    }

    /// Reads [`Self::to_metric_json`]'s text back. `None` for anything else, such as an unknown
    /// kind, a missing field or two outcomes merged into one text: never a guess.
    #[must_use]
    pub fn from_metric_json(text: &str) -> Option<Self> {
        let v: Value = serde_json::from_str(text).ok()?;
        match v.get("kind")?.as_str()? {
            "committed" => Some(Self::Committed {
                version: version_of(v.get("version")?)?,
                rows: match v.get("rows")? {
                    Value::Null => None,
                    r => Some(WriteRows::new(
                        r.get("inserted")?.as_u64()?,
                        r.get("updated")?.as_u64()?,
                        r.get("deleted")?.as_u64()?,
                    )),
                },
                files_added: v.get("files_added")?.as_u64()?,
                files_removed: v.get("files_removed")?.as_u64()?,
                bytes_added: v.get("bytes_added").and_then(Value::as_u64),
            }),
            "deduplicated" => Some(Self::Deduplicated {
                version: version_of(v.get("version")?)?,
            }),
            "skipped" => Some(Self::Skipped {
                reason: match v.get("reason")?.as_str()? {
                    "empty_commit" => SkipReason::EmptyCommit,
                    _ => return None,
                },
                base: version_of(v.get("base")?)?,
            }),
            _ => None,
        }
    }
}

/// Where a table's sink keeps what its commit did, for its `extra_metrics`. Empty until the
/// commit is known to have landed, been found or been skipped: a failed write reports nothing.
#[derive(Debug, Default)]
pub struct WriteOutcomeCell(Mutex<Option<TableWriteOutcome>>);

impl WriteOutcomeCell {
    /// Records what the write did; a later call replaces an earlier one.
    pub fn set(&self, outcome: TableWriteOutcome) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(outcome);
    }

    /// The [`WRITE_OUTCOME_METRIC`] of the recorded outcome; no metric when there is none.
    #[must_use]
    pub fn extra_metrics(&self) -> ExtraMetrics {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|o| {
                (
                    Cow::Borrowed(WRITE_OUTCOME_METRIC),
                    Metric::Text(o.to_metric_json()),
                )
            })
            .collect()
    }
}

fn version_of(v: &Value) -> Option<TableVersion> {
    match v.get("kind")?.as_str()? {
        "absent" => Some(TableVersion::Absent),
        "iceberg" => Some(TableVersion::Iceberg {
            table_uuid: v.get("table_uuid")?.as_str()?.to_owned(),
            ref_name: v.get("ref")?.as_str()?.to_owned(),
            snapshot_id: match v.get("snapshot_id")? {
                Value::Null => None,
                id => Some(id.as_i64()?),
            },
        }),
        "delta" => Some(TableVersion::Delta {
            version: v.get("version")?.as_u64()?,
        }),
        _ => None,
    }
}

fn version_json(v: &TableVersion, s: &mut String) {
    match v {
        TableVersion::Absent => s.push_str(r#"{"kind":"absent"}"#),
        TableVersion::Iceberg {
            table_uuid,
            ref_name,
            snapshot_id,
        } => {
            s.push_str(r#"{"kind":"iceberg","table_uuid":"#);
            json_str(table_uuid, s);
            s.push_str(r#","ref":"#);
            json_str(ref_name, s);
            match snapshot_id {
                Some(id) => {
                    let _ = write!(s, r#","snapshot_id":{id}}}"#);
                }
                None => s.push_str(r#","snapshot_id":null}"#),
            }
        }
        TableVersion::Delta { version } => {
            let _ = write!(s, r#"{{"kind":"delta","version":{version}}}"#);
        }
    }
}

fn json_str(v: &str, s: &mut String) {
    s.push('"');
    for c in v.chars() {
        match c {
            '"' => s.push_str("\\\""),
            '\\' => s.push_str("\\\\"),
            c if u32::from(c) < 0x20 => {
                let _ = write!(s, "\\u{:04x}", u32::from(c));
            }
            c => s.push(c),
        }
    }
    s.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iceberg(snapshot_id: Option<i64>) -> TableVersion {
        TableVersion::Iceberg {
            table_uuid: "u-1".into(),
            ref_name: "main".into(),
            snapshot_id,
        }
    }

    #[test]
    fn a_committed_outcome_is_one_compact_json_object() {
        let o = TableWriteOutcome::Committed {
            version: iceberg(Some(7)),
            rows: Some(WriteRows::new(3, 1, 2)),
            files_added: 2,
            files_removed: 1,
            bytes_added: None,
        };
        assert_eq!(
            o.to_metric_json(),
            r#"{"kind":"committed","version":{"kind":"iceberg","table_uuid":"u-1","ref":"main","snapshot_id":7},"rows":{"inserted":3,"updated":1,"deleted":2},"files_added":2,"files_removed":1}"#
        );
    }

    #[test]
    fn unknown_counts_and_a_missing_snapshot_are_null() {
        let o = TableWriteOutcome::Committed {
            version: iceberg(None),
            rows: None,
            files_added: 0,
            files_removed: 0,
            bytes_added: None,
        };
        let j = o.to_metric_json();
        assert!(j.contains(r#""snapshot_id":null"#), "{j}");
        assert!(j.contains(r#""rows":null"#), "{j}");
    }

    #[test]
    fn deduplicated_and_skipped_name_their_version() {
        assert_eq!(
            TableWriteOutcome::Deduplicated {
                version: TableVersion::Delta { version: 4 }
            }
            .to_metric_json(),
            r#"{"kind":"deduplicated","version":{"kind":"delta","version":4}}"#
        );
        assert_eq!(
            TableWriteOutcome::Skipped {
                reason: SkipReason::EmptyCommit,
                base: TableVersion::Absent
            }
            .to_metric_json(),
            r#"{"kind":"skipped","reason":"empty_commit","base":{"kind":"absent"}}"#
        );
    }

    #[test]
    fn a_ref_name_is_escaped_and_has_no_whitespace_added() {
        let o = TableWriteOutcome::Deduplicated {
            version: TableVersion::Iceberg {
                table_uuid: "u".into(),
                ref_name: "a\"b\\c\n".into(),
                snapshot_id: Some(1),
            },
        };
        assert!(o.to_metric_json().contains(r#""ref":"a\"b\\c\u000a""#));
    }

    #[test]
    fn an_outcome_reads_back_from_its_metric() {
        for o in [
            TableWriteOutcome::Committed {
                version: iceberg(Some(i64::MAX)),
                rows: Some(WriteRows::new(3, 1, 2)),
                files_added: 2,
                files_removed: 1,
                bytes_added: None,
            },
            TableWriteOutcome::Committed {
                version: TableVersion::Delta { version: 0 },
                rows: None,
                files_added: 0,
                files_removed: 0,
                bytes_added: Some(4096),
            },
            TableWriteOutcome::Deduplicated {
                version: TableVersion::Iceberg {
                    table_uuid: "u".into(),
                    ref_name: "a\"b\\c\n".into(),
                    snapshot_id: Some(1),
                },
            },
            TableWriteOutcome::Skipped {
                reason: SkipReason::EmptyCommit,
                base: iceberg(None),
            },
            TableWriteOutcome::Skipped {
                reason: SkipReason::EmptyCommit,
                base: TableVersion::Absent,
            },
        ] {
            let json = o.to_metric_json();
            assert_eq!(TableWriteOutcome::from_metric_json(&json), Some(o));
            // Two reports merged into one text name no one outcome.
            assert_eq!(
                TableWriteOutcome::from_metric_json(&format!("{json}; {json}")),
                None
            );
        }
        for bad in [
            "",
            "{}",
            r#"{"kind":"undone"}"#,
            r#"{"kind":"deduplicated"}"#,
            r#"{"kind":"deduplicated","version":{"kind":"delta","version":-1}}"#,
            r#"{"kind":"skipped","reason":"other","base":{"kind":"absent"}}"#,
        ] {
            assert_eq!(TableWriteOutcome::from_metric_json(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_cell_reports_only_a_recorded_outcome() {
        let cell = WriteOutcomeCell::default();
        assert!(cell.extra_metrics().is_empty());
        let o = TableWriteOutcome::Deduplicated {
            version: TableVersion::Delta { version: 4 },
        };
        cell.set(o.clone());
        let extra = cell.extra_metrics();
        assert_eq!(extra.len(), 1);
        assert_eq!(extra[0].0, WRITE_OUTCOME_METRIC);
        assert_eq!(extra[0].1, Metric::Text(o.to_metric_json()));
    }

    #[test]
    fn affected_is_the_sum_or_none_on_overflow() {
        assert_eq!(WriteRows::new(1, 2, 3).affected(), Some(6));
        assert_eq!(WriteRows::new(u64::MAX, 1, 0).affected(), None);
        let base = TableBase::new(TableVersion::Absent);
        assert!(base.isolation.is_none() && base.schema_id.is_none());
        let rc = ReadContext::new(None, ReadFiles::Unknown);
        assert_eq!(rc.files, ReadFiles::Unknown);
    }
}
