// SPDX-License-Identifier: Apache-2.0
//! `register_table(table, metadata_file)`: a table made from an existing `metadata.json`, as Java's
//! `RegisterTableProcedure` (design 0.4-iceberg-branches-tags §8a). The catalog does the work
//! ([`ProcedureTables::register`](super::ProcedureTables::register)); no file is written, copied or
//! deleted.
//!
//! A registered table is readable through the catalog from then on, so where file paths are
//! confined (server mode) a caller could register metadata that names files outside the allowed
//! prefixes. There the metadata file is read first and every path it reaches is placed: the first
//! refused path refuses the call before the catalog is asked. In embedded mode the caller's own
//! file access is the limit, and the metadata file is not read by the engine before the request.
//!
//! So only a confined session refuses the metadata of an encrypted table. Elsewhere the catalog
//! registers it, which copies nothing and shows nothing: its files stay encrypted, and the table
//! opens like every other encrypted table, with its keys or not at all.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field};
use iceberg::spec::TableMetadata;
use krishiv_common::error::{KrishivError, KrishivIcebergProcedureArgument};
use krishiv_memory::MemoryPool;
use krishiv_plan::procedure::{ProcedureContext, ProcedureValue};

use super::super::manifest_read::MetadataReader;
use super::super::scan::read_capped;
use super::super::storage::StorageRegistration;
use super::super::table_keys::refuse_encrypted;
use super::expire::{Charge, ManifestCache, gunzipped, reachable};
use super::{Maintenance, batch};

fn refused(message: String) -> KrishivError {
    KrishivIcebergProcedureArgument { message }.into()
}

/// The path in a call's `metadata_file` argument, with Java's texts for a `NULL` and an empty one.
/// A relative path is refused: the access policy would be asked about it under the session's
/// directory, and the catalog would read it under its own.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a `NULL` or empty path.
pub(in crate::iceberg_v0) fn metadata_file(args: &[ProcedureValue]) -> Result<&str, KrishivError> {
    match args.get(1) {
        Some(ProcedureValue::String(f)) if is_absolute(f) => Ok(f),
        Some(ProcedureValue::String(f)) if !f.is_empty() => Err(refused(
            "the argument metadata_file must be an absolute path or a URL".to_owned(),
        )),
        Some(ProcedureValue::String(_)) => Err(refused(
            "Cannot handle an empty argument metadata_file".to_owned(),
        )),
        _ => Err(refused("Parameter 'metadata_file' is not set".to_owned())),
    }
}

/// Whether `path` starts at a root: `/a`, or a URL such as `s3://bucket/a` or `file:/a`.
fn is_absolute(path: &str) -> bool {
    path.starts_with('/')
        || path.split_once(':').is_some_and(|(scheme, rest)| {
            !scheme.is_empty() && !scheme.contains('/') && rest.starts_with('/')
        })
}

impl Maintenance {
    /// Registers `table` from the call's metadata file, and reports the new table's current
    /// snapshot.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a missing or unreadable metadata file, the path
    /// policy's refusal, or the catalog's failure.
    pub(super) async fn register(
        &self,
        table: &str,
        args: &[ProcedureValue],
        ctx: &ProcedureContext,
    ) -> Result<RecordBatch, KrishivError> {
        let file = metadata_file(args)?;
        if ctx.confined {
            let (storage, max_bytes) = self.tables.register_storage(table)?;
            check_paths(&storage, file, max_bytes, ctx.memory.as_ref()).await?;
        }
        let registered = self.tables.register(table, file).await?;
        let row = Registered::of(registered.document())?;
        batch(
            self.name,
            [
                "current_snapshot_id",
                "total_records_count",
                "total_data_files_count",
            ]
            .map(|name| Field::new(name, DataType::Int64, true))
            .to_vec(),
            [row.snapshot_id, row.records, row.data_files]
                .map(|v| Arc::new(Int64Array::from(vec![v])) as _)
                .to_vec(),
        )
    }
}

/// The result row; all `None` for a table without a current snapshot.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::iceberg_v0) struct Registered {
    pub(in crate::iceberg_v0) snapshot_id: Option<i64>,
    pub(in crate::iceberg_v0) records: Option<i64>,
    pub(in crate::iceberg_v0) data_files: Option<i64>,
}

impl Registered {
    /// Java parses both totals with `Long.parseLong`, which fails on a summary without them; the
    /// table is registered by then, so the error says so.
    pub(in crate::iceberg_v0) fn of(meta: &TableMetadata) -> Result<Self, KrishivError> {
        let Some(snapshot) = meta.current_snapshot() else {
            return Ok(Self::default());
        };
        let total = |key: &str| -> Result<Option<i64>, KrishivError> {
            let value = snapshot.summary().additional_properties.get(key);
            value.and_then(|v| v.parse().ok()).map(Some).ok_or_else(|| {
                refused(format!(
                    "the table is registered, but the summary of its current snapshot {} has no \
                     valid {key}: {}",
                    snapshot.snapshot_id(),
                    value.map_or("null", String::as_str)
                ))
            })
        };
        Ok(Self {
            snapshot_id: Some(snapshot.snapshot_id()),
            records: total("total-records")?,
            data_files: total("total-data-files")?,
        })
    }
}

/// Places the metadata file `file` and every path it reaches: the table location, the metadata
/// log, the statistics files, and each snapshot's manifest list, manifests, data and delete files.
///
/// # Errors
/// The path policy's refusal of the first path outside it, or
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a file that is not table metadata.
async fn check_paths(
    storage: &StorageRegistration,
    file: &str,
    max_bytes: u64,
    memory: Option<&Arc<dyn MemoryPool>>,
) -> Result<(), KrishivError> {
    let paths = storage.registered()?.paths;
    paths.locate(file)?;
    let io = storage.file_io();
    let mut charge = Charge::new(memory, "register_table");
    let bytes = read_capped(&io, "metadata file", file, None, max_bytes).await?;
    charge.bytes(bytes.len()).await?;
    let json = gunzipped(&bytes, max_bytes)
        .map_err(|e| refused(format!("the metadata file {file} {e}")))?;
    let meta: TableMetadata = serde_json::from_slice(json.as_deref().unwrap_or(&bytes))
        .map_err(|e| refused(format!("the metadata file {file} does not parse: {e}")))?;
    refuse_encrypted(&meta, "register_table of")?;

    paths.locate(meta.location())?;
    for log in meta.metadata_log() {
        paths.locate(&log.metadata_file)?;
    }
    for s in meta.statistics_iter() {
        paths.locate(&s.statistics_path)?;
    }
    for s in meta.partition_statistics_iter() {
        paths.locate(&s.statistics_path)?;
    }
    let mut manifests = ManifestCache::new();
    let mut reached = HashMap::new();
    for snapshot in meta.snapshots() {
        reachable(
            MetadataReader::plain(&io, max_bytes),
            &meta,
            snapshot.snapshot_id(),
            &mut manifests,
            &mut reached,
            &mut charge,
        )
        .await?;
    }
    for path in reached.keys() {
        paths.locate(path)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    /// A table whose current snapshot has `summary`, or one with no snapshot.
    fn table(summary: Option<Value>) -> TableMetadata {
        let mut meta = json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "file:///wh/db/t",
            "last-sequence-number": 1,
            "last-updated-ms": 1_700_000_000_000_i64,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "long"}
            ]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
        });
        if let Some(summary) = summary {
            meta["current-snapshot-id"] = json!(7);
            meta["snapshots"] = json!([{
                "snapshot-id": 7,
                "sequence-number": 1,
                "timestamp-ms": 1_700_000_000_000_i64,
                "schema-id": 0,
                "manifest-list": "file:///wh/db/t/metadata/snap-7.avro",
                "summary": summary,
            }]);
        }
        serde_json::from_value(meta).unwrap()
    }

    #[test]
    fn a_table_with_no_snapshot_answers_nulls() {
        assert_eq!(Registered::of(&table(None)).unwrap(), Registered::default());
    }

    #[test]
    fn the_totals_come_from_the_current_snapshot() {
        let meta = table(Some(json!({
            "operation": "append", "total-records": "3", "total-data-files": "2"
        })));
        assert_eq!(
            Registered::of(&meta).unwrap(),
            Registered {
                snapshot_id: Some(7),
                records: Some(3),
                data_files: Some(2),
            }
        );
    }

    #[test]
    fn a_missing_or_invalid_total_says_the_table_is_registered() {
        for (summary, text) in [
            (
                json!({"operation": "append", "total-data-files": "2"}),
                "no valid total-records: null",
            ),
            (
                json!({"operation": "append", "total-records": "3", "total-data-files": "x"}),
                "no valid total-data-files: x",
            ),
        ] {
            let e = Registered::of(&table(Some(summary)))
                .unwrap_err()
                .to_string();
            assert!(e.contains("the table is registered"), "{e}");
            assert!(e.contains(text), "{e}");
        }
    }

    #[test]
    fn a_relative_metadata_file_is_refused() {
        let call = |f: &str| {
            let args = [
                ProcedureValue::String("db.t".to_owned()),
                ProcedureValue::String(f.to_owned()),
            ];
            metadata_file(&args).map(str::to_owned).ok()
        };
        for f in ["/a/v1.json", "file:/a/v1.json", "s3://b/v1.json"] {
            assert_eq!(call(f).as_deref(), Some(f));
        }
        for f in ["a/v1.json", "./v1.json", "../v1.json", "file:v1.json", ""] {
            assert_eq!(call(f), None, "{f}");
        }
    }
}
