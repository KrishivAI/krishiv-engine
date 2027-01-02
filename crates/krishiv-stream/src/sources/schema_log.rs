// SPDX-License-Identifier: Apache-2.0
//! The schema versions of a `cloudFiles` source: `_schemas/<k>` under its `schemaLocation`, one
//! versioned file per schema, `k` dense from 0.
//!
//! A version is written with create-if-absent and never rewritten. It names the first batch it is
//! for, and it is written before the query fails to ask for a restart, so the restart reads that
//! batch again with it. The rules for what a new version contains are in
//! [`schema_evolution`](super::schema_evolution).

use futures::{StreamExt, TryStreamExt, stream};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivStreamColumnsAdded, KrishivStreamColumnsNotAddable,
    KrishivStreamSchemaLocationInUse,
};
use krishiv_exec::Result;
use krishiv_types::stream::{QueryId, SourceId};
use krishiv_types::{DataType, StructType};
use serde::{Deserialize, Serialize};

use super::schema_evolution::{Widening, merge_new_columns};
use crate::checkpoint_file::{self, CheckpointFileError, WriterId};
use crate::checkpoint_root::CheckpointRoot;

/// The format version of a stored schema.
pub const SCHEMA_LOG_FORMAT_VERSION: u16 = 1;
/// The oldest stored schema format this build reads.
pub const SCHEMA_LOG_MIN_FORMAT_VERSION: u16 = 1;

const KIND: &str = "source_schema";
const DIR: &str = "_schemas";
/// How many versions a start reads at a time.
const READ_AHEAD: usize = 16;

/// One stored schema.
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaVersion {
    /// The first batch it is for.
    pub first_batch: u64,
    /// The schema.
    pub schema: StructType,
}

/// The file body. The schema is Spark's `DataType.json` string, as in the manifest.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    query_id: String,
    source: u32,
    first_batch: u64,
    schema: String,
}

/// The stored schemas of one source.
#[derive(Debug, Clone)]
pub struct SchemaLog {
    location: CheckpointRoot,
    query: QueryId,
    source: SourceId,
    writer: WriterId,
}

impl SchemaLog {
    /// The schemas under `location` of source `source` of query `query`, new ones written by
    /// `writer`. The query id is part of the owner because the first source of every query has
    /// the same number.
    #[must_use]
    pub fn new(
        location: CheckpointRoot,
        query: QueryId,
        source: SourceId,
        writer: WriterId,
    ) -> Self {
        Self {
            location,
            query,
            source,
            writer,
        }
    }

    /// Stores version 0, the schema the source starts with, every column nullable.
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when another writer's version 0 exists; the store's error.
    pub async fn create_first(&self, schema: &StructType) -> Result<StructType> {
        let schema = match DataType::from(schema.clone()).as_nullable() {
            DataType::Struct(s) => s,
            _ => schema.clone(),
        };
        self.create(0, 0, &schema).await?;
        Ok(schema)
    }

    /// Every version, oldest first; empty before the first start.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_SCHEMA_LOCATION_IN_USE` when another source wrote one; a missing or
    /// damaged version; `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` for one a newer build wrote;
    /// the store's error.
    pub async fn read_all(&self) -> Result<Vec<SchemaVersion>> {
        let mut numbers: Vec<u64> = self
            .location
            .list(DIR)
            .await?
            .iter()
            .filter_map(|name| name.parse().ok().filter(|n: &u64| n.to_string() == *name))
            .collect();
        numbers.sort_unstable();
        for (expected, found) in (0u64..).zip(&numbers) {
            if expected != *found {
                return Err(self.broken(expected, "is missing, but later versions exist"));
            }
        }
        stream::iter(numbers)
            .map(|k| self.read(k))
            .buffered(READ_AHEAD)
            .try_collect()
            .await
    }

    /// Stores the schema that lets `batch` be read again after a restart; the query must then end
    /// with the error this returns.
    ///
    /// `used` is the schema the batch was read with when a task met an unknown column, and
    /// `inferred` the schema of all files of the batch, with the hints applied. The new version
    /// is the newest one plus the new columns and the wider types `widening` allows.
    ///
    /// A column that cannot be added is left to the rescued data column when the source has one
    /// (`rescued`). Without one nothing is stored, and the error does not promise that a restart
    /// helps: it would fail the same way for ever.
    ///
    /// `Ok` means that no change of the schema helps the batch: read it with the schema it has, the
    /// readers not failing at unknown columns. With `widening` that is also the answer for a batch
    /// that fits its schema. The readers do not fail at a value that needs a wider type, so a
    /// source with `widening` infers and calls this for every batch before it reads it.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_COLUMNS_ADDED` once the new schema is stored,
    /// `KRISHIV_STREAM_COLUMNS_NOT_ADDABLE`, or the failure to read or write the location.
    pub async fn evolve(
        &self,
        batch: u64,
        used: &StructType,
        inferred: &StructType,
        case_sensitive: bool,
        widening: Widening,
        rescued: bool,
    ) -> Result<()> {
        let versions = self.read_all().await?;
        let (Some(newest), Some(for_batch)) = (versions.last(), schema_for_batch(&versions, batch))
        else {
            return Err(self.broken(0, "is missing"));
        };
        let merged = merge_new_columns(&newest.schema, inferred, case_sensitive, widening);
        if !rescued && !merged.refused.is_empty() {
            let columns: Vec<String> = merged
                .refused
                .iter()
                .map(|(path, reason)| format!("{path} ({reason})"))
                .collect();
            return Err(KrishivStreamColumnsNotAddable {
                source_id: self.source.to_string(),
                batch: batch.to_string(),
                columns: columns.join(", "),
            }
            .into());
        }
        let change = merge_new_columns(used, &merged.schema, case_sensitive, widening);
        let mut columns = change.added;
        for (path, wider) in change.widened {
            columns.push(format!("{path} (now {})", wider.sql()));
        }
        if columns.is_empty() {
            if widening != Widening::Off || !merged.refused.is_empty() {
                return Ok(());
            }
            return Err(InternalError {
                message: format!(
                    "batch {batch} of streaming source {} has an unknown column, but its files \
                     were inferred without one",
                    self.source
                ),
            }
            .into());
        }
        // The batch already gets this schema when an earlier try stored it.
        if for_batch.schema != merged.schema {
            let next = versions.len() as u64;
            self.create(next, batch, &merged.schema).await?;
        }
        Err(KrishivStreamColumnsAdded {
            source_id: self.source.to_string(),
            batch: batch.to_string(),
            columns: columns.join(", "),
            location: self.location.location(),
        }
        .into())
    }

    async fn create(&self, k: u64, first_batch: u64, schema: &StructType) -> Result<()> {
        let stored = Stored {
            query_id: self.query.to_string(),
            source: self.source.0,
            first_batch,
            schema: DataType::from(schema.clone()).json(),
        };
        let bytes = checkpoint_file::encode(KIND, SCHEMA_LOG_FORMAT_VERSION, self.writer, &stored)?;
        self.location.create(&path(k), bytes).await
    }

    async fn read(&self, k: u64) -> Result<SchemaVersion> {
        let bytes = self
            .location
            .get(&path(k))
            .await?
            .ok_or_else(|| self.broken(k, "is missing"))?;
        let versions = SCHEMA_LOG_MIN_FORMAT_VERSION..=SCHEMA_LOG_FORMAT_VERSION;
        let (_, stored): (u16, Stored) =
            checkpoint_file::decode(KIND, versions, &bytes).map_err(|e| match e {
                CheckpointFileError::Version { .. } => e.into(),
                e => self.broken(k, &format!("cannot be read: {e}")),
            })?;
        if stored.query_id != self.query.to_string() || stored.source != self.source.0 {
            return Err(KrishivStreamSchemaLocationInUse {
                location: self.location.location(),
                source_id: self.source.to_string(),
                query_id: self.query.to_string(),
                owner_source_id: stored.source.to_string(),
                owner_query_id: stored.query_id,
            }
            .into());
        }
        if k == 0 && stored.first_batch != 0 {
            return Err(self.broken(k, "is not for batch 0"));
        }
        let schema = match DataType::from_canonical_json(&stored.schema) {
            Ok(DataType::Struct(schema)) => schema,
            Ok(_) => return Err(self.broken(k, "does not hold a struct")),
            Err(e) => return Err(self.broken(k, &format!("cannot be read: {e}"))),
        };
        Ok(SchemaVersion {
            first_batch: stored.first_batch,
            schema,
        })
    }

    fn broken(&self, k: u64, what: &str) -> KrishivError {
        InternalError {
            message: format!(
                "stored schema `{}` in {} {what}",
                path(k),
                self.location.location()
            ),
        }
        .into()
    }
}

/// The version `batch` is read with: the newest one made for it or an earlier batch.
///
/// The newest, not the one with the highest `first_batch`: when an earlier batch is read again and
/// meets a new column, its version comes after those of later batches, and contains them.
#[must_use]
pub fn schema_for_batch(versions: &[SchemaVersion], batch: u64) -> Option<&SchemaVersion> {
    versions.iter().rev().find(|v| v.first_batch <= batch)
}

fn path(k: u64) -> String {
    format!("{DIR}/{k}")
}
