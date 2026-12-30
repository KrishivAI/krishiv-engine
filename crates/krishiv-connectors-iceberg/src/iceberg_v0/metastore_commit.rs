// SPDX-License-Identifier: Apache-2.0
//! The commit of a metastore catalog's Iceberg table (design note `0.4-hms-glue.md` §3): the
//! connector reads the metadata file the [`PointerStore`] names, checks the requirements, applies
//! the updates, writes the next `%05d-<uuid>[.gz].metadata.json` file itself and asks the store
//! to move the pointer to it (Java's `BaseMetastoreTableOperations`).

use std::io::Write as _;
use std::str::FromStr as _;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use iceberg::compression::CompressionCodec;
use iceberg::io::FileIO;
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::{MetadataLocation, TableRequirement, TableUpdate};
use krishiv_common::error::{
    InternalError, KrishivCatalogLimitExceeded, KrishivError, KrishivIcebergCommitFailed,
    KrishivIcebergMetadataUnreadable,
};
use krishiv_io::PutIfAbsent;

use super::commit::{CommitOutcome, CommitTable, REMOVED};
use super::maintenance::expire::{GunzipError, gunzipped};
use super::rest_commit::STALE;
use super::scan::{check_size, read_capped};
use super::storage::{Registered, from_iceberg};
use crate::pointer_store::{Pointer, PointerStore, Proposed, SwapOutcome};

/// Java's `TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED`.
const DELETE_AFTER_COMMIT: &str = "write.metadata.delete-after-commit.enabled";

/// One table of a metastore catalog, committing through its [`PointerStore`].
pub(crate) struct MetastoreCommit {
    store: Arc<dyn PointerStore>,
    file_io: FileIO,
    registered: Registered,
    max_metadata_bytes: u64,
}

impl MetastoreCommit {
    pub(crate) fn new(
        store: Arc<dyn PointerStore>,
        file_io: FileIO,
        registered: Registered,
        max_metadata_bytes: u64,
    ) -> Self {
        Self {
            store,
            file_io,
            registered,
            max_metadata_bytes,
        }
    }

    /// The pointer and the metadata file it names, read under the parse limit.
    pub(super) async fn read_current(&self) -> Result<(Pointer, TableMetadata), KrishivError> {
        let pointer = self.store.current().await?;
        let size = self
            .file_io
            .new_input(&pointer.location)
            .map_err(from_iceberg)?
            .metadata()
            .await
            .map_err(from_iceberg)?
            .size;
        check_size(
            "metadata file",
            &pointer.location,
            size,
            self.max_metadata_bytes,
        )?;
        // Read under the cap and decompressed under it: `TableMetadata::read_from` would expand a
        // small gzip file without bound.
        let bytes = read_capped(
            &self.file_io,
            "metadata file",
            &pointer.location,
            Some(size),
            self.max_metadata_bytes,
        )
        .await?;
        let json = gunzipped(&bytes, self.max_metadata_bytes).map_err(|e| match e {
            GunzipError::Broken(_) => unreadable(&pointer.location, e.to_string()),
            GunzipError::TooLarge(max) => over_limit(&pointer.location, max),
        })?;
        let metadata: TableMetadata = serde_json::from_slice(json.as_deref().unwrap_or(&bytes))
            .map_err(|e| unreadable(&pointer.location, format!("does not parse: {e}")))?;
        // The file may name a table location the rules refuse; the append path writes data files,
        // manifests and the manifest list there before the commit's own check, so refuse it here.
        self.store.check_location(metadata.location())?;
        Ok((pointer, metadata))
    }

    fn failed(&self, updates: &[TableUpdate], reason: String) -> CommitOutcome {
        let (snapshot_id, write_id) = super::rest_commit::request_ids(updates);
        CommitOutcome::Failed(
            KrishivIcebergCommitFailed {
                table: self.store.name(),
                snapshot_id,
                write_id,
                attempts: "1".to_owned(),
                reason,
                files: REMOVED.to_owned(),
            }
            .into(),
        )
    }

    /// Commits `updates` on top of `metadata`, the version `base` points at: writes the new metadata file and swaps
    /// the pointer from `base`, so any commit in between is a conflict.
    pub(super) async fn swap_from(
        &self,
        base: &Pointer,
        metadata: TableMetadata,
        updates: &[TableUpdate],
    ) -> CommitOutcome {
        let base_metadata = metadata.clone();
        // A stale sequence number, row id or timestamp is another writer's commit, as on the REST
        // path: the append loop refreshes and rebuilds. Anything else is a malformed update.
        let refused = |e: &iceberg::Error| {
            let text = e.to_string();
            if STALE.iter().any(|s| text.contains(s)) {
                CommitOutcome::Conflict {
                    stale: true,
                    class: None,
                }
            } else {
                self.failed(updates, format!("an update was refused ({text})"))
            }
        };
        let mut builder =
            TableMetadataBuilder::new_from_metadata(metadata, Some(base.location.clone()));
        for update in updates.iter().cloned() {
            builder = match update.apply(builder) {
                Ok(b) => b,
                Err(e) => return refused(&e),
            };
        }
        let built = match builder.build() {
            Ok(b) => b,
            Err(e) => return refused(&e),
        };
        let location = match next_location(&base.location, &built.metadata) {
            Ok(l) => l,
            Err(e) => return self.failed(updates, e.to_string()),
        };
        // The metastore chose the base; the directory of the next file comes from it or from the
        // file it names. Nothing is written where the catalog's rules refuse.
        let checked = self
            .store
            .check_location(&location.to_string())
            .and_then(|()| {
                self.store.check_location(built.metadata.location())?;
                built
                    .metadata
                    .properties()
                    .get("write.metadata.path")
                    .map_or(Ok(()), |p| self.store.check_location(p))
            });
        if let Err(e) = checked {
            return self.failed(updates, format!("the metadata file was not written ({e})"));
        }
        if let Err(e) = self.store.prepare().await {
            return self.failed(updates, format!("the metadata file was not written ({e})"));
        }
        if let Err(e) = self.write_new(&built.metadata, &location).await {
            return self.failed(updates, format!("the metadata file was not written ({e})"));
        }
        let new = location.to_string();
        let proposed = Proposed::new(&new, &built.metadata, &base_metadata);
        match self.store.swap(base, proposed).await {
            SwapOutcome::Swapped => {
                let delete_old = built
                    .metadata
                    .properties()
                    .get(DELETE_AFTER_COMMIT)
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                if delete_old {
                    for log in &built.expired_metadata_logs {
                        match self.store.check_location(&log.metadata_file) {
                            Ok(()) => self.delete(&log.metadata_file).await,
                            Err(e) => tracing::warn!(
                                target: "krishiv::catalog",
                                table = self.store.name().as_str(),
                                error = %e,
                                "an expired Iceberg metadata file was kept: its location is refused"
                            ),
                        }
                    }
                }
                CommitOutcome::Committed(Box::new(built.metadata))
            }
            SwapOutcome::Conflict => {
                self.delete(&new).await;
                CommitOutcome::Conflict {
                    stale: false,
                    class: None,
                }
            }
            SwapOutcome::Failed(e) => {
                self.delete(&new).await;
                self.failed(updates, format!("the catalog refused the swap ({e})"))
            }
            SwapOutcome::Unknown(why) => CommitOutcome::Unknown(why),
        }
    }

    /// [`write_metadata`] through this table's storage.
    pub(super) async fn write_new(
        &self,
        metadata: &TableMetadata,
        location: &MetadataLocation,
    ) -> Result<(), KrishivError> {
        write_metadata(&self.registered, metadata, location).await
    }

    /// [`delete_metadata`] through this table's storage.
    pub(super) async fn delete(&self, location: &str) {
        delete_metadata(&self.registered, &self.store.name(), location).await;
    }
}

/// Writes `metadata` at `location`, refusing to replace a file that is there. A retried put
/// that landed is settled inside `put_if_absent`, so `Exists` means another file took the
/// name (a uuid collision): the commit fails before any swap, with nothing to undo.
pub(super) async fn write_metadata(
    registered: &Registered,
    metadata: &TableMetadata,
    location: &MetadataLocation,
) -> Result<(), KrishivError> {
    let bytes = encode(metadata, location.compression_codec())?;
    let at = registered.paths.locate(&location.to_string())?;
    let io = &registered.io;
    match io.put_if_absent(&at.store, &at.path, bytes.clone()).await? {
        PutIfAbsent::Created => Ok(()),
        PutIfAbsent::Exists => Err(InternalError {
            message: format!(
                "the new Iceberg metadata file {} is already there",
                at.display
            ),
        }
        .into()),
        PutIfAbsent::Unsupported => io.put_object(&at.store, &at.path, bytes).await,
    }
}

/// Deletes the metadata file `location` of `table`, logging (never failing) when the store
/// refuses.
pub(super) async fn delete_metadata(registered: &Registered, table: &str, location: &str) {
    let result = match registered.paths.locate(location) {
        Ok(at) => registered.io.delete(&at.store, &at.path).await,
        Err(e) => Err(e),
    };
    if let Err(e) = result {
        tracing::warn!(
            target: "krishiv::catalog",
            table,
            location,
            error = %e,
            "an Iceberg metadata file was not deleted"
        );
    }
}

/// The JSON of `metadata` under `codec` (gzip for a `.gz.metadata.json` name); iceberg refuses
/// any other metadata codec in the table properties, so another one is an internal error.
pub(super) fn encode(
    metadata: &TableMetadata,
    codec: CompressionCodec,
) -> Result<Bytes, KrishivError> {
    let internal = |what: &str, e: &dyn std::fmt::Display| -> KrishivError {
        InternalError {
            message: format!("Iceberg metadata that does not {what}: {e}"),
        }
        .into()
    };
    let json = serde_json::to_vec(metadata).map_err(|e| internal("serialize", &e))?;
    match codec {
        CompressionCodec::None => Ok(Bytes::from(json)),
        CompressionCodec::Gzip(_) => {
            let mut gz = GzEncoder::new(Vec::new(), Compression::default());
            gz.write_all(&json).map_err(|e| internal("compress", &e))?;
            let out = gz.finish().map_err(|e| internal("compress", &e))?;
            Ok(Bytes::from(out))
        }
        other => Err(internal("compress", &format!("codec {other:?}"))),
    }
}

/// The version in a metadata file name (`<version>-<uuid>[.gz].metadata.json`).
pub(super) fn version_of(location: &str) -> Option<i32> {
    let name = location.rsplit('/').next()?;
    name.split_once('-')?.0.parse().ok()
}

/// The next metadata file after `base` (Java's `newTableMetadataFilePath`): version + 1, or
/// version 0 when the base name carries none, in the directory and codec `metadata` asks for.
fn next_location(base: &str, metadata: &TableMetadata) -> Result<MetadataLocation, KrishivError> {
    let next = match MetadataLocation::from_str(base) {
        // Iceberg parses the version as an `i32` and adds one unchecked.
        Ok(_) if version_of(base) == Some(i32::MAX) => {
            return Err(InternalError {
                message: format!("the metadata file {base} is at the highest version number"),
            }
            .into());
        }
        Ok(b) => b.with_next_version().try_with_new_metadata(metadata),
        Err(_) => MetadataLocation::try_new_with_metadata(metadata),
    };
    next.map_err(from_iceberg)
}

#[async_trait]
impl CommitTable for MetastoreCommit {
    fn name(&self) -> String {
        self.store.name()
    }

    async fn prepare(&self) -> Result<(), KrishivError> {
        self.store.prepare().await
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        let (base, metadata) = match self.read_current().await {
            Ok(b) => b,
            Err(e) => {
                return self.failed(&updates, format!("the table's metadata was not read ({e})"));
            }
        };
        if requirements
            .iter()
            .any(|r| r.check(Some(&metadata)).is_err())
        {
            return CommitOutcome::Conflict {
                stale: false,
                class: None,
            };
        }
        self.swap_from(&base, metadata, &updates).await
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        Ok(self.load_located(all_snapshots).await?.0)
    }

    async fn load_located(
        &self,
        _all_snapshots: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        let (pointer, metadata) = self.read_current().await?;
        Ok((metadata, Some(pointer.location)))
    }
}

/// An intact metadata file that is longer than the parse limit once decompressed.
fn over_limit(path: &str, max: u64) -> KrishivError {
    KrishivCatalogLimitExceeded {
        source: format!("The Iceberg metadata file {path}"),
        limit: format!("the metadata size limit of {max} bytes"),
        value: format!("more than {max} bytes decompressed"),
        config: "\"krishiv.catalog.maxMetadataBytes\" raised".to_owned(),
    }
    .into()
}

/// The metadata file at `path` cannot be used; `reason` continues "the file ...".
fn unreadable(path: &str, reason: String) -> KrishivError {
    KrishivIcebergMetadataUnreadable {
        path: path.to_owned(),
        reason,
    }
    .into()
}

#[cfg(test)]
mod version_tests {
    use super::version_of;

    #[test]
    fn the_version_is_the_number_before_the_first_dash() {
        let uuid = "00000000-0000-4000-8000-000000000001";
        assert_eq!(
            version_of(&format!(
                "s3://b/t/metadata/2147483647-{uuid}.metadata.json"
            )),
            Some(i32::MAX)
        );
        assert_eq!(
            version_of(&format!("00007-{uuid}.gz.metadata.json")),
            Some(7)
        );
        assert_eq!(version_of("s3://b/t/metadata/v1.metadata.json"), None);
    }
}
