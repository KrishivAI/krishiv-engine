// SPDX-License-Identifier: Apache-2.0
//! The files that a stopped run left: a restart deletes the ones that no manifest and no snapshot
//! can name, and counts the others.

use std::collections::BTreeSet;

use iceberg::spec::TableMetadata;
use krishiv_common::error::KrishivError;
use krishiv_exec::files::LocatedPath;
use krishiv_stream::{LeftStaged, PreparedTxn, StagedCleanup};
use krishiv_types::stream::{QueryId, SinkId};

use super::super::data_file::DataLocations;
use super::super::dynamic::staged::StagedFile;
use super::super::storage::{Registered, delete_or_warn};
use super::commit::Committer;
use super::names::{Staged, Sweep, hex_ids, table_id};
use super::payload::Payload;
use super::writer::Target;

/// The properties that move the data files, the first one set wins.
const DATA_PATHS: [&str; 2] = ["write.data.path", "write.folder-storage.path"];
const OBJECT_STORE_PATHS: [&str; 3] = [
    "write.data.path",
    "write.object-storage.path",
    "write.folder-storage.path",
];

/// The folder that every data file of the table goes under, or `None` when the table's settings
/// do not say it.
fn data_folder(metadata: &TableMetadata) -> Result<Option<String>, KrishivError> {
    let locations = DataLocations::for_table(metadata)?;
    let names: &[&str] = match locations {
        DataLocations::Default(_) => &DATA_PATHS,
        DataLocations::ObjectStore(_) => &OBJECT_STORE_PATHS,
    };
    let props = metadata.properties();
    let folder = names.iter().find_map(|name| props.get(*name)).map_or_else(
        || format!("{}/data", metadata.location().trim_end_matches('/')),
        |path| path.trim_end_matches('/').to_owned(),
    );
    // What the writer would really use decides: a wrong folder would delete nothing, silently.
    let sample = locations.unpartitioned("x");
    Ok(sample
        .strip_prefix(&folder)
        .is_some_and(|rest| rest.starts_with('/'))
        .then_some(folder))
}

/// Tells the files that one sink staged for a table from all others. A checkpoint only names
/// files; this decides which of them the sink may commit or delete.
pub(super) struct OwnFiles<'a> {
    registered: &'a Registered,
    /// The table's location and its data folder.
    roots: Vec<LocatedPath>,
    /// The table as the names carry it.
    table: String,
    query: QueryId,
    sink: &'a SinkId,
}

impl<'a> OwnFiles<'a> {
    /// The files of `sink` in `query` for the table of `metadata`.
    ///
    /// # Errors
    /// Table settings that no data file can be written with, and a folder that cannot be placed.
    pub(super) fn of(
        registered: &'a Registered,
        metadata: &TableMetadata,
        query: QueryId,
        sink: &'a SinkId,
    ) -> Result<Self, KrishivError> {
        let folder = data_folder(metadata)?;
        let roots = [Some(metadata.location()), folder.as_deref()]
            .into_iter()
            .flatten()
            .map(|root| registered.paths.locate(root))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            registered,
            roots,
            table: table_id(metadata),
            query,
            sink,
        })
    }

    /// Whether the sink staged the file at `location`: it is in the table's folders and has a
    /// name that the sink gives for this table.
    ///
    /// # Errors
    /// A location that cannot be placed.
    pub(super) fn holds(&self, location: &str) -> Result<bool, KrishivError> {
        let at = self.registered.paths.locate(location)?;
        let named = at
            .path
            .filename()
            .is_some_and(|name| Staged::parse(name, &self.table, self.query, self.sink).is_some());
        Ok(named
            && self
                .roots
                .iter()
                .any(|root| at.store == root.store && at.path.prefix_matches(&root.path)))
    }
}

/// Deletes what older runs staged for `target` and left behind.
///
/// # Errors
/// A transaction to keep that cannot be read, and the listing's failure. A file that cannot be
/// deleted is counted as left.
pub(super) async fn sweep(
    target: &Target,
    committer: &Committer,
    cleanup: StagedCleanup<'_>,
) -> Result<LeftStaged, KrishivError> {
    let kept = cleanup
        .keep
        .iter()
        .map(Payload::of)
        .collect::<Result<Vec<_>, _>>()?;
    let base = committer.table.load(true).await?;
    let mut left = LeftStaged::default();
    // Another table under the same name: its files are not this query's.
    if base.uuid() != target.metadata.uuid() {
        return Ok(left);
    }
    // A table that holds a later mark than the checkpoint knows has those epochs' files too.
    let committed = cleanup
        .committed_through
        .map(|e| e.0)
        .max(committer.stored_epoch(&base));
    let sweep = Sweep {
        generation: cleanup.generation,
        committed_through: committed,
        floor: cleanup.floor,
        keep: kept
            .iter()
            .flat_map(|p| p.files.files.iter().map(StagedFile::location))
            .collect(),
        writers: hex_ids(cleanup.writers),
    };
    let Some(folder) = data_folder(&target.metadata)? else {
        return Ok(left);
    };
    let at = target.registered.paths.locate(&folder)?;
    let prefix: &str = at.path.as_ref();
    let table = table_id(&target.metadata);
    let shown = at.display.trim_end_matches('/');
    for meta in target.registered.io.list(&at.store, &at.path).await? {
        let key: &str = meta.location.as_ref();
        let name = key.rsplit_once('/').map_or(key, |(_, name)| name);
        let Some(file) = Staged::parse(name, &table, target.query, &target.sink) else {
            continue;
        };
        let relative = key
            .strip_prefix(prefix)
            .unwrap_or(key)
            .trim_start_matches('/');
        // The listing may show another form of the location than the manifests name.
        let (written, listed) = (
            format!("{folder}/{relative}"),
            format!("{shown}/{relative}"),
        );
        if sweep.deletes(&written, &file) && sweep.deletes(&listed, &file) {
            if delete_or_warn(&committer.file_io, &listed).await {
                continue;
            }
        } else if file.generation >= cleanup.generation
            || committed.is_some_and(|c| file.epoch <= c)
            || sweep.keep.contains(written.as_str())
            || sweep.keep.contains(listed.as_str())
        {
            // The running query's own, one that the table may hold, or one about to commit.
            continue;
        }
        left.files += 1;
        left.bytes = left.bytes.saturating_add(meta.size);
    }
    Ok(left)
}

/// Deletes the files of transactions whose checkpoint was given up. A file that the sink did not
/// stage stays, with a warning.
///
/// # Errors
/// A transaction that cannot be read. A file that cannot be deleted is logged and stays.
pub(super) async fn discard(
    target: &Target,
    committer: &Committer,
    txns: &[PreparedTxn],
) -> Result<(), KrishivError> {
    let payloads = txns
        .iter()
        .map(Payload::of)
        .collect::<Result<Vec<_>, _>>()?;
    let files: BTreeSet<&str> = payloads
        .iter()
        .flat_map(|p| p.files.files.iter().map(StagedFile::location))
        .collect();
    let own = OwnFiles::of(
        &committer.registered,
        &target.metadata,
        target.query,
        &target.sink,
    )?;
    for file in files {
        if !own.holds(file)? {
            tracing::warn!(
                file,
                "not deleted: the streaming Iceberg sink did not stage this file"
            );
            continue;
        }
        delete_or_warn(&committer.file_io, file).await;
    }
    Ok(())
}
