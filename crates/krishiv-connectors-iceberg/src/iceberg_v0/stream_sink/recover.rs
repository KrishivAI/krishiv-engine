// SPDX-License-Identifier: Apache-2.0
//! The files that a stopped run left: a restart deletes the ones that no manifest and no snapshot
//! can name, and counts the others.

use std::collections::BTreeSet;

use iceberg::spec::TableMetadata;
use krishiv_common::error::KrishivError;
use krishiv_stream::{LeftStaged, PreparedTxn, StagedCleanup};

use super::super::data_file::DataLocations;
use super::super::dynamic::staged::StagedFile;
use super::super::storage::delete_or_warn;
use super::commit::Committer;
use super::names::{Staged, Sweep, hex_ids};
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
    let shown = at.display.trim_end_matches('/');
    for meta in target.registered.io.list(&at.store, &at.path).await? {
        let key: &str = meta.location.as_ref();
        let name = key.rsplit_once('/').map_or(key, |(_, name)| name);
        let Some(file) = Staged::parse(name, target.query, &target.sink) else {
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

/// Deletes the files of transactions whose checkpoint was given up.
///
/// # Errors
/// A transaction that cannot be read. A file that cannot be deleted is logged and stays.
pub(super) async fn discard(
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
    for file in files {
        delete_or_warn(&committer.file_io, file).await;
    }
    Ok(())
}
