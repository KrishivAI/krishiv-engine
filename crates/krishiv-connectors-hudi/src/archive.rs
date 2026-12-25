// SPDX-License-Identifier: Apache-2.0
//! The archived commits of table version 8 and later, whose changes an incremental read cannot return: the
//! library reads the active timeline only.
//!
//! Hudi moves old commits into Parquet files under `.hoodie/timeline/history`. `manifest_<n>` lists the files
//! of version `<n>`, and `_version_` holds the current one.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::{DataType, Field, Schema};
use futures::{StreamExt, TryStreamExt};
use krishiv_common::error::KrishivError;
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{
    ByteRange, ColumnPath, FieldMapping, FileFormat, FileRef, FormatOptions, IoContext,
    ScanOptions, ScanRequest, ScanStream, StoreId, VersionToken,
};
use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool, TreePool};
use object_store::path::Path;

use crate::error::internal;

/// How many history files are read at a time.
const READING: usize = 8;
/// The actions that change rows, as Hudi's `getCommitsTimeline` has them.
const COMMITS: [&str; 4] = ["commit", "deltacommit", "replacecommit", "clustering"];

/// The folder of the archived commits, under the table's folder `root`.
pub(crate) fn history(
    root: &Path,
    options: &HashMap<String, String>,
) -> Result<Path, KrishivError> {
    let option = |key: &str, default: &str| {
        let value = options.get(key).map(|v| v.trim_matches('/'));
        let value = value.filter(|v| !v.is_empty());
        value.unwrap_or(default).to_owned()
    };
    let folder = format!(
        "{root}/.hoodie/{}/{}",
        option("hoodie.timeline.path", "timeline"),
        option("hoodie.timeline.history.path", "history")
    );
    Path::parse(&folder).map_err(|e| internal(format!("the Hudi archive folder {folder}: {e}")))
}

/// Whether a commit archived in `history` completed after `begin`, and not after `end`: the window of an
/// incremental read, which Hudi matches with completion times.
pub(crate) async fn has_commit_in(
    io: &IoContext,
    store: &StoreId,
    history: &Path,
    begin: &str,
    end: Option<&str>,
) -> Result<bool, KrishivError> {
    let Some(version) = io
        .get_object(store, &history.clone().join("_version_"))
        .await?
    else {
        return Ok(false);
    };
    let bad = |what: &str| internal(format!("the Hudi archive {history}: {what}"));
    let version = std::str::from_utf8(&version).map_err(|_| bad("its version is not text"))?;
    let manifest = history.clone().join(format!("manifest_{}", version.trim()));
    let manifest = io.get_object(store, &manifest).await?;
    let manifest = manifest.ok_or_else(|| bad("its manifest is missing"))?;
    let files = files(&manifest).ok_or_else(|| bad("its manifest is not one"))?;
    // The query's pool, else the runtime's root, so that the read stays under the process limit.
    let pool = io.memory_pool().or_else(|| io.runtime_memory().cloned());
    let pool: Arc<dyn MemoryPool> = pool.unwrap_or_else(|| TreePool::new(&MemoryConfig::default()));
    let memory = ConsumerHandle::register(pool, "Hudi archived commits", None);
    let mut found = futures::stream::iter(files)
        .map(|(name, size)| {
            let file = FileRef {
                store: store.clone(),
                path: history.clone().join(name),
                size,
                // Hudi never rewrites a history file under its name.
                version: VersionToken::Immutable,
                modified_micros: None,
            };
            file_has_commit_in(io, file, &memory, begin, end)
        })
        .buffer_unordered(READING);
    while let Some(found) = found.try_next().await? {
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The names and sizes of the files `manifest` lists.
fn files(manifest: &[u8]) -> Option<Vec<(String, u64)>> {
    let manifest: serde_json::Value = serde_json::from_slice(manifest).ok()?;
    let files = manifest.get("files")?.as_array()?.iter();
    files
        .map(|f| {
            let name = f.get("fileName")?.as_str()?;
            Some((name.to_owned(), f.get("fileLen")?.as_u64()?))
        })
        .collect()
}

async fn file_has_commit_in(
    io: &IoContext,
    file: FileRef,
    memory: &Arc<ConsumerHandle>,
    begin: &str,
    end: Option<&str>,
) -> Result<bool, KrishivError> {
    let names = ["completionTime", "action"];
    let schema = Schema::new(names.map(|n| Field::new(n, DataType::Utf8, true)).to_vec());
    let columns = names.map(ColumnPath::new).to_vec();
    let mut request = ScanRequest::new(Arc::new(schema), columns);
    request.mapping = FieldMapping::ByName {
        case_sensitive: true,
    };
    let whole = ByteRange::whole(file.size);
    let mut stream = ScanStream::open(
        io,
        &ParquetFormat,
        file,
        whole,
        &request,
        &FormatOptions::defaults(ParquetFormat.options()),
        memory.reservation(),
        ScanOptions::default(),
    )
    .await?;
    while let Some(batch) = stream.next_batch().await? {
        if commit_in(&batch, begin, end)
            .ok_or_else(|| internal("a Hudi history file without its columns"))?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether `batch`, of completion times and actions, has a commit in the window. One without a completion
/// time, from before Hudi wrote them there, counts: nothing says it is outside.
fn commit_in(batch: &RecordBatch, begin: &str, end: Option<&str>) -> Option<bool> {
    let times = batch.columns().first()?.as_string_opt::<i32>()?;
    let actions = batch.columns().get(1)?.as_string_opt::<i32>()?;
    let inside = |t: &str| t > begin && end.is_none_or(|end| t <= end);
    Some(times.iter().zip(actions).any(|(time, action)| {
        action.is_none_or(|a| COMMITS.contains(&a)) && time.is_none_or(inside)
    }))
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;

    use super::*;

    fn batch(rows: &[(Option<&str>, &str)]) -> RecordBatch {
        let times: StringArray = rows.iter().map(|r| r.0).collect();
        let actions: StringArray = rows.iter().map(|r| Some(r.1)).collect();
        RecordBatch::try_from_iter([
            ("completionTime", Arc::new(times) as arrow_array::ArrayRef),
            ("action", Arc::new(actions)),
        ])
        .unwrap()
    }

    #[test]
    fn the_window_excludes_its_start_and_includes_its_end() {
        let b = batch(&[(Some("003"), "commit"), (Some("009"), "clean")]);
        assert_eq!(commit_in(&b, "002", None), Some(true));
        assert_eq!(commit_in(&b, "003", None), Some(false));
        assert_eq!(commit_in(&b, "001", Some("003")), Some(true));
        assert_eq!(commit_in(&b, "001", Some("002")), Some(false));
        assert_eq!(
            commit_in(&batch(&[(None, "commit")]), "003", None),
            Some(true)
        );
    }

    #[test]
    fn a_manifest_lists_its_files() {
        let m = br#"{"files": [{"fileName": "1_2_0.parquet", "fileLen": 7}]}"#;
        assert_eq!(files(m), Some(vec![("1_2_0.parquet".to_owned(), 7)]));
        assert_eq!(files(b"{}"), None);
    }
}
