// SPDX-License-Identifier: Apache-2.0
//! A commit that changes the table's metadata and its files at once, through the kernel's
//! own update transaction (an MV full refresh that puts the schema back, `mv/sink.rs`, design
//! `0.4-M3-lake-mvs.md` §2.5).
//!
//! The kernel's update transaction cannot change the schema, so it is built on a **virtual
//! head**: [`pending_head`] is the table's engine with one more commit file in its log, at
//! `head + 1`, holding the new `metaData` (and `protocol` when one is needed) and served from
//! memory. The snapshot at `head + 1` on it has the new schema, column mapping and
//! properties, so the write context the files are written under and the add and remove
//! actions are the kernel's. Its transaction (which would commit `head + 2`) is committed by
//! [`RevertCommitter`], which writes one file at `head + 1` on the real store, put-if-absent:
//! the transaction's `commitInfo`, then the new `protocol` and `metaData`, then the
//! transaction's other actions. A file already at `head + 1` is a lost race. The kernel's
//! post-commit step runs against the virtual head and its outcome is not used:
//! [`RevertState::landed`] says whether the file was written.
//!
//! **Documented residual: a root replaced between the identity check and the put.** The sink
//! checks `metaData.id` at the head it prepared the revert for, then puts `head + 1`
//! put-if-absent. A Delta log has no compare-and-set on table identity: the only atomic
//! primitive of the store is "this file name is absent". If another writer deletes the table
//! root and creates a different table whose log ends at `head` in that window, the put succeeds
//! and carries this table's `protocol`, `metaData` and file actions. Every Delta writer
//! (the kernel's own commit included) has the same window for a plain commit at `head + 1`;
//! the revert is no worse, and its check runs once per attempt, so the window is the time
//! between that read and one object put. Closing it needs a store-side transaction (a
//! catalog-managed commit), which M3 does not have. A later read of the replaced table fails
//! its identity check (`TableReplaced`), so the MV is refused and rebuilt, not read wrongly.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use delta_kernel::committer::{CommitMetadata, CommitResponse, Committer, PublishMetadata};
use delta_kernel::expressions::PredicateRef;
use delta_kernel::schema::SchemaRef;
use delta_kernel::{
    CancellationTokenRef, Engine, EngineData, FileDataReadResultIterator, FileMeta, FileSlice,
    FilteredEngineData, JsonHandler, KernelError, KernelResult, KernelResultIterator,
    KernelResultIteratorStatic, StorageHandler,
};
use serde_json::{Map, Value};
use url::Url;

use super::replace::{action_name, commit_url, log_url};
use crate::engine::json::KrishivJsonHandler;
use crate::engine::json::encode;
use crate::engine::storage::KrishivStorageHandler;
use crate::engine::{DeltaEngine, DeltaLimits};

/// The new metadata lines a revert writes at `head + 1`.
#[derive(Debug, Clone)]
pub(crate) struct RevertActions {
    /// The `protocol` action's body, when the head's protocol does not cover the new metadata.
    pub(crate) protocol: Option<Value>,
    /// The `metaData` action's body.
    pub(crate) metadata: Value,
}

impl RevertActions {
    /// The `protocol` (if any) and `metaData` lines, each ending in a newline.
    fn lines(&self) -> KernelResult<Vec<u8>> {
        let mut out = Vec::new();
        let actions = self
            .protocol
            .iter()
            .map(|p| ("protocol", p))
            .chain(std::iter::once(("metaData", &self.metadata)));
        for (kind, body) in actions {
            let mut action = Map::new();
            action.insert(kind.to_owned(), body.clone());
            let line = serde_json::to_vec(&Value::Object(action))
                .map_err(|e| KernelError::generic(format!("a revert's {kind} as JSON: {e}")))?;
            out.extend_from_slice(&line);
            out.push(b'\n');
        }
        Ok(out)
    }
}

/// What [`RevertCommitter`] shares with the sink that built it.
#[derive(Debug)]
pub(crate) struct RevertState {
    root: Url,
    head: u64,
    /// The head's in-commit timestamp, on a table that has them.
    head_ict: Option<i64>,
    actions: RevertActions,
    /// The metadata size limit a commit file the readers would refuse is checked against.
    limits: DeltaLimits,
    landed: AtomicBool,
    lost: AtomicBool,
}

impl RevertState {
    /// The state of a revert of the table at `root` whose head is `head` (with the in-commit
    /// timestamp `head_ict`, on a table that has them).
    pub(crate) fn new(
        root: Url,
        head: u64,
        head_ict: Option<i64>,
        actions: RevertActions,
        limits: DeltaLimits,
    ) -> Arc<Self> {
        Arc::new(Self {
            root,
            head,
            head_ict,
            actions,
            limits,
            landed: AtomicBool::new(false),
            lost: AtomicBool::new(false),
        })
    }

    /// Whether the commit file was written.
    #[must_use]
    pub(crate) fn landed(&self) -> bool {
        self.landed.load(Ordering::Acquire)
    }

    /// Whether a file was already at `head + 1`.
    #[must_use]
    pub(crate) fn lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }

    /// The virtual commit file at `head + 1`: a `commitInfo` (with an in-commit timestamp, for
    /// a table that has them) and the new metadata.
    fn virtual_file(&self) -> KernelResult<Bytes> {
        let now = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis()),
        )
        .unwrap_or(i64::MAX);
        // Strictly above the head's, as Delta's in-commit timestamps are (another writer's clock
        // may be ahead of this one).
        let ict = self.head_ict.map_or(now, |h| now.max(h.saturating_add(1)));
        let mut info = Map::new();
        info.insert("timestamp".to_owned(), now.into());
        info.insert("inCommitTimestamp".to_owned(), ict.into());
        info.insert("operation".to_owned(), "WRITE".into());
        let mut action = Map::new();
        action.insert("commitInfo".to_owned(), Value::Object(info));
        let mut out = serde_json::to_vec(&Value::Object(action))
            .map_err(|e| KernelError::generic(format!("a revert's commitInfo as JSON: {e}")))?;
        out.push(b'\n');
        out.extend(self.actions.lines()?);
        Ok(Bytes::from(out))
    }
}

/// The committer of a revert's transaction (see the module).
#[derive(Debug)]
pub(crate) struct RevertCommitter(pub(crate) Arc<RevertState>);

impl Committer for RevertCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let state = &self.0;
        let mut info = Vec::new();
        let mut rest = Vec::new();
        for data in actions {
            let data = data?;
            if action_name(&data)? == "commitInfo" {
                info.push(data);
            } else {
                rest.push(data);
            }
        }
        let mut text = encode(Box::new(info.into_iter().map(Ok)))?;
        text.extend(state.actions.lines()?);
        text.extend(encode(Box::new(rest.into_iter().map(Ok)))?);
        let path = commit_url(&state.root, state.head + 1)?;
        let size = text.len() as u64;
        // A commit file the reader would refuse is never written.
        crate::engine::json::check_size(&state.limits, path.as_str(), size)
            .map_err(crate::error::to_kernel)?;
        #[cfg(test)]
        let hooked = test_hooks::at(&state.root, state.head + 1, &text);
        #[cfg(test)]
        if hooked == test_hooks::Put::FailBefore {
            return Err(KernelError::generic(
                "test: the store failed before the put",
            ));
        }
        let put = engine
            .storage_handler()
            .put(&path, Bytes::from(text), false);
        #[cfg(test)]
        let put = match put {
            Ok(()) if hooked == test_hooks::Put::FailAfter => {
                Err(KernelError::generic("test: the store failed after the put"))
            }
            other => other,
        };
        match put {
            Ok(()) => {
                state.landed.store(true, Ordering::Release);
                Ok(CommitResponse::Committed {
                    file_meta: FileMeta::new(path, commit_metadata.in_commit_timestamp(), size),
                })
            }
            Err(KernelError::FileAlreadyExists(_)) => {
                state.lost.store(true, Ordering::Release);
                Ok(CommitResponse::Conflict {
                    version: commit_metadata.version(),
                })
            }
            Err(e) => Err(e),
        }
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, _engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        if publish_metadata.commits_to_publish().is_empty() {
            Ok(())
        } else {
            Err(KernelError::generic(
                "a Delta revert does not publish catalog commits",
            ))
        }
    }
}

/// The virtual commit at `head + 1` a [`DeltaEngine`] holds (`DeltaEngine::with_pending`):
/// its storage handler lists the log up to `head` and then this file, and its JSON handler
/// reads this file from memory. Files of the real log past `head` are not listed, so a commit
/// that lands meanwhile does not mix into the virtual snapshot; it makes the revert's put find
/// a file there.
#[derive(Debug)]
pub(crate) struct VirtualCommit {
    log: Url,
    head: u64,
    meta: FileMeta,
    bytes: Bytes,
}

impl VirtualCommit {
    /// The storage handler over `inner`.
    pub(crate) fn storage(
        self: &Arc<Self>,
        inner: Arc<KrishivStorageHandler>,
    ) -> Arc<dyn StorageHandler> {
        Arc::new(WithCommit {
            inner,
            pending: Arc::clone(self),
        })
    }

    /// The JSON handler over `inner`.
    pub(crate) fn json(self: &Arc<Self>, inner: Arc<KrishivJsonHandler>) -> Arc<dyn JsonHandler> {
        Arc::new(VirtualJson {
            inner,
            pending: Arc::clone(self),
        })
    }

    /// Whether `url` is a log file of a version past `head` (a commit, checkpoint, CRC or
    /// compaction file is named by its leading version; a compaction also by its end version).
    fn past_head(&self, url: &Url) -> bool {
        let Some(name) = url.as_str().strip_prefix(self.log.as_str()) else {
            return false;
        };
        let version = |s: &str| -> Option<u64> {
            let digits: String = s.chars().take_while(char::is_ascii_digit).collect();
            (digits.len() == 20)
                .then(|| digits.parse::<u64>().ok())
                .flatten()
        };
        if version(name).is_some_and(|v| v > self.head) {
            return true;
        }
        // A compaction `<start>.<end>.compacted.json` holds actions up to `end`.
        name.ends_with(".compacted.json")
            && name
                .split_once('.')
                .and_then(|(_, rest)| version(rest))
                .is_some_and(|end| end > self.head)
    }
}

/// `engine` with the virtual head of `state` (see the module).
///
/// # Errors
/// A table root without a `_delta_log/` URL; the virtual file as JSON.
pub(crate) fn pending_head(engine: &DeltaEngine, state: &RevertState) -> KernelResult<DeltaEngine> {
    let path = commit_url(&state.root, state.head + 1)?;
    let bytes = state.virtual_file()?;
    Ok(engine.with_pending(Arc::new(VirtualCommit {
        log: log_url(&state.root)?,
        head: state.head,
        meta: FileMeta::new(path, 0, bytes.len() as u64),
        bytes,
    })))
}

/// A storage handler whose log ends at `head` and then holds one more commit file in memory.
struct WithCommit {
    inner: Arc<KrishivStorageHandler>,
    pending: Arc<VirtualCommit>,
}

impl StorageHandler for WithCommit {
    fn list_from(&self, path: &Url) -> KernelResult<KernelResultIteratorStatic<FileMeta>> {
        self.list_from_with_cancellation(path, None)
    }

    fn list_from_with_cancellation(
        &self,
        path: &Url,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<KernelResultIteratorStatic<FileMeta>> {
        let listed = self
            .inner
            .list_from_with_cancellation(path, cancellation_token)?;
        self.inner.check_cancelled()?;
        let p = &self.pending;
        if !path.as_str().starts_with(p.log.as_str()) {
            return Ok(listed);
        }
        let mut files = Vec::new();
        for f in listed {
            let f = f?;
            if !p.past_head(&f.location) {
                files.push(f);
            }
        }
        if p.meta.location.as_str() >= path.as_str() {
            files.push(p.meta.clone());
        }
        files.sort_by(|a, b| a.location.as_str().cmp(b.location.as_str()));
        Ok(Box::new(files.into_iter().map(Ok)))
    }

    fn read_files(&self, files: Vec<FileSlice>) -> KernelResult<KernelResultIteratorStatic<Bytes>> {
        self.read_files_with_cancellation(files, None)
    }

    fn read_files_with_cancellation(
        &self,
        files: Vec<FileSlice>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<KernelResultIteratorStatic<Bytes>> {
        self.inner.check_cancelled()?;
        let p = &self.pending;
        if !files.iter().any(|(u, _)| *u == p.meta.location) {
            return self
                .inner
                .read_files_with_cancellation(files, cancellation_token);
        }
        let mut out = Vec::with_capacity(files.len());
        for slice in files {
            if slice.0 == p.meta.location {
                out.push(Ok(p.bytes.clone()));
            } else {
                let token = cancellation_token.clone();
                out.extend(
                    self.inner
                        .read_files_with_cancellation(vec![slice], token)?,
                );
            }
        }
        Ok(Box::new(out.into_iter()))
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.inner.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.inner.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.inner.check_cancelled()?;
        if *path == self.pending.meta.location {
            return Ok(self.pending.meta.clone());
        }
        self.inner.head(path)
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.inner.delete(path)
    }
}

/// The JSON handler of [`VirtualCommit`]: the virtual commit file is parsed from memory, in its
/// place among the files asked for.
struct VirtualJson {
    inner: Arc<KrishivJsonHandler>,
    pending: Arc<VirtualCommit>,
}

impl JsonHandler for VirtualJson {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.inner.parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        self.inner.check_cancelled()?;
        let at = &self.pending.meta.location;
        if !files.iter().any(|f| f.location == *at) {
            return self
                .inner
                .read_json_files(files, physical_schema, predicate);
        }
        // Lazy: a run of historical files is read only when the caller reaches it, so a long
        // uncheckpointed log is never decoded into one buffer; the virtual commit stays in place.
        let at = at.clone();
        let runs: Vec<Vec<FileMeta>> = files
            .chunk_by(|a, b| (a.location == at) == (b.location == at))
            .map(<[FileMeta]>::to_vec)
            .collect();
        let this_inner = Arc::clone(&self.inner);
        let pending = Arc::clone(&self.pending);
        let iter = runs
            .into_iter()
            .flat_map(move |run| -> FileDataReadResultIterator {
                if run[0].location == at {
                    let mut items: Vec<KernelResult<Box<dyn EngineData>>> = Vec::new();
                    for f in &run {
                        match this_inner.read_bytes(
                            f.location.as_str(),
                            &pending.bytes,
                            &physical_schema,
                        ) {
                            Ok(v) => items.extend(v.into_iter().map(Ok)),
                            Err(e) => items.push(Err(e)),
                        }
                    }
                    Box::new(items.into_iter())
                } else {
                    match this_inner.read_json_files(
                        &run,
                        Arc::clone(&physical_schema),
                        predicate.clone(),
                    ) {
                        Ok(it) => it,
                        Err(e) => Box::new(std::iter::once(Err(e))),
                    }
                }
            });
        Ok(Box::new(iter))
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn Iterator<Item = KernelResult<FilteredEngineData>> + Send + '_>,
        overwrite: bool,
    ) -> KernelResult<u64> {
        self.inner.write_json_file(path, data, overwrite)
    }
}

/// Test-only hooks of the revert's put, keyed by table root: a test writes a foreign commit at
/// the revert's version before its put (a lost race), or makes the store fail before or after
/// it.
#[cfg(test)]
mod past_head_tests {
    use super::*;

    #[test]
    fn a_compaction_ending_past_the_head_is_past_it() {
        let log = Url::parse("memory:///t/_delta_log/").unwrap();
        let commit = VirtualCommit {
            log: log.clone(),
            head: 10,
            meta: FileMeta::new(log.join("00000000000000000011.json").unwrap(), 0, 0),
            bytes: Bytes::new(),
        };
        let at = |n: &str| commit.past_head(&log.join(n).unwrap());
        assert!(!at("00000000000000000010.json"));
        assert!(at("00000000000000000011.json"));
        assert!(!at(
            "00000000000000000008.00000000000000000010.compacted.json"
        ));
        assert!(at(
            "00000000000000000009.00000000000000000011.compacted.json"
        ));
    }
}

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex, PoisonError};

    use url::Url;

    /// What the put does after its hook.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Put {
        /// Puts as usual.
        Normal,
        /// Fails without putting.
        FailBefore,
        /// Puts, then reports a failure.
        FailAfter,
    }

    /// A hook: given the version about to be put and the commit file's text.
    pub(crate) type Hook = Arc<dyn Fn(u64, &[u8]) -> Put + Send + Sync>;

    static HOOKS: Mutex<BTreeMap<String, Hook>> = Mutex::new(BTreeMap::new());

    /// Runs `hook` before every revert put of the table at `root`.
    pub(crate) fn set(root: &Url, hook: Hook) {
        HOOKS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(root.to_string(), hook);
    }

    /// A hook run before an MV overwrite without a revert commits.
    pub(crate) type Before = Arc<dyn Fn() + Send + Sync>;

    static BEFORE: Mutex<BTreeMap<String, Before>> = Mutex::new(BTreeMap::new());

    /// Runs `hook` before every MV overwrite commit (no revert) of the table at `root`.
    pub(crate) fn set_before_commit(root: &Url, hook: Before) {
        BEFORE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(root.to_string(), hook);
    }

    /// An MV overwrite of the table at `root` is about to commit.
    pub(crate) fn before_commit(root: &Url) {
        let hook = BEFORE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(root.as_str())
            .cloned();
        if let Some(h) = hook {
            h();
        }
    }

    /// The revert of the table at `root` is about to put `text` at `version`.
    pub(crate) fn at(root: &Url, version: u64, text: &[u8]) -> Put {
        let hook = HOOKS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(root.as_str())
            .cloned();
        hook.map_or(Put::Normal, |h| h(version, text))
    }
}
