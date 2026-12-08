// SPDX-License-Identifier: Apache-2.0
//! The valid set of a `VACUUM` (design `0.4-delta-D1.md` §3.1 item 6, §3.2 "Valid set"): the
//! paths the snapshot still needs, with their parent directories and relative deletion-vector
//! files.
//!
//! The kernel's own tombstone reconciliation cannot give delta-spark's set (its clock and its
//! `<=` cut), so the `add` and `remove` rows are replayed here: the files of the snapshot's
//! `LogSegment` (the commits after the checkpoint, newest first, then the checkpoint parts and
//! their sidecars; classic, multi-part and V2 checkpoints), read through Krishiv's handlers. For
//! each `(path, deletion vector)` key the newest action wins, as in delta-spark's state
//! reconciliation: an `add` is live, a `remove` is a tombstone, kept unless its
//! `deletionTimestamp` (missing = 0) is strictly before the cut. A file the kernel cannot read
//! (a sidecar the manifest names but the store lacks, an unknown checkpoint form) fails the
//! whole `VACUUM` before anything is listed.

use std::collections::HashSet;
use std::str::FromStr;
use std::sync::{Arc, LazyLock};

use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::engine_data::{GetData, RowVisitor, TypedGetData};
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::{KernelError, KernelResult, Snapshot};
use krishiv_common::error::{InternalError, KrishivError};
use object_store::path::Path;
use url::Url;

use super::parents;
use crate::engine::DeltaEngine;
use crate::engine::paths::TableRoot;
use crate::error::{from_kernel, to_kernel};

/// The paths a `VACUUM` must keep.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ValidSet {
    paths: HashSet<Path>,
    /// Live `add` actions seen.
    live: u64,
    /// Tombstones kept (not expired).
    tombstones: u64,
}

impl ValidSet {
    /// Whether `path` (relative to the root) is kept.
    #[must_use]
    pub fn contains(&self, path: &Path) -> bool {
        self.paths.contains(path)
    }

    /// The paths kept, in no order.
    pub fn iter(&self) -> impl Iterator<Item = &Path> {
        self.paths.iter()
    }

    /// The number of paths kept.
    #[must_use]
    pub fn len(&self) -> usize {
        self.paths.len()
    }

    /// Whether nothing is kept.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    /// The live files of the snapshot.
    #[must_use]
    pub fn live_files(&self) -> u64 {
        self.live
    }

    /// The tombstones not expired at the cut.
    #[must_use]
    pub fn tombstones(&self) -> u64 {
        self.tombstones
    }

    /// The bytes the set holds, roughly: what a reservation for it is sized by.
    #[must_use]
    pub fn estimated_bytes(&self) -> usize {
        self.paths
            .iter()
            .map(|p| p.as_ref().len() + PATH_OVERHEAD)
            .sum()
    }

    /// Keeps a file action's path and its parent directories.
    pub fn insert_file(&mut self, path: Path) {
        for parent in parents(&path) {
            self.paths.insert(parent);
        }
        self.paths.insert(path);
    }

    /// Keeps one path alone (a deletion-vector file: delta-spark adds no parents for it).
    pub fn insert_alone(&mut self, path: Path) {
        self.paths.insert(path);
    }
}

/// Per path, beyond its text: the `String` header and the hash table's slot.
const PATH_OVERHEAD: usize = 48;

/// The decoded path of the log path `raw` (an `add`/`remove` `path`, a URI-encoded relative or
/// absolute path) relative to the table root, or `None` when it lies outside the root (then it
/// protects nothing and is never a candidate, as delta-spark's `getRelativePath`).
///
/// # Errors
/// `INTERNAL_ERROR` naming the path when it cannot be read as a URI, carries a query or fragment,
/// or does not decode: such a path could name a live file, so the `VACUUM` stops.
pub fn relative_path(root: &TableRoot, raw: &str) -> Result<Option<Path>, KrishivError> {
    let url = match Url::parse(raw) {
        Ok(url) => url,
        Err(url::ParseError::RelativeUrlWithoutBase) => {
            root.url().join(raw).map_err(|_| unreadable(raw))?
        }
        Err(_) => return Err(unreadable(raw)),
    };
    if url.query().is_some() || url.fragment().is_some() {
        return Err(unreadable(raw));
    }
    let base = root.url();
    let same_store = url.scheme() == base.scheme()
        && url.username() == base.username()
        && url.host_str() == base.host_str()
        && url.port_or_known_default() == base.port_or_known_default();
    let Some(rest) = url.path().strip_prefix(base.path()) else {
        return Ok(None);
    };
    if !same_store || rest.is_empty() {
        return Ok(None);
    }
    Path::from_url_path(rest)
        .map(Some)
        .map_err(|_| unreadable(raw))
}

fn unreadable(raw: &str) -> KrishivError {
    InternalError {
        message: format!("VACUUM cannot read the log path `{raw}`; nothing was deleted"),
    }
    .into()
}

/// The valid set of `snapshot` with tombstones cut at `cut_ms` (kept when
/// `deletionTimestamp >= cut_ms`). A kernel call: run it inside
/// [`DeltaEngine::delta_blocking`].
///
/// # Errors
/// The kernel's and the handlers' errors (a missing checkpoint part or sidecar, a parse limit,
/// cancellation) as Krishiv errors for the table `table`; `INTERNAL_ERROR` for a path or a
/// deletion vector that cannot be read.
pub fn valid_set(
    engine: &DeltaEngine,
    snapshot: &Snapshot,
    cut_ms: i64,
    table: &str,
) -> Result<ValidSet, KrishivError> {
    let kernel = |err: &KernelError| from_kernel(err, table);
    let actions = snapshot
        .log_segment()
        .read_actions(engine, Arc::clone(&READ_SCHEMA))
        .map_err(|e| kernel(&e))?;
    let mut replay = Replay {
        root: engine.root().clone(),
        cut_ms,
        seen: HashSet::new(),
        valid: ValidSet::default(),
    };
    for batch in actions {
        let batch = batch.map_err(|e| kernel(&e))?;
        replay
            .visit_rows_of(batch.actions.as_ref())
            .map_err(|e| kernel(&e))?;
    }
    Ok(replay.valid)
}

/// The replay's state: the keys seen (newest action first) and the set so far.
struct Replay {
    root: TableRoot,
    cut_ms: i64,
    seen: HashSet<(String, Option<String>)>,
    valid: ValidSet,
}

/// The `add`/`remove` fields the replay reads.
static READ_SCHEMA: LazyLock<Arc<StructType>> = LazyLock::new(|| {
    let dv = || {
        StructField::nullable(
            "deletionVector",
            DataType::Struct(Box::new(StructType::new_unchecked([
                StructField::nullable("storageType", DataType::STRING),
                StructField::nullable("pathOrInlineDv", DataType::STRING),
                StructField::nullable("offset", DataType::INTEGER),
            ]))),
        )
    };
    Arc::new(StructType::new_unchecked([
        StructField::nullable(
            "add",
            DataType::Struct(Box::new(StructType::new_unchecked([
                StructField::nullable("path", DataType::STRING),
                dv(),
            ]))),
        ),
        StructField::nullable(
            "remove",
            DataType::Struct(Box::new(StructType::new_unchecked([
                StructField::nullable("path", DataType::STRING),
                StructField::nullable("deletionTimestamp", DataType::LONG),
                dv(),
            ]))),
        ),
    ]))
});

static COLUMNS: LazyLock<(Vec<ColumnName>, Vec<DataType>)> = LazyLock::new(|| {
    let s = DataType::STRING;
    let i = DataType::INTEGER;
    let l = DataType::LONG;
    let cols: [(&[&str], DataType); 9] = [
        (&["add", "path"], s.clone()),
        (&["add", "deletionVector", "storageType"], s.clone()),
        (&["add", "deletionVector", "pathOrInlineDv"], s.clone()),
        (&["add", "deletionVector", "offset"], i.clone()),
        (&["remove", "path"], s.clone()),
        (&["remove", "deletionTimestamp"], l),
        (&["remove", "deletionVector", "storageType"], s.clone()),
        (&["remove", "deletionVector", "pathOrInlineDv"], s),
        (&["remove", "deletionVector", "offset"], i),
    ];
    cols.into_iter()
        .map(|(name, t)| (ColumnName::new(name.iter().copied()), t))
        .unzip()
});

/// A deletion vector's fields as the log holds them.
pub(super) struct Dv<'a> {
    pub(super) storage: &'a str,
    pub(super) path: &'a str,
    pub(super) offset: Option<i32>,
}

impl Dv<'_> {
    /// delta-spark's and the kernel's unique id: `<storageType><pathOrInlineDv>[@<offset>]`.
    fn unique_id(&self) -> String {
        match self.offset {
            Some(offset) => format!("{}{}@{offset}", self.storage, self.path),
            None => format!("{}{}", self.storage, self.path),
        }
    }
}

/// The deletion vector of the row `row` whose `storageType`, `pathOrInlineDv` and `offset`
/// getters start at `at`; `None` when the action has none.
pub(super) fn dv<'a>(
    getters: &[&'a dyn GetData<'a>],
    at: usize,
    row: usize,
) -> KernelResult<Option<Dv<'a>>> {
    let storage: Option<&str> = getters[at].get_opt(row, "deletionVector.storageType")?;
    let path: Option<&str> = getters[at + 1].get_opt(row, "deletionVector.pathOrInlineDv")?;
    let offset: Option<i32> = getters[at + 2].get_opt(row, "deletionVector.offset")?;
    Ok(match (storage, path) {
        (Some(storage), Some(path)) => Some(Dv {
            storage,
            path,
            offset,
        }),
        _ => None,
    })
}

impl Replay {
    /// Whether this is the newest action of its key (older ones are skipped).
    fn first(&mut self, path: &str, dv: Option<&Dv<'_>>) -> bool {
        self.seen.insert((path.to_owned(), dv.map(Dv::unique_id)))
    }

    /// Keeps an action's path (with its parents) and its relative deletion-vector file.
    fn protect(&mut self, path: &str, dv: Option<&Dv<'_>>) -> KernelResult<()> {
        if let Some(rel) = relative_path(&self.root, path).map_err(to_kernel)? {
            self.valid.insert_file(rel);
        }
        if let Some(dv) = dv
            && let Some(rel) = self.dv_file(dv)?
        {
            self.valid.insert_alone(rel);
        }
        Ok(())
    }

    fn dv_file(&self, dv: &Dv<'_>) -> KernelResult<Option<Path>> {
        dv_file(&self.root, dv)
    }
}

/// The relative path of an on-disk deletion vector stored relative to the table (`u`);
/// absolute (`p`) and inline (`i`) vectors have none (delta-spark's
/// `getDeletionVectorRelativePathAndSize`).
pub(super) fn dv_file(root: &TableRoot, dv: &Dv<'_>) -> KernelResult<Option<Path>> {
    let storage = DeletionVectorStorageType::from_str(dv.storage)?;
    if storage != DeletionVectorStorageType::PersistedRelative {
        return Ok(None);
    }
    let descriptor = DeletionVectorDescriptor {
        storage_type: storage,
        path_or_inline_dv: dv.path.to_owned(),
        offset: dv.offset,
        size_in_bytes: 0,
        cardinality: 0,
    };
    let Some(url) = descriptor.absolute_path(root.url())? else {
        return Ok(None);
    };
    relative_path(root, url.as_str()).map_err(to_kernel)
}

impl RowVisitor for Replay {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&COLUMNS.0, &COLUMNS.1)
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if getters.len() != COLUMNS.0.len() {
            return Err(KernelError::internal_error(format!(
                "VACUUM's log replay expected {} columns, got {}",
                COLUMNS.0.len(),
                getters.len()
            )));
        }
        for row in 0..row_count {
            if let Some(path) = getters[0].get_opt(row, "add.path")? {
                let path: &str = path;
                let dv = dv(getters, 1, row)?;
                if self.first(path, dv.as_ref()) {
                    self.valid.live += 1;
                    self.protect(path, dv.as_ref())?;
                }
            } else if let Some(path) = getters[4].get_opt(row, "remove.path")? {
                let path: &str = path;
                let at: Option<i64> = getters[5].get_opt(row, "remove.deletionTimestamp")?;
                let dv = dv(getters, 6, row)?;
                // delta-spark: expired when `delTimestamp < deleteBeforeTimestamp` (missing = 0).
                if self.first(path, dv.as_ref()) && at.unwrap_or(0) >= self.cut_ms {
                    self.valid.tombstones += 1;
                    self.protect(path, dv.as_ref())?;
                }
            }
        }
        Ok(())
    }
}
