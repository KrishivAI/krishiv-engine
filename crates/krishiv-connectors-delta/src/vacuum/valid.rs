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
//! whole `VACUUM` before anything is deleted.
//!
//! The files that a reader's history needs ([`super::floor`]) are kept beside them: the `remove`
//! and `cdc` paths of the commits after its version, whatever their time.
//!
//! A path is kept in every spelling under which the listing may show it ([`Spellings`]): the root
//! may be reached through a link, and the log may encode a character or leave it as it is.
//!
//! The hash mode holds the newest action of every key (`seen`) while it replays, charged with the
//! set. The spill mode holds no key: it sends every action's rows, numbered newest first, to a
//! sort that keeps the newest of each key ([`super::compare`]).

use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::{Component, Path as FsPath, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, LazyLock};

use arrow_array::RecordBatch;
use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::engine_data::{GetData, RowVisitor, TypedGetData};
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::{Engine, KernelError, KernelResult, Snapshot};
use krishiv_common::error::{
    KrishivDeltaVacuumPathUnreadable, KrishivError, KrishivUnsupportedFeature,
};
use krishiv_memory::Reservation;
use object_store::path::Path;
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::error::TrySendError;
use url::Url;

use super::compare::{ActionRow, Stop, action_batch, stopped};
use super::{Horizon, below, lite, parents};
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

/// Per key of the replay, beyond its text: two `String` headers and the hash table's slot.
const KEY_OVERHEAD: usize = 64;

/// The most links followed for one path (Linux's own limit).
const MAX_LINKS: usize = 40;

/// The paths below the root that one log path stands for.
#[derive(Debug, Default)]
struct Spellings {
    /// The file itself: the path as the log names it, or, when that lies outside the root, the
    /// place on disk it leads to. `None` when neither lies below the root.
    file: Option<Path>,
    /// Every path to keep for it: `file`, the place on disk, and each link on the way (removing
    /// a link would cut the file off as well).
    all: Vec<Path>,
}

/// The decoded path of the log path `raw` (an `add`/`remove` `path`, a URI-encoded relative or
/// absolute path) relative to the table root, or `None` when it lies outside the root (then it
/// is never a candidate, as delta-spark's `getRelativePath`). Paths are compared decoded, and on
/// a local root also with links resolved, as the reader judges them.
///
/// # Errors
/// `KRISHIV_DELTA_VACUUM_PATH_UNREADABLE` when it cannot be read as a URI, carries a query or
/// fragment,
/// does not decode, or its place on a local disk cannot be told; `KRISHIV_UNSUPPORTED_FEATURE`
/// when it names another store than the table's (delta-spark fails too). Such a path could name
/// a live file, so the `VACUUM` stops.
pub fn relative_path(root: &TableRoot, raw: &str) -> Result<Option<Path>, KrishivError> {
    Ok(spellings(root, raw)?.file)
}

/// The [`Spellings`] of the log path `raw`.
fn spellings(root: &TableRoot, raw: &str) -> Result<Spellings, KrishivError> {
    let url = match Url::parse(raw) {
        Ok(url) => url,
        Err(url::ParseError::RelativeUrlWithoutBase) => {
            root.url().join(raw).map_err(|e| unreadable(raw, &e))?
        }
        Err(e) => return Err(unreadable(raw, &e)),
    };
    if url.query().is_some() || url.fragment().is_some() {
        return Err(unreadable(raw, &"it has a query or a fragment"));
    }
    let base = root.url();
    if !same_store(&url, base) {
        return Err(KrishivUnsupportedFeature {
            feature: format!(
                "VACUUM of the table `{base}`, whose log names `{raw}` in another store (nothing \
                 was deleted)"
            ),
        }
        .into());
    }
    let decoded = |url: &Url| Path::from_url_path(url.path()).map_err(|e| unreadable(raw, &e));
    let named = below(&decoded(base)?, &decoded(&url)?);
    let mut all: Vec<Path> = named.iter().cloned().collect();
    let mut place = None;
    if let Some(dir) = root.local_dir() {
        let at = url
            .to_file_path()
            .map_err(|()| unreadable(raw, &"it is not a local file path"))?;
        for step in on_disk(&at).map_err(|e| unreadable(raw, &e))? {
            place = match step.strip_prefix(dir) {
                Ok(rest) => object_path(rest)
                    .ok_or_else(|| unreadable(raw, &"no object path can name its place on disk"))?,
                Err(_) => None,
            };
            if let Some(p) = &place
                && !all.contains(p)
            {
                all.push(p.clone());
            }
        }
    }
    Ok(Spellings {
        file: named.or(place),
        all,
    })
}

/// Whether two URLs name the same store, whichever of its schemes each is written with (Spark
/// writes `s3a://` for the bucket Krishiv opens as `s3://`). `az://container` names no account, so
/// it is not known to be the store of an `abfss://container@account` URL.
fn same_store(a: &Url, b: &Url) -> bool {
    let scheme = |u: &Url| match u.scheme() {
        "s3a" | "s3n" => "s3".to_owned(),
        "abfss" => "abfs".to_owned(),
        other => other.to_owned(),
    };
    scheme(a) == scheme(b)
        && a.username() == b.username()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

/// Where the local `path` leads: each link met on the way (where it lies, every directory above
/// it resolved), then the place itself. A part that does not exist is taken as it is written.
fn on_disk(path: &FsPath) -> std::io::Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    let mut path = path.to_path_buf();
    'resolve: for _ in 0..=MAX_LINKS {
        let mut at = PathBuf::new();
        let mut parts = path.components();
        while let Some(part) = parts.next() {
            match part {
                Component::CurDir => continue,
                Component::ParentDir => {
                    at.pop();
                    continue;
                }
                Component::Prefix(_) | Component::RootDir => {
                    at.push(part);
                    continue;
                }
                Component::Normal(name) => at.push(name),
            }
            let meta = match at.symlink_metadata() {
                Ok(meta) => meta,
                Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
                    continue;
                }
                Err(e) => return Err(e),
            };
            if meta.file_type().is_symlink() {
                let target = at.read_link()?;
                out.push(at.clone());
                at.pop();
                path = at.join(target).join(parts.as_path());
                continue 'resolve;
            }
        }
        // The name as the directory holds it, where a file system ignores case.
        let canonical = at.canonicalize().ok().filter(|c| *c != at);
        out.push(at);
        out.extend(canonical);
        return Ok(out);
    }
    Err(std::io::Error::other("too many links"))
}

/// `rest`, a local path below the root, as the listing names it: `Some(None)` for the root
/// itself, `None` for a name no object path holds.
fn object_path(rest: &FsPath) -> Option<Option<Path>> {
    let parts = rest
        .components()
        .map(|c| c.as_os_str().to_str())
        .collect::<Option<Vec<_>>>()?;
    if parts.is_empty() {
        return Some(None);
    }
    Path::parse(parts.join("/")).ok().map(Some)
}

/// The error for the log path `raw`, which cannot be read because of `reason`.
fn unreadable(raw: &str, reason: &dyn std::fmt::Display) -> KrishivError {
    KrishivDeltaVacuumPathUnreadable {
        path: raw.to_owned(),
        reason: reason.to_string(),
    }
    .into()
}

/// The valid set of `snapshot` with tombstones cut at `keep.cut_ms` (kept when
/// `deletionTimestamp >= cut_ms`) and the history `keep` holds. A kernel call: run it inside
/// [`DeltaEngine::delta_blocking`].
///
/// # Errors
/// The kernel's and the handlers' errors (a missing checkpoint part or sidecar, a parse limit,
/// cancellation) as Krishiv errors for the table `table`; `KRISHIV_DELTA_VACUUM_PATH_UNREADABLE` for
/// a path and `INTERNAL_ERROR` for a deletion vector that cannot be read.
pub fn valid_set(
    engine: &DeltaEngine,
    snapshot: &Snapshot,
    keep: &Horizon,
    table: &str,
) -> Result<ValidSet, KrishivError> {
    let mut keeper = HashKeeper::default();
    replay(engine, snapshot, keep, table, &mut keeper)?;
    Ok(keeper.valid)
}

/// As [`valid_set`], charging the set and the replay's keys to `budget` as they grow (one
/// `try_grow` per [`GROW_EVERY`] new paths and keys, and one for the rest at the end). The set
/// comes back with the reservation holding it (the keys' part given back), to be dropped with it.
/// `None` when the budget refuses a grant: the set built so far is dropped and `budget` freed, and
/// the caller compares in the spill mode instead.
///
/// # Errors
/// As [`valid_set`].
pub(crate) fn valid_set_within(
    engine: &DeltaEngine,
    snapshot: &Snapshot,
    keep: &Horizon,
    table: &str,
    budget: Reservation,
) -> Result<Option<(ValidSet, Reservation)>, KrishivError> {
    let mut keeper = HashKeeper {
        budget: Some(Budget {
            reservation: budget,
            pending: 0,
            since: 0,
            refused: false,
        }),
        ..HashKeeper::default()
    };
    let replayed = replay(engine, snapshot, keep, table, &mut keeper);
    if keeper.budget.as_ref().is_some_and(|b| b.refused) {
        return Ok(None);
    }
    replayed?;
    let Some(mut budget) = keeper.budget else {
        return Ok(None);
    };
    if budget.reservation.try_grow(budget.pending).is_err() {
        return Ok(None);
    }
    keeper.seen = HashSet::new();
    budget.reservation.shrink(keeper.seen_bytes);
    Ok(Some((keeper.valid, budget.reservation)))
}

/// As [`valid_set`], sending every action's rows (its kept paths, parents and repeats included,
/// or one row without a path for an action that keeps nothing) to `tx` as [`action_batch`]es of
/// [`FEED_ROWS`] rows, for the spill mode's sort, which drops the rows of older actions. Waits on
/// the calling log-pool thread while the channel is full, until `stop` is cancelled. A reader that
/// has gone ends the feed early without an error: `stop` records it and the reader's own failure
/// is the one to report.
///
/// # Errors
/// As [`valid_set`], for a superseded action's path too.
pub(crate) fn valid_rows_to(
    engine: &DeltaEngine,
    snapshot: &Snapshot,
    keep: &Horizon,
    table: &str,
    tx: Sender<Result<RecordBatch, KrishivError>>,
    stop: &Arc<Stop>,
) -> Result<(), KrishivError> {
    let mut keeper = FeedKeeper {
        tx,
        stop: Arc::clone(stop),
        rows: Vec::with_capacity(FEED_ROWS),
        key: String::new(),
        seq: 0,
    };
    let fed = replay(engine, snapshot, keep, table, &mut keeper)
        .and_then(|()| keeper.flush().map_err(|e| from_kernel(&e, table)));
    if stop.reader_gone() { Ok(()) } else { fed }
}

fn replay<K: Keeper>(
    engine: &DeltaEngine,
    snapshot: &Snapshot,
    keep: &Horizon,
    table: &str,
    keeper: &mut K,
) -> Result<(), KrishivError> {
    let kernel = |err: &KernelError| from_kernel(err, table);
    let actions = snapshot
        .log_segment()
        .read_actions(engine, Arc::clone(&READ_SCHEMA))
        .map_err(|e| kernel(&e))?;
    let mut replay = Replay {
        root: engine.root().clone(),
        cut_ms: keep.cut_ms,
        keeper,
        live: 0,
        tombstones: 0,
    };
    if !keep.commits.is_empty() {
        let later = engine
            .json_handler()
            .read_json_files(&keep.commits, Arc::clone(&lite::READ_SCHEMA), None)
            .map_err(|e| kernel(&e))?;
        for batch in later {
            let batch = batch.map_err(|e| kernel(&e))?;
            History(&mut replay)
                .visit_rows_of(batch.as_ref())
                .map_err(|e| kernel(&e))?;
        }
    }
    for batch in actions {
        let batch = batch.map_err(|e| kernel(&e))?;
        replay
            .visit_rows_of(batch.actions.as_ref())
            .map_err(|e| kernel(&e))?;
    }
    let (live, tombstones) = (replay.live, replay.tombstones);
    keeper.counted(live, tombstones);
    Ok(())
}

/// Rows per batch fed to the spill mode's sort, and paths per `try_grow` in the hash mode.
pub(crate) const FEED_ROWS: usize = 1024;
/// The spill feed's wait for room in its channel.
const FEED_WAIT: std::time::Duration = std::time::Duration::from_millis(1);
/// Paths and keys kept between two grants of the hash mode's budget.
pub(crate) const GROW_EVERY: usize = FEED_ROWS;

/// Where the replay puts a kept path.
trait Keeper {
    /// Meets the next action (newest first) of the file `path` with the deletion vector `dv`;
    /// `kept` when it keeps its paths. `false`: a newer action of the same key came before, so
    /// this one is skipped.
    ///
    /// # Errors
    /// As [`Self::keep`].
    fn action(&mut self, path: &str, dv: Option<&Dv<'_>>, kept: bool) -> KernelResult<bool>;
    /// Keeps one path of the last action.
    ///
    /// # Errors
    /// A refused grant or a closed channel stops the replay.
    fn keep(&mut self, path: Path) -> KernelResult<()>;
    /// Notes that the last action, though kept, has no path below the root.
    ///
    /// # Errors
    /// As [`Self::keep`].
    fn keep_none(&mut self) -> KernelResult<()> {
        Ok(())
    }
    /// The replay's counts, when it ends.
    fn counted(&mut self, live: u64, tombstones: u64);
}

/// The hash mode: a [`ValidSet`] and the keys seen, charged to a budget when there is one.
#[derive(Default)]
struct HashKeeper {
    valid: ValidSet,
    seen: HashSet<(String, Option<String>)>,
    /// What the keys in `seen` are charged as.
    seen_bytes: usize,
    budget: Option<Budget>,
}

struct Budget {
    reservation: Reservation,
    /// Bytes kept since the last grant.
    pending: usize,
    /// Paths and keys kept since the last grant.
    since: usize,
    refused: bool,
}

impl HashKeeper {
    /// Charges `bytes` just kept, dropping everything when the budget refuses.
    fn charge(&mut self, bytes: usize) -> KernelResult<()> {
        let Some(budget) = self.budget.as_mut() else {
            return Ok(());
        };
        budget.pending += bytes;
        budget.since += 1;
        if budget.since < GROW_EVERY {
            return Ok(());
        }
        budget.since = 0;
        let grant = std::mem::take(&mut budget.pending);
        if budget.reservation.try_grow(grant).is_ok() {
            return Ok(());
        }
        budget.refused = true;
        self.valid = ValidSet::default();
        self.seen = HashSet::new();
        let held = budget.reservation.size();
        budget.reservation.shrink(held);
        Err(KernelError::generic(
            "VACUUM's valid set is over its memory budget",
        ))
    }
}

impl Keeper for HashKeeper {
    fn action(&mut self, path: &str, dv: Option<&Dv<'_>>, _kept: bool) -> KernelResult<bool> {
        let dv = dv.map(Dv::unique_id);
        let bytes = path.len() + dv.as_ref().map_or(0, String::len) + KEY_OVERHEAD;
        if !self.seen.insert((path.to_owned(), dv)) {
            return Ok(false);
        }
        self.seen_bytes += bytes;
        self.charge(bytes)?;
        Ok(true)
    }

    fn keep(&mut self, path: Path) -> KernelResult<()> {
        let bytes = path.as_ref().len() + PATH_OVERHEAD;
        if !self.valid.paths.insert(path) {
            return Ok(());
        }
        self.charge(bytes)
    }

    fn counted(&mut self, live: u64, tombstones: u64) {
        self.valid.live = live;
        self.valid.tombstones = tombstones;
    }
}

/// The spill mode: rows in batches through a channel.
struct FeedKeeper {
    tx: Sender<Result<RecordBatch, KrishivError>>,
    stop: Arc<Stop>,
    rows: Vec<ActionRow>,
    /// The last action's key and its number, counted from the newest.
    key: String,
    seq: i64,
}

impl FeedKeeper {
    fn push(&mut self, path: Option<String>) -> KernelResult<()> {
        self.rows.push(ActionRow {
            key: self.key.clone(),
            seq: self.seq,
            path,
        });
        if self.rows.len() >= FEED_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> KernelResult<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.rows);
        let mut batch = Ok(action_batch(&rows).map_err(to_kernel)?);
        // A log-pool thread: wait for room without a runtime, stopping when the comparison is
        // stopped (another part failed), so a full channel never holds the thread.
        loop {
            match self.tx.try_send(batch) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(back)) => {
                    if self.stop.is_cancelled() {
                        return Err(to_kernel(stopped()));
                    }
                    batch = back;
                    std::thread::sleep(FEED_WAIT);
                }
                Err(TrySendError::Closed(_)) => {
                    // Ends the replay; `valid_rows_to` leaves the report to the sort.
                    self.stop.set_reader_gone();
                    return Err(to_kernel(stopped()));
                }
            }
        }
    }
}

impl Keeper for FeedKeeper {
    fn action(&mut self, path: &str, dv: Option<&Dv<'_>>, kept: bool) -> KernelResult<bool> {
        self.seq += 1;
        // The length keeps `path` and the vector's id apart.
        self.key = match dv {
            Some(dv) => format!("{}:{path}+{}", path.len(), dv.unique_id()),
            None => format!("{}:{path}", path.len()),
        };
        if !kept {
            self.push(None)?;
        }
        Ok(true)
    }

    fn keep(&mut self, path: Path) -> KernelResult<()> {
        self.push(Some(path.into()))
    }

    fn keep_none(&mut self) -> KernelResult<()> {
        self.push(None)
    }

    fn counted(&mut self, _live: u64, _tombstones: u64) {}
}

/// The replay's state: where actions and kept paths go, and the counts.
struct Replay<'k, K> {
    root: TableRoot,
    cut_ms: i64,
    keeper: &'k mut K,
    live: u64,
    tombstones: u64,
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

impl<K: Keeper> Replay<'_, K> {
    /// Keeps an action's paths (with their parents) and its relative deletion-vector file.
    fn protect(&mut self, path: &str, dv: Option<&Dv<'_>>) -> KernelResult<()> {
        let kept = spellings(&self.root, path).map_err(to_kernel)?.all;
        // The action's own row, so it supersedes older ones even when it keeps no path here.
        if kept.is_empty() {
            self.keeper.keep_none()?;
        }
        for rel in kept {
            for parent in parents(&rel) {
                self.keeper.keep(parent)?;
            }
            self.keeper.keep(rel)?;
        }
        if let Some(dv) = dv
            && let Some(url) = dv_url(&self.root, dv)?
        {
            for rel in spellings(&self.root, url.as_str()).map_err(to_kernel)?.all {
                self.keeper.keep(rel)?;
            }
        }
        Ok(())
    }
}

/// The URL of an on-disk deletion vector stored relative to the table (`u`); absolute (`p`) and
/// inline (`i`) vectors have none (delta-spark's `getDeletionVectorRelativePathAndSize`).
fn dv_url(root: &TableRoot, dv: &Dv<'_>) -> KernelResult<Option<Url>> {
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
    descriptor.absolute_path(root.url())
}

/// The root-relative path of the relative deletion vector `dv`, as [`relative_path`].
pub(super) fn dv_file(root: &TableRoot, dv: &Dv<'_>) -> KernelResult<Option<Path>> {
    match dv_url(root, dv)? {
        Some(url) => relative_path(root, url.as_str()).map_err(to_kernel),
        None => Ok(None),
    }
}

impl<K: Keeper> RowVisitor for Replay<'_, K> {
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
                if self.keeper.action(path, dv.as_ref(), true)? {
                    self.live += 1;
                    self.protect(path, dv.as_ref())?;
                }
            } else if let Some(path) = getters[4].get_opt(row, "remove.path")? {
                let path: &str = path;
                let at: Option<i64> = getters[5].get_opt(row, "remove.deletionTimestamp")?;
                let dv = dv(getters, 6, row)?;
                // delta-spark: expired when `delTimestamp < deleteBeforeTimestamp` (missing = 0).
                let kept = at.unwrap_or(0) >= self.cut_ms;
                if self.keeper.action(path, dv.as_ref(), kept)? && kept {
                    self.tombstones += 1;
                    self.protect(path, dv.as_ref())?;
                }
            }
        }
        Ok(())
    }
}

/// The deletion-vector storage type of a [`History`] row's key. No log action can share it: one
/// with this storage type is refused.
const HISTORY: &str = "history";

/// Keeps what the commits after a reader's version removed, replaced or wrote as change data. Its
/// rows have keys of their own, so an action of the same file is still counted by the replay.
struct History<'r, 'k, K>(&'r mut Replay<'k, K>);

impl<K: Keeper> History<'_, '_, K> {
    fn keep(&mut self, path: &str, dv: Option<&Dv<'_>>) -> KernelResult<()> {
        let id = dv.map(Dv::unique_id).unwrap_or_default();
        let key = Dv {
            storage: HISTORY,
            path: &id,
            offset: None,
        };
        if self.0.keeper.action(path, Some(&key), true)? {
            self.0.protect(path, dv)?;
        }
        Ok(())
    }
}

impl<K: Keeper> RowVisitor for History<'_, '_, K> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&lite::COLUMNS.0, &lite::COLUMNS.1)
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if getters.len() != lite::COLUMNS.0.len() {
            return Err(KernelError::internal_error(format!(
                "VACUUM's history read expected {} columns, got {}",
                lite::COLUMNS.0.len(),
                getters.len()
            )));
        }
        for row in 0..row_count {
            if let Some(path) = getters[0].get_opt(row, "remove.path")? {
                let path: &str = path;
                let dv = dv(getters, 3, row)?;
                self.keep(path, dv.as_ref())?;
            } else if let Some(path) = getters[7].get_opt(row, "cdc.path")? {
                let path: &str = path;
                self.keep(path, None)?;
            }
        }
        Ok(())
    }
}
