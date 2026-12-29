// SPDX-License-Identifier: Apache-2.0
//! `VACUUM`'s spill mode (design `0.4-delta-D1.md` §3.2 "Comparison" and the 2026-12-08
//! addendum): when the valid set does not fit its memory budget, both sides are sorted by
//! krishiv-exec's spillable [`Sort`] and compared by a merge.
//!
//! No krishiv-exec API is added: each sort is a two-node graph of public types (a [`Source`] fed
//! through a bounded channel, and a breaker over [`Sort`] keeping its order) run by the session's
//! [`QueryRunner`] under its [`QueryContext`] (pool, cancellation) with the query's spill scope.
//!
//! The merge is delta-spark's `gc` grouping in sorted form, giving exactly [`super::delete_set`]'s
//! answer:
//! 1. the sorted listing is deduplicated (a path listed twice keeps its newest entry), then checked
//!    strictly increasing; each entry emits its grouping rows (a directory one row for itself, a
//!    file older than the cut one row for itself and one per parent directory) into a second sort;
//! 2. the log's actions, numbered newest first, are sorted by key and number; of each
//!    `(path, deletion vector)` key only the newest action's paths go on ([`newest_rows`]);
//! 3. those paths (parents repeated once per file) are sorted, deduplicated and checked strictly
//!    increasing;
//! 4. the sorted grouping rows are checked non-decreasing, grouped by path, and a path with exactly
//!    one row that the valid set lacks goes in the delete set.
//!
//! An ordering fault stops the run with `INTERNAL_ERROR` before anything is deleted.
//!
//! What stays in memory: the listing, because `IoContext::list` and `BeneathStore::list_tree`
//! return it whole (charged to the query's pool by [`super::vacuum`]; a pool that cannot hold it
//! fails the statement with its memory error before anything is deleted), and the delete set,
//! which the deletes, the DRY RUN rows and the metrics need whole and whose paths are a subset of
//! the listing's and their parents. The delete set is uncharged in both modes, and so is the copy
//! of it the deletes group by kind and depth.

use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::{
    CancellationToken, ExecNode, Executor, GlobalState, LocalState, PipelineBuilder, QueryContext,
    QueryId, QueryRunner, Sink, Sort, SortKey, Source, TaskContext,
};
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation, SpillScope};
use krishiv_types::batch::Batch;
use object_store::path::Path;
use tokio::sync::mpsc;

use super::valid::FEED_ROWS;
use super::{
    DeleteSet, Doomed, HiddenNames, ListedEntry, Origin, order_entries, parents, rank, total_size,
};

/// How often the statement's cancellation is looked at while the sorts run.
const CANCEL_POLL: std::time::Duration = std::time::Duration::from_millis(20);
/// Batches in flight between a producer and its sort.
const CHANNEL_BATCHES: usize = 4;

/// What the spill mode sorts with: a runner of its own over the session's executor (so its sort
/// queries, numbered here, never meet the session's query ids), the statement's query context
/// (pool, settings, cancellation) and its spill scope.
#[derive(Clone)]
pub struct Sorter {
    runner: Arc<QueryRunner>,
    query: Arc<QueryContext>,
    spill: Option<SpillScope>,
    next_id: Arc<AtomicU64>,
}

impl std::fmt::Debug for Sorter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sorter")
            .field("query", &self.query)
            .field("spill", &self.spill.is_some())
            .finish_non_exhaustive()
    }
}

impl Sorter {
    /// Sorts on `executor` under `query` (its pool charges the hash mode and the sorts; its
    /// cancellation stops them); without a `spill` scope a sort can only hold its input in memory.
    #[must_use]
    pub fn new(
        executor: Arc<dyn Executor>,
        query: Arc<QueryContext>,
        spill: Option<SpillScope>,
    ) -> Self {
        Self {
            runner: Arc::new(QueryRunner::new(executor)),
            query,
            spill,
            next_id: Arc::new(AtomicU64::new(1)),
        }
    }

    /// The statement's query context.
    #[must_use]
    pub fn query(&self) -> &Arc<QueryContext> {
        &self.query
    }

    /// An empty reservation on the query's pool under the consumer name `name`.
    pub(crate) fn budget(&self, name: &str) -> Reservation {
        let pool: Arc<dyn MemoryPool> = Arc::clone(self.query.pool());
        ConsumerHandle::register(pool, name, None).reservation()
    }

    /// `rx`'s batches of `schema` sorted by their first column (a path or an action's key; actions
    /// then by their number), ascending, run as a query of its own on the statement's pool and
    /// settings (one graph per `QueryContext`); the statement's cancellation is checked by the
    /// readers of every sorted stream.
    async fn sort(
        &self,
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, KrishivError>>,
    ) -> Result<(SortedStream, Arc<QueryContext>), KrishivError> {
        let mut keys = vec![SortKey::asc(0)];
        if schema.index_of(SEQ).is_ok_and(|i| i == 1) {
            keys.push(SortKey::asc(1));
        }
        let sort = Arc::new(Sort::new(Arc::clone(&schema), &keys, self.spill.clone())?);
        let node = Arc::new(SortNode {
            feed: Arc::new(Feed {
                schema,
                rx: Mutex::new(Some(rx)),
            }),
            sort,
        });
        let child = QueryContext::new(
            QueryId(self.next_id.fetch_add(1, AtomicOrdering::Relaxed)),
            self.query.class(),
            self.query.config().clone(),
            Arc::clone(self.query.pool()),
        );
        if let Some(budget) = self.query.core_budget() {
            child.set_core_budget(Arc::clone(budget));
        }
        let stream = self.runner.execute(node, Arc::clone(&child)).await?;
        let parent = Arc::clone(&self.query);
        let stream = stream
            .map(move |b| {
                parent.check_cancelled()?;
                b.map(|b| b.into_parts().0)
            })
            .boxed();
        Ok((stream, child))
    }
}

/// A sorted stream of record batches.
pub(super) type SortedStream = BoxStream<'static, Result<RecordBatch, KrishivError>>;

/// What ends the parts of a comparison: a token they all watch, and whether a sort stopped reading
/// its input.
#[derive(Debug)]
pub(crate) struct Stop {
    token: CancellationToken,
    reader_gone: AtomicBool,
}

impl Stop {
    pub(crate) fn new() -> Self {
        Self {
            token: CancellationToken::new(),
            reader_gone: AtomicBool::new(false),
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Records that a sort dropped its input: it failed, and its stream holds the reason.
    pub(crate) fn set_reader_gone(&self) {
        self.reader_gone.store(true, AtomicOrdering::Release);
    }

    pub(crate) fn reader_gone(&self) -> bool {
        self.reader_gone.load(AtomicOrdering::Acquire)
    }
}

/// The delete set of `listing` against the valid set fed by `feed_valid` (which sends the log's
/// actions as [`action_batch`]es, in any order, to the sender it is given), sorted and merged as
/// the module doc says. The answer equals [`super::delete_set_of`]'s for the same inputs.
///
/// # Errors
/// The sorts' errors (memory, spill I/O, cancellation); `feed_valid`'s; `INTERNAL_ERROR` for an
/// ordering fault in a sorted stream.
pub(crate) async fn delete_set_sorted<F>(
    sorter: &Sorter,
    origin: Origin,
    listing: Vec<ListedEntry>,
    hidden: &HiddenNames,
    cut_ms: i64,
    feed_valid: F,
) -> Result<DeleteSet, KrishivError>
where
    F: FnOnce(
        mpsc::Sender<Result<RecordBatch, KrishivError>>,
        Arc<Stop>,
    ) -> BoxFuture<'static, Result<(), KrishivError>>,
{
    // Set when any part fails: every sort is cancelled and every producer stops waiting.
    let stop = Arc::new(Stop::new());
    // Sort 1: the listing.
    let (list_tx, list_rx) = mpsc::channel(CHANNEL_BATCHES);
    let (listed_sorted, q1) = sorter.sort(listing_schema(), list_rx).await?;
    let feed_listing = send_listing(listing, hidden, list_tx, &stop);

    // Sort 2: the grouping rows, fed from the deduplicated sorted listing.
    let (rows_tx, rows_rx) = mpsc::channel(CHANNEL_BATCHES);
    let (rows_sorted, q2) = sorter.sort(rows_schema(), rows_rx).await?;
    let emit = emit_rows(origin, listed_sorted, cut_ms, rows_tx, &stop);

    // Sort 3: the log's actions, by key and number.
    let (action_tx, action_rx) = mpsc::channel(CHANNEL_BATCHES);
    let (actions_sorted, q3) = sorter.sort(action_schema(), action_rx).await?;
    let actions = feed_valid(action_tx, Arc::clone(&stop));

    // Sort 4: the valid set, fed from the newest action of each key.
    let (valid_tx, valid_rx) = mpsc::channel(CHANNEL_BATCHES);
    let (valid_sorted, q4) = sorter.sort(path_schema(), valid_rx).await?;
    let valid = newest_rows(actions_sorted, valid_tx, &stop);

    let merge = merge(rows_sorted, valid_sorted);
    let queries = [q1, q2, q3, q4];
    let first = Mutex::new(None);
    let guard = Guard {
        stop: &stop,
        queries: &queries,
        first: &first,
    };
    // The statement's cancellation reaches the sorts even before they produce a batch.
    let done = CancellationToken::new();
    let work = async {
        let out = tokio::join!(
            guard.run(feed_listing),
            guard.run(emit),
            guard.run(actions),
            guard.run(valid),
            guard.run(merge),
        );
        done.cancel();
        out
    };
    let watch = async {
        loop {
            tokio::select! {
                () = done.cancelled() => break,
                () = tokio::time::sleep(CANCEL_POLL) => {
                    if sorter.query.is_cancelled() {
                        guard.stop();
                        break;
                    }
                }
            }
        }
    };
    let ((fed, counts, fed_actions, fed_valid, merged), ()) = tokio::join!(work, watch);
    let reader_gone = stop.reader_gone();
    if reader_gone {
        guard.stop();
    }
    for query in &queries {
        query.finished().await;
    }
    sorter.query.check_cancelled()?;
    // The first part to fail names the failure; the others only stopped.
    if let Some(err) = first.lock().ok().and_then(|mut f| f.take()) {
        return Err(err);
    }
    fed?;
    fed_actions?;
    fed_valid?;
    if reader_gone {
        // A short input must never pass for a whole one: a valid set cut off deletes live files.
        return Err(internal(
            "a sort of VACUUM's stopped reading its input without an error; nothing was deleted",
        ));
    }
    let (listed, directories) = counts?;
    let mut entries = merged?;
    order_entries(&mut entries);
    Ok(DeleteSet {
        size: total_size(&entries),
        entries,
        directories,
        listed,
        origin,
    })
}

/// A one-column `path` batch.
pub(crate) fn path_batch(rows: Vec<String>) -> Result<RecordBatch, KrishivError> {
    RecordBatch::try_new(path_schema(), vec![Arc::new(StringArray::from(rows))])
        .map_err(|e| internal(&format!("VACUUM path batch: {e}")))
}

/// One row of the log's replay: a path an action keeps, or `None` for an action that keeps none
/// (it still supersedes older ones).
#[derive(Debug, Clone)]
pub(crate) struct ActionRow {
    /// The action's `(path, deletion vector)` key.
    pub(crate) key: String,
    /// The action's number, the newest lowest.
    pub(crate) seq: i64,
    pub(crate) path: Option<String>,
}

/// The column of [`ActionRow::seq`].
const SEQ: &str = "seq";

fn action_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new(SEQ, DataType::Int64, false),
        Field::new("kept", DataType::Boolean, false),
        Field::new("path", DataType::Utf8, false),
    ]))
}

/// A batch of replay rows.
pub(crate) fn action_batch(rows: &[ActionRow]) -> Result<RecordBatch, KrishivError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.key.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.seq))),
        Arc::new(BooleanArray::from_iter(
            rows.iter().map(|r| Some(r.path.is_some())),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.path.as_deref().unwrap_or_default()),
        )),
    ];
    RecordBatch::try_new(action_schema(), columns)
        .map_err(|e| internal(&format!("VACUUM action batch: {e}")))
}

/// Reads the sorted replay rows, checks their order and sends the paths of each key's newest action
/// to the valid set's sort.
pub(super) async fn newest_rows(
    mut sorted: SortedStream,
    tx: mpsc::Sender<Result<RecordBatch, KrishivError>>,
    stop: &Stop,
) -> Result<(), KrishivError> {
    let mut last: Option<(String, i64)> = None;
    let mut newest = 0i64;
    let mut out: Vec<String> = Vec::with_capacity(FEED_ROWS);
    while let Some(batch) = sorted.next().await {
        let batch = batch?;
        let keys = strings(batch.column(0))?;
        let seqs = batch
            .column(1)
            .as_primitive_opt::<arrow_array::types::Int64Type>()
            .ok_or_else(|| internal("VACUUM action sort: seq is not Int64"))?;
        let kept = batch.column(2).as_boolean();
        let paths = strings(batch.column(3))?;
        for (i, (key, path)) in keys.into_iter().zip(paths).enumerate() {
            let seq = seqs.value(i);
            match &last {
                Some((k, _)) if *k < key => newest = seq,
                Some((k, s)) if *k == key && *s <= seq => {}
                Some((k, _)) => return Err(order_fault("log's actions", k, &key)),
                None => newest = seq,
            }
            last = Some((key, seq));
            if seq == newest && kept.value(i) {
                out.push(path);
            }
            if out.len() >= FEED_ROWS
                && !send(&tx, path_batch(std::mem::take(&mut out))?, stop).await?
            {
                return Ok(());
            }
        }
    }
    if !out.is_empty() {
        send(&tx, path_batch(out)?, stop).await?;
    }
    Ok(())
}

fn path_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("path", DataType::Utf8, false)]))
}

fn listing_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("path", DataType::Utf8, false),
        Field::new("is_dir", DataType::Boolean, false),
        Field::new("modified_ms", DataType::Int64, false),
        Field::new("size", DataType::UInt64, false),
    ]))
}

pub(super) fn rows_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("path", DataType::Utf8, false),
        Field::new("is_dir", DataType::Boolean, false),
        Field::new("size", DataType::UInt64, false),
        Field::new("young", DataType::Boolean, false),
    ]))
}

/// Sends the admitted entries of `listing` to the listing sort, in batches.
async fn send_listing(
    listing: Vec<ListedEntry>,
    hidden: &HiddenNames,
    tx: mpsc::Sender<Result<RecordBatch, KrishivError>>,
    stop: &Stop,
) -> Result<(), KrishivError> {
    let mut chunk: Vec<ListedEntry> = Vec::with_capacity(FEED_ROWS);
    for entry in listing {
        if !hidden.admits(&entry.path) {
            continue;
        }
        chunk.push(entry);
        if chunk.len() >= FEED_ROWS {
            let batch = listing_batch(&std::mem::take(&mut chunk))?;
            if !send(&tx, batch, stop).await? {
                return Ok(());
            }
        }
    }
    if !chunk.is_empty() {
        send(&tx, listing_batch(&chunk)?, stop).await?;
    }
    Ok(())
}

pub(super) fn listing_batch(entries: &[ListedEntry]) -> Result<RecordBatch, KrishivError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            entries.iter().map(|e| e.path.as_ref()),
        )),
        Arc::new(BooleanArray::from_iter(
            entries.iter().map(|e| Some(e.is_dir)),
        )),
        Arc::new(Int64Array::from_iter_values(
            entries.iter().map(|e| e.modified_ms),
        )),
        Arc::new(UInt64Array::from_iter_values(
            entries.iter().map(|e| e.size),
        )),
    ];
    RecordBatch::try_new(listing_schema(), columns)
        .map_err(|e| internal(&format!("VACUUM listing batch: {e}")))
}

/// One grouping row (§3.1 item 8).
struct GroupRow {
    path: String,
    is_dir: bool,
    size: u64,
    young: bool,
}

fn rows_batch(rows: &[GroupRow]) -> Result<RecordBatch, KrishivError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.path.as_str()),
        )),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.is_dir)))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.size))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.young)))),
    ];
    RecordBatch::try_new(rows_schema(), columns)
        .map_err(|e| internal(&format!("VACUUM grouping batch: {e}")))
}

/// Sends `batch` to a sort. `false` when the sort has gone: it failed, and whoever reads its sorted
/// stream gets its error, so the sender just ends (`stop` records it, and a comparison that would
/// end without that error fails).
async fn send(
    tx: &mpsc::Sender<Result<RecordBatch, KrishivError>>,
    batch: RecordBatch,
    stop: &Stop,
) -> Result<bool, KrishivError> {
    tokio::select! {
        sent = tx.send(Ok(batch)) => {
            if sent.is_err() {
                stop.set_reader_gone();
            }
            Ok(sent.is_ok())
        }
        () = stop.token.cancelled() => Err(stopped()),
    }
}

/// The error of a part stopped because another part failed (that failure is the one reported).
pub(crate) fn stopped() -> KrishivError {
    internal("VACUUM's comparison stopped after another part failed")
}

/// What stops the parts when one fails: their token, the sorts, and the first failure.
struct Guard<'a> {
    stop: &'a Stop,
    queries: &'a [Arc<QueryContext>],
    first: &'a Mutex<Option<KrishivError>>,
}

impl Guard<'_> {
    /// Runs `part`; when it fails first, records its error, then cancels the other parts and the
    /// sorts.
    async fn run<T>(
        &self,
        part: impl std::future::Future<Output = Result<T, KrishivError>>,
    ) -> Result<T, KrishivError> {
        let out = part.await;
        if let Err(err) = &out {
            if !self.stop.is_cancelled()
                && let Ok(mut first) = self.first.lock()
                && first.is_none()
            {
                *first = Some(err.clone());
            }
            self.stop();
        }
        out
    }

    /// Cancels every part and every sort.
    fn stop(&self) {
        self.stop.token.cancel();
        for query in self.queries {
            query.cancel();
        }
    }
}

/// Reads the sorted listing, keeps the newest entry of each path, checks the deduplicated stream
/// is strictly increasing, and sends each entry's grouping rows to the rows sort. Returns
/// (`listed`, `numVacuumedDirectories`).
pub(super) async fn emit_rows(
    origin: Origin,
    mut sorted: SortedStream,
    cut_ms: i64,
    tx: mpsc::Sender<Result<RecordBatch, KrishivError>>,
    stop: &Stop,
) -> Result<(u64, u64), KrishivError> {
    let mut held: Option<ListedEntry> = None;
    let mut last: Option<String> = None;
    let mut out: Vec<GroupRow> = Vec::with_capacity(FEED_ROWS);
    let (mut listed, mut directories) = (0u64, 1u64);
    let mut finish = |entry: ListedEntry, out: &mut Vec<GroupRow>| -> Result<(), KrishivError> {
        increasing(&mut last, entry.path.as_ref(), "listing")?;
        listed += 1;
        if entry.is_dir {
            directories += 1;
            out.push(GroupRow {
                path: entry.path.as_ref().to_owned(),
                is_dir: true,
                size: 0,
                young: entry.modified_ms >= cut_ms,
            });
        } else if entry.modified_ms < cut_ms {
            if origin == Origin::Listing {
                for parent in parents(&entry.path) {
                    out.push(GroupRow {
                        path: parent.as_ref().to_owned(),
                        is_dir: true,
                        size: 0,
                        young: false,
                    });
                }
            }
            out.push(GroupRow {
                path: entry.path.as_ref().to_owned(),
                is_dir: false,
                size: entry.size,
                young: false,
            });
        }
        Ok(())
    };
    while let Some(batch) = sorted.next().await {
        let batch = batch?;
        let paths = strings(batch.column(0))?;
        let dirs = batch.column(1).as_boolean();
        let times = batch
            .column(2)
            .as_primitive_opt::<arrow_array::types::Int64Type>()
            .ok_or_else(|| internal("VACUUM listing sort: modified_ms is not Int64"))?;
        let sizes = batch
            .column(3)
            .as_primitive_opt::<arrow_array::types::UInt64Type>()
            .ok_or_else(|| internal("VACUUM listing sort: size is not UInt64"))?;
        for (i, path) in paths.into_iter().enumerate() {
            let entry = ListedEntry {
                path: sorted_path(&path)?,
                is_dir: dirs.value(i),
                modified_ms: times.value(i),
                size: sizes.value(i),
            };
            held = match held.take() {
                Some(prev) if prev.path == entry.path => Some(if rank(&entry) > rank(&prev) {
                    entry
                } else {
                    prev
                }),
                Some(prev) => {
                    finish(prev, &mut out)?;
                    Some(entry)
                }
                None => Some(entry),
            };
            if out.len() >= FEED_ROWS
                && !send(&tx, rows_batch(&std::mem::take(&mut out))?, stop).await?
            {
                return Ok((0, 0));
            }
        }
    }
    if let Some(prev) = held {
        finish(prev, &mut out)?;
    }
    if !out.is_empty() {
        send(&tx, rows_batch(&out)?, stop).await?;
    }
    Ok((listed, directories))
}

/// Groups the sorted rows by path and keeps the paths with one row that the sorted valid set
/// lacks (a merge anti-join).
pub(super) async fn merge(
    mut rows: SortedStream,
    valid: SortedStream,
) -> Result<Vec<Doomed>, KrishivError> {
    let mut valid = ValidCursor::new(valid);
    let mut doomed = Vec::new();
    let mut group: Option<(String, u64, bool, u64, bool)> = None;
    let mut last: Option<String> = None;
    while let Some(batch) = rows.next().await {
        let batch = batch?;
        let paths = strings(batch.column(0))?;
        let dirs = batch.column(1).as_boolean();
        let sizes = batch
            .column(2)
            .as_primitive_opt::<arrow_array::types::UInt64Type>()
            .ok_or_else(|| internal("VACUUM grouping sort: size is not UInt64"))?;
        let young = batch.column(3).as_boolean();
        for (i, path) in paths.into_iter().enumerate() {
            if let Some(prev) = &last
                && prev.as_str() > path.as_str()
            {
                return Err(order_fault("grouping rows", prev, &path));
            }
            last = Some(path.clone());
            match group.as_mut() {
                Some((p, count, _, size, _)) if *p == path => {
                    *count += 1;
                    *size = size.saturating_add(sizes.value(i));
                }
                _ => {
                    if let Some(done) = group.take() {
                        settle(done, &mut valid, &mut doomed).await?;
                    }
                    group = Some((path, 1, dirs.value(i), sizes.value(i), young.value(i)));
                }
            }
        }
    }
    if let Some(done) = group.take() {
        settle(done, &mut valid, &mut doomed).await?;
    }
    // Drain the valid side so its producer never blocks on a full channel.
    valid.drain().await?;
    Ok(doomed)
}

async fn settle(
    (path, count, is_dir, size, young): (String, u64, bool, u64, bool),
    valid: &mut ValidCursor,
    doomed: &mut Vec<Doomed>,
) -> Result<(), KrishivError> {
    if count == 1 && !valid.contains(&path).await? {
        doomed.push(Doomed {
            path: sorted_path(&path)?,
            is_dir,
            size,
            young,
        });
    }
    Ok(())
}

/// A path read back from a sort, exactly as it went in (`Path::from` would percent-encode it again).
fn sorted_path(path: &str) -> Result<Path, KrishivError> {
    Path::parse(path).map_err(|e| internal(&format!("VACUUM sort: a path that is none: {e}")))
}

/// The sorted valid set read forward, deduplicated and checked strictly increasing.
struct ValidCursor {
    stream: SortedStream,
    buffer: std::vec::IntoIter<String>,
    head: Option<String>,
    last: Option<String>,
    done: bool,
}

impl ValidCursor {
    fn new(stream: SortedStream) -> Self {
        Self {
            stream,
            buffer: Vec::new().into_iter(),
            head: None,
            last: None,
            done: false,
        }
    }

    /// The next distinct path, or `None` at the end.
    async fn advance(&mut self) -> Result<Option<String>, KrishivError> {
        loop {
            let next = match self.buffer.next() {
                Some(p) => p,
                None if self.done => return Ok(None),
                None => match self.stream.next().await {
                    Some(batch) => {
                        self.buffer = strings(batch?.column(0))?.into_iter();
                        continue;
                    }
                    None => {
                        self.done = true;
                        return Ok(None);
                    }
                },
            };
            if self.last.as_deref() == Some(next.as_str()) {
                continue;
            }
            increasing(&mut self.last, &next, "valid set")?;
            return Ok(Some(next));
        }
    }

    /// Whether `path` is in the set; calls come in strictly increasing `path` order.
    async fn contains(&mut self, path: &str) -> Result<bool, KrishivError> {
        loop {
            if self.head.is_none() {
                self.head = self.advance().await?;
            }
            match self.head.as_deref() {
                None => return Ok(false),
                Some(h) => match h.cmp(path) {
                    Ordering::Less => self.head = None,
                    Ordering::Equal => return Ok(true),
                    Ordering::Greater => return Ok(false),
                },
            }
        }
    }

    async fn drain(&mut self) -> Result<(), KrishivError> {
        while self.advance().await?.is_some() {}
        Ok(())
    }
}

/// Checks `next` is strictly above the last value of a deduplicated stream.
fn increasing(last: &mut Option<String>, next: &str, what: &str) -> Result<(), KrishivError> {
    if let Some(prev) = last.as_deref()
        && prev >= next
    {
        return Err(order_fault(what, prev, next));
    }
    *last = Some(next.to_owned());
    Ok(())
}

fn order_fault(what: &str, prev: &str, next: &str) -> KrishivError {
    internal(&format!(
        "VACUUM's sorted {what} is out of order (`{prev}` before `{next}`); nothing was deleted"
    ))
}

/// The strings of a sorted path column (`Utf8`, `LargeUtf8` or `Utf8View`).
fn strings(column: &ArrayRef) -> Result<Vec<String>, KrishivError> {
    let out: Vec<String> = match column.data_type() {
        DataType::Utf8 => column
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect(),
        DataType::LargeUtf8 => column
            .as_string::<i64>()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect(),
        DataType::Utf8View => column
            .as_string_view()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect(),
        other => return Err(internal(&format!("VACUUM sort: path column is {other}"))),
    };
    if out.len() != column.len() {
        return Err(internal("VACUUM sort: a NULL path"));
    }
    Ok(out)
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// A source reading one channel, with one driver.
struct Feed {
    schema: SchemaRef,
    rx: Mutex<Option<mpsc::Receiver<Result<RecordBatch, KrishivError>>>>,
}

type FeedGlobal = tokio::sync::Mutex<mpsc::Receiver<Result<RecordBatch, KrishivError>>>;

impl Source for Feed {
    fn name(&self) -> &'static str {
        "VacuumFeed"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, _ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        let rx = self
            .rx
            .lock()
            .map_err(|_| internal("VACUUM feed lock poisoned"))?
            .take()
            .ok_or_else(|| internal("VACUUM feed run twice"))?;
        Ok(Arc::new(FeedGlobal::new(rx)))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        1
    }

    fn local_state(
        &self,
        _ctx: &TaskContext,
        _global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(()))
    }

    fn get_data<'a>(
        &'a self,
        _local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            let rx = global
                .downcast_ref::<FeedGlobal>()
                .ok_or_else(|| internal("VACUUM feed state"))?;
            match rx.lock().await.recv().await {
                Some(Ok(batch)) => Ok(Some(Batch::new(batch))),
                Some(Err(e)) => Err(e),
                None => Ok(None),
            }
        })
    }
}

/// The feed into a sort, read back in order.
struct SortNode {
    feed: Arc<dyn Source>,
    sort: Arc<Sort>,
}

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

impl ExecNode for SortNode {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        let sink = b.child_pipeline(
            Arc::clone(&self.sort) as Arc<dyn Sink>,
            Arc::new(Leaf(Arc::clone(&self.feed))),
        )?;
        b.set_breaker_source(Arc::clone(&self.sort) as Arc<dyn Source>, sink)?;
        b.preserve_order();
        Ok(())
    }
}
