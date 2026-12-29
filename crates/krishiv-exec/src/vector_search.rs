// SPDX-License-Identifier: Apache-2.0
//! `vector_search` through a vector index (design `ai-index-0.4-impl.md` §6). The index only names
//! candidates: every row returned was read again by the guarded plan (deletes, row filters and
//! masks as in any read of the table) and scored from what that read returned.
//!
//! The operator holds the exact plan as a template and runs it with row selections over its one
//! scan: first over the files the index does not cover, then over the best candidates of the lists
//! nearest to the query, round after round, and over everything when the index does not get there.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as Atomic};

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::SchemaRef;
use futures::StreamExt as _;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_io::{FileRef, RowSelection, StoreId};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;
use object_store::path::Path;

use crate::context::{QueryContext, QueryId, TaskContext};
use crate::error::{Result, cancelled, internal};
use crate::executor::{Executor, run_blocking};
use crate::operator::{GlobalState, LocalState, Source};
use crate::operators::{FileSelections, VectorMetric, global_ref};
use crate::physical::{Detached, LoopRun, PhysNode, ScanId, VectorSearchPlan};
use crate::runner::QueryRunner;

/// Candidates read again per round, as a multiple of `top_k`.
const FETCH_FACTOR: usize = 4;

/// The same for an index whose scores are estimates.
const ESTIMATE_FACTOR: usize = 10;

/// The part of the indexed rows (one in this many) a search may read again one by one; past it
/// the exact scan is cheaper.
const FETCH_SHARE: u64 = 10;

/// A row an index names, with its score by the index's own copy of the vector.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RowAt {
    /// The place of its file in [`VectorIndex::files`].
    pub file: u32,
    /// Its position in that file.
    pub row: u64,
    /// Its score.
    pub score: f64,
}

/// One search's walk over an index, nearest lists first.
pub trait CandidateCursor: Send {
    /// The rows of the next `lists` nearest lists, in any order; `None` once every list was read.
    /// Rows without a score are left out.
    ///
    /// # Errors
    /// If the index can't be read.
    fn next(&mut self, lists: usize) -> BoxFuture<'_, Result<Option<Vec<RowAt>>>>;
}

/// A vector index over some of a table's files, as of the version the query reads.
pub trait VectorIndex: Send + Sync + fmt::Debug {
    /// Its name.
    fn name(&self) -> &str;
    /// The metric it was built for.
    fn metric(&self) -> VectorMetric;
    /// The files whose rows it holds and that the query's version still has. Rows deleted from
    /// them since are fine; rows it does not hold must have no score.
    fn files(&self) -> &[FileRef];
    /// How many lists it has.
    fn lists(&self) -> usize;
    /// How many rows it holds.
    fn rows(&self) -> u64;
    /// Whether the scores its cursors give are estimates: the search then reads more of the best
    /// candidates from the table, and scores them there.
    fn estimated(&self) -> bool {
        false
    }
    /// A search for `query`, whose reads are charged to `memory`.
    ///
    /// # Errors
    /// If the query vector does not fit the index.
    fn cursor(&self, query: &[f32], memory: Reservation) -> Result<Box<dyn CandidateCursor>>;
}

pub(crate) type FileKey = (StoreId, Path);

pub(crate) fn key_of(file: &FileRef) -> FileKey {
    (file.store.clone(), file.path.clone())
}

/// The rows one run reads.
#[derive(Debug)]
pub(crate) struct Chosen {
    pub(crate) files: HashMap<FileKey, RowSelection>,
    /// Whether the files not in `files` are read whole; else not at all.
    pub(crate) others: bool,
}

impl FileSelections for Chosen {
    fn selection(&self, file: &FileRef) -> Option<RowSelection> {
        match self.files.get(&key_of(file)) {
            Some(rows) => Some(rows.clone()),
            None if self.others => None,
            None => Some(RowSelection::default()),
        }
    }
}

/// `rows` as a selection.
fn selection_of(mut rows: Vec<u64>) -> RowSelection {
    rows.sort_unstable();
    let mut ranges: Vec<std::ops::Range<u64>> = Vec::new();
    for row in rows {
        match ranges.last_mut() {
            Some(last) if row < last.end => {}
            Some(last) if row == last.end => last.end += 1,
            _ => ranges.push(row..row.saturating_add(1)),
        }
    }
    RowSelection::from_ranges(ranges)
}

/// `a` against `b`, the better score first.
fn by_score(metric: VectorMetric, a: f64, b: f64) -> Ordering {
    let ascending = a.partial_cmp(&b).unwrap_or(Ordering::Equal);
    match metric {
        VectorMetric::L2 => ascending,
        VectorMetric::Cosine | VectorMetric::InnerProduct => ascending.reverse(),
    }
}

/// What the search did, for its metrics.
#[derive(Debug, Default)]
pub(crate) struct Totals {
    pub(crate) rounds: AtomicU64,
    lists: AtomicU64,
    pub(crate) fetched: AtomicU64,
    pub(crate) returned: AtomicU64,
    pub(crate) exact: AtomicU64,
}

#[expect(clippy::needless_pass_by_value, reason = "passed to map_err")]
pub(crate) fn arrow(e: arrow_schema::ArrowError) -> krishiv_common::error::KrishivError {
    internal(format!("a search through an index: {e}"))
}

/// The operator of [`PhysNode::VectorSearchLoop`].
pub(crate) struct VectorSearchSource {
    schema: SchemaRef,
    plan: Arc<VectorSearchPlan>,
    template: Arc<PhysNode>,
    index: Arc<dyn VectorIndex>,
    detached: Arc<Detached>,
    totals: Totals,
}

impl VectorSearchSource {
    /// `schema` is the search's output: the template's columns before its row file and position.
    pub(crate) fn new(
        schema: SchemaRef,
        plan: VectorSearchPlan,
        index: Arc<dyn VectorIndex>,
        detached: Arc<Detached>,
    ) -> Self {
        Self {
            schema,
            template: Arc::new((*plan.input).clone()),
            plan: Arc::new(plan),
            index,
            detached,
            totals: Totals::default(),
        }
    }
}

pub(crate) struct SearchGlobal {
    pub(crate) query: Arc<QueryContext>,
    pub(crate) executor: Arc<dyn Executor>,
    pub(crate) state: tokio::sync::Mutex<State>,
}

pub(crate) struct State {
    /// The result, once found, and the first row not returned yet.
    pub(crate) found: Option<(Option<RecordBatch>, usize)>,
    pub(crate) memory: Reservation,
}

impl State {
    /// The state of a search that has not run.
    pub(crate) fn new(memory: Reservation) -> Self {
        Self {
            found: None,
            memory,
        }
    }

    /// The next rows of the result, at most `batch_size`: the columns of `schema`, which come first
    /// in it.
    pub(crate) fn next_batch(
        &mut self,
        schema: &SchemaRef,
        batch_size: usize,
    ) -> Result<Option<Batch>> {
        let Some((Some(rows), at)) = &mut self.found else {
            return Ok(None);
        };
        let n = (rows.num_rows() - *at).min(batch_size.max(1));
        if n == 0 {
            return Ok(None);
        }
        let columns = rows
            .columns()
            .iter()
            .take(schema.fields().len())
            .map(|c| c.slice(*at, n))
            .collect();
        *at += n;
        let batch = RecordBatch::try_new(Arc::clone(schema), columns).map_err(arrow)?;
        Ok(Some(Batch::new(batch)))
    }
}

/// A run of the template; dropping it cancels it.
pub(crate) struct Run {
    stream: BoxStream<'static, Result<Batch>>,
    child: Arc<QueryContext>,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.child.cancel();
    }
}

impl Run {
    /// The next rows; `None` once the run has ended and given its memory back.
    pub(crate) async fn next(&mut self, query: &QueryContext) -> Result<Option<RecordBatch>> {
        let item = tokio::select! {
            biased;
            () = query.cancelled() => return Err(cancelled()),
            item = self.stream.next() => item,
        };
        let Some(batch) = item else {
            self.child.finished().await;
            return Ok(None);
        };
        Ok(Some(batch?.data().clone()))
    }
}

/// A search's template and what its runs need.
pub(crate) struct Runs<'a> {
    pub(crate) query: &'a Arc<QueryContext>,
    pub(crate) executor: &'a Arc<dyn Executor>,
    pub(crate) detached: &'a Arc<Detached>,
    pub(crate) template: &'a Arc<PhysNode>,
    /// The search's number and the scan its runs narrow.
    pub(crate) id: u32,
    pub(crate) scan: ScanId,
}

impl Runs<'_> {
    /// Runs the template over `rows`; `None` is every row.
    pub(crate) async fn start(&self, rows: Option<Chosen>) -> Result<Run> {
        let detached = Arc::clone(self.detached);
        let template = Arc::clone(self.template);
        let (id, scan) = (self.id, self.scan);
        let (node, _) = run_blocking(&**self.executor, move || {
            let mut selections: HashMap<ScanId, Arc<dyn FileSelections>> = HashMap::new();
            if let Some(rows) = rows {
                selections.insert(scan, Arc::new(rows));
            }
            detached.instantiate_selecting(
                &template,
                HashMap::new(),
                (id, LoopRun::Round, 0),
                selections,
            )
        })
        .await?;
        let child = QueryContext::new(
            QueryId(NEXT_RUN.fetch_add(1, Atomic::Relaxed)),
            self.query.class(),
            self.query.config().clone(),
            self.query.pool().child("index search round", None),
        );
        let stream = QueryRunner::new(Arc::clone(self.executor))
            .execute(node, Arc::clone(&child))
            .await?;
        Ok(Run { stream, child })
    }
}

/// Ids of the runs' own contexts, apart from those of queries and of recursive rounds.
static NEXT_RUN: AtomicU64 = AtomicU64::new(3 << 61);

/// The best rows read so far, best first: one batch of the template's columns.
pub(crate) struct Held {
    pub(crate) rows: Option<RecordBatch>,
    pub(crate) metric: VectorMetric,
    pub(crate) top_k: usize,
    /// Where the score is; the row's file and position follow it.
    pub(crate) score: usize,
}

impl Held {
    pub(crate) fn len(&self) -> usize {
        self.rows.as_ref().map_or(0, RecordBatch::num_rows)
    }

    pub(crate) fn bytes(&self) -> usize {
        self.rows
            .as_ref()
            .map_or(0, RecordBatch::get_array_memory_size)
    }

    /// The score a further row must reach, once `top_k` rows are held.
    fn worst(&self) -> Option<f64> {
        let rows = self.rows.as_ref()?;
        if rows.num_rows() < self.top_k {
            return None;
        }
        let last = rows.num_rows().checked_sub(1)?;
        let scores = rows.column(self.score).as_primitive_opt::<Float64Type>()?;
        Some(scores.value(last))
    }

    /// Whether `top_k` rows are held and none of them comes after a row with this score, file and
    /// position.
    pub(crate) fn reaches(&self, score: f64, file: &[u8], row: u64) -> bool {
        let (Some(worst), Some(rows)) = (self.worst(), self.rows.as_ref()) else {
            return false;
        };
        let Some(last) = rows.num_rows().checked_sub(1) else {
            return false;
        };
        let files = rows.columns().get(self.score + 1);
        let positions = rows.columns().get(self.score + 2);
        let (Some(files), Some(positions)) = (
            files.and_then(|c| c.as_binary_view_opt()),
            positions.and_then(|c| c.as_primitive_opt::<Int64Type>()),
        ) else {
            return false;
        };
        by_score(self.metric, worst, score)
            .then_with(|| files.value(last).cmp(file))
            .then_with(|| u64::try_from(positions.value(last)).unwrap_or(0).cmp(&row))
            != Ordering::Greater
    }

    /// Keeps the best `top_k` of the held rows and `new`.
    pub(crate) fn merge(&mut self, new: &[RecordBatch]) -> Result<()> {
        let Some(first) = new.first() else {
            return Ok(());
        };
        let schema = first.schema();
        let all = arrow_select::concat::concat_batches(&schema, self.rows.iter().chain(new.iter()))
            .map_err(arrow)?;
        let wrong = || internal("a search's rows lack their score or place".to_owned());
        let scores = all
            .column(self.score)
            .as_primitive_opt::<Float64Type>()
            .ok_or_else(wrong)?;
        let files = all
            .columns()
            .get(self.score + 1)
            .and_then(|c| c.as_binary_view_opt())
            .ok_or_else(wrong)?;
        let positions = all
            .columns()
            .get(self.score + 2)
            .and_then(|c| c.as_primitive_opt::<Int64Type>())
            .ok_or_else(wrong)?;
        let mut order: Vec<usize> = (0..all.num_rows()).collect();
        order.sort_unstable_by(|&a, &b| {
            by_score(self.metric, scores.value(a), scores.value(b))
                .then_with(|| files.value(a).cmp(files.value(b)))
                .then_with(|| positions.value(a).cmp(&positions.value(b)))
        });
        order.truncate(self.top_k);
        let order: UInt64Array = order.into_iter().map(|i| i as u64).collect();
        self.rows = Some(arrow_select::take::take_record_batch(&all, &order).map_err(arrow)?);
        Ok(())
    }
}

/// The index's rows not read again yet, best last.
#[derive(Default)]
struct Candidates {
    rows: Vec<RowAt>,
    /// The rows read again already: a second list may name one again.
    seen: HashSet<(u32, u64)>,
}

impl Candidates {
    fn add(&mut self, metric: VectorMetric, more: Vec<RowAt>) {
        self.rows
            .extend(more.into_iter().filter(|r| !r.score.is_nan()));
        self.rows.sort_unstable_by(|a, b| {
            by_score(metric, b.score, a.score).then_with(|| (b.file, b.row).cmp(&(a.file, a.row)))
        });
    }

    /// The best `n` rows not read yet, none of them worse than `worst`.
    fn take(&mut self, metric: VectorMetric, n: usize, worst: Option<f64>) -> Vec<RowAt> {
        let mut taken = Vec::new();
        while taken.len() < n {
            let Some(row) = self.rows.last().copied() else {
                break;
            };
            // A row as good as the worst held may still come before it by its place.
            if worst.is_some_and(|w| by_score(metric, row.score, w) == Ordering::Greater) {
                break;
            }
            self.rows.pop();
            if self.seen.insert((row.file, row.row)) {
                taken.push(row);
            }
        }
        taken
    }

    fn bytes(&self) -> usize {
        self.rows.capacity() * size_of::<RowAt>()
            + self.seen.capacity() * (size_of::<(u32, u64)>() + 1)
    }
}

/// Reserves `bytes` in all.
pub(crate) async fn hold(memory: &mut Reservation, bytes: usize) -> Result<()> {
    let now = memory.size();
    if bytes > now {
        memory.grow(bytes - now).await?;
    } else {
        memory.shrink(now - bytes);
    }
    Ok(())
}

impl VectorSearchSource {
    /// Runs the template over `rows` (`None`: every row) and merges what it returns into `held`.
    async fn run(
        &self,
        g: &SearchGlobal,
        rows: Option<Chosen>,
        held: &mut Held,
        memory: &mut Reservation,
    ) -> Result<()> {
        let runs = Runs {
            query: &g.query,
            executor: &g.executor,
            detached: &self.detached,
            template: &self.template,
            id: self.plan.id,
            scan: self.plan.scan,
        };
        let mut run = runs.start(rows).await?;
        let base = memory.size();
        let mut new = Vec::new();
        while let Some(batch) = run.next(&g.query).await? {
            memory.grow(batch.get_array_memory_size()).await?;
            new.push(batch);
        }
        // The merge holds both the old rows and the new ones once more.
        let copied = memory.size().saturating_sub(base) + held.bytes();
        memory.grow(copied).await?;
        held.merge(&new)
    }

    /// The best rows, best first.
    async fn search(
        &self,
        g: &SearchGlobal,
        memory: &mut Reservation,
    ) -> Result<Option<RecordBatch>> {
        let index = &self.index;
        let top_k = self.plan.top_k as usize;
        let mut held = Held {
            rows: None,
            metric: index.metric(),
            top_k,
            score: self.plan.score,
        };
        let uncovered = Chosen {
            files: index
                .files()
                .iter()
                .map(|f| (key_of(f), RowSelection::default()))
                .collect(),
            others: true,
        };
        self.run(g, Some(uncovered), &mut held, memory).await?;
        hold(memory, held.bytes()).await?;

        if !self.probe(g, &mut held, memory).await? {
            self.totals.exact.store(1, Atomic::Relaxed);
            held.rows = None;
            hold(memory, 0).await?;
            self.run(g, None, &mut held, memory).await?;
        }
        hold(memory, held.bytes()).await?;
        Ok(held.rows)
    }

    /// Merges the index's best rows into `held`. `false`: the index can't answer, and the whole
    /// table must be read.
    async fn probe(
        &self,
        g: &SearchGlobal,
        held: &mut Held,
        memory: &mut Reservation,
    ) -> Result<bool> {
        let index = &self.index;
        let metric = index.metric();
        let mut candidates = Candidates::default();
        let mut cursor = index.cursor(&self.plan.query, memory.split(0))?;
        let mut lists = (self.plan.probe as usize).max(1);
        let mut read = 0_usize;
        let mut fetched = 0_u64;
        loop {
            let more = tokio::select! {
                biased;
                () = g.query.cancelled() => return Err(cancelled()),
                more = cursor.next(lists) => more?,
            };
            let Some(more) = more else {
                // Every list was read and rows are still missing.
                return Ok(false);
            };
            read = read.saturating_add(lists).min(index.lists());
            self.totals.lists.store(read as u64, Atomic::Relaxed);
            // Charged before the merge, which holds them a second time.
            let given = size_of_val(more.as_slice());
            hold(memory, held.bytes() + candidates.bytes() + given).await?;
            // The lists double until enough rows are found: their sort can be long.
            let mut held_back = std::mem::take(&mut candidates);
            candidates = run_blocking(&*g.executor, move || {
                held_back.add(metric, more);
                Ok(held_back)
            })
            .await?;
            hold(memory, held.bytes() + candidates.bytes()).await?;

            loop {
                // An estimate does not say that a row is worse than one held.
                let (round, worst) = if index.estimated() {
                    (
                        estimated_round(self.plan.top_k as usize, index.rows()),
                        None,
                    )
                } else {
                    (self.plan.top_k as usize * FETCH_FACTOR, held.worst())
                };
                let rows = candidates.take(metric, round, worst);
                if rows.is_empty() {
                    break;
                }
                fetched = fetched.saturating_add(rows.len() as u64);
                if fetched > index.rows() / FETCH_SHARE {
                    return Ok(false);
                }
                self.totals.rounds.fetch_add(1, Atomic::Relaxed);
                self.totals.fetched.store(fetched, Atomic::Relaxed);
                let chosen = Chosen {
                    files: rows_by_file(index.files(), &rows)?,
                    others: false,
                };
                self.run(g, Some(chosen), held, memory).await?;
                hold(memory, held.bytes() + candidates.bytes()).await?;
                if index.estimated() && held.len() >= held.top_k {
                    break;
                }
            }
            if held.len() >= held.top_k {
                return Ok(true);
            }
            // Policies or deletes took rows away: look further out.
            lists = read.max(1);
        }
    }
}

/// How many of the best estimates one round scores from the table: many, but not so many that the
/// search gives up on an index of `rows` rows that `top_k * FETCH_FACTOR` would do for.
fn estimated_round(top_k: usize, rows: u64) -> usize {
    let share = usize::try_from(rows / FETCH_SHARE).unwrap_or(usize::MAX);
    let least = top_k.saturating_mul(FETCH_FACTOR);
    top_k.saturating_mul(ESTIMATE_FACTOR).min(share.max(least))
}

/// `rows` as the selection of each of their files.
pub(crate) fn rows_by_file(
    files: &[FileRef],
    rows: &[RowAt],
) -> Result<HashMap<FileKey, RowSelection>> {
    let mut by_file: HashMap<u32, Vec<u64>> = HashMap::new();
    for row in rows {
        by_file.entry(row.file).or_default().push(row.row);
    }
    by_file
        .into_iter()
        .map(|(file, rows)| {
            let file = files
                .get(file as usize)
                .ok_or_else(|| internal("an index names a file it does not list".to_owned()))?;
            Ok((key_of(file), selection_of(rows)))
        })
        .collect()
}

impl Source for VectorSearchSource {
    fn name(&self) -> &'static str {
        "VectorSearch"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(SearchGlobal {
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
            state: tokio::sync::Mutex::new(State::new(
                ctx.register_plain_consumer("VectorSearch").reservation(),
            )),
        }))
    }

    /// Nothing under a policy: the counts depend on the rows it hides.
    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        if self.plan.quiet {
            return crate::metrics::ExtraMetrics::default();
        }
        let t = &self.totals;
        let (fetched, returned) = (
            t.fetched.load(Atomic::Relaxed),
            t.returned.load(Atomic::Relaxed),
        );
        crate::metrics::counts([
            ("search_rounds", t.rounds.load(Atomic::Relaxed)),
            ("lists_probed", t.lists.load(Atomic::Relaxed)),
            ("rows_fetched", fetched),
            ("rows_returned", returned),
            ("exact_fallback", t.exact.load(Atomic::Relaxed)),
        ])
    }

    fn max_parallelism(&self, _: &GlobalState) -> usize {
        1
    }

    fn local_state(&self, _: &TaskContext, _: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(()))
    }

    fn get_data<'a>(
        &'a self,
        _: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            let g = global_ref::<SearchGlobal>(global, "VectorSearch")?;
            let mut st = g.state.lock().await;
            let st = &mut *st;
            if st.found.is_none() {
                let rows = self.search(g, &mut st.memory).await?;
                let n = rows.as_ref().map_or(0, RecordBatch::num_rows);
                self.totals.returned.store(n as u64, Atomic::Relaxed);
                st.found = Some((rows, 0));
            }
            st.next_batch(&self.schema, g.query.config().batch_size)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_round_of_estimates_leaves_small_indexes_an_answer() {
        // Ten times top_k, but no more than a search may fetch at all ...
        assert_eq!(estimated_round(10, 1_000_000), 100);
        assert_eq!(estimated_round(10, 600), 60);
        // ... and no less than exact scores would take.
        assert_eq!(estimated_round(10, 50), 40);
    }
}
