// SPDX-License-Identifier: Apache-2.0
//! `ai_search` by words through a keyword index (design `ai-index-v2-0.4-impl.md` §4). The index
//! only names candidates: every row returned was read again by the plan of the table, so deletes
//! count as in any read, and its words were counted again in what that read returned.
//!
//! The statistics are those of the index, deleted rows included until a `REFRESH`, plus those of
//! the files it does not cover, which are read twice: once to count and, when they have any of the
//! words, once to score. The postings of the words are then merged row by row, the best candidates
//! kept and read again, more of them when deletes took too many away. An index that cannot be read
//! or does not get there leaves the whole search to the table.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::Ordering as Atomic;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, BooleanArray, Float64Array, ListArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_io::{FileRef, RowFile, RowSelection};
use krishiv_kernels::bm25::{Bm25Params, Bm25Term, average_len, score_counts};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use crate::context::{QueryContext, TaskContext};
use crate::error::{Result, cancelled, internal};
use crate::operator::{GlobalState, LocalState, Source};
use crate::operators::{VectorMetric, global_ref};
use crate::physical::{Detached, KeywordSearchPlan, PhysNode};
use crate::vector_search::{
    Chosen, Held, RowAt, Runs, SearchGlobal, State, Totals, arrow, hold, key_of, rows_by_file,
};

/// Candidates read again in the first round, as a multiple of `top_k`.
const FETCH_FACTOR: usize = 4;

/// How many times more candidates each further round takes.
const ROUND_GROWTH: usize = 8;

/// The part of the indexed rows (one in this many) a further round may read again one by one; past
/// it reading the table is cheaper.
const FETCH_SHARE: u64 = 10;

/// Scored rows gathered before they are merged into the best ones, at least.
const MERGE_ROWS: usize = 8192;

/// One row a word is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Posting {
    /// The place of its file in [`KeywordIndex::files`].
    pub file: u32,
    /// Its position in that file.
    pub row: u64,
    /// How often the word is in the row's text.
    pub tf: u32,
    /// How many words the text has.
    pub len: u32,
}

/// What a [`PostingCursor`] read.
#[derive(Debug)]
pub enum Postings {
    /// The next rows.
    Rows(Vec<Posting>),
    /// The word is in no further row.
    End,
    /// The index is damaged or gone; the reason was logged.
    Unreadable,
}

/// A walk over the rows a word is in, by file and position. Rows of files the table no longer has
/// are left out.
pub trait PostingCursor: Send {
    /// The next rows, possibly none of them.
    ///
    /// # Errors
    /// When reading fails for another reason than the index's own state.
    fn next(&mut self) -> BoxFuture<'_, Result<Postings>>;
}

/// A word an index has.
pub struct WordPostings {
    /// How many rows had the word when the index was built.
    pub doc_freq: u64,
    /// Those rows.
    pub postings: Box<dyn PostingCursor>,
}

impl fmt::Debug for WordPostings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WordPostings")
            .field("doc_freq", &self.doc_freq)
            .finish_non_exhaustive()
    }
}

/// A keyword index, opened for the version of the table a query reads.
pub trait KeywordIndex: Send + Sync + fmt::Debug {
    /// The index's name.
    fn name(&self) -> &str;
    /// The parameters of its scores, which hold for the scan of its table too.
    fn params(&self) -> Bm25Params;
    /// The files of the table's version it covers. None when it is of no use but for its
    /// parameters.
    fn files(&self) -> &[FileRef];
    /// The texts it counted.
    fn documents(&self) -> u64;
    /// The words of those texts, repeated ones included.
    fn tokens(&self) -> u64;
    /// Each of `words` in the index, `None` for one it does not have. `None` in all when the index
    /// cannot be read; the reason was logged.
    fn lookup<'a>(
        &'a self,
        words: &'a [String],
        memory: Reservation,
    ) -> BoxFuture<'a, Result<Option<Vec<Option<WordPostings>>>>>;
}

/// Statistics of the texts searched.
#[derive(Debug, Clone, Default, PartialEq)]
struct Counted {
    documents: u64,
    tokens: u64,
    /// The texts that have each word.
    found: Vec<u64>,
}

impl Counted {
    /// Adds the texts of `batch`, whose counts are its column `at`.
    fn add(&mut self, batch: &RecordBatch, at: usize) -> Result<()> {
        let counts = counts_of(batch, at)?;
        for row in 0..counts.len() {
            if counts.is_null(row) {
                continue;
            }
            let counts = counts.value(row);
            let (len, found) = counts
                .as_primitive_opt::<Int64Type>()
                .and_then(|c| c.values().split_first())
                .filter(|(_, found)| found.len() == self.found.len())
                .ok_or_else(malformed)?;
            // The starting counts come from a manifest, which may be damaged.
            self.documents = self.documents.saturating_add(1);
            self.tokens = self.tokens.saturating_add(u64::try_from(*len).unwrap_or(0));
            for (all, &n) in self.found.iter_mut().zip(found) {
                *all = all.saturating_add(u64::from(n > 0));
            }
        }
        Ok(())
    }

    fn terms(&self, params: Bm25Params) -> Vec<Bm25Term> {
        let average = average_len(self.tokens, self.documents);
        self.found
            .iter()
            .map(|&df| Bm25Term::new(params, df, self.documents, average))
            .collect()
    }
}

fn malformed() -> krishiv_common::error::KrishivError {
    internal("a keyword search's rows lack their word counts".to_owned())
}

fn counts_of(batch: &RecordBatch, at: usize) -> Result<&ListArray> {
    batch
        .columns()
        .get(at)
        .and_then(|c| c.as_list_opt::<i32>())
        .ok_or_else(malformed)
}

/// The rows of `batch` that have any of the words, with their score in place of the counts in
/// column `at`.
fn scored(batch: &RecordBatch, at: usize, terms: &[Bm25Term]) -> Result<RecordBatch> {
    let counts = counts_of(batch, at)?;
    let mut scores = Vec::with_capacity(counts.len());
    for row in 0..counts.len() {
        scores.push(if counts.is_null(row) {
            None
        } else {
            counts
                .value(row)
                .as_primitive_opt::<Int64Type>()
                .and_then(|c| score_counts(c.values(), terms))
                .ok_or_else(malformed)?
        });
    }
    let keep: BooleanArray = scores.iter().map(|s| Some(s.is_some())).collect();
    let scores: Float64Array = scores
        .into_iter()
        .map(|s| s.unwrap_or(0.0))
        .collect::<Vec<_>>()
        .into();
    let score = Arc::new(Field::new("score", DataType::Float64, false));
    let schema = batch.schema();
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| Arc::clone(if i == at { &score } else { f }))
        .collect();
    let mut columns = batch.columns().to_vec();
    if let Some(column) = columns.get_mut(at) {
        *column = Arc::new(scores);
    }
    let all = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow)?;
    arrow_select::filter::filter_record_batch(&all, &keep).map_err(arrow)
}

/// A row by the index's own counts. The better of two is the lesser: the higher score, then the
/// earlier place.
#[derive(Debug, Clone, Copy)]
struct Candidate {
    score: f64,
    /// Where its file comes among the files, in the order ties are broken by.
    rank: u32,
    file: u32,
    row: u64,
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| (self.rank, self.row).cmp(&(other.rank, other.row)))
    }
}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Candidate {}

/// The best candidates seen, at most `most`.
struct Best {
    /// The worst of them on top.
    rows: BinaryHeap<Candidate>,
    most: usize,
}

impl Best {
    fn add(&mut self, row: Candidate) {
        if self.rows.len() < self.most {
            self.rows.push(row);
        } else if let Some(mut worst) = self.rows.peek_mut()
            && row < *worst
        {
            *worst = row;
        }
    }
}

/// What a word's walk came to.
enum Step {
    Row(Posting),
    End,
    Unreadable,
}

/// A word's walk, one row at a time.
struct Word {
    cursor: Box<dyn PostingCursor>,
    block: std::vec::IntoIter<Posting>,
    last: Option<(u32, u64)>,
}

impl Word {
    async fn next(&mut self, query: &QueryContext, files: usize) -> Result<Step> {
        loop {
            if let Some(row) = self.block.next() {
                let place = (row.file, row.row);
                if row.file as usize >= files || self.last.is_some_and(|last| last >= place) {
                    tracing::warn!("a keyword index is out of order; the search reads the table");
                    return Ok(Step::Unreadable);
                }
                self.last = Some(place);
                return Ok(Step::Row(row));
            }
            let more = tokio::select! {
                biased;
                () = query.cancelled() => return Err(cancelled()),
                more = self.cursor.next() => more?,
            };
            match more {
                Postings::Rows(rows) => self.block = rows.into_iter(),
                Postings::End => return Ok(Step::End),
                Postings::Unreadable => return Ok(Step::Unreadable),
            }
        }
    }
}

/// The best `most` rows that have any of `words`, best first; `None` when the index is unreadable.
/// `ranks` has the place of each file in the order ties are broken by.
async fn walk(
    words: Vec<Option<WordPostings>>,
    terms: &[Bm25Term],
    ranks: &[u32],
    most: usize,
    query: &QueryContext,
) -> Result<Option<Vec<Candidate>>> {
    let mut open: Vec<(Word, &Bm25Term)> = words
        .into_iter()
        .zip(terms)
        .filter_map(|(word, term)| {
            let word = Word {
                cursor: word?.postings,
                block: Vec::new().into_iter(),
                last: None,
            };
            Some((word, term))
        })
        .collect();
    // The next row of each word: by place, then in the order of the words, in which the scores are
    // added up everywhere.
    let mut heads = BinaryHeap::new();
    for (at, (word, _)) in open.iter_mut().enumerate() {
        match word.next(query, ranks.len()).await? {
            Step::Row(row) => heads.push(Reverse((row.file, row.row, at, row.tf, row.len))),
            Step::End => {}
            Step::Unreadable => return Ok(None),
        }
    }
    let mut best = Best {
        rows: BinaryHeap::new(),
        most,
    };
    let mut current: Option<Candidate> = None;
    while let Some(Reverse((file, row, at, tf, len))) = heads.pop() {
        let Some((word, term)) = open.get_mut(at) else {
            return Err(internal("a keyword search lost a word".to_owned()));
        };
        let score = term.score(tf, len);
        match &mut current {
            Some(c) if (c.file, c.row) == (file, row) => c.score += score,
            _ => {
                let rank = ranks.get(file as usize).copied().unwrap_or(u32::MAX);
                let next = Candidate {
                    score,
                    rank,
                    file,
                    row,
                };
                if let Some(done) = current.replace(next) {
                    best.add(done);
                }
            }
        }
        match word.next(query, ranks.len()).await? {
            Step::Row(row) => heads.push(Reverse((row.file, row.row, at, row.tf, row.len))),
            Step::End => {}
            Step::Unreadable => return Ok(None),
        }
    }
    if let Some(done) = current {
        best.add(done);
    }
    Ok(Some(best.rows.into_sorted_vec()))
}

/// The operator of [`PhysNode::KeywordSearchLoop`].
pub(crate) struct KeywordSearchSource {
    schema: SchemaRef,
    plan: Arc<KeywordSearchPlan>,
    template: Arc<PhysNode>,
    index: Arc<dyn KeywordIndex>,
    detached: Arc<Detached>,
    totals: Totals,
}

impl KeywordSearchSource {
    /// `schema` is the search's output: the template's columns before its counts, and the score.
    pub(crate) fn new(
        schema: SchemaRef,
        plan: KeywordSearchPlan,
        index: Arc<dyn KeywordIndex>,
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

    fn runs<'a>(&'a self, g: &'a SearchGlobal) -> Runs<'a> {
        Runs {
            query: &g.query,
            executor: &g.executor,
            detached: &self.detached,
            template: &self.template,
            id: self.plan.id,
            scan: self.plan.scan,
        }
    }

    /// The files the index does not cover, whole.
    fn uncovered(&self) -> Chosen {
        Chosen {
            files: self
                .index
                .files()
                .iter()
                .map(|f| (key_of(f), RowSelection::default()))
                .collect(),
            others: true,
        }
    }

    /// Scores `rows` (`None`: every row) and keeps the best in `held`.
    async fn score(
        &self,
        g: &SearchGlobal,
        rows: Option<Chosen>,
        terms: &[Bm25Term],
        held: &mut Held,
        memory: &mut Reservation,
    ) -> Result<()> {
        let enough = held.top_k.saturating_mul(FETCH_FACTOR).max(MERGE_ROWS);
        let mut run = self.runs(g).start(rows).await?;
        let base = memory.size();
        let (mut new, mut gathered, mut bytes) = (Vec::new(), 0, 0);
        loop {
            let batch = run.next(&g.query).await?;
            let last = batch.is_none();
            if let Some(batch) = batch {
                let batch = scored(&batch, self.plan.counts, terms)?;
                // Empty batches would pile up: only rows bring the next merge nearer.
                if batch.num_rows() > 0 {
                    let size = batch.get_array_memory_size();
                    memory.grow(size).await?;
                    bytes += size;
                    gathered += batch.num_rows();
                    new.push(batch);
                }
            }
            if last || gathered >= enough {
                // The merge holds both the old rows and the new ones once more.
                let before = held.bytes();
                memory.grow(bytes + before).await?;
                held.merge(&new)?;
                new.clear();
                (gathered, bytes) = (0, 0);
                hold(memory, base + held.bytes()).await?;
            }
            if last {
                return Ok(());
            }
        }
    }

    /// Adds the texts of `rows` to `counted`, then scores them with the sum. Returns the words by
    /// that sum.
    async fn read(
        &self,
        g: &SearchGlobal,
        rows: impl Fn() -> Option<Chosen>,
        mut counted: Counted,
        held: &mut Held,
        memory: &mut Reservation,
    ) -> Result<Vec<Bm25Term>> {
        let before = counted.found.clone();
        let mut run = self.runs(g).start(rows()).await?;
        while let Some(batch) = run.next(&g.query).await? {
            counted.add(&batch, self.plan.counts)?;
        }
        drop(run);
        let terms = counted.terms(self.index.params());
        if counted.found != before {
            self.score(g, rows(), &terms, held, memory).await?;
        }
        Ok(terms)
    }

    async fn lookup(
        &self,
        g: &SearchGlobal,
        memory: &mut Reservation,
    ) -> Result<Option<Vec<Option<WordPostings>>>> {
        let found = tokio::select! {
            biased;
            () = g.query.cancelled() => return Err(cancelled()),
            found = self.index.lookup(&self.plan.words, memory.split(0)) => found?,
        };
        match found {
            Some(words) if words.len() != self.plan.words.len() => Err(internal(
                "a keyword index answered for other words".to_owned(),
            )),
            found => Ok(found),
        }
    }

    /// The best rows, best first.
    async fn search(
        &self,
        g: &SearchGlobal,
        memory: &mut Reservation,
    ) -> Result<Option<RecordBatch>> {
        let mut held = Held {
            rows: None,
            metric: VectorMetric::InnerProduct,
            top_k: self.plan.top_k as usize,
            score: self.plan.counts,
        };
        if !self.through_index(g, &mut held, memory).await? {
            self.totals.exact.store(1, Atomic::Relaxed);
            held.rows = None;
            hold(memory, 0).await?;
            let none = Counted {
                found: vec![0; self.plan.words.len()],
                ..Counted::default()
            };
            self.read(g, || None, none, &mut held, memory).await?;
        }
        Ok(held.rows)
    }

    /// Finds the rows through the index; `false` when it cannot be read or does not get there.
    async fn through_index(
        &self,
        g: &SearchGlobal,
        held: &mut Held,
        memory: &mut Reservation,
    ) -> Result<bool> {
        let index = &self.index;
        let Some(mut words) = self.lookup(g, memory).await? else {
            return Ok(false);
        };
        let counted = Counted {
            documents: index.documents(),
            tokens: index.tokens(),
            found: words
                .iter()
                .map(|w| w.as_ref().map_or(0, |w| w.doc_freq))
                .collect(),
        };
        let terms = self
            .read(g, || Some(self.uncovered()), counted, held, memory)
            .await?;

        // The names, order and ranks of the files stay until the search ends.
        let ranking: usize = index
            .files()
            .iter()
            .map(|f| {
                RowFile::encode(f).len()
                    + size_of::<Vec<u8>>()
                    + size_of::<usize>()
                    + size_of::<u32>()
            })
            .sum();
        hold(memory, held.bytes().saturating_add(ranking)).await?;

        // Ties go by the file's encoded name, as they do among the rows held.
        let names: Vec<Vec<u8>> = index.files().iter().map(RowFile::encode).collect();
        let mut order: Vec<usize> = (0..names.len()).collect();
        order.sort_unstable_by(|&a, &b| names.get(a).cmp(&names.get(b)));
        let mut ranks = vec![0_u32; names.len()];
        for (rank, file) in order.into_iter().enumerate() {
            if let Some(at) = ranks.get_mut(file) {
                *at = u32::try_from(rank).unwrap_or(u32::MAX);
            }
        }

        let documents = usize::try_from(index.documents()).unwrap_or(usize::MAX);
        let mut most = held.top_k.saturating_mul(FETCH_FACTOR);
        let mut fetched = 0;
        loop {
            let kept = most.min(documents).saturating_mul(size_of::<Candidate>());
            hold(memory, held.bytes().saturating_add(ranking + kept)).await?;
            let Some(best) = walk(words, &terms, &ranks, most, &g.query).await? else {
                return Ok(false);
            };
            // The rows before these were read again in the last round.
            let new: Vec<RowAt> = best
                .iter()
                .skip(fetched)
                .map(|c| RowAt {
                    file: c.file,
                    row: c.row,
                    score: c.score,
                })
                .collect();
            if !new.is_empty() {
                self.totals.rounds.fetch_add(1, Atomic::Relaxed);
                self.totals
                    .fetched
                    .fetch_add(new.len() as u64, Atomic::Relaxed);
                let chosen = Chosen {
                    files: rows_by_file(index.files(), &new)?,
                    others: false,
                };
                self.score(g, Some(chosen), &terms, held, memory).await?;
            }
            let Some(last) = best.last().filter(|_| best.len() >= most) else {
                // Every row with one of the words was read.
                return Ok(true);
            };
            let place = names.get(last.file as usize).map_or(&[][..], Vec::as_slice);
            if held.reaches(last.score, place, last.row) {
                return Ok(true);
            }
            // Deletes took rows away: take more.
            fetched = best.len();
            most = most.saturating_mul(ROUND_GROWTH);
            if most as u64 > index.documents() / FETCH_SHARE {
                return Ok(false);
            }
            let Some(again) = self.lookup(g, memory).await? else {
                return Ok(false);
            };
            words = again;
        }
    }
}

impl Source for KeywordSearchSource {
    fn name(&self) -> &'static str {
        "KeywordSearch"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(SearchGlobal {
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
            state: tokio::sync::Mutex::new(State::new(
                ctx.register_plain_consumer("KeywordSearch").reservation(),
            )),
        }))
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        let t = &self.totals;
        crate::metrics::counts([
            ("search_rounds", t.rounds.load(Atomic::Relaxed)),
            ("rows_fetched", t.fetched.load(Atomic::Relaxed)),
            ("rows_returned", t.returned.load(Atomic::Relaxed)),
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
            let g = global_ref::<SearchGlobal>(global, "KeywordSearch")?;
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
    #![expect(
        clippy::disallowed_methods,
        reason = "test-only runtime plumbing; never runs on a compute worker"
    )]

    use super::*;
    use crate::{ExecConfig, QueryId, WorkloadClass};
    use krishiv_memory::{MemoryConfig, TreePool};

    fn at(score: f64, rank: u32, row: u64) -> Candidate {
        Candidate {
            score,
            rank,
            file: rank,
            row,
        }
    }

    #[test]
    fn the_best_rows_are_kept_and_ties_go_by_place() {
        let mut best = Best {
            rows: BinaryHeap::new(),
            most: 3,
        };
        for row in [
            at(1.0, 1, 5),
            at(2.0, 1, 9),
            at(1.0, 0, 7),
            at(0.5, 0, 0),
            at(1.0, 0, 6),
        ] {
            best.add(row);
        }
        let got: Vec<_> = best.rows.into_sorted_vec();
        assert_eq!(got, [at(2.0, 1, 9), at(1.0, 0, 6), at(1.0, 0, 7)]);
    }

    /// A word's postings in blocks; an empty block is `Unreadable`.
    struct Blocks(std::vec::IntoIter<Vec<(u32, u64, u32, u32)>>);

    impl PostingCursor for Blocks {
        fn next(&mut self) -> BoxFuture<'_, Result<Postings>> {
            let next = match self.0.next() {
                None => Postings::End,
                Some(rows) if rows.is_empty() => Postings::Unreadable,
                Some(rows) => Postings::Rows(
                    rows.into_iter()
                        .map(|(file, row, tf, len)| Posting { file, row, tf, len })
                        .collect(),
                ),
            };
            Box::pin(async move { Ok(next) })
        }
    }

    fn word(blocks: Vec<Vec<(u32, u64, u32, u32)>>) -> Option<WordPostings> {
        Some(WordPostings {
            doc_freq: 2,
            postings: Box::new(Blocks(blocks.into_iter())),
        })
    }

    async fn walked(words: Vec<Option<WordPostings>>, most: usize) -> Option<Vec<(u32, u64, f64)>> {
        let terms = terms(words.len());
        let pool = TreePool::new(&MemoryConfig {
            limit: None,
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            pool,
        );
        walk(words, &terms, &[1, 0], most, &query)
            .await
            .unwrap()
            .map(|rows| rows.iter().map(|c| (c.file, c.row, c.score)).collect())
    }

    fn terms(n: usize) -> Vec<Bm25Term> {
        (0..n)
            .map(|_| Bm25Term::new(Bm25Params::default(), 2, 10, 4.0))
            .collect()
    }

    #[tokio::test]
    async fn the_words_of_a_row_add_up_across_blocks() {
        let words = vec![
            word(vec![vec![(0, 1, 1, 4)], vec![(0, 3, 1, 4), (1, 0, 1, 4)]]),
            None,
            word(vec![vec![(0, 3, 2, 4)]]),
        ];
        let t = terms(1);
        let (one, two) = (t[0].score(1, 4), t[0].score(2, 4));
        // The file at place 1 comes first among equals.
        assert_eq!(
            walked(words, 10).await.unwrap(),
            [(0, 3, one + two), (1, 0, one), (0, 1, one)]
        );
    }

    #[tokio::test]
    async fn postings_out_of_order_are_unreadable() {
        for blocks in [
            vec![vec![(0, 3, 1, 4), (0, 1, 1, 4)]],
            vec![vec![(0, 3, 1, 4)], vec![(0, 3, 1, 4)]],
            vec![vec![(2, 0, 1, 4)]],
            vec![vec![(0, 3, 1, 4)], vec![]],
        ] {
            assert_eq!(walked(vec![word(blocks)], 10).await, None);
        }
    }

    fn counts(rows: Vec<Option<Vec<Option<i64>>>>) -> RecordBatch {
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>(rows);
        let field = Field::new("counts", list.data_type().clone(), true);
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(list)]).unwrap()
    }

    #[test]
    fn an_empty_text_counts_and_a_null_does_not() {
        let mut all = Counted {
            found: vec![0; 2],
            ..Counted::default()
        };
        let batch = counts(vec![
            Some(vec![Some(3), Some(2), Some(0)]),
            None,
            Some(vec![Some(0), Some(0), Some(0)]),
        ]);
        all.add(&batch, 0).unwrap();
        assert_eq!(
            all,
            Counted {
                documents: 2,
                tokens: 3,
                found: vec![1, 0],
            }
        );
        let kept = scored(&batch, 0, &terms(2)).unwrap();
        assert_eq!(kept.num_rows(), 1);
        let mut other = Counted::default();
        assert!(other.add(&batch, 0).is_err());
    }
}
