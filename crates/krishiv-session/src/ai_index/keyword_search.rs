// SPDX-License-Identifier: Apache-2.0
//! The read side of an AI index's words: before a query with an `ai_search` is planned, the index
//! of the searched text column is opened (its manifest and its files table) and matched with the
//! data files of the version the query reads. While the query runs, the words are looked up in the
//! index's dictionary and [`Cursor`] reads the rows each one is in.
//!
//! As with vectors, an index that cannot be used means that every row is read, with a log line. Its
//! BM25 parameters hold all the same when its manifest could be read.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{DataFiles, TableProviderResolver as _, searched_column};
use krishiv_exec::{KeywordIndex, Posting, PostingCursor, Postings, WordPostings};
use krishiv_io::{
    CmpOp, Collation, ColumnPath, FileRef, IoContext, PushdownExpr, RowSelection, ScalarValue,
    ScanStream,
};
use krishiv_kernels::bm25::Bm25Params;
use krishiv_kernels::words;
use krishiv_memory::Reservation;
use krishiv_plan::{LogicalPlan, PlanNode, Scan};

use super::build::{GROUPS_PER_FILE, Unregister, keyword::GROUP_ROWS};
use super::manifest::StoredFile;
use super::property::{Held, Op};
use super::search::{
    Opened, Reader, Refused, is_unreadable, open, request, searches, stored, unusable,
};
use crate::session::{QueryEnv, Session};

/// An index's words, opened for one query.
struct Opening {
    name: String,
    params: Bm25Params,
    /// The files of the query's version whose rows the index knows; none when it is of no use but
    /// for its parameters.
    files: Vec<FileRef>,
    /// The place in `files` of each file id of the index; `None` for one that is not there.
    places: Vec<Option<u32>>,
    documents: u64,
    tokens: u64,
    terms: FileRef,
    postings: Vec<FileRef>,
    io: IoContext,
    // Dropped in this order: the memory goes back before its consumer does.
    _held: Reservation,
    _registered: Unregister,
}

/// The index as the planner and the search see it.
struct Index(Arc<Opening>);

impl fmt::Debug for Index {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Index")
            .field("name", &self.0.name)
            .field("params", &self.0.params)
            .field("documents", &self.0.documents)
            .field("files", &self.0.files.len())
            .finish_non_exhaustive()
    }
}

impl KeywordIndex for Index {
    fn name(&self) -> &str {
        &self.0.name
    }

    fn params(&self) -> Bm25Params {
        self.0.params
    }

    fn files(&self) -> &[FileRef] {
        &self.0.files
    }

    fn documents(&self) -> u64 {
        self.0.documents
    }

    fn tokens(&self) -> u64 {
        self.0.tokens
    }

    fn lookup<'a>(
        &'a self,
        words: &'a [String],
        mut memory: Reservation,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Vec<Option<WordPostings>>>>> {
        Box::pin(async move {
            match self.0.places_of(words, &mut memory).await {
                Ok(Some(places)) => Ok(Some(
                    places
                        .into_iter()
                        .map(|place| {
                            place.map(|place| WordPostings {
                                doc_freq: place.rows,
                                postings: Box::new(Cursor {
                                    index: Arc::clone(&self.0),
                                    place,
                                    left_in_file: 0,
                                    stream: None,
                                    usable: true,
                                    memory: memory.split(0),
                                }),
                            })
                        })
                        .collect(),
                )),
                Ok(None) => {
                    self.0.damaged();
                    Ok(None)
                }
                Err(error) if is_unreadable(&error) => {
                    self.0.unreadable(&error);
                    Ok(None)
                }
                Err(error) => Err(error),
            }
        })
    }
}

/// Where the rows of a word lie that were not read yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Place {
    term: i32,
    /// How many there are.
    rows: u64,
    /// The postings file of the next one, and its position there.
    file: usize,
    at: u64,
}

/// The rows of a full postings file; a word that does not end in it goes on in the next one.
fn file_rows() -> u64 {
    u64::from(GROUPS_PER_FILE.unsigned_abs()) * GROUP_ROWS as u64
}

impl Place {
    /// The place in row `row` of a batch of the dictionary; `None` when it is not one.
    fn of(columns: &Numbers<'_>, row: usize) -> Option<Self> {
        let group = u64::try_from(*columns.group.get(row)?).ok()?;
        let in_group = u64::try_from(*columns.row.get(row)?).ok()?;
        let at = group
            .checked_mul(GROUP_ROWS as u64)?
            .checked_add(in_group)?;
        let rows = u64::try_from(*columns.df.get(row)?).ok()?;
        (rows > 0 && in_group < GROUP_ROWS as u64 && at < file_rows()).then_some(Self {
            term: *columns.term.get(row)?,
            rows,
            file: usize::try_from(*columns.file.get(row)?).ok()?,
            at,
        })
    }

    /// How many of the rows lie in the next file to read.
    fn here(&self) -> u64 {
        self.rows.min(file_rows().saturating_sub(self.at))
    }
}

/// The columns of the dictionary that say where a word's rows are.
struct Numbers<'a> {
    term: &'a [i32],
    df: &'a [i64],
    file: &'a [i32],
    group: &'a [i32],
    row: &'a [i32],
}

const TERM_COLUMNS: [&str; 6] = ["term", "term_id", "df", "postings_file", "row_group", "row"];

impl<'a> Numbers<'a> {
    fn of(batch: &'a RecordBatch) -> Option<Self> {
        let int = |at: usize| {
            let column = batch.columns().get(at)?;
            Some(column.as_primitive_opt::<Int32Type>()?.values().as_ref())
        };
        Some(Self {
            term: int(1)?,
            df: batch
                .columns()
                .get(2)?
                .as_primitive_opt::<Int64Type>()?
                .values(),
            file: int(3)?,
            group: int(4)?,
            row: int(5)?,
        })
    }
}

fn terms_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("term_id", ArrowType::Int32, false),
        Field::new("term", ArrowType::Utf8, false),
        Field::new("df", ArrowType::Int64, false),
        Field::new("postings_file", ArrowType::Int32, false),
        Field::new("row_group", ArrowType::Int32, false),
        Field::new("row", ArrowType::Int32, false),
    ]))
}

fn postings_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("term_id", ArrowType::Int32, false),
        Field::new("file", ArrowType::Int32, false),
        Field::new("pos", ArrowType::Int64, false),
        Field::new("tf", ArrowType::Int32, false),
        Field::new("len", ArrowType::Int32, false),
    ]))
}

/// `column = one of words`: the row groups of the dictionary without any of them are not read.
fn any_of(words: &[String]) -> Option<PushdownExpr> {
    let column = || ColumnPath::new("term");
    let value = |word: &String| ScalarValue::Utf8(word.clone());
    match words {
        [] => None,
        [word] => Some(PushdownExpr::Cmp {
            column: column(),
            op: CmpOp::Eq,
            value: value(word),
            collation: Collation::Utf8Binary,
        }),
        words => Some(PushdownExpr::In {
            column: column(),
            values: words.iter().map(value).collect(),
            collation: Collation::Utf8Binary,
        }),
    }
}

impl Opening {
    fn damaged(&self) {
        tracing::warn!(
            index = %self.name,
            "the words of an AI index are damaged; every row is read"
        );
    }

    fn unreadable(&self, error: &KrishivError) {
        tracing::warn!(
            index = %self.name,
            %error,
            "the words of an AI index could not be read; every row is read"
        );
    }

    /// The place of each of `words` in the postings; `None` in all when the dictionary is damaged.
    async fn places_of(
        &self,
        words: &[String],
        memory: &mut Reservation,
    ) -> krishiv_exec::Result<Option<Vec<Option<Place>>>> {
        let mut found = vec![None; words.len()];
        if words.is_empty() {
            return Ok(Some(found));
        }
        let wanted: HashMap<&str, usize> = words
            .iter()
            .enumerate()
            .map(|(at, word)| (word.as_str(), at))
            .collect();
        let mut request = request(&terms_schema(), &TERM_COLUMNS);
        request.predicate = any_of(words);
        let mut stream = open(&self.io, &self.terms, &request, memory.split(0)).await?;
        while let Some(batch) = stream.next_batch().await? {
            let column = batch.columns().first();
            let Some((numbers, terms)) = Numbers::of(&batch).zip(column) else {
                return Ok(None);
            };
            // A scan gives texts as views or as plain ones.
            let known = if let Some(texts) = terms.as_string_view_opt() {
                note(texts.iter(), &numbers, &wanted, &mut found)
            } else if let Some(texts) = terms.as_string_opt::<i32>() {
                note(texts.iter(), &numbers, &wanted, &mut found)
            } else {
                None
            };
            if known.is_none() {
                return Ok(None);
            }
        }
        Ok(Some(found))
    }

    /// The rows of `batch`, all of them of word `term`, that are in a file the query's version
    /// still has; `None` when the batch is not one of a postings file.
    fn postings(&self, term: i32, batch: &RecordBatch) -> Option<Vec<Posting>> {
        let [terms, files, positions, counts, lengths] = batch.columns() else {
            return None;
        };
        let terms = terms.as_primitive_opt::<Int32Type>()?.values();
        let files = files.as_primitive_opt::<Int32Type>()?.values();
        let positions = positions.as_primitive_opt::<Int64Type>()?.values();
        let counts = counts.as_primitive_opt::<Int32Type>()?.values();
        let lengths = lengths.as_primitive_opt::<Int32Type>()?.values();
        if terms.iter().any(|&t| t != term) {
            return None;
        }
        let mut out = Vec::with_capacity(batch.num_rows());
        for (((&file, &position), &tf), &len) in
            files.iter().zip(positions).zip(counts).zip(lengths)
        {
            let place = self.places.get(usize::try_from(file).ok()?)?;
            let posting = Posting {
                file: 0,
                row: u64::try_from(position).ok()?,
                tf: u32::try_from(tf).ok()?,
                len: u32::try_from(len).ok()?,
            };
            if let Some(file) = *place {
                out.push(Posting { file, ..posting });
            }
        }
        Some(out)
    }
}

/// Keeps the places of the wanted words among `texts`; `None` when one of them has none, or two.
fn note<'a>(
    texts: impl Iterator<Item = Option<&'a str>>,
    numbers: &Numbers<'_>,
    wanted: &HashMap<&str, usize>,
    found: &mut [Option<Place>],
) -> Option<()> {
    for (row, text) in texts.enumerate() {
        let Some(at) = text.and_then(|text| wanted.get(text)) else {
            continue;
        };
        let slot = found.get_mut(*at)?;
        if slot.is_some() {
            return None;
        }
        *slot = Some(Place::of(numbers, row)?);
    }
    Some(())
}

/// Reads the rows of one word.
struct Cursor {
    index: Arc<Opening>,
    /// What the open stream did not give yet, and what lies in later files.
    place: Place,
    /// The rows the open stream still has to give.
    left_in_file: u64,
    stream: Option<ScanStream>,
    usable: bool,
    /// For the rows given out last.
    memory: Reservation,
}

impl PostingCursor for Cursor {
    fn next(&mut self) -> BoxFuture<'_, krishiv_exec::Result<Postings>> {
        Box::pin(async move {
            if !self.usable {
                return Ok(Postings::Unreadable);
            }
            match self.block().await {
                Ok(Some(rows)) => Ok(rows),
                Ok(None) => {
                    self.index.damaged();
                    self.close();
                    Ok(Postings::Unreadable)
                }
                Err(error) if is_unreadable(&error) => {
                    self.index.unreadable(&error);
                    self.close();
                    Ok(Postings::Unreadable)
                }
                Err(error) => Err(error),
            }
        })
    }
}

impl Cursor {
    fn close(&mut self) {
        self.usable = false;
        self.stream = None;
        self.memory.shrink(self.memory.size());
    }

    /// The next rows; `None` when the postings are damaged.
    async fn block(&mut self) -> krishiv_exec::Result<Option<Postings>> {
        loop {
            if self.stream.is_none() {
                if self.place.rows == 0 {
                    self.memory.shrink(self.memory.size());
                    return Ok(Some(Postings::End));
                }
                let Some(file) = self.index.postings.get(self.place.file) else {
                    return Ok(None);
                };
                self.left_in_file = self.place.here();
                let rows = self.place.at..self.place.at.saturating_add(self.left_in_file);
                let mut request =
                    request(&postings_schema(), &["term_id", "file", "pos", "tf", "len"]);
                request.selection = Some(RowSelection::from_ranges([rows]));
                let memory = self.memory.split(0);
                self.stream = Some(open(&self.index.io, file, &request, memory).await?);
            }
            let Some(stream) = &mut self.stream else {
                return Ok(None);
            };
            let Some(batch) = stream.next_batch().await? else {
                self.stream = None;
                if self.left_in_file > 0 {
                    return Ok(None);
                }
                self.place.file += 1;
                self.place.at = 0;
                continue;
            };
            let count = batch.num_rows() as u64;
            if count > self.left_in_file {
                return Ok(None);
            }
            self.left_in_file -= count;
            self.place.rows = self.place.rows.saturating_sub(count);
            let needed = batch.num_rows().saturating_mul(size_of::<Posting>());
            let now = self.memory.size();
            if needed > now {
                self.memory.grow(needed - now).await?;
            }
            let rows = self.index.postings(self.place.term, &batch);
            return Ok(rows.map(Postings::Rows));
        }
    }
}

/// What a query needs of an index whose words it can use.
struct Matched {
    files: Vec<FileRef>,
    places: Vec<Option<u32>>,
}

impl Session {
    /// Opens the index of every column an `ai_search` of `plan` searches, for its planning.
    pub(crate) async fn open_keyword_indexes(
        &self,
        plan: &Arc<LogicalPlan>,
        env: &QueryEnv,
    ) -> Result<Vec<Arc<dyn krishiv_exec::KeywordIndex>>, KrishivError> {
        let of = |node: &PlanNode| match node {
            PlanNode::KeywordSearch { input, search } => {
                let (scan, column, _) = searched_column(input, &search.column)?;
                Some((scan.clone(), column.name.clone()))
            }
            _ => None,
        };
        let mut searched = Vec::new();
        searches(plan, &of, &mut HashSet::new(), &mut searched);
        let mut held = Vec::new();
        for (scan, column) in &searched {
            if let Some(index) = env.catalog.keyword_index(scan, column) {
                held.push(index);
                continue;
            }
            match Box::pin(self.open_words(scan, column, env)).await {
                Ok(Some(index)) => {
                    let index: Arc<dyn krishiv_exec::KeywordIndex> = Arc::new(index);
                    env.catalog.add_keyword_index(scan, column, &index);
                    held.push(index);
                }
                Ok(None) => {}
                Err(Refused::Unusable(reason)) => not_used(column, &reason),
                Err(Refused::Failed(error)) => return Err(error),
            }
        }
        Ok(held)
    }

    /// The words of `column` in the index of the table `scan` reads, matched with the files of the
    /// version it reads; `None` when the table has no index, or its index has no words of this
    /// column.
    async fn open_words(&self, scan: &Scan, column: &str, env: &QueryEnv) -> Opened<Option<Index>> {
        let Some(on) = self.index_table_of(scan, env)? else {
            return Ok(None);
        };
        let state = self.ai_index_property(&on, "", Op::Get).await?;
        let Held::Ours(pointer, _) = state.held() else {
            return Ok(None);
        };
        let Some(version) = env.catalog.provider(scan)?.data_files()? else {
            return Ok(None);
        };

        let folder = self.ai_index_folder(&on, &pointer.location)?;
        let pool = Arc::clone(&self.state.memory);
        let consumer = pool.register("ai index", None);
        let registered = Unregister {
            memory: Arc::clone(&pool),
            consumer,
        };
        let mut reader = Reader {
            folder: &folder,
            memory: Reservation::new(pool, consumer),
        };
        let manifest = reader.manifest(&pointer).await?;
        let Some(keyword) = manifest.keyword else {
            return Ok(None);
        };
        let same_column = version
            .columns
            .iter()
            .any(|(name, id)| name == column && *id == keyword.column_id);
        if !same_column {
            return Ok(None);
        }
        let params = Bm25Params::new(keyword.k1, keyword.b)
            .ok_or_else(|| unusable("its BM25 parameters are out of range"))?;
        let table = manifest.files.as_ref();
        let matched = match matched(&mut reader, keyword.tokenizer, table, &version).await {
            Ok(matched) => matched,
            // The parameters are the index's all the same: every row is scored with them.
            Err(Refused::Unusable(reason)) => {
                not_used(column, &reason);
                Matched {
                    files: Vec::new(),
                    places: Vec::new(),
                }
            }
            Err(failed) => return Err(failed),
        };
        Ok(Some(Index(Arc::new(Opening {
            name: pointer.name.clone(),
            params,
            files: matched.files,
            places: matched.places,
            documents: keyword.documents,
            tokens: keyword.tokens,
            terms: stored(&folder, &keyword.terms),
            postings: keyword
                .postings
                .iter()
                .map(|file| stored(&folder, file))
                .collect(),
            io: folder.io().clone(),
            _held: reader.memory,
            _registered: registered,
        }))))
    }
}

fn not_used(column: &str, reason: &str) {
    tracing::warn!(%column, %reason, "the words of an AI index are not used; every row is read");
}

/// The files of `version` the index knows, when it splits texts into words as this engine does.
async fn matched(
    reader: &mut Reader<'_>,
    tokenizer: u32,
    table: Option<&StoredFile>,
    version: &DataFiles,
) -> Opened<Matched> {
    if tokenizer != words::VERSION {
        return Err(unusable(format!(
            "its words were split by version {tokenizer} of the rules, not {}",
            words::VERSION
        )));
    }
    let table = table.ok_or_else(|| unusable("its list of data files is missing"))?;
    let (files, places) = reader.files(table, version).await?;
    Ok(Matched { files, places })
}

#[cfg(test)]
mod tests {
    use super::{GROUP_ROWS, Numbers, Place, file_rows};

    fn place(df: i64, group: i32, row: i32) -> Option<Place> {
        let numbers = Numbers {
            term: &[7],
            df: &[df],
            file: &[1],
            group: &[group],
            row: &[row],
        };
        Place::of(&numbers, 0)
    }

    #[test]
    fn a_word_lies_at_a_row_of_a_group() {
        let found = place(5, 2, 3).unwrap();
        assert_eq!((found.term, found.rows, found.file), (7, 5, 1));
        assert_eq!(found.at, 2 * GROUP_ROWS as u64 + 3);
        assert_eq!(found.here(), 5);
    }

    #[test]
    fn a_word_runs_on_into_the_next_file() {
        let last = i32::try_from(GROUP_ROWS - 1).unwrap();
        let found = place(5, 16_383, last).unwrap();
        assert_eq!(found.at, file_rows() - 1);
        assert_eq!(found.here(), 1);
    }

    #[test]
    fn a_place_outside_a_file_is_damage() {
        assert_eq!(place(0, 0, 0), None);
        assert_eq!(place(-1, 0, 0), None);
        assert_eq!(place(1, -1, 0), None);
        assert_eq!(place(1, 0, -1), None);
        assert_eq!(place(1, 0, i32::try_from(GROUP_ROWS).unwrap()), None);
        assert_eq!(place(1, 16_384, 0), None);
    }
}
