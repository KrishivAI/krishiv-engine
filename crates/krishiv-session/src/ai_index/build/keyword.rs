// SPDX-License-Identifier: Apache-2.0
//! The keyword part of an AI index: which texts hold a word and how often, for BM25.
//!
//! `postings-<n>.parquet` has one row per word and text that holds it: `term_id`, the text's
//! `file` and `pos`, how often it has the word (`tf`) and how many words it has in all (`len`),
//! sorted by word, file and position. `terms.parquet` has one row per word, sorted, with the
//! number of texts that hold it (`df`) and where its postings start; they run on into the next
//! row groups and files.

use arrow_array::StringViewArray;
use arrow_array::builder::StringViewBuilder;
use krishiv_kernels::bm25::Bm25Params;
use krishiv_kernels::words;
use parquet::basic::Encoding;
use parquet::schema::types::ColumnPath as ParquetPath;

use super::super::manifest::Keyword;
use super::{
    ArrayRef, ArrowType, ArrowWriter, AsArray, BLOCK_BYTES, DataType, EnabledStatistics, Folder,
    GROUPS_PER_FILE, HashMap, Int32Array, Int32Type, Int64Array, Int64Type, KrishivError,
    RecordBatch, Reservation, SchemaRef, Sink, Source, StoredFile, StreamExt, Unregister,
    WriterProperties, binary, internal, length, parquet_failed, record, schema,
};
use crate::functions::col;
use std::sync::Arc;

/// Postings in a row group.
pub(in crate::ai_index) const GROUP_ROWS: usize = 131_072;
/// Words in a row group of the dictionary, which is ended sooner at [`BLOCK_BYTES`].
const TERM_GROUP_ROWS: usize = 65_536;
/// Rows gathered before a Parquet writer gets them.
const PAGE_ROWS: usize = 8192;

/// Whole numbers in small steps; min and max only where a search looks a word up.
fn properties(numbers: &[&str], looked_up: Option<&str>) -> WriterProperties {
    let mut out = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        // A word's place names its row group: the writer must not start one by itself.
        .set_max_row_group_row_count(None);
    for name in numbers {
        out = out.set_column_encoding(ParquetPath::from(*name), Encoding::DELTA_BINARY_PACKED);
    }
    if let Some(name) = looked_up {
        out = out.set_column_statistics_enabled(ParquetPath::from(name), EnabledStatistics::Chunk);
    }
    out.build()
}

/// `column` as text views, whichever text form the engine gave it.
fn texts(column: &ArrayRef) -> Result<StringViewArray, KrishivError> {
    if let Some(views) = column.as_string_view_opt() {
        return Ok(views.clone());
    }
    let cast = arrow_cast::cast(column, &ArrowType::Utf8View)
        .map_err(|e| internal(format!("a text of an AI index: {e}")))?;
    cast.as_string_view_opt()
        .cloned()
        .ok_or_else(|| internal("a text of an AI index is not a STRING".to_owned()))
}

impl Source<'_> {
    /// Writes the postings and the dictionary of the text column `column`.
    pub(super) async fn keyword(
        &self,
        folder: &Folder,
        build: &str,
        column: &str,
    ) -> Result<Keyword, KrishivError> {
        let memory = Arc::clone(&self.session.state.memory);
        let consumer = memory.register("ai index keyword build", None);
        let _unregister = Unregister {
            memory: Arc::clone(&memory),
            consumer,
        };
        let mut held = Reservation::new(memory, consumer);
        held.grow(BLOCK_BYTES.saturating_mul(2)).await?;
        let mut writer = Writer::new(folder, build, held)?;
        let mut rows = self.postings(column)?.execute_stream().await?;
        while let Some(batch) = rows.next().await {
            writer.write(&batch?).await?;
        }
        writer.finish(column).await
    }

    /// One row per text and word it holds, and one with an empty word and no occurrence per
    /// text, which sorts first and counts it.
    fn postings(&self, column: &str) -> Result<crate::dataframe::DataFrame, KrishivError> {
        let ids: Arc<HashMap<Vec<u8>, i32>> = Arc::new(self.file_ids()?);
        let schema = schema([
            ("term", ArrowType::Utf8View),
            ("file", ArrowType::Int32),
            ("pos", ArrowType::Int64),
            ("tf", ArrowType::Int32),
            ("len", ArrowType::Int32),
        ]);
        let out = Arc::clone(&schema);
        let frame = self.mapped(
            column,
            &[
                ("term", DataType::String),
                ("file", DataType::Integer),
                ("pos", DataType::Long),
                ("tf", DataType::Integer),
                ("len", DataType::Integer),
            ],
            schema,
            Arc::new(move |batch| map(batch, &ids, &out)),
        );
        Ok(frame.order_by([col("term"), col("file"), col("pos")]))
    }
}

fn map(
    batch: &RecordBatch,
    ids: &HashMap<Vec<u8>, i32>,
    out: &SchemaRef,
) -> Result<RecordBatch, KrishivError> {
    let wrong = || internal("an AI index read a batch of another shape".to_owned());
    let [files, positions, column] = batch.columns() else {
        return Err(wrong());
    };
    let (files, column) = (binary(files)?, texts(column)?);
    let positions = positions
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(wrong)?;
    let mut terms = StringViewBuilder::new();
    let (mut file_ids, mut places) = (Vec::new(), Vec::new());
    let (mut counts, mut lengths) = (Vec::new(), Vec::new());
    for (row, text) in column.iter().enumerate() {
        let Some(text) = text else { continue };
        let file = *ids
            .get(files.value(row))
            .ok_or_else(|| internal("a row of a file its table does not list".to_owned()))?;
        let (counted, len) = words::counted(text);
        let len = length(len)?;
        let marker = std::iter::once((String::new(), 0));
        for (word, n) in marker.chain(counted) {
            terms
                .try_append_value(word)
                .map_err(|e| internal(format!("a word of an AI index: {e}")))?;
            file_ids.push(file);
            places.push(positions.value(row));
            counts.push(length(n)?);
            lengths.push(len);
        }
    }
    record(
        out,
        vec![
            Arc::new(terms.finish()),
            Arc::new(Int32Array::from(file_ids)),
            Arc::new(Int64Array::from(places)),
            Arc::new(Int32Array::from(counts)),
            Arc::new(Int32Array::from(lengths)),
        ],
    )
}

/// The word whose postings are being written, and where they start.
struct Term {
    text: String,
    df: i64,
    file: i32,
    group: i32,
    row: i32,
}

/// Rows of a postings file on their way to its writer.
#[derive(Default)]
struct Postings {
    terms: Vec<i32>,
    files: Vec<i32>,
    positions: Vec<i64>,
    counts: Vec<i32>,
    lengths: Vec<i32>,
}

/// Rows of the dictionary on their way to its writer.
#[derive(Default)]
struct Terms {
    ids: Vec<i32>,
    texts: StringViewBuilder,
    dfs: Vec<i64>,
    files: Vec<i32>,
    groups: Vec<i32>,
    rows: Vec<i32>,
    /// Bytes of `texts`.
    bytes: usize,
}

/// A Parquet file being written, one row group in memory.
struct Open {
    writer: ArrowWriter<Vec<u8>>,
    sink: Sink,
    /// Row groups ended so far, and rows of the one being filled.
    groups: i32,
    rows: usize,
}

impl Open {
    fn new(
        folder: &Folder,
        build: &str,
        name: &str,
        schema: &SchemaRef,
        properties: &WriterProperties,
    ) -> Result<Self, KrishivError> {
        Ok(Self {
            writer: ArrowWriter::try_new(Vec::new(), Arc::clone(schema), Some(properties.clone()))
                .map_err(parquet_failed)?,
            sink: Sink::open(folder, build, name)?,
            groups: 0,
            rows: 0,
        })
    }

    async fn end_group(&mut self) -> Result<(), KrishivError> {
        if self.rows > 0 {
            self.writer.flush().map_err(parquet_failed)?;
            let bytes = std::mem::take(self.writer.inner_mut());
            self.sink.write(bytes).await?;
            self.groups += 1;
            self.rows = 0;
        }
        Ok(())
    }

    async fn finish(mut self) -> Result<StoredFile, KrishivError> {
        self.end_group().await?;
        let bytes = self.writer.into_inner().map_err(parquet_failed)?;
        self.sink.write(bytes).await?;
        self.sink.finish().await
    }

    fn uploading(&self) -> usize {
        usize::try_from(self.sink.upload.held_bytes()).unwrap_or(usize::MAX)
    }
}

/// Writes rows sorted by word, file and position.
struct Writer<'a> {
    folder: &'a Folder,
    build: &'a str,
    /// The memory held apart from what the uploads hold.
    base: usize,
    held: Reservation,
    group_rows: usize,
    groups_per_file: i32,
    schema: SchemaRef,
    properties: WriterProperties,
    open: Option<Open>,
    postings: Postings,
    done: Vec<StoredFile>,
    dictionary: Open,
    dictionary_schema: SchemaRef,
    terms: Terms,
    term: Option<Term>,
    /// Words met so far, the open one included.
    met: usize,
    documents: u64,
    tokens: u64,
}

impl<'a> Writer<'a> {
    fn new(folder: &'a Folder, build: &'a str, held: Reservation) -> Result<Self, KrishivError> {
        let dictionary_schema = schema([
            ("term_id", ArrowType::Int32),
            ("term", ArrowType::Utf8View),
            ("df", ArrowType::Int64),
            ("postings_file", ArrowType::Int32),
            ("row_group", ArrowType::Int32),
            ("row", ArrowType::Int32),
        ]);
        let numbers = ["term_id", "df", "postings_file", "row_group", "row"];
        Ok(Self {
            folder,
            build,
            base: held.size(),
            held,
            group_rows: GROUP_ROWS,
            groups_per_file: GROUPS_PER_FILE,
            schema: schema([
                ("term_id", ArrowType::Int32),
                ("file", ArrowType::Int32),
                ("pos", ArrowType::Int64),
                ("tf", ArrowType::Int32),
                ("len", ArrowType::Int32),
            ]),
            properties: properties(&["term_id", "file", "pos", "tf", "len"], None),
            open: None,
            postings: Postings::default(),
            done: Vec::new(),
            dictionary: Open::new(
                folder,
                build,
                "terms",
                &dictionary_schema,
                &properties(&numbers, Some("term")),
            )?,
            dictionary_schema,
            terms: Terms::default(),
            term: None,
            met: 0,
            documents: 0,
            tokens: 0,
        })
    }

    async fn write(&mut self, batch: &RecordBatch) -> Result<(), KrishivError> {
        let wrong = || internal("the words of an AI index have another shape".to_owned());
        let [terms, files, positions, counts, lengths] = batch.columns() else {
            return Err(wrong());
        };
        let terms = texts(terms)?;
        let int = |c: &ArrayRef| c.as_primitive_opt::<Int32Type>().cloned().ok_or_else(wrong);
        let (files, counts, lengths) = (int(files)?, int(counts)?, int(lengths)?);
        let positions = positions
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(wrong)?;
        for row in 0..batch.num_rows() {
            let text = terms.value(row);
            if text.is_empty() {
                self.documents += 1;
                self.tokens += u64::from(lengths.value(row).unsigned_abs());
                continue;
            }
            let (file_index, open) = self.room().await?;
            let (group, at) = (open.groups, length(open.rows)?);
            open.rows += 1;
            if self.term.as_ref().is_none_or(|t| t.text != text) {
                self.end_term().await?;
                self.met += 1;
                self.term = Some(Term {
                    text: text.to_owned(),
                    df: 0,
                    file: file_index,
                    group,
                    row: at,
                });
            }
            let id = length(self.met - 1)?;
            if let Some(term) = &mut self.term {
                term.df += 1;
            }
            self.postings.terms.push(id);
            self.postings.files.push(files.value(row));
            self.postings.positions.push(positions.value(row));
            self.postings.counts.push(counts.value(row));
            self.postings.lengths.push(lengths.value(row));
            if self.postings.terms.len() == PAGE_ROWS {
                self.hand_over()?;
            }
        }
        Ok(())
    }

    /// The postings file with room for a row in its open row group, and its number.
    async fn room(&mut self) -> Result<(i32, &mut Open), KrishivError> {
        if self
            .open
            .as_ref()
            .is_some_and(|o| o.rows >= self.group_rows)
        {
            self.hand_over()?;
            if let Some(open) = &mut self.open {
                open.end_group().await?;
            }
            self.account().await?;
        }
        if self
            .open
            .as_ref()
            .is_some_and(|o| o.groups >= self.groups_per_file)
            && let Some(open) = self.open.take()
        {
            self.done.push(open.finish().await?);
        }
        let file = self.done.len();
        if self.open.is_none() {
            let name = format!("postings-{file}");
            self.open = Some(Open::new(
                self.folder,
                self.build,
                &name,
                &self.schema,
                &self.properties,
            )?);
        }
        let open = self
            .open
            .as_mut()
            .ok_or_else(|| internal("the postings of an AI index have no file".to_owned()))?;
        Ok((length(file)?, open))
    }

    /// Gives the gathered postings to their file's writer.
    fn hand_over(&mut self) -> Result<(), KrishivError> {
        let rows = std::mem::take(&mut self.postings);
        let Some(open) = self.open.as_mut().filter(|_| !rows.terms.is_empty()) else {
            return Ok(());
        };
        let batch = record(
            &self.schema,
            vec![
                Arc::new(Int32Array::from(rows.terms)),
                Arc::new(Int32Array::from(rows.files)),
                Arc::new(Int64Array::from(rows.positions)),
                Arc::new(Int32Array::from(rows.counts)),
                Arc::new(Int32Array::from(rows.lengths)),
            ],
        )?;
        open.writer.write(&batch).map_err(parquet_failed)
    }

    /// Moves the open word, if any, to the dictionary.
    async fn end_term(&mut self) -> Result<(), KrishivError> {
        let Some(term) = self.term.take() else {
            return Ok(());
        };
        self.terms.ids.push(length(self.met - 1)?);
        self.terms
            .texts
            .try_append_value(&term.text)
            .map_err(|e| internal(format!("a word of an AI index: {e}")))?;
        self.terms.dfs.push(term.df);
        self.terms.files.push(term.file);
        self.terms.groups.push(term.group);
        self.terms.rows.push(term.row);
        self.terms.bytes = self.terms.bytes.saturating_add(term.text.len());
        self.dictionary.rows += 1;
        // Words have no length limit, so those not handed to the writer count too.
        let pending = self.dictionary.writer.in_progress_size();
        let full = self.dictionary.rows >= TERM_GROUP_ROWS
            || pending.saturating_add(self.terms.bytes) >= BLOCK_BYTES;
        if full || self.terms.ids.len() == PAGE_ROWS {
            self.hand_over_terms()?;
        }
        if full {
            self.dictionary.end_group().await?;
            self.account().await?;
        }
        Ok(())
    }

    fn hand_over_terms(&mut self) -> Result<(), KrishivError> {
        let mut rows = std::mem::take(&mut self.terms);
        if rows.ids.is_empty() {
            return Ok(());
        }
        let batch = record(
            &self.dictionary_schema,
            vec![
                Arc::new(Int32Array::from(rows.ids)),
                Arc::new(rows.texts.finish()),
                Arc::new(Int64Array::from(rows.dfs)),
                Arc::new(Int32Array::from(rows.files)),
                Arc::new(Int32Array::from(rows.groups)),
                Arc::new(Int32Array::from(rows.rows)),
            ],
        )?;
        self.dictionary.writer.write(&batch).map_err(parquet_failed)
    }

    /// Makes the reservation follow what the uploads hold now.
    async fn account(&mut self) -> Result<(), KrishivError> {
        let want = self
            .base
            .saturating_add(self.dictionary.uploading())
            .saturating_add(self.open.as_ref().map_or(0, Open::uploading));
        let now = self.held.size();
        if want > now {
            self.held.grow(want - now).await?;
        } else {
            self.held.shrink(now - want);
        }
        Ok(())
    }

    async fn finish(mut self, column: &str) -> Result<Keyword, KrishivError> {
        self.end_term().await?;
        self.hand_over()?;
        self.hand_over_terms()?;
        if let Some(open) = self.open.take() {
            self.done.push(open.finish().await?);
        }
        let params = Bm25Params::default();
        Ok(Keyword {
            column: column.to_owned(),
            // The caller knows the ids of the table's columns.
            column_id: column.to_owned(),
            k1: params.k1(),
            b: params.b(),
            tokenizer: words::VERSION,
            documents: self.documents,
            tokens: self.tokens,
            terms: self.dictionary.finish().await?,
            postings: self.done,
        })
    }
}
