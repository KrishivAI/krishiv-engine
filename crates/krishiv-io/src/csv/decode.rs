// SPDX-License-Identifier: Apache-2.0
//! The CSV decoder: lines (or a whole file) into batches, with Spark's
//! header, comment, empty-line and parse-mode rules.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use krishiv_common::error::{KrishivError, MalformedCsvRecord};
use krishiv_kernels::datetime_pattern::Purpose;
use krishiv_types::bad_record::BadRecord;

use super::convert::{Column, Conv, Converter, Kind, Val};
use super::header::FirstRecord;
use super::infer::column_names;
use super::options::{CsvOptions, Mode};
use super::rescue::{DataColumn, Rescue};
use super::tokenizer::{Token, TokenizeError, Tokenizer};
use crate::bad_record::{Kept, keeps_bad, malformed};
use crate::error::{FormatError, FormatResult};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::io::ByteRange;
use crate::request::{ROW_INDEX_COLUMN, ScanRequest};
use crate::text::reader::{LineReader, LineRoom, ReadChunk, WholeReader};
use crate::text::{BATCH_ROWS, Charset, Datetimes, TextMetadata, cast_invalid_input};

/// What one output column is.
enum Out {
    /// The column of malformed records.
    Corrupt,
    /// The rescued data of a record ([`Rescue`]).
    Rescued,
    /// A value of data column `index`: the record's token at that place, or
    /// where [`CsvDecoder::places`] says.
    Data { index: usize, kind: Kind },
    /// `_metadata.row_index`: the record's position among the file's rows.
    RowIndex,
}

enum Source {
    Lines(LineReader),
    Whole {
        reader: WholeReader,
        text: Option<String>,
        pos: usize,
    },
}

/// The next record of a source.
enum Next {
    /// Its raw text and its tokens (or why it has none).
    Record(String, Result<Vec<Token>, TokenizeError>),
    /// A record of a read with no columns, not tokenized.
    Bare,
    NeedData(Range<u64>),
    /// A line is held until memory for its text and tokens is reserved.
    Reserve,
    End,
}

pub(crate) struct CsvDecoder {
    source: Source,
    tok: Tokenizer,
    o: CsvOptions,
    dt: Datetimes,
    outs: Vec<Out>,
    columns: Vec<Column>,
    schema: SchemaRef,
    /// Names of the data columns, for the header check.
    data_names: Vec<String>,
    /// `spark.sql.caseSensitive` (from the request's by-name mapping), for
    /// the header check.
    case_sensitive: bool,
    /// More than the requested columns can be dropped from tokens.
    pruned: bool,
    /// Pruned with no output column (`count()`): as Spark's
    /// `UnivocityParser.parse`, a record is an empty row and is not
    /// tokenized, so no record is malformed.
    bare: bool,
    header_pending: bool,
    /// What the file's first record decides, beyond Spark's header check.
    first: FirstRecord,
    /// The first record is still to be checked against the schema (a read
    /// without a header; with one, the header is).
    first_pending: bool,
    /// Each data column's token, when columns are found by header name.
    places: Option<Vec<Option<usize>>>,
    /// Finds what a record holds that has no place in the schema.
    rescue: Option<Rescue>,
    /// How many values a record of the file has.
    width: usize,
    /// The rows before the split are counted, not only its header read.
    count_prefix: bool,
    /// Reads the lines before a split that starts after byte 0: to count the
    /// rows `_metadata.row_index` continues from, or up to the header when
    /// columns are found by name (only then).
    prefix: Option<LineReader>,
    /// A line of the active line reader (the prefix reader while it lasts)
    /// with its text and tokens, reserved before they are built.
    line_room: LineRoom,
    /// Rows accepted so far in the file, prefix included.
    row_no: i64,
    rows: usize,
    held_text: usize,
    done: bool,
    /// A reader error held back while the rows read before it are returned.
    failed: Option<FormatError>,
    metrics: ScanUnitMetrics,
    kept: Kept,
}

/// Spark's `filterCommentAndEmpty`: lines that are white space only or start
/// with the comment character carry no record.
pub(super) fn skip_line(o: &CsvOptions, line: &str) -> bool {
    line.trim_matches(|c: char| c <= ' ').is_empty()
        || o.syntax.comment.is_some_and(|c| line.starts_with(c))
}

fn malformed_count(raw: &str) -> KrishivError {
    MalformedCsvRecord {
        bad_record: raw.to_owned(),
    }
    .into()
}

/// A malformed record in `FAILFAST` mode or a record that cannot be
/// tokenized: `FAILED_READ_FILE.NO_HINT` caused by the classified error.
fn failed(cause: KrishivError) -> FormatError {
    FormatError::Failed(cause)
}

fn fail_fast(raw: &str, cause: Option<KrishivError>) -> FormatError {
    failed(malformed(raw, cause))
}

impl CsvDecoder {
    pub(crate) fn new(
        m: &Arc<dyn crate::format::FileMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &crate::options::FormatOptions,
    ) -> FormatResult<Self> {
        let m: TextMetadata = crate::text::downcast(m)?;
        let opts = CsvOptions::new(o, false)?;
        let dt = Datetimes::csv(o, Purpose::Parse)?;
        let schema = req.output_schema()?;
        let table = &req.table_schema;
        let settings = o.rescued_data();
        let rescued = |name: &str| settings.is_some_and(|r| r.column() == name);
        // Token positions: the table's columns without the ones the reader fills.
        let data: Vec<&str> = table
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .filter(|n| *n != opts.corrupt_column && !rescued(n))
            .collect();
        let mut outs = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(schema.fields().len());
        for f in schema.fields() {
            columns.push(Column::new(f.data_type())?);
            if f.name() == ROW_INDEX_COLUMN {
                outs.push(Out::RowIndex);
            } else if f.name() == &opts.corrupt_column {
                outs.push(Out::Corrupt);
            } else if rescued(f.name()) {
                outs.push(Out::Rescued);
            } else {
                let index = data
                    .iter()
                    .position(|n| *n == f.name())
                    .ok_or_else(|| crate::error::internal(format!("no column {}", f.name())))?;
                outs.push(Out::Data {
                    index,
                    kind: Kind::of_field(f)?,
                });
            }
        }
        let rescue = settings.map(|settings| {
            let columns = data.iter().enumerate().map(|(at, name)| DataColumn {
                name: (*name).to_owned(),
                kind: table
                    .field_with_name(name)
                    .ok()
                    .and_then(|f| Kind::of_field(f).ok()),
                read: outs
                    .iter()
                    .any(|o| matches!(o, Out::Data { index, .. } if *index == at)),
            });
            Rescue::new(columns.collect(), settings)
        });
        let required = outs
            .iter()
            .filter(|c| matches!(c, Out::Data { .. }))
            .count();
        let pruned = opts.column_pruning && required < data.len();
        // Lines are counted without tokenizing only when nothing is output:
        // a read of `_metadata.row_index` alone still tokenizes each line, so
        // it can fail under FAILFAST or `maxCharsPerColumn` where `count()`
        // does not (Spark has no CSV row index to compare with).
        let bare = pruned && outs.is_empty() && !opts.multi_line;
        let split = units.units.first().map_or(ByteRange::new(0, 0), |u| {
            ByteRange::new(u.bytes.start, u.bytes.end)
        });
        let source = if opts.multi_line {
            Source::Whole {
                reader: WholeReader::new(m.size, split).compressed(m.codec),
                text: None,
                pos: 0,
            }
        } else {
            Source::Lines(
                LineReader::new(m.size, split, true, opts.line_sep.clone()).compressed(m.codec),
            )
        };
        let metrics = ScanUnitMetrics {
            units: units.units.len() as u64,
            ..ScanUnitMetrics::default()
        };
        let case_sensitive = req.names_case_sensitive();
        let first = FirstRecord::new(o, &opts, req, case_sensitive);
        let count_prefix = req.metadata_cols.row_index;
        let read_prefix = count_prefix || (opts.header && first.by_name);
        let prefix = (read_prefix && split.start > 0 && !opts.multi_line).then(|| {
            LineReader::new(
                m.size,
                ByteRange::new(0, split.start),
                true,
                opts.line_sep.clone(),
            )
        });
        Ok(Self {
            tok: Tokenizer::new(opts.syntax.clone()),
            header_pending: opts.header && (split.start == 0 || prefix.is_some()),
            first_pending: !opts.header && split.start == 0 && first.needed(),
            first,
            places: None,
            rescue,
            width: data.len(),
            count_prefix,
            prefix,
            row_no: 0,
            done: units.units.is_empty(),
            failed: None,
            source,
            data_names: data.iter().map(|s| (*s).to_owned()).collect(),
            case_sensitive,
            o: opts,
            dt,
            outs,
            columns,
            schema,
            pruned,
            bare,
            rows: 0,
            held_text: 0,
            line_room: LineRoom::default(),
            metrics,
            kept: Kept::new(keeps_bad(o)),
        })
    }

    fn skip_line(&self, line: &str) -> bool {
        skip_line(&self.o, line)
    }

    fn next(&mut self) -> FormatResult<Next> {
        loop {
            let prefix = &mut self.prefix;
            match &mut self.source {
                Source::Lines(main) => {
                    let bare = self.bare && !self.header_pending && !self.first_pending;
                    match self.line_room.next(prefix.as_mut().unwrap_or(main), |b| {
                        if bare {
                            bare_built(&self.o, b)
                        } else {
                            line_built(&self.o, b, self.width)
                        }
                    })? {
                        None => return Ok(Next::Reserve),
                        Some(ReadChunk::NeedData(range)) => return Ok(Next::NeedData(range)),
                        Some(ReadChunk::End) if prefix.is_some() => {
                            // The rows before the split are counted.
                            *prefix = None;
                            // By name, the header may still be in the split.
                            self.header_pending &= self.first.by_name;
                            continue;
                        }
                        Some(ReadChunk::End) => return Ok(Next::End),
                        Some(ReadChunk::Line(bytes, offset)) => {
                            if bare {
                                if skip_bare(&self.o, &bytes, offset == 0) {
                                    continue;
                                }
                                return Ok(Next::Bare);
                            }
                            let line = line_text(self.o.charset, bytes, offset == 0);
                            if self.skip_line(&line) {
                                continue;
                            }
                            let mut tokens = Vec::with_capacity(self.width);
                            let res = self.tok.record(&line, 0, &mut tokens).map(|_| tokens);
                            return Ok(Next::Record(line, res));
                        }
                    }
                }
                Source::Whole { reader, text, pos } => {
                    if text.is_none() {
                        if let Some(r) = reader.need() {
                            return Ok(Next::NeedData(r));
                        }
                        match reader.take() {
                            Some(bytes) => {
                                let decoded = self.o.charset.decode_csv_file(&bytes);
                                self.tok = self.tok.for_text(&decoded);
                                *text = Some(decoded);
                                *pos = 0;
                            }
                            None => return Ok(Next::End),
                        }
                    }
                    let Some(t) = text.as_deref() else {
                        return Ok(Next::End);
                    };
                    let Some((raw, tokens, end)) =
                        self.tok.next_record(t, *pos, self.o.syntax.comment)
                    else {
                        return Ok(Next::End);
                    };
                    *pos = end;
                    return Ok(Next::Record(raw.to_owned(), tokens));
                }
            }
        }
    }

    /// Checks the header line against the schema (`enforceSchema=false`),
    /// as Spark 4.2's `CSVHeaderChecker`: names compare exactly under
    /// `spark.sql.caseSensitive`, else after lower-casing (Unicode, as
    /// Java's `toLowerCase`). With column pruning only the read columns
    /// are checked, each against the header token at its own position, and
    /// the header's length is not; without it the whole header is.
    fn check_header(&self, tokens: &[Token]) -> FormatResult<()> {
        if self.o.enforce_schema {
            return Ok(());
        }
        let header: Vec<&str> = tokens.iter().map(|t| t.as_deref().unwrap_or("")).collect();
        // (header names, schema names) in the order Spark compares them.
        let (found, wanted): (Vec<&str>, Vec<&str>) = if self.pruned {
            // The read columns in file order, as Spark's required schema.
            let mut read: Vec<usize> = self
                .outs
                .iter()
                .filter_map(|o| match o {
                    Out::Data { index, .. } => Some(*index),
                    _ => None,
                })
                .collect();
            read.sort_unstable();
            read.dedup();
            read.iter()
                .map(|&i| {
                    (
                        header.get(i).copied().unwrap_or(""),
                        self.data_names.get(i).map_or("", String::as_str),
                    )
                })
                .unzip()
        } else {
            if header.len() != self.data_names.len() {
                return Err(FormatError::Corrupt(format!(
                    "Number of column in CSV header is not equal to number of fields in the schema:\n \
                     Header length: {}, schema size: {}",
                    header.len(),
                    self.data_names.len()
                )));
            }
            (header, self.data_names.iter().map(String::as_str).collect())
        };
        let same = |a: &str, b: &str| {
            if self.case_sensitive {
                a == b
            } else {
                a == b || a.to_lowercase() == b.to_lowercase()
            }
        };
        match found.iter().zip(&wanted).find(|(h, s)| !same(h, s)) {
            None => Ok(()),
            Some((h, s)) => Err(FormatError::Corrupt(format!(
                "CSV header does not conform to the schema.\n Header: {}\n Schema: {}\nExpected: {s} but found: {h}",
                found.join(", "),
                wanted.join(", ")
            ))),
        }
    }

    /// One record into the builders.
    fn add(&mut self, raw: &str, tokens: &Result<Vec<Token>, TokenizeError>) -> FormatResult<()> {
        let tokens = match tokens {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(error = ?e, "a CSV record cannot be tokenized");
                return Err(failed(malformed_count(raw)));
            }
        };
        if self.header_pending {
            self.header_pending = false;
            self.first.check(&self.o, tokens, &self.data_names)?;
            if !self.first.by_name {
                return self.check_header(tokens);
            }
            let places = self.first.positions(&self.o, tokens, &self.data_names);
            if let Some(rescue) = &mut self.rescue {
                let names = column_names(&self.o, tokens);
                rescue.set_header(names, &places, |n| self.first.is_other(n));
            }
            self.places = Some(places);
            self.width = tokens.len();
            if !self.count_prefix {
                self.prefix = None;
            }
            return Ok(());
        }
        if std::mem::take(&mut self.first_pending) {
            self.first.check(&self.o, tokens, &self.data_names)?;
        }
        // Values after the last column are rescued, if anything is.
        // With rescued data a short record is malformed whatever the columns
        // read, as its text must not depend on them.
        let short =
            tokens.len() < self.width && (!self.pruned || (self.rescue.is_some() && !self.bare));
        let long = !self.pruned && tokens.len() > self.width && self.rescue.is_none();
        let mut bad = short || long;
        let count_bad = bad;
        let conv = Converter {
            o: &self.o,
            dt: &self.dt,
        };
        // The first failure's cause (Spark's `badRecordException.orElse`),
        // which only `FAILFAST` shows.
        let shown = matches!(self.o.mode, Mode::FailFast);
        let mut cause = (count_bad && shown).then(|| malformed_count(raw));
        // The columns whose value is rescued.
        let mut lost = Vec::new();
        let mut vals = Vec::with_capacity(self.outs.len());
        for out in &self.outs {
            vals.push(match out {
                Out::Corrupt | Out::Rescued => Val::Null,
                Out::RowIndex => Val::I64(self.row_no),
                Out::Data { index, kind } => {
                    let place = match &self.places {
                        Some(p) => p.get(*index).copied().flatten(),
                        None => Some(*index),
                    };
                    let tok = place.and_then(|i| tokens.get(i)).and_then(|t| t.as_deref());
                    match conv.convert(kind, tok) {
                        Ok(v) => v,
                        Err(Conv::Malformed) if self.rescue.is_some() => {
                            lost.push(*index);
                            Val::Null
                        }
                        Err(Conv::Malformed) => {
                            // Only the default grammar's error has a class. A
                            // date has that grammar under `preferDate=false`;
                            // the `yyyy-MM-dd` it has otherwise is a pattern.
                            let target = match kind {
                                Kind::Date if self.dt.default_date() => Some("DATE"),
                                Kind::Timestamp if self.dt.default_timestamp() => Some("TIMESTAMP"),
                                _ => None,
                            };
                            if shown && !bad {
                                cause = target.zip(tok).map(|(t, s)| cast_invalid_input(s, t));
                            }
                            bad = true;
                            Val::Null
                        }
                        Err(Conv::Fatal(e)) => return Err(FormatError::Other(e)),
                    }
                }
            });
        }
        // A malformed record is not rescued: its raw text is in the column of
        // malformed records.
        let at = self.outs.iter().position(|o| matches!(o, Out::Rescued));
        if let (false, None, Some(at), Some(rescue)) = (bad, &self.prefix, at, &self.rescue)
            && let Some(text) = rescue.record(&conv, tokens, &lost)?
            && let Some(v) = vals.get_mut(at)
        {
            *v = Val::Text(text);
        }
        if bad {
            match self.o.mode {
                Mode::DropMalformed => {
                    // A record before the split is the previous split's to count.
                    if self.prefix.is_none() {
                        self.metrics.bad_records += 1;
                        self.kept.text(raw, None, cause)?;
                    }
                    return Ok(());
                }
                Mode::FailFast => {
                    return Err(fail_fast(raw, cause));
                }
                Mode::Permissive => {
                    for (out, v) in self.outs.iter().zip(&mut vals) {
                        if matches!(out, Out::Corrupt) {
                            *v = Val::Text(raw.to_owned());
                        }
                    }
                }
            }
        }
        self.row_no += 1;
        if self.prefix.is_some() {
            // Rows before the split are only counted.
            return Ok(());
        }
        for (col, v) in self.columns.iter_mut().zip(&vals) {
            if let Val::Text(s) = v {
                self.held_text += s.len();
            }
            col.append(v);
        }
        self.rows += 1;
        Ok(())
    }

    fn batch(&mut self) -> FormatResult<RecordBatch> {
        let arrays: Vec<ArrayRef> = self.columns.iter_mut().map(Column::finish).collect();
        let rows = std::mem::take(&mut self.rows);
        self.held_text = 0;
        self.metrics.rows += rows as u64;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| FormatError::Corrupt(e.to_string()))
    }
}

/// [`skip_line`] on a line's bytes when the comment character is ASCII (in
/// UTF-8, ISO-8859-1 and US-ASCII the characters up to a space and an ASCII
/// comment character are those bytes, and no other byte decodes to them);
/// otherwise on its text.
fn skip_bare(o: &CsvOptions, bytes: &[u8], first: bool) -> bool {
    let bytes = if first {
        bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(bytes)
    } else {
        bytes
    };
    match o.syntax.comment {
        Some(c) if !c.is_ascii() => skip_line(o, &o.charset.decode(bytes)),
        comment => {
            bytes.iter().all(|b| *b <= b' ')
                || comment.is_some_and(|c| bytes.first() == Some(&(c as u8)))
        }
    }
}

/// A line Spark's `filterCommentAndEmpty` drops before tokenizing (white
/// space only, or the comment character first), known from its bytes in an
/// ASCII-compatible charset: it needs no token slots. Its first line's byte
/// order mark is not stripped here, so such a line keeps its slots.
pub(super) fn comment_or_blank(o: &CsvOptions, bytes: &[u8]) -> bool {
    o.charset.ascii_compatible() && skip_bare(o, bytes, false)
}

/// What a bare scan builds from a line: nothing, unless [`skip_bare`]
/// decodes it to look for a non-ASCII comment character.
fn bare_built(o: &CsvOptions, bytes: &[u8]) -> usize {
    match o.syntax.comment {
        Some(c) if !c.is_ascii() => o.charset.decoded_len(bytes).saturating_mul(2),
        _ => 0,
    }
}

/// What a line's bytes are built into: its text (none when [`line_text`]
/// takes UTF-8 bytes without a copy) and its tokens: their text (see
/// [`token_text`]) beside their slots, `columns` of them, or twice
/// its [`token_fields`] (never past `maxColumns`) when the line has more
/// fields and the vector grows. A
/// comment or blank line is not tokenized.
pub(super) fn line_built(o: &CsvOptions, bytes: &[u8], columns: usize) -> usize {
    // A valid UTF-8 line is checked once here and is its own text.
    let (copy, text) = if o.charset == Charset::Utf8 && std::str::from_utf8(bytes).is_ok() {
        (0, bytes.len())
    } else {
        let text = o.charset.decoded_len(bytes);
        (text, text)
    };
    let (text, fields) = if comment_or_blank(o, bytes) {
        (0, 0)
    } else {
        (text, token_fields(o, bytes))
    };
    let tokens = fields.min(o.syntax.max_columns);
    let slots = if tokens > columns {
        tokens.saturating_mul(2)
    } else {
        columns
    };
    copy.saturating_add(token_text(o, text, fields))
        .saturating_add(slots.saturating_mul(size_of::<Token>()))
}

/// The most the text of a line's tokens holds, for a line of `text` bytes
/// split into at most `tokens` of them: a value built one character at a
/// time (a quoted value, or a walked one) is in a buffer that grows by
/// doubling, so under twice its length, and at least `String`'s smallest
/// buffer of 8 bytes; an empty quoted value is a copy of `emptyValue`,
/// whatever its length.
pub(super) fn token_text(o: &CsvOptions, text: usize, tokens: usize) -> usize {
    let each = o.syntax.empty_value.len().max(8);
    text.saturating_mul(2)
        .saturating_add(tokens.saturating_mul(each))
}

/// The most field values the tokenizer builds for a line: one more than its
/// separators (counted by the separator's first character, a single byte in
/// the ASCII-compatible charsets lines are read in; else one per decoded
/// byte), and at most one past `maxColumns`: the value that finds the token
/// vector full is built before it is refused, beside the pushed ones.
pub(super) fn token_fields(o: &CsvOptions, bytes: &[u8]) -> usize {
    let seps = match o.syntax.sep.chars().next() {
        Some(c) if c.is_ascii() && o.charset.ascii_compatible() => {
            memchr::memchr_iter(c as u8, bytes).count()
        }
        _ => o.charset.decoded_len(bytes),
    };
    seps.saturating_add(1)
        .min(o.syntax.max_columns.saturating_add(1))
}

/// A line's text: the bytes themselves when they are UTF-8 in a UTF-8 file
/// (no copy), else decoded by `charset`; the first line of a file drops a
/// UTF-8 byte order mark (in a UTF-8 file in place: [`line_built`] reserves
/// no copy of a valid line).
pub(super) fn line_text(charset: Charset, mut bytes: Vec<u8>, first: bool) -> String {
    const BOM: &[u8] = b"\xEF\xBB\xBF";
    if first && bytes.starts_with(BOM) {
        if charset != Charset::Utf8 {
            return charset.decode(&bytes[BOM.len()..]).into_owned();
        }
        bytes.drain(..BOM.len());
    }
    if charset == Charset::Utf8 {
        // Malformed bytes are replaced as Java's decoder does (an encoded
        // surrogate is one U+FFFD, not one per byte).
        return match String::from_utf8(bytes) {
            Ok(s) => s,
            Err(e) => charset.decode(e.as_bytes()).into_owned(),
        };
    }
    charset.decode(&bytes).into_owned()
}

impl Decoder for CsvDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if let Some(e) = self.failed.take() {
            self.done = true;
            return Err(e);
        }
        if self.done {
            return Ok(Step::Done);
        }
        loop {
            let next = match self.next() {
                Ok(next) => next,
                // The rows read before a reader error (a compressed stream
                // that breaks) are returned first, as Spark's scan has handed
                // them on before the error reaches it.
                Err(e) if self.rows > 0 => {
                    self.failed = Some(e);
                    return Ok(Step::Batch(self.batch()?));
                }
                Err(e) => return Err(e),
            };
            match next {
                Next::NeedData(r) => return Ok(Step::NeedData(vec![r])),
                // Nothing to read: the framework reserves the room grown
                // for the held line, then steps again.
                Next::Reserve => return Ok(Step::NeedData(Vec::new())),
                Next::Record(raw, tokens) => {
                    self.add(&raw, &tokens)?;
                    if self.rows >= BATCH_ROWS {
                        return Ok(Step::Batch(self.batch()?));
                    }
                }
                Next::Bare => {
                    self.row_no += 1;
                    if self.prefix.is_none() {
                        self.rows += 1;
                        if self.rows >= BATCH_ROWS {
                            return Ok(Step::Batch(self.batch()?));
                        }
                    }
                }
                Next::End => {
                    self.done = true;
                    return if self.rows > 0 {
                        Ok(Step::Batch(self.batch()?))
                    } else {
                        Ok(Step::Done)
                    };
                }
            }
        }
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        for (range, bytes) in data {
            self.metrics.bytes_pushed += bytes.len() as u64;
            match (&mut self.prefix, &mut self.source) {
                (Some(p), _) => p.push(&range, &bytes)?,
                (None, Source::Lines(r)) => r.push(&range, &bytes)?,
                (None, Source::Whole { reader, .. }) => reader.push(&range, &bytes)?,
            }
        }
        Ok(())
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        match (&self.prefix, &self.source) {
            (Some(p), _) => p.upcoming(max_bytes),
            (None, Source::Lines(r)) => r.upcoming(max_bytes),
            (None, Source::Whole { reader, .. }) => reader.upcoming(max_bytes),
        }
    }

    fn buffered_bytes(&self) -> usize {
        let source = match &self.source {
            // The held line is inside its room (the prefix reader's too:
            // it runs only in line mode).
            Source::Lines(r) => r.buffered_bytes() + self.line_room.room(),
            Source::Whole { reader, text, .. } => {
                reader.buffered_bytes() + text.as_ref().map_or(0, String::capacity)
            }
        };
        source
            + self.prefix.as_ref().map_or(0, LineReader::buffered_bytes)
            + self.held_text
            + self.rows * 8 * self.columns.len()
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }

    fn take_bad_records(&self) -> Vec<BadRecord> {
        self.kept.take()
    }
}
