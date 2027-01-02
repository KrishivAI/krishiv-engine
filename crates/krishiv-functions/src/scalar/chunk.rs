// SPDX-License-Identifier: Apache-2.0
//! `chunk_text(text, max_chars[, overlap[, separators]])`: a text as an array of chunks of at most
//! `max_chars` characters, for embedding and retrieval. Krishiv's own function; Spark has none.
//!
//! The text is cut at the first separator of the list it contains, and the pieces are packed into
//! chunks. A piece longer than `max_chars` is cut again at the separators after that one, and between
//! any two characters once none is left. The guarantees:
//!
//! - A chunk is a slice of the text, has at most `max_chars` characters (Unicode code points, as
//!   `length` counts them), and neither starts nor ends with white space.
//! - Every character of the text except white space is in at least one chunk. A separator that starts
//!   with white space (`"\n## "`) opens the piece after it; any other (`". "`) closes the piece before it.
//! - A chunk repeats at most `overlap` characters of the one before it, in whole pieces, so it may
//!   repeat fewer. Nothing is repeated across a piece that had to be cut again.
//!
//! The chunks are views into the column of texts, so overlapping chunks take no memory of their own
//! beyond a view each.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::builder::{ListBuilder, StringViewBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_schema::{DataType, Field};
use krishiv_common::error::{KrishivError, KrishivInvalidChunkSize};

use super::args::{Inputs, Prim, internal, is_string, to_utf8};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &["chunk_text"];

/// The separators of a call that names none: paragraphs, lines, words.
const DEFAULT_SEPARATORS: [&str; 3] = ["\n\n", "\n", " "];

/// Binds `chunk_text`.
pub(super) fn bind(name: &str, args: &[BindArg], _opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let separators = |t: &DataType| matches!(t, DataType::List(f) if is_string(f.data_type()));
    let types: Vec<DataType> = args.iter().map(BindArg::data_type).collect();
    let bound = match types.as_slice() {
        [text, DataType::Int32] | [text, DataType::Int32, DataType::Int32] => is_string(text),
        [text, DataType::Int32, DataType::Int32, list] => is_string(text) && separators(list),
        _ => false,
    };
    if !bound {
        return Some((listed, Err(bad_types(listed, args))));
    }
    Some((listed, Ok(Binding::new(DataType::List(item()), chunk_text))))
}

/// The list's item field, as `split` has it.
fn item() -> Arc<Field> {
    Arc::new(Field::new("element", DataType::Utf8View, true))
}

/// The separators argument: one list per row, or one for all rows.
struct Separators {
    lists: ArrayRef,
    values: StringArray,
    literal: bool,
}

impl Separators {
    fn new(x: &Inputs<'_>) -> Result<Self, KrishivError> {
        let (lists, literal) = x.operand(3)?;
        let list = lists
            .as_list_opt::<i32>()
            .ok_or_else(|| internal("chunk_text: the separators are not a list".to_owned()))?;
        let values = to_utf8(list.values().as_ref())?;
        Ok(Self {
            lists,
            values,
            literal,
        })
    }

    /// The separators of `row` (a NULL item is skipped); `None` for a NULL list.
    fn at(&self, row: usize) -> Option<Vec<&str>> {
        let list = self.lists.as_list::<i32>();
        let row = if self.literal { 0 } else { row };
        if list.is_null(row) {
            return None;
        }
        let offsets = list.value_offsets();
        let range = usize::try_from(offsets[row]).ok()?..usize::try_from(offsets[row + 1]).ok()?;
        Some(
            range
                .filter(|&i| self.values.is_valid(i))
                .map(|i| self.values.value(i))
                .collect(),
        )
    }
}

/// `chunk_text` over a batch; a NULL argument makes the row NULL.
fn chunk_text(x: &Inputs<'_>) -> Result<ArrayRef, KrishivError> {
    let texts = x.strings(0)?;
    let sizes = x.int(1)?;
    let overlaps = if x.arity() > 2 {
        x.int(2)?
    } else {
        Prim::Scalar(Some(0))
    };
    let separators = (x.arity() > 3).then(|| Separators::new(x)).transpose()?;
    let at = |v: &Prim<_>, row: usize| match v {
        Prim::Array(a) => a.is_valid(row).then(|| a.value(row)),
        Prim::Scalar(v) => *v,
    };
    // A literal list is read once, a column of lists per row.
    let fixed = match &separators {
        None => Some(DEFAULT_SEPARATORS.to_vec()),
        Some(s) if s.literal => s.at(0),
        Some(_) => None,
    };
    let per_row = separators.as_ref().filter(|s| !s.literal);

    let mut builder = ListBuilder::new(StringViewBuilder::new()).with_field(item());
    let block = builder.values().append_block(texts.values().clone());
    let mut chunks = Vec::new();
    for row in 0..x.rows() {
        let own = per_row.and_then(|s| s.at(row));
        let (true, Some(size), Some(overlap), Some(list)) = (
            texts.is_valid(row),
            at(&sizes, row),
            at(&overlaps, row),
            own.as_ref().or(fixed.as_ref()),
        ) else {
            builder.append(false);
            continue;
        };
        let limits = Limits::new(size, overlap)?;
        chunks.clear();
        cut(texts.value(row), limits, list, &mut chunks);
        let base = usize::try_from(texts.value_offsets()[row]).map_err(position)?;
        for &(start, end) in &chunks {
            let offset = u32::try_from(base + start).map_err(position)?;
            let length = u32::try_from(end - start).map_err(position)?;
            builder
                .values()
                .try_append_view(block, offset, length)
                .map_err(|e| internal(format!("chunk_text: {e}")))?;
        }
        builder.append(true);
    }
    Ok(Arc::new(builder.finish()) as ArrayRef)
}

fn position(e: std::num::TryFromIntError) -> KrishivError {
    internal(format!("chunk_text: a position in the text: {e}"))
}

/// The checked `max_chars` and `overlap`: `overlap < size`.
#[derive(Clone, Copy)]
struct Limits {
    size: usize,
    overlap: usize,
}

impl Limits {
    fn new(size: i32, overlap: i32) -> Result<Self, KrishivError> {
        match (usize::try_from(size), usize::try_from(overlap)) {
            (Ok(size), Ok(overlap)) if overlap < size => Ok(Self { size, overlap }),
            _ => Err(KrishivInvalidChunkSize {
                function_name: "`chunk_text`".to_owned(),
                max_chars: size.to_string(),
                overlap: overlap.to_string(),
            }
            .into()),
        }
    }
}

/// A slice of the text: its byte range, and the same range in characters.
#[derive(Clone, Copy)]
struct Piece {
    start: usize,
    end: usize,
    first: usize,
    last: usize,
}

impl Piece {
    fn chars(self) -> usize {
        self.last - self.first
    }
}

/// The chunks of one text, as byte ranges in order.
struct Chunks<'a> {
    text: &'a str,
    out: &'a mut Vec<(usize, usize)>,
}

impl Chunks<'_> {
    /// Adds `start..end` without the white space around it, unless the chunk before it holds all of it.
    fn push(&mut self, start: usize, end: usize) {
        let slice = &self.text[start..end];
        let start = end - slice.trim_start().len();
        let end = start + self.text[start..end].trim_end().len();
        if start < end && self.out.last().is_none_or(|&(_, last)| last < end) {
            self.out.push((start, end));
        }
    }

    /// Adds the pieces of `run` as one chunk.
    fn push_run(&mut self, run: &VecDeque<Piece>) {
        if let (Some(a), Some(b)) = (run.front(), run.back()) {
            self.push(a.start, b.end);
        }
    }

    /// Cuts `piece` between characters: windows of `size` characters, each `overlap` into the last.
    fn windows(&mut self, piece: Piece, limits: Limits) {
        let text = self.text;
        let bounds = |from: usize| {
            text[from..piece.end]
                .char_indices()
                .map(move |(i, _)| from + i)
                .chain(std::iter::once(piece.end))
        };
        let step = limits.size - limits.overlap;
        let starts = bounds(piece.start).step_by(step);
        let mut ends = bounds(piece.start).skip(limits.size).step_by(step);
        for start in starts {
            let end = ends.next().unwrap_or(piece.end);
            self.push(start, end);
            if end == piece.end {
                break;
            }
        }
    }
}

/// Cuts `text` into `out`. The slices still to cut are on a stack of their own, so a long list of
/// separators cannot exhaust the thread's.
fn cut(text: &str, limits: Limits, separators: &[&str], out: &mut Vec<(usize, usize)>) {
    let mut chunks = Chunks { text, out };
    let whole = Piece {
        start: 0,
        end: text.len(),
        first: 0,
        last: text.chars().count(),
    };
    let mut todo = vec![(whole, 0)];
    let mut run: VecDeque<Piece> = VecDeque::new();
    'slices: while let Some((slice, from)) = todo.pop() {
        if slice.chars() <= limits.size {
            chunks.push(slice.start, slice.end);
            continue;
        }
        let held = &text[slice.start..slice.end];
        let found = separators[from..]
            .iter()
            .position(|s| held.contains(s))
            .map(|i| from + i);
        let Some((index, separator)) = found
            .map(|i| (i, separators[i]))
            .filter(|(_, s)| !s.is_empty())
        else {
            chunks.windows(slice, limits);
            continue;
        };
        run.clear();
        let mut pieces = Pieces::new(text, slice, separator);
        while let Some(piece) = pieces.next() {
            let reach = |run: &VecDeque<Piece>| run.front().map_or(0, |a| piece.last - a.first);
            if piece.chars() > limits.size {
                chunks.push_run(&run);
                todo.push((pieces.rest, index));
                todo.push((piece, index + 1));
                continue 'slices;
            }
            if reach(&run) > limits.size {
                chunks.push_run(&run);
                let end = run.back().map_or(0, |b| b.last);
                while run
                    .front()
                    .is_some_and(|a| end - a.first > limits.overlap || reach(&run) > limits.size)
                {
                    run.pop_front();
                }
            }
            run.push_back(piece);
        }
        chunks.push_run(&run);
    }
}

/// The pieces of a slice between the matches of a separator, without the empty ones.
struct Pieces<'a> {
    text: &'a str,
    separator: &'a str,
    /// Bytes of the separator that end the piece before it, and where the next piece starts in it.
    closes: usize,
    opens: usize,
    /// What is not cut yet; it starts where the next piece does.
    rest: Piece,
    /// Bytes at the start of `rest` that belong to the last match.
    matched: usize,
}

impl<'a> Pieces<'a> {
    fn new(text: &'a str, slice: Piece, separator: &'a str) -> Self {
        let space = separator.len() - separator.trim_start().len();
        let (closes, opens) = if space > 0 {
            (0, space)
        } else {
            (separator.trim_end().len(), separator.len())
        };
        Self {
            text,
            separator,
            closes,
            opens,
            rest: slice,
            matched: 0,
        }
    }
}

impl Iterator for Pieces<'_> {
    type Item = Piece;

    fn next(&mut self) -> Option<Piece> {
        while self.rest.start < self.rest.end {
            let Piece {
                start, end, first, ..
            } = self.rest;
            let from = start + self.matched;
            let Some(at) = self.text[from..end].find(self.separator).map(|i| from + i) else {
                let last = self.rest;
                self.rest.start = end;
                self.rest.first = last.last;
                return Some(last);
            };
            let (stop, next) = (at + self.closes, at + self.opens);
            let piece = Piece {
                start,
                end: stop,
                first,
                last: first + self.text[start..stop].chars().count(),
            };
            self.rest.start = next;
            self.rest.first = piece.last + self.text[stop..next].chars().count();
            self.matched = self.separator.len() - self.opens;
            if piece.start < piece.end {
                return Some(piece);
            }
        }
        None
    }
}
