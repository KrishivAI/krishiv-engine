// SPDX-License-Identifier: Apache-2.0
//! The internal functions of `ai_search`'s keyword part:
//!
//! - `__ai_search_counts(text, words)`: `[len, tf1, .., tfn]`, the number of words in `text` and how
//!   often it has each of `words`; NULL for a NULL text. The text is cut by
//!   [`krishiv_kernels::words`], as a keyword index cuts it.
//! - `__ai_search_score(counts, stats, k1, b)`: the BM25 score of a text with these counts, where
//!   `stats` is `[documents, words in all, df1, .., dfn]`; NULL when the text has none of the words.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Float64Builder, Int64Builder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, Int64Array, ListArray};
use arrow_schema::{DataType, Field};
use krishiv_common::error::KrishivError;
use krishiv_kernels::bm25::{Bm25Params, Bm25Term};
use krishiv_kernels::words;

use super::args::{Inputs, internal, is_string, to_utf8};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &["__ai_search_counts", "__ai_search_score"];

fn list_of(t: &DataType, element: impl Fn(&DataType) -> bool) -> bool {
    matches!(t, DataType::List(f) if element(f.data_type()))
}

/// Binds the function `name` to `args`.
pub(super) fn bind(name: &str, args: &[BindArg], _: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let types: Vec<DataType> = args.iter().map(BindArg::data_type).collect();
    let longs = |t: &DataType| list_of(t, |e| *e == DataType::Int64);
    let binding = match (listed, types.as_slice()) {
        ("__ai_search_counts", [text, wanted]) if is_string(text) && list_of(wanted, is_string) => {
            let item = Arc::new(Field::new("element", DataType::Int64, false));
            Binding::new(DataType::List(Arc::clone(&item)), move |x: &Inputs<'_>| {
                counts(x, &item)
            })
        }
        ("__ai_search_score", [counts, stats, DataType::Float64, DataType::Float64])
            if longs(counts) && longs(stats) =>
        {
            Binding::new(DataType::Float64, scores)
        }
        _ => return Some((listed, Err(bad_types(listed, args)))),
    };
    Some((listed, Ok(binding)))
}

/// The one row every row reads: the words, the statistics and the parameters of a search are
/// constants of the query, which arrive as a literal or as a column that repeats one value.
fn constant(x: &Inputs<'_>, i: usize) -> Result<ArrayRef, KrishivError> {
    let (a, literal) = x.operand(i)?;
    if literal || a.is_empty() {
        return Ok(a);
    }
    Ok(a.slice(0, 1))
}

fn counts(x: &Inputs<'_>, item: &Arc<Field>) -> Result<ArrayRef, KrishivError> {
    let mut out = ListBuilder::new(Int64Builder::new()).with_field(Arc::clone(item));
    if x.rows() == 0 {
        return Ok(Arc::new(out.finish()));
    }
    let texts = x.strings(0)?;
    let wanted = constant(x, 1)?;
    let wanted = wanted.as_list::<i32>();
    if wanted.is_null(0) {
        return Err(internal("a keyword search without words".to_owned()));
    }
    let wanted = to_utf8(wanted.value(0).as_ref())?;
    let place: HashMap<&str, usize> = wanted
        .iter()
        .enumerate()
        .filter_map(|(i, w)| Some((w?, i)))
        .collect();
    let mut found = vec![0_i64; wanted.len()];
    for text in &texts {
        let Some(text) = text else {
            out.append(false);
            continue;
        };
        found.fill(0);
        let mut len = 0_i64;
        for word in words::words(text) {
            len += 1;
            if let Some(n) = place.get(word.as_str()).and_then(|&i| found.get_mut(i)) {
                *n += 1;
            }
        }
        out.values().append_value(len);
        out.values().append_slice(&found);
        out.append(true);
    }
    Ok(Arc::new(out.finish()))
}

/// The values of row `i`, `None` when it is NULL.
fn longs(lists: &ListArray, i: usize) -> Option<Int64Array> {
    lists
        .is_valid(i)
        .then(|| lists.value(i).as_primitive::<Int64Type>().clone())
}

fn scores(x: &Inputs<'_>) -> Result<ArrayRef, KrishivError> {
    let mut out = Float64Builder::with_capacity(x.rows());
    if x.rows() == 0 {
        return Ok(Arc::new(out.finish()));
    }
    let malformed = || internal("a keyword search with malformed statistics".to_owned());
    let stats = longs(constant(x, 1)?.as_list::<i32>(), 0).ok_or_else(malformed)?;
    let (k1, b) = (constant(x, 2)?, constant(x, 3)?);
    let params = Bm25Params::new(
        k1.as_primitive::<Float64Type>().value(0),
        b.as_primitive::<Float64Type>().value(0),
    )
    .ok_or_else(malformed)?;
    let stats = stats
        .iter()
        .map(|n| n.and_then(|n| u64::try_from(n).ok()))
        .collect::<Option<Vec<u64>>>()
        .ok_or_else(malformed)?;
    let [documents, all, held @ ..] = stats.as_slice() else {
        return Err(malformed());
    };
    let terms: Vec<Bm25Term> = held
        .iter()
        .map(|&df| Bm25Term::new(params, df, *documents, average(*all, *documents)))
        .collect();
    let (counts, repeated) = x.operand(0)?;
    let counts = counts.as_list::<i32>();
    for row in 0..x.rows() {
        let row = if repeated { 0 } else { row };
        let score = match longs(counts, row) {
            Some(counts) => score(counts.values(), &terms).ok_or_else(malformed)?,
            None => None,
        };
        out.append_option(score);
    }
    Ok(Arc::new(out.finish()))
}

#[expect(
    clippy::cast_precision_loss,
    reason = "word counts above 2^53 do not occur, and the score is an estimate"
)]
fn average(all: u64, documents: u64) -> f64 {
    if documents == 0 {
        0.0
    } else {
        all as f64 / documents as f64
    }
}

/// The score of a text, `Some(None)` when it has none of the words. `None` when `counts` does not
/// fit `terms`.
fn score(counts: &[i64], terms: &[Bm25Term]) -> Option<Option<f64>> {
    let (len, found) = counts.split_first()?;
    if found.len() != terms.len() {
        return None;
    }
    let small = |n: i64| u32::try_from(n).unwrap_or(u32::MAX);
    let len = small(*len);
    let mut total = None;
    for (&n, term) in found.iter().zip(terms) {
        if n > 0 {
            *total.get_or_insert(0.0) += term.score(small(n), len);
        }
    }
    Some(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terms(stats: &[(u64, u64, f64)]) -> Vec<Bm25Term> {
        stats
            .iter()
            .map(|&(df, n, avg)| Bm25Term::new(Bm25Params::default(), df, n, avg))
            .collect()
    }

    #[test]
    fn a_text_with_none_of_the_words_has_no_score() {
        let t = terms(&[(1, 3, 2.0), (0, 3, 2.0)]);
        assert_eq!(score(&[4, 0, 0], &t), Some(None));
        // An empty text has no words at all.
        assert_eq!(score(&[0, 0, 0], &t), Some(None));
    }

    #[test]
    fn a_word_in_every_text_still_scores() {
        let t = terms(&[(3, 3, 2.0)]);
        assert!(score(&[2, 1], &t).unwrap().unwrap() > 0.0);
    }

    #[test]
    fn the_score_is_the_sum_over_the_words_found() {
        let t = terms(&[(1, 3, 2.0), (2, 3, 2.0), (1, 3, 2.0)]);
        let got = score(&[5, 2, 0, 1], &t).unwrap().unwrap();
        assert_eq!(got, t[0].score(2, 5) + t[2].score(1, 5));
    }

    #[test]
    fn counts_that_do_not_fit_the_words_are_refused() {
        let t = terms(&[(1, 3, 2.0)]);
        assert_eq!(score(&[], &t), None);
        assert_eq!(score(&[1, 1, 1], &t), None);
    }

    #[test]
    fn an_empty_table_has_no_average() {
        assert_eq!(average(0, 0), 0.0);
        assert_eq!(average(6, 4), 1.5);
    }
}
