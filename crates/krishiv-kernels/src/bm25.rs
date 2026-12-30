// SPDX-License-Identifier: Apache-2.0
//! The Okapi BM25 score of a text match, shared by every full-text index of
//! the engine.
//!
//! For a query term found `tf` times in a document of `dl` tokens, in a
//! collection of `n` documents of `avgdl` tokens on average, `df` of which
//! hold the term:
//!
//! ```text
//! idf   = ln(1 + (n - df + 0.5) / (df + 0.5))
//! score = idf * (k1 + 1) * tf / (tf + k1 * (1 - b + b * dl / avgdl))
//! ```
//!
//! The `1 +` inside the logarithm keeps the score of a term that most
//! documents hold above zero; the textbook form goes negative there. A
//! document's score is the sum over the query's terms.
//!
//! The functions know nothing of an index or of NULLs. They are defined for
//! every input: counts that contradict each other (a stale statistic, say)
//! give a finite score, never a NaN, as long as `k1` and `b` are valid.

/// The shortest average length that counts as one. A real average is at least
/// one token over the document count, far above this; below it the length part
/// could overflow.
const MIN_AVG_DOC_LEN: f64 = 1e-100;

/// The two BM25 constants, checked once so that scoring cannot fail.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bm25Params {
    k1: f64,
    b: f64,
}

impl Bm25Params {
    /// `k1` is how slowly repeated occurrences stop counting (not negative,
    /// at most `f32::MAX`, so that no score overflows); `b` is how much a long
    /// document is held back (0 to 1). `None` when either is out of range.
    #[must_use]
    pub fn new(k1: f64, b: f64) -> Option<Self> {
        let valid = (0.0..=f64::from(f32::MAX)).contains(&k1) && (0.0..=1.0).contains(&b);
        valid.then_some(Self { k1, b })
    }

    /// The `k1` constant.
    #[must_use]
    pub fn k1(self) -> f64 {
        self.k1
    }

    /// The `b` constant.
    #[must_use]
    pub fn b(self) -> f64 {
        self.b
    }
}

impl Default for Bm25Params {
    /// The usual `k1 = 1.2`, `b = 0.75`.
    fn default() -> Self {
        Self { k1: 1.2, b: 0.75 }
    }
}

/// How much a term says about a document: high for a rare term, near zero for
/// one that every document holds. Never negative; a `doc_freq` above
/// `doc_count` counts as `doc_count`.
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    reason = "document counts above 2^53 do not occur, and the score is an estimate"
)]
pub fn idf(doc_freq: u64, doc_count: u64) -> f64 {
    let without = doc_count.saturating_sub(doc_freq) as f64;
    let with = doc_freq.min(doc_count) as f64;
    ((without + 0.5) / (with + 0.5)).ln_1p()
}

/// One query term over one collection: what does not change from document to
/// document, computed once.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bm25Term {
    /// `idf * (k1 + 1)`.
    weight: f64,
    /// `k1 * (1 - b)`.
    norm_base: f64,
    /// `k1 * b / avgdl`, or 0 without a usable average.
    norm_per_token: f64,
}

impl Bm25Term {
    /// A term held by `doc_freq` of `doc_count` documents that average
    /// `avg_doc_len` tokens. An average that is not a positive number (an
    /// empty collection) switches the length part off.
    #[must_use]
    pub fn new(params: Bm25Params, doc_freq: u64, doc_count: u64, avg_doc_len: f64) -> Self {
        let Bm25Params { k1, b } = params;
        let weight = idf(doc_freq, doc_count) * (k1 + 1.0);
        if avg_doc_len.is_finite() && avg_doc_len >= MIN_AVG_DOC_LEN {
            Self {
                weight,
                norm_base: k1 * (1.0 - b),
                norm_per_token: k1 * b / avg_doc_len,
            }
        } else {
            Self {
                weight,
                norm_base: k1,
                norm_per_token: 0.0,
            }
        }
    }

    /// The term's share of the score of a document of `doc_len` tokens that
    /// holds it `term_freq` times: 0 when it does not hold it.
    #[must_use]
    pub fn score(self, term_freq: u32, doc_len: u32) -> f64 {
        if term_freq == 0 {
            return 0.0;
        }
        let tf = f64::from(term_freq);
        let norm = self.norm_base + self.norm_per_token * f64::from(doc_len);
        self.weight * (tf / (tf + norm))
    }

    /// A score that no document can exceed for this term, whatever its length
    /// and term frequency: what a top-k search skips a term's documents by.
    #[must_use]
    pub fn max_score(self) -> f64 {
        self.weight
    }
}

/// The score of one term in one document. A loop over documents builds a
/// [`Bm25Term`] once instead.
#[must_use]
pub fn bm25(
    params: Bm25Params,
    term_freq: u32,
    doc_freq: u64,
    doc_len: u32,
    avg_doc_len: f64,
    doc_count: u64,
) -> f64 {
    Bm25Term::new(params, doc_freq, doc_count, avg_doc_len).score(term_freq, doc_len)
}

/// The average length of `documents` texts of `all` words together, 0 for no texts.
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    reason = "word counts above 2^53 do not occur, and the score is an estimate"
)]
pub fn average_len(all: u64, documents: u64) -> f64 {
    if documents == 0 {
        0.0
    } else {
        all as f64 / documents as f64
    }
}

/// The score of a text from `counts`, its length and then how often it has the word of each of
/// `terms`; `Some(None)` when it has none of the words. `None` when `counts` does not
/// fit `terms`.
#[must_use]
pub fn score_counts(counts: &[i64], terms: &[Bm25Term]) -> Option<Option<f64>> {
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

    fn close(got: f64, want: f64) {
        assert!((got - want).abs() < 1e-12, "got {got}, want {want}");
    }

    #[test]
    fn matches_the_formula_worked_by_hand() {
        // n = 10, df = 2: idf = ln(1 + 8.5 / 2.5) = ln(4.4).
        close(idf(2, 10), 4.4_f64.ln());
        // An average document: the length part is 1, so tf = 3 gives
        // ln(4.4) * 2.2 * 3 / (3 + 1.2).
        let p = Bm25Params::default();
        close(bm25(p, 3, 2, 100, 100.0, 10), 4.4_f64.ln() * 6.6 / 4.2);
        // Twice the average: 1.2 * (0.25 + 0.75 * 2) = 2.1.
        close(bm25(p, 3, 2, 200, 100.0, 10), 4.4_f64.ln() * 6.6 / 5.1);
    }

    #[test]
    fn rejects_constants_out_of_range() {
        for (k1, b) in [
            (-0.1, 0.5),
            (f64::NAN, 0.5),
            (f64::INFINITY, 0.5),
            (f64::MAX, 0.5),
            (1.2, -0.1),
            (1.2, 1.1),
            (1.2, f64::NAN),
        ] {
            assert_eq!(Bm25Params::new(k1, b), None, "k1 = {k1}, b = {b}");
        }
        assert_eq!(Bm25Params::new(1.2, 0.75), Some(Bm25Params::default()));
    }

    #[test]
    fn orders_documents_as_a_reader_expects() {
        let t = Bm25Term::new(Bm25Params::default(), 5, 1_000, 50.0);
        assert!(t.score(2, 50) > t.score(1, 50), "more occurrences");
        assert!(t.score(1, 20) > t.score(1, 200), "shorter document");
        let rare = Bm25Term::new(Bm25Params::default(), 1, 1_000, 50.0);
        assert!(rare.score(1, 50) > t.score(1, 50), "rarer term");
        assert_eq!(t.score(0, 50), 0.0);
        assert!(t.score(u32::MAX, 1) <= t.max_score());
    }

    #[test]
    fn b_zero_ignores_length_and_k1_zero_ignores_frequency() {
        let no_length = Bm25Term::new(Bm25Params::new(1.2, 0.0).unwrap(), 5, 100, 50.0);
        assert_eq!(no_length.score(2, 1), no_length.score(2, 9_999));
        let no_freq = Bm25Term::new(Bm25Params::new(0.0, 0.75).unwrap(), 5, 100, 50.0);
        assert_eq!(no_freq.score(1, 50), no_freq.score(40, 50));
    }

    #[test]
    fn stays_finite_and_not_negative_on_odd_statistics() {
        let params = [
            Bm25Params::default(),
            Bm25Params::new(0.0, 0.0).unwrap(),
            Bm25Params::new(0.0, 1.0).unwrap(),
            Bm25Params::new(1.2, 1.0).unwrap(),
            Bm25Params::new(f64::from(f32::MAX), 1.0).unwrap(),
        ];
        for p in params {
            for (df, n) in [
                (0, 0),
                (0, 10),
                (10, 10),
                (11, 10),
                (u64::MAX, 1),
                (1, u64::MAX),
            ] {
                for avg in [
                    0.0,
                    -1.0,
                    f64::NAN,
                    f64::INFINITY,
                    f64::MIN_POSITIVE,
                    1e-100,
                    0.5,
                    1e9,
                ] {
                    for (tf, dl) in [(0, 0), (1, 0), (7, 3), (u32::MAX, u32::MAX)] {
                        let s = bm25(p, tf, df, dl, avg, n);
                        assert!(
                            s.is_finite() && s >= 0.0,
                            "{p:?} {tf} {df} {dl} {avg} {n}: {s}"
                        );
                    }
                }
            }
        }
    }
}
