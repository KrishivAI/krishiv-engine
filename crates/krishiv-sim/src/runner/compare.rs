// SPDX-License-Identifier: Apache-2.0
//! Rows as text, and what two results of a query differ in.

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use krishiv_common::error::KrishivError;
use serde::{Deserialize, Serialize};

use crate::internal;

/// What stands between two cells of a row.
const BETWEEN: &str = " | ";

/// The relative difference two [`Same::Near`] numbers may have.
const NEAR: f64 = 1e-9;

/// When two cells of a column are the same.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Same {
    /// The same text.
    #[default]
    Exact,
    /// Also in another case: any spelling may stand for a group of a
    /// case-insensitive collation.
    AnyCase,
    /// Also 0.0 for -0.0, which are equal as keys.
    AnyZero,
    /// Numbers with a relative difference of up to 1e-9: a floating-point
    /// sum depends on the order it is added up in.
    Near,
    /// The same parts between commas, in any order.
    Elements,
}

/// A `LIMIT` that may keep any of several rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limit {
    /// The most rows it keeps.
    pub rows: u64,
    /// The query without it: the rows it may keep.
    pub all: String,
}

/// How a query's rows are compared. The default is an exact multiset.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compare {
    /// Per column; those missing are [`Same::Exact`].
    #[serde(default)]
    pub columns: Vec<Same>,
    /// The columns the result is ordered by; their cells must come in the
    /// expected order, whatever rows with equal ones do.
    #[serde(default)]
    pub order: Vec<usize>,
    /// The query keeps some of the expected rows.
    #[serde(default)]
    pub limit: Option<Limit>,
}

impl Compare {
    /// The comparison's name in reports, by its loosest part.
    #[must_use]
    pub fn class(&self) -> &'static str {
        if self.limit.is_some() {
            "limit"
        } else if self.columns.contains(&Same::Elements) {
            "elements"
        } else if self.columns.contains(&Same::Near) {
            "near"
        } else {
            "fixed"
        }
    }

    /// The row's cells in the form in which the same ones are equal; the
    /// numbers that only have to be near are apart.
    fn read(&self, row: &str) -> (Vec<String>, Vec<f64>) {
        let mut near = Vec::new();
        let cells = row.split(BETWEEN).enumerate().map(|(i, cell)| {
            match self.columns.get(i).copied().unwrap_or_default() {
                Same::AnyCase => cell.to_lowercase(),
                Same::AnyZero if cell == "-0.0" => "0.0".to_owned(),
                Same::Exact | Same::AnyZero => cell.to_owned(),
                Same::Near => match cell.parse::<f64>() {
                    Ok(v) if v.is_finite() => {
                        near.push(v);
                        "~".to_owned()
                    }
                    _ => cell.to_owned(),
                },
                Same::Elements => {
                    let mut parts: Vec<&str> = cell.split(',').collect();
                    parts.sort_unstable();
                    parts.join(",")
                }
            }
        });
        (cells.collect(), near)
    }

    /// What `got` is wrong in when `want` is right, `None` if in nothing.
    /// With a [`Limit`], `want` are the rows without it.
    pub(crate) fn differ(&self, want: &[String], got: &[String]) -> Option<String> {
        let expected = self.limit.as_ref().map_or(want.len(), |l| {
            want.len()
                .min(usize::try_from(l.rows).unwrap_or(usize::MAX))
        });
        let found = self.differ_as_sets(want, got);
        if found.is_some() || (self.limit.is_some() && got.len() != expected) {
            let what = found.unwrap_or_else(|| "each of them right".to_owned());
            return Some(format!("{} rows instead of {expected}: {what}", got.len()));
        }
        if self.order.is_empty() {
            return None;
        }
        let keys = |row: &String| {
            let (cells, _) = self.read(row);
            let keys: Vec<String> = self
                .order
                .iter()
                .filter_map(|c| cells.get(*c).cloned())
                .collect();
            keys.join(BETWEEN)
        };
        want.iter().zip(got).enumerate().find_map(|(i, (w, g))| {
            let (w, g) = (keys(w), keys(g));
            (w != g).then(|| format!("out of order: row {i} has the keys [{g}] instead of [{w}]"))
        })
    }

    fn differ_as_sets(&self, want: &[String], got: &[String]) -> Option<String> {
        /// The rows of one key: their near numbers, and one as text.
        #[derive(Default)]
        struct Rows<'a> {
            want: Vec<Vec<f64>>,
            got: Vec<Vec<f64>>,
            text: &'a str,
        }
        let mut rows: BTreeMap<String, Rows<'_>> = BTreeMap::new();
        for (side, is_got) in [(want, false), (got, true)] {
            for row in side {
                let (cells, near) = self.read(row);
                let r = rows.entry(cells.join(BETWEEN)).or_default();
                r.text = row;
                if is_got {
                    r.got.push(near);
                } else {
                    r.want.push(near);
                }
            }
        }
        let (mut lost, mut doubled, mut wrong) = (0, 0, 0);
        let mut examples = Vec::new();
        for r in rows.values() {
            let (w, g) = (r.want.len(), r.got.len());
            let mut left = r.want.clone();
            let mut extra = 0;
            for numbers in &r.got {
                match left.iter().position(|l| are_near(l, numbers)) {
                    Some(at) => {
                        left.swap_remove(at);
                    }
                    None if r.want.iter().any(|l| are_near(l, numbers)) => {
                        doubled += 1;
                        extra += 1;
                    }
                    None => {
                        wrong += 1;
                        extra += 1;
                    }
                }
            }
            let missing = if self.limit.is_some() { 0 } else { left.len() };
            lost += missing;
            if (missing > 0 || extra > 0) && examples.len() < 3 {
                examples.push(if w == g {
                    let numbers = r.got.first().zip(r.want.first());
                    format!("[{}] has other numbers: {numbers:?}", r.text)
                } else {
                    format!("[{}] {g} times instead of {w}", r.text)
                });
            }
        }
        (!examples.is_empty()).then(|| {
            format!(
                "{lost} missing, {doubled} too many of a right row, {wrong} wrong; {}",
                examples.join("; ")
            )
        })
    }
}

fn are_near(a: &[f64], b: &[f64]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| (a - b).abs() <= NEAR * a.abs().max(b.abs()))
}

/// Appends a line per row of `batch` to `out`.
pub(crate) fn append_rows(batch: &RecordBatch, out: &mut Vec<String>) -> Result<(), KrishivError> {
    let options = FormatOptions::default().with_null("NULL");
    let columns = batch
        .columns()
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| internal(format!("rows as text: {e}")))?;
    for row in 0..batch.num_rows() {
        let cells: Vec<String> = columns.iter().map(|c| c.value(row).to_string()).collect();
        out.push(cells.join(BETWEEN));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(r: &[&str]) -> Vec<String> {
        r.iter().map(|s| (*s).to_owned()).collect()
    }

    fn by(columns: &[Same]) -> Compare {
        Compare {
            columns: columns.to_vec(),
            ..Compare::default()
        }
    }

    #[test]
    fn rows_compare_as_multisets() {
        let exact = Compare::default();
        assert_eq!(
            exact.differ(&rows(&["b", "a", "a"]), &rows(&["a", "b", "a"])),
            None
        );
        let text = exact
            .differ(&rows(&["a", "b", "b"]), &rows(&["b", "b", "b", "c"]))
            .unwrap();
        assert!(
            text.contains("4 rows instead of 3: 1 missing, 1 too many of a right row, 1 wrong"),
            "{text}"
        );
        assert!(text.contains("[a] 0 times instead of 1"), "{text}");
        assert_eq!(exact.class(), "fixed");
    }

    #[test]
    fn columns_that_may_vary_do_and_no_others() {
        let c = by(&[Same::Exact, Same::AnyCase, Same::AnyZero, Same::Elements]);
        let want = rows(&["x | Abc | 0.0 | 1,2,2"]);
        assert_eq!(c.differ(&want, &rows(&["x | aBC | -0.0 | 2,1,2"])), None);
        for wrong in [
            "X | Abc | 0.0 | 1,2,2",
            "x | Abd | 0.0 | 1,2,2",
            "x | Abc | 0.1 | 1,2,2",
            "x | Abc | 0.0 | 1,2",
        ] {
            assert!(c.differ(&want, &rows(&[wrong])).is_some(), "{wrong}");
        }
        assert_eq!(c.class(), "elements");
    }

    #[test]
    fn near_numbers_match_and_a_doubled_row_still_shows() {
        let c = by(&[Same::Exact, Same::Near]);
        let want = rows(&["a | 1.0", "a | 2.0", "b | NaN", "c | NULL"]);
        let right = ["a | 2.0000000000001", "b | NaN", "a | 1.0", "c | NULL"];
        assert_eq!(c.differ(&want, &rows(&right)), None);
        let text = c.differ(&want, &rows(&["a | 1.0", "a | 1.0", "b | NaN", "c | NULL"]));
        let text = text.unwrap();
        assert!(text.contains("1 missing, 1 too many"), "{text}");
        assert!(
            c.differ(&want, &rows(&["a | 1.0", "a | 2.1", "b | NaN", "c | NULL"]))
                .is_some()
        );
        assert!(
            c.differ(&want, &rows(&["a | 1.0", "a | 2.0", "b | 1.0", "c | NULL"]))
                .is_some()
        );
    }

    #[test]
    fn a_limit_keeps_some_of_the_rows_and_an_order_holds() {
        let mut c = Compare {
            order: vec![0],
            limit: Some(Limit {
                rows: 2,
                all: String::new(),
            }),
            ..Compare::default()
        };
        let want = rows(&["1 | a", "2 | b", "2 | c", "3 | d"]);
        for right in [["1 | a", "2 | b"], ["1 | a", "2 | c"]] {
            assert_eq!(c.differ(&want, &rows(&right)), None);
        }
        for wrong in [
            &["1 | a"][..],
            &["1 | a", "1 | a"],
            &["1 | a", "3 | d"],
            &["2 | b", "1 | a"],
            &["1 | a", "2 | x"],
            &["1 | a", "2 | b", "2 | c"],
        ] {
            assert!(c.differ(&want, &rows(wrong)).is_some(), "{wrong:?}");
        }
        c.limit = None;
        assert_eq!(
            c.differ(&want, &rows(&["1 | a", "2 | c", "2 | b", "3 | d"])),
            None
        );
    }
}
