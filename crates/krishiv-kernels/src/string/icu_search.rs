// SPDX-License-Identifier: Apache-2.0
//! `replace` and `translate` over the ICU collations (design `0.4-icu-collation-search.md`).
//!
//! Spark searches with ICU4J's `StringSearch`, which compares collation elements. ICU4X does not
//! show its elements, so a match here is a run of whole *units* whose sort key is the pattern's.
//! A unit is a string the locale sorts as one (Czech `ch`, [`TABLE`]) or one character; it is
//! *ignorable* when it adds nothing to a key (U+00AD). The rules were checked against ICU4J 78.3
//! and Spark 4.2.1 (`tests/fixtures/spark-4.2.1/icu-search.jsonl`):
//!
//! - a match starts on a grapheme boundary, at a unit that is not ignorable, never inside a unit;
//! - it is the shortest such run; an ignorable pattern matches nothing;
//! - it ends as `StringSearch.search` ends one ([`Text::end`]).
//!
//! Thai is refused by the analyzer: ICU4J's own answers there follow none of this.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use arrow_array::types::Int32Type;
use arrow_array::{GenericStringArray, OffsetSizeTrait};
use icu_collator::CollatorBorrowed;
use icu_normalizer::DecomposingNormalizerBorrowed;
use icu_normalizer::properties::CanonicalCombiningClassMapBorrowed;
use krishiv_types::{Collation, CollationFamily};
use unicode_segmentation::UnicodeSegmentation;

use super::chars::{reserve_str, str_rows};
use super::collation_key::icu_collator;
use super::{Slot, StrOperand, int_at};
use crate::error::KernelError;
use crate::ops::Operand;

/// The strings each locale sorts as one unit, generated from ICU4J.
const TABLE: &str = include_str!("icu_contractions.txt");

/// The locales' units of several characters, by first character, longest first; `true` when the
/// unit has several weights.
type Contractions = HashMap<char, Vec<(Box<str>, bool)>>;

/// What a search needs of one collation, kept per thread.
struct Searcher {
    collator: CollatorBorrowed<'static>,
    contractions: Contractions,
    /// The key of the empty string.
    empty: Vec<u8>,
    /// The first printable ASCII character with the same key, by character: the search of ASCII
    /// text. `None` when the locale sorts a string of ASCII characters as one unit.
    ascii: Option<Box<[u8; 128]>>,
}

/// The contractions of `locale` (`UNICODE` has the root's only).
///
/// `accents`: the collation tells accents apart, so an accent is a weight.
fn contractions(locale: &str, accents: bool) -> Contractions {
    let mut out = Contractions::new();
    for line in TABLE.lines().filter(|l| !l.starts_with('#')) {
        let Some((names, entries)) = line.split_once('|') else {
            continue;
        };
        if names != "*" && !names.split(',').any(|n| n == locale) {
            continue;
        }
        for entry in entries.split(' ') {
            let (removed, entry) = match entry.strip_prefix('-') {
                Some(e) => (true, e),
                None => (false, entry),
            };
            let points = entry.trim_end_matches(['*', '~']);
            let several = entry.ends_with('*') || (accents && entry.ends_with('~'));
            let text: String = points
                .split('+')
                .filter_map(|p| u32::from_str_radix(p, 16).ok().and_then(char::from_u32))
                .collect();
            let Some(first) = text.chars().next() else {
                continue;
            };
            let of_first = out.entry(first).or_default();
            // The root's line is first, so an entry replaces or removes the root's.
            of_first.retain(|(t, _)| **t != *text);
            if !removed {
                of_first.push((text.into_boxed_str(), several));
            }
        }
    }
    for of_first in out.values_mut() {
        of_first.sort_by_key(|(t, _)| std::cmp::Reverse(t.len()));
    }
    out
}

/// The primary level of a sort key: its bytes before the first level separator.
fn primary(key: &[u8]) -> &[u8] {
    key.split(|b| *b <= 1).next().unwrap_or_default()
}

impl Searcher {
    fn new(collation: Collation) -> Result<Self, KernelError> {
        let missing = || KernelError::internal(format!("no ICU data for {}", collation.name()));
        let mut out = Self {
            collator: icu_collator(collation).ok_or_else(missing)?,
            contractions: contractions(
                collation.icu_locale().ok_or_else(missing)?,
                !matches!(collation.family(), CollationFamily::Icu { ai: true, .. }),
            ),
            empty: Vec::new(),
            ascii: None,
        };
        out.empty = out.key("")?;
        let one_unit = |t: &str| t.bytes().all(|b| matches!(b, 0x20..=0x7e));
        if !out
            .contractions
            .values()
            .flatten()
            .any(|(t, _)| one_unit(t))
        {
            let mut classes = Box::new([0_u8; 128]);
            let mut firsts: HashMap<Vec<u8>, u8> = HashMap::new();
            for b in 0x20..=0x7e_u8 {
                let key = out.key(char::from(b).encode_utf8(&mut [0; 4]))?;
                if let Some(class) = classes.get_mut(usize::from(b)) {
                    *class = *firsts.entry(key).or_insert(b);
                }
            }
            out.ascii = Some(classes);
        }
        Ok(out)
    }

    fn key(&self, s: &str) -> Result<Vec<u8>, KernelError> {
        let mut out = Vec::new();
        self.push_key(s, &mut out)?;
        Ok(out)
    }

    fn push_key(&self, s: &str, out: &mut Vec<u8>) -> Result<(), KernelError> {
        self.collator
            .write_sort_key_to(s, out)
            .map_err(|_| KernelError::internal("ICU sort key".to_owned()))
    }

    /// The bytes of the unit `rest` starts with, and whether a unit of several characters has
    /// several weights.
    fn unit(&self, rest: &str) -> (usize, bool) {
        let Some(first) = rest.chars().next() else {
            return (0, false);
        };
        self.contractions
            .get(&first)
            .into_iter()
            .flatten()
            .find(|(t, _)| rest.starts_with(&**t))
            .map_or((first.len_utf8(), false), |(t, several)| {
                (t.len(), *several)
            })
    }

    /// The ASCII classes of `s`, when it is printable ASCII and the locale allows the short way.
    fn classes(&self, s: &str) -> Option<Vec<u8>> {
        let table = self.ascii.as_ref()?;
        s.bytes()
            .map(|b| {
                table
                    .get(usize::from(b))
                    .copied()
                    .filter(|class| *class != 0)
            })
            .collect()
    }
}

thread_local! {
    static SEARCHERS: RefCell<HashMap<u32, Rc<Searcher>>> = RefCell::new(HashMap::new());
}

/// The searcher of the collation whose Spark id is `id`.
fn searcher(id: i32) -> Result<Rc<Searcher>, KernelError> {
    let id = u32::try_from(id).map_err(|_| KernelError::internal("collation id".to_owned()))?;
    SEARCHERS.with(|all| {
        if let Some(s) = all.borrow().get(&id) {
            return Ok(Rc::clone(s));
        }
        let made = Rc::new(Searcher::new(Collation::from_id(id))?);
        all.borrow_mut().insert(id, Rc::clone(&made));
        Ok(made)
    })
}

/// What is searched for.
struct Pattern {
    /// The sort key; `None` when it is ignorable, so nothing matches.
    key: Option<Vec<u8>>,
    classes: Option<Vec<u8>>,
}

impl Pattern {
    fn new(s: &Searcher, text: &str) -> Result<Self, KernelError> {
        let key = s.key(text)?;
        Ok(Self {
            key: (key != s.empty).then_some(key),
            classes: s.classes(text),
        })
    }
}

/// One unit of the searched text.
struct Unit {
    /// Its first byte in the text.
    start: usize,
    /// It has several characters and several weights.
    several: bool,
    /// It adds nothing to a key.
    ignorable: bool,
    /// The primary level of its key.
    primary: Rc<[u8]>,
}

/// The searched text, split.
struct Text<'a> {
    s: &'a Searcher,
    text: &'a str,
    /// Set when both the text and the locale allow the ASCII search; the rest is empty then.
    classes: Option<Vec<u8>>,
    units: Vec<Unit>,
    /// The bytes graphemes start at, and the end of the text.
    graphemes: Vec<usize>,
}

impl<'a> Text<'a> {
    fn new(s: &'a Searcher, text: &'a str, ascii: bool) -> Result<Self, KernelError> {
        let mut out = Self {
            s,
            text,
            classes: if ascii { s.classes(text) } else { None },
            units: Vec::new(),
            graphemes: Vec::new(),
        };
        if out.classes.is_some() {
            return Ok(out);
        }
        let mut known: HashMap<&str, (bool, Rc<[u8]>)> = HashMap::new();
        let mut key = Vec::new();
        let mut start = 0_usize;
        while let Some(rest) = text.get(start..).filter(|r| !r.is_empty()) {
            let (len, several) = s.unit(rest);
            let unit = rest.get(..len).unwrap_or(rest);
            let (ignorable, primary) = match known.get(unit) {
                Some((i, p)) => (*i, Rc::clone(p)),
                None => {
                    key.clear();
                    s.push_key(unit, &mut key)?;
                    let made = (key == s.empty, Rc::from(primary(&key)));
                    known.insert(unit, (made.0, Rc::clone(&made.1)));
                    made
                }
            };
            out.units.push(Unit {
                start,
                several,
                ignorable,
                primary,
            });
            start = start.saturating_add(unit.len());
        }
        out.graphemes = text.grapheme_indices(true).map(|(at, _)| at).collect();
        out.graphemes.push(text.len());
        Ok(out)
    }

    /// The first byte of unit `i`, the text's length past the last one.
    fn start(&self, i: usize) -> usize {
        self.units.get(i).map_or(self.text.len(), |u| u.start)
    }

    fn is_boundary(&self, at: usize) -> bool {
        self.graphemes.binary_search(&at).is_ok()
    }

    /// The end of the match of `pattern` that starts at byte `at`, if there is one.
    fn match_at(&self, at: usize, pattern: &Pattern) -> Result<Option<usize>, KernelError> {
        let Some(key) = &pattern.key else {
            return Ok(None);
        };
        if let Some(text) = &self.classes {
            return Ok(pattern
                .classes
                .as_ref()
                .filter(|p| text.get(at..).is_some_and(|t| t.starts_with(p)))
                .map(|p| at.saturating_add(p.len())));
        }
        let Ok(first) = self.units.binary_search_by_key(&at, |u| u.start) else {
            return Ok(None);
        };
        let wanted = primary(key);
        let mut window = Vec::with_capacity(key.len());
        for last in first..self.units.len() {
            let Some(unit) = self.units.get(last) else {
                break;
            };
            if last == first
                && (unit.ignorable || !wanted.starts_with(&unit.primary) || !self.is_boundary(at))
            {
                break;
            }
            // Inside a match an ignorable unit leaves the key as it is.
            if unit.ignorable {
                continue;
            }
            let end = self.start(last.saturating_add(1));
            window.clear();
            self.s
                .push_key(self.text.get(at..end).unwrap_or_default(), &mut window)?;
            if window == *key {
                return Ok(self.end(last));
            }
            if !wanted.starts_with(primary(&window)) {
                break;
            }
        }
        Ok(None)
    }

    /// Where a match whose last unit is `last` ends (`StringSearch.search`, ICU4J 78.3), `None`
    /// when it would cut a grapheme.
    fn end(&self, last: usize) -> Option<usize> {
        let after = self.start(last.saturating_add(1));
        let low = match self.units.get(last) {
            Some(u) if !u.several => u.start,
            _ => after,
        };
        let mut next = last.saturating_add(1);
        while self.units.get(next).is_some_and(|u| u.ignorable) {
            next = next.saturating_add(1);
        }
        let high = self.start(next);
        // The next unit may share the grapheme when it has a weight of its own.
        let within = self.units.get(next).is_some_and(|u| !u.primary.is_empty())
            && (starts_apart(self.text.get(high..).unwrap_or_default())
                || ends_apart(self.text.get(..high).unwrap_or_default()));
        let end = if low == after && self.is_boundary(after) {
            after
        } else {
            let i = self.graphemes.partition_point(|g| *g <= low);
            let bound = self.graphemes.get(i).copied().unwrap_or(self.text.len());
            if bound >= after && (!within || bound < high) {
                bound
            } else {
                high
            }
        };
        (within || (end <= high && self.is_boundary(end))).then_some(end)
    }
}

/// Whether the decomposition of the first character of `s` starts with a starter.
fn starts_apart(s: &str) -> bool {
    apart(s.chars().next(), |d| d.chars().next())
}

/// Whether the decomposition of the last character of `s` ends with a starter.
fn ends_apart(s: &str) -> bool {
    apart(s.chars().next_back(), |d| d.chars().next_back())
}

fn apart(c: Option<char>, side: impl Fn(&str) -> Option<char>) -> bool {
    let Some(c) = c else {
        return false;
    };
    let mut buf = [0; 4];
    let nfd = DecomposingNormalizerBorrowed::new_nfd().normalize(c.encode_utf8(&mut buf));
    side(&nfd).is_some_and(|c| CanonicalCombiningClassMapBorrowed::new().get_u8(c) == 0)
}

/// `replace(input, search, replacement)` under the ICU collation whose Spark id is `collation`:
/// every match, left to right, without overlap; an empty or ignorable `search` replaces nothing.
///
/// # Errors
/// `INTERNAL_ERROR` for operands of different lengths or an id that is no ICU collation;
/// `UNABLE_TO_ACQUIRE_MEMORY` if the result does not fit the offset type.
pub fn replace_icu<O: OffsetSizeTrait>(
    collation: Operand<'_, Int32Type>,
    input: StrOperand<'_, O>,
    search: StrOperand<'_, O>,
    replacement: StrOperand<'_, O>,
) -> Result<GenericStringArray<O>, KernelError> {
    let slots: [&dyn Slot; 4] = [&collation, &input, &search, &replacement];
    let mut cached: Option<(i32, String, Pattern)> = None;
    str_rows(&slots, |i, out| {
        let id = int_at(collation, i);
        let s = searcher(id)?;
        let (from, to, value) = (search.at(i), replacement.at(i), input.at(i));
        if cached
            .as_ref()
            .is_none_or(|(c, f, _)| *c != id || f != from)
        {
            cached = Some((id, from.to_owned(), Pattern::new(&s, from)?));
        }
        reserve_str(out, value.len())?;
        let Some((.., pattern)) = cached.as_ref().filter(|(.., p)| p.key.is_some()) else {
            out.push_str(value);
            return Ok(());
        };
        let text = Text::new(&s, value, pattern.classes.is_some())?;
        let mut at = 0_usize;
        while let Some(c) = value.get(at..).and_then(|r| r.chars().next()) {
            if let Some(end) = text.match_at(at, pattern)? {
                reserve_str(out, to.len())?;
                out.push_str(to);
                at = end;
            } else {
                out.push(c);
                at = at.saturating_add(c.len_utf8());
            }
        }
        Ok(())
    })
}

/// The characters `translate` replaces, each with its replacement (`None` deletes it; so does NUL).
type Dict = Vec<(Pattern, Option<char>)>;

/// Puts the distinct `entries` in the order a `java.util.HashMap` with those keys, put in that
/// order, iterates them. Of two characters that are equal under the collation Spark takes the one
/// its map gives first, so `translate(s, 'äA', 'xy')` under `UNICODE_CI_AI` writes `y`.
fn java_map_order(entries: &mut [(char, Option<char>)]) {
    let mut buckets = 16_usize;
    while entries.len() > (buckets / 4).saturating_mul(3) {
        buckets = buckets.saturating_mul(2);
    }
    entries.sort_by_key(|(c, _)| {
        let hash = c.encode_utf16(&mut [0; 2]).iter().fold(0_u32, |h, unit| {
            h.wrapping_mul(31).wrapping_add(u32::from(*unit))
        });
        (hash ^ (hash >> 16)) as usize & buckets.saturating_sub(1)
    });
}

fn dict(s: &Searcher, from: &str, to: &str) -> Result<Dict, KernelError> {
    let mut to = to.chars();
    let mut entries: Vec<(char, Option<char>)> = Vec::new();
    let mut seen = HashSet::new();
    for f in from.chars() {
        let t = to.next().filter(|c| *c != '\0');
        if seen.insert(f) {
            entries.push((f, t));
        }
    }
    java_map_order(&mut entries);
    let mut out = Dict::new();
    for (f, t) in entries {
        let pattern = Pattern::new(s, f.encode_utf8(&mut [0; 4]))?;
        if pattern.key.is_some() && !out.iter().any(|(p, _)| p.key == pattern.key) {
            out.push((pattern, t));
        }
    }
    Ok(out)
}

/// `translate(input, from, to)` under the ICU collation whose Spark id is `collation`: at each
/// position the longest match of a character of `from` is replaced.
///
/// # Errors
/// As [`replace_icu`].
pub fn translate_icu<O: OffsetSizeTrait>(
    collation: Operand<'_, Int32Type>,
    input: StrOperand<'_, O>,
    from: StrOperand<'_, O>,
    to: StrOperand<'_, O>,
) -> Result<GenericStringArray<O>, KernelError> {
    let slots: [&dyn Slot; 4] = [&collation, &input, &from, &to];
    let mut cached: Option<(i32, String, String, Dict)> = None;
    str_rows(&slots, |i, out| {
        let id = int_at(collation, i);
        let s = searcher(id)?;
        let (f, t, value) = (from.at(i), to.at(i), input.at(i));
        if cached
            .as_ref()
            .is_none_or(|(c, cf, ct, _)| *c != id || cf != f || ct != t)
        {
            cached = Some((id, f.to_owned(), t.to_owned(), dict(&s, f, t)?));
        }
        reserve_str(out, value.len().saturating_mul(4))?;
        let Some((.., dict)) = cached.as_ref().filter(|(.., d)| !d.is_empty()) else {
            out.push_str(value);
            return Ok(());
        };
        let ascii = dict.iter().all(|(p, _)| p.classes.is_some());
        let text = Text::new(&s, value, ascii)?;
        let mut at = 0_usize;
        while let Some(c) = value.get(at..).and_then(|r| r.chars().next()) {
            let mut longest: Option<(usize, Option<char>)> = None;
            for (pattern, to) in dict {
                if let Some(end) = text.match_at(at, pattern)?
                    && longest.is_none_or(|(e, _)| end > e)
                {
                    longest = Some((end, *to));
                }
            }
            if let Some((end, to)) = longest {
                out.extend(to);
                at = end;
            } else {
                out.push(c);
                at = at.saturating_add(c.len_utf8());
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests;
