// SPDX-License-Identifier: Apache-2.0
//! Regular-expression functions: `regexp`, `regexp_like`, `regexp_extract`,
//! `regexp_count`, `regexp_instr`, `regexp_substr` and `regexp_replace`.
//!
//! Spark evaluates patterns with `java.util.regex`. The patterns are
//! translated to the syntax of [`fancy_regex`] (the `regex` crate plus
//! back-references and look-around) by [`java::translate`], which keeps
//! Java's meaning where the two differ: `\d`, `\w`, `\s` are ASCII, `.`
//! stops at every line terminator, `$` also matches before a final line
//! terminator, `\Q..\E` quotes, POSIX `\p{..}` classes, possessive
//! quantifiers (as atomic groups) and Java's inline flags. `\<`/`\>` are
//! literals. Constructs with no translation (stacked quantifiers, `\G`, the
//! `U` flag, Unicode blocks) are rejected as an invalid pattern, as are
//! patterns past [`java::MAX_PATTERN_LEN`] characters or with a counted
//! repetition past [`java::MAX_REPETITION`].
//!
//! The replacement follows `Matcher.appendReplacement`: `$n` / `${name}` are
//! groups, `\x` is the literal `x`. Replacement errors are raised on the
//! first match, as Java does.
//!
//! `regexp_extract` takes the group index `idx` (default 1); an index outside
//! `0..=groupCount` is `INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX`, checked
//! lazily: only once the pattern matched, so a non-matching input never
//! raises it. `regexp_instr` takes an `idx` too and never reads it (a NULL
//! one still makes the row NULL): its result is the whole match's position,
//! counted in code points (`RegExpInStr`, v4.3.0; the same on 4.0.5 and
//! 4.2.1 runs).
//!
//! Divergence from Spark: patterns with back-references or look-around are
//! matched by backtracking, which can take exponential time on a crafted
//! input (ReDoS). The JVM has no limit and runs until the query is killed;
//! here one match attempt stops after [`BACKTRACK_LIMIT`] steps with
//! `KRISHIV_REGEXP_BACKTRACK_LIMIT_EXCEEDED`. Patterns without those
//! constructs run in linear time and never reach the limit. The look-around
//! the translation adds for `$` and the multiline anchors does not change
//! that: it only follows the pattern (`(a+)+$` stays linear on a near miss
//! ending in a line terminator; pinned in the tests).
//!
//! `regexp_replace` and `regexp_extract` place the groups of a pattern whose last group is
//! followed by a capture-free tail (`^https?://([^/]+)/.*$`) without running the capture
//! engine over that tail: see [`cut`]. The results are those of the full capture search.
//!
//! `regexp_replace`'s `position` counts UTF-16 units, as Java's `Matcher`
//! does; the goldens only pin ASCII, so supplementary characters stay
//! unverified there.

use std::cell::RefCell;
use std::ops::Deref;
use std::rc::Rc;
use std::sync::Arc;

use arrow_array::builder::{GenericStringBuilder, ListBuilder, StringViewBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, BooleanArray, Int32Array, ListArray, StringArray};
use arrow_schema::{DataType, Field};
use fancy_regex::{Regex, RegexBuilder, RuntimeError};
use krishiv_common::error::{
    DatatypeMismatchValueOutOfRange, InvalidParameterValuePattern,
    InvalidParameterValueRegexGroupIndex, InvalidRegexpReplace, KrishivError,
    KrishivRegexpBacktrackLimitExceeded, UnableToAcquireMemory,
};
use krishiv_kernels::SparkVersion;

use super::args::{Inputs, Prim, Str, internal, is_string};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

mod cut;
mod java;
mod memo;

pub(super) use java::translate;
use memo::Memo;

/// The most backtracking steps one match attempt may take (the
/// `fancy_regex` default, set explicitly so an upgrade cannot change it).
pub(crate) const BACKTRACK_LIMIT: usize = 1_000_000;

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &[
    "regexp",
    "regexp_like",
    "regexp_extract",
    "regexp_extract_all",
    "regexp_count",
    "regexp_instr",
    "regexp_substr",
    "regexp_replace",
    "split",
];

/// Binds the regular-expression function `name`.
///
/// `rlike` is Spark's `RLike` operator (the infix `RLIKE` and the `rlike`
/// function form): the analyzer types it as `Builtin::RLike`, so it is not
/// a registry function and stays out of [`NAMES`]. The executor binds it
/// here to the `regexp_like` kernel, reporting Spark's `rlike` name in
/// pattern errors.
pub(super) fn bind(name: &str, args: &[BindArg], opts: &BindOptions) -> FamilyResult {
    let listed = if name == "rlike" {
        "rlike"
    } else {
        listed(NAMES, name)?
    };
    let types: Vec<DataType> = args.iter().map(BindArg::data_type).collect();
    let strings = |n: usize| types.len() == n && types.iter().all(is_string);
    let indexed = (types.len() == 2 && types.iter().all(is_string))
        || (types.len() == 3
            && types[..2].iter().all(is_string)
            && matches!(types[2], DataType::Int8 | DataType::Int16 | DataType::Int32));
    let binding = match (listed, types.len()) {
        ("regexp" | "regexp_like" | "rlike", 2) if strings(2) => {
            let function: &'static str = match listed {
                "regexp" => "`regexp`",
                "rlike" => "`rlike`",
                _ => "`regexp_like`",
            };
            Binding::new(DataType::Boolean, move |x: &Inputs<'_>| find(x, function))
        }
        ("regexp_extract", 2 | 3) if indexed => {
            let with_idx = types.len() == 3;
            Binding::new(DataType::Utf8, move |x: &Inputs<'_>| extract(x, with_idx))
        }
        ("regexp_extract_all", 2 | 3) if indexed => {
            let with_idx = types.len() == 3;
            Binding::new(
                DataType::List(Arc::new(Field::new("element", DataType::Utf8View, true))),
                move |x: &Inputs<'_>| extract_all_column(x, with_idx),
            )
        }
        ("regexp_count", 2) if strings(2) => {
            Binding::new(DataType::Int32, |x: &Inputs<'_>| count(x))
        }
        ("regexp_instr", 2 | 3) if indexed => {
            let with_idx = types.len() == 3;
            Binding::new(DataType::Int32, move |x: &Inputs<'_>| instr(x, with_idx))
        }
        ("regexp_substr", 2) if strings(2) => {
            Binding::new(DataType::Utf8, |x: &Inputs<'_>| substr(x))
        }
        ("regexp_replace", 3 | 4) => {
            let well_typed = types[..3].iter().all(is_string)
                && types.get(3).is_none_or(|t| {
                    matches!(t, DataType::Int8 | DataType::Int16 | DataType::Int32)
                });
            if !well_typed {
                return Some((listed, Err(bad_types(listed, args))));
            }
            let with_position = types.len() == 4;
            Binding::new(DataType::Utf8, move |x: &Inputs<'_>| {
                regexp_replace(x, with_position)
            })
        }
        ("split", 3) => {
            let well_typed = types[..2].iter().all(is_string)
                && matches!(types[2], DataType::Int8 | DataType::Int16 | DataType::Int32);
            if !well_typed {
                return Some((listed, Err(bad_types(listed, args))));
            }
            // Spark 3.5 and 4.0 both run the V4_0 kernels.
            let truncate = opts.kernel.spark_version() == SparkVersion::V4_0;
            Binding::new(
                DataType::List(Arc::new(Field::new("element", DataType::Utf8View, true))),
                move |x: &Inputs<'_>| split(x, truncate),
            )
        }
        _ => return Some((listed, Err(bad_types(listed, args)))),
    };
    Some((listed, Ok(binding)))
}

/// A pattern compiled from its Java source.
struct Compiled {
    /// The pattern as written, for the error message.
    source: String,
    /// The backticked function name, for the error message.
    function: &'static str,
    /// Matches `$` at the very end of the input only (or the only variant
    /// when the pattern has no non-multiline `$`).
    plain: Regex,
    /// Matches `$` before a final line terminator as well; only used for
    /// inputs that end with one.
    terminated: Option<Regex>,
}

impl Compiled {
    fn new(pattern: &str, function: &'static str) -> Result<Self, KrishivError> {
        Self::with_anchors(pattern, function, false)
    }

    /// Like [`Compiled::new`]; with `whole`, the translated regex must match all of the input.
    /// The anchors go around the translation, so a Java pattern that runs to its end (`\Qfoo`,
    /// a `(?x)` comment) cannot swallow them.
    fn with_anchors(
        pattern: &str,
        function: &'static str,
        whole: bool,
    ) -> Result<Self, KrishivError> {
        let invalid = || -> KrishivError {
            InvalidParameterValuePattern {
                function_name: function.to_owned(),
                parameter: "`regexp`".to_owned(),
                value: format!("'{pattern}'"),
            }
            .into()
        };
        let plain = java::translate(pattern, false).map_err(|_| invalid())?;
        let anchor = |t: &str| {
            if whole {
                format!("\\A(?:{t})\\z")
            } else {
                t.to_owned()
            }
        };
        let build = |p: &str| {
            RegexBuilder::new(&anchor(p))
                .backtrack_limit(BACKTRACK_LIMIT)
                .build()
                .map_err(|_| invalid())
        };
        Ok(Self {
            source: pattern.to_owned(),
            function,
            terminated: plain
                .has_dollar
                .then(|| java::translate(pattern, true).map_err(|_| invalid()))
                .transpose()?
                .map(|t| build(&t.text))
                .transpose()?,
            plain: build(&plain.text)?,
        })
    }

    /// The regex for an input ending (or not) in a line terminator.
    fn for_input(&self, text: &str) -> &Regex {
        match &self.terminated {
            Some(t) if ends_terminated(text) => t,
            _ => &self.plain,
        }
    }

    /// [`BACKTRACK_LIMIT`] exceeded while matching `self`.
    fn backtrack(&self, e: fancy_regex::Error) -> KrishivError {
        match e {
            fancy_regex::Error::RuntimeError(RuntimeError::BacktrackLimitExceeded) => {
                KrishivRegexpBacktrackLimitExceeded {
                    pattern: format!("'{}'", self.source),
                    function_name: self.function.to_owned(),
                    limit: BACKTRACK_LIMIT.to_string(),
                }
                .into()
            }
            e => internal(format!("{}: {e}", self.source)),
        }
    }

    /// `idx` against the pattern's group count, `INVALID_PARAMETER_VALUE
    /// .REGEX_GROUP_INDEX` when it names no group. Checked lazily, only
    /// once the pattern matched (as in Spark).
    fn group(&self, idx: i32) -> Result<usize, KrishivError> {
        let groups = self.plain.captures_len().saturating_sub(1);
        match usize::try_from(idx).ok().filter(|n| *n <= groups) {
            Some(n) => Ok(n),
            None => Err(InvalidParameterValueRegexGroupIndex {
                parameter: "`idx`".to_owned(),
                function_name: self.function.to_owned(),
                group_count: groups.to_string(),
                group_index: idx.to_string(),
            }
            .into()),
        }
    }
}

/// Whether `text` ends in one of Java's line terminators.
fn ends_terminated(text: &str) -> bool {
    text.ends_with(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}'])
}

/// A compiled pattern as a thread keeps it: with the cut of its capture searches
/// ([`cut::Cut`]) when the pattern has one.
struct Kept {
    compiled: Compiled,
    /// For the `plain` variant only: the other one ends in a look-ahead.
    cut: Option<cut::Cut>,
}

impl Deref for Kept {
    type Target = Compiled;

    fn deref(&self) -> &Compiled {
        &self.compiled
    }
}

impl Kept {
    fn new(pattern: &str, function: &'static str) -> Result<Self, KrishivError> {
        let compiled = Compiled::new(pattern, function)?;
        // A cut that counts other groups than the engine is not the engine's pattern.
        let groups = compiled.plain.captures_len().saturating_sub(1);
        let cut = cut::delegated(&compiled.plain)
            .and_then(|text| cut::Cut::new(&text))
            .filter(|c| c.groups() == groups);
        Ok(Self { compiled, cut })
    }

    /// The first match in `text[from..]` with its groups (Java `find` from `from`).
    fn captures_at<'t>(
        &self,
        text: &'t str,
        from: usize,
    ) -> Result<Option<Groups<'_, 't>>, KrishivError> {
        let terminated = self.compiled.terminated.is_some() && ends_terminated(text);
        // `use_now` counts this search when the cut rests (the engine answers it).
        if let Some(cut) = self.cut.as_ref().filter(|c| !terminated && c.use_now())
            // A cut whose slots a caller still holds is skipped: the engine answers.
            && let Ok(found) = cut.search(text, from)
        {
            #[cfg(test)]
            cut::tests::agrees(&self.compiled.plain, text, from, found.as_ref());
            return Ok(found.map(|f| Groups::Cut(text, f)));
        }
        let found = self
            .compiled
            .for_input(text)
            .captures_from_pos(text, from)
            .map_err(|e| self.compiled.backtrack(e))?;
        Ok(found.map(Groups::Engine))
    }
}

/// The groups of one match, from the engine or from the cut.
enum Groups<'k, 't> {
    Engine(fancy_regex::Captures<'t, str>),
    Cut(&'t str, cut::Found<'k>),
}

impl<'t> Groups<'_, 't> {
    /// The byte span of the whole match.
    fn whole(&self) -> Option<(usize, usize)> {
        match self {
            Self::Engine(caps) => caps.get(0).map(|m| (m.start(), m.end())),
            Self::Cut(_, found) => found.span(0),
        }
    }

    /// The text of group `group`, `None` when it took no part in the match.
    fn get(&self, group: usize) -> Option<&'t str> {
        match self {
            Self::Engine(caps) => caps.get(group).map(|m| m.as_str()),
            Self::Cut(text, found) => found.span(group).and_then(|(s, e)| text.get(s..e)),
        }
    }
}

/// A Java regular expression that has to match the whole of a text (`Matcher.matches`), as Spark
/// matches a quoted column regex against column names.
pub struct FullMatch(Compiled);

impl std::fmt::Debug for FullMatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("FullMatch").field(&self.0.source).finish()
    }
}

impl FullMatch {
    /// Compiles the Java regex `pattern`, ignoring case when `ignore_case`.
    ///
    /// # Errors
    /// `INVALID_PARAMETER_VALUE.PATTERN` for a pattern Java would refuse (or this engine cannot
    /// translate).
    pub fn new(pattern: &str, ignore_case: bool) -> Result<Self, KrishivError> {
        let flags = if ignore_case { "(?i)" } else { "" };
        let compiled = Compiled::with_anchors(
            &format!("{flags}{pattern}"),
            "`quotedRegexColumnNames`",
            true,
        )?;
        Ok(Self(compiled))
    }

    /// Whether the pattern matches all of `text`.
    ///
    /// # Errors
    /// `KRISHIV_REGEXP_BACKTRACK_LIMIT_EXCEEDED` for a pattern that backtracks past the cap.
    pub fn is_match(&self, text: &str) -> Result<bool, KrishivError> {
        self.0
            .for_input(text)
            .is_match(text)
            .map_err(|e| self.0.backtrack(e))
    }
}

/// A Java regular expression that may match anywhere in a text (`Matcher.find`), as Spark matches
/// the Kafka source's `subscribePattern` against topic names.
pub struct Find(Compiled);

impl std::fmt::Debug for Find {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Find").field(&self.0.source).finish()
    }
}

impl Find {
    /// Compiles the Java regex `pattern`; `function` names its user in errors.
    ///
    /// # Errors
    /// `INVALID_PARAMETER_VALUE.PATTERN` for a pattern Java would refuse (or this engine cannot
    /// translate).
    pub fn new(pattern: &str, function: &'static str) -> Result<Self, KrishivError> {
        Compiled::new(pattern, function).map(Self)
    }

    /// Whether the pattern matches some part of `text`.
    ///
    /// # Errors
    /// `KRISHIV_REGEXP_BACKTRACK_LIMIT_EXCEEDED` for a pattern that backtracks past the cap.
    pub fn is_match(&self, text: &str) -> Result<bool, KrishivError> {
        self.0
            .for_input(text)
            .is_match(text)
            .map_err(|e| self.0.backtrack(e))
    }
}

/// Java `Matcher.find` from byte `from`: the whole-match span and where the
/// next search resumes (`None` resumes nowhere: stop after this match).
/// An empty match advances past one character, as Java does.
type FindStep = Option<((usize, usize), Option<usize>)>;

fn find_at(compiled: &Compiled, text: &str, from: usize) -> Result<FindStep, KrishivError> {
    let re = compiled.for_input(text);
    let Some(caps) = re
        .captures_from_pos(text, from)
        .map_err(|e| compiled.backtrack(e))?
    else {
        return Ok(None);
    };
    let Some(whole) = caps.get(0) else {
        return Ok(None);
    };
    let next = if whole.end() == whole.start() {
        text[whole.end()..]
            .chars()
            .next()
            .map(|c| whole.end() + c.len_utf8())
    } else {
        Some(whole.end())
    };
    Ok(Some(((whole.start(), whole.end()), next)))
}

/// Iterates Java `find` over `text`: every whole-match span.
fn find_all(compiled: &Compiled, text: &str) -> Result<Vec<(usize, usize)>, KrishivError> {
    let mut out = Vec::new();
    let mut from = Some(0);
    while let Some(at) = from {
        let Some(((start, end), next)) = find_at(compiled, text, at)? else {
            break;
        };
        out.push((start, end));
        from = next;
    }
    Ok(out)
}

/// Patterns each thread keeps compiled, newest first.
const THREAD_PATTERNS: usize = 4;

thread_local! {
    /// This thread's compiled patterns (function, pattern, compiled), newest first: a constant
    /// pattern compiles once per thread instead of once per batch, and its lazy DFA stays warm.
    /// Per thread, so each regex's search caches stay with the one thread that uses it.
    ///
    /// The patterns stay on the thread after the query ends and are not charged to the memory
    /// pool: at most [`THREAD_PATTERNS`] of them, each with its search caches and, for a
    /// pattern with a cut, the three parts of [`cut::Cut`]. A column of
    /// patterns passes through here too and can push a constant pattern out, which then
    /// compiles again on its next batch.
    static THREAD_COMPILED: RefCell<Vec<(&'static str, String, Rc<Kept>)>> =
        const { RefCell::new(Vec::new()) };
}

/// `pattern` compiled for `function`, from this thread's cache when it is there.
fn compiled_on_thread(pattern: &str, function: &'static str) -> Result<Rc<Kept>, KrishivError> {
    let cached = THREAD_COMPILED.with_borrow_mut(|held| {
        let at = held
            .iter()
            .position(|(f, p, _)| *f == function && p == pattern)?;
        let entry = held.remove(at);
        let compiled = Rc::clone(&entry.2);
        held.insert(0, entry);
        Some(compiled)
    });
    if let Some(compiled) = cached {
        return Ok(compiled);
    }
    let compiled = Rc::new(Kept::new(pattern, function)?);
    THREAD_COMPILED.with_borrow_mut(|held| {
        held.truncate(THREAD_PATTERNS - 1);
        held.insert(0, (function, pattern.to_owned(), Rc::clone(&compiled)));
    });
    Ok(compiled)
}

/// The memo of the compiled pattern of the last row: a constant pattern
/// compiles once per thread, a column pattern once per distinct value.
#[derive(Default)]
struct Cache {
    pattern: Option<(String, Rc<Kept>)>,
}

impl Cache {
    fn compiled(&mut self, pattern: &str, function: &'static str) -> Result<&Kept, KrishivError> {
        if self.pattern.as_ref().is_none_or(|(p, _)| p != pattern) {
            self.pattern = Some((pattern.to_owned(), compiled_on_thread(pattern, function)?));
        }
        self.pattern
            .as_ref()
            .map(|(_, c)| &**c)
            .ok_or_else(|| internal("no compiled pattern".to_owned()))
    }
}

fn operand(s: &Str, row: usize) -> Option<&str> {
    match s {
        Str::Array(a) => a.is_valid(row).then(|| a.value(row)),
        Str::Scalar(v) => v.as_deref(),
    }
}

fn idx_at(p: &Option<Prim<Int32Type>>, row: usize) -> Option<i32> {
    match p {
        Some(Prim::Array(a)) => a.is_valid(row).then(|| a.value(row)),
        Some(Prim::Scalar(v)) => *v,
        None => None,
    }
}

/// Whether `compiled` matches anywhere in `text` (Java `find` from the start). A match needs no
/// capture positions, so this runs the lazy DFA, not the capture engine.
fn matches(compiled: &Compiled, text: &str) -> Result<bool, KrishivError> {
    compiled
        .for_input(text)
        .is_match(text)
        .map_err(|e| compiled.backtrack(e))
}

/// `regexp` / `regexp_like`: Java `find`, true on any match.
fn find(x: &Inputs<'_>, function: &'static str) -> Result<ArrayRef, KrishivError> {
    let strings = x.strings(0)?;
    let patterns = x.str(1)?;
    let mut cache = Cache::default();
    let mut out = Vec::with_capacity(x.rows());
    if let Str::Scalar(pattern) = &patterns {
        // One pattern for the batch: the result depends on the value alone.
        let Some(pattern) = pattern else {
            return Ok(Arc::new(BooleanArray::new_null(x.rows())) as ArrayRef);
        };
        // The pattern is compiled for the first value, as on the per-row path: a batch without
        // one never raises for an invalid pattern.
        if !(0..x.rows()).any(|row| strings.is_valid(row)) {
            return Ok(Arc::new(BooleanArray::new_null(x.rows())) as ArrayRef);
        }
        let compiled = cache.compiled(pattern, function)?;
        let mut memo = Memo::new(x.rows());
        for row in 0..x.rows() {
            if !strings.is_valid(row) {
                out.push(None);
                continue;
            }
            let found = memo.get(strings.value(row), |s| matches(compiled, s))?;
            out.push(Some(*found));
        }
        return Ok(Arc::new(BooleanArray::from(out)) as ArrayRef);
    }
    for row in 0..x.rows() {
        let (Some(source), Some(pattern)) = (
            strings.is_valid(row).then(|| strings.value(row)),
            operand(&patterns, row),
        ) else {
            out.push(None);
            continue;
        };
        let compiled = cache.compiled(pattern, function)?;
        out.push(Some(matches(compiled, source)?));
    }
    Ok(Arc::new(BooleanArray::from(out)) as ArrayRef)
}

/// `regexp_extract(str, regexp[, idx])`: group `idx` (default 1) of the
/// first match; `""` when the pattern or the group did not match.
fn extract(x: &Inputs<'_>, with_idx: bool) -> Result<ArrayRef, KrishivError> {
    const FUNCTION: &str = "`regexp_extract`";
    let strings = x.strings(0)?;
    let patterns = x.str(1)?;
    let idxs = with_idx.then(|| x.int(2)).transpose()?;
    let mut cache = Cache::default();
    let constant_idx = match &idxs {
        None => Some(Some(1)),
        Some(Prim::Scalar(v)) => Some(*v),
        Some(Prim::Array(_)) => None,
    };
    if let (Str::Scalar(pattern), Some(idx)) = (&patterns, constant_idx) {
        // One pattern and index for the batch: the result depends on the value alone.
        let (Some(pattern), Some(idx)) = (pattern, idx) else {
            return Ok(Arc::new(StringArray::new_null(x.rows())) as ArrayRef);
        };
        // As in `find`: no value, no compile, so no error for an invalid pattern.
        if !(0..x.rows()).any(|row| strings.is_valid(row)) {
            return Ok(Arc::new(StringArray::new_null(x.rows())) as ArrayRef);
        }
        let compiled = cache.compiled(pattern, FUNCTION)?;
        let mut memo = Memo::new(x.rows());
        let mut out =
            GenericStringBuilder::<i32>::with_capacity(x.rows(), strings.value_data().len());
        for row in 0..x.rows() {
            if strings.is_valid(row) {
                out.append_value(memo.get(strings.value(row), |s| extract_one(compiled, s, idx))?);
            } else {
                out.append_null();
            }
        }
        return Ok(Arc::new(out.finish()) as ArrayRef);
    }
    let mut out = Vec::with_capacity(x.rows());
    for row in 0..x.rows() {
        let (Some(source), Some(pattern)) = (
            strings.is_valid(row).then(|| strings.value(row)),
            operand(&patterns, row),
        ) else {
            out.push(None);
            continue;
        };
        let Some(idx) = idx_at(&idxs, row).or(if with_idx { None } else { Some(1) }) else {
            out.push(None);
            continue;
        };
        let compiled = cache.compiled(pattern, FUNCTION)?;
        out.push(Some(extract_one(compiled, source, idx)?));
    }
    Ok(Arc::new(StringArray::from(out)) as ArrayRef)
}

/// `regexp_extract` of one value: group `idx` of the first match, `""` without one.
fn extract_one(compiled: &Kept, source: &str, idx: i32) -> Result<String, KrishivError> {
    let found = compiled.captures_at(source, 0)?;
    // The index is validated only once the pattern matched (as in
    // Spark): a non-matching input never raises.
    Ok(match found.as_ref() {
        Some(groups) => {
            let group = compiled.group(idx)?;
            groups.get(group).map_or_else(String::new, str::to_owned)
        }
        None => String::new(),
    })
}

/// `regexp_extract_all(str, regexp[, idx])` over a batch: group `idx` of
/// every match, an `array<string>` (NULL in, NULL out). The list holds
/// nullable `Utf8View` items under the field `element` (Spark's
/// `ArrayType(subject.dataType)`).
fn extract_all_column(x: &Inputs<'_>, with_idx: bool) -> Result<ArrayRef, KrishivError> {
    const FUNCTION: &str = "`regexp_extract_all`";
    let strings = x.strings(0)?;
    let patterns = x.str(1)?;
    let idxs = with_idx.then(|| x.int(2)).transpose()?;
    let mut cache = Cache::default();
    let item = Field::new("element", DataType::Utf8View, true);
    let mut builder = ListBuilder::new(StringViewBuilder::new()).with_field(Arc::new(item));
    let mut total = 0usize;
    for row in 0..x.rows() {
        let (Some(source), Some(pattern)) = (
            strings.is_valid(row).then(|| strings.value(row)),
            operand(&patterns, row),
        ) else {
            builder.append(false);
            continue;
        };
        let Some(idx) = idx_at(&idxs, row).or(if with_idx { None } else { Some(1) }) else {
            builder.append(false);
            continue;
        };
        let compiled = cache.compiled(pattern, FUNCTION)?;
        let pieces = extract_all(compiled, source, idx)?;
        // Every match adds at most its text and an offset; bound the batch
        // as `split` does.
        total = total.saturating_add(source.len());
        if total.saturating_add(pieces.len()) > i32::MAX as usize {
            return Err(UnableToAcquireMemory {
                requested_bytes: total.to_string(),
                received_bytes: "0".to_owned(),
            }
            .into());
        }
        for p in &pieces {
            builder.values().append_value(p);
        }
        builder.append(true);
    }
    Ok(Arc::new(builder.finish()) as ArrayRef)
}

/// `regexp_count(str, regexp)`: the number of `find` iterations.
fn count(x: &Inputs<'_>) -> Result<ArrayRef, KrishivError> {
    const FUNCTION: &str = "`regexp_count`";
    let strings = x.strings(0)?;
    let patterns = x.str(1)?;
    let mut cache = Cache::default();
    let mut out = Vec::with_capacity(x.rows());
    for row in 0..x.rows() {
        let (Some(source), Some(pattern)) = (
            strings.is_valid(row).then(|| strings.value(row)),
            operand(&patterns, row),
        ) else {
            out.push(None);
            continue;
        };
        let compiled = cache.compiled(pattern, FUNCTION)?;
        let n = find_all(compiled, source)?.len();
        out.push(Some(i32::try_from(n).unwrap_or(i32::MAX)));
    }
    Ok(Arc::new(Int32Array::from(out)) as ArrayRef)
}

/// The 1-based position of byte `at` in `text`, in code points.
fn code_point_position(text: &str, at: usize) -> i32 {
    let points = text[..at].chars().count();
    i32::try_from(points + 1).unwrap_or(i32::MAX)
}

/// `regexp_instr(str, regexp[, idx])`: the 1-based position, in code
/// points, of the start of the first match; 0 when the pattern did not
/// match. `idx` is never read beyond its NULL.
fn instr(x: &Inputs<'_>, with_idx: bool) -> Result<ArrayRef, KrishivError> {
    const FUNCTION: &str = "`regexp_instr`";
    let strings = x.strings(0)?;
    let patterns = x.str(1)?;
    let idxs = with_idx.then(|| x.int(2)).transpose()?;
    let mut cache = Cache::default();
    let mut out = Vec::with_capacity(x.rows());
    for row in 0..x.rows() {
        let (Some(source), Some(pattern)) = (
            strings.is_valid(row).then(|| strings.value(row)),
            operand(&patterns, row),
        ) else {
            out.push(None);
            continue;
        };
        if with_idx && idx_at(&idxs, row).is_none() {
            out.push(None);
            continue;
        }
        let compiled = cache.compiled(pattern, FUNCTION)?;
        let found = find_at(compiled, source, 0)?;
        out.push(Some(
            found.map_or(0, |((start, _), _)| code_point_position(source, start)),
        ));
    }
    Ok(Arc::new(Int32Array::from(out)) as ArrayRef)
}

/// `regexp_substr(str, regexp)`: the first match, or NULL when the pattern
/// did not match (an empty match is NULL too, as in Spark).
fn substr(x: &Inputs<'_>) -> Result<ArrayRef, KrishivError> {
    const FUNCTION: &str = "`regexp_substr`";
    let strings = x.strings(0)?;
    let patterns = x.str(1)?;
    let mut cache = Cache::default();
    let mut out: Vec<Option<String>> = Vec::with_capacity(x.rows());
    for row in 0..x.rows() {
        let (Some(source), Some(pattern)) = (
            strings.is_valid(row).then(|| strings.value(row)),
            operand(&patterns, row),
        ) else {
            out.push(None);
            continue;
        };
        let compiled = cache.compiled(pattern, FUNCTION)?;
        let found = find_at(compiled, source, 0)?;
        out.push(match found {
            Some(((start, end), _)) if start != end => Some(source[start..end].to_owned()),
            _ => None,
        });
    }
    Ok(Arc::new(StringArray::from(out)) as ArrayRef)
}

/// Spark `split` around the matches of `compiled` in `s` (Java
/// `Pattern.split` semantics, with Spark's `limit == 0` mapped to `-1`):
/// at most `limit` pieces when `limit > 0` (the last holds the rest),
/// otherwise as many as there are, keeping trailing empty pieces.
fn split_pattern(compiled: &Compiled, s: &str, limit: i32) -> Result<Vec<String>, KrishivError> {
    let spans = find_all(compiled, s)?;
    let limited = limit > 0;
    let cap = usize::try_from(limit).unwrap_or(usize::MAX).max(1);
    let mut parts = Vec::new();
    let mut index = 0;
    for (start, end) in spans {
        if !limited || parts.len() < cap - 1 {
            if index == 0 && start == 0 && start == end {
                // A leading empty match splits nothing (as in Java).
                continue;
            }
            parts.push(s[index..start].to_owned());
            index = end;
        } else if parts.len() == cap - 1 {
            parts.push(s[index..].to_owned());
            index = s.len();
        }
    }
    if index == 0 {
        // No match found (a skipped leading empty does not count).
        return Ok(vec![s.to_owned()]);
    }
    if !limited || parts.len() < cap {
        parts.push(s[index..].to_owned());
    }
    Ok(parts)
}

/// Spark `split` of a non-empty `s` by the empty pattern: one piece per
/// character. With `0 < limit < chars`, the last piece holds the rest from
/// Spark 4.1; before it (`truncate`), the rest is dropped.
fn split_empty(s: &str, limit: i32, truncate: bool) -> Vec<String> {
    let chars: Vec<&str> = {
        let mut out = Vec::new();
        let mut rest = s;
        while let Some(c) = rest.chars().next() {
            let (head, tail) = rest.split_at(c.len_utf8());
            out.push(head);
            rest = tail;
        }
        out
    };
    let count = match usize::try_from(limit) {
        Ok(n) if n > 0 && n < chars.len() => n,
        _ => chars.len(),
    };
    if truncate {
        return chars[..count].iter().map(ToString::to_string).collect();
    }
    // `s` is non-empty, so `count >= 1`.
    let mut parts: Vec<String> = chars[..count.saturating_sub(1)]
        .iter()
        .map(ToString::to_string)
        .collect();
    parts.push(chars[count.saturating_sub(1)..].concat());
    parts
}

/// The pieces of Spark `split(s, pattern, limit)`: the empty-pattern form
/// for a non-empty `s` and an empty Java `pattern`, else [`split_pattern`].
fn split_pieces(
    s: &str,
    pattern: &str,
    compiled: &Compiled,
    limit: i32,
    truncate: bool,
) -> Result<Vec<String>, KrishivError> {
    if !s.is_empty() && pattern.is_empty() {
        return Ok(split_empty(s, limit, truncate));
    }
    split_pattern(compiled, s, limit)
}

/// A Java regex delimiter split for `str_to_map`: the pattern compiles
/// once, then splits every row's text with Spark's limit semantics (as
/// [`split_pieces`]). An invalid pattern is
/// `INVALID_PARAMETER_VALUE.PATTERN`, as for `split`.
pub(super) struct Splitter {
    pattern: String,
    compiled: Compiled,
    truncate: bool,
}

impl Splitter {
    /// Compiles the Java regex `pattern` for [`Self::split`]; `truncate` is
    /// Spark's empty-pattern rule before 4.1.
    pub(super) fn new(pattern: &str, truncate: bool) -> Result<Self, KrishivError> {
        Ok(Self {
            pattern: pattern.to_owned(),
            compiled: Compiled::new(pattern, "`str_to_map`")?,
            truncate,
        })
    }

    /// Splits `s` with Spark's limit semantics.
    pub(super) fn split(&self, s: &str, limit: i32) -> Result<Vec<String>, KrishivError> {
        split_pieces(s, &self.pattern, &self.compiled, limit, self.truncate)
    }
}

/// Spark `split(str, pattern[, limit])` over a column: one row per input,
/// NULL in for NULL out. `limit` holds one entry per row (`None` is NULL).
/// The pattern compiles once per call.
///
/// The list holds non-nullable `Utf8` items under the field `item`, as
/// Spark's `array<string>` reads here. The empty pattern follows Spark 4.1
/// and later.
///
/// # Errors
/// `limit` differs in length from the input, the pattern is invalid, or splitting
/// hits the regex backtrack limit.
pub fn split_regex(
    input: &StringArray,
    pattern: &str,
    limit: &[Option<i32>],
) -> Result<ListArray, KrishivError> {
    const FUNCTION: &str = "`split`";
    if limit.len() != input.len() {
        return Err(internal(format!(
            "split_regex: {} limits for {} rows",
            limit.len(),
            input.len()
        )));
    }
    let compiled = Compiled::new(pattern, FUNCTION)?;
    let values = GenericStringBuilder::<i32>::new();
    let item = Field::new("item", DataType::Utf8, false);
    let mut builder = ListBuilder::new(values).with_field(Arc::new(item));
    let mut total = 0_usize;
    for (row, lim) in limit.iter().enumerate() {
        let (Some(s), Some(lim)) = (input.is_valid(row).then(|| input.value(row)), *lim) else {
            builder.append(false);
            continue;
        };
        let pieces = split_pieces(s, pattern, &compiled, lim, false)?;
        // The pieces cover at most the input; each list element adds offsets.
        total = total.saturating_add(s.len());
        if total.saturating_add(pieces.len()) > i32::MAX as usize {
            return Err(UnableToAcquireMemory {
                requested_bytes: total.to_string(),
                received_bytes: "0".to_owned(),
            }
            .into());
        }
        for p in &pieces {
            builder.values().append_value(p);
        }
        builder.append(true);
    }
    Ok(builder.finish())
}

/// Spark `split(str, pattern[, limit])` over a batch with a pattern per
/// row: the pieces of each non-null `str` around the matches of its
/// pattern, NULL in for NULL out. The list holds non-nullable `Utf8View`
/// items under the field `element`, as Spark's `array<string>` reads here.
fn split(x: &Inputs<'_>, truncate: bool) -> Result<ArrayRef, KrishivError> {
    const FUNCTION: &str = "`split`";
    let strings = x.strings(0)?;
    let patterns = x.str(1)?;
    let limits = x.int(2)?;
    let limit_at = |row: usize| match &limits {
        Prim::Array(a) => a.is_valid(row).then(|| a.value(row)),
        Prim::Scalar(v) => *v,
    };
    let mut cache = Cache::default();
    let values = StringViewBuilder::new();
    let item = Field::new("element", DataType::Utf8View, true);
    let mut builder = ListBuilder::new(values).with_field(Arc::new(item));
    for row in 0..x.rows() {
        let (Some(source), Some(pattern), Some(limit)) = (
            strings.is_valid(row).then(|| strings.value(row)),
            operand(&patterns, row),
            limit_at(row),
        ) else {
            builder.append(false);
            continue;
        };
        let compiled = cache.compiled(pattern, FUNCTION)?;
        for p in split_pieces(source, pattern, compiled, limit, truncate)? {
            builder.values().append_value(p);
        }
        builder.append(true);
    }
    Ok(Arc::new(builder.finish()) as ArrayRef)
}

/// `regexp_extract_all(str, regexp[, idx])` over one row: group `idx`
/// (default 1) of every match, `""` for groups that took no part (as in
/// Spark). The index is validated once the pattern matched at least once.
///
/// # Errors
/// The pattern is invalid, `idx` is not one of its groups, or matching hits the
/// regex backtrack limit.
pub fn extract_all_pieces(
    pattern: &str,
    source: &str,
    idx: Option<i32>,
    function: &'static str,
) -> Result<Vec<String>, KrishivError> {
    let compiled = Compiled::new(pattern, function)?;
    extract_all(&compiled, source, idx.unwrap_or(1))
}

/// Group `idx` of every match of `compiled` in `source`.
fn extract_all(compiled: &Compiled, source: &str, idx: i32) -> Result<Vec<String>, KrishivError> {
    let re = compiled.for_input(source);
    let mut out = Vec::new();
    let mut from = Some(0);
    let mut group = None;
    while let Some(at) = from {
        let Some(caps) = re
            .captures_from_pos(source, at)
            .map_err(|e| compiled.backtrack(e))?
        else {
            break;
        };
        let Some(whole) = caps.get(0) else { break };
        let checked = match group {
            Some(g) => g,
            None => {
                let g = compiled.group(idx)?;
                group = Some(g);
                g
            }
        };
        out.push(
            caps.get(checked)
                .map_or_else(String::new, |m| m.as_str().to_owned()),
        );
        from = if whole.end() == whole.start() {
            source[whole.end()..]
                .chars()
                .next()
                .map(|c| whole.end() + c.len_utf8())
        } else {
            Some(whole.end())
        };
    }
    Ok(out)
}

/// One piece of a replacement, resolved against a pattern.
enum Part {
    Text(String),
    Group(usize),
}

/// Spark's `INVALID_REGEXP_REPLACE`, raised for any replacement Java's
/// `appendReplacement` rejects.
fn invalid_replacement(source: &str, pattern: &str, rep: &str, position: i32) -> KrishivError {
    InvalidRegexpReplace {
        source: source.to_owned(),
        pattern: pattern.to_owned(),
        replacement: rep.to_owned(),
        position: position.to_string(),
    }
    .into()
}

/// `appendReplacement`'s reading of `rep` for a pattern with `groups`
/// groups (group 0 included) named `names`; `None` where Java throws.
fn parse_replacement(rep: &str, groups: usize, names: &[(String, usize)]) -> Option<Vec<Part>> {
    let chars: Vec<char> = rep.chars().collect();
    let mut parts = Vec::new();
    let mut text = String::new();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '\\' => {
                i += 1;
                // A trailing backslash has no character to escape.
                let c = chars.get(i)?;
                text.push(*c);
                i += 1;
            }
            '$' => {
                i += 1;
                let first = *chars.get(i)?;
                if first == '{' {
                    i += 1;
                    let start = i;
                    while chars.get(i).is_some_and(char::is_ascii_alphanumeric) {
                        i += 1;
                    }
                    // An empty name, a missing `}` or an unknown name.
                    if i == start || chars.get(i) != Some(&'}') {
                        return None;
                    }
                    let name: String = chars[start..i].iter().collect();
                    i += 1;
                    let index = names.iter().find(|(n, _)| *n == name).map(|(_, g)| *g)?;
                    flush(&mut text, &mut parts);
                    parts.push(Part::Group(index));
                } else {
                    let digit = first.to_digit(10)? as usize;
                    i += 1;
                    if digit >= groups {
                        return None;
                    }
                    let mut index = digit;
                    while let Some(d) = chars.get(i).and_then(|c| c.to_digit(10)) {
                        let wider = index * 10 + d as usize;
                        if wider >= groups {
                            break;
                        }
                        index = wider;
                        i += 1;
                    }
                    flush(&mut text, &mut parts);
                    parts.push(Part::Group(index));
                }
            }
            c => {
                text.push(c);
                i += 1;
            }
        }
    }
    flush(&mut text, &mut parts);
    Some(parts)
}

fn flush(text: &mut String, parts: &mut Vec<Part>) {
    if !text.is_empty() {
        parts.push(Part::Text(std::mem::take(text)));
    }
}

/// The byte offset of UTF-16 offset `units` in `text`, `None` when it is at
/// or past the end (Java's `position < length` test, in UTF-16 units).
fn byte_offset(text: &str, units: usize) -> Option<usize> {
    let mut seen = 0;
    for (at, c) in text.char_indices() {
        if seen >= units {
            return Some(at);
        }
        seen += c.len_utf16();
    }
    None
}

/// The memo of the compiled pattern and replacement of the last row.
#[derive(Default)]
struct ReplaceCache {
    pattern: Option<(String, Rc<Kept>)>,
    replacement: Option<(String, Vec<Part>)>,
}

impl ReplaceCache {
    fn compiled(&mut self, pattern: &str) -> Result<&Kept, KrishivError> {
        const FUNCTION: &str = "`regexp_replace`";
        if self.pattern.as_ref().is_none_or(|(p, _)| p != pattern) {
            self.pattern = Some((pattern.to_owned(), compiled_on_thread(pattern, FUNCTION)?));
            self.replacement = None;
        }
        self.pattern
            .as_ref()
            .map(|(_, c)| &**c)
            .ok_or_else(|| internal("regexp_replace: no compiled pattern".to_owned()))
    }
}

/// `regexp_replace(str, regexp, rep[, position])` over a batch.
fn regexp_replace(x: &Inputs<'_>, with_position: bool) -> Result<ArrayRef, KrishivError> {
    let strings = x.strings(0)?;
    let patterns = x.str(1)?;
    let replacements = x.str(2)?;
    let positions = with_position.then(|| x.int(3)).transpose()?;
    let mut cache = ReplaceCache::default();
    let constant_position = match &positions {
        None => Some(Some(1)),
        Some(Prim::Scalar(v)) => Some(*v),
        Some(Prim::Array(_)) => None,
    };
    if let (Str::Scalar(pattern), Str::Scalar(rep), Some(position)) =
        (&patterns, &replacements, constant_position)
    {
        // One pattern, replacement and position for the batch: the result depends on the value
        // alone.
        let (Some(pattern), Some(rep), Some(position)) = (pattern, rep, position) else {
            return Ok(Arc::new(StringArray::new_null(x.rows())) as ArrayRef);
        };
        let mut memo = Memo::new(x.rows());
        let mut out =
            GenericStringBuilder::<i32>::with_capacity(x.rows(), strings.value_data().len());
        for row in 0..x.rows() {
            if !strings.is_valid(row) {
                out.append_null();
                continue;
            }
            if position < 1 {
                return Err(position_out_of_range(position));
            }
            let replaced = memo.get(strings.value(row), |s| {
                replace_row(&mut cache, s, pattern, rep, position)
            })?;
            out.append_value(replaced);
        }
        return Ok(Arc::new(out.finish()) as ArrayRef);
    }
    let mut out = Vec::with_capacity(x.rows());
    for row in 0..x.rows() {
        let source = strings.is_valid(row).then(|| strings.value(row));
        let pattern = operand(&patterns, row);
        let rep = operand(&replacements, row);
        let position = match &positions {
            Some(Prim::Array(a)) => a.is_valid(row).then(|| a.value(row)),
            Some(Prim::Scalar(v)) => *v,
            None => Some(1),
        };
        let (Some(source), Some(pattern), Some(rep), Some(position)) =
            (source, pattern, rep, position)
        else {
            out.push(None);
            continue;
        };
        if position < 1 {
            return Err(position_out_of_range(position));
        }
        out.push(Some(replace_row(
            &mut cache, source, pattern, rep, position,
        )?));
    }
    Ok(Arc::new(StringArray::from(out)) as ArrayRef)
}

/// `regexp_replace`'s `position` below 1.
fn position_out_of_range(position: i32) -> KrishivError {
    DatatypeMismatchValueOutOfRange {
        sql_expr: "\"regexp_replace\"".to_owned(),
        expr_name: "position".to_owned(),
        value_range: "(0, 2147483647]".to_owned(),
        current_value: position.to_string(),
    }
    .into()
}

/// One row: every match of `pattern` at or after the 1-based `position`
/// replaced, the text before it kept.
fn replace_row(
    cache: &mut ReplaceCache,
    source: &str,
    pattern: &str,
    rep: &str,
    position: i32,
) -> Result<String, KrishivError> {
    let start = if position == 1 {
        0
    } else {
        // `usize::try_from` cannot fail for `position >= 1`.
        match byte_offset(source, usize::try_from(position - 1).unwrap_or(usize::MAX)) {
            Some(at) => at,
            None => return Ok(source.to_owned()),
        }
    };
    cache.compiled(pattern)?;
    let Some((_, compiled)) = &cache.pattern else {
        return Err(internal("regexp_replace: no compiled pattern".to_owned()));
    };
    let (head, tail) = source.split_at(start);
    let re = compiled.for_input(tail);
    let mut out = String::with_capacity(source.len());
    out.push_str(head);
    let (mut last, mut from) = (0, 0);
    let mut parts: Option<&[Part]> = None;
    while from <= tail.len() {
        let Some(caps) = compiled.captures_at(tail, from)? else {
            break;
        };
        let Some((whole_start, whole_end)) = caps.whole() else {
            break;
        };
        let parts = match parts {
            Some(p) => p,
            None => {
                if cache.replacement.as_ref().is_none_or(|(r, _)| r != rep) {
                    let names: Vec<(String, usize)> = re
                        .capture_names()
                        .enumerate()
                        .filter_map(|(i, n)| n.map(|n| (n.to_owned(), i)))
                        .collect();
                    let parsed = parse_replacement(rep, re.captures_len(), &names)
                        .ok_or_else(|| invalid_replacement(source, pattern, rep, position))?;
                    cache.replacement = Some((rep.to_owned(), parsed));
                }
                let p = cache
                    .replacement
                    .as_ref()
                    .map(|(_, p)| p.as_slice())
                    .ok_or_else(|| internal("regexp_replace: no replacement".to_owned()))?;
                parts = Some(p);
                p
            }
        };
        out.push_str(&tail[last..whole_start]);
        for part in parts {
            match part {
                Part::Text(t) => out.push_str(t),
                Part::Group(g) => {
                    if let Some(m) = caps.get(*g) {
                        out.push_str(m);
                    }
                }
            }
        }
        last = whole_end;
        from = if whole_end == whole_start {
            match tail[whole_end..].chars().next() {
                Some(c) => whole_end + c.len_utf8(),
                None => break,
            }
        } else {
            whole_end
        };
    }
    out.push_str(&tail[last..]);
    Ok(out)
}

#[cfg(test)]
mod tests;
