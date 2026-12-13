// SPDX-License-Identifier: Apache-2.0
//! The generated builders against SQL (ADR 0063, design D6): every seed call of the committed Spark 4.3
//! function matrix that a builder can take is built twice, through the builder (`generated/dispatch.rs`) and
//! as the seed's SQL text. The two must have the same output column name, type and values. A builder
//! places the arguments as PySpark's Connect client does, so this shows it builds the call SQL builds; the
//! output name is Spark's text of the analyzed call, so a different call shows there.
//!
//! - A seed `SELECT <call> FROM <relation> [WHERE ..]` builds the builder side over
//!   `SELECT * FROM <relation> [WHERE ..]` (`agg` for an aggregate, `select` otherwise); a seed with another
//!   clause, a window, `DISTINCT`, `FILTER` or named arguments is a listed skip.
//! - The arguments are the seed's own expressions, so both sides see the same literals. A required
//!   `impl ..OrColumn` parameter gets an INT, DOUBLE or BOOLEAN literal as its Rust value ([`Typed`]), so the
//!   `i64`, `f64` and `bool` paths are compared too; a BIGINT literal there stays the seed's column. For a
//!   plain integer parameter, a literal the Rust type would send as another type (a `5L` that fits INT: the
//!   `i64` sends INT, as PySpark's `lit` does) is a listed skip.
//! - An error on both sides counts only when the fixture's Spark outcome is an error of that class; when
//!   Spark returns rows, the seed is an engine gap (a listed skip, not a pass).
//!
//! Every builder no seed compared is in the snapshot `every_generated_builder_builds_the_call_sql_builds`
//! with its reasons, so a builder that loses its comparisons shows in review.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::sync::Arc;

use krishiv_functions::signature::FunctionKind;
use krishiv_plan::{Expr, ExprNode, Literal};

use super::args::{BoolOrColumn, IntOrColumn, NumberOrColumn, sealed::Sealed};
use crate::Column;

/// Why a seed is not compared for a builder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Skip {
    /// No builder of that name (the dispatcher's fallback; the runner asks only for listed builders).
    NoBuilder,
    /// The seed has more or fewer arguments than the builder places.
    Arity,
    /// A literal-only parameter got an expression that is not a literal.
    NotLiteral,
    /// A literal the builder's Rust type would send as another type.
    Type,
    /// The seed is not one call in a `SELECT` list (an alias, several items, a window, a nested call of
    /// another function at the top).
    Shape,
    /// The call has `DISTINCT`, `FILTER`, `WITHIN GROUP` or named arguments.
    Modifier,
    /// The query has a clause other than `FROM` and `WHERE` (`GROUP BY`, `ORDER BY`, `LIMIT`, ...).
    Clause,
    /// Both sides fail the same way where Spark returns rows or another error: an engine gap, not the
    /// builder's.
    EngineGap,
}

/// A required `impl IntOrColumn` / `NumberOrColumn` / `BoolOrColumn` argument: the seed's literal as the
/// Rust value the trait takes, or its expression.
pub(crate) struct Typed {
    expr: Arc<Expr>,
}

impl Typed {
    fn literal(&self) -> Option<&Literal> {
        match &self.expr.node {
            ExprNode::Literal(l) => Some(l),
            _ => None,
        }
    }

    fn column(&self) -> Column {
        Column::new((*self.expr).clone())
    }

    /// The integer a Rust `i64` sends as this literal's type (an INT, or a BIGINT that does not fit INT).
    fn int(&self) -> Option<i64> {
        match self.literal()? {
            Literal::Integer(v) => Some(i64::from(*v)),
            Literal::Long(v) if i32::try_from(*v).is_err() => Some(*v),
            _ => None,
        }
    }
}

impl Sealed for Typed {}

impl IntOrColumn for Typed {
    fn into_column(self) -> Column {
        match self.int() {
            Some(v) => IntOrColumn::into_column(v),
            None => self.column(),
        }
    }
}

impl NumberOrColumn for Typed {
    fn into_column(self) -> Column {
        if let Some(v) = self.int() {
            return NumberOrColumn::into_column(v);
        }
        match self.literal() {
            Some(Literal::Double(v)) => NumberOrColumn::into_column(*v),
            _ => self.column(),
        }
    }
}

impl BoolOrColumn for Typed {
    fn into_column(self) -> Column {
        match self.literal() {
            Some(Literal::Boolean(v)) => BoolOrColumn::into_column(*v),
            _ => self.column(),
        }
    }
}

/// A seed call's arguments, taken in the builder's order.
#[derive(Debug)]
pub(crate) struct Args {
    items: VecDeque<Arc<Expr>>,
}

impl Args {
    fn next(&mut self) -> Result<Arc<Expr>, Skip> {
        self.items.pop_front().ok_or(Skip::Arity)
    }

    fn literal(&mut self) -> Result<Literal, Skip> {
        match &self.next()?.node {
            ExprNode::Literal(l) => Ok(l.clone()),
            _ => Err(Skip::NotLiteral),
        }
    }

    /// Whether an optional parameter is given: more arguments are left than the `later` required ones.
    fn has_optional(&self, later: usize) -> bool {
        self.items.len() > later
    }

    pub(crate) fn column(&mut self) -> Result<Column, Skip> {
        Ok(Column::new((*self.next()?).clone()))
    }

    pub(crate) fn typed(&mut self) -> Result<Typed, Skip> {
        Ok(Typed { expr: self.next()? })
    }

    pub(crate) fn opt_column(&mut self, later: usize) -> Option<Column> {
        if self.has_optional(later) {
            self.column().ok()
        } else {
            None
        }
    }

    pub(crate) fn int(&mut self) -> Result<i64, Skip> {
        match self.literal()? {
            Literal::Integer(v) => Ok(i64::from(v)),
            Literal::Long(v) if i32::try_from(v).is_err() => Ok(v),
            _ => Err(Skip::Type),
        }
    }

    pub(crate) fn opt_int(&mut self, later: usize) -> Result<Option<i64>, Skip> {
        if self.has_optional(later) {
            self.int().map(Some)
        } else {
            Ok(None)
        }
    }

    pub(crate) fn string(&mut self) -> Result<String, Skip> {
        match self.literal()? {
            Literal::String(v) => Ok(v),
            _ => Err(Skip::Type),
        }
    }

    pub(crate) fn opt_string(&mut self, later: usize) -> Result<Option<String>, Skip> {
        if self.has_optional(later) {
            self.string().map(Some)
        } else {
            Ok(None)
        }
    }

    pub(crate) fn boolean(&mut self) -> Result<bool, Skip> {
        match self.literal()? {
            Literal::Boolean(v) => Ok(v),
            _ => Err(Skip::Type),
        }
    }

    pub(crate) fn opt_boolean(&mut self, later: usize) -> Result<Option<bool>, Skip> {
        if self.has_optional(later) {
            self.boolean().map(Some)
        } else {
            Ok(None)
        }
    }

    pub(crate) fn rest_columns(&mut self) -> Vec<Column> {
        self.items
            .drain(..)
            .map(|e| Column::new((*e).clone()))
            .collect()
    }

    pub(crate) fn rest_strings(&mut self) -> Result<Vec<String>, Skip> {
        let mut out = Vec::new();
        while !self.items.is_empty() {
            out.push(self.string()?);
        }
        Ok(out)
    }
}

/// One seed: the function, the `SELECT` text and Spark's outcome with ANSI on (`None`: rows; `Some`: the
/// error class).
struct Seed {
    function: String,
    sql: String,
    spark_error: Option<String>,
}

/// The seeds of the committed Spark 4.3 function matrix that run under the base configuration.
fn seeds() -> Vec<Seed> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.3.0/function-matrix/cases");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "jsonl"))
        .collect();
    files.sort();
    let mut out = Vec::new();
    for file in files {
        let text =
            std::fs::read_to_string(&file).unwrap_or_else(|e| panic!("{}: {e}", file.display()));
        for (n, line) in text.lines().enumerate() {
            let case: serde_json::Value = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("{}:{}: {e}", file.display(), n + 1));
            let no_conf = case
                .get("conf")
                .and_then(serde_json::Value::as_object)
                .is_none_or(serde_json::Map::is_empty);
            let spark_error = case
                .pointer("/ansi_on/error/error_class")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            if let (Some(function), Some(sql), true) = (
                case.get("function").and_then(serde_json::Value::as_str),
                case.get("sql").and_then(serde_json::Value::as_str),
                no_conf,
            ) {
                out.push(Seed {
                    function: function.to_ascii_lowercase(),
                    sql: sql.to_owned(),
                    spark_error,
                });
            }
        }
    }
    out
}

/// Functions that read the query's start time: deterministic within one query, different across the two.
const QUERY_TIME: &[&str] = &[
    "curdate",
    "current_date",
    "current_time",
    "current_timestamp",
    "localtimestamp",
    "now",
];

/// The byte offset of the first top-level, case-insensitive keyword `word` in `text` (outside parentheses,
/// brackets, quotes and backquotes, between whitespace).
fn top_level(text: &str, word: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let (mut depth, mut quote) = (0_i32, None::<u8>);
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        match quote {
            Some(q) if b == b'\\' && q != b'`' => i += 1,
            Some(q) if b == q => quote = None,
            Some(_) => {}
            None => match b {
                b'\'' | b'"' | b'`' => quote = Some(b),
                b'(' | b'[' => depth += 1,
                b')' | b']' => depth -= 1,
                _ if depth == 0
                    && (i == 0 || bytes[i - 1].is_ascii_whitespace())
                    && text
                        .get(i..i + word.len())
                        .is_some_and(|w| w.eq_ignore_ascii_case(word))
                    && bytes
                        .get(i + word.len())
                        .is_none_or(u8::is_ascii_whitespace) =>
                {
                    return Some(i);
                }
                _ => {}
            },
        }
        i += 1;
    }
    None
}

/// The clauses a seed's relation may not have: the builder side reads `SELECT * FROM <relation>`.
const OTHER_CLAUSES: &[&str] = &[
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "WINDOW",
    "QUALIFY",
    "UNION",
    "EXCEPT",
    "INTERSECT",
    "MINUS",
    "CLUSTER",
    "DISTRIBUTE",
    "SORT",
    "LATERAL",
    "PIVOT",
    "UNPIVOT",
];

/// A seed's one call of its function and the relation after `FROM`, if any.
struct SeedCall {
    args: Vec<Arc<Expr>>,
    relation: Option<String>,
}

fn seed_call(seed: &Seed) -> Result<SeedCall, Skip> {
    let text = seed.sql.trim().trim_end_matches(';').trim_end();
    let select = text
        .get(..7)
        .filter(|s| s.eq_ignore_ascii_case("SELECT "))
        .map(|_| &text[7..])
        .ok_or(Skip::Shape)?;
    let (item, relation) = match top_level(select, "FROM") {
        Some(at) => {
            let relation = select[at + 4..].trim();
            if OTHER_CLAUSES
                .iter()
                .any(|c| top_level(relation, c).is_some())
            {
                return Err(Skip::Clause);
            }
            (&select[..at], Some(relation.to_owned()))
        }
        None => (select, None),
    };
    let lowered = krishiv_sql::parse_and_lower_named_expression(
        item.trim(),
        &krishiv_sql::ParserOptions::default(),
        krishiv_plan::SourceId(0),
    )
    .map_err(|_| Skip::Shape)?;
    match &lowered.node {
        ExprNode::Function(call)
            if call
                .unqualified()
                .is_some_and(|n| n.eq_ignore_ascii_case(&seed.function)) =>
        {
            if call.distinct
                || call.filter.is_some()
                || !call.within_group.is_empty()
                || call.arg_names.iter().any(Option::is_some)
            {
                return Err(Skip::Modifier);
            }
            Ok(SeedCall {
                args: call.args.clone(),
                relation,
            })
        }
        _ => Err(Skip::Shape),
    }
}

/// What one side produced: the output column name, its type and its values per batch, or the error class.
#[derive(Debug, PartialEq)]
enum Outcome {
    Rows(String, String, Option<Vec<arrow_array::ArrayRef>>),
    Empty,
    Error(String),
}

fn outcome(
    df: Result<crate::DataFrame, krishiv_common::error::KrishivError>,
    values: bool,
) -> Outcome {
    let batches = df.and_then(|df| futures::executor::block_on(df.collect()));
    match batches {
        Ok(batches) => {
            let Some(batch) = batches.iter().find(|b| b.num_rows() > 0) else {
                return Outcome::Empty;
            };
            let field = batch.schema().field(0).clone();
            Outcome::Rows(
                field.name().clone(),
                format!("{:?}", field.data_type()),
                values.then(|| {
                    batches
                        .iter()
                        .filter(|b| b.num_rows() > 0)
                        .map(|b| Arc::clone(b.column(0)))
                        .collect()
                }),
            )
        }
        Err(e) => Outcome::Error(format!("{:?}", e.error_class())),
    }
}

/// An error class written as Spark writes it (`DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`) or as its Rust
/// name (`DatatypeMismatchUnexpectedInputType`), without case, `_` or `.`.
fn class_key(class: &str) -> String {
    class
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// What one worker found: comparisons, failures and the skips per builder.
#[derive(Default)]
struct Tally {
    compared: usize,
    covered: BTreeSet<&'static str>,
    failures: Vec<String>,
    skips: BTreeMap<&'static str, BTreeMap<Skip, usize>>,
}

/// Names the analyzer handles itself, not from the registry (`krishiv_functions`' `ANALYZER_HANDLED`):
/// `like`/`ilike`/`rlike` become the operators, `grouping`/`grouping_id` are rewritten over grouping sets.
const ANALYZER_HANDLED: &[(&str, FunctionKind)] = &[
    ("like", FunctionKind::Scalar),
    ("ilike", FunctionKind::Scalar),
    ("rlike", FunctionKind::Scalar),
    ("grouping", FunctionKind::Aggregate),
    ("grouping_id", FunctionKind::Aggregate),
];

/// The builders of `function`: `(builder, reversed, zero-filled)`.
fn builders_of(function: &str) -> impl Iterator<Item = (&'static str, bool, bool)> + '_ {
    super::generated::dispatch::BUILDERS
        .iter()
        .filter(move |b| b.1 == function)
        .map(|b| (b.0, b.2, b.3))
}

fn skip(t: &mut Tally, builder: &'static str, why: Skip) {
    *t.skips.entry(builder).or_default().entry(why).or_insert(0) += 1;
}

fn run(seeds: &[Seed], kinds: &BTreeMap<&str, (FunctionKind, bool)>) -> Tally {
    use super::generated::dispatch::build;
    let session = crate::Session::new().unwrap_or_else(|e| panic!("{e}"));
    let mut t = Tally::default();
    for seed in seeds {
        let call = match seed_call(seed) {
            Ok(c) => c,
            Err(why) => {
                for (builder, _, _) in builders_of(&seed.function) {
                    skip(&mut t, builder, why);
                }
                continue;
            }
        };
        let Some(&(kind, registry_deterministic)) = kinds.get(seed.function.as_str()) else {
            if builders_of(&seed.function).next().is_some() {
                t.failures.push(format!(
                    "{}: a builder's function is not in the registry",
                    seed.function
                ));
            }
            continue;
        };
        // The two sides are two queries, so a function folded from the query's start time differs by the gap.
        let deterministic = registry_deterministic && !QUERY_TIME.contains(&seed.function.as_str());
        for (builder, reversed, zeros) in builders_of(&seed.function) {
            let mut items: VecDeque<Arc<Expr>> = call.args.iter().cloned().collect();
            if reversed {
                items.make_contiguous().reverse();
            }
            let mut a = Args { items };
            let built = match build(builder, &mut a) {
                Ok(c) if a.items.is_empty() => c,
                Ok(_) => {
                    skip(&mut t, builder, Skip::Arity);
                    continue;
                }
                Err(why) => {
                    skip(&mut t, builder, why);
                    continue;
                }
            };
            let input = match &call.relation {
                Some(r) => futures::executor::block_on(session.sql(&format!("SELECT * FROM {r}"))),
                None => futures::executor::block_on(session.sql("SELECT 1 AS one")),
            };
            let frame = input.map(|df| match kind {
                FunctionKind::Aggregate => df.agg([built]),
                _ => df.select([built]),
            });
            // A nondeterministic function compares the name and the type only.
            let left = outcome(frame, deterministic);
            let right = outcome(
                futures::executor::block_on(session.sql(&seed.sql)),
                deterministic,
            );
            let same = match (&left, &right) {
                // A zero-filled builder sends every field (`lit(0)`), so its name lists them; values and
                // type must still agree.
                (Outcome::Rows(ln, lt, lv), Outcome::Rows(rn, rt, rv)) => {
                    (zeros || ln == rn) && lt == rt && lv == rv
                }
                (Outcome::Error(l), Outcome::Error(r)) if l == r => {
                    if seed
                        .spark_error
                        .as_deref()
                        .is_some_and(|s| class_key(s) == class_key(l))
                    {
                        true
                    } else {
                        skip(&mut t, builder, Skip::EngineGap);
                        continue;
                    }
                }
                (l, r) => l == r,
            };
            t.compared += 1;
            t.covered.insert(builder);
            if !same {
                t.failures.push(format!(
                    "{builder}: `{}`\n  builder: {left:?}\n  sql:     {right:?}",
                    seed.sql
                ));
            }
        }
    }
    t
}

#[test]
fn every_generated_builder_builds_the_call_sql_builds() {
    use super::generated::dispatch::BUILDERS;
    let registry = krishiv_functions::registry::builtins();
    let kinds: BTreeMap<&str, (FunctionKind, bool)> = registry
        .functions()
        .iter()
        .map(|d| (d.name, (d.kind, d.deterministic)))
        .chain(ANALYZER_HANDLED.iter().map(|&(n, k)| (n, (k, true))))
        .collect();
    let seeds = seeds();
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get().min(8));
    let chunk = seeds.len().div_ceil(workers).max(1);
    let tallies: Vec<Tally> = std::thread::scope(|s| {
        let handles: Vec<_> = seeds
            .chunks(chunk)
            .map(|part| s.spawn(|| run(part, &kinds)))
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap_or_else(|e| std::panic::resume_unwind(e)))
            .collect()
    });
    let mut all = Tally::default();
    for t in tallies {
        all.compared += t.compared;
        all.covered.extend(t.covered);
        all.failures.extend(t.failures);
        for (builder, why) in t.skips {
            let entry = all.skips.entry(builder).or_default();
            for (k, n) in why {
                *entry.entry(k).or_insert(0) += n;
            }
        }
    }
    assert!(
        all.failures.is_empty(),
        "{} of {} seeds differ:\n{}",
        all.failures.len(),
        all.compared,
        all.failures.join("\n")
    );
    // Every builder is compared at least once, or listed here with why none of its seeds was.
    let uncovered: Vec<String> = BUILDERS
        .iter()
        .filter(|b| !all.covered.contains(b.0))
        .map(|b| match all.skips.get(b.0) {
            Some(why) => format!(
                "{}: {}",
                b.0,
                why.iter()
                    .map(|(k, n)| format!("{k:?} {n}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            None => format!("{}: no seed", b.0),
        })
        .collect();
    assert!(
        all.covered.len() * 10 >= BUILDERS.len() * 7,
        "only {} of {} builders compared",
        all.covered.len(),
        BUILDERS.len()
    );
    insta::assert_snapshot!(uncovered.join("\n"));
}

/// Every `[first, second, rest]` choice of fillers.
fn filler_triples(fillers: &[Expr]) -> impl Iterator<Item = [&Expr; 3]> {
    fillers.iter().flat_map(move |a| {
        fillers
            .iter()
            .flat_map(move |b| fillers.iter().map(move |c| [a, b, c]))
    })
}

/// Every builder, called with every arity from its required arguments to all of its optional ones
/// given, builds a call of its registry function, whether or not a seed reaches it.
#[test]
fn every_builder_builds_its_function_at_every_arity() {
    use super::generated::dispatch::{BUILDERS, build};
    let fillers = [
        Expr::column(["c"]),
        Expr::new(ExprNode::Literal(Literal::Integer(1))),
        Expr::new(ExprNode::Literal(Literal::Long(1 << 40))),
        Expr::new(ExprNode::Literal(Literal::Double(1.5))),
        Expr::new(ExprNode::Literal(Literal::String("s".to_owned()))),
        Expr::new(ExprNode::Literal(Literal::Boolean(true))),
    ];
    let mut missing = Vec::new();
    for &(builder, function, _, _) in BUILDERS {
        let mut built = false;
        for n in 0..=8 {
            // The first, second and later arguments vary apart (`regexp_extract(col, 'p', 1)`).
            for pattern in filler_triples(&fillers) {
                let items: VecDeque<Arc<Expr>> = (0..n)
                    .map(|i| Arc::new(pattern[i.min(2)].clone()))
                    .collect();
                let mut a = Args { items };
                let Ok(c) = build(builder, &mut a) else {
                    continue;
                };
                if !a.items.is_empty() {
                    continue;
                }
                // The message names the builder only: the built expression is never printed
                // (CodeQL `rust/cleartext-logging` reads a `uuid(..)` call as a secret).
                assert!(
                    format!("{:?}", c.expr).contains(&format!("{function:?}")),
                    "{builder} with {n} arguments does not call {function:?}"
                );
                built = true;
            }
        }
        if !built {
            missing.push(builder);
        }
    }
    assert!(missing.is_empty(), "never built: {missing:?}");
}

#[test]
fn top_level_keywords_skip_nested_and_quoted_text() {
    assert_eq!(top_level("f(x FROM y) FROM t", "FROM"), Some(12));
    assert_eq!(top_level("'a FROM b' FROM t", "from"), Some(11));
    assert_eq!(top_level("fromage FROM t", "FROM"), Some(8));
    assert_eq!(top_level("f(x)", "FROM"), None);
    assert_eq!(
        class_key("DATATYPE_MISMATCH.X_Y"),
        class_key("DatatypeMismatchXY")
    );
}
