// SPDX-License-Identifier: Apache-2.0
//! Expression-level differential testing against Spark 4.2 (P2-T101).
//!
//! A fixture (`tests/fixtures/spark-4.2.0/expr-differential.json`, written by
//! `tests/scripts/gen_expr_differential.py`) holds seeded random scalar expressions over one typed
//! table, with Spark's answer for each: the column's Spark type and its rows as `HiveResult`
//! prints them, or the Spark error class. Every sub-expression of a generated expression is a
//! case of its own and lists its children, so a mismatch is narrowed to a *minimal* one (a case
//! that disagrees while all of its children agree) with no second run of Spark.
//!
//! [`run`] replays the cases on an [`Evaluator`]; [`SessionEvaluator`] is `krishiv-session` under
//! the golden runner's rendering, so a row prints as the goldens do.

use std::collections::BTreeMap;
use std::fmt;
use std::io::Write;
use std::path::PathBuf;

use serde_json::Value;

use crate::golden::run::Engine as _;
use crate::golden::session_engine::SessionEngine;
use crate::golden::setup::{SessionSetup, TestKind};

/// What one expression produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expect {
    /// The column's Spark type string (`int`, `decimal(10,2)`) and one rendered cell per row.
    Rows {
        /// `DataType.simpleString`.
        schema: String,
        /// The cells, in the table's `id` order.
        rows: Vec<String>,
    },
    /// The error class the query failed with.
    Error(String),
}

impl fmt::Display for Expect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rows { schema, rows } => write!(f, "{schema} {}", rows.join(" | ")),
            Self::Error(class) => write!(f, "error {class}"),
        }
    }
}

/// One expression, with Spark's answer.
#[derive(Debug, Clone)]
pub struct Case {
    /// The expression's SQL.
    pub sql: String,
    /// `spark.sql.ansi.enabled` for the case.
    pub ansi: bool,
    /// The SQL of the direct sub-expressions (cases of the same `ansi`).
    pub kids: Vec<String>,
    /// Spark's answer.
    pub expect: Expect,
    /// When the expression errors: the error class each erroring row raises on its own
    /// (`rowErrors`). With errors on several rows Spark reports whichever its plan reaches
    /// first: all rows of one projection over a `VALUES` table while optimizing, the first
    /// task to fail over a scan, which varies between runs. So the engine's error agrees when
    /// it is any of these (Spark 4.2.0, checked 2026-11-06).
    pub row_errors: Vec<String>,
}

impl Case {
    /// Whether `got` is Spark's answer: the same rows or error class, or the error class of
    /// one of the erroring rows ([`Self::row_errors`]).
    #[must_use]
    pub fn agrees(&self, got: &Expect) -> bool {
        *got == self.expect
            || matches!(
                (&self.expect, got),
                (Expect::Error(_), Expect::Error(class)) if self.row_errors.contains(class)
            )
    }
}

/// A parsed fixture.
#[derive(Debug, Clone)]
pub struct Fixture {
    /// The statement that creates the table `t` the expressions read.
    pub setup: String,
    /// `spark.sql.session.timeZone` the answers were taken under, when the fixture sets one.
    pub time_zone: Option<String>,
    /// All cases: roots and their sub-expressions.
    pub cases: Vec<Case>,
}

fn str_field<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing string field `{key}`"))
}

impl Fixture {
    /// Parses the generator's JSON.
    ///
    /// # Errors
    /// When the text is not JSON or a case lacks a field.
    pub fn parse(text: &str) -> Result<Self, String> {
        let v: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let setup = str_field(&v, "setup")?.to_owned();
        let raw = v
            .get("cases")
            .and_then(Value::as_array)
            .ok_or("missing `cases`")?;
        let mut cases = Vec::with_capacity(raw.len());
        for c in raw {
            let expect = if let Some(class) = c.get("error").and_then(Value::as_str) {
                Expect::Error(class.to_owned())
            } else {
                let rows = c
                    .get("rows")
                    .and_then(Value::as_array)
                    .ok_or("case without rows or error")?
                    .iter()
                    .map(|r| r.as_str().map(str::to_owned).ok_or("row is not text"))
                    .collect::<Result<Vec<_>, _>>()?;
                Expect::Rows {
                    schema: str_field(c, "schema")?.to_owned(),
                    rows,
                }
            };
            let kids = c
                .get("kids")
                .and_then(Value::as_array)
                .map(|k| {
                    k.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            let row_errors = c
                .get("rowErrors")
                .and_then(Value::as_array)
                .map(|k| {
                    k.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            cases.push(Case {
                sql: str_field(c, "sql")?.to_owned(),
                ansi: c.get("ansi").and_then(Value::as_bool).unwrap_or(true),
                kids,
                expect,
                row_errors,
            });
        }
        let time_zone = v.get("timeZone").and_then(Value::as_str).map(str::to_owned);
        Ok(Self {
            setup,
            time_zone,
            cases,
        })
    }
}

/// Runs one expression of the table `t`.
pub trait Evaluator {
    /// The expression's rows (ordered by `id`) or error class under the given ANSI mode.
    fn eval(&mut self, sql: &str, ansi: bool) -> Expect;
}

/// A case whose answer differs from Spark's while every child's agrees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    /// The expression.
    pub sql: String,
    /// The ANSI mode it ran under.
    pub ansi: bool,
    /// Spark's answer.
    pub spark: Expect,
    /// The engine's answer.
    pub got: Expect,
}

impl Mismatch {
    /// The stable key a known-failure list uses: `ansi|sql`.
    #[must_use]
    pub fn key(&self) -> String {
        format!("{}|{}", u8::from(self.ansi), self.sql)
    }
}

/// Whether a cell of Spark's answer is a day number that wrapped past the `int` range: a date
/// outside years 1 to 9999 (`-5877611-08-19`, `+10000-01-01`), or a day difference larger than
/// any two valid dates can have (the span of 0001-01-01 to 9999-12-31 is 3,652,058 days).
fn is_wrapped_day_value(cell: &str) -> bool {
    let signed_date = cell.starts_with(['+', '-'])
        && cell.chars().nth(1).is_some_and(|c| c.is_ascii_digit())
        && cell[1..].contains('-');
    signed_date
        || cell
            .parse::<i64>()
            .is_ok_and(|v| v.unsigned_abs() > 3_700_000)
}

/// Whether `m` is the divergence ADR 0023 records (owner decision, 2026-10-18): `date_add`,
/// `date_sub` and `datediff` past the `int` day range wrap silently in Spark, in both ANSI modes,
/// and raise `ARITHMETIC_OVERFLOW` under ANSI here (`try_*` gives NULL; with ANSI off the wrap is
/// kept). With all-literal arguments Spark raises a bare `ArithmeticException` instead of wrapping.
/// Such a mismatch is not reported, so a seeded nightly run does not find a new variant of it
/// every day; a parent of such a case is already left out, as for any mismatching child.
///
/// When Spark returned rows the mismatch must be a wrap: Spark's rows hold a wrapped day value
/// ([`is_wrapped_day_value`]; an in-range day cannot overflow), and the engine's own ANSI-off
/// answer to the same expression equals them. An `ARITHMETIC_OVERFLOW` that is not about the
/// `int` range (a real bug in the function) is therefore still reported.
fn documented_divergence(m: &Mismatch, ev: &mut dyn Evaluator) -> bool {
    if nullif_hoisted_error(m, ev) {
        return true;
    }
    let date_arith = ["date_add(", "date_sub(", "datediff("]
        .iter()
        .any(|f| m.sql.contains(f));
    if !(m.ansi && date_arith)
        || !matches!(&m.got, Expect::Error(class) if class == "ARITHMETIC_OVERFLOW")
    {
        return false;
    }
    match &m.spark {
        Expect::Rows { rows, .. } => {
            rows.iter().any(|cell| is_wrapped_day_value(cell)) && ev.eval(&m.sql, false) == m.spark
        }
        Expect::Error(class) => class == "ArithmeticException",
    }
}

/// Whether `m` is Spark evaluating the repeated first argument of `NULLIF` ahead of a short circuit.
/// Spark rewrites `nullif(a, b)` to `if(a = b, null, a)` with `a` as a common expression that it
/// computes for every row before the enclosing `AND`/`OR`/`BETWEEN` decides anything (Spark 4.2.0,
/// 2026-12-16: `(false AND nullif(m % m, m % i) = 0)` raises `REMAINDER_BY_ZERO` on the row where
/// `m` is 0, while `(false AND (m % m) = 0)` is `false`). The engine evaluates lazily and answers
/// rows. Only that shape is skipped: Spark raised, the engine answered rows, and the first argument
/// of some `nullif(` of the expression, evaluated alone on the engine, raises the very class Spark
/// reported. That proves the error comes from the hoisted argument; Spark rows against engine rows,
/// a different error, or an error from another part of the expression are still reported.
fn nullif_hoisted_error(m: &Mismatch, ev: &mut dyn Evaluator) -> bool {
    let (Expect::Error(class), Expect::Rows { .. }) = (&m.spark, &m.got) else {
        return false;
    };
    // The hoist only matters under a short circuit: a bare `nullif(m % m, 1)` raises in both engines.
    let upper = m.sql.to_ascii_uppercase();
    if !(upper.contains(" AND ") || upper.contains(" OR ") || upper.contains(" BETWEEN ")) {
        return false;
    }
    nullif_first_args(&m.sql)
        .iter()
        .any(|a| matches!(ev.eval(a, m.ansi), Expect::Error(c) if &c == class))
}

/// The first argument of every `nullif(a, b)` in `sql`: the text up to the top-level comma,
/// skipping string literals and nested parentheses.
fn nullif_first_args(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut from = 0;
    while let Some(i) = sql[from..].find("nullif(") {
        let start = from + i + "nullif(".len();
        from = start;
        let (mut depth, mut quote) = (0usize, None::<char>);
        for (off, c) in sql[start..].char_indices() {
            match (quote, c) {
                (Some(q), c) if c == q => quote = None,
                (None, '\'' | '"') => quote = Some(c),
                (None, '(') => depth += 1,
                (None, ')') if depth == 0 => break,
                (None, ')') => depth -= 1,
                (None, ',') if depth == 0 => {
                    out.push(sql[start..start + off].trim().to_owned());
                    break;
                }
                // Inside a literal, or any other character.
                _ => {}
            }
        }
    }
    out
}

#[cfg(test)]
mod nullif_tests {
    use super::*;

    /// Raises `REMAINDER_BY_ZERO` for any expression holding `% m` with no other text, else rows.
    struct Fake;
    impl Evaluator for Fake {
        fn eval(&mut self, sql: &str, _ansi: bool) -> Expect {
            if sql == "m % m" {
                Expect::Error("REMAINDER_BY_ZERO".into())
            } else {
                Expect::Rows {
                    schema: "int".into(),
                    rows: vec!["1".into()],
                }
            }
        }
    }

    fn mismatch(sql: &str, class: &str) -> Mismatch {
        Mismatch {
            sql: sql.into(),
            ansi: true,
            spark: Expect::Error(class.into()),
            got: Expect::Rows {
                schema: "int".into(),
                rows: vec!["1".into()],
            },
        }
    }

    #[test]
    fn first_args_are_split_at_the_top_level_comma() {
        assert_eq!(
            nullif_first_args("(false AND nullif(f(m, 1) % 'a,)', m % i) = 0) OR nullif(x, y) = 1"),
            ["f(m, 1) % 'a,)'", "x"]
        );
    }

    #[test]
    fn the_hoisted_first_argument_is_skipped() {
        let m = mismatch("(false AND nullif(m % m, m % i) = 0)", "REMAINDER_BY_ZERO");
        assert!(nullif_hoisted_error(&m, &mut Fake));
    }

    #[test]
    fn an_error_from_elsewhere_or_another_class_is_reported() {
        // The nullif argument does not raise; the error is Spark's from a sibling term.
        let m = mismatch(
            "nullif(CAST(x AS INT), 1) + CAST(y AS INT)",
            "CAST_OVERFLOW",
        );
        assert!(!nullif_hoisted_error(&m, &mut Fake));
        // No enclosing AND/BETWEEN: the engine answering rows where Spark raises is a real bug.
        let m = mismatch("nullif(m % m, 1)", "REMAINDER_BY_ZERO");
        assert!(!nullif_hoisted_error(&m, &mut Fake));
        // The argument raises, but Spark reported another class.
        let m = mismatch("(false AND nullif(m % m, 1) = 0)", "CAST_OVERFLOW");
        assert!(!nullif_hoisted_error(&m, &mut Fake));
    }
}

/// The Spark release the fixture's answers come from (the nightly generates them with `pyspark==4.2.0`):
/// the engine answers under that release's profile, not its own default (4.3).
const ORACLE_TAG: &str = "v4.2.0";

/// Replays every case and returns the minimal mismatches, sorted by key, without the
/// documented divergences (the ADR 0023 date arithmetic overflow, see `documented_divergence`).
pub fn run(fixture: &Fixture, ev: &mut dyn Evaluator) -> Vec<Mismatch> {
    let mut bad: BTreeMap<(&str, bool), Option<Expect>> = BTreeMap::new();
    for c in &fixture.cases {
        let got = ev.eval(&c.sql, c.ansi);
        bad.insert((&c.sql, c.ansi), (!c.agrees(&got)).then_some(got));
    }
    let mut out: Vec<Mismatch> = fixture
        .cases
        .iter()
        .filter_map(|c| {
            let got = bad.get(&(c.sql.as_str(), c.ansi))?.clone()?;
            let kid_bad = c
                .kids
                .iter()
                .any(|k| bad.get(&(k.as_str(), c.ansi)).is_some_and(Option::is_some));
            (!kid_bad).then(|| Mismatch {
                sql: c.sql.clone(),
                ansi: c.ansi,
                spark: c.expect.clone(),
                got,
            })
        })
        .collect();
    out.retain(|m| !documented_divergence(m, ev));
    out.sort_by_key(Mismatch::key);
    out.dedup_by_key(|m| m.key());
    out
}

/// `krishiv-session` as an [`Evaluator`].
#[derive(Debug)]
pub struct SessionEvaluator {
    engine: SessionEngine,
    ansi: Option<bool>,
}

impl SessionEvaluator {
    /// A session with the fixture's table.
    ///
    /// # Errors
    /// When the session or the table's setup statement fails.
    pub fn new(setup: &str) -> Result<Self, String> {
        let mut engine = SessionEngine::new()
            .map_err(|e| e.message)?
            .with_tag(ORACLE_TAG);
        engine
            .reset(&SessionSetup::plain(TestKind::Regular))
            .map_err(|e| e.message)?;
        engine.execute(setup).map_err(|e| e.message)?;
        Ok(Self { engine, ansi: None })
    }
}

impl SessionEvaluator {
    /// Like [`SessionEvaluator::new_materialized`] for a fixture, with the session time zone the
    /// fixture's answers were taken under set *before* the setup runs, so the table's timestamps
    /// are read in that zone.
    ///
    /// # Errors
    /// When the session, the zone, the view or the copy fails.
    pub fn for_fixture(fixture: &Fixture) -> Result<Self, String> {
        let source = fixture.setup.replacen("VIEW t AS", "VIEW t_source AS", 1);
        if source == fixture.setup {
            return Err("the setup does not define the view `t`".to_owned());
        }
        let mut engine = SessionEngine::new()
            .map_err(|e| e.message)?
            .with_tag(ORACLE_TAG);
        engine
            .reset(&SessionSetup::plain(TestKind::Regular))
            .map_err(|e| e.message)?;
        if let Some(zone) = &fixture.time_zone {
            engine
                .execute(&format!("SET spark.sql.session.timeZone={zone}"))
                .map_err(|e| e.message)?;
        }
        engine.execute(&source).map_err(|e| e.message)?;
        engine
            .execute("CREATE TABLE t AS SELECT * FROM t_source")
            .map_err(|e| e.message)?;
        Ok(Self { engine, ansi: None })
    }

    /// Like [`SessionEvaluator::new`], but the table `t` is materialized once: a fixture with a
    /// large `VALUES` view would otherwise be planned again for every expression.
    ///
    /// # Errors
    /// When the session, the view or the copy fails.
    pub fn new_materialized(setup: &str) -> Result<Self, String> {
        Self::for_fixture(&Fixture {
            setup: setup.to_owned(),
            time_zone: None,
            cases: Vec::new(),
        })
    }
}

impl Evaluator for SessionEvaluator {
    fn eval(&mut self, sql: &str, ansi: bool) -> Expect {
        if self.ansi != Some(ansi) {
            let set = format!("SET spark.sql.ansi.enabled={ansi}");
            if let Err(e) = self.engine.execute(&set) {
                return Expect::Error(format!("HARNESS: {}", e.message));
            }
            self.ansi = Some(ansi);
        }
        match self
            .engine
            .execute(&format!("SELECT {sql} AS c FROM t ORDER BY id"))
        {
            Ok(out) => Expect::Rows {
                schema: out
                    .schema
                    .strip_prefix("struct<c:")
                    .and_then(|s| s.strip_suffix('>'))
                    .unwrap_or(&out.schema)
                    .to_owned(),
                rows: out.rows.into_iter().map(|r| r.join("\t")).collect(),
            },
            Err(e) => Expect::Error(
                e.class
                    .unwrap_or_else(|| format!("UNCLASSIFIED: {}", e.message)),
            ),
        }
    }
}

/// The ratchet against a known-failure list of [`Mismatch::key`]s.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Ratchet {
    /// Mismatches the list does not hold: new failures.
    pub new: Vec<String>,
    /// Listed keys that now agree with Spark (or are gone): to be removed from the list.
    pub fixed: Vec<String>,
}

/// Compares `found` with `known` (sorted keys).
#[must_use]
pub fn ratchet(found: &[Mismatch], known: &[String]) -> Ratchet {
    let keys: Vec<String> = found.iter().map(Mismatch::key).collect();
    ratchet_keys(&keys, known)
}

/// [`ratchet`] over plain keys.
#[must_use]
pub fn ratchet_keys(found: &[String], known: &[String]) -> Ratchet {
    let found: std::collections::BTreeSet<&String> = found.iter().collect();
    let known: std::collections::BTreeSet<&String> = known.iter().collect();
    Ratchet {
        new: found.difference(&known).map(|k| (*k).clone()).collect(),
        fixed: known.difference(&found).map(|k| (*k).clone()).collect(),
    }
}

/// Parses a known-failure list (a JSON array of keys).
///
/// # Errors
/// When the text is not a JSON array of strings.
pub fn parse_known(text: &str) -> Result<Vec<String>, String> {
    serde_json::from_str(text).map_err(|e| e.to_string())
}

/// Renders a known-failure list: one key per line, sorted.
#[must_use]
pub fn render_known(found: &[Mismatch]) -> String {
    let keys: Vec<String> = found.iter().map(Mismatch::key).collect();
    render_known_keys(&keys)
}

/// [`render_known`] over plain keys.
#[must_use]
pub fn render_known_keys(keys: &[String]) -> String {
    let mut sorted = keys.to_vec();
    sorted.sort();
    let mut out = String::from("[\n");
    for (n, k) in sorted.iter().enumerate() {
        let sep = if n + 1 == sorted.len() { "" } else { "," };
        out.push_str(&format!("  {}{sep}\n", Value::from(k.as_str())));
    }
    out.push_str("]\n");
    out
}

/// Usage text.
pub const USAGE: &str = "usage: expr-diff --fixture FILE [--known FILE] [--out FILE]";

/// Runs the replay for `args` (without the program name); `Ok(true)` when no mismatch is new.
///
/// # Errors
/// A usage, I/O or fixture error, as text.
pub fn cli(
    args: impl IntoIterator<Item = String>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<bool, String> {
    let (mut fixture, mut known, mut out) = (None, None, None);
    let mut args = args.into_iter();
    while let Some(flag) = args.next() {
        let v = args
            .next()
            .map(PathBuf::from)
            .ok_or_else(|| USAGE.to_owned())?;
        match flag.as_str() {
            "--fixture" => fixture = Some(v),
            "--known" => known = Some(v),
            "--out" => out = Some(v),
            _ => return Err(USAGE.to_owned()),
        }
    }
    let path = fixture.ok_or_else(|| USAGE.to_owned())?;
    let text = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let fixture = Fixture::parse(&text)?;
    let mut ev = SessionEvaluator::new(&fixture.setup)?;
    let found = run(&fixture, &mut ev);
    for m in &found {
        writeln!(
            &mut *stdout,
            "{}\n  spark: {}\n  got:   {}",
            m.key(),
            m.spark,
            m.got
        )
        .map_err(|e| e.to_string())?;
    }
    let known = match known {
        Some(p) => {
            parse_known(&std::fs::read_to_string(&p).map_err(|e| format!("{}: {e}", p.display()))?)?
        }
        None => Vec::new(),
    };
    let r = ratchet(&found, &known);
    writeln!(
        &mut *stderr,
        "{} cases, {} minimal mismatches, {} new, {} fixed",
        fixture.cases.len(),
        found.len(),
        r.new.len(),
        r.fixed.len()
    )
    .map_err(|e| e.to_string())?;
    if let Some(p) = out {
        let rows: Vec<serde_json::Value> = found
            .iter()
            .map(|m| {
                serde_json::json!({
                    "key": m.key(), "spark": m.spark.to_string(), "got": m.got.to_string(),
                    "new": r.new.contains(&m.key()),
                })
            })
            .collect();
        let text = serde_json::to_string_pretty(&rows).map_err(|e| e.to_string())?;
        std::fs::write(&p, text).map_err(|e| format!("{}: {e}", p.display()))?;
    }
    Ok(r.new.is_empty())
}
