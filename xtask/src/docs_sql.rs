// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask docs-sql [--check]`: one Markdown page per SQL function under `docs/reference/sql/`,
//! plus an index. The text (usage, examples, group, release) is Spark 4.2.0's own, dumped by
//! `tests/scripts/gen_function_docs.py` into `vendored/spark-function-docs.jsonl`; the Krishiv status,
//! determinism, kind and argument counts come from the function registry.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use krishiv_functions::registry::{Execution, FunctionDef, Registry, builtins, is_krishiv_only};
use krishiv_functions::signature::FunctionKind;
use serde::Deserialize;

/// Where the pages go, relative to the workspace root.
pub const OUT_DIR: &str = "docs/reference/sql/functions";

/// Functions whose Spark-documented example values depend on how Spark splits the `VALUES` list
/// over partitions and merges partial states. Krishiv evaluates the list in one partition, so
/// its answers can differ from the documented ones in the last digits; the page says so.
const PARTITION_NOTE_FUNCTIONS: &[&str] = &["kurtosis", "regr_sxy", "regr_r2"];
const PARTITION_NOTE: &str = "The examples' `VALUES` lists are evaluated in one partition. Spark splits such a list over partitions and merges the partial results, so its documented value can differ from Krishiv's in the last digits.";

const DOCS_JSONL: &str =
    include_str!("../../crates/krishiv-functions/vendored/spark-function-docs.jsonl");

/// The first Krishiv release of each implemented function: `<version>\t<name>` lines, sorted by
/// name (`#` starts a comment). A PR that implements a function adds its line with the release it
/// ships in; `docs-sql` fails on an implemented function without one.
const SINCE_TSV: &str = include_str!("docs_sql_since.tsv");

/// Parses [`SINCE_TSV`]-shaped text into name -> first Krishiv release.
///
/// # Errors
/// On a line without a tab, an empty field, a name listed twice or out of sorted (byte) order,
/// or a version that [`check_release`] refuses against this workspace's version.
fn parse_since(text: &str) -> Result<BTreeMap<&str, &str>, String> {
    let mut out = BTreeMap::new();
    let mut previous: Option<&str> = None;
    for (n, line) in text.lines().enumerate() {
        if line.trim().is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((version, name)) = line.split_once('\t') else {
            return Err(format!("docs_sql_since.tsv:{}: no tab in {line:?}", n + 1));
        };
        if version.is_empty() || name.is_empty() {
            return Err(format!(
                "docs_sql_since.tsv:{}: empty field in {line:?}",
                n + 1
            ));
        }
        if out.insert(name, version).is_some() {
            return Err(format!(
                "docs_sql_since.tsv:{}: {name} is listed twice",
                n + 1
            ));
        }
        if let Some(prev) = previous.filter(|p| *p > name) {
            return Err(format!(
                "docs_sql_since.tsv:{}: {name} is not in sorted order after {prev}",
                n + 1
            ));
        }
        previous = Some(name);
        check_release(version, env!("CARGO_PKG_VERSION"))
            .map_err(|e| format!("docs_sql_since.tsv:{}: {e}", n + 1))?;
    }
    Ok(out)
}

/// Parses `major.minor.patch` into numbers.
fn release_parts(v: &str) -> Option<(u32, u32, u32)> {
    let mut it = v.split('.').map(str::parse::<u32>);
    match (it.next(), it.next(), it.next(), it.next()) {
        (Some(Ok(a)), Some(Ok(b)), Some(Ok(c)), None) => Some((a, b, c)),
        _ => None,
    }
}

/// Checks one first-release value: a plain `major.minor.patch` no earlier than 0.2.0 (the first
/// release with function pages) and no later than the next minor release after `workspace`
/// (main carries the last release's version while the next one is built).
///
/// # Errors
/// When `version` is not a plain release or lies outside that range, or `workspace` does not parse.
fn check_release(version: &str, workspace: &str) -> Result<(), String> {
    let v = release_parts(version).ok_or_else(|| format!("{version:?} is not a release"))?;
    let (major, minor, _) = release_parts(workspace)
        .ok_or_else(|| format!("the workspace version {workspace:?} is not a release"))?;
    if v < (0, 2, 0) {
        return Err(format!(
            "{version} is before 0.2.0, the first release with function pages"
        ));
    }
    if (v.0, v.1) > (major, minor + 1) {
        return Err(format!(
            "{version} is later than {major}.{}.x, the next minor after the workspace version {workspace}",
            minor + 1
        ));
    }
    Ok(())
}

/// The names in the first-release table that no implemented function has, sorted.
fn stale_since<'a>(since: &BTreeMap<&'a str, &str>, implemented: &BTreeSet<&str>) -> Vec<&'a str> {
    since
        .keys()
        .copied()
        .filter(|name| !implemented.contains(name))
        .collect()
}

/// One line of the Spark documentation dump, or a function of Krishiv's own in its form.
#[derive(Debug, Deserialize)]
struct SparkDoc {
    name: String,
    registry: String,
    group: String,
    since: String,
    deprecated: String,
    usage: String,
    examples: String,
}

/// The file stem of a function's page: the name itself when it is `[a-z0-9_]+`, else `op-` and the
/// words of its symbols (`<=>` is `op-lt-eq-gt`).
#[must_use]
pub fn slug(name: &str) -> String {
    if !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return name.to_owned();
    }
    let words: Vec<String> = name
        .chars()
        .map(|c| match c {
            '!' => "bang".to_owned(),
            '%' => "percent".to_owned(),
            '&' => "amp".to_owned(),
            '*' => "star".to_owned(),
            '+' => "plus".to_owned(),
            '-' => "minus".to_owned(),
            '/' => "slash".to_owned(),
            '<' => "lt".to_owned(),
            '=' => "eq".to_owned(),
            '>' => "gt".to_owned(),
            '^' => "caret".to_owned(),
            '|' => "pipe".to_owned(),
            '~' => "tilde".to_owned(),
            ':' => "colon".to_owned(),
            '[' => "lbracket".to_owned(),
            ']' => "rbracket".to_owned(),
            c if c.is_ascii_alphanumeric() || c == '_' => c.to_ascii_lowercase().to_string(),
            c => format!("u{:x}", u32::from(c)),
        })
        .collect();
    format!("op-{}", words.join("-"))
}

/// Splits Spark's usage text into its signature (before the first ` - `) and description.
fn split_usage(usage: &str) -> (String, String) {
    let usage = usage.trim();
    match usage.split_once(" - ") {
        Some((sig, rest)) => (sig.trim().to_owned(), dedent(rest)),
        None => (String::new(), dedent(usage)),
    }
}

/// Removes the common left margin of continuation lines (Spark indents them to align with the
/// source) and trims trailing whitespace.
fn dedent(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let margin = lines
        .iter()
        .skip(1)
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.len() - l.trim_start().len())
        .min()
        .unwrap_or(0);
    let mut out = Vec::new();
    for (i, l) in lines.iter().enumerate() {
        out.push(if i == 0 {
            l.trim()
        } else {
            l.get(margin..).unwrap_or("").trim_end()
        });
    }
    out.join("\n").trim().to_owned()
}

/// Spark's example block as `(sql, result)` pairs.
fn parse_examples(block: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut sql_open = false;
    for line in block.lines() {
        let t = line.trim();
        if let Some(rest) = t.strip_prefix("> ") {
            out.push((rest.trim().to_owned(), String::new()));
            sql_open = !rest.trim_end().ends_with(';');
        } else if t.is_empty() || t.ends_with("Examples:") {
            // spacing and the heading
        } else if let Some(last) = out.last_mut() {
            if sql_open {
                last.0.push('\n');
                last.0.push_str(t);
                sql_open = !t.ends_with(';');
            } else {
                if !last.1.is_empty() {
                    last.1.push('\n');
                }
                last.1.push_str(t);
            }
        }
    }
    out
}

/// The id of a function page's `n`th example in the captured-output file.
fn example_id(name: &str, n: usize) -> String {
    format!("{}#{}", slug(name), n + 1)
}

/// The file with the engine's answers to the examples, written by `cargo xtask docs-examples`.
pub const CAPTURED: &str = "docs/reference/sql/functions/_examples.json";

fn captured_examples() -> serde_json::Value {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap_or(Path::new("."));
    std::fs::read_to_string(root.join(CAPTURED))
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or(serde_json::Value::Null)
}

/// The lines under an example's input: the engine's captured answer, the error class of a failed
/// example, a note for an answer that differs between runs, or (not yet captured) Spark's own.
fn shown_result(captured: Option<&serde_json::Value>, spark: &str) -> String {
    let Some(c) = captured else {
        return if spark.is_empty() {
            String::new()
        } else {
            format!("{spark}\n")
        };
    };
    if c.get("volatile").and_then(serde_json::Value::as_bool) == Some(true) {
        return "-- the result differs on every run\n".to_owned();
    }
    if c.get("ok").and_then(serde_json::Value::as_bool) == Some(true) {
        let rows = c.get("rows").and_then(serde_json::Value::as_array);
        return rows
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .fold(String::new(), |mut a, r| {
                a.push_str(&r.replace('\t', " | "));
                a.push('\n');
                a
            });
    }
    format!(
        "Error: {}\n",
        c.get("class")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unclassified")
    )
}

/// The characters of an answer without whitespace, sorted, for comparing against Spark's documented
/// one: row order of an unordered query, row breaks and spacing do not count, a changed digit does.
fn squash(text: &str) -> Vec<char> {
    let mut v: Vec<char> = text.chars().filter(|c| !c.is_whitespace()).collect();
    v.sort_unstable();
    v
}

/// Whether the engine's captured answer differs from the result Spark documents for the example.
/// Examples without a documented result, failed examples and volatile ones never differ.
fn differs_from_spark(captured: Option<&serde_json::Value>, spark: &str) -> bool {
    let Some(c) = captured else { return false };
    if spark.trim().is_empty()
        || spark.trim_start().starts_with('+')
        || c.get("volatile").and_then(serde_json::Value::as_bool) == Some(true)
        || c.get("ok").and_then(serde_json::Value::as_bool) != Some(true)
    {
        return false;
    }
    let ours = shown_result(Some(c), "");
    squash(&ours.replace(" | ", "\t")) != squash(spark)
}

/// The documentation of every function: Spark's dump, then the functions of Krishiv's own.
fn docs() -> Result<Vec<SparkDoc>, String> {
    let mut docs = DOCS_JSONL
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|line| {
            serde_json::from_str(line).map_err(|e| format!("spark-function-docs.jsonl: {e}"))
        })
        .collect::<Result<Vec<SparkDoc>, String>>()?;
    docs.extend(
        krishiv_functions::registry::krishiv_function_docs()
            .iter()
            .filter(|d| is_krishiv_only(d.name))
            .map(|d| SparkDoc {
                name: d.name.to_owned(),
                registry: "function".to_owned(),
                group: d.group.to_owned(),
                since: String::new(),
                deprecated: String::new(),
                usage: d.usage.to_owned(),
                examples: d.examples.to_owned(),
            }),
    );
    Ok(docs)
}

/// Every example of every function page as `(id, sql)`.
///
/// # Errors
/// When the vendored documentation dump is malformed.
pub fn examples() -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for doc in docs()? {
        for (n, (sql, _)) in parse_examples(&doc.examples).into_iter().enumerate() {
            out.push((example_id(&doc.name, n), sql));
        }
    }
    Ok(out)
}

fn kind_name(kind: FunctionKind) -> &'static str {
    match kind {
        FunctionKind::Scalar => "scalar",
        FunctionKind::Aggregate => "aggregate",
        FunctionKind::Window => "window",
        FunctionKind::Generator => "generator",
        _ => "other",
    }
}

/// Whether a function takes or returns the `TIME` type, which Spark 4.2.0 gates behind
/// `spark.sql.timeType.enabled` (SQL-2): its name says so, or an example writes a `TIME` literal.
fn uses_time_type(name: &str, examples: &[(String, String)]) -> bool {
    const NAMED: [&str; 5] = [
        "current_time",
        "make_time",
        "time",
        "to_time",
        "try_to_time",
    ];
    if name.starts_with("time_") || NAMED.contains(&name) {
        return true;
    }
    examples.iter().any(|(sql, _)| {
        let lower = sql.to_ascii_lowercase();
        lower.match_indices("time").any(|(i, _)| {
            let before = lower[..i].chars().next_back();
            let after = lower[i + 4..].trim_start();
            !before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_' || c == '\'')
                && after.starts_with('\'')
        })
    })
}

/// Names Spark lists as functions that Krishiv's parser and analyzer own as syntax (operators and
/// keywords), so the function registry has no entry for them.
fn is_syntax(name: &str) -> bool {
    !name.starts_with(|c: char| c.is_ascii_alphabetic())
        || matches!(
            name,
            "and"
                | "or"
                | "not"
                | "between"
                | "case"
                | "when"
                | "cast"
                | "in"
                | "like"
                | "ilike"
                | "rlike"
        )
}

/// Names implemented outside the function registry: the planner's built-in operators
/// (`krishiv_plan::Builtin`, e.g. `concat`, `div`), the grouping functions the analyzer lowers,
/// the table functions `range` and `sql_keywords`, `collate`, which the SQL lowering handles, and `session_window` and
/// `window_time`, which the analyzer rewrites (`analyzer/time_window.rs`).
fn plan_owned(name: &str) -> bool {
    krishiv_plan::Builtin::from_name(name).is_some()
        || matches!(
            name.to_ascii_lowercase().as_str(),
            "grouping"
                | "grouping_id"
                | "range"
                | "sql_keywords"
                | "collate"
                | "window"
                | "session_window"
                | "window_time"
        )
}

fn status(name: &str, def: Option<&FunctionDef>) -> &'static str {
    match def {
        None if is_syntax(name) => "Implemented (SQL syntax)",
        None if plan_owned(name) => "Implemented",
        None => "Not implemented yet",
        Some(d) if matches!(d.execution, Execution::Cast) => "Implemented (rewritten to a `CAST`)",
        Some(_) => "Implemented",
    }
}

/// Spark's usage text links with HTML (`<a href="url">text</a>`), which a Markdown page shows as
/// written: the tag and the whole address as one unbreakable word (a phone page scrolled sideways
/// on it). Each becomes a Markdown link, or with `markdown` false its text alone (a page's
/// description line is plain text). A backslash and the brackets of the text are escaped outside
/// its code spans, an address with a parenthesis or a space goes in `<...>`, and an angle bracket
/// of an address is percent-encoded.
fn html_links(desc: &str, markdown: bool) -> String {
    const OPEN: &str = "<a href=\"";
    let mut out = String::with_capacity(desc.len());
    let mut rest = desc;
    while let Some(start) = rest.find(OPEN) {
        let Some((url, tail)) = rest[start + OPEN.len()..].split_once("\">") else {
            break;
        };
        let Some((text, tail)) = tail.split_once("</a>") else {
            break;
        };
        out.push_str(&rest[..start]);
        if markdown {
            // A bracket in the text, or a parenthesis or a space in the address, would end the
            // link early, and an angle bracket in the address would end its `<...>` form.
            let text = link_text(text);
            let url = url.replace('<', "%3C").replace('>', "%3E");
            if url.contains(['(', ')', ' ']) {
                let _ = write!(out, "[{text}](<{url}>)");
            } else {
                let _ = write!(out, "[{text}]({url})");
            }
        } else {
            out.push_str(text);
        }
        rest = tail;
    }
    out.push_str(rest);
    out
}

/// The text of a Markdown link: a backslash, then each bracket, gets a backslash before it, so
/// none of them ends the link or reads as an escape. Inside a code span (between two single
/// backquotes) a backslash is shown as written and a bracket ends nothing, so nothing is escaped
/// there; a text whose backquotes do not pair up that simply has no span left alone.
fn link_text(text: &str) -> String {
    let spans = text.matches('`').count().is_multiple_of(2) && !text.contains("``");
    let mut out = String::with_capacity(text.len() + 4);
    for (i, piece) in text.split('`').enumerate() {
        if i > 0 {
            out.push('`');
        }
        if spans && i % 2 == 1 {
            out.push_str(piece);
        } else {
            out.push_str(
                &piece
                    .replace('\\', "\\\\")
                    .replace('[', "\\[")
                    .replace(']', "\\]"),
            );
        }
    }
    out
}

/// A page's description: the first sentence of Spark's usage text, else a line naming the function.
fn description_of(name: &str, desc: &str) -> String {
    let flat = desc.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut first = flat.as_str();
    // The first sentence: stop at ". " but never inside backticks or after an ellipsis.
    for (i, _) in flat.match_indices(". ") {
        let head = &flat[..=i];
        if head.matches('`').count() % 2 == 0 && !head.ends_with("..") {
            first = head;
            break;
        }
    }
    let first = first.trim();
    if first.is_empty() {
        format!("The Spark SQL function {name}: syntax, examples and Krishiv's status.")
    } else {
        first.trim_end_matches(['"', ',']).to_owned()
    }
}

/// The two rows of the details table that say what a call takes and whether it repeats.
fn arguments_and_determinism(m: &mut String, arity: &str, deterministic: Option<bool>) {
    let args = match arity.trim() {
        "" => "-".to_owned(),
        args => args.replace('|', "\\|"),
    };
    let _ = writeln!(m, "| Arguments | {args} |");
    if let Some(d) = deterministic {
        let _ = writeln!(m, "| Deterministic | {} |", if d { "yes" } else { "no" });
    }
}

fn page(
    doc: &SparkDoc,
    reg: &Registry,
    captured: &serde_json::Value,
    groups: &BTreeMap<String, Vec<String>>,
    since: &BTreeMap<&str, &str>,
) -> Result<String, String> {
    let def = match reg.lookup(&doc.name, krishiv_functions::signature::SparkProfile::V4_2) {
        krishiv_functions::registry::Lookup::Found(d) => Some(d),
        _ => None,
    };
    let (sig, desc) = split_usage(&doc.usage);
    let spark = reg.spark_function(&doc.name);
    let mut m =
        crate::docs_ext::hidden_front_matter(&description_of(&doc.name, &html_links(&desc, false)));
    let desc = html_links(&desc, true);
    let _ = write!(
        m,
        "# `{}`\n\n<!-- @generated by `cargo xtask docs-sql`; do not edit. -->\n\n\
         [All SQL functions](index.md)\n\n",
        doc.name
    );
    if !desc.is_empty() {
        let _ = write!(m, "{desc}\n\n");
    }
    let implemented = def.is_some() || is_syntax(&doc.name) || plan_owned(&doc.name);
    let added = if implemented {
        Some(since.get(doc.name.as_str()).copied().ok_or_else(|| {
            format!(
                "{} is implemented but has no line in xtask/src/docs_sql_since.tsv; add \
                 `<release it ships in>\\t{}`",
                doc.name, doc.name
            )
        })?)
    } else {
        None
    };
    let krishiv = added.map_or_else(
        || "not available in Krishiv yet".to_owned(),
        |v| format!("Krishiv {v} and above"),
    );
    let own = is_krishiv_only(&doc.name);
    if own {
        let _ = write!(m, "**Applies to:** {krishiv}. Not in Spark.\n\n");
    } else {
        let spark_line = spark.map_or_else(
            || doc.since.clone(),
            |s| format!("{} and later", s.since.line()),
        );
        let _ = write!(m, "**Applies to:** {krishiv}. Spark: {spark_line}.\n\n");
    }
    let examples = parse_examples(&doc.examples);
    if implemented && uses_time_type(&doc.name, &examples) {
        m.push_str(
            "**Note.** The `TIME` type is off by default in Spark 4.2.0 and in Krishiv. Examples that use \
             it fail with `UNSUPPORTED_TIME_TYPE` until `spark.sql.timeType.enabled` is set to \
             `true`.\n\n",
        );
    }
    if doc.name == "version" && implemented {
        m.push_str(
            "**Note.** Spark returns its version and a git revision (`4.2.0 <40-character hash>`). \
             Krishiv returns the Spark version it runs as, `4.2.0`, with no revision.\n\n",
        );
    }
    if matches!(
        doc.name.as_str(),
        "tuple_sketch_agg_double" | "tuple_sketch_agg_integer"
    ) && implemented
    {
        m.push_str(
            "**Note.** Krishiv plans every aggregate as a partial and a final stage, so the final stage always \
             merges the partial sketches and cuts the result to 2^`lgNomEntries` entries. Spark cuts the result \
             only after a merge, so over a single partition (`range(100)` with `lgNomEntries` 5) it keeps every \
             retained entry (51 at theta 0.3564956426418521) where Krishiv keeps fewer (the sketch bytes, \
             `tuple_sketch_estimate_*` and `tuple_sketch_theta_*` differ). Over several partitions the results \
             are the same, `lgNomEntries` 4 included.\n\n",
        );
    }
    if doc.name.starts_with("kll_sketch_to_string_") && implemented {
        m.push_str(
            "**Note.** The text matches Spark line for line for a sketch that has not left exact mode. In \
             estimation mode the levels, retained items and compact size are those of Krishiv's sketch, which \
             differ from Spark's, and two runs of one query can differ from each other.\n\n",
        );
    }
    if !sig.is_empty() {
        let _ = write!(m, "## Syntax\n\n```text\n{sig}\n```\n\n");
    }
    if !doc.deprecated.trim().is_empty() {
        let _ = write!(m, "**Deprecated.** {}\n\n", doc.deprecated.trim());
    }
    m.push_str("## Details\n\n| | |\n|---|---|\n");
    let _ = writeln!(m, "| Krishiv | {} |", status(&doc.name, def));
    if !doc.group.is_empty() {
        let _ = writeln!(m, "| Group | `{}` |", doc.group);
    }
    let kind = def
        .map(|d| d.kind)
        .or_else(|| spark.and_then(|s| s.kind))
        .map_or("unknown", kind_name);
    if doc.registry == "table_function" && def.is_none() {
        m.push_str("| Kind | table function |\n");
    } else {
        let _ = writeln!(m, "| Kind | {kind} ({}) |", doc.registry.replace('_', " "));
    }
    if !doc.since.is_empty() {
        let _ = writeln!(m, "| Added in Spark | {} |", doc.since);
    }
    if let Some(s) = spark {
        let _ = writeln!(m, "| In Spark profiles | {} and later |", s.since.line());
        arguments_and_determinism(&mut m, s.arity.expected(), s.deterministic);
    } else if let (true, Some(d)) = (own, def) {
        arguments_and_determinism(&mut m, d.arity.expected(), Some(d.deterministic));
    }
    m.push('\n');
    if !examples.is_empty() {
        m.push_str("## Examples\n\n");
        for (n, (sql, spark_result)) in examples.iter().enumerate() {
            let id = example_id(&doc.name, n);
            let _ = writeln!(m, "```sql\n-- {}, example {}", doc.name, n + 1);
            for l in sql.lines() {
                let _ = writeln!(m, "> {l}");
            }
            m.push_str(&shown_result(captured.get(&id), spark_result));
            if !own && differs_from_spark(captured.get(&id), spark_result) {
                let _ = writeln!(m, "-- Spark documents: {}", spark_result.replace('\n', " "));
            }
            m.push_str("```\n\n");
        }
    }
    if PARTITION_NOTE_FUNCTIONS.contains(&doc.name.as_str()) {
        m.push_str("## Notes\n\n");
        m.push_str(PARTITION_NOTE);
        m.push_str("\n\n");
    }
    m.push_str("## Version history\n\n");
    if !doc.since.is_empty() {
        let _ = writeln!(m, "- Added in Spark {}.", doc.since);
    }
    if let Some(v) = added {
        let _ = writeln!(m, "- Added in Krishiv {v}.");
    }
    m.push('\n');
    let related: Vec<&String> = groups
        .get(&doc.group)
        .into_iter()
        .flatten()
        .filter(|n| **n != doc.name)
        .take(8)
        .collect();
    if !related.is_empty() {
        m.push_str("## Related\n\n");
        for n in related {
            let _ = writeln!(m, "- [`{n}`]({}.md)", slug(n));
        }
    }
    Ok(m)
}

/// The heading of the index section that lists a function: Spark's `group` in words. Spark gives four
/// operators no group; they join the functions they belong with.
fn category(name: &str, group: &str) -> Result<&'static str, String> {
    Ok(match (group, name) {
        ("", "!=" | "<>") | ("predicate_funcs", _) => "Predicate functions",
        ("", "case") | ("conditional_funcs", _) => "Conditional functions",
        ("", "||") | ("string_funcs", _) => "String functions",
        ("agg_funcs", _) => "Aggregate functions",
        ("array_funcs", _) => "Array functions",
        ("avro_funcs", _) => "Avro functions",
        ("bitwise_funcs", _) => "Bitwise functions",
        ("collection_funcs", _) => "Collection functions",
        ("conversion_funcs", _) => "Conversion functions",
        ("csv_funcs", _) => "CSV functions",
        ("datetime_funcs", _) => "Date and time functions",
        ("generator_funcs", _) => "Generator functions",
        ("hash_funcs", _) => "Hash functions",
        ("json_funcs", _) => "JSON functions",
        ("lambda_funcs", _) => "Lambda functions",
        ("map_funcs", _) => "Map functions",
        ("math_funcs", _) => "Math functions",
        ("misc_funcs", _) => "Miscellaneous functions",
        ("protobuf_funcs", _) => "Protobuf functions",
        ("sketch_funcs", _) => "Sketch functions",
        ("st_funcs", _) => "Geospatial functions",
        ("struct_funcs", _) => "Struct functions",
        ("table_funcs", _) => "Table functions",
        ("url_funcs", _) => "URL functions",
        ("variant_funcs", _) => "Variant functions",
        ("vector_funcs", _) => "Vector functions",
        ("window_funcs", _) => "Window functions",
        ("xml_funcs", _) => "XML functions",
        _ => {
            return Err(format!(
                "{name} has the unknown group {group:?}; add a title for it to `category` in \
                 xtask/src/docs_sql.rs"
            ));
        }
    })
}

/// Every generated file: path (relative to the workspace root) and content.
///
/// # Errors
/// When the vendored documentation dump is malformed or two names share a page.
pub fn render() -> Result<BTreeMap<PathBuf, String>, String> {
    let reg = builtins();
    let captured = captured_examples();
    let since = parse_since(SINCE_TSV)?;
    let docs = docs()?;
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for d in &docs {
        groups
            .entry(d.group.clone())
            .or_default()
            .push(d.name.clone());
    }
    let mut out = BTreeMap::new();
    let mut index = String::from(
        "---\ndescription: \"Every Spark built-in function and operator, with Spark's description and examples and Krishiv's status.\"\n---\n\n\
         # SQL function reference\n\n<!-- @generated by `cargo xtask docs-sql`; do not edit. -->\n\n\
         Every Spark built-in function and operator, with Spark 4.2.0's description and examples and Krishiv's status.\n\
         The functions are grouped by category; each name links to its page.\n",
    );
    let mut sections: BTreeMap<&str, String> = BTreeMap::new();
    let mut own = String::new();
    let (mut implemented, mut spark_functions) = (0_usize, 0_usize);
    let mut missing: Vec<&str> = Vec::new();
    let mut implemented_names: BTreeSet<&str> = BTreeSet::new();
    for doc in &docs {
        let file = PathBuf::from(OUT_DIR).join(format!("{}.md", slug(&doc.name)));
        if out
            .insert(file.clone(), page(doc, reg, &captured, &groups, &since)?)
            .is_some()
        {
            return Err(format!("two functions share the page {}", file.display()));
        }
        let def = matches!(
            reg.lookup(&doc.name, krishiv_functions::signature::SparkProfile::V4_2),
            krishiv_functions::registry::Lookup::Found(_)
        );
        let def = def || is_syntax(&doc.name) || plan_owned(&doc.name);
        if def {
            implemented_names.insert(&doc.name);
        } else {
            missing.push(&doc.name);
        }
        let (_, desc) = split_usage(&doc.usage);
        let first = desc.lines().next().unwrap_or("").replace('|', "\\|");
        if is_krishiv_only(&doc.name) {
            let _ = writeln!(
                own,
                "| [`{}`]({}.md) | {first} |",
                doc.name,
                slug(&doc.name)
            );
            continue;
        }
        spark_functions += 1;
        implemented += usize::from(def);
        let kind = reg
            .spark_function(&doc.name)
            .and_then(|s| s.kind)
            .map_or("-", kind_name);
        let rows = sections
            .entry(category(&doc.name, &doc.group)?)
            .or_default();
        let _ = writeln!(
            rows,
            "| [`{}`]({}.md) | {first} | {kind} | {} |",
            doc.name.replace('|', "\\|"),
            slug(&doc.name),
            if def { "yes" } else { "not yet" }
        );
    }
    let stale = stale_since(&since, &implemented_names);
    if !stale.is_empty() {
        return Err(format!(
            "xtask/src/docs_sql_since.tsv names functions that are not implemented: {}; remove \
             their lines (or fix the names)",
            stale.join(", ")
        ));
    }
    for (title, rows) in &sections {
        let _ = write!(
            index,
            "\n## {title}\n\n| Function | Description | Kind | Krishiv |\n|---|---|---|---|\n{rows}"
        );
    }
    let _ = write!(
        index,
        "\n## Coverage\n\n{implemented} of {} functions are implemented. The {} that are not are listed in \
         [functions not implemented yet](not-implemented.md).\n",
        spark_functions,
        missing.len()
    );
    if !own.is_empty() {
        let _ = write!(
            index,
            "\n## Krishiv functions\n\nFunctions of Krishiv's own, which Spark does not have.\n\n\
             | Function | Description |\n|---|---|\n{own}"
        );
    }
    let mut gap = String::from(
        "---\ndescription: \"Spark built-in functions that Krishiv does not implement yet.\"\n---\n\n\
         # Functions not implemented yet\n\n<!-- @generated by `cargo xtask docs-sql`; do not edit. -->\n\n",
    );
    let _ = write!(
        gap,
        "{} Spark 4.2.0 functions have no Krishiv implementation yet; calling one fails with \
         `KRISHIV_UNSUPPORTED_FEATURE`. Each links to its page.\n\n",
        missing.len()
    );
    for n in &missing {
        let _ = writeln!(gap, "- [`{}`]({}.md)", n.replace('|', "\\|"), slug(n));
    }
    out.insert(PathBuf::from(OUT_DIR).join("not-implemented.md"), gap);
    out.insert(PathBuf::from(OUT_DIR).join("index.md"), index);
    out.insert(
        PathBuf::from(OUT_DIR).join("_meta.json"),
        "{\n  \"index\": \"SQL functions\"\n}\n".to_owned(),
    );
    Ok(out)
}

/// Writes the pages (removing stale ones), or with `check` compares them with the files on disk.
///
/// # Errors
/// On I/O errors, or with `check` when a file is missing, stale or extra.
pub fn run(root: &Path, check: bool) -> Result<(), String> {
    let want = render()?;
    let dir = root.join(OUT_DIR);
    let mut have: Vec<PathBuf> = Vec::new();
    if dir.is_dir() {
        for e in std::fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
            let p = e.map_err(|e| e.to_string())?.path();
            if p.extension().is_some_and(|x| x == "md") {
                have.push(PathBuf::from(OUT_DIR).join(p.file_name().unwrap_or_default()));
            }
        }
    }
    if check {
        let mut bad = Vec::new();
        for (path, text) in &want {
            if std::fs::read_to_string(root.join(path)).ok().as_deref() != Some(text) {
                bad.push(path.display().to_string());
            }
        }
        bad.extend(
            have.iter()
                .filter(|p| !want.contains_key(*p))
                .map(|p| format!("{} (extra)", p.display())),
        );
        return if bad.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "docs/reference/sql/functions is stale ({} files, first: {}); run `cargo xtask docs-sql`",
                bad.len(),
                bad[0]
            ))
        };
    }
    std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    for p in have.iter().filter(|p| !want.contains_key(*p)) {
        std::fs::remove_file(root.join(p)).map_err(|e| format!("{}: {e}", p.display()))?;
    }
    for (path, text) in &want {
        std::fs::write(root.join(path), text).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The index lists every function once under its category; the function pages stay out of the
    /// menu (`hide: true`) and link back, while the index and the gap page stay in it.
    #[test]
    fn index_groups_every_function_and_function_pages_are_hidden() {
        let pages = render().unwrap();
        let get = |n: &str| &pages[&PathBuf::from(OUT_DIR).join(n)];
        let index = get("index.md");
        let rows = index.lines().filter(|l| l.starts_with("| [`")).count();
        assert_eq!(rows, docs().unwrap().len());
        for own in krishiv_functions::registry::krishiv_function_docs()
            .iter()
            .filter(|d| is_krishiv_only(d.name))
        {
            assert!(
                index.contains(&format!("| [`{}`]", own.name)),
                "{}",
                own.name
            );
        }
        let section = |title: &str| {
            let at = index.find(&format!("\n## {title}\n")).unwrap() + 1;
            let rest = &index[at..];
            &rest[..rest[3..].find("\n## ").map_or(rest.len(), |e| e + 3)]
        };
        assert!(section("Aggregate functions").contains("| [`sum`](sum.md) |"));
        assert!(!section("String functions").contains("| [`sum`](sum.md) |"));
        assert!(section("Conditional functions").contains("| [`case`](case.md) |"));
        for (path, text) in &pages {
            let name = path.file_name().unwrap().to_str().unwrap();
            if !name.ends_with(".md") {
                continue;
            }
            let listed = matches!(name, "index.md" | "not-implemented.md");
            let head = text.split("\n---\n").next().unwrap();
            assert_eq!(head.contains("\nhide: true"), !listed, "{name}");
            assert_eq!(
                text.contains("[All SQL functions](index.md)"),
                !listed,
                "{name}"
            );
        }
        assert!(
            category("new_fn", "new_funcs")
                .unwrap_err()
                .contains("new_funcs")
        );
    }

    #[test]
    fn the_since_table_maps_names_to_releases_and_refuses_bad_lines() {
        let t = parse_since("# c\n0.3.1\t<=>\n\n0.2.0\tabs\n").unwrap();
        assert_eq!(t.get("abs"), Some(&"0.2.0"));
        assert_eq!(t.get("<=>"), Some(&"0.3.1"));
        assert_eq!(t.len(), 2);
        assert!(parse_since("0.2.0 abs").unwrap_err().contains("no tab"));
        assert!(parse_since("\tabs").unwrap_err().contains("empty field"));
        assert!(
            parse_since("0.2.0\tabs\n0.3.0\tabs")
                .unwrap_err()
                .contains("twice")
        );
        assert!(
            parse_since("0.2.0\tb\n0.2.0\ta")
                .unwrap_err()
                .contains("docs_sql_since.tsv:2: a is not in sorted order after b")
        );
        assert!(
            parse_since("0.2\tabs")
                .unwrap_err()
                .contains("not a release")
        );
        assert!(
            parse_since("0.2.x\tabs")
                .unwrap_err()
                .contains("not a release")
        );
    }

    #[test]
    fn a_since_release_lies_between_0_2_0_and_the_next_minor_of_the_workspace() {
        assert_eq!(check_release("0.2.0", "0.3.0"), Ok(()));
        assert_eq!(check_release("0.3.1", "0.3.0"), Ok(()));
        assert_eq!(check_release("0.4.0", "0.3.1"), Ok(()));
        assert_eq!(check_release("0.4.2", "0.3.1"), Ok(()));
        assert!(
            check_release("0.1.0", "0.3.0")
                .unwrap_err()
                .contains("before 0.2.0")
        );
        assert!(
            check_release("0.31.0", "0.3.0")
                .unwrap_err()
                .contains("later than 0.4.x")
        );
        assert!(
            check_release("1.0.0", "0.3.0")
                .unwrap_err()
                .contains("later than 0.4.x")
        );
        assert!(
            check_release("0.3.0", "x")
                .unwrap_err()
                .contains("workspace version")
        );
    }

    #[test]
    fn since_lines_naming_no_implemented_function_are_reported() {
        let t = parse_since("0.2.0\tabs\n0.2.0\tgone\n0.3.0\tlost\n").unwrap();
        let implemented = BTreeSet::from(["abs", "other"]);
        assert_eq!(stale_since(&t, &implemented), vec!["gone", "lost"]);
        assert!(stale_since(&t, &BTreeSet::from(["abs", "gone", "lost"])).is_empty());
    }

    #[test]
    fn the_shipped_since_table_names_only_implemented_functions() {
        render().unwrap();
    }

    #[test]
    fn an_implemented_function_without_a_since_line_fails_and_one_with_it_names_its_release() {
        let doc = SparkDoc {
            name: "abs".to_owned(),
            registry: String::new(),
            group: "math_funcs".to_owned(),
            since: "1.2.0".to_owned(),
            deprecated: String::new(),
            usage: "abs(expr) - Returns the absolute value.".to_owned(),
            examples: String::new(),
        };
        let groups = BTreeMap::new();
        let err = page(&doc, builtins(), &json!({}), &groups, &BTreeMap::new()).unwrap_err();
        assert!(err.contains("abs is implemented but has no line"), "{err}");
        let since = BTreeMap::from([("abs", "0.3.1")]);
        let md = page(&doc, builtins(), &json!({}), &groups, &since).unwrap();
        assert!(
            md.contains("**Applies to:** Krishiv 0.3.1 and above."),
            "{md}"
        );
        assert!(md.contains("- Added in Krishiv 0.3.1.\n"), "{md}");
    }

    #[test]
    fn the_shipped_since_table_parses_and_names_plain_releases() {
        let t = parse_since(SINCE_TSV).unwrap();
        for v in t.values() {
            let parts: Vec<&str> = v.split('.').collect();
            assert!(
                parts.len() == 3 && parts.iter().all(|p| p.parse::<u32>().is_ok()),
                "{v} is not a release"
            );
        }
        assert_eq!(t.get("abs"), Some(&"0.2.0"));
    }

    #[test]
    fn a_function_of_krishivs_own_has_a_page_that_names_no_spark_release() {
        let files = render().unwrap();
        let page = &files[&PathBuf::from(OUT_DIR).join("chunk_text.md")];
        assert!(page.contains("**Applies to:** Krishiv 0.4.0 and above. Not in Spark.\n"));
        assert!(page.contains("| Arguments | [2, 3, 4] |\n| Deterministic | yes |\n"));
        assert!(!page.contains("In Spark profiles") && !page.contains("Spark documents"));
        let page = &files[&PathBuf::from(OUT_DIR).join("ai_complete.md")];
        assert!(page.contains("| Arguments | [1, 2, 3, 4] |\n| Deterministic | no |\n"));
        let index = &files[&PathBuf::from(OUT_DIR).join("index.md")];
        let (spark, own) = index.split_once("## Krishiv functions").unwrap();
        assert!(
            own.contains("(ai_complete.md)")
                && own.contains("(chunk_text.md)")
                && !spark.contains("chunk_text")
        );
    }

    #[test]
    fn slug_keeps_plain_names_and_spells_operators() {
        assert_eq!(slug("abs"), "abs");
        assert_eq!(slug("<=>"), "op-lt-eq-gt");
        assert_eq!(slug("!"), "op-bang");
        assert_eq!(slug("a-B"), "op-a-minus-b");
        assert_eq!(slug("\u{e9}"), format!("op-u{:x}", 0xe9));
        assert_eq!(slug(""), "op-");
    }

    #[test]
    fn an_html_link_of_sparks_text_becomes_a_markdown_link() {
        let spark = "See <a href=\"https://spark.apache.org/x.html#a-b\">'Types of windows'</a> in the \
                     guide, and <a href=\"https://e.org/\">this</a>.";
        assert_eq!(
            html_links(spark, true),
            "See ['Types of windows'](https://spark.apache.org/x.html#a-b) in the guide, and \
             [this](https://e.org/)."
        );
        assert_eq!(
            html_links(spark, false),
            "See 'Types of windows' in the guide, and this."
        );
        assert_eq!(
            html_links("<a href=\"https://e.org/a_(b)\">x[1]</a>", true),
            "[x\\[1\\]](<https://e.org/a_(b)>)"
        );
        assert_eq!(
            html_links("<a href=\"https://e.org/a<b>(c)\">x</a>", true),
            "[x](<https://e.org/a%3Cb%3E(c)>)"
        );
        // A backslash of the text is escaped before the brackets are (rendered by hand with
        // markdown-it-py 3.0.0 in CommonMark mode: one link each, with the text as Spark wrote it).
        for (text, url, want) in [
            (
                "x\\[1]",
                "https://e.org/a",
                "[x\\\\\\[1\\]](https://e.org/a)",
            ),
            ("x\\", "https://e.org/a", "[x\\\\](https://e.org/a)"),
            ("`a[0]`", "https://e.org/a", "[`a[0]`](https://e.org/a)"),
            (
                "`a\\b` [c]",
                "https://e.org/a",
                "[`a\\b` \\[c\\]](https://e.org/a)",
            ),
            ("a`b[", "https://e.org/a", "[a`b\\[](https://e.org/a)"),
            ("x", "https://e.org/a b", "[x](<https://e.org/a b>)"),
        ] {
            assert_eq!(
                html_links(&format!("<a href=\"{url}\">{text}</a>"), true),
                want,
                "{text} {url}"
            );
        }
        // Text without a whole link is kept as written.
        for kept in ["a < b", "<a href=\"u", "<a href=\"u\">open"] {
            assert_eq!(html_links(kept, true), kept);
        }
    }

    #[test]
    fn usage_splits_into_signature_and_dedented_description() {
        let (sig, desc) = split_usage("abs(expr) - Returns it.\n      More text.\n      End.");
        assert_eq!(sig, "abs(expr)");
        assert_eq!(desc, "Returns it.\nMore text.\nEnd.");
        assert_eq!(
            split_usage("just text"),
            (String::new(), "just text".to_owned())
        );
    }

    #[test]
    fn examples_pair_each_statement_with_its_result_lines() {
        let block = "\n    Examples:\n      > SELECT 1,\n        2;\n       1\t2\n      > SELECT 3;\n       3\n       4\n";
        let ex = parse_examples(block);
        assert_eq!(ex.len(), 2);
        assert_eq!(ex[0], ("SELECT 1,\n2;".to_owned(), "1\t2".to_owned()));
        assert_eq!(ex[1].1, "3\n4");
        assert_eq!(example_id("<=>", 1), "op-lt-eq-gt#2");
    }

    #[test]
    fn the_shown_result_is_the_capture_or_spark_text() {
        assert_eq!(shown_result(None, ""), "");
        assert_eq!(shown_result(None, "1"), "1\n");
        let vol = json!({"volatile": true});
        assert!(shown_result(Some(&vol), "x").contains("differs on every run"));
        let ok = json!({"ok": true, "rows": ["1\t2", "3\t4"]});
        assert_eq!(shown_result(Some(&ok), ""), "1 | 2\n3 | 4\n");
        let err = json!({"ok": false, "class": "DIVIDE_BY_ZERO"});
        assert_eq!(shown_result(Some(&err), ""), "Error: DIVIDE_BY_ZERO\n");
        assert_eq!(
            shown_result(Some(&json!({"ok": false})), ""),
            "Error: unclassified\n"
        );
    }

    #[test]
    fn a_changed_answer_differs_but_row_order_and_spacing_do_not() {
        let ok = json!({"ok": true, "rows": ["1", "2"]});
        assert!(!differs_from_spark(Some(&ok), "2\n1"));
        assert!(differs_from_spark(Some(&ok), "1\n3"));
        assert!(!differs_from_spark(None, "1"));
        assert!(!differs_from_spark(Some(&ok), "  "));
        assert!(!differs_from_spark(Some(&ok), "+---+"));
        assert!(!differs_from_spark(Some(&json!({"volatile": true})), "1"));
        assert!(!differs_from_spark(Some(&json!({"ok": false})), "1"));
    }

    #[test]
    fn write_check_stale_and_extra_files() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        assert!(run(dir.path(), true).is_err(), "nothing written yet");
        assert!(run(dir.path(), false).is_ok());
        assert!(run(dir.path(), true).is_ok());
        let out = dir.path().join(OUT_DIR);
        std::fs::write(out.join("zzz-extra.md"), "x").unwrap_or_default();
        let err = run(dir.path(), true).err().unwrap_or_default();
        assert!(err.contains("stale"), "{err}");
        assert!(run(dir.path(), false).is_ok());
        assert!(
            !out.join("zzz-extra.md").exists(),
            "a stale page is removed"
        );
    }

    #[test]
    fn every_example_has_an_id_and_sql() {
        let ex = examples().unwrap_or_default();
        assert!(!ex.is_empty());
        assert!(
            ex.iter()
                .all(|(id, sql)| id.contains('#') && !sql.is_empty())
        );
    }
}
