// SPDX-License-Identifier: Apache-2.0
//! lance-spark's full-text predicates, called through a declared catalog:
//! `lance.lance_match(column, query [, options])`,
//! `lance.lance_match_phrase(column, query [, slop])` and
//! `lance.lance_multi_match(query [, options], column, column, ...)`. As [`super::text_search`],
//! they are answered by reading every row of a table of any format, and are rewritten before Bind.
//!
//! A predicate is one of the conditions joined by `AND` in the `WHERE` of a query over one table.
//! It becomes `score IS NOT NULL`, the statistics of the score being those of the whole table. When
//! the query names `_score`, the score is a column below the `WHERE`, which no `*` shows:
//!
//! ```text
//! Project(id, _score)
//!   Filter(_score IS NOT NULL AND <the other conditions>)
//!     Project(*, <BM25 score> AS _score)
//!       Read(table)
//! ```
//!
//! The rows are those of lance-spark 0.9.0 (`SearchQueryRule` and Lance's own phrase check), except
//! that words are compared as written: the options of a fuzzy match are refused by name.

use std::cell::Cell;
use std::sync::Arc;

use krishiv_common::error::{KrishivError, WrongNumArgsWithoutSuggestion};
use krishiv_plan::{Builtin, Expr, ExprNode, FunctionCall, LogicalPlan, PlanNode};
use krishiv_types::DataType;

use super::search_args::{Routine, integer, quoted, shown, text, unsupported};
use super::text_search::{Gate, SCORE, TextQuery, and, filter, is_not_null, project};
use super::vector_search::star;

const MATCH: Routine = routine("LANCE_MATCH");
const MATCH_PHRASE: Routine = routine("LANCE_MATCH_PHRASE");
const MULTI_MATCH: Routine = routine("LANCE_MULTI_MATCH");

/// The options of `lance_match`; `lance_multi_match` has only the operator.
const OPTIONS: [&str; 5] = [
    "fuzziness",
    "operator",
    "boost",
    "prefix_length",
    "max_expansions",
];

const fn routine(name: &'static str) -> Routine {
    Routine {
        name,
        positional: &[],
        positional_count: "",
        named: &[],
        index_options: &[],
    }
}

/// The predicate that `e` calls in one of `catalogs`.
fn called<'e>(e: &'e Expr, catalogs: &[String]) -> Option<(&'e FunctionCall, &'static Routine)> {
    let ExprNode::Function(f) = &e.node else {
        return None;
    };
    let [catalog] = f.qualifier.as_slice() else {
        return None;
    };
    if !catalogs.iter().any(|c| c.eq_ignore_ascii_case(catalog)) {
        return None;
    }
    [&MATCH, &MATCH_PHRASE, &MULTI_MATCH]
        .into_iter()
        .find(|r| f.name.eq_ignore_ascii_case(r.name))
        .map(|r| (f, r))
}

/// Whether `e` itself is a call of a predicate.
pub(super) fn is_call(e: &Expr, catalogs: &[String]) -> bool {
    called(e, catalogs).is_some()
}

/// The error for a predicate that [`rewrite_block`] left where it stands.
pub(super) fn misplaced(e: &Expr) -> KrishivError {
    let name = match &e.node {
        ExprNode::Function(f) => f.name.to_ascii_uppercase(),
        _ => "a full-text predicate".to_owned(),
    };
    unsupported(format!(
        "{name} anywhere but in a WHERE, as one of the conditions joined by AND"
    ))
}

/// `top` with the predicate in the `WHERE` of its query block rewritten; `top` itself when there is
/// none.
pub(super) fn rewrite_block(
    top: Arc<LogicalPlan>,
    catalogs: &[String],
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if catalogs.is_empty() {
        return Ok(top);
    }
    // The nodes of the block above the `WHERE`, outermost first.
    let mut above = Vec::new();
    let mut place = Arc::clone(&top);
    let (input, predicate) = loop {
        let next = match &place.node {
            PlanNode::Filter { input, predicate } => {
                if calls_among(predicate, catalogs) > 0 {
                    break (Arc::clone(input), Arc::clone(predicate));
                }
                Arc::clone(input)
            }
            PlanNode::Project { input, .. }
            | PlanNode::Aggregate { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Offset { input, .. }
            | PlanNode::Tail { input, .. }
            | PlanNode::Distinct { input }
            | PlanNode::Hint { input, .. } => Arc::clone(input),
            _ => return Ok(top),
        };
        above.push(std::mem::replace(&mut place, next));
    };

    let mut calls = calls_among(&predicate, catalogs);
    let mut source = &input;
    while let PlanNode::Filter { input, predicate } = &source.node {
        calls += calls_among(predicate, catalogs);
        source = input;
    }
    if calls > 1 {
        return Err(unsupported(
            "more than one full-text predicate in a WHERE".to_owned(),
        ));
    }
    if !is_table(source) {
        return Err(unsupported(
            "a full-text predicate over anything but one table".to_owned(),
        ));
    }

    let mut query = None;
    let conjuncts = conjuncts(&predicate);
    for e in &conjuncts {
        if let Some((f, routine)) = called(e, catalogs) {
            query = Some(read(f, routine, source)?);
        }
    }
    let Some(query) = query else {
        return Ok(top);
    };
    let call = place.as_ref();
    let named = names_score(&predicate) || above.iter().any(|p| plan_names_score(p));
    let (input, condition) = if named {
        let score = query.score(call).cast(DataType::Float).alias(SCORE);
        let rows = filter(call, input, query.text_columns());
        let rows = project(call, rows, vec![star(&[]), score]);
        (rows, is_not_null(Expr::column([SCORE])))
    } else {
        let found = is_not_null(query.score(call));
        (input, and(query.text_columns(), found))
    };
    let mut all: Option<Expr> = None;
    for e in conjuncts {
        let e = if is_call(e, catalogs) {
            Expr {
                node: condition.node.clone(),
                origin: e.origin,
            }
        } else {
            e.as_ref().clone()
        };
        all = Some(match all {
            Some(before) => and(before, e),
            None => e,
        });
    }
    let mut plan = filter(call, input, all.unwrap_or(condition));

    // The innermost list of columns hides the score, unless it names it.
    let mut hidden = !named;
    for p in above.into_iter().rev() {
        let mut p = p.map_children(|_| Ok::<_, KrishivError>(Arc::clone(&plan)))?;
        if !hidden
            && matches!(
                &p.node,
                PlanNode::Project { .. } | PlanNode::Aggregate { .. }
            )
        {
            hidden = true;
            p = p.map_expressions(without_score)?;
        }
        plan = p;
    }
    if !hidden {
        plan = project(call, plan, vec![star(&[SCORE])]);
    }
    Ok(plan)
}

/// Whether `plan` is one table, with or without an alias.
fn is_table(plan: &LogicalPlan) -> bool {
    match &plan.node {
        PlanNode::SubqueryAlias { input, .. } => is_table(input),
        PlanNode::Read(_) => true,
        _ => false,
    }
}

/// The conditions that `predicate` joins by `AND`.
fn conjuncts(predicate: &Arc<Expr>) -> Vec<&Arc<Expr>> {
    match &predicate.node {
        ExprNode::Function(f) if f.unqualified() == Some(Builtin::And.name()) => {
            f.args.iter().flat_map(conjuncts).collect()
        }
        _ => vec![predicate],
    }
}

fn calls_among(predicate: &Arc<Expr>, catalogs: &[String]) -> usize {
    conjuncts(predicate)
        .into_iter()
        .filter(|e| is_call(e, catalogs))
        .count()
}

/// Whether `e` names the column `_score` without a qualifier.
fn names_score(e: &Arc<Expr>) -> bool {
    if let ExprNode::Column(c) = &e.node {
        return matches!(c.name.as_slice(), [name] if name.eq_ignore_ascii_case(SCORE));
    }
    let found = Cell::new(false);
    e.for_each_child(&mut |c| found.set(found.get() || names_score(c)));
    found.get()
}

fn plan_names_score(plan: &LogicalPlan) -> bool {
    let found = Cell::new(false);
    plan.for_each_expr(&mut |e| found.set(found.get() || names_score(e)));
    found.get()
}

/// `e` with the score left out of each bare `*`; `count(*)` counts rows and stays.
fn without_score(e: Arc<Expr>) -> Result<Arc<Expr>, KrishivError> {
    match &e.node {
        ExprNode::Star(s) if s.qualifier.is_empty() && s.regex.is_none() => {
            let mut s = s.clone();
            // A name excluded twice is refused, so the query's own exclusion stays alone.
            let listed = |p: &Vec<String>| matches!(p.as_slice(), [name] if name.eq_ignore_ascii_case(SCORE));
            if !s.except.iter().any(listed) {
                s.except.push(vec![SCORE.to_owned()]);
            }
            Ok(Arc::new(Expr {
                node: ExprNode::Star(s),
                origin: e.origin,
            }))
        }
        ExprNode::Function(f)
            if f.name.eq_ignore_ascii_case("count")
                && matches!(f.args.as_slice(), [a] if matches!(&a.node, ExprNode::Star(_))) =>
        {
            Ok(e)
        }
        _ => e.map_children(without_score),
    }
}

/// What the call `f` searches for in `source`.
fn read(
    f: &FunctionCall,
    routine: &Routine,
    source: &Arc<LogicalPlan>,
) -> Result<TextQuery, KrishivError> {
    let name = routine.name;
    if f.distinct || f.filter.is_some() || f.arg_names.iter().any(Option::is_some) {
        return Err(unsupported(format!(
            "{name} with a named argument, DISTINCT or FILTER"
        )));
    }
    let count = |expected: &str| {
        WrongNumArgsWithoutSuggestion {
            function_name: f
                .qualifier
                .iter()
                .chain([&f.name])
                .map(|p| quoted(p))
                .collect::<Vec<_>>()
                .join("."),
            expected_num: expected.to_owned(),
            actual_num: f.args.len().to_string(),
            docroot: crate::call::DOC_ROOT.to_owned(),
        }
        .into()
    };
    let (query, columns, gate, boost);
    if name == MULTI_MATCH.name {
        let [first, rest @ ..] = f.args.as_slice() else {
            return Err(count("> 2"));
        };
        // The options are told from a column by their `=`.
        let options = rest
            .first()
            .and_then(|e| text(e))
            .filter(|t| t.contains('='));
        let names = rest.get(usize::from(options.is_some())..).unwrap_or(&[]);
        if names.len() < 2 {
            return Err(count("> 2"));
        }
        query = first;
        columns = names
            .iter()
            .map(|e| column(routine, e))
            .collect::<Result<_, _>>()?;
        (gate, boost) = read_options(routine, options.as_deref())?;
    } else {
        let (target, last) = match f.args.as_slice() {
            [target, words] => {
                query = words;
                (target, None)
            }
            [target, words, last] => {
                query = words;
                (target, Some(last))
            }
            _ => return Err(count("[2, 3]")),
        };
        columns = vec![column(routine, target)?];
        (gate, boost) = if name == MATCH.name {
            let options = last.map(|e| routine.string("options", e)).transpose()?;
            read_options(routine, options.as_deref())?
        } else {
            let slop = last.map_or(Ok(0), |e| read_slop(e))?;
            (Gate::Phrase { slop }, 1.0)
        };
    }
    let query = routine.string("query", query)?;
    if query.is_empty() {
        return Err(unsupported(format!("an empty {name} query")));
    }
    Ok(TextQuery::new(
        Arc::clone(source),
        &query,
        columns,
        gate,
        boost,
    ))
}

/// A column, or its name as a string.
fn column(routine: &Routine, e: &Expr) -> Result<Vec<String>, KrishivError> {
    match &e.node {
        ExprNode::Column(c) => Ok(c.name.clone()),
        _ => Ok(vec![routine.string("column", e)?]),
    }
}

fn read_slop(e: &Expr) -> Result<i32, KrishivError> {
    MATCH_PHRASE.not_null("slop", e)?;
    integer(e)
        .and_then(|v| i32::try_from(v).ok())
        .filter(|v| *v >= 0)
        .ok_or_else(|| {
            unsupported(format!(
                "the {} slop {} (use an integer from 0)",
                MATCH_PHRASE.name,
                shown(e)
            ))
        })
}

/// The gate and the boost of an options string, `key=value` pairs separated by commas; the last of
/// two equal keys counts.
fn read_options(routine: &Routine, options: Option<&str>) -> Result<(Gate, f64), KrishivError> {
    let name = routine.name;
    let known: &[&str] = if name == MATCH.name {
        &OPTIONS
    } else {
        &["operator"]
    };
    let (mut all, mut boost, mut fuzzy, mut index_only) = (false, 1.0, false, None);
    let entries = options.unwrap_or_default().split(',').map(str::trim);
    for entry in entries.filter(|e| !e.is_empty()) {
        let Some((key, value)) = entry.split_once('=') else {
            return Err(unsupported(format!(
                "the {name} option '{entry}' (write key=value)"
            )));
        };
        let (key, value) = (key.trim().to_ascii_lowercase(), value.trim());
        if !known.contains(&key.as_str()) {
            return Err(unsupported(format!(
                "the {name} option '{key}' (known: {})",
                known.join(", ")
            )));
        }
        let bad = |expected: &str| {
            unsupported(format!("the {name} option {key}={value} (use {expected})"))
        };
        let at_least = |low: i32| value.parse::<i32>().ok().filter(|v| *v >= low);
        match key.as_str() {
            "operator" if value.eq_ignore_ascii_case("and") => all = true,
            "operator" if value.eq_ignore_ascii_case("or") => all = false,
            "operator" => return Err(bad("AND or OR")),
            "boost" => {
                boost = value
                    .parse::<f32>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .map(f64::from)
                    .ok_or_else(|| bad("a number"))?;
            }
            "fuzziness" => {
                fuzzy = at_least(0).ok_or_else(|| bad("an integer from 0"))? > 0;
            }
            "prefix_length" => {
                at_least(0).ok_or_else(|| bad("an integer from 0"))?;
                index_only = Some("prefix_length");
            }
            _ => {
                at_least(1).ok_or_else(|| bad("an integer from 1"))?;
                index_only = Some("max_expansions");
            }
        }
    }
    if let Some(option) = fuzzy.then_some("fuzziness").or(index_only) {
        return Err(unsupported(format!(
            "the {name} option {option} (words are compared as written, not by edit distance)"
        )));
    }
    Ok((if all { Gate::All } else { Gate::Any }, boost))
}
