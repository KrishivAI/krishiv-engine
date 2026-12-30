// SPDX-License-Identifier: Apache-2.0
//! The analysis of `ai_search(TABLE(t), 'words', mode => 'keyword' [, top_k => 10] [, columns => array('c')] [, exact =>
//! false])`: what it resolves to and every argument it refuses.

use crate::KeywordSearchSpec;
use std::sync::Arc;

use krishiv_common::PrincipalKey;
use krishiv_types::{ArrayType, DataType};

use super::analyzer::run;
use super::dsl::{c, f, int, s};
use crate::analyzer::testing::context;
use crate::analyzer::{
    AnalysisError, AnalyzedPlan, MemoryCatalog, Principal, PrincipalKind, ResolutionConf,
    Securable, TableColumn,
};
use crate::{
    Expr, ExprNode, Literal, LogicalPlan, PlanNode, PolicyRef, ResolvedExpr, SubqueryKind,
    TableArgSpec,
};

const UNSUPPORTED: &str = "KRISHIV_UNSUPPORTED_FEATURE";
const OUT_OF_RANGE: &str = "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE";
const NULL: &str = "DATATYPE_MISMATCH.UNEXPECTED_NULL";

/// Runs the call over the tables `t (id, body)`, `two (id, title, body)` and `none (id)`.
fn search(args: Vec<Expr>) -> Result<AnalyzedPlan, AnalysisError> {
    let id = || TableColumn::new("id", DataType::Integer, true);
    let text = |name: &str| TableColumn::new(name, DataType::String, true);
    let catalog = MemoryCatalog::new("spark_catalog")
        .with_table(&["default"], "t", vec![id(), text("body")], None)
        .with_table(
            &["default"],
            "two",
            vec![id(), text("title"), text("body")],
            None,
        )
        .with_table(&["default"], "none", vec![id()], None);
    run(
        LogicalPlan::new(PlanNode::TableFunction {
            name: "ai_search".to_owned(),
            args: args.into_iter().map(Arc::new).collect(),
        }),
        &context(catalog, ResolutionConf::default()),
    )
}

fn over(plan: LogicalPlan) -> Expr {
    Expr::subquery(SubqueryKind::Table(TableArgSpec::default()), plan)
}

fn table(name: &str) -> Expr {
    over(LogicalPlan::table([name]))
}

fn null() -> Expr {
    Expr::new(ExprNode::Literal(Literal::Null(None)))
}

fn yes() -> Expr {
    Expr::new(ExprNode::Literal(Literal::Boolean(true)))
}

fn mode() -> Expr {
    s("keyword").alias("mode")
}

fn columns(names: Vec<Expr>) -> Expr {
    f("array", names).alias("columns")
}

/// A keyword search of `t` for `query`, with `extra` arguments.
fn with(query: &str, extra: Vec<Expr>) -> Result<AnalyzedPlan, AnalysisError> {
    let mut args = vec![table("t"), s(query), mode()];
    args.extend(extra);
    search(args)
}

/// The searched column's name, the words, `top_k` and `exact`.
#[track_caller]
fn found(r: Result<AnalyzedPlan, AnalysisError>) -> (String, Vec<String>, u32, bool) {
    let analyzed = r.unwrap();
    let PlanNode::Project { input, .. } = &analyzed.plan.root().node else {
        panic!("expected a projection, got {}", analyzed.plan.root());
    };
    let PlanNode::KeywordSearch { search, .. } = &input.node else {
        panic!("expected a keyword search, got {input}");
    };
    let KeywordSearchSpec {
        column,
        words,
        top_k,
        exact,
        ..
    } = &**search;
    let ExprNode::Resolved(ResolvedExpr::Column(column)) = &column.node else {
        panic!("expected a column, got {column}");
    };
    (column.name.clone(), words.to_vec(), *top_k, *exact)
}

#[track_caller]
fn refused(r: Result<AnalyzedPlan, AnalysisError>, class: &str) {
    let got = r.map_or_else(|e| e.error.error_class().name(), |_| "OK");
    assert_eq!(got, class);
}

#[test]
fn a_call_adds_the_score_and_the_match_to_the_tables_columns() {
    let analyzed = with("red apple", Vec::new()).unwrap();
    let out: Vec<_> = analyzed
        .output
        .iter()
        .map(|a| (a.name.as_str(), a.data_type.clone(), a.nullable))
        .collect();
    assert_eq!(
        out,
        [
            ("id", DataType::Integer, true),
            ("body", DataType::String, true),
            ("score", DataType::Double, false),
            ("matched_column", DataType::String, false),
            ("matched_chunk", DataType::String, false),
        ]
    );
    let words = vec!["red".to_owned(), "apple".to_owned()];
    assert_eq!(found(Ok(analyzed)), ("body".to_owned(), words, 10, false));
}

#[test]
fn arguments_go_by_position_or_by_name() {
    let want = ("body".to_owned(), vec!["pear".to_owned()], 3, true);
    let body = || f("array", vec![s("BODY")]);
    assert_eq!(
        found(search(vec![
            table("two"),
            s("pear"),
            int(3),
            s("KEYWORD"),
            body(),
            yes(),
        ])),
        want
    );
    assert_eq!(
        found(search(vec![
            yes().alias("exact"),
            body().alias("columns"),
            mode(),
            int(3).alias("top_k"),
            s("pear").alias("query"),
            table("two").alias("input"),
        ])),
        want
    );
}

#[test]
fn a_query_is_cut_into_different_words() {
    assert_eq!(found(with("Red, red-APPLE", vec![])).1, ["red", "apple"]);
    assert!(found(with(" .,- ", vec![])).1.is_empty());
}

#[test]
fn a_query_has_at_most_1024_different_words() {
    let query = |n: usize| (0..n).map(|i| format!("w{i} ")).collect::<String>();
    assert_eq!(found(with(&query(1_024), vec![])).1.len(), 1_024);
    refused(with(&query(1_025), vec![]), OUT_OF_RANGE);
}

#[test]
fn a_wrong_number_of_arguments_is_refused() {
    let class = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION";
    refused(search(Vec::new()), class);
    refused(search(vec![table("t")]), class);
}

#[test]
fn only_the_keyword_mode_is_there() {
    let call = |m: Expr| search(vec![table("t"), s("pear"), m.alias("mode")]);
    refused(search(vec![table("t"), s("pear")]), UNSUPPORTED);
    for m in ["vector", "Hybrid"] {
        refused(call(s(m)), UNSUPPORTED);
    }
    refused(call(s("fuzzy")), OUT_OF_RANGE);
    refused(call(null()), NULL);
}

#[test]
fn the_query_is_a_constant_string() {
    let call = |q: Expr| search(vec![table("t"), q, mode()]);
    refused(call(null()), NULL);
    refused(call(int(1)), "UNEXPECTED_INPUT_TYPE");
}

#[test]
fn the_searched_column_is_one_string_column() {
    let call =
        |t: &str, names: Vec<Expr>| search(vec![table(t), s("pear"), mode(), columns(names)]);
    let without = |t: &str| search(vec![table(t), s("pear"), mode()]);
    refused(without("none"), UNSUPPORTED);
    refused(without("two"), UNSUPPORTED);
    refused(call("two", vec![s("title"), s("body")]), UNSUPPORTED);
    refused(call("t", vec![s("id")]), "UNEXPECTED_INPUT_TYPE");
    refused(
        call("t", vec![s("nope")]),
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
    );
    refused(call("two", vec![s("body"), null()]), NULL);
    let empty = f("array", Vec::new())
        .cast(DataType::Array(Arc::new(ArrayType::new(
            DataType::String,
            true,
        ))))
        .alias("columns");
    refused(with("pear", vec![empty]), OUT_OF_RANGE);
}

#[test]
fn top_k_is_an_integer_from_1_to_10000() {
    let call = |k: Expr| with("pear", vec![k.alias("top_k")]);
    assert_eq!(found(call(int(10_000))).2, 10_000);
    for bad in [0, 10_001] {
        refused(call(int(bad)), OUT_OF_RANGE);
    }
    refused(call(null()), NULL);
}

/// `SELECT id, <body> AS body FROM t` as a policy on `t` puts it in the plan.
fn guarded(body: Expr) -> Expr {
    let read = LogicalPlan::table(["t"]).project(vec![c("id"), body.alias("body")]);
    let principal = Principal::new("ana".to_owned(), PrincipalKind::User);
    over(LogicalPlan::new(PlanNode::SecurityBarrier {
        input: Arc::new(read),
        policy: PolicyRef::new(
            Securable::System("t".to_owned()),
            PrincipalKey::of(&principal),
            1,
        ),
    }))
}

#[test]
fn a_column_a_policy_masks_is_refused() {
    let call = |t: Expr| search(vec![t, s("pear"), mode()]);
    let masked = || f("upper", vec![c("body")]);
    refused(call(guarded(masked())), UNSUPPORTED);
    // A policy that leaves the column alone, and a computed column without a policy.
    assert_eq!(found(call(guarded(c("body")))).0, "body");
    let computed = LogicalPlan::table(["t"]).project(vec![masked().alias("body")]);
    assert_eq!(found(call(over(computed))).0, "body");
}
