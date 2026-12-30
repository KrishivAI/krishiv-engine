// SPDX-License-Identifier: Apache-2.0
//! The analysis of `vector_search(TABLE(t), 'c', q [, top_k => 10] [, exact => false])`: what it resolves to and every
//! argument it refuses.

use crate::VectorSearchSpec;
use std::sync::Arc;

use krishiv_types::{ArrayType, DataType};

use super::analyzer::run;
use super::dsl::{c, f, int, s};
use crate::analyzer::testing::context;
use crate::analyzer::{AnalysisError, AnalyzedPlan, MemoryCatalog, ResolutionConf, TableColumn};
use crate::{
    Expr, ExprNode, Literal, LogicalPlan, PlanNode, ResolvedExpr, SortOrder, SubqueryKind,
    TableArgSpec,
};

fn floats() -> DataType {
    DataType::Array(Arc::new(ArrayType::new(DataType::Float, true)))
}

fn search(args: Vec<Expr>) -> Result<AnalyzedPlan, AnalysisError> {
    let doubles = DataType::Array(Arc::new(ArrayType::new(DataType::Double, true)));
    let catalog = MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "t",
        vec![
            TableColumn::new("id", DataType::Integer, true),
            TableColumn::new("v", floats(), true),
            TableColumn::new("d", doubles, true),
        ],
        None,
    );
    run(
        LogicalPlan::new(PlanNode::TableFunction {
            name: "vector_search".to_owned(),
            args: args.into_iter().map(Arc::new).collect(),
        }),
        &context(catalog, ResolutionConf::default()),
    )
}

fn table_with(spec: TableArgSpec) -> Expr {
    Expr::subquery(SubqueryKind::Table(spec), LogicalPlan::table(["t"]))
}

fn table() -> Expr {
    table_with(TableArgSpec::default())
}

fn double(v: f64) -> Expr {
    Expr::new(ExprNode::Literal(Literal::Double(v)))
}

fn null() -> Expr {
    Expr::new(ExprNode::Literal(Literal::Null(None)))
}

fn vector() -> Expr {
    f("array", vec![double(0.5), double(2.0)])
}

/// The call with `extra` after its three required arguments.
fn with(extra: Vec<Expr>) -> Result<AnalyzedPlan, AnalysisError> {
    let mut args = vec![table(), s("v"), vector()];
    args.extend(extra);
    search(args)
}

/// The searched column's name, the vector, `top_k` and `exact`.
fn found(r: Result<AnalyzedPlan, AnalysisError>) -> (String, Vec<f32>, u32, bool) {
    let analyzed = r.unwrap();
    let PlanNode::VectorSearch { search, .. } = &analyzed.plan.root().node else {
        panic!("expected a vector search, got {}", analyzed.plan.root());
    };
    let VectorSearchSpec {
        column,
        query,
        top_k,
        exact,
        ..
    } = &**search;
    let ExprNode::Resolved(ResolvedExpr::Column(column)) = &column.node else {
        panic!("expected a column, got {column}");
    };
    (column.name.clone(), query.0.to_vec(), *top_k, *exact)
}

#[track_caller]
fn refused(r: Result<AnalyzedPlan, AnalysisError>, class: &str) {
    let got = r.map_or_else(|e| e.error.error_class().name(), |_| "OK");
    assert_eq!(got, class);
}

#[test]
fn a_call_adds_a_score_to_the_tables_columns() {
    let analyzed = with(Vec::new()).unwrap();
    let out: Vec<_> = analyzed
        .output
        .iter()
        .map(|a| (a.name.as_str(), a.data_type.clone(), a.nullable))
        .collect();
    assert_eq!(out.len(), 4);
    assert_eq!(out[3], ("score", DataType::Double, false));
    assert_eq!(
        found(Ok(analyzed)),
        ("v".to_owned(), vec![0.5, 2.0], 10, false)
    );
}

#[test]
fn arguments_go_by_position_or_by_name() {
    let exact = || Expr::new(ExprNode::Literal(Literal::Boolean(true)));
    let want = ("v".to_owned(), vec![0.5, 2.0], 3, true);
    assert_eq!(found(with(vec![int(3), exact()])), want);
    assert_eq!(
        found(with(vec![exact().alias("exact"), int(3).alias("TOP_K")])),
        want
    );
    assert_eq!(
        found(search(vec![
            vector().alias("query"),
            s("V").alias("column"),
            table().alias("input"),
            int(3).alias("top_k"),
            exact().alias("exact"),
        ])),
        want
    );
}

#[test]
fn a_query_vector_of_integers_is_read_as_floats() {
    let got = found(search(vec![
        table(),
        s("v"),
        f("array", vec![int(1), int(2)]),
    ]));
    assert_eq!(got.1, [1.0, 2.0]);
}

#[test]
fn a_wrong_number_of_arguments_is_refused() {
    let class = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION";
    refused(search(Vec::new()), class);
    refused(search(vec![table(), s("v")]), class);
    let exact = Expr::new(ExprNode::Literal(Literal::Boolean(true)));
    refused(with(vec![int(3), exact, int(1)]), class);
}

#[test]
fn a_wrong_or_repeated_name_is_refused() {
    refused(
        with(vec![int(3).alias("limit")]),
        "UNRECOGNIZED_PARAMETER_NAME",
    );
    refused(
        with(vec![s("v").alias("column")]),
        "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED",
    );
    refused(
        with(vec![int(3).alias("top_k"), int(4).alias("top_k")]),
        "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE",
    );
}

#[test]
fn the_first_argument_is_a_whole_table() {
    let class = "KRISHIV_UNSUPPORTED_FEATURE";
    refused(search(vec![s("t"), s("v"), vector()]), class);
    for spec in [
        TableArgSpec {
            partition_by: vec![Arc::new(c("id"))],
            ..TableArgSpec::default()
        },
        TableArgSpec {
            order_by: vec![SortOrder::asc(c("id"))],
            ..TableArgSpec::default()
        },
        TableArgSpec {
            single_partition: true,
            ..TableArgSpec::default()
        },
    ] {
        refused(search(vec![table_with(spec), s("v"), vector()]), class);
    }
}

#[test]
fn the_column_is_an_array_of_floats_of_the_table() {
    let column = |name: Expr| search(vec![table(), name, vector()]);
    refused(column(s("nope")), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
    for name in ["id", "d"] {
        refused(column(s(name)), "UNEXPECTED_INPUT_TYPE");
    }
    refused(column(int(1)), "UNEXPECTED_INPUT_TYPE");
    refused(column(null()), "DATATYPE_MISMATCH.UNEXPECTED_NULL");
}

#[test]
fn a_name_two_columns_have_is_ambiguous() {
    let twice = LogicalPlan::table(["t"]).project(vec![c("v"), c("v")]);
    let table = Expr::subquery(SubqueryKind::Table(TableArgSpec::default()), twice);
    refused(search(vec![table, s("v"), vector()]), "AMBIGUOUS_REFERENCE");
}

#[test]
fn the_query_vector_is_finite_and_not_empty() {
    let query = |q: Expr| search(vec![table(), s("v"), q]);
    let class = "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE";
    refused(query(f("array", Vec::new()).cast(floats())), class);
    // The last one is finite as a double only.
    for bad in [f64::NAN, f64::INFINITY, 1e300] {
        refused(query(f("array", vec![double(1.0), double(bad)])), class);
    }
    refused(
        query(f("array", vec![double(1.0), null()])),
        "DATATYPE_MISMATCH.UNEXPECTED_NULL",
    );
    refused(query(null()), "DATATYPE_MISMATCH.UNEXPECTED_NULL");
    refused(query(s("[1, 2]")), "UNEXPECTED_INPUT_TYPE");
    refused(
        query(f("array", vec![f("rand", Vec::new())])),
        "NON_FOLDABLE_ARGUMENT",
    );
}

#[test]
fn top_k_is_an_integer_from_1_to_10000() {
    assert_eq!(found(with(vec![int(1)])).2, 1);
    assert_eq!(found(with(vec![int(10_000)])).2, 10_000);
    for bad in [-1, 0, 10_001] {
        refused(with(vec![int(bad)]), "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE");
    }
    refused(with(vec![null()]), "DATATYPE_MISMATCH.UNEXPECTED_NULL");
    refused(with(vec![double(3.0)]), "UNEXPECTED_INPUT_TYPE");
    refused(with(vec![int(3).alias("exact")]), "UNEXPECTED_INPUT_TYPE");
}
