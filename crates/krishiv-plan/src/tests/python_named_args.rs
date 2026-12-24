// SPDX-License-Identifier: Apache-2.0
//! Keyword arguments of Python UDFs (`f(b => v, a => k)`): the names stay in
//! the plan as written, in call order, and Python matches them. Expected
//! column names and errors are from Spark 4.0.0, 4.1.0 and 4.2.0 runs.

use std::ops::ControlFlow;
use std::sync::Arc;

use krishiv_types::DataType;

use super::dsl::{add, c, int, named_call};
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    AnalysisError, AnalyzedPlan, Analyzer as _, ArgType, Arity, BuiltinFunctions, CallTypes,
    DefaultAnalyzer, FunctionEntry, FunctionLookup, FunctionRegistry, Inputs, MemoryCatalog,
    ResolutionConf, SparkProfile, TableColumn,
};
use crate::walk::{Node, visit_distinct};
use crate::{
    Expr, ExprNode, FunctionId, FunctionKind, LogicalPlan, Plan, PythonEvalType, ResolvedExpr,
};

/// The built-ins, `f` (a plain UDF), `fpi` (a scalar iterator UDF) and `ga`
/// (a grouped-aggregate UDF).
struct Registry(BuiltinFunctions);

impl FunctionRegistry for Registry {
    fn lookup(&self, name: &[String], profile: SparkProfile) -> FunctionLookup {
        let (eval_type, kind) = match name {
            [n] if n == "f" => (PythonEvalType::ArrowBatched, FunctionKind::Scalar),
            [n] if n == "fpi" => (PythonEvalType::ScalarPandasIter, FunctionKind::Scalar),
            [n] if n == "ga" => (PythonEvalType::GroupedAggPandas, FunctionKind::Aggregate),
            _ => return self.0.lookup(name, profile),
        };
        FunctionLookup::Found(FunctionEntry {
            id: FunctionId::PythonUdf {
                name: name[0].as_str().into(),
                version: 1,
                eval_type,
                thread_safe: true,
                arg_names: Vec::new(),
            },
            kind,
            arity: Arity::any(),
            inputs: Inputs::Any,
            result: Arc::new(|_: &CallTypes<'_>| {
                Ok(ArgType {
                    data_type: Some(DataType::Long),
                    nullable: true,
                })
            }),
            deterministic: true,
        })
    }

    fn version(&self) -> u64 {
        1
    }
}

fn select_from_t(items: Vec<Expr>) -> Plan {
    Plan::try_new(LogicalPlan::table(["t"]).project(items)).unwrap()
}

fn analyze(
    items: Vec<Expr>,
    profile: SparkProfile,
    case_sensitive: bool,
) -> Result<AnalyzedPlan, AnalysisError> {
    let column = |name: &str| TableColumn {
        name: name.to_owned(),
        data_type: DataType::Integer,
        nullable: false,
        char_varchar: None,
    };
    let catalog = MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "t",
        vec![column("k"), column("v")],
        None,
    );
    let conf = ResolutionConf {
        case_sensitive,
        ..ResolutionConf::default()
    };
    let mut ctx = context(catalog, conf);
    ctx.profile = profile;
    ctx.functions = Arc::new(Registry(BuiltinFunctions::new()));
    block_on(DefaultAnalyzer.analyze(&select_from_t(items), &ctx))
}

fn ok(items: Vec<Expr>) -> AnalyzedPlan {
    analyze(items, SparkProfile::V4_2, false).unwrap()
}

/// The error class, with its subclass.
fn class(item: Expr, profile: SparkProfile, case_sensitive: bool) -> Option<String> {
    analyze(vec![item], profile, case_sensitive)
        .err()
        .map(|e| e.error.error_class().name().to_owned())
}

/// The names of every Python UDF call in the plan.
fn names(a: &AnalyzedPlan) -> Vec<Vec<Option<String>>> {
    let mut out = Vec::new();
    let _ = visit_distinct(Node::Plan(a.plan.root()), |n| {
        if let Node::Expr(e) = n
            && let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
            && let FunctionId::PythonUdf { arg_names, .. } = &f.id
        {
            out.push(arg_names.clone());
        }
        ControlFlow::Continue(())
    });
    out
}

fn output(a: &AnalyzedPlan) -> Vec<String> {
    a.output.iter().map(|o| o.name.clone()).collect()
}

#[test]
fn names_stay_in_call_order_and_show_in_the_column_name() {
    let a = ok(vec![
        named_call("f", &[(Some("b"), c("v")), (Some("a"), c("k"))]),
        named_call("f", &[(None, c("k")), (Some("b"), c("v"))]),
        named_call("f", &[(Some("a b"), add(c("k"), int(1)))]),
        named_call("f", &[(None, c("k"))]),
    ]);
    assert_eq!(
        output(&a),
        [
            "f(b => v, a => k)",
            "f(k, b => v)",
            "f(a b => (k + 1))",
            "f(k)"
        ]
    );
    let some = |n: &str| Some(n.to_owned());
    let mut got = names(&a);
    got.sort();
    let mut want = vec![
        vec![some("b"), some("a")],
        vec![None, some("b")],
        vec![some("a b")],
        vec![],
    ];
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn an_aggregate_udf_takes_names() {
    let a = ok(vec![named_call(
        "ga",
        &[(Some("y"), c("v")), (Some("x"), c("k"))],
    )]);
    assert_eq!(output(&a), ["ga(y => v, x => k)"]);
    assert_eq!(names(&a).len(), 1);
}

#[test]
fn calls_with_swapped_names_are_different_calls() {
    let one = ok(vec![named_call(
        "f",
        &[(Some("a"), c("k")), (Some("b"), c("v"))],
    )]);
    let two = ok(vec![named_call(
        "f",
        &[(Some("b"), c("k")), (Some("a"), c("v"))],
    )]);
    let function = |a: &AnalyzedPlan| {
        let mut found = None;
        let _ = visit_distinct(Node::Plan(a.plan.root()), |n| {
            if let Node::Expr(e) = n
                && let ExprNode::Resolved(ResolvedExpr::Function(_)) = &e.node
            {
                found = Some(e.clone());
            }
            ControlFlow::Continue(())
        });
        found.unwrap()
    };
    assert_ne!(function(&one), function(&two));
}

#[test]
fn iterator_udfs_and_spark_3_5_refuse_names() {
    let refused = Some("NAMED_PARAMETERS_NOT_SUPPORTED".to_owned());
    let call = |f| named_call(f, &[(Some("a"), c("k"))]);
    assert_eq!(class(call("fpi"), SparkProfile::V4_2, false), refused);
    let error = analyze(vec![call("fpi")], SparkProfile::V4_2, false).unwrap_err();
    let message = error.error.to_string();
    assert!(message.contains("`fpi`"), "{message}");
    // Spark 3.5.9 fails later, at run time, with INTERNAL_ERROR (known-differences.md).
    assert_eq!(class(call("f"), SparkProfile::V3_5, false), refused);
    assert_eq!(class(call("f"), SparkProfile::V4_0, false), None);
}

#[test]
fn the_order_of_arguments_is_checked() {
    let late = named_call("f", &[(Some("a"), c("k")), (None, c("v"))]);
    assert_eq!(
        class(late, SparkProfile::V4_2, false).as_deref(),
        Some("UNEXPECTED_POSITIONAL_ARGUMENT")
    );
    let twice = |a, b| named_call("f", &[(Some(a), c("k")), (Some(b), c("v"))]);
    let double = "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE";
    assert_eq!(
        class(twice("a", "a"), SparkProfile::V4_0, false).as_deref(),
        Some(double)
    );
    // Names that differ in case only: an error from 4.1, unless names are
    // case-sensitive.
    assert_eq!(
        class(twice("a", "A"), SparkProfile::V4_1, false).as_deref(),
        Some(double)
    );
    assert_eq!(class(twice("a", "A"), SparkProfile::V4_1, true), None);
    assert_eq!(class(twice("a", "A"), SparkProfile::V4_0, false), None);
}
