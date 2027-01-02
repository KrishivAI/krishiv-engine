// SPDX-License-Identifier: Apache-2.0
//! A restricted table's plan: its order, its shape on Iceberg's NULL, NaN and zero rules, and every refusal.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_types::DataType;

use super::*;
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    AccessDecision, AccessPolicy, AnalysisContext, Analyzer as _, BoxFuture, DefaultAnalyzer,
    MemoryCatalog, PolicyVersion, Principal, Privilege, ResolutionConf, RowColumnPolicy, Securable,
    TableColumn,
};
use crate::{LogicalPlan, Plan, PlanNode, ReadSource};

const REFUSED: &str = "KRISHIV_INSUFFICIENT_PERMISSIONS";

/// Answers one policy for every table.
struct Answer(AccessDecision);

impl AccessPolicy for Answer {
    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, krishiv_common::error::KrishivError>> {
        Box::pin(std::future::ready(Ok(self.0.clone())))
    }

    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }
}

/// `t(id BIGINT NOT NULL, name STRING, x DOUBLE, y FLOAT)` under `r`.
fn ctx(r: Option<ReadRestriction>) -> AnalysisContext {
    let columns = vec![
        TableColumn::new("id", DataType::Long, false),
        TableColumn::new("name", DataType::String, true),
        TableColumn::new("x", DataType::Double, true),
        TableColumn::new("y", DataType::Float, true),
    ];
    let mut catalog =
        MemoryCatalog::new("spark_catalog").with_table(&["default"], "t", columns, None);
    if let Some(r) = r {
        catalog = catalog.with_restriction(&["default"], "t", r);
    }
    context(catalog, ResolutionConf::default())
}

fn read(ctx: &AnalysisContext, plan: LogicalPlan) -> Result<crate::analyzer::AnalyzedPlan, String> {
    let plan = Plan::try_new(plan).map_err(|e| e.to_string())?;
    block_on(DefaultAnalyzer.analyze(&plan, ctx)).map_err(|e| {
        let text = format!("{e} {e:?}");
        assert!(!text.contains("canary"), "{text}");
        e.error.error_class().name().to_owned()
    })
}

/// The nodes from the barrier down to the scan.
fn nodes(plan: &crate::analyzer::AnalyzedPlan) -> Vec<PlanNode> {
    let mut at = Arc::clone(plan.plan.root());
    let mut out = Vec::new();
    loop {
        let next = match &at.node {
            PlanNode::SecurityBarrier { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => Some(Arc::clone(input)),
            _ => None,
        };
        out.push(at.node.clone());
        match next {
            Some(n) => at = n,
            None => return out,
        }
    }
}

fn kinds(plan: &crate::analyzer::AnalyzedPlan) -> Vec<&'static str> {
    nodes(plan)
        .iter()
        .map(|n| match n {
            PlanNode::SecurityBarrier { .. } => "barrier",
            PlanNode::Filter { .. } => "filter",
            PlanNode::Project { .. } => "project",
            PlanNode::Scan(_) => "scan",
            _ => "other",
        })
        .collect()
}

fn filter(p: RowPredicate) -> ReadRestriction {
    ReadRestriction {
        row_filter: Some(p),
        masks: BTreeMap::new(),
    }
}

fn masks(m: &[(&str, ColumnMask)]) -> ReadRestriction {
    ReadRestriction {
        row_filter: None,
        masks: m
            .iter()
            .map(|(n, m)| ((*n).to_owned(), m.clone()))
            .collect(),
    }
}

fn cmp(op: PredicateOp, column: &str, value: Literal) -> RowPredicate {
    RowPredicate::Compare {
        op,
        column: column.to_owned(),
        value,
    }
}

fn table() -> LogicalPlan {
    LogicalPlan::table(["t"])
}

/// The text of the row filter `p` becomes.
fn built(p: RowPredicate) -> String {
    let plan = read(&ctx(Some(filter(p))), table()).unwrap();
    assert_eq!(kinds(&plan), ["barrier", "filter", "scan"]);
    match &nodes(&plan)[1] {
        PlanNode::Filter { predicate, .. } => predicate.to_string(),
        _ => unreachable!(),
    }
}

#[test]
fn the_filter_runs_below_the_masks_and_both_below_the_barrier() {
    let r = ReadRestriction {
        row_filter: Some(cmp(
            PredicateOp::Eq,
            "name",
            Literal::String("canary".to_owned()),
        )),
        masks: [("name".to_owned(), ColumnMask::Null)].into(),
    };
    assert_eq!(format!("{r:?}"), "ReadRestriction(..)");
    let plan = read(&ctx(Some(r)), table()).unwrap();
    assert_eq!(kinds(&plan), ["barrier", "project", "filter", "scan"]);
    let names: Vec<_> = plan.output.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "name", "x", "y"]);
    let plan = read(&ctx(None), table()).unwrap();
    assert_eq!(kinds(&plan), ["scan"]);
}

#[test]
fn comparisons_are_never_null_and_never_true_for_nan() {
    let long = || cmp(PredicateOp::Gt, "id", Literal::Long(1));
    let double = |op| cmp(op, "x", Literal::Double(1.0));
    let texts = [
        built(long()),
        built(cmp(
            PredicateOp::Lt,
            "name",
            Literal::String("b".to_owned()),
        )),
        built(double(PredicateOp::Lt)),
        built(double(PredicateOp::GtEq)),
        built(cmp(PredicateOp::Gt, "y", Literal::Float(1.0))),
        built(RowPredicate::Not(Box::new(double(PredicateOp::Eq)))),
        built(RowPredicate::IsNan("y".to_owned())),
        built(RowPredicate::In {
            column: "id".to_owned(),
            values: vec![Literal::Long(1), Literal::Long(2)],
        }),
        built(RowPredicate::In {
            column: "id".to_owned(),
            values: vec![],
        }),
        built(RowPredicate::StartsWith {
            column: "name".to_owned(),
            prefix: "a".to_owned(),
        }),
        built(RowPredicate::And(vec![])),
        built(RowPredicate::Or(vec![])),
        built(RowPredicate::Or(vec![
            long(),
            RowPredicate::IsNull("x".to_owned()),
            RowPredicate::Always(false),
        ])),
    ];
    insta::assert_snapshot!(texts.join("\n"));
}

#[test]
fn a_test_two_readings_answer_differently_hides_the_row() {
    let not = |p| RowPredicate::Not(Box::new(p));
    let list = |values: &[f64]| RowPredicate::In {
        column: "x".to_owned(),
        values: values.iter().map(|v| Literal::Double(*v)).collect(),
    };
    let mut texts = Vec::new();
    for op in [
        PredicateOp::Eq,
        PredicateOp::Lt,
        PredicateOp::LtEq,
        PredicateOp::Gt,
        PredicateOp::GtEq,
    ] {
        for zero in [-0.0, 0.0] {
            texts.push(built(cmp(op, "x", Literal::Double(zero))));
            texts.push(built(not(cmp(op, "x", Literal::Double(zero)))));
        }
    }
    let name = || cmp(PredicateOp::Lt, "name", Literal::String("b".to_owned()));
    let equal = || cmp(PredicateOp::Eq, "x", Literal::Double(0.0));
    let less = || cmp(PredicateOp::Lt, "x", Literal::Double(0.0));
    let either = || RowPredicate::Or(vec![equal(), less()]);
    texts.extend([
        built(cmp(PredicateOp::Eq, "y", Literal::Float(0.0))),
        built(not(cmp(PredicateOp::Gt, "y", Literal::Float(1.0)))),
        built(not(name())),
        built(not(not(name()))),
        built(not(RowPredicate::And(vec![name(), not(name())]))),
        built(not(cmp(PredicateOp::Lt, "id", Literal::Long(1)))),
        built(list(&[0.0, 1.0])),
        built(list(&[-0.0])),
        built(list(&[0.0, -0.0])),
        built(not(list(&[0.0]))),
        // Each part hides a row the other shows: read whole, one reading at a time.
        built(either()),
        built(not(RowPredicate::And(vec![not(equal()), not(less())]))),
        built(RowPredicate::And(vec![equal(), less()])),
        built(not(either())),
        built(RowPredicate::Or(vec![
            less(),
            cmp(PredicateOp::Eq, "id", Literal::Long(1)),
        ])),
    ]);
    insta::assert_snapshot!(texts.join("\n"));
}

#[test]
fn what_does_not_fit_the_columns_is_refused() {
    let mut deep = RowPredicate::Always(true);
    for _ in 0..200 {
        deep = RowPredicate::Not(Box::new(deep));
    }
    for (case, p) in [
        ("no such column", RowPredicate::IsNull("canary".to_owned())),
        ("another case", RowPredicate::IsNull("NAME".to_owned())),
        (
            "another type",
            cmp(PredicateOp::Eq, "id", Literal::Integer(1)),
        ),
        ("NULL", cmp(PredicateOp::Eq, "id", Literal::Null(None))),
        (
            "typed NULL",
            cmp(PredicateOp::Eq, "id", Literal::Null(Some(DataType::Long))),
        ),
        ("NaN", cmp(PredicateOp::Lt, "x", Literal::Double(f64::NAN))),
        (
            "NaN in a list",
            RowPredicate::In {
                column: "y".to_owned(),
                values: vec![Literal::Float(f32::NAN)],
            },
        ),
        (
            "NaN test of a string",
            RowPredicate::IsNan("name".to_owned()),
        ),
        (
            "prefix of a number",
            RowPredicate::StartsWith {
                column: "id".to_owned(),
                prefix: "1".to_owned(),
            },
        ),
        ("too deep", deep),
        (
            "one bad part",
            RowPredicate::Or(vec![
                RowPredicate::Always(true),
                RowPredicate::IsNull("nosuch".to_owned()),
            ]),
        ),
    ] {
        assert_eq!(
            read(&ctx(Some(filter(p))), table()).unwrap_err(),
            REFUSED,
            "{case}"
        );
    }
    for (case, m) in [
        ("NULL in a required column", ("id", ColumnMask::Null)),
        ("no such column", ("nosuch", ColumnMask::Null)),
        (
            "an action of another type",
            ("x", ColumnMask::Apply(MaskAction::Sha256QueryLocal)),
        ),
    ] {
        assert_eq!(
            read(&ctx(Some(masks(&[m]))), table()).unwrap_err(),
            REFUSED,
            "{case}"
        );
    }
}

#[test]
fn a_query_local_digest_is_the_salted_call() {
    let r = masks(&[("name", ColumnMask::Apply(MaskAction::Sha256QueryLocal))]);
    let plan = read(&ctx(Some(r)), table()).unwrap();
    assert!(
        format!("{:?}", plan.plan).contains("__iceberg_mask_salted"),
        "{:?}",
        plan.plan
    );
}

#[test]
fn the_policy_and_the_catalog_both_apply() {
    let with = |r, policy| {
        let mut c = ctx(Some(r));
        c.policy = Arc::new(Answer(AccessDecision::AllowWith(policy)));
        read(&c, table())
    };
    let mask = |column: &str| RowColumnPolicy {
        row_filter: None,
        column_masks: [(column.to_owned(), Arc::new(Expr::column(["name"])))].into(),
    };
    let null = || masks(&[("name", ColumnMask::Null)]);
    // The same column in both.
    assert_eq!(with(null(), mask("name")).unwrap_err(), REFUSED);
    // Another column's mask reads the masked value: the catalog's projection is the lower one.
    let mut both = null();
    both.row_filter = Some(cmp(PredicateOp::Gt, "id", Literal::Long(1)));
    let policy = RowColumnPolicy {
        row_filter: Some(Arc::new(Expr::new(ExprNode::Literal(Literal::Boolean(
            true,
        ))))),
        ..RowColumnPolicy::default()
    };
    let plan = with(both, policy).unwrap();
    assert_eq!(
        kinds(&plan),
        ["barrier", "project", "filter", "filter", "scan"]
    );
}

#[test]
fn reads_a_barrier_cannot_guard_are_refused_under_a_restriction() {
    use krishiv_common::secret::OptionValue;
    let restricted = || ctx(Some(filter(RowPredicate::Always(true))));
    let resolved = read(&ctx(None), table()).unwrap().plan;
    let e = block_on(DefaultAnalyzer.analyze(&resolved, &restricted())).unwrap_err();
    assert_eq!(e.error.error_class().name(), REFUSED);
    let feed = LogicalPlan::new(PlanNode::Read(ReadSource::table(
        vec!["t".to_owned()],
        [(
            "readChangeFeed".to_owned(),
            OptionValue::from_user("readChangeFeed", "true"),
        )]
        .into(),
    )));
    assert_eq!(read(&restricted(), feed).unwrap_err(), REFUSED);
}
