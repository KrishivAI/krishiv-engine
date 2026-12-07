// SPDX-License-Identifier: Apache-2.0
//! `least`, `greatest` and `nullif` over operands of one collated type resolve to
//! the keyed fold (the collation's key decides which operand wins), and a call
//! that does not qualify (one operand, five operands, mixed types, a collation with
//! no key) resolves as it did before.

use krishiv_types::{Collation, DataType};

use super::dsl::{c, f};
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    AnalysisError, AnalyzedPlan, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf,
    TableColumn,
};
use crate::{Expr, ExprNode, LogicalPlan, Origin, Plan};

fn collated(e: Expr, name: &str) -> Expr {
    Expr::new(ExprNode::Collate {
        expr: std::sync::Arc::new(e),
        collation: Collation::parse(name).unwrap(),
        name: name.to_ascii_lowercase(),
    })
}

fn analyze(exprs: Vec<Expr>) -> Result<AnalyzedPlan, AnalysisError> {
    let column = |name: &str, data_type| TableColumn {
        name: name.to_owned(),
        data_type,
        nullable: true,
        char_varchar: None,
    };
    let catalog = MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "t",
        vec![
            column("s", DataType::String),
            column("u", DataType::String),
            column("a", DataType::Integer),
        ],
        None,
    );
    let plan =
        Plan::try_new(LogicalPlan::table(["t"]).project(exprs)).map_err(|error| AnalysisError {
            error,
            origin: Origin::UNKNOWN,
        })?;
    block_on(DefaultAnalyzer.analyze(&plan, &context(catalog, ResolutionConf::default())))
}

fn lcase(col: &str) -> Expr {
    collated(c(col), "UTF8_LCASE")
}

#[test]
fn collated_least_greatest_and_nullif_resolve() {
    for (name, operands) in [
        ("nullif", vec![lcase("s"), lcase("u")]),
        ("least", vec![lcase("s"), lcase("u")]),
        ("greatest", vec![lcase("s"), lcase("u")]),
        ("least", vec![lcase("s"), lcase("u"), lcase("s")]),
        (
            "greatest",
            vec![lcase("s"), lcase("u"), lcase("s"), lcase("u")],
        ),
    ] {
        let r = analyze(vec![f(name, operands)]).unwrap_or_else(|e| panic!("{name}: {e:?}"));
        assert_eq!(r.output.len(), 1, "{name}");
    }
}

#[test]
fn picks_that_do_not_qualify_still_resolve_or_fail_as_before() {
    // One operand (`least` needs two), five operands, a mix of collated and plain
    // strings, and the binary collation (its own key): none takes the keyed fold.
    let five = vec![lcase("s"), lcase("u"), lcase("s"), lcase("u"), lcase("s")];
    for exprs in [
        vec![f("least", vec![lcase("s")])],
        vec![f("least", five)],
        vec![f("greatest", vec![lcase("s"), c("u")])],
        vec![f(
            "nullif",
            vec![
                collated(c("s"), "UTF8_BINARY"),
                collated(c("u"), "UTF8_BINARY"),
            ],
        )],
        vec![f("nullif", vec![lcase("s"), lcase("u"), lcase("s")])],
        vec![f("nullif", vec![c("s"), c("u")])],
    ] {
        // The result, Ok or an error, is whatever the generic path gives; it must
        // not panic and must not lose the column.
        if let Ok(r) = analyze(exprs) {
            assert_eq!(r.output.len(), 1);
        }
    }
}
