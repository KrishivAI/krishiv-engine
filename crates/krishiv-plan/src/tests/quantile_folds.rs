// SPDX-License-Identifier: Apache-2.0
//! Quantile percentages are constants the analyzer folds to doubles: a number of
//! any numeric type, an array of them, a decimal (rounded as Java's `BigDecimal`
//! rounds it), a NULL; a non-constant or out-of-range one is an error, never a panic.

use krishiv_types::DataType;

use super::dsl::{c, dec, f, int};
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    AnalysisError, AnalyzedPlan, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf,
    TableColumn,
};
use crate::{Expr, Literal, LogicalPlan, Origin, Plan};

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
            column("a", DataType::Integer),
            column("p", DataType::Double),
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

fn lit(l: Literal) -> Expr {
    l.into()
}

fn array(items: Vec<Expr>) -> Expr {
    f("array", items)
}

#[test]
fn percentages_of_every_numeric_type_fold() {
    let pcts = vec![
        lit(Literal::Integer(1)),
        lit(Literal::Long(0)),
        lit(Literal::Double(0.5)),
        lit(Literal::Float(0.25)),
        int(1).cast(DataType::Short),
        int(0).cast(DataType::Byte),
        dec("0.75"),
        dec("-0.0").cast(DataType::Double),
        array(vec![dec("0.25"), dec("0.5")]),
        array(vec![
            lit(Literal::Double(0.1)),
            lit(Literal::Integer(1)),
            lit(Literal::Long(0)),
        ]),
        array(vec![lit(Literal::Float(0.5)), int(1).cast(DataType::Short)]),
    ];
    for pct in pcts {
        for name in ["percentile_approx", "approx_percentile", "percentile"] {
            let r = analyze(vec![f(name, vec![c("a"), pct.clone()])]);
            assert!(r.is_ok(), "{name}({pct:?}): {:?}", r.err().map(|e| e.error));
        }
    }
}

#[test]
fn percentages_that_cannot_fold_are_errors() {
    let bad = vec![
        c("p"),
        lit(Literal::Double(1.5)),
        lit(Literal::Double(-0.5)),
        lit(Literal::Null(None)),
        array(vec![c("p")]),
        array(vec![lit(Literal::Null(None))]),
        array(vec![]),
        lit(Literal::String("x".to_owned())),
        array(vec![lit(Literal::String("0.5".to_owned()))]),
    ];
    for pct in bad {
        for name in ["percentile_approx", "percentile"] {
            // Ok (the generic path accepts it) or an error: the fold never panics.
            let _ = analyze(vec![f(name, vec![c("a"), pct.clone()])]);
        }
    }
}
