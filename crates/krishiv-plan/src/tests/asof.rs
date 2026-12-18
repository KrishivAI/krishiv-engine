// SPDX-License-Identifier: Apache-2.0
//! As-of joins built as Spark Connect builds them (`as_written: false`): operands
//! already per side, so a match whose two values read one input is refused.
//! That refusal is Krishiv's own (`KRISHIV_UNSUPPORTED_FEATURE`), not a Spark answer: Krishiv does not build
//! an as-of join whose match reads one side only.

use std::sync::Arc;

use krishiv_types::DataType;

use super::dsl::c;
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    AnalysisError, AnalyzedPlan, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf,
    TableColumn,
};
use crate::{AsOfDirection, AsOfMatch, JoinCondition, JoinKind, LogicalPlan, Origin, Plan};

fn run(plan: LogicalPlan) -> Result<AnalyzedPlan, AnalysisError> {
    let col = |name: &str| TableColumn {
        name: name.to_owned(),
        data_type: DataType::Timestamp,
        nullable: true,
        char_varchar: None,
    };
    let catalog = MemoryCatalog::new("spark_catalog")
        .with_table(&["default"], "l", vec![col("lt"), col("lu")], None)
        .with_table(&["default"], "r", vec![col("rt")], None);
    let plan = Plan::try_new(plan).map_err(|error| AnalysisError {
        error,
        origin: Origin::UNKNOWN,
    })?;
    block_on(DefaultAnalyzer.analyze(&plan, &context(catalog, ResolutionConf::default())))
}

fn connect(left: &str, right: &str) -> LogicalPlan {
    LogicalPlan::table(["l"]).as_of_join(
        LogicalPlan::table(["r"]),
        JoinKind::Inner,
        JoinCondition::None,
        AsOfMatch {
            left: Arc::new(c(left)),
            right: Arc::new(c(right)),
            direction: AsOfDirection::Backward,
            allow_exact: true,
            tolerance: None,
            distance: None,
            distance_on_every_pair: true,
            as_written: false,
            sort: None,
        },
    )
}

#[test]
fn a_connect_match_over_its_own_sides_resolves_and_one_over_one_side_is_refused() {
    let r = run(connect("lt", "rt"));
    assert!(r.is_ok(), "{:?}", r.err().map(|e| e.error));
    // Swapped operands are the match in the flipped direction.
    let r = run(connect("rt", "lt"));
    assert!(r.is_ok(), "{:?}", r.err().map(|e| e.error));
    for (l, r) in [("lt", "lu"), ("rt", "rt")] {
        let e = run(connect(l, r)).unwrap_err();
        assert_eq!(
            e.error.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{l} {r}: {}",
            e.error
        );
        assert!(
            e.error.to_string().contains("read the same input"),
            "{}",
            e.error
        );
    }
}
