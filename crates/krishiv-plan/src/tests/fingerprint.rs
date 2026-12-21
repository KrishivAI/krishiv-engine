// SPDX-License-Identifier: Apache-2.0
//! The definition fingerprint (`fingerprint.rs`, 0.4 M4 design §3.2, §10): equal under what a
//! deploy treats as cosmetic, different under every change that alters the analysis or the
//! result.

use krishiv_types::DataType;

use super::analyzer::run;
use super::dsl::{c, eq, int};
use crate::analyzer::testing::context;
use crate::analyzer::{MemoryCatalog, ResolutionConf, SparkProfile, TableColumn};
use crate::{
    LogicalPlan, PlanFingerprint, PlanNode, TableVersion, key_fingerprint, plan_fingerprint,
};

fn col(name: &str, t: DataType) -> TableColumn {
    TableColumn::new(name.to_owned(), t, true)
}

fn catalog(columns: Vec<TableColumn>, version: Option<TableVersion>) -> MemoryCatalog {
    MemoryCatalog::new("spark_catalog").with_table(&["default"], "t", columns, version)
}

fn ab() -> Vec<TableColumn> {
    vec![col("a", DataType::Integer), col("b", DataType::Long)]
}

fn fp_with(plan: LogicalPlan, catalog: MemoryCatalog, conf: ResolutionConf) -> PlanFingerprint {
    let ctx = context(catalog, conf);
    let analyzed = run(plan, &ctx).unwrap();
    plan_fingerprint(&analyzed.plan, SparkProfile::default(), &conf)
}

fn fp(plan: LogicalPlan, catalog: MemoryCatalog) -> PlanFingerprint {
    fp_with(plan, catalog, ResolutionConf::default())
}

fn t() -> LogicalPlan {
    LogicalPlan::table(["t"])
}

#[test]
fn fingerprint_is_deterministic() {
    let q = || t().project(vec![c("a")]);
    assert_eq!(fp(q(), catalog(ab(), None)), fp(q(), catalog(ab(), None)));
}

#[test]
fn fingerprint_stable_under_alias_spelling() {
    let x = t().alias("x").project(vec![c("x.a")]);
    let y = t().alias("y").project(vec![c("y.a")]);
    assert_eq!(fp(x, catalog(ab(), None)), fp(y, catalog(ab(), None)));
}

#[test]
fn fingerprint_same_on_recreated_source() {
    // Same name and schema, another pinned version (a dropped and recreated table).
    let q = || t().project(vec![c("a")]);
    assert_eq!(
        fp(q(), catalog(ab(), Some(TableVersion(3)))),
        fp(q(), catalog(ab(), Some(TableVersion(9)))),
    );
}

#[test]
fn an_added_unreferenced_column_leaves_the_fingerprint_equal() {
    let q = || t().filter(eq(c("a"), int(1))).project(vec![c("a")]);
    let mut wider = ab();
    wider.push(col("z", DataType::String));
    assert_eq!(fp(q(), catalog(ab(), None)), fp(q(), catalog(wider, None)));
}

#[test]
fn fingerprint_changes_on_referenced_column_type() {
    let q = || t().project(vec![c("a")]);
    let widened = vec![col("a", DataType::Long), col("b", DataType::Long)];
    assert_ne!(
        fp(q(), catalog(ab(), None)),
        fp(q(), catalog(widened, None))
    );
}

#[test]
fn fingerprint_changes_when_the_query_changes() {
    let base = fp(t().project(vec![c("a")]), catalog(ab(), None));
    let other_column = fp(t().project(vec![c("b")]), catalog(ab(), None));
    let filtered = fp(
        t().filter(eq(c("a"), int(1))).project(vec![c("a")]),
        catalog(ab(), None),
    );
    let other_literal = fp(
        t().filter(eq(c("a"), int(2))).project(vec![c("a")]),
        catalog(ab(), None),
    );
    let renamed_output = fp(t().project(vec![c("a").alias("x")]), catalog(ab(), None));
    let all = [base, other_column, filtered, other_literal, renamed_output];
    for (i, one) in all.iter().enumerate() {
        for two in &all[i + 1..] {
            assert_ne!(one, two);
        }
    }
}

#[test]
fn fingerprint_changes_on_ansi_conf() {
    let q = || t().project(vec![c("a")]);
    let ansi = |on| ResolutionConf {
        ansi: on,
        ..ResolutionConf::default()
    };
    assert_ne!(
        fp_with(q(), catalog(ab(), None), ansi(true)),
        fp_with(q(), catalog(ab(), None), ansi(false)),
    );
}

#[test]
fn fingerprint_changes_on_each_result_affecting_conf_flag() {
    let q = || t().project(vec![c("a")]);
    let base = fp(q(), catalog(ab(), None));
    let flipped = [
        ResolutionConf {
            case_sensitive: !ResolutionConf::default().case_sensitive,
            ..ResolutionConf::default()
        },
        ResolutionConf {
            timestamp_ntz: !ResolutionConf::default().timestamp_ntz,
            ..ResolutionConf::default()
        },
        ResolutionConf {
            legacy_count_bug: !ResolutionConf::default().legacy_count_bug,
            ..ResolutionConf::default()
        },
        ResolutionConf {
            decimal_precision_loss: !ResolutionConf::default().decimal_precision_loss,
            ..ResolutionConf::default()
        },
    ];
    for conf in flipped {
        assert_ne!(base, fp_with(q(), catalog(ab(), None), conf), "{conf:?}");
    }
}

#[test]
fn fingerprint_changes_with_the_spark_profile() {
    let ctx = context(catalog(ab(), None), ResolutionConf::default());
    let plan = run(t().project(vec![c("a")]), &ctx).unwrap().plan;
    let conf = ResolutionConf::default();
    assert_ne!(
        plan_fingerprint(&plan, SparkProfile::V4_2, &conf),
        plan_fingerprint(&plan, SparkProfile::V4_3, &conf),
    );
}

#[test]
fn a_scan_read_whole_keeps_every_column() {
    // The root is the scan itself: every column reaches the output, so a new column changes it.
    let mut wider = ab();
    wider.push(col("z", DataType::String));
    assert_ne!(fp(t(), catalog(ab(), None)), fp(t(), catalog(wider, None)));
    assert!(matches!(
        run(
            t(),
            &context(catalog(ab(), None), ResolutionConf::default())
        )
        .unwrap()
        .plan
        .root()
        .node,
        PlanNode::Scan(_)
    ));
}

#[test]
fn key_fingerprint_orders_and_folds_columns() {
    assert_eq!(key_fingerprint(&["A", "b"]), key_fingerprint(&["a", "B"]));
    assert_ne!(key_fingerprint(&["a", "b"]), key_fingerprint(&["b", "a"]));
    assert_ne!(key_fingerprint(&[]), key_fingerprint(&["a"]));
}

#[test]
fn fingerprint_bytes_round_trip() {
    let one = key_fingerprint(&["a"]);
    assert_eq!(PlanFingerprint::from_bytes(one.to_bytes()), one);
}
