// SPDX-License-Identifier: Apache-2.0
//! Tests of the metadata-only `DELETE` (commit protocol §3: Spark's
//! `SupportsDeleteV2` over `SparkTable.canDeleteWhere` / `deleteWhere`,
//! iceberg-spark 1.12.0) through `IcebergRowLevel`, committed by
//! `sink_tests`' catalog: the planning-time choice on partitions and on
//! metrics alone, the `delete` snapshot, an always-false filter, and the
//! removals decided on the head of every attempt (a concurrent file selected
//! whole is removed too, one matched in part is a commit conflict).

use std::sync::Arc;

use iceberg::spec::Operation;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::{RowLevelOperation, RowLevelTable, RowLevelWrite, TableProvider};
use krishiv_io::{CmpOp, ColumnPath, PushdownExpr, ScalarValue};

use super::cow_tests::{append, create, get, live, summary};
use super::provider::IcebergTableProvider;
use super::provider_tests::{Env, env};
use super::sink_tests::{Catalog, expected, input_schema, provider, range, read_back, run};

fn id_at_least(v: i64) -> PushdownExpr {
    PushdownExpr::cmp(ColumnPath::new("id"), CmpOp::GtEq, ScalarValue::Int64(v))
}

pub(super) fn x_is(v: i32) -> PushdownExpr {
    PushdownExpr::cmp(ColumnPath::new("x"), CmpOp::Eq, ScalarValue::Int32(v))
}

pub(super) fn table(p: &IcebergTableProvider) -> Arc<dyn RowLevelTable> {
    p.row_level(RowLevelOperation::Delete).unwrap()
}

/// `deleteWhere(filter)` through the provider `p`.
pub(super) fn delete_where(
    env: &Env,
    p: &IcebergTableProvider,
    filter: &PushdownExpr,
) -> Result<(), KrishivError> {
    let mut r = RowLevelWrite::new(
        RowLevelOperation::Delete,
        "`db`.`t`",
        input_schema(),
        Vec::new(),
        None,
    );
    r.write_id = Some(format!("dw-{}", super::sink::unique_u64()));
    let sink = table(p).delete_where(&r, filter)?;
    let input = krishiv_exec::testing::Batches::new(input_schema(), Vec::new());
    run(env, sink, input, None).0
}

/// Unpartitioned: only the strict metrics decide. `id >= 10` takes the
/// second append's files whole; `id >= 5` matches the first append's in part.
#[test]
fn metrics_decide_an_unpartitioned_table() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    append(&env, &catalog, range(10, 20));
    let p = provider(&env, &catalog.location(), &catalog);
    let rl = table(&p);
    assert!(rl.can_delete_where(&id_at_least(10)).unwrap());
    assert!(!rl.can_delete_where(&id_at_least(5)).unwrap());
    // A file the scan's filter skips is not asked.
    assert!(rl.can_delete_where(&id_at_least(100)).unwrap());
    assert!(rl.can_delete_where(&PushdownExpr::Constant(false)).unwrap());
    // A filter the strict side cannot evaluate never converts.
    let nan = PushdownExpr::cmp(
        ColumnPath::new("id"),
        CmpOp::Lt,
        ScalarValue::Float64(f64::NAN),
    );
    assert!(!rl.can_delete_where(&nan).unwrap());

    delete_where(&env, &p, &id_at_least(10)).unwrap();
    let m = catalog.metadata();
    assert_eq!(read_back(&env, &catalog), expected(0..10));
    let (op, s) = summary(&m);
    assert_eq!(op, Operation::Delete);
    assert_eq!(get(&s, "deleted-records"), Some("10"));
    assert_eq!(get(&s, "added-data-files"), None);
    live(&env, &m);
}

/// Partitioned by `x` (identity): a partition is taken whole by the strict
/// projection; a conjunct on another column straddling a partition's file is
/// not.
#[test]
fn partitions_decide_a_partitioned_table() {
    let env = env();
    let t = create(&env, 2, true, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 9));
    let p = provider(&env, &catalog.location(), &catalog);
    let rl = table(&p);
    assert!(rl.can_delete_where(&x_is(1)).unwrap());
    let straddling = PushdownExpr::And(vec![x_is(1), id_at_least(4)]);
    assert!(!rl.can_delete_where(&straddling).unwrap());

    delete_where(&env, &p, &x_is(1)).unwrap();
    // 1, 4 and 7 had x = 1.
    assert_eq!(read_back(&env, &catalog), expected([0, 2, 3, 5, 6, 8]));
    let (op, s) = summary(&catalog.metadata());
    assert_eq!(op, Operation::Delete);
    assert_eq!(get(&s, "deleted-data-files"), Some("1"));
    assert_eq!(get(&s, "changed-partition-count"), Some("1"));
    live(&env, &catalog.metadata());
}

/// An always-false filter commits nothing (`SparkTable.java:266-269`).
#[test]
fn an_always_false_filter_commits_nothing() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 4));
    let p = provider(&env, &catalog.location(), &catalog);
    delete_where(&env, &p, &PushdownExpr::Constant(false)).unwrap();
    // Folded as Java's `Expressions.and` / `or` / `not` fold while converting.
    delete_where(
        &env,
        &p,
        &PushdownExpr::And(vec![PushdownExpr::Constant(false), id_at_least(10)]),
    )
    .unwrap();
    delete_where(
        &env,
        &p,
        &PushdownExpr::Or(vec![
            PushdownExpr::Constant(false),
            PushdownExpr::Not(Box::new(PushdownExpr::Constant(true))),
        ]),
    )
    .unwrap();
    assert_eq!(catalog.metadata().snapshots().count(), 1);
    assert_eq!(read_back(&env, &catalog), expected(0..4));
}

/// A concurrent append the filter selects whole is deleted with the base's
/// files: the removals are decided on the head, with no validation.
#[test]
fn a_concurrent_file_selected_whole_is_deleted_too() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    append(&env, &catalog, range(10, 20));
    let p = provider(&env, &catalog.location(), &catalog);
    assert!(table(&p).can_delete_where(&id_at_least(10)).unwrap());
    // Foreign, after planning.
    append(&env, &catalog, range(20, 25));
    delete_where(&env, &p, &id_at_least(10)).unwrap();
    assert_eq!(read_back(&env, &catalog), expected(0..10));
    let (op, s) = summary(&catalog.metadata());
    assert_eq!(op, Operation::Delete);
    assert_eq!(get(&s, "deleted-records"), Some("15"));
    // Two appends, the foreign one and the delete.
    assert_eq!(catalog.metadata().snapshots().count(), 4);
    live(&env, &catalog.metadata());
}

/// A concurrent append the filter matches only in part fails the commit as a
/// conflict (40001: a re-run plans a rewrite and succeeds), with Java's
/// `ManifestFilterManager` text, not the overwrite's 22000.
#[test]
fn a_concurrent_file_matched_in_part_is_a_conflict() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    append(&env, &catalog, range(10, 20));
    let p = provider(&env, &catalog.location(), &catalog);
    assert!(table(&p).can_delete_where(&id_at_least(10)).unwrap());
    append(&env, &catalog, range(5, 15));
    let e = delete_where(&env, &p, &id_at_least(10)).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{e}"
    );
    assert_eq!(e.sql_state(), Some("40001"), "{e}");
    assert!(
        e.to_string()
            .contains("Cannot delete file where some, but not all, rows match filter"),
        "{e}"
    );
    assert_eq!(catalog.metadata().snapshots().count(), 3);
    live(&env, &catalog.metadata());
}

/// A filter holding a part the strict side cannot evaluate is refused
/// before anything is written.
#[test]
fn an_unevaluable_filter_is_refused() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 4));
    let p = provider(&env, &catalog.location(), &catalog);
    let nan = PushdownExpr::cmp(
        ColumnPath::new("id"),
        CmpOp::Lt,
        ScalarValue::Float64(f64::NAN),
    );
    let e = delete_where(&env, &p, &nan).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert_eq!(catalog.metadata().snapshots().count(), 1);
}
