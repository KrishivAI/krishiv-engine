// SPDX-License-Identifier: Apache-2.0
//! Which changes of a plan change its operators' hashes and which do not, the states a descriptor names against
//! those the operators write, and a refresh that takes its state under ids of an earlier plan.

use std::collections::BTreeSet;
use std::sync::Arc;

use futures::TryStreamExt as _;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction};
use krishiv_exec::physical::{ScanFilter, StreamDeltaJoinPlan};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_plan::{
    BoundColumn, Builtin, ExprNode, FunctionId, FunctionKind, Literal, ResolvedExpr,
    ResolvedFunction, TableVersionSpec, TimeTravel,
};
use krishiv_state::{KeyRef, StateSlot, StateSlots};
use krishiv_types::stream::EpochId;

use super::*;
use crate::delta_scan::tests::MemoryChanges;
use crate::plan_check::OperatorHashes;
use crate::refresh::lower::tests::{
    DISTINCT, GROUPS, JOIN, Restore, TOTAL, aggregate, apply, backend, distinct, joined, lower,
    physical, rows, run, scan, total,
};

fn bound(id: u64) -> BoundColumn {
    BoundColumn {
        id: AttrId(id),
        name: "v".to_owned(),
        data_type: DataType::Long,
        nullable: false,
    }
}

/// `v > than`, with `v` as attribute `id`.
fn greater(id: u64, than: i64) -> Arc<Expr> {
    let column = Expr::new(ExprNode::Resolved(ResolvedExpr::Column(bound(id))));
    let args = vec![
        Arc::new(column),
        Arc::new(Expr::new(ExprNode::Literal(Literal::Long(than)))),
    ];
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Builtin(Builtin::Gt),
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::Boolean,
            nullable: true,
            deterministic: true,
        },
    ))))
}

fn filter(input: PhysNode, id: u64, than: i64) -> PhysNode {
    PhysNode::Filter {
        input: Box::new(input),
        layout: vec![AttrId(id)],
        predicate: greater(id, than),
        subqueries: Vec::new(),
    }
}

/// [`scan`] after `change`.
fn scan_with(change: impl FnOnce(&mut ScanNode)) -> PhysNode {
    let mut node = scan();
    let PhysNode::StreamDeltaScan(plan) = &mut node else {
        panic!("a scan of changes");
    };
    change(&mut plan.scan);
    node
}

fn table(name: &str) -> PhysNode {
    scan_with(|scan| {
        let ReadSource::Table { name: parts, .. } = &mut scan.scan.source else {
            panic!("a table");
        };
        *parts = vec![name.to_owned()];
    })
}

fn pushed(id: u64, than: i64, exact: bool) -> PhysNode {
    scan_with(|scan| {
        scan.scan.output = vec![bound(id)];
        scan.filter = Some(ScanFilter {
            layout: vec![AttrId(id)],
            predicate: greater(id, than),
            exact,
        });
    })
}

fn side(input: PhysNode) -> DeltaJoinInput {
    DeltaJoinInput {
        input,
        keys: vec![0],
        projection: vec![0],
    }
}

/// `left` and `right` joined by `v`, on a condition over `v` of the left as well when there is one.
fn join(left: PhysNode, right: PhysNode, than: Option<i64>) -> PhysNode {
    PhysNode::StreamDeltaJoin(StreamDeltaJoinPlan {
        operator_id: JOIN,
        inputs: vec![side(left), side(right)],
        null_safe: vec![false],
        residual: residual(than),
    })
}

fn residual(than: Option<i64>) -> Option<Residual> {
    than.map(|than| Residual {
        layout: vec![AttrId(1), AttrId(2)],
        conjuncts: vec![greater(1, than)],
    })
}

fn match_join(join_type: JoinType, than: Option<i64>) -> PhysNode {
    PhysNode::StreamMatchJoin(StreamMatchJoinPlan {
        operator_id: JOIN,
        inputs: vec![side(table("a")), side(table("b"))],
        join_type,
        null_safe: vec![false],
        residual: residual(than),
    })
}

fn tables() -> [Arc<MemoryChanges>; 2] {
    let table = || {
        Arc::new(MemoryChanges::new(&[
            &[(1, 1), (2, 2), (3, 1)],
            &[(2, -1), (4, 1)],
        ]))
    };
    [table(), table()]
}

fn operators(root: PhysNode) -> Vec<(OperatorId, OperatorDescriptor)> {
    let lowered = lower(root, &tables(), (None, 0), &backend(), &Restore::new()).unwrap();
    lowered.operators().to_vec()
}

/// The hashes of the operator nearest the view.
fn hashes(root: PhysNode) -> OperatorHashes {
    let (_, descriptor) = operators(root).remove(0);
    OperatorHashes {
        lineage: descriptor.lineage,
        detail: descriptor.detail,
    }
}

#[test]
fn a_filter_hashes_alike_in_the_scan_and_above_it() {
    let above = hashes(distinct(filter(scan(), 7, 3)));
    assert_eq!(hashes(distinct(filter(scan(), 90, 3))), above, "another id");
    let checked_again = filter(pushed(8, 3, false), 8, 3);
    assert_eq!(hashes(distinct(checked_again)), above, "pushed, not exact");

    // The tables of these tests apply no filter: the rows of the scan alone.
    let field = arrow_schema::Field::new("v", arrow_schema::DataType::Int64, false);
    let schema = Schema::new(vec![field]);
    let rows = |node: &PhysNode| match node {
        PhysNode::StreamDeltaScan(plan) => Rows::scan(&plan.scan, &schema).unwrap(),
        _ => panic!("a scan of changes"),
    };
    let filtered = rows(&scan()).above(&filter(scan(), 7, 3)).unwrap();
    assert_eq!(rows(&pushed(8, 3, true)), filtered, "pushed");
    assert_eq!(rows(&pushed(8, 3, false)), rows(&scan()), "applied above");

    assert_ne!(hashes(distinct(filter(scan(), 7, 4))), above);
    assert_ne!(hashes(distinct(scan())), above);
}

#[test]
fn a_join_is_known_by_its_tables_in_their_order() {
    let ab = hashes(join(table("a"), table("b"), None));
    assert_eq!(hashes(join(table("a"), table("b"), None)), ab);
    // The state `arr_0` would hold the other table's rows.
    let ba = hashes(join(table("b"), table("a"), None));
    assert_ne!(ba.lineage, ab.lineage);
    let ac = hashes(join(table("a"), table("c"), None));
    assert_ne!(ac.lineage, ab.lineage);

    // A condition is what is asked of the same rows.
    let on = hashes(join(table("a"), table("b"), Some(1)));
    assert_eq!(on.lineage, ab.lineage);
    assert_ne!(on.detail, ab.detail);
    let other = hashes(join(table("a"), table("b"), Some(2)));
    assert_ne!(other.detail, on.detail);

    let kinds = [
        JoinType::LeftOuter,
        JoinType::FullOuter,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ];
    let mut seen = BTreeSet::from([ab.lineage]);
    for kind in kinds {
        assert!(
            seen.insert(hashes(match_join(kind, None)).lineage),
            "{kind:?}"
        );
    }
}

#[test]
fn an_operator_is_known_by_what_is_below_it() {
    let over = |input| {
        let sum = AggregateExpr::new(
            AggregateFunction::Sum,
            0,
            arrow_schema::DataType::Int64,
            "s",
        );
        hashes(aggregate(GROUPS, input, vec![0], vec![sum]))
    };
    let plain = over(scan());
    assert_ne!(over(distinct(scan())).lineage, plain.lineage);
    assert_ne!(over(table("other")).lineage, plain.lineage);
    let joined = over(join(table("a"), table("b"), None));
    let on = over(join(table("a"), table("b"), Some(1)));
    assert_ne!(
        on.lineage, joined.lineage,
        "the rows of the join are others"
    );

    let count = vec![AggregateExpr::count_star("c")];
    let count = hashes(aggregate(GROUPS, scan(), vec![0], count));
    assert_eq!(count.lineage, plain.lineage);
    assert_ne!(count.detail, plain.detail);
}

#[test]
fn a_table_that_is_pinned_or_read_with_options_is_refused() {
    let refused = |root| {
        let error = lower(root, &tables(), (None, 0), &backend(), &Restore::new()).unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    };
    refused(scan_with(|scan| {
        let ReadSource::Table { options, .. } = &mut scan.scan.source else {
            panic!("a table");
        };
        options.insert(
            "k".to_owned(),
            krishiv_common::secret::OptionValue::Plain("v".to_owned()),
        );
    }));
    refused(scan_with(|scan| {
        let ReadSource::Table { time_travel, .. } = &mut scan.scan.source else {
            panic!("a table");
        };
        *time_travel = Some(TimeTravel::Spec(TableVersionSpec::Version("1".to_owned())));
    }));
}

/// The hashes are in checkpoints: other values here lose the state of every view, and need a new `LINEAGE_VERSION`.
#[test]
fn the_hashes_are_pinned() {
    let got = [
        distinct(filter(scan(), 7, 3)),
        joined(),
        recomputed(),
        join(table("a"), table("b"), Some(1)),
        match_join(JoinType::LeftOuter, Some(1)),
    ]
    .map(|root| {
        let hashes = hashes(root);
        (hashes.lineage, hashes.detail)
    });
    let want = [
        (10_804_949_211_233_783_043, 12_599_718_703_245_143_102),
        (8_669_981_711_369_233_975, 4_206_940_472_838_741_416),
        (10_254_689_549_609_642_575, 12_757_221_160_821_422_069),
        (5_884_130_966_091_477, 5_184_016_033_435_051_350),
        (7_091_963_505_446_419_147, 5_184_016_033_435_051_350),
    ];
    assert_eq!(got, want);
}

#[test]
fn the_operators_come_from_the_view_down() {
    let ids = |root| -> Vec<OperatorId> { operators(root).iter().map(|(id, _)| *id).collect() };
    assert_eq!(ids(joined()), [GROUPS, JOIN]);
    assert_eq!(ids(total(distinct(scan()))), [TOTAL, DISTINCT]);
    assert!(ids(scan()).is_empty());
}

#[tokio::test]
async fn a_descriptor_names_every_state_its_operator_writes() {
    let plans = [
        ("join", joined()),
        ("distinct", total(distinct(scan()))),
        ("outer", match_join(JoinType::LeftOuter, None)),
        ("outer on", match_join(JoinType::LeftOuter, Some(1))),
        ("full on", match_join(JoinType::FullOuter, Some(1))),
        ("semi on", match_join(JoinType::LeftSemi, Some(1))),
        ("anti", match_join(JoinType::LeftAnti, None)),
        ("recompute", recomputed()),
    ];
    for (what, plan) in plans {
        let kept = backend();
        let lowered = lower(plan, &tables(), (None, 0), &kept, &Restore::new()).unwrap();
        let (_, state) = run(&lowered, 0, 2).await;
        assert!(!state.is_empty(), "{what}");
        // `lower` compares the names; every operator that has some writes a snapshot.
        for (id, descriptor) in lowered.operators() {
            let snapshots = &state[id];
            // As `lower` places them: from slot 0, in the order the operator names them.
            let named: BTreeSet<u16> = (0..).take(descriptor.states.len()).collect();
            let slots = StateSlots::new(named.iter().copied().map(StateSlot), []);
            let restore = krishiv_state::Restore {
                epoch: EpochId(0),
                snapshots,
            };
            let handle = kept
                .open(
                    &snapshots[0].namespace,
                    2,
                    0..KEY_GROUPS,
                    &slots,
                    Some(restore),
                )
                .await
                .unwrap();
            let rows: Vec<_> = handle
                .scan_range(KeyRef(&[]), KeyRef(&[0xff; 2]), EpochId(0))
                .try_collect()
                .await
                .unwrap();
            // A key is its group, then its slot.
            let written: BTreeSet<u16> = (rows.iter())
                .map(|(key, _)| u16::from_be_bytes([key[2], key[3]]))
                .collect();
            assert_eq!(written, named, "{what}: {id:?}");
        }
    }
}

/// `SELECT v, max(v) FROM t GROUP BY v`, from the rows of each group.
fn recomputed() -> PhysNode {
    let max = AggregateExpr::new(
        AggregateFunction::Max,
        0,
        arrow_schema::DataType::Int64,
        "m",
    );
    match aggregate(GROUPS, scan(), vec![0], vec![max]) {
        PhysNode::StreamIncAggregate(plan) => PhysNode::StreamRecomputeGroups(plan),
        other => other,
    }
}

#[tokio::test]
async fn a_plan_takes_the_ids_its_state_has() {
    let ids = [StateOperatorId(40), StateOperatorId(12)];
    let numbered = || {
        with_state_ids(&physical(joined()), &ids)
            .unwrap()
            .root()
            .clone()
    };
    let (kept, tables) = (backend(), tables());
    let first = lower(numbered(), &tables, (None, 0), &kept, &Restore::new()).unwrap();
    let got: Vec<u32> = first.operators().iter().map(|(id, _)| id.0).collect();
    assert_eq!(got, [40, 12]);
    let same = operators(joined())
        .into_iter()
        .map(|(_, operator)| operator);
    assert!(
        same.eq(first
            .operators()
            .iter()
            .map(|(_, operator)| operator.clone()))
    );

    let (mut view, state) = run(&first, 0, 2).await;
    assert!(state.keys().eq(&[OperatorId(12), OperatorId(40)]));
    let next = lower(numbered(), &tables, (Some(0), 1), &kept, &state).unwrap();
    apply(&mut view, run(&next, 1, 2).await.0);
    let expected = rows(&[([1, 1], 1), ([2, 1], 1), ([3, 1], 1), ([4, 1], 1)]);
    assert_eq!(view, expected);

    for wrong in [&ids[..1], &[StateOperatorId(1); 3]] {
        assert!(with_state_ids(&physical(joined()), wrong).is_err());
    }
}
