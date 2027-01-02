// SPDX-License-Identifier: Apache-2.0
//! Which changes of a plan change its operators' hashes and which do not, the states a descriptor names against
//! those the operators write, and a refresh that takes its state under ids of an earlier plan.

use std::collections::BTreeSet;
use std::sync::Arc;

use futures::TryStreamExt as _;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction};
use krishiv_exec::physical::{LoopLimits, ScanFilter, StreamDeltaJoinPlan, StreamDeltaLoopPlan};
use krishiv_exec::window::FrameBound;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_plan::{
    BoundColumn, Builtin, ExprNode, FunctionId, FunctionKind, GeneratorKind, Literal, ResolvedExpr,
    ResolvedFunction, TableVersionSpec, TimeTravel,
};
use krishiv_state::{KeyRef, StateSlot, StateSlots};
use krishiv_types::stream::EpochId;

use super::*;
use crate::delta_scan::tests::MemoryChanges;
use crate::plan_check::OperatorHashes;
use crate::refresh::lower::tests::{
    DISTINCT, GROUPS, JOIN, Restore, TOTAL, aggregate, apply, backend, distinct, expand, joined,
    largest, lower, physical, product, range, rows, run, scan, total, union, windowed,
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

/// The rows of `a` and `b` as of their `v`, which is also the key.
fn as_of_join(forward: bool, than: Option<i64>) -> PhysNode {
    PhysNode::StreamAsOfJoin(StreamAsOfJoinPlan {
        operator_id: JOIN,
        inputs: vec![side(table("a")), side(table("b"))],
        left_value: 0,
        right_value: 0,
        ties: vec![0],
        forward,
        allow_exact: true,
        left_outer: true,
        residual: residual(than),
    })
}

#[test]
fn an_as_of_join_is_known_by_its_order_and_its_output() {
    let backward = hashes(as_of_join(false, None));
    for other in [as_of_join(true, None), as_of_join(false, Some(1))] {
        let other = hashes(other);
        assert_eq!(other.lineage, backward.lineage, "the same state");
        assert_ne!(other.detail, backward.detail);
    }
    let mut untied = as_of_join(false, None);
    if let PhysNode::StreamAsOfJoin(plan) = &mut untied {
        plan.ties.clear();
    }
    assert_ne!(hashes(untied).lineage, backward.lineage);
}

/// `v` of `a`, and then each `v` of `b` that equals one of the level before it and is more than `than`.
fn recursion(than: i64, level: u32) -> PhysNode {
    let level_of = |id: u32| PhysNode::LoopRef {
        id,
        layout: vec![AttrId(1)],
    };
    let mut previous = side(level_of(0));
    previous.projection.clear();
    PhysNode::StreamDeltaLoop(StreamDeltaLoopPlan {
        operator_id: TOTAL,
        inputs: vec![table("a"), table("b")],
        term: Box::new(PhysNode::StreamDeltaJoin(StreamDeltaJoinPlan {
            operator_id: JOIN,
            inputs: vec![previous, side(level_of(1))],
            null_safe: vec![false],
            residual: Some(Residual {
                layout: vec![AttrId(2)],
                conjuncts: vec![greater(2, than)],
            }),
        })),
        layout: vec![AttrId(1)],
        nullable: vec![false],
        limits: LoopLimits {
            level,
            rows: 1000,
            pushed_limit: None,
        },
    })
}

/// A condition of the term decides which rows the levels have, and these are state; the bounds decide nothing.
#[test]
fn a_recursion_is_known_by_its_inputs_and_its_term() {
    let first = hashes(recursion(100, 10));
    assert_eq!(hashes(recursion(100, 20)), first);
    assert_ne!(hashes(recursion(200, 10)).lineage, first.lineage);
    let mut swapped = recursion(100, 10);
    if let PhysNode::StreamDeltaLoop(plan) = &mut swapped {
        plan.inputs.reverse();
    }
    assert_ne!(hashes(swapped).lineage, first.lineage);
}

fn tables() -> [Arc<MemoryChanges>; 4] {
    let table = || {
        Arc::new(MemoryChanges::new(&[
            &[(1, 1), (2, 2), (3, 1)],
            &[(2, -1), (4, 1)],
        ]))
    };
    [table(), table(), table(), table()]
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
    let filtered = rows(&scan()).above(&filter(scan(), 7, 3), &[1]).unwrap();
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
fn a_union_is_known_by_its_inputs_in_their_order() {
    let over = |names: &[&str]| {
        let inputs = names.iter().map(|name| table(name)).collect();
        hashes(distinct(union(inputs))).lineage
    };
    let ab = over(&["a", "b"]);
    assert_eq!(over(&["a", "b"]), ab);
    let others = [
        ab,
        over(&["b", "a"]),
        over(&["a", "c"]),
        over(&["a", "b", "b"]),
        hashes(distinct(table("a"))).lineage,
        hashes(distinct(union(vec![table("a"), filter(table("b"), 7, 3)]))).lineage,
        hashes(distinct(filter(union(vec![table("a"), table("b")]), 7, 3))).lineage,
    ];
    assert_eq!(BTreeSet::from(others).len(), others.len());
}

#[test]
fn a_constant_relation_is_known_by_its_rows() {
    let over = |input| hashes(distinct(input)).lineage;
    let two = over(range(2));
    assert_eq!(over(range(2)), two);
    assert_ne!(over(range(3)), two);
    assert_ne!(over(table("a")), two);
}

#[test]
fn an_expansion_is_known_by_its_copies() {
    let over = |input| {
        let count = vec![AggregateExpr::count_star("c")];
        hashes(aggregate(GROUPS, input, vec![0, 1], count)).lineage
    };
    let plain = over(expand(table("a")));
    assert_eq!(over(expand(table("a"))), plain);
    assert_ne!(over(expand(table("b"))), plain);
    let mut one = expand(table("a"));
    if let PhysNode::Expand { projections, .. } = &mut one {
        projections.truncate(1);
    }
    assert_ne!(over(one), plain);
}

#[test]
fn a_generator_is_known_by_its_kind_and_what_it_reads() {
    let scanned = Rows {
        rows: 1,
        columns: vec![2, 3],
    };
    let generate = |kind, outer, id| PhysNode::Generate {
        input: Box::new(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        kind,
        outer,
        arg: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(bound(
            id,
        ))))),
        subqueries: Vec::new(),
    };
    let above = |node: &PhysNode, width| scanned.clone().above(node, &[width]).unwrap();
    let explode = above(&generate(GeneratorKind::Explode, false, 2), 2);
    // The other column is carried, the one that was read is not.
    assert_eq!(explode.columns.len(), 2);
    assert_eq!(explode.columns[0], 2);
    assert!(![2, 3].contains(&explode.columns[1]));
    let others = [
        explode.rows,
        above(&generate(GeneratorKind::Explode, true, 2), 2).rows,
        above(&generate(GeneratorKind::PosExplode, false, 2), 3).rows,
        above(&generate(GeneratorKind::Explode, false, 1), 2).rows,
    ];
    assert_eq!(BTreeSet::from(others).len(), others.len());
    let inline = above(&generate(GeneratorKind::Inline, false, 2), 3);
    assert_ne!(inline.columns[1], inline.columns[2]);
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
        as_of_join(false, Some(1)),
        recursion(100, 10),
    ]
    .map(|root| {
        let hashes = hashes(root);
        (hashes.lineage, hashes.detail)
    });
    let want = [
        (10_804_949_211_233_783_043, 12_599_718_703_245_143_102),
        (13_537_536_673_365_073_203, 4_206_940_472_838_741_416),
        (10_254_689_549_609_642_575, 12_757_221_160_821_422_069),
        (5_884_130_966_091_477, 5_184_016_033_435_051_350),
        (7_091_963_505_446_419_147, 5_184_016_033_435_051_350),
        (17_579_403_874_933_963_694, 4_582_173_167_278_079_164),
        (3_679_182_819_771_259_062, 4_249_853_786_478_935_587),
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
        ("as of", as_of_join(false, None)),
        ("as of on", as_of_join(true, Some(1))),
        ("recursion", recursion(100, 10)),
        ("recompute", recomputed()),
        ("window", windowed(scan(), false)),
        ("window by value", windowed(scan(), true)),
        ("top-n", largest(scan(), 2)),
        ("distinct call", with_distinct_call(total(scan()))),
        ("recompute distinct call", with_distinct_call(recomputed())),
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

/// `aggregate` with a last call `count(DISTINCT v)`.
fn with_distinct_call(mut aggregate: PhysNode) -> PhysNode {
    if let PhysNode::StreamIncAggregate(plan) | PhysNode::StreamRecomputeGroups(plan) =
        &mut aggregate
    {
        plan.aggregate.aggregates.push(AggregateExpr::new(
            AggregateFunction::Count,
            0,
            arrow_schema::DataType::Int64,
            "d",
        ));
        plan.aggregate.distinct.push(true);
    }
    aggregate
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

#[test]
fn a_window_and_a_top_n_are_known_by_their_order_and_what_they_compute() {
    // The order is that of the state's keys; the function and the limit only decide what is computed from it.
    let window = hashes(windowed(table("a"), false));
    assert_eq!(hashes(windowed(table("a"), false)), window);
    assert_ne!(hashes(windowed(table("b"), false)).lineage, window.lineage);
    assert_ne!(hashes(windowed(table("a"), true)).lineage, window.lineage);
    let change = |change: fn(&mut StreamWindowPlan)| {
        let mut node = windowed(table("a"), false);
        if let PhysNode::StreamWindow(plan) = &mut node {
            change(plan);
        }
        hashes(node)
    };
    let descending = change(|w| w.order_by[0].descending = true);
    assert_ne!(descending.lineage, window.lineage);
    let frame = change(|w| w.functions[0].frame.upper = FrameBound::UnboundedFollowing);
    assert_eq!(frame.lineage, window.lineage);
    assert_ne!(frame.detail, window.detail);
    assert_eq!(change(|w| w.functions[0].name = "other".to_owned()), window);

    let top = hashes(largest(table("a"), 2));
    let more = hashes(largest(table("a"), 3));
    assert_eq!(more.lineage, top.lineage);
    assert_ne!(more.detail, top.detail);
    assert_ne!(hashes(largest(table("b"), 2)).lineage, top.lineage);
}

/// Both keep whole rows by position: with two columns of one type in the other order, each would be read from the
/// other.
#[test]
fn a_window_and_a_top_n_are_known_by_the_order_of_all_their_columns() {
    let input = |order: [usize; 3]| PhysNode::Project {
        input: Box::new(product((expand(scan()), 2), (scan(), 1))),
        layout: vec![AttrId(1), AttrId(2), AttrId(3)],
        items: (order.into_iter())
            .map(|index| ProjectItemPlan::Column { index, name: None })
            .collect(),
        nullable: None,
        subqueries: Vec::new(),
    };
    let window: fn(PhysNode) -> PhysNode = |input| windowed(input, false);
    for keep in [window, |input| largest(input, 2)] {
        let kept = hashes(keep(input([0, 1, 2])));
        assert_eq!(hashes(keep(input([0, 1, 2]))), kept);
        let moved = hashes(keep(input([0, 2, 1])));
        assert_eq!(moved.lineage, kept.lineage);
        assert_ne!(moved.detail, kept.detail);
    }
}

/// A join of a table with itself returns each column twice, once from each side.
#[test]
fn the_sides_of_a_self_join_are_told_apart() {
    let product = || product((scan(), 1), (scan(), 1));
    let as_of = || {
        let mut node = as_of_join(false, None);
        if let PhysNode::StreamAsOfJoin(plan) = &mut node {
            plan.inputs = vec![side(table("a")), side(table("a"))];
        }
        node
    };
    let inner = || join(table("a"), table("a"), None);
    let sides: [&dyn Fn() -> PhysNode; 3] = [&product, &as_of, &inner];
    for joined in sides {
        let over = |order: [usize; 2]| PhysNode::Project {
            input: Box::new(joined()),
            layout: vec![AttrId(1), AttrId(2)],
            items: (order.into_iter())
                .map(|index| ProjectItemPlan::Column { index, name: None })
                .collect(),
            nullable: None,
            subqueries: Vec::new(),
        };
        let kept = hashes(largest(over([0, 1]), 2));
        assert_eq!(hashes(largest(over([0, 1]), 2)), kept);
        assert_ne!(hashes(largest(over([1, 0]), 2)), kept);
    }

    // Each join above has the column once more, on the same side as the one below.
    let nested = |order: [usize; 4]| {
        let two = (product(), 2);
        let three = (crate::refresh::lower::tests::product(two, (scan(), 1)), 3);
        PhysNode::Project {
            input: Box::new(crate::refresh::lower::tests::product(three, (scan(), 1))),
            layout: (1..=4).map(AttrId).collect(),
            items: (order.into_iter())
                .map(|index| ProjectItemPlan::Column { index, name: None })
                .collect(),
            nullable: None,
            subqueries: Vec::new(),
        }
    };
    let kept = hashes(largest(nested([0, 1, 2, 3]), 2));
    assert_eq!(hashes(largest(nested([0, 1, 2, 3]), 2)), kept);
    for (one, other) in [(0, 1), (0, 2), (0, 3), (1, 2), (1, 3), (2, 3)] {
        let mut order = [0, 1, 2, 3];
        order.swap(one, other);
        let moved = hashes(largest(nested(order), 2));
        assert_ne!(moved, kept, "{order:?}");
    }

    // The condition reads the one side or the other.
    let on = |id| {
        let mut node = inner();
        if let PhysNode::StreamDeltaJoin(plan) = &mut node {
            plan.residual = residual(Some(1)).map(|residual| Residual {
                conjuncts: vec![greater(id, 1)],
                ..residual
            });
        }
        hashes(node)
    };
    assert_ne!(on(1).detail, on(2).detail);
}
