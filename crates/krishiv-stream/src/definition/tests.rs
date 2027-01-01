// SPDX-License-Identifier: Apache-2.0
//! Which edits of a query change its operators' hashes and which do not, and pinned values.

use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field};
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput};
use krishiv_exec::physical::{StreamDedupKey, StreamDedupTime};
use krishiv_plan::{
    BoundColumn, Builtin, ExprNode, FunctionId, FunctionKind, Literal, ResolvedExpr,
    ResolvedFunction,
};

use krishiv_types::ArrayType;

use super::*;
use crate::lower::tests::leaf;

fn source(names: &[&str], nullable: bool) -> Definition {
    let fields: Vec<_> = (names.iter())
        .map(|n| Field::new(*n, ArrowType::Int64, nullable))
        .collect();
    Definition::source(SourceId(0), &Schema::new(fields)).unwrap()
}

fn column(id: u64) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Column(BoundColumn {
        id: AttrId(id),
        name: format!("c{id}"),
        data_type: DataType::Long,
        nullable: false,
    })))
}

fn greater(id: u64, than: i64) -> Arc<Expr> {
    let args = vec![
        Arc::new(column(id)),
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

fn filter(input: PhysNode, layout: &[u64], predicate: Arc<Expr>) -> PhysNode {
    PhysNode::Filter {
        input: Box::new(input),
        layout: layout.iter().copied().map(AttrId).collect(),
        predicate,
        subqueries: Vec::new(),
    }
}

fn project(input: PhysNode, layout: &[u64], items: Vec<ProjectItemPlan>) -> PhysNode {
    PhysNode::Project {
        input: Box::new(input),
        layout: layout.iter().copied().map(AttrId).collect(),
        items,
        nullable: None,
        subqueries: Vec::new(),
    }
}

fn at(index: usize) -> ProjectItemPlan {
    ProjectItemPlan::Column { index, name: None }
}

fn call(function: AggregateFunction, arg: usize) -> AggregateExpr {
    AggregateExpr::new(function, arg, ArrowType::Int64, "out")
}

fn by(group_by: Vec<usize>, aggregates: Vec<AggregateExpr>) -> AggregatePlan {
    AggregatePlan {
        distinct: vec![false; aggregates.len()],
        group_by,
        aggregates,
        output: AggregateOutput::Final,
        unsorted_map_keys_from: None,
        unique_keys: false,
        sorted_key: None,
    }
}

/// The hashes of `sum(second column)` by the first.
fn sum_by_first(rows: &Definition) -> OperatorHashes {
    let plan = by(vec![0], vec![call(AggregateFunction::Sum, 1)]);
    rows.aggregate(&plan).unwrap().0
}

#[test]
fn an_edit_that_keeps_the_meaning_keeps_the_hashes() {
    let abc = source(&["a", "b", "c"], false);
    let want = sum_by_first(&abc);
    assert_eq!(sum_by_first(&source(&["a", "b"], false)), want, "pruned");
    assert_eq!(sum_by_first(&source(&["a", "b"], true)), want, "nullable");

    // `c, a, b`, then `a, b` under other attribute ids.
    let turned = project(leaf(), &[10, 11, 12], vec![at(2), at(0), at(1)]);
    let turned = project(turned, &[20, 21, 22], vec![at(1), at(2)]);
    assert_eq!(
        sum_by_first(&abc.above(&turned, None).unwrap()),
        want,
        "reordered"
    );

    let mut named = call(AggregateFunction::Sum, 1);
    named.name = "total".to_owned();
    let named = abc.aggregate(&by(vec![0], vec![named])).unwrap().0;
    assert_eq!(named, want, "another output name");
}

#[test]
fn another_input_or_key_changes_the_lineage_and_another_call_the_detail() {
    let abc = source(&["a", "b", "c"], false);
    let want = sum_by_first(&abc);
    let kept = |than| {
        let above = filter(leaf(), &[0, 1, 2], greater(0, than));
        sum_by_first(&abc.above(&above, None).unwrap())
    };
    let hashes = |plan| abc.aggregate(&plan).unwrap().0;

    let (one, two) = (kept(1), kept(2));
    assert_ne!(one.lineage, want.lineage, "a filter");
    assert_ne!(one.lineage, two.lineage, "another filter");
    assert_eq!(one.detail, two.detail);
    let keyed = hashes(by(vec![2], vec![call(AggregateFunction::Sum, 1)]));
    assert_ne!(keyed.lineage, want.lineage, "another key");

    let mut masked = call(AggregateFunction::Sum, 1);
    masked.mask = Some(2);
    for (calls, what) in [
        (vec![call(AggregateFunction::Sum, 2)], "another argument"),
        (vec![call(AggregateFunction::Max, 1)], "another function"),
        (vec![masked], "a FILTER"),
        (
            vec![
                call(AggregateFunction::Sum, 1),
                call(AggregateFunction::Sum, 1),
            ],
            "one more call",
        ),
    ] {
        let changed = hashes(by(vec![0], calls));
        assert_eq!(changed.lineage, want.lineage, "{what}");
        assert_ne!(changed.detail, want.detail, "{what}");
    }

    let other = Definition::source(
        SourceId(1),
        &Schema::new(vec![
            Field::new("a", ArrowType::Int64, false),
            Field::new("b", ArrowType::Int64, false),
        ]),
    );
    assert_ne!(
        sum_by_first(&other.unwrap()).lineage,
        want.lineage,
        "another source"
    );
}

/// The results of an aggregate are other columns than its input, and tell its calls apart.
#[test]
fn an_aggregate_over_an_aggregate_follows_its_calls() {
    let abc = source(&["a", "b", "c"], false);
    let over = |function| {
        let below = abc
            .aggregate(&by(vec![0], vec![call(function, 1)]))
            .unwrap()
            .1;
        sum_by_first(&below)
    };
    let (sum, max) = (over(AggregateFunction::Sum), over(AggregateFunction::Max));
    assert_eq!(sum.lineage, max.lineage);
    assert_ne!(sum.detail, max.detail);
    assert_ne!(sum.lineage, sum_by_first(&abc).lineage);
}

#[test]
fn a_column_the_input_lacks_is_an_internal_error() {
    let a = source(&["a"], false);
    for above in [
        project(leaf(), &[0], vec![at(1)]),
        project(leaf(), &[0, 1], vec![at(0)]),
        filter(leaf(), &[0], greater(5, 1)),
    ] {
        let error = a.above(&above, None).unwrap_err().to_string();
        assert!(
            error.contains("the definition of a streaming query"),
            "{error}"
        );
    }
}

/// Checkpoints hold these values: a change here needs a new `LINEAGE_VERSION`.
#[test]
fn the_stored_values_never_change() {
    let rows = source(&["a", "b"], false);
    let above = filter(leaf(), &[0, 1], greater(0, 1));
    let hashes = sum_by_first(&rows.above(&above, None).unwrap());
    assert_eq!(
        (hashes.lineage, hashes.detail),
        (8_472_076_858_925_453_639, 4_993_733_814_892_336_224)
    );
}

fn generate(kind: GeneratorKind, outer: bool, layout: &[u64], id: u64, of: DataType) -> PhysNode {
    PhysNode::Generate {
        input: Box::new(leaf()),
        layout: layout.iter().copied().map(AttrId).collect(),
        kind,
        outer,
        arg: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
            BoundColumn {
                id: AttrId(id),
                name: format!("c{id}"),
                data_type: of,
                nullable: true,
            },
        )))),
        subqueries: Vec::new(),
    }
}

fn longs() -> DataType {
    DataType::Array(std::sync::Arc::new(ArrayType::new(DataType::Long, true)))
}

/// The generated columns take the place of the one the generator reads, at the end.
#[test]
fn a_generator_says_what_it_reads_and_how() {
    let abc = source(&["a", "b", "c"], true);
    let over = |kind, outer, id, of| {
        let node = generate(kind, outer, &[0, 1, 2], id, of);
        abc.above(&node, None).unwrap()
    };
    let explode = over(GeneratorKind::Explode, false, 1, longs());
    assert_eq!(explode.columns.len(), 3);
    assert_eq!(explode.columns[..2], [abc.columns[0], abc.columns[2]]);
    assert!(!abc.columns.contains(&explode.columns[2]));

    let others = [
        over(GeneratorKind::Explode, true, 1, longs()),
        over(GeneratorKind::Explode, false, 2, longs()),
        over(GeneratorKind::PosExplode, false, 1, longs()),
    ];
    for (at, other) in others.iter().enumerate() {
        assert_ne!(explode.rows, other.rows, "{at}");
    }
    assert_eq!(explode.columns, others[0].columns, "outer changes the rows");
    assert_eq!(others[2].columns.len(), 4, "the position and the element");
    assert_ne!(others[2].columns[2], others[2].columns[3]);

    // Pruning or moving the columns it does not read changes nothing.
    let ab = source(&["a", "b"], true);
    let pruned = generate(GeneratorKind::Explode, false, &[8, 9], 9, longs());
    let pruned = ab.above(&pruned, None).unwrap();
    assert_eq!(pruned.rows, explode.rows);
    assert_eq!(pruned.columns, [explode.columns[0], explode.columns[2]]);

    let wrong = generate(GeneratorKind::Explode, false, &[0, 1, 2], 1, DataType::Long);
    abc.above(&wrong, None).unwrap_err();
}

/// Checkpoints hold this value too.
#[test]
fn the_stored_values_over_a_generator_never_change() {
    let rows = source(&["a", "b"], true);
    let node = generate(GeneratorKind::Explode, false, &[0, 1], 1, longs());
    let hashes = sum_by_first(&rows.above(&node, None).unwrap());
    assert_eq!(
        (hashes.lineage, hashes.detail),
        (10_912_466_846_532_595_749, 767_436_154_243_182_217)
    );
}

/// The windows of column 0 in microseconds, as the analyzer calls them, by the function `id`.
fn windows(id: FunctionId, size: i64, slide: i64, start: i64) -> Arc<Expr> {
    let mut args = vec![Arc::new(column(0))];
    args.extend(
        [size, slide, start].map(|us| Arc::new(Expr::new(ExprNode::Literal(Literal::Long(us))))),
    );
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id,
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: longs(),
            nullable: false,
            deterministic: true,
        },
    ))))
}

/// Spark goes on from the state of tumbling windows of another size and refuses the change to sliding ones (goldens
/// `restart_tumbling_10s_to_20s`, `restart_tumbling_to_sliding`). It has no golden for another sliding size: refused.
/// The detail tells the sizes apart, for `krishiv.stream.restore.onDefinitionChange=error`.
#[test]
fn tumbling_windows_of_another_size_keep_the_lineage() {
    let rows = source(&["t", "v"], true);
    let name = || "__time_windows".to_owned();
    let own = || FunctionId::Registry {
        name: name(),
        id: 0,
    };
    let count = |id: FunctionId, (size, slide, start)| {
        // As the analyzer plans it: a projection computes the array and the generator reads its column.
        let array = ProjectItemPlan::Expr {
            expr: windows(id, size, slide, start),
            name: "windows".to_owned(),
        };
        let array = project(leaf(), &[0, 1], vec![at(0), at(1), array]);
        let explode = generate(GeneratorKind::Explode, false, &[0, 1, 2], 2, longs());
        // The window is the last column.
        let above = rows.above(&array, None).unwrap();
        let above = above.above(&explode, None).unwrap();
        let by_window = by(vec![2], vec![call(AggregateFunction::Sum, 1)]);
        let hashes = above.aggregate(&by_window).unwrap().0;
        (hashes.lineage, hashes.detail)
    };
    let of = |spans| count(own(), spans);
    let tumbling = of((10, 10, 0));
    assert_eq!(of((10, 10, 0)), tumbling, "the same");
    for other in [(20, 20, 0), (10, 10, 5)] {
        let other = of(other);
        assert_eq!(other.0, tumbling.0, "the input and the keys");
        assert_ne!(other.1, tumbling.1, "another size or start");
    }
    let sliding = of((10, 5, 0));
    assert_ne!(sliding.0, tumbling.0, "sliding");
    assert_ne!(of((20, 5, 0)).0, sliding.0, "another sliding size");

    let user = |size| {
        let id = FunctionId::Udf {
            name: name(),
            version: 1,
        };
        count(id, (size, size, 0))
    };
    assert_ne!(user(10).0, tumbling.0, "a user's function");
    assert_ne!(user(10).0, user(20).0, "whose arguments all count");
}

/// `name(args)`, a function of the registry.
fn registry(name: &str, args: Vec<Arc<Expr>>) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Registry {
                name: name.to_owned(),
                id: 0,
            },
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::Long,
            nullable: true,
            deterministic: true,
        },
    )))
}

/// `e` as the column `id`.
fn computed(e: Expr, id: u64) -> ProjectItemPlan {
    let output = BoundColumn {
        id: AttrId(id),
        name: format!("c{id}"),
        data_type: DataType::Long,
        nullable: true,
    };
    ProjectItemPlan::Expr {
        name: output.name.clone(),
        expr: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
            expr: Arc::new(e),
            output,
        }))),
    }
}

/// How the planner writes the input of a session aggregate over the columns `t, k, v`: each row's window, a filter that
/// drops the empty ones, the session steps as copies of the window's ends, and the window as a struct (column 0).
/// `below` puts the filter under the first projection, as the optimizer may.
fn own_windows(time: u64, gap: i64, below: bool) -> PhysNode {
    let long = |v| Arc::new(Expr::new(ExprNode::Literal(Literal::Long(v))));
    let text = |v: &str| Arc::new(Expr::new(ExprNode::Literal(Literal::String(v.into()))));
    let col = |id| Arc::new(column(id));
    let end = || registry("add_gap", vec![col(time), long(gap)]);
    let mut input = leaf();
    if below {
        let kept = registry("ends_after", vec![Arc::new(end()), col(time)]);
        input = filter(input, &[0, 1, 2], Arc::new(kept));
    }
    let own = vec![
        at(0),
        at(1),
        at(2),
        computed(column(time), 3),
        computed(end(), 4),
    ];
    input = project(input, &[0, 1, 2], own);
    if !below {
        let kept = registry("ends_after", vec![col(4), col(3)]);
        input = filter(input, &[0, 1, 2, 3, 4], Arc::new(kept));
    }
    let mut steps: Vec<_> = (0..5).map(at).collect();
    steps.extend([computed(column(3), 5), computed(column(4), 6)]);
    input = project(input, &[0, 1, 2, 3, 4], steps);
    let window = registry(
        "named_struct",
        vec![text("start"), col(5), text("end"), col(6)],
    );
    project(
        input,
        &[0, 1, 2, 3, 4, 5, 6],
        vec![computed(window, 7), at(1), at(2)],
    )
}

/// Spark goes on from the sessions of another gap (golden `restart_session_gap_5s_to_10s`), so only the detail tells.
#[test]
fn sessions_of_another_gap_keep_the_lineage() {
    let rows = source(&["t", "k", "v"], true);
    let of = |input: &PhysNode, session: Option<usize>, keys: &[usize]| {
        let above = rows.above(input, session).unwrap();
        let sum = by(keys.to_vec(), vec![call(AggregateFunction::Sum, 2)]);
        let hashes = above.aggregate(&sum).unwrap().0;
        (hashes.lineage, hashes.detail)
    };
    for below in [false, true] {
        let five = of(&own_windows(0, 5, below), Some(0), &[0, 1]);
        let ten = of(&own_windows(0, 10, below), Some(0), &[0, 1]);
        assert_eq!(five.0, ten.0, "another gap, filter below: {below}");
        assert_ne!(five.1, ten.1, "another gap, filter below: {below}");
        let other = of(&own_windows(2, 5, below), Some(0), &[0, 1]);
        assert_ne!(five.0, other.0, "another time, filter below: {below}");
        let keyed = of(&own_windows(0, 5, below), Some(0), &[0, 2]);
        assert_ne!(five.0, keyed.0, "another key, filter below: {below}");
        let filtered = filter(own_windows(0, 5, below), &[7, 1, 2], greater(1, 3));
        let filtered = of(&filtered, Some(0), &[0, 1]);
        assert_ne!(five.0, filtered.0, "a filter, filter below: {below}");

        // Without a session aggregate above, nothing says that the end is one.
        let plain = |gap| of(&own_windows(0, gap, below), None, &[0, 1]).0;
        assert_ne!(plain(5), plain(10), "filter below: {below}");
    }
}

/// A filter on a tumbling window, and a deduplication whose event time is one but no key, read its size too: the detail
/// tells it, once, and the lineage does not.
#[test]
fn a_tumbling_window_in_a_filter_or_an_event_time_is_in_the_detail() {
    let rows = source(&["t", "v"], true);
    let id = || FunctionId::Registry {
        name: "__time_windows".to_owned(),
        id: 0,
    };
    let filtered = |size| {
        let predicate = windows(id(), size, size, 0);
        let above = filter(leaf(), &[0, 1], predicate);
        rows.above(&above, None).unwrap()
    };
    let generated = |size| {
        let array = ProjectItemPlan::Expr {
            expr: windows(id(), size, size, 0),
            name: "windows".to_owned(),
        };
        let array = project(leaf(), &[0, 1], vec![at(0), at(1), array]);
        let explode = generate(GeneratorKind::Explode, false, &[0, 1, 2], 2, longs());
        rows.above(&array, None)
            .unwrap()
            .above(&explode, None)
            .unwrap()
    };
    let by_value = |rows: &Definition| {
        let sum = by(vec![1], vec![call(AggregateFunction::Sum, 0)]);
        rows.aggregate(&sum).unwrap()
    };
    let first_of = |time| {
        move |rows: &Definition| (rows.dedup(&dedup(&[(1, None)], time, within(5)))).unwrap()
    };
    let differ = |what: &str, one: OperatorHashes, two: OperatorHashes| {
        assert_eq!(one.lineage, two.lineage, "{what}");
        assert_ne!(one.detail, two.detail, "{what}");
    };
    let (ten, twenty) = (filtered(10), filtered(20));
    let (one, two) = (by_value(&ten), by_value(&twenty));
    differ("an aggregate over a filter", one.0, two.0);
    assert_eq!(one.1, two.1, "told once");
    let (one, two) = (first_of(None)(&ten), first_of(None)(&twenty));
    differ("a deduplication over a filter", one.0, two.0);
    assert_eq!(one.1.rows, two.1.rows, "told once");

    // The rows alone, so that only the event time differs.
    let windowed = |size| Definition {
        rows: rows.rows,
        ..generated(size)
    };
    let (one, two) = (
        first_of(Some(2))(&windowed(10)),
        first_of(Some(2))(&windowed(20)),
    );
    differ("an event time", one.0, two.0);
}

/// A deduplication of columns 0.. by `keys`, `time` its event time column.
fn dedup(
    keys: &[(usize, Option<usize>)],
    time: Option<usize>,
    kind: StreamDedupKind,
) -> StreamDedupPlan {
    StreamDedupPlan {
        operator_id: krishiv_exec::physical::OperatorId(7),
        input: Box::new(leaf()),
        keys: (keys.iter())
            .map(|&(column, field)| StreamDedupKey {
                column,
                field,
                data_type: DataType::Long,
            })
            .collect(),
        time: time.map(|column| StreamDedupTime {
            column,
            window: false,
        }),
        kind,
    }
}

const fn within(delay_us: i64) -> StreamDedupKind {
    StreamDedupKind::WithinWatermark { delay_us }
}

/// The keys are what the state is of; the form and the event time are how it is kept; a new delay
/// is neither, because Spark takes one on a restart.
#[test]
fn a_deduplication_says_its_keys_and_how_long_it_keeps_them() {
    let rows = source(&["a", "b", "c"], true);
    let of = |keys: &[(usize, Option<usize>)], time, kind| {
        let (hashes, above) = rows.dedup(&dedup(keys, time, kind)).unwrap();
        assert_eq!(above.columns, rows.columns, "the columns pass through");
        assert_ne!(above.rows, rows.rows, "the rows are fewer");
        (hashes.lineage, hashes.detail)
    };
    let one = of(&[(0, None)], Some(2), within(5));
    assert_eq!(one, of(&[(0, None)], Some(2), within(9)), "the delay");

    for keys in [
        &[(1, None)][..],
        &[(0, None), (1, None)],
        &[(0, Some(0))],
        &[(0, Some(1))],
    ] {
        let other = of(keys, Some(2), within(5));
        assert_ne!(one.0, other.0, "{keys:?}");
        assert_eq!(one.1, other.1, "{keys:?}");
    }
    let forms = [
        of(&[(0, None)], Some(2), StreamDedupKind::Keys),
        of(&[(0, None)], Some(1), within(5)),
        of(&[(0, None)], None, StreamDedupKind::Keys),
    ];
    for (at, form) in forms.iter().enumerate() {
        assert_eq!(one.0, form.0, "{at}");
        assert_ne!(one.1, form.1, "{at}");
    }
}

/// Checkpoints hold these values too, one pair for each form.
#[test]
fn the_stored_values_of_a_deduplication_never_change() {
    let rows = source(&["a", "b"], false);
    let stored = [StreamDedupKind::Keys, within(5)].map(|kind| {
        let plan = dedup(&[(0, None)], Some(1), kind);
        let hashes = rows.dedup(&plan).unwrap().0;
        (hashes.lineage, hashes.detail)
    });
    assert_eq!(
        stored,
        [
            (8_974_572_850_556_804_156, 116_060_047_053_376_183),
            (8_974_572_850_556_804_156, 7_793_093_660_888_555_292),
        ]
    );
}

#[test]
fn a_deduplication_of_a_column_that_is_not_there_is_an_error() {
    let rows = source(&["a"], true);
    let plan = dedup(&[(1, None)], None, StreamDedupKind::Keys);
    rows.dedup(&plan).unwrap_err();
}
