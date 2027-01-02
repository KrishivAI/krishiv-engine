// SPDX-License-Identifier: Apache-2.0
//! Which edits of a query change its operators' hashes and which do not, and pinned values.

use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field};
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput};
use krishiv_exec::physical::{
    PythonFrameSide, PythonOutputColumn, PythonRelationPlan, StreamDedupKey, StreamDedupTime,
};
use krishiv_plan::analyzer::OutputMode;
use krishiv_plan::{
    BoundColumn, Builtin, ExprNode, FunctionId, FunctionKind, GroupStateTimeout, Literal,
    PythonEvalType, PythonUdfRef, ResolvedExpr, ResolvedFunction, StatefulKind, TimeMode,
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
        sum_by_first(&abc.above(&turned).unwrap()),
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
        sum_by_first(&abc.above(&above).unwrap())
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
        let error = a.above(&above).unwrap_err().to_string();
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
    let hashes = sum_by_first(&rows.above(&above).unwrap());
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
        abc.above(&node).unwrap()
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
    let pruned = ab.above(&pruned).unwrap();
    assert_eq!(pruned.rows, explode.rows);
    assert_eq!(pruned.columns, [explode.columns[0], explode.columns[2]]);

    let wrong = generate(GeneratorKind::Explode, false, &[0, 1, 2], 1, DataType::Long);
    abc.above(&wrong).unwrap_err();
}

/// Checkpoints hold this value too.
#[test]
fn the_stored_values_over_a_generator_never_change() {
    let rows = source(&["a", "b"], true);
    let node = generate(GeneratorKind::Explode, false, &[0, 1], 1, longs());
    let hashes = sum_by_first(&rows.above(&node).unwrap());
    assert_eq!(
        (hashes.lineage, hashes.detail),
        (10_912_466_846_532_595_749, 767_436_154_243_182_217)
    );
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

fn stateful(keys: &[usize], kind: StatefulKind, output: &[DataType]) -> PythonStatefulPlan {
    let group_state = matches!(kind, StatefulKind::GroupState { .. });
    PythonStatefulPlan {
        input: Box::new(leaf()),
        keys: keys.to_vec(),
        initial_state: None,
        udf: PythonRelationPlan {
            udf: PythonUdfRef {
                name: "f".to_owned(),
                version: 1,
                eval_type: if group_state {
                    PythonEvalType::GroupedMapPandasWithState
                } else {
                    PythonEvalType::TransformWithStatePandas
                },
                thread_safe: false,
                deterministic: true,
            },
            sides: vec![PythonFrameSide {
                columns: vec![0, 1],
                names: vec!["a".to_owned(), "b".to_owned()],
                types: vec![DataType::Long; 2],
            }],
            output: (output.iter())
                .map(|data_type| PythonOutputColumn {
                    name: "o".to_owned(),
                    data_type: data_type.clone(),
                    nullable: true,
                })
                .collect(),
        },
        output_mode: OutputMode::Update,
        kind,
        event_time: None,
    }
}

fn group_state(timeout: GroupStateTimeout) -> StatefulKind {
    StatefulKind::GroupState {
        state: DataType::Long,
        timeout,
    }
}

#[test]
fn a_stateful_operator_keeps_its_hashes_when_only_the_users_code_changes() {
    let rows = source(&["a", "b"], false);
    let of = |plan: &PythonStatefulPlan| {
        let hashes = rows.stateful(plan).unwrap().0;
        (hashes.lineage, hashes.detail)
    };
    let kind = StatefulKind::TransformWithState(TimeMode::None);
    let plan = stateful(&[0], kind.clone(), &[DataType::Long]);
    let one = of(&plan);

    let mut code = plan;
    code.udf.udf.name = "g".to_owned();
    code.udf.udf.version = 2;
    assert_eq!(one, of(&code), "the code");
    let result = stateful(&[0], kind.clone(), &[DataType::Double, DataType::Long]);
    assert_eq!(one, of(&result), "the result");

    let keys = of(&stateful(&[1], kind, &[DataType::Long]));
    assert_ne!(one.0, keys.0, "the key");
    assert_eq!(one.1, keys.1, "the key");
    for kind in [
        StatefulKind::TransformWithState(TimeMode::EventTime),
        group_state(GroupStateTimeout::None),
    ] {
        let other = of(&stateful(&[0], kind.clone(), &[DataType::Long]));
        assert_eq!(one.0, other.0, "{kind:?}");
        assert_ne!(one.1, other.1, "{kind:?}");
    }
}

/// What the user's code gets is in the detail: the event time and the input's frame columns, but not their names
/// nor the columns of the initial state.
#[test]
fn the_event_time_and_the_values_of_a_stateful_operator_are_in_its_detail() {
    let rows = source(&["a", "b"], false);
    let of = |event_time, values: &[usize]| {
        let kind = StatefulKind::TransformWithState(TimeMode::EventTime);
        let mut plan = stateful(&[0], kind, &[DataType::Long]);
        plan.event_time = event_time;
        plan.udf.sides[0].columns = values.to_vec();
        let hashes = rows.stateful(&plan).unwrap().0;
        (hashes.lineage, hashes.detail)
    };
    let [none, a, b] = [None, Some(0), Some(1)].map(|at| of(at, &[0, 1]));
    assert!(none.0 == a.0 && a.0 == b.0, "the lineage");
    assert!(none.1 != a.1 && a.1 != b.1 && none.1 != b.1, "the detail");
    for values in [&[1][..], &[0], &[1, 0], &[0, 1, 1], &[]] {
        let other = of(Some(1), values);
        assert_eq!(b.0, other.0, "the lineage over {values:?}");
        assert_ne!(b.1, other.1, "the detail over {values:?}");
    }

    let kind = StatefulKind::TransformWithState(TimeMode::EventTime);
    let mut plan = stateful(&[0], kind, &[DataType::Long]);
    plan.event_time = Some(1);
    plan.udf.sides[0].names = vec!["x".to_owned(), "y".to_owned()];
    let mut initial = plan.udf.sides[0].clone();
    initial.columns = vec![7];
    plan.udf.sides.insert(0, initial);
    let hashes = rows.stateful(&plan).unwrap().0;
    assert_eq!(b, (hashes.lineage, hashes.detail), "names, initial state");
}

/// Checkpoints hold these values too, one pair for each API.
#[test]
fn the_stored_values_of_a_stateful_operator_never_change() {
    let rows = source(&["a", "b"], false);
    let stored = [
        StatefulKind::TransformWithState(TimeMode::ProcessingTime),
        group_state(GroupStateTimeout::EventTime),
    ]
    .map(|kind| {
        let plan = stateful(&[0], kind, &[DataType::Long]);
        let hashes = rows.stateful(&plan).unwrap().0;
        (hashes.lineage, hashes.detail)
    });
    assert_eq!(
        stored,
        [
            (14_541_146_361_078_083_474, 11_305_909_998_986_198_559),
            (14_541_146_361_078_083_474, 8_256_451_055_255_917_777),
        ]
    );
}
