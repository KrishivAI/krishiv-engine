// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the per-epoch operators of a streaming plan.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Int64Array, ListArray, RecordBatch};
use arrow_schema::{Field, Schema};
use krishiv_plan::{
    BoundColumn, Builtin, ExprNode, FunctionId, FunctionKind, Literal, ResolvedExpr,
    ResolvedFunction,
};
use krishiv_types::{ArrayType, DataType};

use super::*;
use crate::physical::{ExprEnv, RangeNode, SubqueryId, SubqueryValueKind};
use crate::testing::{schema, standalone_task_context};

fn call(id: FunctionId, args: Vec<Expr>, data_type: DataType, deterministic: bool) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id,
            kind: FunctionKind::Scalar,
            args: args.into_iter().map(Arc::new).collect(),
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable: true,
            deterministic,
        },
    )))
}

fn named(name: &str, data_type: DataType, deterministic: bool) -> Expr {
    let id = FunctionId::Registry {
        name: name.to_owned(),
        id: 0,
    };
    call(id, Vec::new(), data_type, deterministic)
}

/// `id > 1`.
fn above_one() -> Expr {
    let id = Expr::new(ExprNode::Resolved(ResolvedExpr::Column(BoundColumn {
        id: AttrId(0),
        name: "id".to_owned(),
        data_type: DataType::Long,
        nullable: false,
    })));
    let one = Expr::new(ExprNode::Literal(Literal::Long(1)));
    let gt = FunctionId::Builtin(Builtin::Gt);
    call(gt, vec![id, one], DataType::Boolean, true)
}

fn source() -> PhysNode {
    PhysNode::Range(RangeNode {
        start: 0,
        end: 64,
        step: 1,
        num_slices: Some(1),
        output: AttrId(0),
    })
}

fn filter(input: PhysNode, predicate: Expr) -> PhysNode {
    PhysNode::Filter {
        input: Box::new(input),
        layout: vec![AttrId(0)],
        predicate: Arc::new(predicate),
        subqueries: Vec::new(),
    }
}

/// `SELECT id, <expr> AS t`.
fn project(input: PhysNode, expr: Expr) -> PhysNode {
    PhysNode::Project {
        input: Box::new(input),
        layout: vec![AttrId(0)],
        items: vec![
            ProjectItemPlan::Column {
                index: 0,
                name: None,
            },
            ProjectItemPlan::Expr {
                name: "t".to_owned(),
                expr: Arc::new(expr),
            },
        ],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// `posexplode_outer(a)`, or another generator, over `id, a`.
fn generate(input: PhysNode, kind: GeneratorKind) -> PhysNode {
    PhysNode::Generate {
        input: Box::new(input),
        layout: vec![AttrId(0), AttrId(1)],
        kind,
        outer: true,
        arg: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
            BoundColumn {
                id: AttrId(1),
                name: "a".to_owned(),
                data_type: DataType::Array(std::sync::Arc::new(ArrayType::new(
                    DataType::Long,
                    true,
                ))),
                nullable: true,
            },
        )))),
        subqueries: Vec::new(),
    }
}

fn plan(root: PhysNode) -> PhysicalPlan {
    PhysicalPlan::new(
        root,
        Arc::new(Schema::empty()),
        crate::planner::ExplainNode::leaf("Stream", ""),
        ExprEnv {
            ansi: true,
            legacy_statistical_aggregate: false,
            zone: Some(0),
            zone_name: None,
            query_start_micros: 7,
            user: Arc::from("u"),
            map_key_dedup_last_win: false,
            legacy_java_charsets: false,
            legacy_coding_error_action: false,
            legacy_time_parser: false,
            exception_time_parser: false,
            no_second_offsets: false,
            binary_output_style: None,
            spark_version: None,
        },
    )
}

fn lower(plan: &PhysicalPlan) -> Result<StreamOperators<'_>> {
    let worker = WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
    stream_operators(plan, &worker, |node| match node {
        PhysNode::Range(_) => Ok(schema()),
        _ => Err(unsupported("this node")),
    })
}

fn epoch(micros: i64) -> TaskContext {
    let ctx = standalone_task_context().unwrap();
    Arc::try_unwrap(ctx).unwrap().with_epoch_time(micros)
}

/// The rows `ops` make of `ids` in one epoch.
fn run(ops: &[Arc<dyn Operator>], ids: Vec<i64>, micros: i64) -> RecordBatch {
    let ctx = epoch(micros);
    let rows = RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids))]).unwrap();
    let mut batch = Batch::new(rows);
    for op in ops {
        let mut local = op.local_state(&ctx).unwrap();
        batch = match op.execute(&batch, &mut local).unwrap() {
            OperatorOutput::NeedMoreInput(Some(out)) => out,
            other => panic!("{} gave {other:?}", op.name()),
        };
        assert!(op.finish(&mut local).unwrap().is_none());
        assert_eq!(batch.schema(), op.schema());
    }
    batch.data().clone()
}

/// The operators run source first, and one instance answers each epoch's
/// own batch time, never the plan's.
#[test]
fn current_timestamp_is_the_epochs_batch_time() {
    let now = named("current_timestamp", DataType::Timestamp, true);
    let plan = plan(project(filter(source(), above_one()), now));
    let lowered = lower(&plan).unwrap();
    assert!(matches!(lowered.input, PhysNode::Range(_)));
    let names: Vec<_> = lowered.operators.iter().map(|o| o.name()).collect();
    assert_eq!(names, ["Filter", "Project"]);
    assert!(lowered.operators.iter().all(|o| o.stream_safe()));
    for micros in [1_000_000, 2_000_000] {
        let out = run(&lowered.operators, vec![0, 1, 2, 3], micros);
        assert_eq!(out.column(0).as_primitive::<Int64Type>().values(), &[2, 3]);
        let t = out.column(1).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(t.values(), &[micros, micros]);
    }
}

/// A generator runs like the other steps: the array is read, not carried, and an outer one keeps
/// the row without elements.
#[test]
fn a_generator_makes_a_row_per_element() {
    let arrays = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(10), None]),
        None,
        Some(vec![Some(30)]),
    ]);
    let input = Arc::new(Schema::new(vec![
        Field::new("id", arrow_schema::DataType::Int64, false),
        Field::new("a", arrow_array::Array::data_type(&arrays).clone(), true),
    ]));
    let plan = plan(generate(source(), GeneratorKind::PosExplode));
    let worker = WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
    let lowered = stream_operators(&plan, &worker, |_| Ok(Arc::clone(&input))).unwrap();
    let [op] = &lowered.operators[..] else {
        panic!("one operator, not {}", lowered.operators.len());
    };
    assert_eq!(op.name(), "Generate");
    assert!(op.stream_safe());
    let ids = Int64Array::from(vec![1, 2, 3]);
    let rows = RecordBatch::try_new(input, vec![Arc::new(ids), Arc::new(arrays)]).unwrap();
    for micros in [1_000_000, 2_000_000] {
        let mut local = op.local_state(&epoch(micros)).unwrap();
        let out = op.execute(&Batch::new(rows.clone()), &mut local).unwrap();
        let OperatorOutput::NeedMoreInput(Some(out)) = out else {
            panic!("{out:?}");
        };
        assert_eq!(out.schema(), op.schema());
        let out = out.data();
        assert_eq!(
            out.column(0).as_primitive::<Int64Type>().values(),
            &[1, 1, 2, 3]
        );
        let pos: Vec<_> = out.column(1).as_primitive::<Int32Type>().iter().collect();
        assert_eq!(pos, [Some(0), Some(1), None, Some(0)]);
        let col: Vec<_> = out.column(2).as_primitive::<Int64Type>().iter().collect();
        assert_eq!(col, [Some(10), None, None, Some(30)]);
    }
}

#[test]
fn a_source_alone_has_no_operators() {
    let plan = plan(source());
    assert!(lower(&plan).unwrap().operators.is_empty());
}

#[test]
fn an_operator_opened_without_an_epoch_time_fails() {
    let plan = plan(filter(source(), above_one()));
    let lowered = lower(&plan).unwrap();
    let ctx = standalone_task_context().unwrap();
    let error = lowered.operators[0].local_state(&ctx).err().unwrap();
    assert!(
        error.to_string().contains("without an epoch time"),
        "{error}"
    );
}

#[test]
fn what_a_stream_cannot_run_is_refused() {
    let random = || named("rand", DataType::Double, false);
    let limit = PhysNode::Limit {
        input: Box::new(source()),
        offset: 0,
        limit: 1,
    };
    let subquery = PhysNode::Filter {
        input: Box::new(source()),
        layout: vec![AttrId(0)],
        predicate: Arc::new(above_one()),
        subqueries: vec![SubqueryPlan {
            id: SubqueryId(0),
            kind: SubqueryValueKind::Exists,
            data_type: arrow_schema::DataType::Boolean,
            plan: source(),
            site: None,
        }],
    };
    for (root, want) in [
        (subquery, "a subquery in a streaming query's Filter"),
        (project(source(), random()), "streaming query's Project"),
        (filter(source(), random()), "streaming query's Filter"),
        (filter(limit, above_one()), "this node"),
        (
            generate(source(), GeneratorKind::PythonUdtf),
            "a Python UDTF in a streaming query",
        ),
    ] {
        let plan = plan(root);
        let error = lower(&plan).err().unwrap().to_string();
        assert!(error.contains(want), "{error}");
    }
}

/// Plain streams hash no generator or expansion into their definition, so only a plan over changes takes them.
#[test]
fn only_a_plan_over_changes_takes_an_expansion() {
    let column = || ProjectItemPlan::Column {
        index: 0,
        name: None,
    };
    let root = PhysNode::Expand {
        input: Box::new(source()),
        layout: vec![AttrId(0)],
        projections: vec![vec![column()], vec![column()]],
        nullable: vec![false],
        subqueries: Vec::new(),
    };
    let plan = plan(root);
    let error = lower(&plan).err().unwrap().to_string();
    assert!(error.contains("this node"), "{error}");

    let worker = WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
    let chain = change_operators_over(plan.root(), plan.env(), &worker, |_| Ok(schema())).unwrap();
    let names: Vec<_> = chain.operators.iter().map(|o| o.name()).collect();
    assert_eq!(names, ["Expand"]);
    assert!(chain.operators[0].stream_safe());
}
