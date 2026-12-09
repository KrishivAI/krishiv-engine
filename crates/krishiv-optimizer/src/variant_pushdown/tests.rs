// SPDX-License-Identifier: Apache-2.0
//! Hand-built plans given to `push` directly: the arms, the two passes, the
//! scans left alone, and the session switch.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_io::{ColumnPath, VariantField, VariantRequest};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, CastMode, Expr, ExprNode, FunctionId, FunctionKind, Literal,
    LogicalPlan, PlanNode, ReadSource, ResolvedExpr, ResolvedFunction, Scan,
};
use krishiv_types::{DataType, StructField, StructType};

use super::{field, push};
use crate::expr::{call, column, lit};

const ZONE: &str = "Asia/Kolkata";

fn col(id: u64, name: &str, data_type: DataType) -> BoundColumn {
    BoundColumn {
        id: AttrId(id),
        name: name.to_owned(),
        data_type,
        nullable: true,
    }
}

fn v() -> BoundColumn {
    col(1, "v", DataType::Variant)
}

fn k() -> BoundColumn {
    col(2, "k", DataType::Integer)
}

fn scan_of(format: &str) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan::new(PlanNode::Scan(Scan {
        source: ReadSource::files(format, Vec::new(), BTreeMap::new()),
        output: vec![v(), k()],
        version: None,
        variant_requests: Vec::new(),
    })))
}

fn scan() -> Arc<LogicalPlan> {
    scan_of("parquet")
}

fn node(n: PlanNode) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan::new(n))
}

fn project(input: Arc<LogicalPlan>, exprs: Vec<Arc<Expr>>) -> Arc<LogicalPlan> {
    node(PlanNode::Project { input, exprs })
}

fn filter(input: Arc<LogicalPlan>, predicate: Arc<Expr>) -> Arc<LogicalPlan> {
    node(PlanNode::Filter { input, predicate })
}

fn get(name: &str, path: &str, data_type: DataType) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Registry {
                name: name.to_owned(),
                id: 0,
            },
            kind: FunctionKind::Scalar,
            args: vec![column(&v()), lit(Literal::String(path.to_owned()))],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable: true,
            deterministic: true,
        },
    ))))
}

fn cast(to: DataType, mode: CastMode) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Cast {
        expr: column(&v()),
        to,
        mode,
    }))
}

fn alias(expr: Arc<Expr>, id: u64, name: &str, data_type: DataType) -> Arc<Expr> {
    super::alias(expr, col(id, name, data_type))
}

fn gt(a: Arc<Expr>, b: i32) -> Arc<Expr> {
    call(
        Builtin::Gt,
        vec![a, lit(Literal::Integer(b))],
        DataType::Boolean,
    )
}

/// The single scan of `p`.
fn the_scan(p: &LogicalPlan) -> Scan {
    if let PlanNode::Scan(s) = &p.node {
        return s.clone();
    }
    let mut out = None;
    p.for_each_child(&mut |c| {
        if out.is_none() {
            out = Some(the_scan(c));
        }
    });
    out.unwrap_or_else(|| panic!("no scan in {p:?}"))
}

fn requested(p: &LogicalPlan) -> Vec<VariantField> {
    let s = the_scan(p);
    assert_eq!(s.variant_requests.len(), 1, "{s:?}");
    let VariantRequest { column, fields } = &s.variant_requests[0];
    assert_eq!(*column, ColumnPath(vec!["v".to_owned()]));
    fields.clone()
}

fn struct_of(types: &[DataType]) -> DataType {
    DataType::Struct(StructType::new(
        types
            .iter()
            .enumerate()
            .map(|(i, t)| StructField::new(i.to_string(), t.clone(), true)),
    ))
}

/// `$` (struct column `v` as rewritten) `.ordinal`.
fn read(ordinal: usize, data_type: DataType, struct_type: &DataType) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Field {
        base: column(&BoundColumn {
            data_type: struct_type.clone(),
            ..v()
        }),
        ordinal,
        name: ordinal.to_string(),
        data_type,
        nullable: true,
    })))
}

fn whole() -> VariantField {
    field("$", DataType::Variant, true, "UTC")
}

#[test]
fn a_project_over_a_filter_reads_requested_fields() {
    let a = get("variant_get", "$.a", DataType::Integer);
    let b = get("try_variant_get", "$.b", DataType::String);
    let root = project(
        filter(scan(), gt(Arc::clone(&a), 1)),
        vec![alias(b, 10, "b", DataType::String), column(&k())],
    );
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    // Project items first, then the filter's: `try_variant_get` is lenient.
    assert_eq!(
        requested(&out),
        vec![
            field("$.b", DataType::String, false, ZONE),
            field("$.a", DataType::Integer, true, ZONE),
        ]
    );
    let st = struct_of(&[DataType::String, DataType::Integer]);
    let expected = project(
        filter(
            node(PlanNode::Scan(the_scan(&out))),
            gt(read(1, DataType::Integer, &st), 1),
        ),
        vec![
            alias(read(0, DataType::String, &st), 10, "b", DataType::String),
            column(&k()),
        ],
    );
    assert_eq!(out, expected);
    assert_eq!(the_scan(&out).output[0].data_type, st);
    assert_eq!(the_scan(&out).output[1], k());
}

#[test]
fn repeated_extractions_share_one_field() {
    let a = || get("variant_get", "$.a", DataType::Integer);
    let root = project(
        filter(scan(), gt(a(), 1)),
        vec![alias(a(), 10, "a", DataType::Integer)],
    );
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        requested(&out),
        vec![field("$.a", DataType::Integer, true, ZONE)]
    );
}

#[test]
fn casts_are_strict_unless_try() {
    let root = project(
        scan(),
        vec![
            alias(
                cast(DataType::Long, CastMode::Ansi),
                10,
                "x",
                DataType::Long,
            ),
            alias(
                cast(DataType::Double, CastMode::Try),
                11,
                "y",
                DataType::Double,
            ),
        ],
    );
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        requested(&out),
        vec![
            field("$", DataType::Long, true, ZONE),
            field("$", DataType::Double, false, ZONE),
        ]
    );
}

#[test]
fn a_bare_column_item_keeps_its_attribute() {
    let a = get("variant_get", "$.a", DataType::Integer);
    let root = project(
        scan(),
        vec![alias(a, 10, "a", DataType::Integer), column(&v())],
    );
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        requested(&out),
        vec![field("$.a", DataType::Integer, true, ZONE), whole()]
    );
    let st = struct_of(&[DataType::Integer, DataType::Variant]);
    let PlanNode::Project { exprs, .. } = &out.node else {
        panic!("{out:?}");
    };
    assert_eq!(exprs[1], super::alias(read(1, DataType::Variant, &st), v()));
}

#[test]
fn filters_alone_restore_the_variant_above() {
    let a = get("variant_get", "$.a", DataType::Integer);
    let root = filter(scan(), gt(a, 1));
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        requested(&out),
        vec![whole(), field("$.a", DataType::Integer, true, ZONE)]
    );
    let st = struct_of(&[DataType::Variant, DataType::Integer]);
    let expected = project(
        filter(
            node(PlanNode::Scan(the_scan(&out))),
            gt(read(1, DataType::Integer, &st), 1),
        ),
        vec![
            super::alias(read(0, DataType::Variant, &st), v()),
            column(&k()),
        ],
    );
    assert_eq!(out, expected);
}

#[test]
fn a_filter_reading_no_field_is_left_alone() {
    let root = filter(scan(), gt(column(&k()), 1));
    let out = push(Arc::clone(&root), ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert!(Arc::ptr_eq(&out, &root), "{out:?}");
}

#[test]
fn a_second_run_changes_nothing() {
    let a = get("variant_get", "$.a", DataType::Integer);
    let root = project(
        filter(scan(), gt(Arc::clone(&a), 1)),
        vec![alias(a, 10, "a", DataType::Integer)],
    );
    let once = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    let twice = push(Arc::clone(&once), ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert!(Arc::ptr_eq(&once, &twice), "{twice:?}");
}

#[test]
fn other_formats_and_other_functions_are_left_alone() {
    let a = get("variant_get", "$.a", DataType::Integer);
    let root = project(scan_of("json"), vec![alias(a, 10, "a", DataType::Integer)]);
    let out = push(Arc::clone(&root), ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert!(Arc::ptr_eq(&out, &root), "{out:?}");

    let other = get("schema_of_variant", "$.a", DataType::String);
    let root = project(scan(), vec![alias(other, 10, "s", DataType::String)]);
    let out = push(Arc::clone(&root), ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    // The call is no arm; its variant argument is the whole variant.
    assert_eq!(requested(&out), vec![whole()]);
}

/// Tables whose provider reads requests or not.
#[derive(Debug)]
struct Reads(bool);

impl crate::Statistics for Reads {
    fn table(&self, _: &Scan) -> Option<crate::TableStats> {
        None
    }

    fn reads_variant_requests(&self, _: &Scan) -> bool {
        self.0
    }
}

#[test]
fn a_table_scan_is_rewritten_when_its_provider_reads_requests() {
    let table = Arc::new(LogicalPlan::new(PlanNode::Scan(Scan {
        source: ReadSource::Table {
            name: vec!["t".to_owned()],
            options: BTreeMap::new(),
        },
        output: vec![v(), k()],
        version: None,
        variant_requests: Vec::new(),
    })));
    let a = get("variant_get", "$.a", DataType::Integer);
    let root = project(table, vec![alias(a, 10, "a", DataType::Integer)]);
    for stats in [None, Some(&Reads(false) as &dyn crate::Statistics)] {
        let out = push(Arc::clone(&root), ZONE, stats).unwrap_or_else(|e| panic!("{e}"));
        assert!(Arc::ptr_eq(&out, &root), "{out:?}");
    }
    let out = push(root, ZONE, Some(&Reads(true))).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(requested(&out).len(), 1, "{out:?}");
}

#[test]
fn a_path_that_is_not_a_literal_reads_the_whole_variant() {
    let mut call = get("variant_get", "$.a", DataType::Integer);
    if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &mut Arc::make_mut(&mut call).node {
        f.args[1] = column(&col(2, "k", DataType::String));
    }
    let root = project(scan(), vec![alias(call, 10, "a", DataType::Integer)]);
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(requested(&out), vec![whole()]);
}

#[test]
fn an_item_that_is_no_column_or_alias_stops_the_rewrite() {
    // Not a shape the analyzer leaves, but the rule must not lose the
    // item's attribute.
    let root = project(scan(), vec![get("variant_get", "$.a", DataType::Integer)]);
    let out = push(Arc::clone(&root), ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert!(Arc::ptr_eq(&out, &root), "{out:?}");
}

#[test]
fn the_session_switch_reads_false_only() {
    let mut config = Config::new();
    assert!(crate::variant_pushdown_enabled(&config));
    for (value, on) in [("FALSE", false), (" false ", false), ("true", true)] {
        config
            .set("spark.sql.variant.pushVariantIntoScan", value)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(crate::variant_pushdown_enabled(&config), on, "{value}");
    }
}

fn null_test(op: Builtin, of: &BoundColumn) -> Arc<Expr> {
    call(op, vec![column(of)], DataType::Boolean)
}

/// The placeholder struct of a variant read only for its nullness.
fn placeholder() -> DataType {
    DataType::Struct(StructType::new([StructField::new(
        krishiv_io::VARIANT_PLACEHOLDER_FIELD,
        DataType::Boolean,
        true,
    )]))
}

#[test]
fn a_null_test_requests_no_field_and_reads_the_struct() {
    // Spark's `IsNull(StructPath)` arm: no field, the struct tested instead.
    let root = project(
        filter(scan(), null_test(Builtin::IsNotNull, &v())),
        vec![alias(
            null_test(Builtin::IsNull, &v()),
            10,
            "n",
            DataType::Boolean,
        )],
    );
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(requested(&out), Vec::<VariantField>::new());
    let s = BoundColumn {
        data_type: placeholder(),
        ..v()
    };
    let expected = project(
        filter(
            node(PlanNode::Scan(the_scan(&out))),
            null_test(Builtin::IsNotNull, &s),
        ),
        vec![alias(
            null_test(Builtin::IsNull, &s),
            10,
            "n",
            DataType::Boolean,
        )],
    );
    assert_eq!(out, expected);
    assert_eq!(the_scan(&out).output[0].data_type, placeholder());
}

#[test]
fn a_null_test_beside_a_field_tests_the_struct_of_that_field() {
    let a = get("variant_get", "$.a", DataType::Integer);
    let root = project(
        filter(scan(), null_test(Builtin::IsNotNull, &v())),
        vec![alias(a, 10, "a", DataType::Integer)],
    );
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        requested(&out),
        vec![field("$.a", DataType::Integer, true, ZONE)]
    );
    let st = struct_of(&[DataType::Integer]);
    let s = BoundColumn {
        data_type: st.clone(),
        ..v()
    };
    let expected = project(
        filter(
            node(PlanNode::Scan(the_scan(&out))),
            null_test(Builtin::IsNotNull, &s),
        ),
        vec![alias(
            read(0, DataType::Integer, &st),
            10,
            "a",
            DataType::Integer,
        )],
    );
    assert_eq!(out, expected);
}

#[test]
fn a_null_test_of_another_column_is_not_an_arm() {
    let root = project(
        filter(scan(), null_test(Builtin::IsNull, &k())),
        vec![column(&k())],
    );
    let out = push(Arc::clone(&root), ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert!(Arc::ptr_eq(&out, &root));
}

// Variants inside struct columns (Spark's `StructPath` keys).

/// `s: struct<a: int, x: variant>`.
fn s_type(x: DataType) -> DataType {
    DataType::Struct(StructType::new([
        StructField::new("a", DataType::Integer, true),
        StructField::new("x", x, true),
    ]))
}

fn s_col(x: DataType) -> BoundColumn {
    col(3, "s", s_type(x))
}

fn nested_scan() -> Arc<LogicalPlan> {
    node(PlanNode::Scan(Scan {
        source: ReadSource::files("parquet", Vec::new(), BTreeMap::new()),
        output: vec![s_col(DataType::Variant), k()],
        version: None,
        variant_requests: Vec::new(),
    }))
}

/// Field `ordinal` (`name`, of type `data_type`) of `base`.
fn get_field(base: Arc<Expr>, ordinal: usize, name: &str, data_type: DataType) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Field {
        base,
        ordinal,
        name: name.to_owned(),
        data_type,
        nullable: true,
    })))
}

/// `s.x` over `s` typed with `x` as `x`.
fn s_x(x: DataType) -> Arc<Expr> {
    get_field(column(&s_col(x.clone())), 1, "x", x)
}

/// `variant_get(s.x, '$.a', 'int')`.
fn get_s_x() -> Arc<Expr> {
    let ExprNode::Resolved(ResolvedExpr::Function(mut f)) =
        get("variant_get", "$.a", DataType::Integer).node.clone()
    else {
        unreachable!("get builds a function")
    };
    f.args[0] = s_x(DataType::Variant);
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(f))))
}

#[test]
fn a_variant_inside_a_struct_reads_requested_fields() {
    let s_a = get_field(column(&s_col(DataType::Variant)), 0, "a", DataType::Integer);
    let root = project(
        filter(nested_scan(), gt(get_s_x(), 1)),
        vec![alias(Arc::clone(&s_a), 10, "a", DataType::Integer)],
    );
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    let scan = the_scan(&out);
    assert_eq!(
        scan.variant_requests,
        vec![VariantRequest {
            column: ColumnPath(vec!["s".to_owned(), "x".to_owned()]),
            fields: vec![field("$.a", DataType::Integer, true, ZONE)],
        }]
    );
    let st = struct_of(&[DataType::Integer]);
    assert_eq!(scan.output[0], s_col(st.clone()));
    // Every step of a path over `s` is typed as the scan now returns it.
    let new_a = get_field(column(&s_col(st.clone())), 0, "a", DataType::Integer);
    let expected = project(
        filter(
            node(PlanNode::Scan(scan)),
            gt(get_field(s_x(st), 0, "0", DataType::Integer), 1),
        ),
        vec![alias(new_a, 10, "a", DataType::Integer)],
    );
    assert_eq!(out, expected);
}

#[test]
fn a_struct_read_whole_keeps_its_variants() {
    // Spark drops a variant whose struct is used directly: the struct's
    // value would have to be rebuilt around the rewritten variant.
    for read_whole in [column(&s_col(DataType::Variant)), s_x(DataType::Variant)] {
        let is_column = matches!(read_whole.node, ExprNode::Resolved(ResolvedExpr::Column(_)));
        let root = project(
            filter(nested_scan(), gt(get_s_x(), 1)),
            vec![alias(read_whole, 10, "w", DataType::Integer)],
        );
        let out = push(Arc::clone(&root), ZONE, None).unwrap_or_else(|e| panic!("{e}"));
        if is_column {
            assert!(Arc::ptr_eq(&out, &root));
        } else {
            // `s.x` read whole is the whole variant, still pushed (project
            // items are read before filters).
            assert_eq!(
                the_scan(&out).variant_requests[0].fields,
                vec![whole(), field("$.a", DataType::Integer, true, ZONE)]
            );
        }
    }
}

#[test]
fn a_null_test_of_a_struct_keeps_its_variants_and_tests_the_new_struct() {
    let test = call(
        Builtin::IsNull,
        vec![column(&s_col(DataType::Variant))],
        DataType::Boolean,
    );
    let root = project(
        filter(nested_scan(), test),
        vec![alias(get_s_x(), 10, "a", DataType::Integer)],
    );
    let out = push(root, ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    let st = struct_of(&[DataType::Integer]);
    let expected = project(
        filter(
            node(PlanNode::Scan(the_scan(&out))),
            call(
                Builtin::IsNull,
                vec![column(&s_col(st.clone()))],
                DataType::Boolean,
            ),
        ),
        vec![alias(
            get_field(s_x(st), 0, "0", DataType::Integer),
            10,
            "a",
            DataType::Integer,
        )],
    );
    assert_eq!(out, expected);
}

#[test]
fn filters_alone_push_no_variant_inside_a_struct() {
    // The scan's columns are the output: `s` is read whole.
    let root = filter(nested_scan(), gt(get_s_x(), 1));
    let out = push(Arc::clone(&root), ZONE, None).unwrap_or_else(|e| panic!("{e}"));
    assert!(Arc::ptr_eq(&out, &root));
}
