// SPDX-License-Identifier: Apache-2.0
//! The definition fingerprint (`fingerprint.rs`, 0.4 M4 design §3.2, §10): equal under what a
//! deploy treats as cosmetic, different under every change that alters the analysis or the
//! result.

use std::sync::Arc;

use krishiv_types::{DataType, parse_data_type};

use super::analyzer::run;
use super::dsl::{asc, c, eq, f, int, s};
use crate::analyzer::testing::context;
use crate::analyzer::{
    CtePrecedencePolicy, MemoryCatalog, ResolutionConf, SessionZone, SparkProfile, TableColumn,
};
use crate::{
    AttrId, BoundColumn, CastMode, Cte, Expr, ExprNode, FrameBound, FrameUnits, JoinCondition,
    JoinKind, Literal, LogicalPlan, PlanFingerprint, PlanNode, PythonEvalType, PythonUdfRef,
    SubqueryKind, TableVersion, WindowExpr, WindowFrame, WindowSpec, WindowSpecRef,
    key_fingerprint, plan_fingerprint, scan_columns_read,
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
fn the_columns_read_are_those_a_query_names_anywhere() {
    let read = |plan: LogicalPlan| {
        let analyzed = run(
            plan,
            &context(catalog(ab(), None), ResolutionConf::default()),
        )
        .unwrap();
        let ids = scan_columns_read(&analyzed.plan).unwrap();
        let mut names = Vec::new();
        let mut stack = vec![analyzed.plan.root()];
        while let Some(p) = stack.pop() {
            if let PlanNode::Scan(scan) = &p.node {
                let kept = scan.output.iter().filter(|c| ids.contains(&c.id));
                names.extend(kept.map(|c| c.name.clone()));
            }
            p.for_each_child(&mut |c| stack.push(c));
        }
        names
    };
    assert_eq!(read(t().project(vec![c("a")])), ["a"]);
    let filtered = t().filter(eq(c("b"), int(1))).project(vec![c("a")]);
    assert_eq!(read(filtered), ["a", "b"]);
    assert!(read(t().project(vec![int(1)])).is_empty());
    assert_eq!(read(t()), ["a", "b"]);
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

/// One mutation per field. The destructuring has no `..`, so a new field needs a case.
macro_rules! conf_mutations {
    ($($flag:ident),* $(,)?) => {{
        let ResolutionConf {
            $($flag: _,)*
            session_zone: _,
            cte_precedence: _,
            default_collation: _,
        } = ResolutionConf::default();
        let cases: Vec<(&str, fn(&mut ResolutionConf))> = vec![
            $((stringify!($flag), |c| c.$flag = !c.$flag),)*
            ("session_zone", |c| c.session_zone = Some(SessionZone::Fixed(3600))),
            ("cte_precedence", |c| c.cte_precedence = CtePrecedencePolicy::Legacy),
            ("default_collation", |c| {
                c.default_collation = krishiv_types::Collation::UTF8_LCASE;
            }),
        ];
        cases
    }};
}

#[test]
fn fingerprint_changes_on_each_result_affecting_conf_flag() {
    let cases = conf_mutations!(
        case_sensitive,
        ansi,
        group_by_aliases,
        group_by_ordinal,
        order_by_ordinal,
        lateral_column_alias,
        decimal_precision_loss,
        map_key_dedup_last_win,
        legacy_java_charsets,
        legacy_coding_error_action,
        run_sql_on_files,
        legacy_percentile_disc,
        timestamp_ntz,
        legacy_negative_index_in_array_insert,
        allow_parameterless_count,
        allow_star_with_single_table_identifier_in_count,
        udf_parameter_shadows_function,
        legacy_time_parser,
        time_type,
        legacy_interval,
        legacy_null_in_empty_list,
        concat_binary_as_string,
        allow_hash_on_map,
        legacy_exists_in_count,
        legacy_scalar_count,
        scalar_single_join,
        legacy_group_by_non_equality,
        decorrelate_limit,
        decorrelate_offset,
        in_join_condition_as_join,
        legacy_count_bug,
        decorrelate_inner_query,
        char_varchar_as_string,
        timestamp_nanos_types,
        prioritize_ordinal_in_sort,
        optimize_one_row_subquery,
        insert_map_sort_in_distinct,
        elt_output_as_string,
        json_ignore_null_fields,
    );
    // One analyzed plan under every conf: only what the fingerprint writes differs.
    let ctx = context(catalog(ab(), None), ResolutionConf::default());
    let plan = run(t().project(vec![c("a")]), &ctx).unwrap().plan;
    let fp = |conf: &ResolutionConf| plan_fingerprint(&plan, SparkProfile::default(), conf);
    let base = fp(&ResolutionConf::default());
    let mut seen = vec![base];
    for (name, mutate) in cases {
        let mut conf = ResolutionConf::default();
        mutate(&mut conf);
        let one = fp(&conf);
        assert!(!seen.contains(&one), "{name}");
        seen.push(one);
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
fn key_fingerprint_keeps_order_and_case() {
    assert_eq!(key_fingerprint(&["a", "b"]), key_fingerprint(&["a", "b"]));
    assert_ne!(key_fingerprint(&["A"]), key_fingerprint(&["a"]));
    assert_ne!(key_fingerprint(&["a", "b"]), key_fingerprint(&["b", "a"]));
    assert_ne!(key_fingerprint(&[]), key_fingerprint(&["a"]));
}

#[test]
fn fingerprint_bytes_round_trip() {
    let one = key_fingerprint(&["a"]);
    assert_eq!(PlanFingerprint::from_bytes(one.to_bytes()), one);
}

fn with(input: LogicalPlan, ctes: Vec<(&str, LogicalPlan)>) -> LogicalPlan {
    LogicalPlan::new(PlanNode::WithCte {
        input: Arc::new(input),
        ctes: ctes
            .into_iter()
            .map(|(name, plan)| Cte {
                name: name.to_owned(),
                plan: Arc::new(plan),
            })
            .collect(),
    })
}

#[test]
fn a_cte_without_a_projection_ignores_an_unreferenced_source_column() {
    let mut wider = ab();
    wider.push(col("z", DataType::String));
    // `WITH w AS (TABLE t), x AS (TABLE w) SELECT a FROM <w|x>`: each reference lists every
    // column of its definition.
    for from in ["w", "x"] {
        let q = || {
            with(
                LogicalPlan::table([from]).project(vec![c("a")]),
                vec![("w", t()), ("x", LogicalPlan::table(["w"]))],
            )
        };
        assert_eq!(
            fp(q(), catalog(ab(), None)),
            fp(q(), catalog(wider.clone(), None)),
            "{from}"
        );
        let widened = vec![col("a", DataType::Long), col("b", DataType::Long)];
        assert_ne!(
            fp(q(), catalog(ab(), None)),
            fp(q(), catalog(widened, None)),
            "{from}"
        );
    }
}

#[test]
fn a_cte_read_by_position_keeps_every_source_column() {
    let mut wider = ab();
    wider.push(col("z", DataType::String));
    let w = || Arc::new(LogicalPlan::table(["w"]));
    let queries = [
        LogicalPlan::table(["w"]),
        LogicalPlan::new(PlanNode::Union {
            inputs: vec![w(), w()],
            by_name: false,
            allow_missing_columns: false,
        }),
    ];
    for q in queries {
        let q = with(q, vec![("w", t())]);
        assert_ne!(
            fp(q.clone(), catalog(ab(), None)),
            fp(q, catalog(wider.clone(), None))
        );
    }
}

#[test]
fn a_with_query_ignores_an_unreferenced_source_column() {
    let mut wider = ab();
    wider.push(col("z", DataType::String));
    let queries: [fn() -> LogicalPlan; 3] = [
        || {
            with(
                LogicalPlan::table(["w"]).project(vec![c("a")]),
                vec![("w", t().filter(eq(c("a"), int(1))).project(vec![c("a")]))],
            )
        },
        // A definition that reads an earlier one.
        || {
            with(
                LogicalPlan::table(["x"]).project(vec![c("a")]),
                vec![
                    ("w", t().project(vec![c("a")])),
                    ("x", LogicalPlan::table(["w"]).project(vec![c("a")])),
                ],
            )
        },
        // Two references to one definition.
        || {
            let w = || LogicalPlan::table(["w"]).project(vec![c("a")]);
            with(
                LogicalPlan::new(PlanNode::Union {
                    inputs: vec![Arc::new(w()), Arc::new(w())],
                    by_name: false,
                    allow_missing_columns: false,
                }),
                vec![("w", t().project(vec![c("a")]))],
            )
        },
    ];
    for q in queries {
        assert_eq!(
            fp(q(), catalog(ab(), None)),
            fp(q(), catalog(wider.clone(), None))
        );
        // The referenced column still counts.
        let widened = vec![col("a", DataType::Long), col("b", DataType::Long)];
        assert_ne!(
            fp(q(), catalog(ab(), None)),
            fp(q(), catalog(widened, None))
        );
    }
}

/// What version 2 writes, pinned. These values are stored by deploys and compared by later
/// releases.
#[test]
fn version_3_fingerprints_are_pinned() {
    let project = || t().project(vec![c("a")]);
    let window = Expr::new(ExprNode::Window(WindowExpr {
        function: Arc::new(f("count", vec![c("a")])),
        window: WindowSpecRef::Spec(WindowSpec {
            partition_by: vec![Arc::new(c("b"))],
            order_by: vec![],
            frame: None,
        }),
    }));
    let cases = [
        (
            "scan, filter, project",
            t().filter(eq(c("a"), int(1))).project(vec![c("a")]),
        ),
        (
            "join",
            t().alias("x").join(
                t().alias("y"),
                JoinKind::Inner,
                JoinCondition::On(Arc::new(eq(c("x.a"), c("y.a")))),
            ),
        ),
        (
            "aggregate",
            t().aggregate(
                vec![c("a")],
                vec![c("a"), f("count", vec![c("b")]).alias("n")],
            ),
        ),
        ("window", t().project(vec![window.alias("n")])),
        (
            "union",
            LogicalPlan::new(PlanNode::Union {
                inputs: vec![Arc::new(project()), Arc::new(project())],
                by_name: false,
                allow_missing_columns: false,
            }),
        ),
        (
            "subquery",
            t().filter(Expr::subquery(SubqueryKind::Exists, project()))
                .project(vec![c("a")]),
        ),
        (
            "with",
            with(
                LogicalPlan::table(["w"]).project(vec![c("a")]),
                vec![("w", project())],
            ),
        ),
    ];
    let actual: Vec<(&str, String)> = cases
        .into_iter()
        .map(|(name, plan)| {
            let one = fp(plan, catalog(ab(), None));
            (name, format!("{:032x}", one.as_u128()))
        })
        .collect();
    let pinned: [(&str, &str); 7] = [
        ("scan, filter, project", "b08dfadb512497ade900420dedf8af3b"),
        ("join", "701a2acde0aba46af694e62b7431e432"),
        ("aggregate", "8614d3ab3f672d690a95647a1f015bb0"),
        ("window", "420eac3f9a1769279e574ceea51c3c94"),
        ("union", "d868375a4aad2d88930eaefa2198157e"),
        ("subquery", "d5d1493645d7b331fc931b33989185c5"),
        ("with", "2d08d18a5e6bd70d828b1349df73da6d"),
    ];
    let pinned: Vec<(&str, String)> = pinned.iter().map(|(n, v)| (*n, (*v).to_owned())).collect();
    assert_eq!(
        actual, pinned,
        "what the fingerprint writes changed: stored deployments would read every member as \
         changed. Bump FINGERPRINT_VERSION and keep the version 3 walk."
    );
}

#[test]
fn the_columns_read_from_each_cte_reference_are_in_the_fingerprint() {
    let mut wider = ab();
    wider.push(col("z", DataType::String));
    // `WITH w AS (TABLE t) SELECT <one> FROM w UNION ALL SELECT <two> FROM w`
    let q = |one: &str, two: &str| {
        let read = |name: &str| Arc::new(LogicalPlan::table(["w"]).project(vec![c(name)]));
        let union = LogicalPlan::new(PlanNode::Union {
            inputs: vec![read(one), read(two)],
            by_name: false,
            allow_missing_columns: false,
        });
        with(union, vec![("w", t())])
    };
    let base = |one, two| fp(q(one, two), catalog(ab(), None));
    assert_ne!(base("a", "a"), base("b", "b"));
    assert_ne!(base("a", "a"), base("a", "b"));
    assert_eq!(base("a", "b"), fp(q("a", "b"), catalog(wider, None)));
}

/// One of each data type a table column can have here.
const TYPES: &[&str] = &[
    "boolean",
    "tinyint",
    "smallint",
    "int",
    "bigint",
    "float",
    "double",
    "string",
    "string collate UTF8_LCASE",
    "string collate UNICODE_CI",
    "binary",
    "decimal(10,2)",
    "decimal(10,3)",
    "date",
    "timestamp",
    "timestamp_ntz",
    "interval year",
    "interval year to month",
    "interval day to second",
    "interval hour to minute",
    "array<int>",
    "array<bigint>",
    "map<string,int>",
    "struct<x:int,y:string>",
    "struct<x:int,z:string>",
    "variant",
];

fn typed(ty: &str) -> PlanFingerprint {
    let columns = vec![col("a", parse_data_type(ty).unwrap())];
    fp(t().project(vec![c("a")]), catalog(columns, None))
}

#[test]
fn each_data_type_has_its_own_fingerprint() {
    let mut seen = std::collections::HashMap::new();
    for ty in TYPES {
        if let Some(other) = seen.insert(typed(ty), ty) {
            panic!("{ty} and {other} have one fingerprint");
        }
    }
}

#[test]
fn a_url_literals_credentials_are_not_in_the_fingerprint() {
    let q = |url: &str| {
        let plan = t().project(vec![c("a"), s(url).alias("u")]);
        fp(plan, catalog(ab(), None))
    };
    let one = q("https://user:first@example.com/p");
    assert_eq!(one, q("https://user:second@example.com/p"));
    assert_ne!(one, q("https://user:first@example.com/other"));
}

/// The spelled tags of `cache/stable.rs`, pinned: types, literals, casts, frames, join kinds and
/// a Python UDF relation. A renamed variant must leave these equal.
#[test]
fn version_3_spellings_are_pinned() {
    let on_ab = |plan| fp(plan, catalog(ab(), None));
    let literals = vec![
        Literal::Null(None),
        Literal::Boolean(true),
        Literal::Byte(1),
        Literal::Short(1),
        Literal::Integer(1),
        Literal::Long(1),
        Literal::Float(1.5),
        Literal::Double(1.5),
        Literal::String("x".to_owned()),
        Literal::Binary(vec![1, 2]),
        Literal::Date(1),
        Literal::Timestamp(1),
        Literal::TimestampNtz(1),
        Literal::CalendarInterval {
            months: 1,
            days: 2,
            micros: 3,
        },
    ];
    let literals = literals
        .into_iter()
        .enumerate()
        .map(|(i, l)| Expr::literal(l).alias(format!("c{i}")))
        .collect();
    let casts = [CastMode::Legacy, CastMode::Ansi, CastMode::Try]
        .into_iter()
        .enumerate()
        .map(|(i, mode)| {
            Expr::new(ExprNode::Cast {
                expr: Arc::new(c("a")),
                to: DataType::String,
                mode,
            })
            .alias(format!("c{i}"))
        })
        .collect();
    let frames = [
        (
            FrameUnits::Rows,
            FrameBound::UnboundedPreceding,
            FrameBound::Offset(Arc::new(int(2))),
        ),
        (
            FrameUnits::Range,
            FrameBound::CurrentRow,
            FrameBound::UnboundedFollowing,
        ),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (units, lower, upper))| {
        Expr::new(ExprNode::Window(WindowExpr {
            function: Arc::new(f("count", vec![c("a")])),
            window: WindowSpecRef::Spec(WindowSpec {
                partition_by: vec![],
                order_by: vec![asc(c("b"))],
                frame: Some(WindowFrame {
                    units,
                    lower,
                    upper,
                }),
            }),
        }))
        .alias(format!("c{i}"))
    })
    .collect();
    let join = |kind| {
        on_ab(t().alias("x").join(
            t().alias("y"),
            kind,
            JoinCondition::On(Arc::new(eq(c("x.a"), c("y.a")))),
        ))
    };
    let python = LogicalPlan::new(PlanNode::MapPartitions {
        input: Arc::new(t()),
        udf: PythonUdfRef {
            name: "f".to_owned(),
            version: 1,
            eval_type: PythonEvalType::MapPandasIter,
            thread_safe: true,
            deterministic: true,
        },
        output: vec![BoundColumn {
            id: AttrId(0),
            name: "x".to_owned(),
            data_type: DataType::Long,
            nullable: true,
        }],
        barrier: false,
    });
    let mut actual = vec![
        ("literals", on_ab(t().project(literals))),
        ("casts", on_ab(t().project(casts))),
        ("frames", on_ab(t().project(frames))),
        ("left outer join", join(JoinKind::LeftOuter)),
        ("left semi join", join(JoinKind::LeftSemi)),
        ("python", on_ab(python)),
    ];
    actual.extend(TYPES.iter().map(|ty| (*ty, typed(ty))));
    let actual: Vec<String> = actual
        .into_iter()
        .map(|(name, one)| format!("{name}: {:032x}", one.as_u128()))
        .collect();
    let pinned = include_str!("fingerprint_v3.txt");
    assert_eq!(
        actual,
        pinned.lines().collect::<Vec<_>>(),
        "a spelled tag changed: bump FINGERPRINT_VERSION and keep the version 3 walk"
    );
}
