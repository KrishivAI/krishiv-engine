// SPDX-License-Identifier: Apache-2.0
//! `window(..)` and `session_window(..)` on hand-built plans (the rewrite of
//! `analyzer/time_window.rs`): output types, the plan shape and every error class.
//! Results are in the `time-window.sql` golden (`golden-report --only time-window`).

use krishiv_types::DataType;

use super::dsl::{c, count_star, f, int, s, star};
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    AnalysisError, AnalyzedPlan, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf,
    TableColumn,
};
use crate::{
    ColumnNamesOp, ColumnRef, Expr, ExprNode, FunctionCall, Grouping, JoinCondition, JoinKind,
    Literal, LogicalPlan, Origin, Plan, PlanId, PlanNode, SortOrder,
};

fn catalog() -> MemoryCatalog {
    let col = |name: &str, data_type: DataType| TableColumn {
        name: name.to_owned(),
        data_type,
        nullable: true,
        char_varchar: None,
    };
    MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "t",
        vec![
            col("a", DataType::String),
            col("ts", DataType::Timestamp),
            col("n", DataType::TimestampNtz),
            col("x", DataType::Integer),
        ],
        None,
    )
}

fn run(plan: LogicalPlan) -> Result<AnalyzedPlan, AnalysisError> {
    let plan = Plan::try_new(plan).map_err(|error| AnalysisError {
        error,
        origin: Origin::UNKNOWN,
    })?;
    block_on(DefaultAnalyzer.analyze(&plan, &context(catalog(), ResolutionConf::default())))
}

fn class(r: &Result<AnalyzedPlan, AnalysisError>) -> &'static str {
    r.as_ref()
        .map_or_else(|e| e.error.error_class().name(), |_| "OK")
}

/// `window(time, args..)` over string literals.
fn window(time: &str, args: &[&str]) -> Expr {
    let mut v = vec![c(time)];
    v.extend(args.iter().map(|a| s(a)));
    f("window", v)
}

/// `SELECT window.start, window.end, count(*) FROM t GROUP BY <window>`.
fn grouped(window: Expr) -> LogicalPlan {
    LogicalPlan::table(["t"]).aggregate(
        vec![window],
        vec![c("window.start"), c("window.end"), count_star()],
    )
}

fn types(r: &Result<AnalyzedPlan, AnalysisError>) -> Vec<DataType> {
    r.as_ref()
        .unwrap()
        .output
        .iter()
        .map(|c| c.data_type.clone())
        .collect()
}

#[test]
fn a_tumbling_window_groups_by_the_window_struct() {
    let r = run(grouped(window("ts", &["5 minutes"])));
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert_eq!(
        types(&r),
        vec![DataType::Timestamp, DataType::Timestamp, DataType::Long]
    );
    let plan = r.unwrap().plan.root().to_string();
    assert!(plan.contains("__time_windows"), "{plan}");
}

#[test]
fn a_sliding_window_with_an_offset_and_timestamp_ntz() {
    let r = run(grouped(window(
        "n",
        &["10 minutes", "5 minutes", "2 minutes"],
    )));
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert_eq!(
        types(&r),
        vec![
            DataType::TimestampNtz,
            DataType::TimestampNtz,
            DataType::Long
        ]
    );
}

/// As Spark's: its tumbling windows are a projection of a time that is not null, its sliding ones an `Expand`.
#[test]
fn only_a_sliding_window_column_is_nullable() {
    let nullable = |args: &[&str]| {
        let by = vec![window("ts", args)];
        let r = run(LogicalPlan::table(["t"]).aggregate(by, vec![c("window"), count_star()]));
        assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
        r.unwrap().output[0].nullable
    };
    assert!(!nullable(&["10 minutes"]));
    assert!(!nullable(&["10 minutes", "10 minutes"]));
    assert!(nullable(&["10 minutes", "5 minutes"]));
}

#[test]
fn a_window_in_a_select_item_and_in_a_where() {
    let select = LogicalPlan::table(["t"]).project(vec![
        Expr::new(ExprNode::Field {
            base: window("ts", &["5 minutes"]).into(),
            name: "start".to_owned(),
        })
        .alias("bucket_start"),
    ]);
    assert_eq!(class(&run(select)), "OK");
    let filtered = LogicalPlan::table(["t"])
        .filter(Expr::function(
            "isnotnull",
            vec![Expr::new(ExprNode::Field {
                base: window("ts", &["5 minutes"]).into(),
                name: "start".to_owned(),
            })],
        ))
        .aggregate(vec![], vec![count_star()]);
    assert_eq!(class(&run(filtered)), "OK");
}

#[test]
fn durations_are_checked_as_spark_checks_them() {
    let class_of = |args: &[&str]| class(&run(grouped(window("ts", args))));
    assert_eq!(
        class_of(&["-5 minutes"]),
        "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE"
    );
    assert_eq!(
        class_of(&["0 minutes"]),
        "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE"
    );
    assert_eq!(
        class_of(&["10 minutes", "-5 minutes"]),
        "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE"
    );
    assert_eq!(
        class_of(&["10 minutes", "20 minutes"]),
        "DATATYPE_MISMATCH.PARAMETER_CONSTRAINT_VIOLATION"
    );
    assert_eq!(
        class_of(&["10 minutes", "5 minutes", "6 minutes"]),
        "DATATYPE_MISMATCH.PARAMETER_CONSTRAINT_VIOLATION"
    );
    assert_eq!(class_of(&["not_an_interval"]), "CANNOT_PARSE_INTERVAL");
    assert_eq!(class_of(&["2 months"]), "_LEGACY_ERROR_TEMP_3231");
    assert_eq!(class_of(&[]), "WRONG_NUM_ARGS.WITHOUT_SUGGESTION");
    // A negative start time below the slide is valid.
    assert_eq!(class_of(&["10 minutes", "10 minutes", "-5 minutes"]), "OK");
}

#[test]
fn other_argument_errors() {
    // Not a string, integer or long literal.
    let by_column = f("window", vec![c("ts"), c("a")]);
    assert_eq!(class(&run(grouped(by_column))), "_LEGACY_ERROR_TEMP_1207");
    // A time column that is not a timestamp.
    let by_int = f("window", vec![c("x"), s("5 minutes")]);
    assert_eq!(
        class(&run(grouped(by_int))),
        "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"
    );
    // Integer durations are microseconds.
    let micros = f("window", vec![c("ts"), int(5_000_000)]);
    assert_eq!(class(&run(grouped(micros))), "OK");
}

#[test]
fn an_inner_window_without_arguments_is_an_arity_error_not_a_panic() {
    // `window(window(), '5 minutes')`: Spark raises WRONG_NUM_ARGS for the inner call.
    let inner = f("window", vec![]);
    let nested = f("window", vec![inner, s("5 minutes")]);
    let plan = LogicalPlan::table(["t"]).aggregate(vec![nested], vec![count_star()]);
    assert_eq!(class(&run(plan)), "WRONG_NUM_ARGS.WITHOUT_SUGGESTION");
}

#[test]
fn a_star_next_to_a_window_returns_the_window_column_once() {
    // `SELECT *, window(ts, '5 minutes') FROM t`: the table's columns plus one `window`.
    let plan = LogicalPlan::table(["t"]).project(vec![star(), window("ts", &["5 minutes"])]);
    let r = run(plan);
    assert_eq!(class(&r), "OK");
    assert_eq!(types(&r).len(), 5, "a, ts, n, x and one window column");
}

#[test]
fn a_star_with_qualify_over_a_window_returns_the_window_column_once() {
    // `SELECT *, row_number() OVER (ORDER BY ts) AS rn FROM t QUALIFY window(ts, '5 minutes').start IS NOT NULL`
    let qualified = LogicalPlan::table(["t"])
        .project(vec![
            star(),
            Expr::new(ExprNode::Window(crate::WindowExpr {
                function: f("row_number", vec![]).into(),
                window: crate::WindowSpecRef::Spec(crate::WindowSpec {
                    partition_by: vec![],
                    order_by: vec![crate::SortOrder::asc(c("ts"))],
                    frame: None,
                }),
            }))
            .alias("rn"),
        ])
        .filter(f(
            "qualify",
            vec![f(
                "isnotnull",
                vec![Expr::new(ExprNode::Field {
                    base: window("ts", &["5 minutes"]).into(),
                    name: "start".to_owned(),
                })],
            )],
        ))
        .with_origin(Origin::sql(
            crate::SourceId(0),
            crate::Span { start: 0, end: 1 },
        ));
    let r = run(qualified);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    // The window column comes first, once, as Spark's rewrite puts it; the star has the table's columns.
    let names: Vec<String> = r.unwrap().output.iter().map(|c| c.name.clone()).collect();
    assert_eq!(names, ["window", "a", "ts", "n", "x", "rn"]);
}

#[test]
fn two_distinct_windows_in_one_operator_are_refused() {
    let two = LogicalPlan::table(["t"]).project(vec![
        window("ts", &["5 minutes"]).alias("w1"),
        window("ts", &["10 minutes"]).alias("w2"),
    ]);
    assert_eq!(class(&run(two)), "_LEGACY_ERROR_TEMP_1039");
    // The same window twice is one window.
    let same = LogicalPlan::table(["t"]).project(vec![
        window("ts", &["5 minutes"]).alias("w1"),
        window("ts", &["5 minutes"]).alias("w2"),
    ]);
    assert_eq!(class(&run(same)), "OK");
    let mixed = LogicalPlan::table(["t"]).project(vec![
        window("ts", &["5 minutes"]).alias("w1"),
        f("session_window", vec![c("ts"), s("5 minutes")]).alias("w2"),
    ]);
    assert_eq!(class(&run(mixed)), "_LEGACY_ERROR_TEMP_1039");
}

#[test]
fn a_window_in_having_or_order_by_over_an_aggregate_has_no_input() {
    let having = LogicalPlan::table(["t"])
        .aggregate(vec![c("ts")], vec![count_star().alias("cnt")])
        .filter(Expr::function(
            "isnotnull",
            vec![window("ts", &["5 minutes"])],
        ));
    assert_eq!(
        class(&run(having)),
        "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT"
    );
}

/// `SELECT a, session_window.start, session_window.end, count(*) FROM t GROUP BY a, <session>`.
fn sessions(gap: Expr) -> LogicalPlan {
    LogicalPlan::table(["t"]).aggregate(
        vec![c("a"), f("session_window", vec![c("ts"), gap])],
        vec![
            c("a"),
            c("session_window.start"),
            c("session_window.end"),
            count_star(),
        ],
    )
}

#[test]
fn a_session_window_groups_by_the_merged_range() {
    let r = run(sessions(s("5 minutes")));
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert_eq!(
        types(&r),
        vec![
            DataType::String,
            DataType::Timestamp,
            DataType::Timestamp,
            DataType::Long
        ]
    );
    // A gap that is a column, and the timestamp_ntz kind.
    let by_column = LogicalPlan::table(["t"]).aggregate(
        vec![f("session_window", vec![c("n"), c("a")])],
        vec![c("session_window.start"), count_star()],
    );
    let r = run(by_column);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert_eq!(types(&r), vec![DataType::TimestampNtz, DataType::Long]);
}

#[test]
fn session_window_errors() {
    let wrong_count = LogicalPlan::table(["t"])
        .aggregate(vec![f("session_window", vec![c("ts")])], vec![count_star()]);
    assert_eq!(
        class(&run(wrong_count)),
        "WRONG_NUM_ARGS.WITHOUT_SUGGESTION"
    );
    // ROLLUP over the session window is Spark's internal error.
    let rollup = LogicalPlan::new(PlanNode::Aggregate {
        input: std::sync::Arc::new(LogicalPlan::table(["t"])),
        grouping: Grouping::Rollup(vec![
            c("a").into(),
            f("session_window", vec![c("ts"), s("5 minutes")]).into(),
        ]),
        aggregates: vec![c("a").into(), count_star().into()],
        unsorted_map_keys_from: None,
    });
    assert_eq!(class(&run(rollup)), "INTERNAL_ERROR");
    // In a WHERE: one range per row.
    let start = Expr::new(ExprNode::Field {
        base: f("session_window", vec![c("ts"), s("5 minutes")]).into(),
        name: "start".to_owned(),
    });
    let filtered = LogicalPlan::table(["t"])
        .filter(Expr::function("isnotnull", vec![start]))
        .aggregate(vec![], vec![count_star()]);
    assert_eq!(class(&run(filtered)), "OK");
}

#[test]
fn nested_windows_and_window_time() {
    // `window(window(ts, '1 minute'), '5 minutes')` windows the inner window's `window_time`.
    let nested = f("window", vec![window("ts", &["1 minute"]), s("5 minutes")]);
    let r = run(LogicalPlan::table(["t"]).aggregate(vec![nested], vec![count_star()]));
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    // A bare `window` beside the grouped nested window names the inner window's column.
    let nested_bare = LogicalPlan::table(["t"]).aggregate(
        vec![f(
            "window",
            vec![window("ts", &["1 minute"]), s("5 minutes")],
        )],
        vec![c("window"), count_star()],
    );
    assert_eq!(class(&run(nested_bare)), "MISSING_AGGREGATION");
    // An aggregate over it is the remedy the error names: `any_value(window)` is accepted.
    let nested_any_value = LogicalPlan::table(["t"]).aggregate(
        vec![f(
            "window",
            vec![window("ts", &["1 minute"]), s("5 minutes")],
        )],
        vec![f("any_value", vec![c("window")]), count_star()],
    );
    let r = run(nested_any_value);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    // The bare `window` is the outer window's output column (the inner one is `__tw_inner`), so
    // `any_value(window)` is a struct; the test checks the type only. `count(*)` is a long.
    assert!(
        matches!(types(&r)[0], DataType::Struct(_)),
        "{:?}",
        types(&r)
    );
    assert_eq!(types(&r)[1], DataType::Long);
    // A table qualifier called `window` is not the inner window's column.
    let qualified = LogicalPlan::table(["t"]).alias("window").aggregate(
        vec![f(
            "window",
            vec![window("window.ts", &["1 minute"]), s("5 minutes")],
        )],
        vec![
            f(
                "window",
                vec![window("window.ts", &["1 minute"]), s("5 minutes")],
            ),
            count_star(),
        ],
    );
    let r = run(qualified);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    // `window_time` over a grouped window is neither a key nor an aggregate.
    let grouped_time = LogicalPlan::table(["t"]).aggregate(
        vec![window("ts", &["5 minutes"])],
        vec![f("window_time", vec![c("window")]), count_star()],
    );
    assert_eq!(class(&run(grouped_time)), "MISSING_AGGREGATION");
    // A struct that is not a window column, and a type that is not a struct.
    let bad_struct = LogicalPlan::table(["t"]).project(vec![f(
        "window_time",
        vec![f(
            "named_struct",
            vec![s("start"), c("ts"), s("end"), c("ts")],
        )],
    )]);
    assert_eq!(class(&run(bad_struct)), "_LEGACY_ERROR_TEMP_3101");
    let not_struct = LogicalPlan::table(["t"]).project(vec![f("window_time", vec![c("ts")])]);
    assert_eq!(
        class(&run(not_struct)),
        "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"
    );
    let arity = LogicalPlan::table(["t"]).project(vec![f("window_time", vec![c("ts"), c("ts")])]);
    assert_eq!(class(&run(arity)), "WRONG_NUM_ARGS.WITHOUT_SUGGESTION");
    // A window column read as `window_time`.
    let over_subquery = LogicalPlan::table(["t"])
        .aggregate(
            vec![window("ts", &["5 minutes"])],
            vec![c("window"), count_star().alias("cnt")],
        )
        .project(vec![
            f("window_time", vec![c("window")]).alias("event_time"),
        ]);
    let r = run(over_subquery);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert_eq!(types(&r), vec![DataType::Timestamp]);
}

/// `groupBy(window(window_time(window), ..))` repeats its key in the output, and Spark runs it: the golden
/// `multi_agg_windowed_chain_append` of the streaming aggregates.
#[test]
fn a_grouped_window_of_a_window_time_may_be_selected() {
    let key = || {
        let time = f("window_time", vec![c("window")]);
        f("window", vec![time, s("20 minutes")])
    };
    let chain = |select: Vec<Expr>| {
        run(LogicalPlan::table(["t"])
            .aggregate(
                vec![window("ts", &["10 minutes"])],
                vec![c("window"), count_star().alias("c")],
            )
            .aggregate(vec![key()], select))
    };
    let r = chain(vec![key(), f("sum", vec![c("c")])]);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert!(
        matches!(types(&r)[0], DataType::Struct(_)),
        "{:?}",
        types(&r)
    );
    assert_eq!(types(&r)[1], DataType::Long);
    // The time beside the key is still neither a key nor an aggregate.
    let beside = chain(vec![key(), f("window_time", vec![c("window")])]);
    assert_eq!(class(&beside), "MISSING_AGGREGATION");
}

#[test]
fn a_window_over_a_window_column_of_a_derived_table_reads_its_window_time() {
    // `SELECT window(inner_window, '5 minutes') AS w, sum(cnt) FROM (SELECT window(ts, '1 minute') AS
    // inner_window, count(*) AS cnt FROM t GROUP BY window(ts, '1 minute')) GROUP BY window(inner_window, ..)`.
    let inner = LogicalPlan::table(["t"]).aggregate(
        vec![window("ts", &["1 minute"])],
        vec![
            window("ts", &["1 minute"]).alias("inner_window"),
            count_star().alias("cnt"),
        ],
    );
    let outer = inner.aggregate(
        vec![f("window", vec![c("inner_window"), s("5 minutes")])],
        vec![c("window.start"), f("sum", vec![c("cnt")])],
    );
    let r = run(outer);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    // `window.start` is a timestamp and `sum(cnt)` a long.
    assert_eq!(types(&r), vec![DataType::Timestamp, DataType::Long]);
    // The qualified form, `window(q.inner_window, ..)`, reads the same column; another qualifier is refused.
    let qualified = |q: &str| {
        run(LogicalPlan::table(["t"])
            .aggregate(
                vec![window("ts", &["1 minute"])],
                vec![
                    window("ts", &["1 minute"]).alias("inner_window"),
                    count_star().alias("cnt"),
                ],
            )
            .alias("q")
            .aggregate(
                vec![f(
                    "window",
                    vec![c(&format!("{q}.inner_window")), s("5 minutes")],
                )],
                vec![c("window.start"), f("sum", vec![c("cnt")])],
            ))
    };
    let r = qualified("q");
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert_eq!(types(&r), vec![DataType::Timestamp, DataType::Long]);
    assert_eq!(
        class(&qualified("other")),
        "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    );
    // A struct that no `window(..)` made is not a window column.
    let plain = LogicalPlan::table(["t"])
        .project(vec![
            f("named_struct", vec![s("start"), c("ts"), s("end"), c("ts")]).alias("inner_window"),
        ])
        .aggregate(
            vec![f("window", vec![c("inner_window"), s("5 minutes")])],
            vec![c("window.start")],
        );
    assert_ne!(class(&run(plain)), "OK");
}

/// The window column survives a `LIMIT` above the projection, and its name matches whatever the case.
#[test]
fn a_window_column_is_found_through_a_limit_and_in_any_case() {
    let derived = |alias: &str, reference: &str| {
        run(LogicalPlan::table(["t"])
            .aggregate(
                vec![window("ts", &["1 minute"])],
                vec![
                    window("ts", &["1 minute"]).alias(alias),
                    count_star().alias("cnt"),
                ],
            )
            .limit(int(10))
            .sort(vec![crate::SortOrder::asc(c("cnt"))])
            .offset(int(1))
            .aggregate(
                vec![f("window", vec![c(reference), s("5 minutes")])],
                vec![c("window.start"), f("sum", vec![c("cnt")])],
            ))
    };
    for (alias, reference) in [
        ("inner_window", "inner_window"),
        ("Inner_Window", "inner_window"),
    ] {
        let r = derived(alias, reference);
        assert_eq!(
            class(&r),
            "OK",
            "{alias}: {:?}",
            r.as_ref().err().map(|e| &e.error)
        );
        assert_eq!(types(&r), vec![DataType::Timestamp, DataType::Long]);
    }
}

/// A projection that forwards the inner window column (`SELECT a.iw AS w FROM (SELECT window(..) AS iw ..) a`)
/// keeps it a window column for an outer `window(w, ..)`.
#[test]
fn a_forwarded_window_column_of_a_derived_table_is_still_a_window_column() {
    let inner = LogicalPlan::table(["t"]).aggregate(
        vec![window("ts", &["1 minute"])],
        vec![
            window("ts", &["1 minute"]).alias("iw"),
            count_star().alias("cnt"),
        ],
    );
    let a = LogicalPlan::new(PlanNode::SubqueryAlias {
        input: std::sync::Arc::new(inner),
        alias: "a".to_owned(),
        columns: vec![],
    });
    let middle = a.project(vec![c("a.iw").alias("w"), c("a.cnt").alias("n")]);
    let outer = LogicalPlan::new(PlanNode::SubqueryAlias {
        input: std::sync::Arc::new(middle),
        alias: "q".to_owned(),
        columns: vec![],
    })
    .aggregate(
        vec![f("window", vec![c("q.w"), s("5 minutes")])],
        vec![c("window.start"), f("sum", vec![c("n")])],
    );
    let r = run(outer);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert_eq!(types(&r), vec![DataType::Timestamp, DataType::Long]);
}

/// A derived table that renames its columns (`AS q(w, n)`) keeps the window identity of the renamed column.
#[test]
fn a_renamed_window_column_of_a_derived_table_is_still_a_window_column() {
    let inner = LogicalPlan::table(["t"]).aggregate(
        vec![window("ts", &["1 minute"])],
        vec![
            window("ts", &["1 minute"]).alias("inner_window"),
            count_star().alias("cnt"),
        ],
    );
    let renamed = LogicalPlan::new(PlanNode::SubqueryAlias {
        input: std::sync::Arc::new(inner),
        alias: "q".to_owned(),
        columns: vec!["w".to_owned(), "n".to_owned()],
    });
    let outer = |col: &str| {
        run(renamed.clone().aggregate(
            vec![f("window", vec![c(col), s("5 minutes")])],
            vec![c("window.start"), f("sum", vec![c("n")])],
        ))
    };
    for col in ["w", "q.w"] {
        let r = outer(col);
        assert_eq!(
            class(&r),
            "OK",
            "{col}: {:?}",
            r.as_ref().err().map(|e| &e.error)
        );
        assert_eq!(types(&r), vec![DataType::Timestamp, DataType::Long]);
    }
    // The column that is not a window is still refused.
    assert_ne!(class(&outer("n")), "OK");
}

#[test]
fn qualify_reads_the_window_below_the_select_list() {
    let qualified = LogicalPlan::table(["t"])
        .project(vec![
            c("ts"),
            Expr::new(ExprNode::Window(crate::WindowExpr {
                function: f("row_number", vec![]).into(),
                window: crate::WindowSpecRef::Spec(crate::WindowSpec {
                    partition_by: vec![],
                    order_by: vec![crate::SortOrder::asc(c("ts"))],
                    frame: None,
                }),
            }))
            .alias("rn"),
        ])
        .filter(f(
            "qualify",
            vec![f(
                "isnotnull",
                vec![Expr::new(ExprNode::Field {
                    base: window("ts", &["5 minutes"]).into(),
                    name: "start".to_owned(),
                })],
            )],
        ))
        .with_origin(Origin::sql(
            crate::SourceId(0),
            crate::Span { start: 0, end: 1 },
        ));
    let r = run(qualified);
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    // The window column comes first, as Spark's rewrite puts it.
    let names: Vec<String> = r.unwrap().output.iter().map(|c| c.name.clone()).collect();
    assert_eq!(names, ["window", "ts", "rn"]);
}

#[test]
fn a_window_in_a_pivot_is_no_aggregate_and_window_time_takes_one_argument() {
    let wrong = LogicalPlan::table(["t"]).aggregate(
        vec![window("ts", &["5 minutes"])],
        vec![
            f("window_time", vec![c("window"), c("window")]),
            count_star(),
        ],
    );
    assert_eq!(class(&run(wrong)), "WRONG_NUM_ARGS.WITHOUT_SUGGESTION");
}

#[test]
fn window_time_reads_a_renamed_window_column() {
    // `SELECT window_time(w2) FROM (SELECT w AS w2 FROM (SELECT window(ts, ..) AS w FROM t GROUP BY ..))`.
    let renamed = |time: &str| {
        let by = window("ts", &["5 minutes"]);
        run(LogicalPlan::table(["t"])
            .aggregate(
                vec![by.clone()],
                vec![by.alias("w"), count_star().alias("cnt")],
            )
            .project(vec![c("w").alias("w2")])
            .project(vec![f("window_time", vec![c(time)])]))
    };
    let r = renamed("w2");
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    assert_eq!(types(&r), vec![DataType::Timestamp]);
    // Grouped by the window alone, its time is neither a key nor an aggregate; grouped by the time, it is one.
    let source =
        || LogicalPlan::table(["t"]).project(vec![window("ts", &["5 minutes"]).alias("w")]);
    let by_window = source().aggregate(
        vec![c("w")],
        vec![f("window_time", vec![c("w")]), count_star()],
    );
    assert_eq!(class(&run(by_window)), "MISSING_AGGREGATION");
    let time = || f("window_time", vec![c("w")]);
    let by_time = run(source().aggregate(vec![time()], vec![time(), count_star()]));
    assert_eq!(
        class(&by_time),
        "OK",
        "{:?}",
        by_time.as_ref().err().map(|e| &e.error)
    );
    // Inside an aggregate the column is named after Spark's function.
    let max = run(source().aggregate(vec![], vec![f("max", vec![time()])]));
    assert_eq!(
        max.map(|p| p.output[0].name.clone()).ok(),
        Some("max(window_time(w))".to_owned())
    );
    // A struct of the same shape that no window made is still refused under another name.
    let made = LogicalPlan::table(["t"])
        .project(vec![
            f("named_struct", vec![s("start"), c("ts"), s("end"), c("ts")]).alias("w"),
        ])
        .project(vec![f("window_time", vec![c("w")])]);
    assert_eq!(class(&run(made)), "_LEGACY_ERROR_TEMP_3101");
}

#[test]
fn sequence_takes_a_timestamp_and_a_timestamp_ntz_bound() {
    for (from, to) in [("n", "ts"), ("ts", "n")] {
        let r = run(LogicalPlan::table(["t"]).project(vec![f("sequence", vec![c(from), c(to)])]));
        assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
        let DataType::Array(array) = &types(&r)[0] else {
            panic!("not an array: {:?}", types(&r));
        };
        assert_eq!(*array.element_type(), DataType::Timestamp);
    }
}

/// A window call as a pivot's aggregate is `_LEGACY_ERROR_TEMP_1006` for both window kinds,
/// and `window` takes two to four arguments (Spark 4.2.0 runs).
#[test]
fn a_window_call_is_no_pivot_aggregate_and_five_arguments_are_too_many() {
    for name in ["window", "session_window"] {
        let plan = LogicalPlan::new(PlanNode::Pivot {
            input: std::sync::Arc::new(LogicalPlan::table(["t"])),
            pivot_columns: vec![std::sync::Arc::new(c("a"))],
            values: vec![crate::PivotValue {
                exprs: vec![std::sync::Arc::new(s("x"))],
                alias: None,
            }],
            aggregates: vec![std::sync::Arc::new(f(name, vec![c("ts"), s("5 minutes")]))],
        });
        assert_eq!(class(&run(plan)), "_LEGACY_ERROR_TEMP_1006", "{name}");
    }
    let five = window("ts", &["1 minute", "1 minute", "0 minutes", "x"]);
    assert_eq!(
        class(&run(grouped(five))),
        "WRONG_NUM_ARGS.WITHOUT_SUGGESTION"
    );
}

/// A grouped window inside an `EXISTS` or `IN` subquery is rewritten in the subquery's plan
/// (Spark 4.2.0: both queries answer).
#[test]
fn a_window_inside_a_subquery_is_rewritten_there() {
    use super::dsl::{exists, in_subquery};
    let inner = || grouped(window("ts", &["5 minutes"]));
    let r = run(LogicalPlan::table(["t"])
        .filter(exists(inner()))
        .project(vec![c("x")]));
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
    let counted =
        LogicalPlan::table(["t"]).aggregate(vec![window("ts", &["5 minutes"])], vec![count_star()]);
    let r = run(LogicalPlan::table(["t"])
        .filter(in_subquery(c("x"), counted))
        .project(vec![c("x")]));
    assert_eq!(class(&r), "OK", "{:?}", r.as_ref().err().map(|e| &e.error));
}

/// `GROUP BY 1, session_window(..)` and `GROUP BY all, session_window(..)` are refused, not guessed.
/// This is Krishiv's own refusal (a `KRISHIV_*` class), not a Spark answer, and no Spark run pins it: the
/// session-window rewrite does not resolve positional or `ALL` keys.
#[test]
fn a_session_window_next_to_a_positional_or_all_key_is_refused() {
    for other in [int(1), c("all")] {
        let plan = LogicalPlan::table(["t"]).aggregate(
            vec![other, f("session_window", vec![c("ts"), s("5 minutes")])],
            vec![c("a"), count_star()],
        );
        let r = run(plan);
        assert_eq!(class(&r), "KRISHIV_UNSUPPORTED_FEATURE");
        let message = r.err().map(|e| e.error.to_string()).unwrap_or_default();
        assert!(
            message.contains("positional or ALL grouping key"),
            "{message}"
        );
    }
}

/// `SELECT window(ts, '10 seconds') AS w FROM t` as the derived table `q`.
fn windows_of_t() -> LogicalPlan {
    LogicalPlan::table(["t"])
        .project(vec![window("ts", &["10 seconds"]).alias("w")])
        .alias("q")
}

fn names(plan: LogicalPlan) -> Vec<String> {
    let analyzed = run(plan).unwrap_or_else(|e| panic!("{:?}", e.error));
    analyzed.output.iter().map(|a| a.name.clone()).collect()
}

/// Spark 4.2.0 puts the columns a window call adds to a `WHERE` or an `ORDER BY` in front of the input's (run on
/// 2027-01-02). No name of the rewrite shows.
#[test]
fn a_star_over_a_filter_or_a_sort_by_a_window_starts_with_the_added_columns() {
    let not_null = |e| f("isnotnull", vec![e]);
    let t = || LogicalPlan::table(["t"]);
    let mut all = names(t().project(vec![star()]));
    all.insert(0, "window".to_owned());
    let filtered = || t().filter(not_null(window("ts", &["10 seconds"])));
    assert_eq!(names(filtered()), all);
    assert_eq!(names(filtered().project(vec![star()])), all);
    // The table's name still reaches its columns.
    assert_eq!(
        names(filtered().project(vec![c("t.ts"), c("window")])),
        ["ts", "window"]
    );

    let by_time = f(
        "window",
        vec![f("window_time", vec![c("w")]), s("20 seconds")],
    );
    let by_window = f("window", vec![c("w"), s("20 seconds")]);
    for call in [by_time, by_window] {
        let filtered = windows_of_t().filter(not_null(call));
        let want = ["window", "window_time(w)", "w"];
        assert_eq!(names(filtered.clone().project(vec![star()])), want);
        assert_eq!(names(filtered.project(vec![c("q.w")])), ["w"]);
    }
    let sorted = t().sort(vec![SortOrder::asc(window("ts", &["10 seconds"]))]);
    assert_eq!(names(sorted.project(vec![star()])), all);
    let nested = f(
        "window",
        vec![window("ts", &["10 seconds"]), s("20 seconds")],
    );
    let shown = names(t().filter(not_null(nested)));
    assert_eq!(shown[..3], ["window", "window_time(window)", "window"]);
    assert_eq!(shown[3..], all[1..]);
}

/// A reference to another DataFrame's column is not the derived table's column of the same name.
#[test]
fn a_window_over_another_data_frames_window_column_is_not_resolved() {
    let other = || {
        Expr::new(ExprNode::Column(ColumnRef {
            plan_id: Some(PlanId(7)),
            ..ColumnRef::new(vec!["w".to_owned()])
        }))
    };
    for time in [other(), f("window_time", vec![other()])] {
        let call = f("window", vec![time, s("20 seconds")]);
        let r = run(windows_of_t().project(vec![call]));
        assert_eq!(class(&r), "CANNOT_RESOLVE_DATAFRAME_COLUMN");
    }
}

/// Two window calls of one node over columns of two DataFrames are one window when the columns are the same one.
/// The results are those of Spark 4.2.0 over Connect (run on 2027-01-02).
#[test]
fn window_calls_over_columns_of_two_data_frames() {
    const UNRESOLVED: &str = "CANNOT_RESOLVE_DATAFRAME_COLUMN";
    const SEVERAL: &str = "_LEGACY_ERROR_TEMP_1039";
    let of = |plan: LogicalPlan, id| plan.with_origin(Origin::plan(PlanId(id)));
    let df = |id, name: &str| {
        Expr::new(ExprNode::Column(ColumnRef {
            plan_id: Some(PlanId(id)),
            ..ColumnRef::new(vec![name.to_owned()])
        }))
    };
    let ts = |id| df(id, "ts");
    let a = || of(LogicalPlan::table(["t"]), 1);
    let b = || of(LogicalPlan::table(["t"]), 2);
    let on = |node| of(LogicalPlan::new(node), 3);
    let named = |op| {
        on(PlanNode::ColumnNames {
            input: a().into(),
            op,
        })
    };
    let with = |name: &str| {
        on(PlanNode::WithColumns {
            input: a().into(),
            columns: vec![(name.to_owned(), c("n").into())],
        })
    };
    let join = |right, condition| of(a().join(right, JoinKind::Inner, condition), 3);
    let equal = JoinCondition::On(f("==", vec![df(1, "a"), df(2, "a")]).into());
    let using = || join(b(), JoinCondition::Using(vec!["ts".to_owned()]));
    let b_only_x = of(b().project(vec![c("x").alias("x2")]), 4);
    let drop = ColumnNamesOp::Drop {
        names: vec!["x".to_owned()],
        columns: Vec::new(),
    };
    let rename =
        |old: &str, new: &str| ColumnNamesOp::Rename(vec![(old.to_owned(), new.to_owned())]);
    let union = on(PlanNode::Union {
        inputs: vec![a().into(), b().into()],
        by_name: false,
        allow_missing_columns: false,
    });
    let cases = [
        ("same", a(), ts(1), ts(1), "OK"),
        ("plain", a(), ts(1), c("ts"), "OK"),
        ("other", a(), ts(1), ts(2), UNRESOLVED),
        (
            "filter",
            of(a().filter(f("isnotnull", vec![c("a")])), 3),
            ts(3),
            ts(1),
            "OK",
        ),
        (
            "project",
            of(a().project(vec![c("ts"), c("a")]), 3),
            ts(3),
            ts(1),
            "OK",
        ),
        (
            "project df",
            of(a().project(vec![ts(1), df(1, "a")]), 3),
            ts(3),
            ts(1),
            "OK",
        ),
        ("with column", with("z"), ts(3), ts(1), "OK"),
        ("replaced", with("ts"), ts(3), ts(1), UNRESOLVED),
        (
            "alias item",
            of(a().project(vec![c("n").alias("ts")]), 3),
            ts(3),
            ts(1),
            UNRESOLVED,
        ),
        ("drop", named(drop), ts(3), ts(1), "OK"),
        ("rename", named(rename("x", "y")), ts(3), ts(1), "OK"),
        ("alias", of(a().alias("q"), 3), ts(3), ts(1), SEVERAL),
        ("join", join(b(), equal), ts(1), ts(2), SEVERAL),
        ("using", using(), ts(1), ts(2), SEVERAL),
        ("using, left", using(), ts(3), ts(1), "OK"),
        ("using, right", using(), ts(3), ts(2), SEVERAL),
        (
            "join df",
            join(b_only_x, JoinCondition::None),
            ts(3),
            ts(1),
            "OK",
        ),
        ("union", union, ts(3), ts(1), UNRESOLVED),
        (
            "distinct",
            named(ColumnNamesOp::DeduplicateAll),
            ts(3),
            ts(1),
            "OK",
        ),
    ];
    let win = |e: &Expr| f("window", vec![e.clone(), s("10 seconds")]);
    for (case, input, x, y, want) in cases {
        for (x, y) in [(&x, &y), (&y, &x)] {
            let selected = input
                .clone()
                .project(vec![win(x).alias("p"), win(y).alias("q")]);
            assert_eq!(class(&run(selected)), want, "{case}, select");
            let grouped = input.clone().aggregate(
                vec![win(x)],
                vec![win(y).alias("q"), f("count", vec![star()])],
            );
            assert_eq!(class(&run(grouped)), want, "{case}, group");
        }
    }
    // The review's case: a grouping by `window_time` of a derived table's window.
    let by_time = |e| f("window", vec![f("window_time", vec![e]), s("20 seconds")]);
    let windows = of(windows_of_t(), 1);
    let grouped = windows.aggregate(vec![by_time(df(1, "w"))], vec![by_time(df(2, "w"))]);
    assert_eq!(class(&run(grouped)), UNRESOLVED);
}

/// The classes are those of Spark 4.2.0 (run on 2027-01-02).
#[test]
fn a_window_time_with_a_clause_is_refused() {
    const SYNTAX: &str = "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX";
    let of = |change: fn(&mut FunctionCall)| {
        let mut time = f("window_time", vec![c("w")]);
        let ExprNode::Function(call) = &mut time.node else {
            panic!("a call");
        };
        change(call);
        let window = f("window", vec![time, s("20 seconds")]);
        let alone = match &window.node {
            ExprNode::Function(call) => Expr::clone(&call.args[0]),
            _ => panic!("a call"),
        };
        let found = class(&run(windows_of_t().project(vec![window])));
        assert_eq!(class(&run(windows_of_t().project(vec![alone]))), found);
        found
    };
    assert_eq!(of(|_| ()), "OK");
    assert_eq!(of(|call| call.distinct = true), SYNTAX);
    assert_eq!(
        of(|call| call.filter = Some(Expr::literal(Literal::Boolean(true)).into())),
        SYNTAX
    );
    assert_eq!(
        of(|call| call.within_group = vec![SortOrder::asc(c("w"))]),
        SYNTAX
    );
    assert_eq!(
        of(|call| call.arg_names = vec![Some("windowColumn".to_owned())]),
        "NAMED_PARAMETERS_NOT_SUPPORTED"
    );
}
