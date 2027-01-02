// SPDX-License-Identifier: Apache-2.0
//! Hand-built plans that together use every `PhysNode` variant and every
//! kind of value a plan holds. They do not depend on the planner, so the
//! golden bytes pinned from them change only when the format does.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field, Fields, Schema, SchemaRef, TimeUnit};
use krishiv_common::secret::OptionValue;
use krishiv_exec::JoinType;
use krishiv_exec::aggregate::{
    AggInput, AggregateExpr, AggregateFunction, AggregateOutput, BuiltValue, UdafCall,
};
use krishiv_exec::physical::{
    AggregatePlan, ExchangeId, ExchangePlan, ExprEnv, HashJoinPlan, HashScheme, JoinDistribution,
    JoinFilterPlan, NestedLoopPlan, Partitioning, PhysNode, PhysicalPlan, ProbeColumn, ProbeFilter,
    ProbeFilterColumn, ProbeRowStage, ProbeSelect, ProjectItemPlan, Residual, ScanFilter, ScanId,
    ScanNode, ScanRuntimeFilter, SortMergeJoinPlan, StreamExchangePlan, SubqueryId, SubqueryPlan,
    SubqueryValueKind, TableWriteRequest, WritePlan,
};
use krishiv_exec::physical::{
    DeltaJoinInput, LookupCachePlan, LookupJoinType, LookupOutputMode, LoopLimits, OperatorId,
    StreamAggregatePlan, StreamAsOfJoinPlan, StreamDedupKey, StreamDedupKind, StreamDedupPlan,
    StreamDedupTime, StreamDeltaJoinPlan, StreamDeltaLoopPlan, StreamDeltaScanPlan,
    StreamDistinctPlan, StreamJoinBound, StreamJoinColumn, StreamJoinEnd, StreamJoinKey,
    StreamJoinRange, StreamJoinSide, StreamJoinTime, StreamJoinType, StreamLimitPlan,
    StreamLookupJoinPlan, StreamMatchJoinPlan, StreamSourcePlan, StreamSymmetricJoinPlan,
    StreamTopNOutput, StreamTopNPlan, StreamWatermarkPlan, StreamWindowOutput, StreamWindowPlan,
};
use krishiv_exec::planner::{
    ExplainNode, Isolation, ReadContext, ReadFiles, RowLevelOperation, RowLevelWrite, TableBase,
    TableVersion as BaseVersion, WriteMode, WriteRequest,
};
use krishiv_exec::window::{
    FrameBound, FrameUnits, GroupLimitPlan, RankLike, WindowFrame, WindowFunction,
    WindowFunctionPlan, WindowPlan,
};
use krishiv_exec::{FetchSlot, RowStageSettings, SortKey};
use krishiv_io::{ColumnPath, FilterId, KeyFilterOptions};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, CastMode, DayTimeField, Expr, ExprNode, FunctionId, FunctionKind,
    Literal, Origin, PlanId, ReadSource, ResolvedExpr, ResolvedFunction, Scan, SourceId, Span,
    TableFormatIdentity, TableIdentity, TableStorage, TableVersion, YearMonthField,
};
use krishiv_types::stream::EdgeId;
use krishiv_types::{Collation, DataType, DecimalType, Srid, parse_data_type};

pub(crate) fn env() -> ExprEnv {
    ExprEnv {
        ansi: true,
        legacy_statistical_aggregate: false,
        zone: Some(-28_800),
        zone_name: None,
        query_start_micros: 1_760_000_000_123_456,
        user: Arc::from("analyst"),
        map_key_dedup_last_win: false,
        legacy_java_charsets: false,
        legacy_coding_error_action: false,
        legacy_time_parser: false,
        exception_time_parser: false,
        no_second_offsets: false,
        binary_output_style: None,
        spark_version: None,
    }
}

pub(crate) fn column(id: u64, name: &str, data_type: DataType, nullable: bool) -> BoundColumn {
    BoundColumn {
        id: AttrId(id),
        name: name.to_owned(),
        data_type,
        nullable,
    }
}

pub(crate) fn col(id: u64, name: &str, data_type: DataType) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(column(
        id, name, data_type, true,
    )))))
}

pub(crate) fn lit(l: Literal) -> Arc<Expr> {
    Arc::new(Expr::literal(l))
}

pub(crate) fn call(op: Builtin, args: Vec<Arc<Expr>>, data_type: DataType) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Builtin(op),
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable: true,
            deterministic: true,
        },
    ))))
}

/// `a > 10 AND b IS NOT NULL`, with `a` shared by both conjuncts.
pub(crate) fn predicate() -> Arc<Expr> {
    let a = col(1, "a", DataType::Integer);
    let gt = call(
        Builtin::Gt,
        vec![Arc::clone(&a), lit(Literal::Integer(10))],
        DataType::Boolean,
    );
    let not_null = call(Builtin::IsNotNull, vec![a], DataType::Boolean);
    call(Builtin::And, vec![gt, not_null], DataType::Boolean)
}

pub(crate) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", ArrowType::Int32, true),
        Field::new("s", ArrowType::Utf8View, false),
        Field::new("d", ArrowType::Decimal128(12, 2), true),
        Field::new("t", ArrowType::Timestamp(TimeUnit::Microsecond, None), true),
    ]))
}

pub(crate) fn scan_columns() -> Vec<BoundColumn> {
    vec![
        column(1, "a", DataType::Integer, true),
        column(2, "s", DataType::String, false),
    ]
}

/// A write of a scan as Parquet files: the plan data a file sink is built
/// from (format, options with a secret reference, store, directory, job
/// id and file limits).
pub(crate) fn write_plan() -> krishiv_exec::physical::WritePlan {
    krishiv_exec::physical::WritePlan {
        format: "parquet".to_owned(),
        options: BTreeMap::from([
            (
                "compression".to_owned(),
                OptionValue::Plain("zstd".to_owned()),
            ),
            (
                "token".to_owned(),
                OptionValue::reference("prod", "warehouse-token"),
            ),
        ]),
        store: "memory://suite".to_owned(),
        dir: "out".to_owned(),
        job_uuid: "job-1".to_owned(),
        max_records_per_file: 600,
        target_file_bytes: 1 << 20,
        partition_by: Vec::new(),
        column_types: std::collections::BTreeMap::new(),
        bucket: None,
    }
}

/// The UUID of the Iceberg tables with an identity.
pub(crate) const ICEBERG_UUID: &str = "6c1f1f0e-3a5b-4f2d-9e1c-0a1b2c3d4e5f";

/// An Iceberg table read at `ref_name`.
pub(crate) fn iceberg_identity(ref_name: Option<&str>) -> TableIdentity {
    TableIdentity::new(
        TableFormatIdentity::Iceberg {
            table_uuid: Some(ICEBERG_UUID.to_owned()),
            ref_name: ref_name.map(str::to_owned),
            metadata_file: OptionValue::Plain("s3://b/t/metadata/00003-a.metadata.json".to_owned()),
        },
        TableStorage::Node,
    )
}

/// A Delta table reached through `storage`.
pub(crate) fn delta_identity(storage: TableStorage) -> TableIdentity {
    TableIdentity::new(
        TableFormatIdentity::Delta {
            metadata_id: "a1b2c3".to_owned(),
            root: OptionValue::Plain("s3://b/t".to_owned()),
        },
        storage,
    )
}

/// [`table_scan`] of the table `identity` names, at `version`.
pub(crate) fn identified_scan(identity: TableIdentity, version: Option<i64>) -> ScanNode {
    let mut node = table_scan();
    node.scan.identity = Some(Arc::new(identity));
    node.scan.version = version.map(|v| TableVersion(v).into());
    node
}

/// Options of a connector that hold no value a plan may not carry.
pub(crate) fn connector_options() -> BTreeMap<String, OptionValue> {
    BTreeMap::from([
        ("start".to_owned(), OptionValue::Plain("0".to_owned())),
        (
            "token".to_owned(),
            OptionValue::reference("prod", "connector-token"),
        ),
    ])
}

/// The schema a user declared for a connector.
pub(crate) fn connector_schema() -> krishiv_types::StructType {
    krishiv_types::StructType::new(vec![
        krishiv_types::StructField::new("a", krishiv_types::DataType::Integer, true),
        krishiv_types::StructField::new("b", krishiv_types::DataType::Long, false),
    ])
}

/// The SDK connector `range` at version 1.4.
pub(crate) fn connector_source(options: BTreeMap<String, OptionValue>) -> ReadSource {
    ReadSource::connector("range", options)
        .with_connector_version(krishiv_plan::ConnectorVersion { major: 1, minor: 4 })
}

/// [`table_scan`] of a connector's table.
pub(crate) fn connector_scan(source: ReadSource) -> ScanNode {
    let mut node = table_scan();
    node.scan.source = source;
    node.scan.version = None;
    node
}

/// A write into a connector's table.
pub(crate) fn connector_write(source: ReadSource) -> PhysNode {
    PhysNode::TableWrite {
        input: boxed(scan()),
        table: connector_scan(source).scan,
        request: TableWriteRequest::Write(WriteRequest::new(
            WriteMode::Truncate,
            "`range`",
            written_schema(),
        )),
    }
}

/// A table version read under a schema that is not its own.
pub(crate) fn pinned_schema() -> krishiv_plan::Pin {
    krishiv_plan::Pin {
        version: TableVersion(42),
        schema_id: Some(3),
    }
}

/// A scan of a table, with a pushed filter and both runtime-filter specs.
pub(crate) fn table_scan() -> ScanNode {
    let options = BTreeMap::from([
        ("mode".to_owned(), OptionValue::Plain("strict".to_owned())),
        (
            "token".to_owned(),
            OptionValue::reference("prod", "warehouse-token"),
        ),
    ]);
    ScanNode {
        decided: None,
        id: ScanId(7),
        scan: Scan {
            variant_requests: Vec::new(),
            source: ReadSource::Table {
                time_travel: None,
                name: vec!["spark_catalog".into(), "default".into(), "t".into()],
                options,
            },
            output: scan_columns(),
            version: Some(TableVersion(42).into()),
            identity: None,
        },
        projection: vec![ColumnPath::new("a"), ColumnPath::nested(["s", "inner"])],
        filter: Some(ScanFilter {
            layout: vec![AttrId(1), AttrId(2)],
            predicate: predicate(),
            exact: true,
        }),
        runtime_filters: vec![ScanRuntimeFilter {
            id: FilterId(3),
            column: ColumnPath::new("a"),
            key_type: ArrowType::Int32,
            spark_dpp: false,
        }],
        row_stage: RowStageSettings {
            min_rows: 1000,
            max_pass_rate: 0.75,
        },
        row_id: false,
    }
}

/// A scan of files, without a version or a filter.
pub(crate) fn file_scan() -> ScanNode {
    ScanNode {
        decided: None,
        id: ScanId(8),
        scan: Scan {
            variant_requests: Vec::new(),
            source: ReadSource::files(
                "parquet".to_owned(),
                vec![
                    OptionValue::Plain("s3://bucket/a/*.parquet".to_owned()),
                    OptionValue::reference("prod", "signed-path"),
                ],
                BTreeMap::new(),
            ),
            output: scan_columns(),
            version: None,
            identity: None,
        },
        projection: vec![ColumnPath::new("a")],
        filter: None,
        runtime_filters: Vec::new(),
        row_stage: RowStageSettings::default(),
        row_id: false,
    }
}

/// A partial aggregate over a scan.
pub(crate) fn partial_aggregate() -> PhysNode {
    PhysNode::Aggregate {
        input: boxed(scan()),
        aggregate: AggregatePlan {
            unsorted_map_keys_from: None,
            group_by: vec![0, 2],
            distinct: vec![false; aggregate_exprs().len()],
            aggregates: aggregate_exprs(),
            output: AggregateOutput::Partial,
            unique_keys: false,
            sorted_key: None,
        },
    }
}

/// The rows a [`PhysNode::TableWrite`] of the inventory sends its table.
fn written_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", ArrowType::Int64, true),
        Field::new("s", ArrowType::Utf8, false),
    ]))
}

pub(crate) fn scan() -> PhysNode {
    PhysNode::Scan(table_scan())
}

fn boxed(node: PhysNode) -> Box<PhysNode> {
    Box::new(node)
}

pub(crate) fn subquery() -> SubqueryPlan {
    SubqueryPlan {
        id: SubqueryId(1_000_000),
        kind: SubqueryValueKind::Scalar,
        data_type: ArrowType::Int64,
        plan: PhysNode::Limit {
            input: boxed(PhysNode::OneRow),
            offset: 0,
            limit: 1,
        },
        site: None,
    }
}

/// One aggregate of each bitmap aggregate (a position column, then bitmaps).
pub(crate) fn bitmap_aggregate_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        a(AggregateFunction::BitmapConstructAgg, ArrowType::Int64),
        a(AggregateFunction::BitmapOrAgg, ArrowType::Binary),
        a(AggregateFunction::BitmapAndAgg, ArrowType::Binary),
    ]
}

/// One aggregate of each HLL sketch aggregate (values at lgConfigK 14, then sketches allowing mixed lgConfigK).
pub(crate) fn hll_sketch_aggregate_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        a(
            AggregateFunction::HllSketchAgg { lg_k: 14 },
            ArrowType::Int64,
        ),
        a(
            AggregateFunction::HllUnionAgg {
                allow_different: true,
            },
            ArrowType::Binary,
        ),
    ]
}

/// One aggregate of each Theta sketch aggregate (values at lgNomEntries 14, sketches at 20, then an intersection).
pub(crate) fn theta_sketch_aggregate_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        a(
            AggregateFunction::ThetaSketchAgg { lg_nom: 14 },
            ArrowType::Int64,
        ),
        a(
            AggregateFunction::ThetaUnionAgg { lg_nom: 20 },
            ArrowType::Binary,
        ),
        a(AggregateFunction::ThetaIntersectionAgg, ArrowType::Binary),
    ]
}

/// The `approx_top_k` aggregates: `approx_top_k` over BIGINT, the accumulate over STRING, and a combine with and
/// without a size over BIGINT states.
pub(crate) fn approx_top_k_aggregate_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    let state = ArrowType::Struct(Fields::from(vec![
        Field::new("sketch", ArrowType::Binary, false),
        Field::new("maxItemsTracked", ArrowType::Int32, false),
        Field::new("itemDataType", ArrowType::Int64, true),
        Field::new("itemDataTypeDDL", ArrowType::Utf8, false),
    ]));
    vec![
        a(
            AggregateFunction::ApproxTopK { k: 5, max: 10_000 },
            ArrowType::Int64,
        ),
        a(
            AggregateFunction::ApproxTopKAccumulate { max: 1_000_000 },
            ArrowType::Utf8,
        ),
        a(
            AggregateFunction::ApproxTopKCombine { max: None },
            state.clone(),
        ),
        a(AggregateFunction::ApproxTopKCombine { max: Some(1) }, state),
    ]
}

/// The KLL aggregates, one of each element type, with and without a folded `k`.
pub(crate) fn kll_sketch_aggregate_exprs() -> Vec<AggregateExpr> {
    use krishiv_exec::aggregate::KllType;
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        a(
            AggregateFunction::KllSketchAgg {
                ty: KllType::Bigint,
                k: 200,
            },
            ArrowType::Int64,
        ),
        a(
            AggregateFunction::KllSketchAgg {
                ty: KllType::Float,
                k: 8,
            },
            ArrowType::Float32,
        ),
        a(
            AggregateFunction::KllSketchAgg {
                ty: KllType::Double,
                k: 65_535,
            },
            ArrowType::Float64,
        ),
        a(
            AggregateFunction::KllMergeAgg {
                ty: KllType::Bigint,
                k: None,
            },
            ArrowType::Binary,
        ),
        a(
            AggregateFunction::KllMergeAgg {
                ty: KllType::Float,
                k: Some(400),
            },
            ArrowType::Binary,
        ),
        a(
            AggregateFunction::KllMergeAgg {
                ty: KllType::Double,
                k: None,
            },
            ArrowType::Binary,
        ),
    ]
}

/// The Tuple aggregates: both summary types, each mode, with and without lgNomEntries.
pub(crate) fn tuple_sketch_aggregate_exprs() -> Vec<AggregateExpr> {
    use krishiv_exec::aggregate::TupleMode as M;
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        a(
            AggregateFunction::TupleSketchAgg {
                integer: false,
                lg_nom: 12,
                mode: M::Sum,
            },
            ArrowType::Int64,
        ),
        a(
            AggregateFunction::TupleSketchAgg {
                integer: true,
                lg_nom: 4,
                mode: M::Min,
            },
            ArrowType::Utf8,
        ),
        a(
            AggregateFunction::TupleUnionAgg {
                integer: false,
                lg_nom: 26,
                mode: M::Max,
            },
            ArrowType::Binary,
        ),
        a(
            AggregateFunction::TupleUnionAgg {
                integer: true,
                lg_nom: 12,
                mode: M::AlwaysOne,
            },
            ArrowType::Binary,
        ),
        a(
            AggregateFunction::TupleIntersectionAgg {
                integer: false,
                mode: M::Sum,
            },
            ArrowType::Binary,
        ),
        a(
            AggregateFunction::TupleIntersectionAgg {
                integer: true,
                mode: M::Max,
            },
            ArrowType::Binary,
        ),
    ]
}

/// One aggregate of each new variant of this change: the exact and
/// approximate percentiles, the discrete percentile and
/// `approx_count_distinct`, with their folded parameters.
pub(crate) fn percentile_aggregate_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        a(
            AggregateFunction::Percentile {
                percentages: vec![0.25, 0.5],
                array: false,
                reverse: false,
            },
            ArrowType::Int32,
        ),
        a(
            AggregateFunction::PercentileApprox {
                percentages: vec![0.9],
                array: true,
                accuracy: 10_000,
            },
            ArrowType::Float64,
        ),
        a(
            AggregateFunction::PercentileDisc {
                percentages: vec![0.5],
                array: false,
                reverse: true,
                legacy: false,
            },
            ArrowType::Int32,
        ),
        a(
            AggregateFunction::ApproxCountDistinct { p: 14 },
            ArrowType::Utf8View,
        ),
        // An empty list of percentages is a valid array percentage (the
        // result is NULL).
        a(
            AggregateFunction::Percentile {
                percentages: Vec::new(),
                array: true,
                reverse: false,
            },
            ArrowType::Int32,
        ),
    ]
}

pub(crate) fn aggregate_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        AggregateExpr::count_star("n"),
        a(AggregateFunction::Count, ArrowType::Int32),
        a(AggregateFunction::Sum, ArrowType::Decimal128(12, 2)),
        a(AggregateFunction::Avg, ArrowType::Float64),
        a(AggregateFunction::Min, ArrowType::Utf8View),
        a(AggregateFunction::Max, ArrowType::Date32),
        a(
            AggregateFunction::First { ignore_nulls: true },
            ArrowType::Int32,
        ),
        a(
            AggregateFunction::Last {
                ignore_nulls: false,
            },
            ArrowType::Int32,
        ),
        AggregateExpr {
            function: AggregateFunction::Sum,
            args: vec![3, 4],
            input: AggInput::State,
            arg_type: ArrowType::Int32,
            name: "merged".to_owned(),
            mask: None,
            element: None,
        },
    ]
}

/// One aggregate of each collect variant of this change, over types that
/// need no feature of their own.
pub(crate) fn collect_aggregate_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        a(AggregateFunction::CollectList, ArrowType::Int32),
        a(AggregateFunction::CollectSet, ArrowType::Utf8View),
    ]
}

/// One aggregate of each vector variant of this change: the argument is
/// an array, so the case uses `nested_types` too.
pub(crate) fn vector_aggregate_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    let floats = || ArrowType::List(Arc::new(Field::new("element", ArrowType::Float32, false)));
    vec![
        a(AggregateFunction::VectorSum, floats()),
        a(AggregateFunction::VectorAvg, floats()),
    ]
}

/// One aggregate of each variant of this change (ordered by feature id):
/// the regression pair reads two columns.
pub(crate) fn mode_regr_bit_listagg_exprs() -> Vec<AggregateExpr> {
    let a = |function, arg_type| AggregateExpr {
        function,
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    let pair = |function| AggregateExpr {
        function,
        args: vec![0, 1],
        input: AggInput::Raw,
        arg_type: ArrowType::Float64,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        a(AggregateFunction::BitAnd, ArrowType::Int32),
        a(AggregateFunction::BitOr, ArrowType::Int64),
        a(AggregateFunction::BitXor, ArrowType::Int16),
        pair(AggregateFunction::RegrCount),
        pair(AggregateFunction::RegrAvgx),
        pair(AggregateFunction::RegrAvgy),
        pair(AggregateFunction::RegrSxx),
        pair(AggregateFunction::RegrSyy),
        pair(AggregateFunction::RegrSxy),
        pair(AggregateFunction::RegrSlope),
        pair(AggregateFunction::RegrIntercept),
        pair(AggregateFunction::RegrR2),
        a(AggregateFunction::Mode, ArrowType::Int32),
        a(AggregateFunction::ModeMin, ArrowType::Int32),
        a(AggregateFunction::ModeMax, ArrowType::Int32),
        a(AggregateFunction::TrySum, ArrowType::Int64),
        a(AggregateFunction::TryAvg, ArrowType::Float64),
    ]
}

/// One aggregate of each moment variant: the pair moments read two
/// columns.
pub(crate) fn moment_aggregate_exprs() -> Vec<AggregateExpr> {
    let one = |function| AggregateExpr::new(function, 0, ArrowType::Float64, "x");
    let pair = |function| AggregateExpr {
        args: vec![0, 1],
        ..one(function)
    };
    vec![
        one(AggregateFunction::StddevSamp),
        one(AggregateFunction::StddevPop),
        one(AggregateFunction::VarSamp),
        one(AggregateFunction::VarPop),
        one(AggregateFunction::Skewness),
        one(AggregateFunction::Kurtosis),
        pair(AggregateFunction::Corr),
        pair(AggregateFunction::CovarSamp),
        pair(AggregateFunction::CovarPop),
    ]
}

/// `any_value` with and without `IGNORE NULLS`.
pub(crate) fn any_value_exprs() -> Vec<AggregateExpr> {
    let any = |ignore_nulls| {
        AggregateExpr::new(
            AggregateFunction::AnyValue { ignore_nulls },
            0,
            ArrowType::Utf8View,
            "x",
        )
    };
    vec![any(false), any(true)]
}

/// `max_by` and `min_by`: they take a struct argument, so the case uses
/// `nested_types` too.
pub(crate) fn max_min_by_exprs() -> Vec<AggregateExpr> {
    let by = |function| {
        AggregateExpr::by(
            function,
            (0, 1),
            (ArrowType::Utf8View, ArrowType::Int64),
            "x",
        )
    };
    vec![by(AggregateFunction::MaxBy), by(AggregateFunction::MinBy)]
}

/// `max` and `min` of a collated string: the value and its collation key, the
/// first of equal keys kept (a struct argument, so `nested_types` too).
pub(crate) fn collated_min_max_exprs() -> Vec<AggregateExpr> {
    let by = |function| {
        AggregateExpr::by(
            function,
            (0, 1),
            (ArrowType::Utf8View, ArrowType::Binary),
            "x",
        )
    };
    vec![
        by(AggregateFunction::MaxByKeyFirst),
        by(AggregateFunction::MinByKeyFirst),
    ]
}

fn window_function(function: WindowFunction, frame: WindowFrame, name: &str) -> WindowFunctionPlan {
    WindowFunctionPlan {
        function,
        frame,
        filter: None,
        name: name.to_owned(),
    }
}

/// Every ranking function, partitioned and ordered.
pub(crate) fn window_ranking() -> WindowPlan {
    let frame = WindowFrame::running(FrameUnits::Range);
    WindowPlan {
        partition_by: vec![1, 0],
        order_by: vec![SortKey::asc(0), SortKey::desc(2)],
        functions: vec![
            window_function(WindowFunction::RowNumber, frame, "rn"),
            window_function(WindowFunction::Rank, frame, "rk"),
            window_function(WindowFunction::DenseRank, frame, "drk"),
            window_function(WindowFunction::PercentRank, frame, "prk"),
            window_function(WindowFunction::CumeDist, frame, "cd"),
            window_function(WindowFunction::Ntile(4), frame, "nt"),
        ],
    }
}

/// Aggregates over every frame the format carries (both units, the whole
/// partition, the running frame and `CURRENT ROW` at both ends, which the
/// operator itself refuses), a `FILTER` column and the aggregate input kinds.
pub(crate) fn window_aggregates() -> WindowPlan {
    let aggs = aggregate_exprs();
    let over = |i: usize, frame, name: &str| {
        window_function(WindowFunction::Aggregate(aggs[i].clone()), frame, name)
    };
    let current = |units| WindowFrame {
        units,
        lower: FrameBound::CurrentRow,
        upper: FrameBound::CurrentRow,
    };
    WindowPlan {
        partition_by: Vec::new(),
        order_by: Vec::new(),
        functions: vec![
            over(0, WindowFrame::whole(FrameUnits::Rows), "whole_rows"),
            over(2, WindowFrame::whole(FrameUnits::Range), "whole_range"),
            over(3, WindowFrame::running(FrameUnits::Rows), "run_rows"),
            over(4, WindowFrame::running(FrameUnits::Range), "run_range"),
            over(5, current(FrameUnits::Rows), "cur_rows"),
            over(6, current(FrameUnits::Range), "cur_range"),
            WindowFunctionPlan {
                filter: Some(3),
                ..over(7, WindowFrame::whole(FrameUnits::Rows), "filtered")
            },
            over(8, WindowFrame::running(FrameUnits::Rows), "merged"),
        ],
    }
}

/// Frames with offsets and to the partition's end.
pub(crate) fn window_frames() -> WindowPlan {
    let aggs = aggregate_exprs();
    let rows = |lower, upper| WindowFrame {
        units: FrameUnits::Rows,
        lower,
        upper,
    };
    WindowPlan {
        partition_by: vec![1],
        order_by: vec![SortKey::asc(0)],
        functions: vec![
            window_function(
                WindowFunction::Aggregate(aggs[0].clone()),
                rows(FrameBound::Offset(-2), FrameBound::Offset(3)),
                "sliding",
            ),
            window_function(
                WindowFunction::Aggregate(aggs[3].clone()),
                WindowFrame {
                    units: FrameUnits::Range,
                    lower: FrameBound::CurrentRow,
                    upper: FrameBound::UnboundedFollowing,
                },
                "rest",
            ),
        ],
    }
}

/// `lag`/`lead` (with and without a default) and `nth_value`, over their
/// offset frames.
pub(crate) fn window_offset_values() -> WindowPlan {
    let rows = |lower, upper| WindowFrame {
        units: FrameUnits::Rows,
        lower,
        upper,
    };
    WindowPlan {
        partition_by: vec![1],
        order_by: vec![SortKey::asc(0)],
        functions: vec![
            window_function(
                WindowFunction::Offset {
                    input: 2,
                    offset: -1,
                    default: Some(0),
                    ignore_nulls: true,
                    data_type: arrow_schema::DataType::Int64,
                },
                rows(FrameBound::Offset(-1), FrameBound::Offset(-1)),
                "lag",
            ),
            window_function(
                WindowFunction::Offset {
                    input: 2,
                    offset: 2,
                    default: None,
                    ignore_nulls: false,
                    data_type: arrow_schema::DataType::Utf8View,
                },
                rows(FrameBound::Offset(2), FrameBound::Offset(2)),
                "lead",
            ),
            window_function(
                WindowFunction::NthValue {
                    input: 1,
                    n: 3,
                    ignore_nulls: true,
                    data_type: arrow_schema::DataType::Float64,
                },
                rows(FrameBound::UnboundedPreceding, FrameBound::Offset(1)),
                "nth",
            ),
        ],
    }
}

/// `counter_diff` with and without a start time, over its running frame.
pub(crate) fn window_counter_diff() -> WindowPlan {
    let running = WindowFrame {
        units: FrameUnits::Rows,
        lower: FrameBound::UnboundedPreceding,
        upper: FrameBound::CurrentRow,
    };
    WindowPlan {
        partition_by: vec![1],
        order_by: vec![SortKey::asc(0)],
        functions: vec![
            window_function(
                WindowFunction::CounterDiff {
                    counter: 2,
                    start_time: None,
                    data_type: arrow_schema::DataType::Int64,
                },
                running,
                "diff",
            ),
            window_function(
                WindowFunction::CounterDiff {
                    counter: 2,
                    start_time: Some(3),
                    data_type: arrow_schema::DataType::Decimal128(10, 2),
                },
                running,
                "diff_started",
            ),
        ],
    }
}

/// `RANGE` frames over a date or timestamp key with year-month interval bounds (calendar months).
pub(crate) fn window_range_months() -> WindowPlan {
    let aggs = aggregate_exprs();
    let range = |lower, upper| WindowFrame {
        units: FrameUnits::Range,
        lower,
        upper,
    };
    WindowPlan {
        partition_by: vec![1],
        order_by: vec![SortKey::asc(0)],
        functions: vec![
            window_function(
                WindowFunction::Aggregate(aggs[0].clone()),
                range(FrameBound::RangeMonths(-1), FrameBound::CurrentRow),
                "preceding",
            ),
            window_function(
                WindowFunction::Aggregate(aggs[0].clone()),
                range(
                    FrameBound::RangeMonths(i32::MIN),
                    FrameBound::RangeMonths(i32::MAX),
                ),
                "extremes",
            ),
        ],
    }
}

/// `RANGE` frames over a timestamp key with day-time interval bounds (microseconds).
pub(crate) fn window_range_day_time() -> WindowPlan {
    let aggs = aggregate_exprs();
    let range = |lower, upper| WindowFrame {
        units: FrameUnits::Range,
        lower,
        upper,
    };
    WindowPlan {
        partition_by: vec![1],
        order_by: vec![SortKey::asc(0)],
        functions: vec![
            window_function(
                WindowFunction::Aggregate(aggs[0].clone()),
                range(
                    FrameBound::RangeDayTime(-86_400_000_000),
                    FrameBound::CurrentRow,
                ),
                "preceding",
            ),
            window_function(
                WindowFunction::Aggregate(aggs[0].clone()),
                range(
                    FrameBound::RangeDayTime(i64::MIN),
                    FrameBound::RangeDayTime(i64::MAX),
                ),
                "extremes",
            ),
        ],
    }
}

pub(crate) fn window_range_values() -> WindowPlan {
    let aggs = aggregate_exprs();
    let range = |lower, upper| WindowFrame {
        units: FrameUnits::Range,
        lower,
        upper,
    };
    WindowPlan {
        partition_by: vec![1],
        order_by: vec![SortKey::asc(0)],
        functions: vec![
            window_function(
                WindowFunction::Aggregate(aggs[0].clone()),
                range(FrameBound::RangeInt(-5), FrameBound::RangeInt(i128::MAX)),
                "int",
            ),
            window_function(
                WindowFunction::Aggregate(aggs[3].clone()),
                range(
                    FrameBound::UnboundedPreceding,
                    FrameBound::RangeFloat((-1.5_f64).to_bits()),
                ),
                "float",
            ),
            window_function(
                WindowFunction::Aggregate(aggs[0].clone()),
                range(FrameBound::RangeInt(i128::MIN), FrameBound::CurrentRow),
                "lowest",
            ),
        ],
    }
}

/// An inner stream join within a time range, one key null-safe, with a one-sided predicate and a residual.
pub(crate) fn stream_join() -> StreamSymmetricJoinPlan {
    let end = |offset_us, strict| Some(StreamJoinEnd { offset_us, strict });
    let column = |column| StreamJoinColumn {
        column,
        field: None,
    };
    let side = |column, late, predicate| StreamJoinSide {
        input: boxed(scan()),
        time: Some(StreamJoinTime {
            column,
            window: false,
            late,
            keep_null: !late,
        }),
        predicate,
    };
    StreamSymmetricJoinPlan {
        operator_id: OperatorId(5),
        join_type: StreamJoinType::Inner,
        left: side(2, true, Some(residual())),
        right: side(1, false, None),
        keys: vec![
            StreamJoinKey {
                left: column(0),
                right: column(1),
                data_type: DataType::Long,
                null_safe: false,
            },
            StreamJoinKey {
                left: column(1),
                right: column(0),
                data_type: DataType::Integer,
                null_safe: true,
            },
        ],
        bound: StreamJoinBound::Time {
            left: StreamJoinRange {
                lower: end(-3_600_000_000, false),
                upper: end(0, true),
            },
            right: StreamJoinRange {
                lower: end(0, true),
                upper: end(3_600_000_000, false),
            },
        },
        residual: Some(residual()),
    }
}

/// A left outer stream join by window: the start and the end are its keys, the end its bound.
pub(crate) fn stream_join_window() -> StreamSymmetricJoinPlan {
    let part = |field| {
        let column = StreamJoinColumn {
            column: 0,
            field: Some(field),
        };
        StreamJoinKey {
            left: column,
            right: column,
            data_type: DataType::Timestamp,
            null_safe: false,
        }
    };
    let side = |late| StreamJoinSide {
        input: boxed(scan()),
        time: Some(StreamJoinTime {
            column: 0,
            window: true,
            late,
            keep_null: false,
        }),
        predicate: None,
    };
    StreamSymmetricJoinPlan {
        operator_id: OperatorId(6),
        join_type: StreamJoinType::LeftOuter,
        left: side(true),
        right: side(true),
        keys: vec![part(0), part(1)],
        bound: StreamJoinBound::Key(1),
        residual: None,
    }
}

/// A stream join on a key alone: no side has a time and the state is unbounded.
pub(crate) fn stream_join_unbounded(join_type: StreamJoinType) -> StreamSymmetricJoinPlan {
    let mut join = stream_join();
    join.join_type = join_type;
    join.keys.truncate(1);
    for side in [&mut join.left, &mut join.right] {
        side.time = None;
        side.predicate = None;
    }
    let none = StreamJoinRange {
        lower: None,
        upper: None,
    };
    join.bound = StreamJoinBound::Time {
        left: none,
        right: none,
    };
    join.residual = None;
    join
}

/// A stream deduplication by a long column and a window, whose end is the event time.
pub(crate) fn stream_dedup() -> StreamDedupPlan {
    let key = |column, field, data_type| StreamDedupKey {
        column,
        field,
        data_type,
    };
    StreamDedupPlan {
        operator_id: OperatorId(7),
        input: boxed(scan()),
        keys: vec![
            key(0, None, DataType::Long),
            key(1, Some(0), DataType::Timestamp),
            key(1, Some(1), DataType::Timestamp),
        ],
        time: Some(StreamDedupTime {
            column: 1,
            window: true,
        }),
        kind: StreamDedupKind::Keys,
    }
}

/// A stream deduplication within a watermark of ten seconds.
pub(crate) fn stream_dedup_within() -> StreamDedupPlan {
    let mut dedup = stream_dedup();
    dedup.keys.truncate(1);
    dedup.time = Some(StreamDedupTime {
        column: 2,
        window: false,
    });
    dedup.kind = StreamDedupKind::WithinWatermark {
        delay_us: 10_000_000,
    };
    dedup
}

/// A stream deduplication without a watermark: its state is unbounded.
pub(crate) fn stream_dedup_unbounded() -> StreamDedupPlan {
    let mut dedup = stream_dedup();
    dedup.keys.truncate(1);
    dedup.time = None;
    dedup
}

/// A stream limit.
pub(crate) fn stream_limit() -> StreamLimitPlan {
    StreamLimitPlan {
        operator_id: OperatorId(8),
        input: boxed(scan()),
        limit: 5,
    }
}

/// A stream's watermark, the second of its query.
pub(crate) fn stream_watermark() -> StreamWatermarkPlan {
    StreamWatermarkPlan {
        id: krishiv_types::stream::WatermarkId(1),
        input: boxed(scan()),
        column: 2,
        delay_us: 10_000_000,
    }
}

/// A stream top-N by `rank` over changes, per long column and window, whose end closes the partition.
pub(crate) fn stream_topn() -> StreamTopNPlan {
    let dedup = stream_dedup();
    StreamTopNPlan {
        operator_id: OperatorId(9),
        input: dedup.input,
        partition_by: dedup.keys,
        order_by: vec![SortKey::desc(2), SortKey::asc(0)],
        function: RankLike::Rank,
        limit: 10,
        retracts: true,
        time: dedup.time,
        output: StreamTopNOutput::Changelog,
    }
}

/// A stream top-N in append mode, by `dense_rank`.
pub(crate) fn stream_topn_append() -> StreamTopNPlan {
    let mut topn = stream_topn();
    topn.function = RankLike::DenseRank;
    topn.retracts = false;
    topn.output = StreamTopNOutput::Append;
    topn
}

/// A stream top-N of the whole input: `ORDER BY … LIMIT 3` in complete mode.
pub(crate) fn stream_topn_global() -> StreamTopNPlan {
    let mut topn = stream_topn_append();
    topn.function = RankLike::RowNumber;
    topn.partition_by.clear();
    topn.time = None;
    topn.limit = 3;
    topn.output = StreamTopNOutput::Complete;
    topn
}

fn stream_window_functions() -> Vec<WindowFunctionPlan> {
    let running = WindowFrame::running(FrameUnits::Rows);
    vec![
        window_function(WindowFunction::RowNumber, running, "rn"),
        window_function(
            WindowFunction::Aggregate(aggregate_exprs()[2].clone()),
            running,
            "total",
        ),
    ]
}

/// A running aggregate and a `row_number` over changes, per long column and window, whose end closes the partition.
pub(crate) fn stream_window() -> StreamWindowPlan {
    let topn = stream_topn();
    StreamWindowPlan {
        operator_id: OperatorId(10),
        input: topn.input,
        partition_by: topn.partition_by,
        order_by: topn.order_by,
        functions: stream_window_functions(),
        retracts: true,
        time: topn.time,
        output: StreamWindowOutput::Changelog,
    }
}

/// A stream window in append mode, without an order.
pub(crate) fn stream_window_append() -> StreamWindowPlan {
    let mut window = stream_window();
    window.order_by.clear();
    window.retracts = false;
    window.output = StreamWindowOutput::Append;
    window
}

/// An as-of join of two change feeds on a two-column key, backward and left outer, with ties and a residual.
pub(crate) fn as_of_join() -> StreamAsOfJoinPlan {
    let StreamDeltaJoinPlan {
        operator_id,
        mut inputs,
        residual,
        ..
    } = delta_join();
    inputs.truncate(2);
    StreamAsOfJoinPlan {
        operator_id,
        inputs,
        left_value: 1,
        right_value: 2,
        ties: vec![0, 2],
        forward: false,
        allow_exact: true,
        left_outer: true,
        residual,
    }
}

/// A recursive CTE of a change feed, whose term joins the previous level with another feed.
pub(crate) fn delta_loop() -> StreamDeltaLoopPlan {
    let mut join = delta_join();
    join.inputs.truncate(2);
    join.residual = None;
    let layout = vec![AttrId(1), AttrId(2), AttrId(3)];
    let mut inputs = Vec::new();
    for (id, side) in (0_u32..).zip(&mut join.inputs) {
        let layout = layout.clone();
        inputs.push(std::mem::replace(
            &mut side.input,
            PhysNode::LoopRef { id, layout },
        ));
    }
    StreamDeltaLoopPlan {
        operator_id: OperatorId(7),
        inputs,
        term: Box::new(PhysNode::StreamDeltaJoin(join)),
        nullable: vec![false, true, true],
        layout,
        limits: LoopLimits {
            level: 100,
            rows: 1_000_000,
            pushed_limit: None,
        },
    }
}

/// A match-count join of two change feeds on a two-column key, one key null-safe, with a residual.
pub(crate) fn match_join(join_type: JoinType) -> StreamMatchJoinPlan {
    let StreamDeltaJoinPlan {
        operator_id,
        mut inputs,
        null_safe,
        residual,
    } = delta_join();
    inputs.truncate(2);
    StreamMatchJoinPlan {
        operator_id,
        inputs,
        join_type,
        null_safe,
        residual,
    }
}

/// A three-input delta join (two change feeds and a table) on a two-column key, one key null-safe, with a residual.
pub(crate) fn delta_join() -> StreamDeltaJoinPlan {
    let feed = |from| {
        PhysNode::StreamDeltaScan(Box::new(StreamDeltaScanPlan {
            scan: table_scan(),
            from: Some(TableVersion(from)),
            to: Some(TableVersion(9)),
        }))
    };
    StreamDeltaJoinPlan {
        operator_id: OperatorId(1),
        inputs: vec![
            DeltaJoinInput {
                input: feed(1),
                keys: vec![0, 1],
                projection: vec![0, 2],
            },
            DeltaJoinInput {
                input: feed(4),
                keys: vec![1, 0],
                projection: vec![1],
            },
            DeltaJoinInput {
                input: scan(),
                keys: vec![2, 0],
                projection: vec![],
            },
        ],
        null_safe: vec![false, true],
        residual: Some(residual()),
    }
}

/// An incremental aggregate over a change feed, keyed on two columns.
pub(crate) fn stream_aggregate(operator_id: OperatorId) -> StreamAggregatePlan {
    StreamAggregatePlan {
        input: boxed(scan()),
        operator_id,
        aggregate: AggregatePlan {
            group_by: vec![0, 2],
            distinct: vec![false; aggregate_exprs().len()],
            aggregates: aggregate_exprs(),
            output: AggregateOutput::Final,
            unique_keys: false,
            sorted_key: None,
            unsorted_map_keys_from: None,
        },
        time: None,
    }
}

pub(crate) fn residual() -> Residual {
    Residual {
        layout: vec![AttrId(1), AttrId(2), AttrId(3)],
        conjuncts: vec![predicate(), lit(Literal::Boolean(true))],
    }
}

pub(crate) fn join_plan(join_type: JoinType) -> HashJoinPlan {
    HashJoinPlan {
        probe: boxed(scan()),
        build: boxed(PhysNode::Scan(file_scan())),
        join_type,
        probe_keys: vec![0, 1],
        build_keys: vec![1, 0],
        null_safe: vec![false, true],
        residual: Some(residual()),
        single_match: false,
        distinct_build: false,
        runtime_filters: vec![JoinFilterPlan {
            id: FilterId(3),
            key: 0,
            options: KeyFilterOptions {
                max_values: 50,
                exact_max_values: 4096,
                bloom: true,
                scan_waits: false,
                bloom_max_items: 4_000_000,
                bloom_max_bytes: 8 << 20,
                bloom_fpp: 0.01,
                bloom_max_fpp: 0.05,
                bloom_bytes: None,
                bloom_spill_bytes: None,
                side: krishiv_io::RangeSide::Both,
            },
            column: None,
        }],
        distribution: JoinDistribution::Broadcast,
        select: None,
    }
}

/// An existence or single-match join over one key, without a residual
/// condition or runtime filters (the single-match flag rides on a plain
/// left outer join).
fn subquery_join(join_type: JoinType) -> HashJoinPlan {
    HashJoinPlan {
        probe: boxed(scan()),
        build: boxed(PhysNode::Scan(file_scan())),
        join_type,
        probe_keys: vec![0],
        build_keys: vec![1],
        null_safe: vec![false],
        residual: None,
        single_match: false,
        distinct_build: false,
        runtime_filters: Vec::new(),
        distribution: JoinDistribution::Broadcast,
        select: None,
    }
}

/// `ROLLUP (a, b)` over a two-column input: the key columns are kept or
/// nulled and the last column is the grouping id.
fn expand_rollup() -> PhysNode {
    let kept = |index, name: &str| ProjectItemPlan::Column {
        index,
        name: Some(name.to_owned()),
    };
    let nulled = |index, name: &str| ProjectItemPlan::NullOf {
        index,
        name: name.to_owned(),
    };
    let id = |n: i64| ProjectItemPlan::Expr {
        name: "grouping_id".to_owned(),
        expr: lit(Literal::Long(n)),
    };
    PhysNode::Expand {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        projections: vec![
            vec![kept(0, "a"), kept(1, "b"), id(0)],
            vec![kept(0, "a"), nulled(1, "b"), id(1)],
            vec![nulled(0, "a"), nulled(1, "b"), id(3)],
        ],
        nullable: vec![true, true, false],
        subqueries: Vec::new(),
    }
}

/// One node of every variant, each as the root of its own plan.
pub(crate) fn nodes() -> Vec<(&'static str, PhysNode)> {
    let keys = vec![SortKey::asc(0), SortKey::desc(1)];
    let project = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![
            ProjectItemPlan::Column {
                index: 1,
                name: None,
            },
            ProjectItemPlan::Column {
                index: 0,
                name: Some("renamed".to_owned()),
            },
            ProjectItemPlan::Expr {
                name: "sum".to_owned(),
                expr: call(
                    Builtin::Add,
                    vec![col(1, "a", DataType::Integer), lit(Literal::Integer(1))],
                    DataType::Integer,
                ),
            },
        ],
        nullable: Some(vec![true, false, true]),
        subqueries: vec![subquery()],
    };
    vec![
        ("scan", scan()),
        ("file_scan", PhysNode::Scan(file_scan())),
        ("one_row", PhysNode::OneRow),
        (
            "range",
            PhysNode::Range(krishiv_exec::physical::RangeNode {
                start: 0,
                end: 10,
                step: 2,
                num_slices: Some(4),
                output: krishiv_plan::AttrId(1),
            }),
        ),
        (
            "filter",
            PhysNode::Filter {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                predicate: predicate(),
                subqueries: vec![subquery()],
            },
        ),
        ("project", project),
        (
            "project_without_nullable",
            PhysNode::Project {
                input: boxed(PhysNode::OneRow),
                layout: Vec::new(),
                items: Vec::new(),
                nullable: None,
                subqueries: Vec::new(),
            },
        ),
        (
            "limit",
            PhysNode::Limit {
                input: boxed(scan()),
                offset: 0,
                limit: u64::MAX,
            },
        ),
        (
            "limit_offset",
            PhysNode::Limit {
                input: boxed(scan()),
                offset: 7,
                limit: 5,
            },
        ),
        (
            "replicate_rows",
            PhysNode::ReplicateRows {
                input: boxed(scan()),
                layout: vec![AttrId(1)],
                count: lit(Literal::Long(2)),
                subqueries: vec![subquery()],
            },
        ),
        (
            "generate_explode",
            PhysNode::Generate {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                kind: krishiv_plan::GeneratorKind::Explode,
                outer: false,
                arg: col(2, "xs", DataType::Integer),
                subqueries: Vec::new(),
            },
        ),
        (
            "generate_variant_explode",
            PhysNode::Generate {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                kind: krishiv_plan::GeneratorKind::VariantExplode,
                outer: true,
                arg: col(2, "v", DataType::Variant),
                subqueries: Vec::new(),
            },
        ),
        (
            "generate_posexplode_outer",
            PhysNode::Generate {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                kind: krishiv_plan::GeneratorKind::PosExplode,
                outer: true,
                arg: col(2, "xs", DataType::Integer),
                subqueries: vec![subquery()],
            },
        ),
        (
            "generate_inline",
            PhysNode::Generate {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                kind: krishiv_plan::GeneratorKind::Inline,
                outer: false,
                arg: col(2, "xs", DataType::Integer),
                subqueries: Vec::new(),
            },
        ),
        (
            "union_loop",
            PhysNode::UnionLoop {
                id: 3,
                anchor: boxed(scan()),
                recursive: boxed(PhysNode::Union {
                    inputs: vec![PhysNode::LoopRef {
                        id: 3,
                        layout: vec![AttrId(1)],
                    }],
                }),
                layout: vec![AttrId(1)],
                nullable: vec![true],
                limits: krishiv_exec::physical::LoopLimits {
                    level: 100,
                    rows: 1_000_000,
                    pushed_limit: Some(10),
                },
            },
        ),
        (
            "union_loop_unbounded",
            PhysNode::UnionLoop {
                id: 4,
                anchor: boxed(scan()),
                recursive: boxed(PhysNode::LoopRef {
                    id: 4,
                    layout: vec![AttrId(1)],
                }),
                layout: vec![AttrId(1)],
                nullable: vec![true],
                limits: krishiv_exec::physical::LoopLimits {
                    level: u32::MAX,
                    rows: u64::MAX,
                    pushed_limit: None,
                },
            },
        ),
        ("expand_rollup", expand_rollup()),
        (
            "expand_single",
            PhysNode::Expand {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                projections: vec![vec![ProjectItemPlan::Column {
                    index: 0,
                    name: None,
                }]],
                nullable: vec![false],
                subqueries: Vec::new(),
            },
        ),
        (
            "expand_subquery",
            PhysNode::Expand {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                projections: vec![
                    vec![ProjectItemPlan::Expr {
                        name: "shifted".to_owned(),
                        expr: call(
                            Builtin::Add,
                            vec![col(1, "a", DataType::Integer), lit(Literal::Integer(1))],
                            DataType::Integer,
                        ),
                    }],
                    vec![ProjectItemPlan::NullOf {
                        index: 0,
                        name: "shifted".to_owned(),
                    }],
                ],
                nullable: vec![true],
                subqueries: vec![subquery()],
            },
        ),
        (
            "sort",
            PhysNode::Sort {
                input: boxed(scan()),
                keys: keys.clone(),
            },
        ),
        (
            "late_fetch",
            PhysNode::LateFetch {
                input: boxed(PhysNode::TopN {
                    input: boxed(PhysNode::Scan(ScanNode {
                        row_id: true,
                        ..file_scan()
                    })),
                    keys: keys.clone(),
                    limit: 10,
                    bound: None,
                }),
                scan: file_scan(),
                file_col: 2,
                row_col: 3,
                output: vec![FetchSlot::Input(0), FetchSlot::Fetched(0)],
            },
        ),
        (
            "top_n",
            PhysNode::TopN {
                input: boxed(scan()),
                keys,
                limit: 10,
                bound: None,
            },
        ),
        (
            "aggregate",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0, 2],
                    distinct: vec![false; aggregate_exprs().len()],
                    aggregates: aggregate_exprs(),
                    output: AggregateOutput::Partial,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "window_ranking",
            PhysNode::Window {
                input: boxed(scan()),
                window: window_ranking(),
            },
        ),
        (
            "window_frames",
            PhysNode::Window {
                input: boxed(scan()),
                window: window_frames(),
            },
        ),
        (
            "window_offset_values",
            PhysNode::Window {
                input: boxed(scan()),
                window: window_offset_values(),
            },
        ),
        (
            "window_counter_diff",
            PhysNode::Window {
                input: boxed(scan()),
                window: window_counter_diff(),
            },
        ),
        (
            "window_range_values",
            PhysNode::Window {
                input: boxed(scan()),
                window: window_range_values(),
            },
        ),
        (
            "window_range_day_time",
            PhysNode::Window {
                input: boxed(scan()),
                window: window_range_day_time(),
            },
        ),
        (
            "window_range_months",
            PhysNode::Window {
                input: boxed(scan()),
                window: window_range_months(),
            },
        ),
        (
            "window_aggregates",
            PhysNode::Window {
                input: boxed(PhysNode::Sort {
                    input: boxed(scan()),
                    keys: vec![SortKey::asc(0), SortKey::desc(1)],
                }),
                window: window_aggregates(),
            },
        ),
        (
            "table_write",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: table_scan().scan,
                request: TableWriteRequest::Write({
                    let mut w =
                        WriteRequest::new(WriteMode::Append, "`c`.`db`.`t`", written_schema());
                    w.options = BTreeMap::from([("mergeSchema".to_owned(), "true".to_owned())]);
                    w.write_id = Some("0b7f3a6e-5c1d-4e2a-9f8b-1a2b3c4d5e6f".to_owned());
                    w
                }),
            },
        ),
        (
            "table_write_ingest_mark",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: table_scan().scan,
                request: TableWriteRequest::Write({
                    let mut w =
                        WriteRequest::new(WriteMode::Append, "`c`.`db`.`t`", written_schema());
                    w.options = BTreeMap::from([(
                        krishiv_exec::planner::INGEST_MARK_OPTION.to_owned(),
                        "sensor-7:41:99".to_owned(),
                    )]);
                    w.write_id = Some("0b7f3a6e-5c1d-4e2a-9f8b-1a2b3c4d5e6f".to_owned());
                    w
                }),
            },
        ),
        (
            "table_write_by_filter",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: table_scan().scan,
                request: TableWriteRequest::Write(WriteRequest::new(
                    WriteMode::OverwriteByFilter(predicate()),
                    "`t`",
                    written_schema(),
                )),
            },
        ),
        (
            "table_write_row_level",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: table_scan().scan,
                request: TableWriteRequest::RowLevel(RowLevelWrite::new(
                    RowLevelOperation::Delete,
                    "`t`",
                    written_schema(),
                    vec![b"part-0.parquet".to_vec()],
                    Some(predicate()),
                )),
            },
        ),
        (
            "table_write_conflict",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: table_scan().scan,
                request: TableWriteRequest::RowLevel(
                    RowLevelWrite::new(
                        RowLevelOperation::Delete,
                        "`t`",
                        written_schema(),
                        vec![b"part-0.parquet".to_vec()],
                        Some(predicate()),
                    )
                    .with_conflict_filter(Some(predicate()), table_scan().scan.output),
                ),
            },
        ),
        (
            "table_delete_where",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: table_scan().scan,
                request: TableWriteRequest::RowLevel({
                    let mut r = RowLevelWrite::new(
                        RowLevelOperation::Delete,
                        "`c`.`db`.`t`",
                        written_schema(),
                        Vec::new(),
                        Some(predicate()),
                    );
                    r.options.insert(
                        krishiv_exec::planner::DELETE_WHERE_OPTION.to_owned(),
                        "true".to_owned(),
                    );
                    r
                }),
            },
        ),
        (
            "table_write_base_iceberg",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: table_scan().scan,
                request: TableWriteRequest::RowLevel(
                    RowLevelWrite::new(
                        RowLevelOperation::Merge,
                        "`c`.`db`.`t`",
                        written_schema(),
                        vec![b"part-0.parquet".to_vec()],
                        Some(predicate()),
                    )
                    .with_base({
                        let mut base = TableBase::new(BaseVersion::Iceberg {
                            table_uuid: "6c1f1f0e-3a5b-4f2d-9e1c-0a1b2c3d4e5f".to_owned(),
                            ref_name: "main".to_owned(),
                            snapshot_id: Some(-4_242_424_242),
                        });
                        base.schema_id = Some(3);
                        base.spec_id = Some(1);
                        base.format_version = Some(2);
                        base.isolation = Some(Isolation::Snapshot);
                        base
                    })
                    .with_read(Some(ReadContext::new(
                        Some(predicate()),
                        ReadFiles::Exact(vec![
                            "s3://b/t/data/part-0.parquet".to_owned(),
                            "s3://b/t/data/part-1.parquet".to_owned(),
                        ]),
                    ))),
                ),
            },
        ),
        (
            "table_write_base_delta",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: table_scan().scan,
                request: TableWriteRequest::Write(
                    WriteRequest::new(WriteMode::Truncate, "`t`", written_schema())
                        .with_base({
                            let mut base = TableBase::new(BaseVersion::Delta { version: 17 });
                            base.metadata_id = Some("a1b2c3".to_owned());
                            base
                        })
                        .with_read(Some(ReadContext::new(None, ReadFiles::Unknown))),
                ),
            },
        ),
        (
            "connector_scan",
            PhysNode::Scan(connector_scan(connector_source(connector_options()))),
        ),
        (
            "connector_scan_declared",
            PhysNode::Scan(connector_scan(
                connector_source(BTreeMap::new())
                    .with_schema(connector_schema())
                    .with_connector_snapshot(Some(u64::MAX)),
            )),
        ),
        (
            "connector_write",
            connector_write(connector_source(connector_options())),
        ),
        (
            "identity_iceberg_branch",
            PhysNode::Scan(identified_scan(iceberg_identity(Some("main")), Some(42))),
        ),
        (
            "identity_iceberg_snapshot",
            PhysNode::Scan(identified_scan(
                iceberg_identity(None),
                Some(-4_242_424_242),
            )),
        ),
        (
            "identity_iceberg_no_snapshot",
            PhysNode::Scan(identified_scan(iceberg_identity(Some("main")), None)),
        ),
        (
            "identity_iceberg_no_uuid",
            PhysNode::Scan(identified_scan(
                TableIdentity::new(
                    TableFormatIdentity::Iceberg {
                        table_uuid: None,
                        ref_name: Some("audit".to_owned()),
                        metadata_file: OptionValue::Plain(
                            "/w/db/t/metadata/v1.metadata.json".to_owned(),
                        ),
                    },
                    TableStorage::Node,
                ),
                Some(42),
            )),
        ),
        (
            "identity_delta",
            PhysNode::Scan(identified_scan(
                delta_identity(TableStorage::Node),
                Some(17),
            )),
        ),
        (
            "identity_vended",
            PhysNode::Scan(identified_scan(
                delta_identity(TableStorage::Vended),
                Some(17),
            )),
        ),
        (
            "identity_merge",
            PhysNode::TableWrite {
                input: Box::new(PhysNode::Scan(identified_scan(
                    delta_identity(TableStorage::Node),
                    Some(17),
                ))),
                table: identified_scan(iceberg_identity(Some("main")), Some(42)).scan,
                request: TableWriteRequest::RowLevel(
                    RowLevelWrite::new(
                        RowLevelOperation::Merge,
                        "`c`.`db`.`t`",
                        written_schema(),
                        vec![b"part-0.parquet".to_vec()],
                        None,
                    )
                    .with_base(TableBase::new(BaseVersion::Iceberg {
                        table_uuid: ICEBERG_UUID.to_owned(),
                        ref_name: "main".to_owned(),
                        snapshot_id: Some(42),
                    })),
                ),
            },
        ),
        (
            "sample",
            PhysNode::Sample {
                input: boxed(scan()),
                lower: 0.0,
                upper: 0.1,
                seed: 7,
            },
        ),
        (
            "tail",
            PhysNode::Tail {
                input: boxed(scan()),
                limit: 5,
            },
        ),
        (
            "ivm_delta_scan",
            PhysNode::StreamDeltaScan(Box::new(StreamDeltaScanPlan {
                scan: table_scan(),
                from: Some(TableVersion(3)),
                to: Some(TableVersion(7)),
            })),
        ),
        (
            "ivm_delta_scan_whole_table",
            PhysNode::StreamDeltaScan(Box::new(StreamDeltaScanPlan {
                scan: file_scan(),
                from: None,
                to: None,
            })),
        ),
        (
            "stream_source_format",
            PhysNode::StreamSource(StreamSourcePlan {
                source: ReadSource::files(
                    "rate-micro-batch".to_owned(),
                    Vec::new(),
                    BTreeMap::from([(
                        "rowsPerBatch".to_owned(),
                        OptionValue::Plain("10".to_owned()),
                    )]),
                ),
                output: scan_columns(),
            }),
        ),
        (
            "stream_source_table",
            PhysNode::StreamSource(StreamSourcePlan {
                source: table_scan().scan.source,
                output: scan_columns(),
            }),
        ),
        ("ivm_delta_join", PhysNode::StreamDeltaJoin(delta_join())),
        (
            "ivm_match_join",
            PhysNode::StreamMatchJoin(match_join(JoinType::FullOuter)),
        ),
        ("ivm_as_of_join", PhysNode::StreamAsOfJoin(as_of_join())),
        ("ivm_delta_loop", PhysNode::StreamDeltaLoop(delta_loop())),
        ("stream_dedup_window", PhysNode::StreamDedup(stream_dedup())),
        (
            "stream_dedup_within",
            PhysNode::StreamDedup(stream_dedup_within()),
        ),
        (
            "stream_dedup_unbounded",
            PhysNode::StreamDedup(stream_dedup_unbounded()),
        ),
        ("stream_limit", PhysNode::StreamLimit(stream_limit())),
        (
            "stream_watermark",
            PhysNode::StreamWatermark(stream_watermark()),
        ),
        ("stream_topn_changes", PhysNode::StreamTopN(stream_topn())),
        (
            "stream_topn_append",
            PhysNode::StreamTopN(stream_topn_append()),
        ),
        (
            "stream_topn_global",
            PhysNode::StreamTopN(stream_topn_global()),
        ),
        (
            "stream_window_changes",
            PhysNode::StreamWindow(stream_window()),
        ),
        (
            "stream_window_append",
            PhysNode::StreamWindow(stream_window_append()),
        ),
        (
            "stream_join_time",
            PhysNode::StreamSymmetricJoin(Box::new(stream_join())),
        ),
        (
            "stream_join_window",
            PhysNode::StreamSymmetricJoin(Box::new(stream_join_window())),
        ),
        (
            "stream_join_unbounded",
            PhysNode::StreamSymmetricJoin(Box::new(stream_join_unbounded(
                StreamJoinType::LeftSemi,
            ))),
        ),
        (
            "ivm_inc_aggregate",
            PhysNode::StreamIncAggregate(stream_aggregate(OperatorId(2))),
        ),
        (
            "stream_aggregate_time",
            PhysNode::StreamIncAggregate(StreamAggregatePlan {
                time: Some(StreamDedupTime {
                    column: 2,
                    window: true,
                }),
                ..stream_aggregate(OperatorId(2))
            }),
        ),
        (
            "ivm_recompute_groups",
            PhysNode::StreamRecomputeGroups(stream_aggregate(OperatorId(3))),
        ),
        (
            "ivm_distinct",
            PhysNode::StreamDistinct(StreamDistinctPlan {
                input: boxed(scan()),
                operator_id: OperatorId(4),
                keys: vec![0, 2],
                args: vec![1],
            }),
        ),
        (
            "window_group_limit",
            PhysNode::Window {
                input: boxed(PhysNode::WindowGroupLimit {
                    input: boxed(PhysNode::Sort {
                        input: boxed(scan()),
                        keys: vec![SortKey::asc(0), SortKey::desc(1)],
                    }),
                    limit: GroupLimitPlan {
                        partition_by: vec![0],
                        order_by: vec![SortKey::desc(1)],
                        function: RankLike::DenseRank,
                        limit: 3,
                    },
                }),
                window: window_ranking(),
            },
        ),
        (
            "aggregate_final",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: Vec::new(),
                    aggregates: vec![AggregateExpr::count_star("n")],
                    distinct: vec![true],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_filter",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    distinct: vec![false, false],
                    aggregates: vec![
                        AggregateExpr {
                            function: AggregateFunction::Count,
                            args: vec![0],
                            input: AggInput::Raw,
                            arg_type: ArrowType::Int32,
                            name: "masked".to_owned(),
                            mask: Some(1),
                            element: None,
                        },
                        AggregateExpr {
                            function: AggregateFunction::Sum,
                            args: vec![0],
                            input: AggInput::Raw,
                            arg_type: ArrowType::Int32,
                            name: "plain".to_owned(),
                            mask: None,
                            element: None,
                        },
                    ],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_collects",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: collect_aggregate_exprs(),
                    distinct: vec![false; 2],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_vectors",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: vector_aggregate_exprs(),
                    distinct: vec![false; 2],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_mode_regr_bit_listagg",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: mode_regr_bit_listagg_exprs(),
                    distinct: vec![false; 17],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_moments",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: moment_aggregate_exprs(),
                    distinct: vec![false; 9],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_product",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: vec![AggregateExpr::new(
                        AggregateFunction::Product,
                        0,
                        ArrowType::Float64,
                        "x",
                    )],
                    distinct: vec![false],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_any_value",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: any_value_exprs(),
                    distinct: vec![false; 2],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_max_min_by",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: max_min_by_exprs(),
                    distinct: vec![false; 2],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_listagg",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: listagg_aggregate_exprs(),
                    distinct: vec![false; 1],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_mode_built",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: mode_built_exprs(),
                    distinct: vec![false; 2],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_percentiles",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: percentile_aggregate_exprs(),
                    distinct: vec![false; 5],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_histogram_numeric",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: vec![AggregateExpr {
                        function: AggregateFunction::HistogramNumeric { nb: 5 },
                        args: vec![0],
                        input: AggInput::Raw,
                        arg_type: ArrowType::Int32,
                        name: "x".to_owned(),
                        mask: None,
                        element: None,
                    }],
                    distinct: vec![false],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_bitmaps",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: bitmap_aggregate_exprs(),
                    distinct: vec![false; 3],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_hll_sketches",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: hll_sketch_aggregate_exprs(),
                    distinct: vec![false; 2],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_theta_sketches",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: theta_sketch_aggregate_exprs(),
                    distinct: vec![false; 3],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_kll_sketches",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    group_by: vec![0],
                    aggregates: kll_sketch_aggregate_exprs(),
                    distinct: vec![false; 6],
                    unsorted_map_keys_from: None,
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_approx_top_k",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    group_by: vec![0],
                    aggregates: approx_top_k_aggregate_exprs(),
                    distinct: vec![false; 4],
                    unsorted_map_keys_from: None,
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_tuple_sketches",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    group_by: vec![0],
                    aggregates: tuple_sketch_aggregate_exprs(),
                    distinct: vec![false; 6],
                    unsorted_map_keys_from: None,
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            "aggregate_count_min_sketch",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    group_by: vec![0],
                    aggregates: vec![AggregateExpr {
                        function: AggregateFunction::CountMinSketch {
                            depth: 3,
                            width: 4,
                            seed: 1,
                        },
                        args: vec![0],
                        input: AggInput::Raw,
                        arg_type: ArrowType::Int32,
                        name: "x".to_owned(),
                        mask: None,
                        element: None,
                    }],
                    distinct: vec![false],
                    unsorted_map_keys_from: None,
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        ("hash_join", PhysNode::HashJoin(join_plan(JoinType::Inner))),
        (
            // A guessed build's fixed Bloom (field 10, ignorable).
            "hash_join_spill_bloom",
            PhysNode::HashJoin({
                let mut j = join_plan(JoinType::Inner);
                for f in &mut j.runtime_filters {
                    f.options.bloom_spill_bytes = Some(320 << 20);
                }
                j
            }),
        ),
        (
            "sort_merge_join",
            PhysNode::SortMergeJoin({
                let j = join_plan(JoinType::Inner);
                SortMergeJoinPlan {
                    probe: j.probe,
                    build: j.build,
                    join_type: j.join_type,
                    probe_keys: j.probe_keys,
                    build_keys: j.build_keys,
                    null_safe: j.null_safe,
                    residual: j.residual,
                    single_match: false,
                    as_of: None,
                }
            }),
        ),
        (
            // A `DISTINCT` aggregate's first phase over a map argument: the argument,
            // grouped after the key, keeps its map entry order.
            "distinct_map_order",
            PhysNode::Aggregate {
                input: boxed(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: Some(1),
                    sorted_key: None,
                    group_by: vec![0, 1],
                    distinct: vec![],
                    aggregates: vec![],
                    output: AggregateOutput::Partial,
                    unique_keys: false,
                },
            },
        ),
        (
            "as_of_join",
            PhysNode::SortMergeJoin({
                let j = join_plan(JoinType::LeftOuter);
                SortMergeJoinPlan {
                    probe: j.probe,
                    build: j.build,
                    join_type: j.join_type,
                    probe_keys: j.probe_keys,
                    build_keys: j.build_keys,
                    null_safe: j.null_safe,
                    residual: j.residual,
                    single_match: false,
                    as_of: Some(krishiv_exec::AsOfMergeSpec {
                        left_column: 0,
                        right_column: 0,
                        direction: krishiv_exec::AsOfMergeDirection::Forward,
                        allow_exact: true,
                        distance: Some(residual()),
                        distance_on_every_pair: false,
                        sort: None,
                        left_cast: None,
                        right_cast: None,
                        local_zone: None,
                    }),
                }
            }),
        ),
        (
            // The Connect form: the distance is checked on every passing pair, so the flag must
            // reach the wire (the proto default is `false`).
            "as_of_join_every_pair",
            PhysNode::SortMergeJoin({
                let j = join_plan(JoinType::Inner);
                SortMergeJoinPlan {
                    probe: j.probe,
                    build: j.build,
                    join_type: j.join_type,
                    probe_keys: j.probe_keys,
                    build_keys: j.build_keys,
                    null_safe: j.null_safe,
                    residual: None,
                    single_match: false,
                    as_of: Some(krishiv_exec::AsOfMergeSpec {
                        left_column: 0,
                        right_column: 0,
                        direction: krishiv_exec::AsOfMergeDirection::Backward,
                        allow_exact: false,
                        distance: Some(residual()),
                        distance_on_every_pair: true,
                        sort: None,
                        left_cast: None,
                        right_cast: None,
                        local_zone: None,
                    }),
                }
            }),
        ),
        (
            // The as-of operands differ from the comparison's coerced columns: the inputs sort by
            // the operands (feature `as_of_join_sort_operands`).
            "as_of_join_sort_operands",
            PhysNode::SortMergeJoin({
                let j = join_plan(JoinType::LeftOuter);
                SortMergeJoinPlan {
                    probe: j.probe,
                    build: j.build,
                    join_type: j.join_type,
                    probe_keys: j.probe_keys,
                    build_keys: j.build_keys,
                    null_safe: j.null_safe,
                    residual: None,
                    single_match: false,
                    as_of: Some(krishiv_exec::AsOfMergeSpec {
                        left_column: 0,
                        right_column: 0,
                        direction: krishiv_exec::AsOfMergeDirection::Backward,
                        allow_exact: true,
                        distance: None,
                        distance_on_every_pair: false,
                        sort: Some(krishiv_exec::AsOfSortColumns {
                            left: 1,
                            right: 1,
                            monotone: false,
                        }),
                        left_cast: None,
                        right_cast: Some(residual()),
                        local_zone: None,
                    }),
                }
            }),
        ),
        (
            // The Connect form on TIMESTAMP values in a zone whose local time runs backwards: the
            // merge checks each match's local time (feature `as_of_join_local_check`).
            "as_of_join_local_check",
            PhysNode::SortMergeJoin({
                let j = join_plan(JoinType::Inner);
                SortMergeJoinPlan {
                    probe: j.probe,
                    build: j.build,
                    join_type: j.join_type,
                    probe_keys: j.probe_keys,
                    build_keys: j.build_keys,
                    null_safe: j.null_safe,
                    residual: None,
                    single_match: false,
                    as_of: Some(krishiv_exec::AsOfMergeSpec {
                        left_column: 0,
                        right_column: 0,
                        direction: krishiv_exec::AsOfMergeDirection::Backward,
                        allow_exact: true,
                        distance: None,
                        distance_on_every_pair: true,
                        sort: None,
                        left_cast: None,
                        right_cast: None,
                        local_zone: Some("America/New_York".to_owned()),
                    }),
                }
            }),
        ),
        (
            // Forward on TIMESTAMP values in a zone whose local time runs backwards: the merge
            // descends through local times (feature `as_of_join_local_descent`).
            "as_of_join_local_descent",
            PhysNode::SortMergeJoin({
                let j = join_plan(JoinType::Inner);
                SortMergeJoinPlan {
                    probe: j.probe,
                    build: j.build,
                    join_type: j.join_type,
                    probe_keys: j.probe_keys,
                    build_keys: j.build_keys,
                    null_safe: j.null_safe,
                    residual: None,
                    single_match: false,
                    as_of: Some(krishiv_exec::AsOfMergeSpec {
                        left_column: 0,
                        right_column: 0,
                        direction: krishiv_exec::AsOfMergeDirection::Forward,
                        allow_exact: true,
                        distance: None,
                        distance_on_every_pair: false,
                        sort: None,
                        left_cast: None,
                        right_cast: None,
                        local_zone: Some("Europe/Berlin".to_owned()),
                    }),
                }
            }),
        ),
        (
            "partial_aggregate",
            PhysNode::HashJoin(HashJoinPlan {
                probe: boxed(partial_aggregate()),
                ..join_plan(JoinType::Inner)
            }),
        ),
        (
            "hash_join_anti",
            PhysNode::HashJoin(HashJoinPlan {
                residual: None,
                runtime_filters: Vec::new(),
                ..join_plan(JoinType::NullAwareAnti)
            }),
        ),
        (
            "hash_join_right_semi",
            PhysNode::HashJoin(HashJoinPlan {
                distribution: JoinDistribution::Partitioned,
                ..join_plan(JoinType::RightSemi)
            }),
        ),
        (
            "hash_join_right_anti",
            PhysNode::HashJoin(HashJoinPlan {
                distribution: JoinDistribution::Partitioned,
                ..join_plan(JoinType::RightAnti)
            }),
        ),
        (
            "hash_join_right_outer",
            PhysNode::HashJoin(HashJoinPlan {
                distribution: JoinDistribution::Partitioned,
                ..join_plan(JoinType::RightOuter)
            }),
        ),
        (
            "hash_join_full_outer",
            PhysNode::HashJoin(HashJoinPlan {
                distribution: JoinDistribution::Partitioned,
                ..join_plan(JoinType::FullOuter)
            }),
        ),
        (
            "hash_join_partitioned",
            PhysNode::HashJoin(HashJoinPlan {
                distribution: JoinDistribution::Partitioned,
                ..join_plan(JoinType::Inner)
            }),
        ),
        (
            "hash_join_existence",
            PhysNode::HashJoin(HashJoinPlan {
                distinct_build: true,
                ..subquery_join(JoinType::Existence)
            }),
        ),
        (
            // The probe is `scan()` (`a`, `s`, attributes 1 and 2, scan 7,
            // runtime filter 3 on `a`): its filter reads both, the
            // projections fused with it rename `s` (as a planned plan
            // would), and the scan hands it the row stage of filter 3.
            "fused_probe",
            PhysNode::HashJoin(HashJoinPlan {
                select: Some(ProbeSelect {
                    filter: Some(ProbeFilter {
                        layout: vec![AttrId(1), AttrId(2)],
                        predicate: predicate(),
                    }),
                    row_stage: Some(ProbeRowStage {
                        scan: ScanId(7),
                        columns: vec![ProbeFilterColumn {
                            id: FilterId(3),
                            column: 0,
                        }],
                    }),
                    columns: Some(vec![
                        ProbeColumn {
                            index: 0,
                            name: "a".to_owned(),
                        },
                        ProbeColumn {
                            index: 1,
                            name: "s2".to_owned(),
                        },
                    ]),
                }),
                ..join_plan(JoinType::Inner)
            }),
        ),
        (
            // A runtime filter marked as Spark's dynamic partition pruning
            // filter (VS-1 note §4 item 2).
            "spark_dpp_filter",
            PhysNode::Scan({
                let mut s = table_scan();
                s.runtime_filters[0].spark_dpp = true;
                s
            }),
        ),
        (
            // A branch: its snapshot under the table's current schema
            // (ADR 0037 §4).
            "pinned_schema",
            PhysNode::Scan({
                let mut s = table_scan();
                s.scan.version = Some(pinned_schema());
                s
            }),
        ),
        (
            "pinned_schema_write",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: {
                    let mut t = table_scan().scan;
                    t.version = Some(pinned_schema());
                    t
                },
                request: TableWriteRequest::Write(WriteRequest::new(
                    WriteMode::Append,
                    "`t`",
                    written_schema(),
                )),
            },
        ),
        (
            "table_write_branch",
            PhysNode::TableWrite {
                input: boxed(scan()),
                table: {
                    let mut t = table_scan().scan;
                    t.source = t
                        .source
                        .with_time_travel(krishiv_plan::TimeTravel::Resolved(
                            krishiv_plan::Canonical::Branch("dev".to_owned()),
                        ));
                    t
                },
                request: TableWriteRequest::Write(WriteRequest::new(
                    WriteMode::Append,
                    "`t`",
                    written_schema(),
                )),
            },
        ),
        (
            // Variant extractions pushed into the scan (design 0.4-VS1 §3):
            // a value field and its 4.3 cast-error companion.
            "variant_scan_request",
            PhysNode::Scan({
                let mut s = table_scan();
                s.scan.variant_requests = vec![krishiv_io::VariantRequest {
                    column: ColumnPath::new("v"),
                    fields: vec![
                        krishiv_io::VariantField {
                            kind: krishiv_io::VariantFieldKind::Value,
                            path: "$.a[1]".to_owned(),
                            data_type: krishiv_types::DataType::Integer,
                            fail_on_error: true,
                            time_zone: "UTC".to_owned(),
                        },
                        krishiv_io::VariantField {
                            kind: krishiv_io::VariantFieldKind::CastErrorFor("0".to_owned()),
                            path: "$.a[1]".to_owned(),
                            data_type: krishiv_types::DataType::String,
                            fail_on_error: false,
                            time_zone: "UTC".to_owned(),
                        },
                    ],
                }];
                s
            }),
        ),
        (
            // A bound from the residual's `a < b` (design P3-0.3.1 D2): the
            // build's column 1, the upper end only.
            "join_filter_bound",
            PhysNode::HashJoin({
                let mut j = join_plan(JoinType::Inner);
                j.runtime_filters.push(JoinFilterPlan {
                    id: FilterId(4),
                    key: 0,
                    options: KeyFilterOptions {
                        max_values: 0,
                        exact_max_values: 0,
                        bloom: false,
                        side: krishiv_io::RangeSide::Upper,
                        ..KeyFilterOptions::default()
                    },
                    column: Some(1),
                });
                j
            }),
        ),
        (
            "hash_join_single_match",
            PhysNode::HashJoin(HashJoinPlan {
                single_match: true,
                ..subquery_join(JoinType::LeftOuter)
            }),
        ),
        (
            "nested_loop_existence",
            PhysNode::NestedLoopJoin(NestedLoopPlan {
                probe_schema: None,
                probe: boxed(scan()),
                build: boxed(PhysNode::OneRow),
                join_type: JoinType::Existence,
                marks: None,
                residual: Some(residual()),
            }),
        ),
        (
            "nested_loop_join",
            PhysNode::NestedLoopJoin(NestedLoopPlan {
                probe_schema: None,
                probe: boxed(scan()),
                build: boxed(PhysNode::OneRow),
                join_type: JoinType::LeftSemi,
                marks: None,
                residual: Some(residual()),
            }),
        ),
        (
            "union",
            PhysNode::Union {
                inputs: vec![scan(), PhysNode::OneRow, PhysNode::Scan(file_scan())],
            },
        ),
        (
            "write_files",
            PhysNode::WriteFiles {
                input: boxed(scan()),
                write: None,
            },
        ),
        (
            "write_files_with_plan",
            PhysNode::WriteFiles {
                input: boxed(scan()),
                write: Some(write_plan()),
            },
        ),
        (
            "write_files_partitioned",
            PhysNode::WriteFiles {
                input: boxed(scan()),
                write: Some(WritePlan {
                    partition_by: vec![1, 0],
                    ..write_plan()
                }),
            },
        ),
        (
            "write_files_column_types",
            PhysNode::WriteFiles {
                input: boxed(scan()),
                write: Some(WritePlan {
                    column_types: BTreeMap::from([(
                        0,
                        krishiv_types::DataType::DayTimeInterval {
                            start: krishiv_types::DayTimeField::Day,
                            end: krishiv_types::DayTimeField::Hour,
                        },
                    )]),
                    ..write_plan()
                }),
            },
        ),
        (
            "write_files_bucketed",
            PhysNode::WriteFiles {
                input: boxed(scan()),
                write: Some(WritePlan {
                    bucket: Some(krishiv_exec::physical::BucketWrite {
                        column: 1,
                        sort_by: vec![0],
                    }),
                    ..write_plan()
                }),
            },
        ),
        (
            "exchange_hash",
            PhysNode::Exchange(ExchangePlan {
                schema: None,
                id: ExchangeId(11),
                input: boxed(scan()),
                // A plan from before the routing hash was named.
                partitioning: Partitioning::Hash {
                    keys: vec![0, 1],
                    scheme: HashScheme::Unpinned,
                },
                filters: Vec::new(),
            }),
        ),
        (
            "exchange_hash_key_group",
            PhysNode::Exchange(ExchangePlan {
                schema: None,
                id: ExchangeId(16),
                input: boxed(scan()),
                partitioning: Partitioning::Hash {
                    keys: vec![1, 0],
                    scheme: HashScheme::KeyGroupV1,
                },
                filters: Vec::new(),
            }),
        ),
        (
            "exchange_hash_key_group_v2",
            PhysNode::Exchange(ExchangePlan {
                schema: None,
                id: ExchangeId(16),
                input: boxed(scan()),
                partitioning: Partitioning::Hash {
                    keys: vec![1, 0],
                    scheme: HashScheme::KeyGroupV2,
                },
                filters: Vec::new(),
            }),
        ),
        (
            "exchange_single",
            PhysNode::Exchange(ExchangePlan {
                schema: None,
                id: ExchangeId(12),
                input: boxed(scan()),
                partitioning: Partitioning::Single,
                filters: Vec::new(),
            }),
        ),
        (
            "exchange_broadcast",
            PhysNode::Exchange(ExchangePlan {
                schema: None,
                id: ExchangeId(13),
                input: boxed(scan()),
                partitioning: Partitioning::Broadcast,
                filters: Vec::new(),
            }),
        ),
        (
            "exchange_round_robin",
            PhysNode::Exchange(ExchangePlan {
                schema: None,
                id: ExchangeId(14),
                input: boxed(scan()),
                partitioning: Partitioning::RoundRobin,
                filters: Vec::new(),
            }),
        ),
        (
            "exchange_range",
            PhysNode::Exchange(ExchangePlan {
                schema: None,
                id: ExchangeId(15),
                input: boxed(scan()),
                partitioning: Partitioning::Range {
                    keys: vec![SortKey::asc(0), SortKey::desc(1)],
                },
                filters: Vec::new(),
            }),
        ),
        (
            "exchange_filters",
            PhysNode::Exchange(ExchangePlan {
                schema: None,
                id: ExchangeId(18),
                input: boxed(scan()),
                partitioning: Partitioning::Single,
                filters: vec![krishiv_exec::physical::ExchangeFilterPlan {
                    id: krishiv_io::FilterId(3),
                    column: 0,
                    key_type: arrow_schema::DataType::Int64,
                    options: krishiv_io::KeyFilterOptions {
                        bloom_bytes: Some(4096),
                        ..krishiv_io::KeyFilterOptions::default()
                    },
                    null_safe: true,
                }],
            }),
        ),
        (
            "exchange_source",
            PhysNode::ExchangeSource {
                id: ExchangeId(17),
                partitioning: Partitioning::Single,
                schema: schema(),
            },
        ),
        (
            "stream_exchange",
            PhysNode::StreamExchange(StreamExchangePlan {
                edge: EdgeId(3),
                input: boxed(scan()),
                keys: vec![1, 0],
                schema: schema(),
            }),
        ),
        (
            "stream_exchange_global",
            PhysNode::StreamExchange(StreamExchangePlan {
                edge: EdgeId(4),
                input: boxed(scan()),
                keys: Vec::new(),
                schema: schema(),
            }),
        ),
        (
            "stream_exchange_nested_key",
            PhysNode::StreamExchange(StreamExchangePlan {
                edge: EdgeId(5),
                input: boxed(scan()),
                keys: vec![0],
                schema: Arc::new(Schema::new(vec![Field::new(
                    "k",
                    ArrowType::Struct(vec![Field::new("x", ArrowType::Int32, true)].into()),
                    true,
                )])),
            }),
        ),
        (
            "stream_exchange_source",
            PhysNode::StreamExchangeSource {
                edge: EdgeId(3),
                keys: vec![1, 0],
                schema: schema(),
            },
        ),
        (
            "nested_loop_split",
            PhysNode::NestedLoopJoin(NestedLoopPlan {
                probe_schema: None,
                probe: boxed(scan()),
                build: boxed(PhysNode::ExchangeSource {
                    id: ExchangeId(19),
                    partitioning: Partitioning::Broadcast,
                    schema: schema(),
                }),
                join_type: JoinType::FullOuter,
                marks: Some(krishiv_exec::physical::MarksId(2)),
                residual: Some(residual()),
            }),
        ),
        (
            "unmatched_build",
            PhysNode::UnmatchedBuild(krishiv_exec::physical::UnmatchedBuildPlan {
                marks: krishiv_exec::physical::MarksId(2),
                join_type: JoinType::RightOuter,
                exchange: ExchangeId(19),
                probe_schema: schema(),
                build_schema: schema(),
            }),
        ),
        (
            "lookup_join_ordered_cached",
            PhysNode::StreamLookupJoin(Box::new(StreamLookupJoinPlan {
                input: boxed(scan()),
                relation: "customers".to_owned(),
                join_type: LookupJoinType::Inner,
                output_mode: LookupOutputMode::Ordered,
                left_keys: vec![0],
                capacity: 100,
                timeout_ms: 2_000,
                max_attempts: 3,
                retry_delay_ms: 50,
                retry_on_miss: true,
                cache: Some(LookupCachePlan {
                    ttl_ms: Some(60_000),
                    max_bytes: 1 << 20,
                    missing_keys: true,
                }),
                source_schema: lookup_schema(),
            })),
        ),
        (
            "lookup_join_left_unordered",
            PhysNode::StreamLookupJoin(Box::new(StreamLookupJoinPlan {
                input: boxed(scan()),
                relation: "rates".to_owned(),
                join_type: LookupJoinType::LeftOuter,
                output_mode: LookupOutputMode::Unordered,
                left_keys: vec![1, 0],
                capacity: 1,
                timeout_ms: 0,
                max_attempts: 1,
                retry_delay_ms: 0,
                retry_on_miss: false,
                cache: Some(LookupCachePlan {
                    ttl_ms: None,
                    max_bytes: 0,
                    missing_keys: false,
                }),
                source_schema: lookup_schema(),
            })),
        ),
        (
            "lookup_join_uncached",
            PhysNode::StreamLookupJoin(Box::new(StreamLookupJoinPlan {
                input: boxed(scan()),
                relation: "rates".to_owned(),
                join_type: LookupJoinType::Inner,
                output_mode: LookupOutputMode::Unordered,
                left_keys: vec![2],
                capacity: 8,
                timeout_ms: 500,
                max_attempts: 2,
                retry_delay_ms: 10,
                retry_on_miss: false,
                cache: None,
                source_schema: lookup_schema(),
            })),
        ),
    ]
}

/// A lookup source's columns, as a lookup join appends them.
pub(crate) fn lookup_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", ArrowType::Int32, false),
        Field::new("name", ArrowType::Utf8, true),
    ]))
}

/// A plan of `root`, with a two-level explain tree and a warning.
pub(crate) fn plan_of(root: PhysNode) -> PhysicalPlan {
    plan_of_env(root, env())
}

/// [`plan_of`] with `env`: the golden for the
/// `legacy_statistical_aggregate` feature sets the flag the wire now
/// carries.
pub(crate) fn plan_of_env(root: PhysNode, env: ExprEnv) -> PhysicalPlan {
    let explain = ExplainNode::new(
        "Root",
        "details",
        vec![
            ExplainNode::leaf("Left", "l"),
            ExplainNode::new("Right", "", vec![ExplainNode::leaf("Leaf", "x")]),
        ],
    );
    PhysicalPlan::new(root, schema(), explain, env).with_warnings(vec!["a hint was ignored".into()])
}

/// Every kind of expression and literal, in one projection.
pub(crate) fn expressions() -> PhysNode {
    let decimal = DecimalType::try_new(38, 10).unwrap();
    let literals = vec![
        Literal::Null(None),
        Literal::Null(Some(DataType::Decimal(decimal))),
        Literal::Boolean(true),
        Literal::Byte(i8::MIN),
        Literal::Short(i16::MAX),
        Literal::Integer(i32::MIN),
        Literal::Long(i64::MAX),
        Literal::Float(-0.0),
        Literal::Float(f32::NAN),
        Literal::Double(f64::INFINITY),
        Literal::Decimal {
            unscaled: -(10_i128.pow(38) - 1),
            data_type: decimal,
        },
        Literal::String("héllo \u{1F600}".to_owned()),
        Literal::Binary(vec![0, 255, 7]),
        Literal::Date(-719_162),
        Literal::Timestamp(1_760_000_000_000_000),
        Literal::TimestampNtz(-1),
        Literal::YearMonthInterval {
            months: -14,
            start: YearMonthField::Year,
            end: YearMonthField::Month,
        },
        Literal::DayTimeInterval {
            micros: 93_784_000_000,
            start: DayTimeField::Day,
            end: DayTimeField::Second,
        },
    ];
    let mut items: Vec<ProjectItemPlan> = literals
        .into_iter()
        .enumerate()
        .map(|(i, l)| ProjectItemPlan::Expr {
            name: format!("l{i}"),
            expr: lit(l),
        })
        .collect();
    let a = col(1, "a", DataType::Integer);
    let origin = Origin::sql(SourceId(3), Span::new(5, 9)).with_plan_id(PlanId(-4));
    let cast = |mode| {
        Arc::new(Expr::new(ExprNode::Cast {
            expr: Arc::clone(&a),
            to: DataType::Long,
            mode,
        }))
    };
    let registry = Arc::new(
        Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Registry {
                    name: "sum".to_owned(),
                    id: 17,
                },
                kind: FunctionKind::Aggregate,
                args: vec![Arc::clone(&a)],
                distinct: true,
                filter: Some(predicate()),
                within_group: Vec::new(),
                data_type: DataType::Long,
                nullable: false,
                deterministic: false,
            },
        )))
        .with_origin(origin),
    );
    let exprs = vec![
        cast(CastMode::Legacy),
        cast(CastMode::Ansi),
        cast(CastMode::Try),
        registry,
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::OuterColumn(
            column(9, "outer", DataType::Date, false),
        )))),
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
            expr: Arc::clone(&a),
            output: column(10, "aliased", DataType::Timestamp, true),
        }))),
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Builtin(Builtin::Concat),
                kind: FunctionKind::Window,
                args: Vec::new(),
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::TimestampNtz,
                nullable: true,
                deterministic: true,
            },
        )))),
    ];
    items.extend(
        exprs
            .into_iter()
            .enumerate()
            .map(|(i, expr)| ProjectItemPlan::Expr {
                name: format!("e{i}"),
                expr,
            }),
    );
    PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items,
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// A call of a session-registered native Rust UDF (`rust_udf`): the plan
/// references it by name and version only.
pub(crate) fn udf_call() -> PhysNode {
    PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![ProjectItemPlan::Expr {
            name: "u".to_owned(),
            expr: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
                ResolvedFunction {
                    within_group: Vec::new(),
                    id: FunctionId::Udf {
                        name: "my_udf".to_owned(),
                        version: 7,
                    },
                    kind: FunctionKind::Scalar,
                    args: vec![
                        col(1, "a", DataType::Integer),
                        lit(Literal::String("x".to_owned())),
                    ],
                    distinct: false,
                    filter: None,
                    data_type: DataType::String,
                    nullable: true,
                    deterministic: true,
                },
            )))),
        }],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// `Dataset.observe` (`observe`): a scan whose rows pass through a
/// `CollectMetrics` whose measure is `Project(Aggregate(OneRow))`.
pub(crate) fn collect_metrics() -> PhysNode {
    let aggregates = vec![aggregate_exprs().remove(0)];
    PhysNode::CollectMetrics {
        input: boxed(scan()),
        name: "obs".to_owned(),
        instance: 1,
        limit: Some(5),
        measure: boxed(PhysNode::Project {
            input: boxed(PhysNode::Aggregate {
                input: boxed(PhysNode::OneRow),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: Vec::new(),
                    distinct: vec![false],
                    aggregates,
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            }),
            layout: vec![AttrId(9)],
            items: vec![ProjectItemPlan::Column {
                index: 0,
                name: Some("n".to_owned()),
            }],
            nullable: None,
            subqueries: Vec::new(),
        }),
    }
}

/// A Python UDF call (`python_udf`): a `PythonEval` appending the call's
/// column, read by the projection above it. The call references the UDF by
/// name and registration version only.
pub(crate) fn python_eval() -> PhysNode {
    python_call(vec![col(1, "a", DataType::Integer)], Vec::new())
}

/// A WebAssembly UDF call (`wasm_udf`), in the same node as a Python one: by
/// name, registration version and content digest.
pub(crate) fn wasm_eval() -> PhysNode {
    udf_eval(
        FunctionId::WasmUdf {
            name: "wasm_udf".to_owned(),
            version: 2,
            digest: std::array::from_fn(|i| u8::try_from(i).unwrap_or(0)),
        },
        vec![col(1, "a", DataType::Integer)],
    )
}

/// The same with a second argument, passed by name (`py_udf(a, y => a)`).
pub(crate) fn python_eval_named() -> PhysNode {
    python_call(
        vec![
            col(1, "a", DataType::Integer),
            col(1, "a", DataType::Integer),
        ],
        vec![None, Some("y".to_owned())],
    )
}

fn python_call(args: Vec<Arc<Expr>>, arg_names: Vec<Option<String>>) -> PhysNode {
    udf_eval(
        FunctionId::PythonUdf {
            name: "py_udf".to_owned(),
            version: 3,
            eval_type: krishiv_plan::PythonEvalType::ScalarPandas,
            thread_safe: false,
            arg_names,
        },
        args,
    )
}

fn udf_eval(id: FunctionId, args: Vec<Arc<Expr>>) -> PhysNode {
    let call = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            within_group: Vec::new(),
            id,
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            data_type: DataType::Long,
            nullable: true,
            deterministic: false,
        },
    ))));
    PhysNode::Project {
        input: boxed(PhysNode::PythonEval {
            input: boxed(scan()),
            layout: vec![AttrId(1), AttrId(2)],
            calls: vec![krishiv_exec::physical::PythonCallPlan {
                call,
                output: AttrId(9),
            }],
        }),
        layout: vec![AttrId(1), AttrId(2), AttrId(9)],
        items: vec![ProjectItemPlan::Expr {
            name: "p".to_owned(),
            expr: col(9, "pythonUDF0", DataType::Long),
        }],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// A Python UDF reference of a relation node (`python_udf_relations`).
fn python_udf_ref(eval_type: krishiv_plan::PythonEvalType) -> krishiv_plan::PythonUdfRef {
    krishiv_plan::PythonUdfRef {
        name: "py_rel".to_owned(),
        version: 4,
        eval_type,
        thread_safe: true,
        deterministic: true,
    }
}

/// A relation node's UDF: frames of columns 0 and 1 per side, a declared
/// `n BIGINT, tags ARRAY<STRING>` result.
fn python_relation(
    eval_type: krishiv_plan::PythonEvalType,
    sides: usize,
) -> krishiv_exec::physical::PythonRelationPlan {
    use krishiv_exec::physical::{PythonFrameSide, PythonOutputColumn, PythonRelationPlan};
    PythonRelationPlan {
        udf: python_udf_ref(eval_type),
        sides: (0..sides)
            .map(|s| PythonFrameSide {
                columns: vec![2 * s, 2 * s + 1],
                names: vec!["a".to_owned(), "b".to_owned()],
                types: vec![DataType::Integer, DataType::Long],
            })
            .collect(),
        output: vec![
            PythonOutputColumn {
                name: "n".to_owned(),
                data_type: DataType::Long,
                nullable: false,
            },
            PythonOutputColumn {
                name: "tags".to_owned(),
                data_type: DataType::Array(
                    krishiv_types::ArrayType::new(DataType::String, true).into(),
                ),
                nullable: true,
            },
        ],
    }
}

/// The Python UDF relation nodes (`python_udf_relations`, design P3-T085
/// §3.1), each over a scan.
pub(crate) fn python_relations() -> Vec<(&'static str, PhysNode)> {
    use krishiv_plan::PythonEvalType as T;
    let call = |eval_type: T| {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                within_group: Vec::new(),
                id: python_udf_ref(eval_type).function_id(),
                kind: FunctionKind::Aggregate,
                args: vec![col(2, "b", DataType::Long)],
                distinct: false,
                filter: None,
                data_type: DataType::Double,
                nullable: true,
                deterministic: true,
            },
        ))))
    };
    vec![
        (
            "python_map",
            PhysNode::PythonMap {
                input: boxed(scan()),
                udf: python_relation(T::MapArrowIter, 1),
            },
        ),
        (
            "python_udtf",
            PhysNode::PythonUdtf {
                input: boxed(scan()),
                udf: python_relation(T::TableUdf, 1),
                call: krishiv_exec::physical::PythonUdtfPlan {
                    arg_names: vec![None, Some("n".to_owned())],
                    table: Some(krishiv_exec::physical::PythonUdtfTable {
                        position: 0,
                        columns: vec![0, 1],
                        names: vec!["a".to_owned(), "partition_by_0".to_owned()],
                        partition_child_indexes: vec![1],
                    }),
                    carried: vec![0],
                    analyzed: Some(b"pickled".to_vec()),
                },
            },
        ),
        (
            "python_group_map",
            PhysNode::PythonGroupMap {
                input: boxed(scan()),
                keys: vec![0],
                udf: python_relation(T::GroupedMapPandasIter, 1),
            },
        ),
        (
            "python_cogroup_map",
            PhysNode::PythonCoGroupMap {
                input: boxed(scan()),
                keys: vec![0],
                side: 1,
                udf: python_relation(T::CogroupedMapPandas, 2),
            },
        ),
        (
            "python_aggregate",
            PhysNode::PythonAggregate {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                keys: vec![0],
                key_values: vec![1],
                calls: vec![
                    krishiv_exec::physical::PythonCallPlan {
                        call: call(T::GroupedAggArrow),
                        output: AttrId(9),
                    },
                    krishiv_exec::physical::PythonCallPlan {
                        call: call(T::GroupedAggPandasIter),
                        output: AttrId(10),
                    },
                ],
                window: None,
            },
        ),
        (
            "python_window",
            PhysNode::PythonAggregate {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                keys: vec![0],
                key_values: Vec::new(),
                calls: vec![
                    krishiv_exec::physical::PythonCallPlan {
                        call: call(T::WindowAggArrow),
                        output: AttrId(9),
                    },
                    krishiv_exec::physical::PythonCallPlan {
                        call: call(T::WindowAggPandas),
                        output: AttrId(10),
                    },
                ],
                window: Some(vec![true, false]),
            },
        ),
        (
            "python_udtf_generate",
            PhysNode::Generate {
                input: boxed(scan()),
                layout: vec![AttrId(1), AttrId(2)],
                kind: krishiv_plan::GeneratorKind::PythonUdtf,
                outer: false,
                arg: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
                    ResolvedFunction {
                        within_group: Vec::new(),
                        id: python_udf_ref(T::ArrowUdtf).function_id(),
                        kind: FunctionKind::Generator,
                        args: vec![col(1, "a", DataType::Integer)],
                        distinct: false,
                        filter: None,
                        data_type: DataType::Long,
                        nullable: true,
                        deterministic: true,
                    },
                )))),
                subqueries: Vec::new(),
            },
        ),
    ]
}

/// Every eval type, each in a `PythonEval` call: the scalar ones need only
/// `python_udf`, every other one `python_udf_relations` too.
pub(crate) fn python_eval_types() -> PhysNode {
    let calls = krishiv_plan::PythonEvalType::ALL
        .iter()
        .enumerate()
        .map(|(i, t)| krishiv_exec::physical::PythonCallPlan {
            call: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
                ResolvedFunction {
                    within_group: Vec::new(),
                    id: python_udf_ref(*t).function_id(),
                    kind: FunctionKind::Scalar,
                    args: vec![col(1, "a", DataType::Integer)],
                    distinct: false,
                    filter: None,
                    data_type: DataType::Long,
                    nullable: true,
                    deterministic: true,
                },
            )))),
            output: AttrId(100 + i as u64),
        })
        .collect();
    PhysNode::PythonEval {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        calls,
    }
}

/// A call of a session-registered native Rust aggregate UDF
/// (`rust_udaf`): by name and version, with the argument and state
/// columns the planner fixed, in a final aggregate and the merge of its
/// states (a filtered raw call, then the same call over its states).
pub(crate) fn udaf_call() -> PhysNode {
    udaf_call_typed(vec![DataType::Integer])
}

/// [`udaf_call`] with these Spark argument types (one argument column).
pub(crate) fn udaf_call_typed(arg_types: Vec<DataType>) -> PhysNode {
    let call = UdafCall {
        name: "my_udaf".to_owned(),
        version: 3,
        args: vec![Field::new("arg0", ArrowType::Int32, true)],
        arg_types,
        result: DataType::Integer,
        nullable: false,
        state: vec![Field::new("count", ArrowType::Int64, false)],
    };
    let raw = AggregateExpr {
        function: AggregateFunction::Udf(Box::new(call)),
        args: vec![1],
        input: AggInput::Raw,
        arg_type: ArrowType::Null,
        name: "my_udaf(a)".to_owned(),
        mask: Some(2),
        element: None,
    };
    let merged = raw.merging(1);
    PhysNode::Aggregate {
        input: boxed(PhysNode::Aggregate {
            input: boxed(scan()),
            aggregate: AggregatePlan {
                unsorted_map_keys_from: None,
                group_by: vec![0],
                distinct: vec![false],
                aggregates: vec![raw],
                output: AggregateOutput::Partial,
                unique_keys: false,
                sorted_key: None,
            },
        }),
        aggregate: AggregatePlan {
            unsorted_map_keys_from: None,
            group_by: vec![0],
            distinct: vec![false],
            aggregates: vec![merged],
            output: AggregateOutput::Final,
            unique_keys: false,
            sorted_key: None,
        },
    }
}

/// An expression pinned to an ANSI mode: the body of a SQL function created under the other
/// mode (`ResolvedExpr::EvalMode`, T184).
pub(crate) fn captured_eval_mode() -> PhysNode {
    let pinned = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::EvalMode {
        ansi: false,
        expr: call(
            Builtin::Divide,
            vec![lit(Literal::Integer(1)), col(1, "id", DataType::Integer)],
            DataType::Double,
        ),
        data_type: DataType::Double,
        nullable: true,
    })));
    PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![ProjectItemPlan::Expr {
            name: "inverse".to_owned(),
            expr: pinned,
        }],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// A merged partial aggregate (`unique_keys`) and a projection finalising
/// its `sum` state per row (`ResolvedExpr::FinalizeState`, design F-C2b).
pub(crate) fn finalize_state() -> PhysNode {
    let merged = PhysNode::Aggregate {
        input: boxed(scan()),
        aggregate: AggregatePlan {
            group_by: vec![0],
            aggregates: vec![AggregateExpr::new(
                AggregateFunction::Sum,
                1,
                ArrowType::Int64,
                "s",
            )],
            distinct: vec![false],
            output: AggregateOutput::Partial,
            unique_keys: true,
            unsorted_map_keys_from: None,
            sorted_key: None,
        },
    };
    let sum = ResolvedFunction {
        // The codec passes ids through; this is not the registry's.
        id: FunctionId::Registry {
            name: "sum".to_owned(),
            id: 0,
        },
        kind: FunctionKind::Aggregate,
        args: Vec::new(),
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type: DataType::Long,
        nullable: true,
        deterministic: true,
    };
    let finalized = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::FinalizeState {
        function: Box::new(sum),
        columns: vec![col(20, "s", DataType::Long)],
        raw_type: DataType::Long,
    })));
    PhysNode::Project {
        input: boxed(merged),
        layout: vec![AttrId(1), AttrId(20)],
        items: vec![
            ProjectItemPlan::Column {
                index: 0,
                name: None,
            },
            ProjectItemPlan::Expr {
                name: "sum".to_owned(),
                expr: finalized,
            },
        ],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// Lambda expressions and variables: a `transform` over an array column
/// (`transform(xs, x -> x * 2)`). The array type needs `nested_types` too.
pub(crate) fn lambda_functions() -> PhysNode {
    let t = |s: &str| parse_data_type(s).unwrap();
    let array = t("array<int>");
    let mut scan = scan();
    if let PhysNode::Scan(s) = &mut scan {
        s.scan.output.push(column(3, "xs", array.clone(), true));
    }
    let xs = col(3, "xs", array.clone());
    let var = || {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::LambdaVar(
            column(11, "x", DataType::Integer, true),
        ))))
    };
    let doubled = call(
        Builtin::Multiply,
        vec![var(), lit(Literal::Integer(2))],
        DataType::Integer,
    );
    let transform = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            // The codec passes ids through; this is not the registry's.
            id: FunctionId::Registry {
                name: "transform".to_owned(),
                id: 0,
            },
            kind: FunctionKind::Scalar,
            args: vec![
                xs,
                Arc::new(Expr::new(ExprNode::Lambda {
                    params: vec![column(11, "x", DataType::Integer, true)],
                    body: doubled,
                })),
            ],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: array,
            nullable: true,
            deterministic: true,
        },
    ))));
    PhysNode::Project {
        input: boxed(scan),
        layout: vec![AttrId(1), AttrId(2), AttrId(3)],
        items: vec![ProjectItemPlan::Expr {
            name: "doubled".to_owned(),
            expr: transform,
        }],
        nullable: None,
        subqueries: Vec::new(),
    }
}
/// Array, map and struct types (depth 4, nullability, a comment) in a
/// scan column, a cast, a typed NULL, a function and an alias.
pub(crate) fn nested_types() -> PhysNode {
    let t = |s: &str| parse_data_type(s).unwrap();
    let deep = t("array<struct<a:int not null comment 'c',b:map<string,array<double>>>>");
    let map = t("map<string,struct<a:array<map<int,struct<b:timestamp_ntz>>>>>");
    let mut scan = scan();
    if let PhysNode::Scan(s) = &mut scan {
        s.scan.output.push(column(3, "n", deep.clone(), true));
    }
    let n = col(3, "n", deep.clone());
    let items = vec![
        ProjectItemPlan::Expr {
            name: "cast".to_owned(),
            expr: Arc::new(Expr::new(ExprNode::Cast {
                expr: Arc::clone(&n),
                to: t("array<struct<a:bigint,b:map<string,array<double>>>>"),
                mode: CastMode::Ansi,
            })),
        },
        ProjectItemPlan::Expr {
            name: "null".to_owned(),
            expr: lit(Literal::Null(Some(map))),
        },
        ProjectItemPlan::Expr {
            name: "f".to_owned(),
            expr: call(Builtin::Concat, vec![Arc::clone(&n)], deep),
        },
        ProjectItemPlan::Expr {
            name: "alias".to_owned(),
            expr: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
                expr: n,
                output: column(11, "alias", t("struct<>"), true),
            }))),
        },
    ];
    PhysNode::Project {
        input: boxed(scan),
        layout: vec![AttrId(1), AttrId(2), AttrId(3)],
        items,
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// The named plans the inventory test, the error tests and the golden
/// files share.
pub(crate) fn cases() -> Vec<(String, PhysicalPlan)> {
    let mut out: Vec<(String, PhysicalPlan)> = nodes()
        .into_iter()
        .map(|(name, node)| (name.to_owned(), plan_of(node)))
        .collect();
    out.push(("expressions".to_owned(), plan_of(expressions())));
    out.push(("rust_udf".to_owned(), plan_of(udf_call())));
    out.push(("python_udf".to_owned(), plan_of(python_eval())));
    out.push(("wasm_udf".to_owned(), plan_of(wasm_eval())));
    out.push((
        "python_udf_named_args".to_owned(),
        plan_of(python_eval_named()),
    ));
    out.push(("observe".to_owned(), plan_of(collect_metrics())));
    out.extend(
        python_relations()
            .into_iter()
            .map(|(name, node)| (name.to_owned(), plan_of(node))),
    );
    out.push(("python_eval_types".to_owned(), plan_of(python_eval_types())));
    out.push(("rust_udaf".to_owned(), plan_of(udaf_call())));
    // The expression environment flag the `legacy_statistical_aggregate`
    // feature is about: the same root as `one_row`, under a session with
    // `spark.sql.legacy.statisticalAggregate` set. With no moment aggregate
    // in the plan it lists no feature, so readers without it keep reading
    // the plan; the flag itself still travels on the wire.
    let mut legacy = env();
    legacy.legacy_statistical_aggregate = true;
    out.push((
        "one_row_legacy_statistical_aggregate".to_owned(),
        plan_of_env(PhysNode::OneRow, legacy.clone()),
    ));
    out.push((
        "aggregate_moments_legacy_statistical".to_owned(),
        plan_of_env(
            PhysNode::Aggregate {
                input: Box::new(scan()),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: Vec::new(),
                    aggregates: vec![AggregateExpr::new(
                        AggregateFunction::StddevSamp,
                        0,
                        ArrowType::Float64,
                        "s",
                    )],
                    distinct: vec![false],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
            legacy,
        ),
    ));
    out.push(("nested_types".to_owned(), plan_of(nested_types())));
    out.push((
        "captured_eval_mode".to_owned(),
        plan_of(captured_eval_mode()),
    ));
    out.push(("finalize_state".to_owned(), plan_of(finalize_state())));
    out.push(("lambda_functions".to_owned(), plan_of(lambda_functions())));
    out.push(("struct_field".to_owned(), plan_of(struct_field())));
    out.push(("map_key_dedup_policy".to_owned(), map_key_dedup_policy()));
    out.push((
        "legacy_charset_switches".to_owned(),
        legacy_charset_switches(),
    ));
    out.push(("legacy_time_parser".to_owned(), legacy_time_parser()));
    out.push((
        "legacy_time_parser_files".to_owned(),
        legacy_time_parser_files(),
    ));
    out.push(("binary_output_style".to_owned(), binary_output_style()));
    out.push(("no_second_offsets".to_owned(), no_second_offsets()));
    out.push(("second_offsets".to_owned(), plan_of(second_offsets())));
    out.push((
        "exception_time_parser".to_owned(),
        plan_of_env(
            exception_time_parser(),
            ExprEnv {
                exception_time_parser: true,
                ..env()
            },
        ),
    ));
    out.push((
        "exception_time_parser_unused".to_owned(),
        exception_time_parser_unused(),
    ));
    out.push(("spark_version".to_owned(), spark_version()));
    out.push(("session_zone_name".to_owned(), session_zone_name()));
    out.push(("shared_subplan".to_owned(), shared_subplan()));
    out.extend(
        typed()
            .into_iter()
            .map(|(name, node)| (name.to_owned(), plan_of(node))),
    );
    out.push(("collated_output".to_owned(), collated_output()));
    out.push((
        "collated_exchange_source".to_owned(),
        collated_exchange_source(),
    ));
    out
}

/// A collated string type of `name`.
pub(crate) fn collated(name: &str) -> DataType {
    DataType::collated_string(Collation::parse(name).unwrap())
}

/// A plan whose output schema alone names a collated string: its carrier is
/// `Utf8View`, and only the field's `krishiv.spark_type` tag (at any depth)
/// says the collation.
pub(crate) fn collated_output() -> PhysicalPlan {
    let nested = parse_data_type("array<string collate UNICODE_CI>").unwrap();
    let schema = Schema::new(vec![
        Field::new("id", ArrowType::Int64, false),
        nested.to_arrow_field("names", true),
    ]);
    PhysicalPlan::new(
        scan(),
        Arc::new(schema),
        ExplainNode::leaf("Root", ""),
        env(),
    )
}

/// A reduce fragment whose only collated type is in the schema of the
/// exchange it reads: a sort by column index above it names no type.
pub(crate) fn collated_exchange_source() -> PhysicalPlan {
    let names = collated("UNICODE_CI");
    let schema = Schema::new(vec![
        Field::new("id", ArrowType::Int64, false),
        names.to_arrow_field("name", true),
    ]);
    plan_of(PhysNode::Sort {
        input: boxed(PhysNode::ExchangeSource {
            id: ExchangeId(18),
            partitioning: Partitioning::Single,
            schema: Arc::new(schema),
        }),
        keys: vec![SortKey::asc(1)],
    })
}

/// A plan whose environment sets the map-key dedup policy to `LAST_WIN`.
fn map_key_dedup_policy() -> PhysicalPlan {
    let env = ExprEnv {
        map_key_dedup_last_win: true,
        ..env()
    };
    let explain = ExplainNode::new("Root", "details", vec![]);
    PhysicalPlan::new(PhysNode::OneRow, schema(), explain, env)
}

/// A plan whose environment turns on both legacy charset switches.
fn legacy_charset_switches() -> PhysicalPlan {
    let env = ExprEnv {
        legacy_java_charsets: true,
        legacy_coding_error_action: true,
        legacy_time_parser: false,
        exception_time_parser: false,
        no_second_offsets: false,
        binary_output_style: None,
        spark_version: None,
        ..env()
    };
    let explain = ExplainNode::new("Root", "details", vec![]);
    PhysicalPlan::new(PhysNode::OneRow, schema(), explain, env)
}

/// A plan whose environment selects the legacy time parser.
fn legacy_time_parser() -> PhysicalPlan {
    let env = ExprEnv {
        legacy_time_parser: true,
        exception_time_parser: false,
        binary_output_style: None,
        spark_version: None,
        ..env()
    };
    let explain = ExplainNode::new("Root", "details", vec![]);
    PhysicalPlan::new(PhysNode::OneRow, schema(), explain, env)
}

/// A scan of JSON files under `timeParserPolicy = LEGACY`: the policy travels as a scan option a
/// reader without `legacy_time_parser_files` ignores.
fn legacy_time_parser_files() -> PhysicalPlan {
    let mut scan = file_scan();
    scan.scan.source =
        krishiv_plan::ReadSource::files("json".to_owned(), Vec::new(), Default::default());
    plan_of_env(
        PhysNode::Scan(scan),
        ExprEnv {
            legacy_time_parser: true,
            ..env()
        },
    )
}

/// A `to_json` call under the Spark 4 default, which keeps an offset's seconds in the default
/// write pattern (`second_offsets`).
pub(crate) fn second_offsets() -> PhysNode {
    let to_json = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            // The codec passes ids through; this is not the registry's.
            id: FunctionId::Registry {
                name: "to_json".to_owned(),
                id: 0,
            },
            kind: FunctionKind::Scalar,
            args: vec![col(1, "a", DataType::Long)],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::String,
            nullable: true,
            deterministic: true,
        },
    ))));
    PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![ProjectItemPlan::Expr {
            name: "json".to_owned(),
            expr: to_json,
        }],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// A `from_json` call: under `timeParserPolicy = EXCEPTION` it lists `exception_time_parser`.
pub(crate) fn exception_time_parser() -> PhysNode {
    let from_json = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            // The codec passes ids through; this is not the registry's.
            id: FunctionId::Registry {
                name: "from_json".to_owned(),
                id: 0,
            },
            kind: FunctionKind::Scalar,
            args: vec![col(1, "a", DataType::Long)],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::Date,
            nullable: true,
            deterministic: true,
        },
    ))));
    PhysNode::Project {
        // A Parquet scan lists no feature: the call alone does.
        input: boxed(PhysNode::Scan(file_scan())),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![ProjectItemPlan::Expr {
            name: "d".to_owned(),
            expr: from_json,
        }],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// A plan under `timeParserPolicy = EXCEPTION` that calls none of the functions it changes, so it
/// lists no feature (the flag still round-trips).
fn exception_time_parser_unused() -> PhysicalPlan {
    let env = ExprEnv {
        exception_time_parser: true,
        ..env()
    };
    let explain = ExplainNode::new("Root", "details", vec![]);
    PhysicalPlan::new(PhysNode::OneRow, schema(), explain, env)
}

/// A plan whose environment drops an offset's seconds from the default write pattern. It calls
/// none of the functions the setting changes, so it lists no feature.
fn no_second_offsets() -> PhysicalPlan {
    let env = ExprEnv {
        no_second_offsets: true,
        ..env()
    };
    let explain = ExplainNode::new("Root", "details", vec![]);
    PhysicalPlan::new(PhysNode::OneRow, schema(), explain, env)
}

/// A plan whose environment prints binary values as hex digits.
fn binary_output_style() -> PhysicalPlan {
    let env = ExprEnv {
        binary_output_style: Some(Arc::from("HEX")),
        spark_version: None,
        ..env()
    };
    let explain = ExplainNode::new("Root", "details", vec![]);
    PhysicalPlan::new(PhysNode::OneRow, schema(), explain, env)
}

/// A plan whose environment reproduces Spark 4.3 (`spark_version` set; absent is 4.2).
fn spark_version() -> PhysicalPlan {
    let env = ExprEnv {
        spark_version: Some(Arc::from("4.3")),
        ..env()
    };
    let explain = ExplainNode::new("Root", "details", vec![]);
    PhysicalPlan::new(PhysNode::OneRow, schema(), explain, env)
}

/// A plan whose session zone name is not what its offset renders.
fn session_zone_name() -> PhysicalPlan {
    let env = ExprEnv {
        zone: Some(0),
        zone_name: Some(Arc::from("GMT")),
        ..env()
    };
    let explain = ExplainNode::new("Root", "details", vec![]);
    PhysicalPlan::new(PhysNode::OneRow, schema(), explain, env)
}

/// Two shared plans, the second reading the first, read by a union.
pub(crate) fn shared_subplan() -> PhysicalPlan {
    use krishiv_exec::physical::{SharedId, SharedPlan};

    let read = |id| PhysNode::SharedRead {
        id: SharedId(id),
        layout: scan_columns().iter().map(|c| c.id).collect(),
    };
    plan_of(PhysNode::Union {
        inputs: vec![read(2), read(5)],
    })
    .with_shared(vec![
        SharedPlan {
            id: SharedId(2),
            plan: scan(),
            explain: ExplainNode::leaf("Scan", "t"),
            deterministic: true,
            ordered: false,
        },
        SharedPlan {
            id: SharedId(5),
            plan: PhysNode::Limit {
                input: boxed(read(2)),
                offset: 0,
                limit: 3,
            },
            explain: ExplainNode::new("Limit", "3", vec![ExplainNode::leaf("SharedRead", "#2")]),
            deterministic: false,
            ordered: true,
        },
    ])
    .unwrap()
}

/// A struct field access (`GetStructField`): the `b` of a struct column.
pub(crate) fn struct_field() -> PhysNode {
    let t = |s: &str| parse_data_type(s).unwrap();
    let st = t("struct<a:int,b:string>");
    let mut scan = scan();
    if let PhysNode::Scan(s) = &mut scan {
        s.scan.output.push(column(4, "st", st.clone(), false));
    }
    let base = col(4, "st", st);
    let field = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Field {
        base,
        ordinal: 1,
        name: "b".to_owned(),
        data_type: DataType::String,
        nullable: true,
    })));
    PhysNode::Project {
        input: boxed(scan),
        layout: vec![AttrId(1), AttrId(2), AttrId(3), AttrId(4)],
        items: vec![ProjectItemPlan::Expr {
            name: "b".to_owned(),
            expr: field,
        }],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// Plans that name the `TIME` and spatial types: in a cast nested below a
/// baseline function, a typed `NULL`, a scan's output and a join residual.
pub(crate) fn typed() -> Vec<(&'static str, PhysNode)> {
    let time_cast = Arc::new(Expr::new(ExprNode::Cast {
        expr: col(1, "a", DataType::Integer),
        to: DataType::Time { precision: 3 },
        mode: CastMode::Ansi,
    }));
    let times = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![
            ProjectItemPlan::Expr {
                name: "has_time".to_owned(),
                expr: call(Builtin::IsNotNull, vec![time_cast], DataType::Boolean),
            },
            ProjectItemPlan::Expr {
                name: "no_time".to_owned(),
                expr: lit(Literal::Null(Some(DataType::Time { precision: 0 }))),
            },
        ],
        nullable: None,
        subqueries: Vec::new(),
    };
    let mut spatial = file_scan();
    spatial.scan.output = vec![
        column(3, "g", DataType::Geometry { srid: Srid::Any }, true),
        column(
            4,
            "gg",
            DataType::Geography {
                srid: Srid::Fixed(4326),
            },
            false,
        ),
    ];
    let mut variants = file_scan();
    variants.scan.output = vec![column(3, "v", DataType::Variant, true)];
    let mut udts = file_scan();
    let point_storage = DataType::Array(std::sync::Arc::new(krishiv_types::ArrayType::new(
        DataType::Double,
        false,
    )));
    udts.scan.output = vec![column(
        3,
        "p",
        DataType::Udt(std::sync::Arc::new(krishiv_types::UdtType::jvm(
            point_storage,
            "org.apache.spark.sql.test.ExamplePointUDT".to_owned(),
            Some("pyspark.testing.objects.ExamplePointUDT".to_owned()),
        ))),
        true,
    )];
    // A UDT over a collated string, inside a struct: the collation is written inline in the UDT's storage type
    // (Spark 4.2.0), so it has to survive the codec.
    let mut udt_collated = file_scan();
    let lcase = DataType::collated_string(krishiv_types::Collation::parse("UTF8_LCASE").unwrap());
    let text_udt = DataType::Udt(std::sync::Arc::new(krishiv_types::UdtType::python(
        lcase,
        "__main__.TextUDT".to_owned(),
        "gAWV".to_owned(),
    )));
    udt_collated.scan.output = vec![column(
        3,
        "s",
        DataType::Struct(krishiv_types::StructType::new(vec![
            krishiv_types::StructField::new("p", text_udt, true),
        ])),
        true,
    )];
    let geometry = col(
        5,
        "g3857",
        DataType::Geometry {
            srid: Srid::Fixed(3857),
        },
    );
    let residual_join = PhysNode::NestedLoopJoin(NestedLoopPlan {
        probe_schema: None,
        probe: boxed(scan()),
        build: boxed(PhysNode::OneRow),
        join_type: JoinType::Inner,
        marks: None,
        residual: Some(Residual {
            layout: vec![AttrId(1), AttrId(5)],
            conjuncts: vec![call(Builtin::IsNull, vec![geometry], DataType::Boolean)],
        }),
    });
    // A time inside an array, a map and a struct: the nested type needs
    // `time_type` as well as `nested_types`.
    let time3 = DataType::Time { precision: 3 };
    let nested_times = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![ProjectItemPlan::Expr {
            name: "times".to_owned(),
            expr: lit(Literal::Null(Some(DataType::Array(
                krishiv_types::ArrayType::new(time3, true).into(),
            )))),
        }],
        nullable: None,
        subqueries: Vec::new(),
    };
    // Spark 4.3's nanosecond TIME, alone and inside an array: `time_precision_nanos`.
    let time9 = DataType::Time { precision: 9 };
    let nanos_times = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![
            ProjectItemPlan::Expr {
                name: "time9".to_owned(),
                expr: lit(Literal::Null(Some(time9.clone()))),
            },
            ProjectItemPlan::Expr {
                name: "times9".to_owned(),
                expr: lit(Literal::Null(Some(DataType::Array(
                    krishiv_types::ArrayType::new(time9, true).into(),
                )))),
            },
        ],
        nullable: None,
        subqueries: Vec::new(),
    };
    // Spark 4.3's nanosecond timestamps, alone and inside an array: `timestamp_nanos_types`.
    let ntz9 = DataType::TimestampNtzNanos { precision: 9 };
    let nanos_timestamps = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![
            ProjectItemPlan::Expr {
                name: "ltz7".to_owned(),
                expr: lit(Literal::Null(Some(DataType::TimestampNanos {
                    precision: 7,
                }))),
            },
            ProjectItemPlan::Expr {
                name: "ntz9s".to_owned(),
                expr: lit(Literal::Null(Some(DataType::Array(
                    krishiv_types::ArrayType::new(ntz9, true).into(),
                )))),
            },
        ],
        nullable: None,
        subqueries: Vec::new(),
    };
    let ym = |months, start, end| lit(Literal::YearMonthInterval { months, start, end });
    let dt = |micros, start, end| lit(Literal::DayTimeInterval { micros, start, end });
    let interval_literals = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: [
            ym(14, YearMonthField::Year, YearMonthField::Month),
            dt(5_000_000, DayTimeField::Hour, DayTimeField::Second),
            lit(Literal::CalendarInterval {
                months: 14,
                days: 3,
                micros: 4,
            }),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, expr)| ProjectItemPlan::Expr {
            name: format!("i{i}"),
            expr,
        })
        .collect(),
        nullable: None,
        subqueries: Vec::new(),
    };
    // One call's options, as `from_json(s, schema, map(...))` carries them.
    let options_map = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![ProjectItemPlan::Expr {
            name: "options".to_owned(),
            expr: lit(Literal::Map(vec![
                ("mode".to_owned(), "FAILFAST".to_owned()),
                ("timestampFormat".to_owned(), "dd/MM/yyyy".to_owned()),
            ])),
        }],
        nullable: None,
        subqueries: Vec::new(),
    };
    // Nested values: an array with a null element, an empty one, a map with
    // a struct value and a bare struct.
    let nested_literals = {
        use krishiv_types::{ArrayType, MapType, StructField, StructType};
        let array_type = ArrayType::new(DataType::Integer, true);
        let struct_type = StructType::new([
            StructField::new("a", DataType::Integer, false),
            StructField::new("s", DataType::String, true),
        ]);
        let a_struct = |v: i32| {
            Literal::struct_value(
                struct_type.clone(),
                vec![Literal::Integer(v), Literal::Null(Some(DataType::String))],
            )
            .unwrap()
        };
        PhysNode::Project {
            input: boxed(scan()),
            layout: vec![AttrId(1), AttrId(2)],
            items: [
                Literal::array(
                    array_type.clone(),
                    vec![Literal::Integer(1), Literal::Null(Some(DataType::Integer))],
                )
                .unwrap(),
                Literal::array(array_type, Vec::new()).unwrap(),
                Literal::key_value_map(
                    MapType::new(DataType::String, struct_type.clone().into(), true),
                    vec![(Literal::String("k".to_owned()), a_struct(1))],
                )
                .unwrap(),
                a_struct(2),
            ]
            .into_iter()
            .enumerate()
            .map(|(i, l)| ProjectItemPlan::Expr {
                name: format!("n{i}"),
                expr: lit(l),
            })
            .collect(),
            nullable: None,
            subqueries: Vec::new(),
        }
    };
    let mut interval_columns = file_scan();
    interval_columns.scan.output = vec![
        column(
            3,
            "ym",
            DataType::YearMonthInterval {
                start: YearMonthField::Month,
                end: YearMonthField::Month,
            },
            true,
        ),
        column(4, "dt", DataType::DEFAULT_DAY_TIME_INTERVAL, true),
        column(5, "cal", DataType::CalendarInterval, true),
    ];
    let nested_intervals = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![ProjectItemPlan::Expr {
            name: "intervals".to_owned(),
            expr: lit(Literal::Null(Some(DataType::Array(
                krishiv_types::ArrayType::new(DataType::DEFAULT_YEAR_MONTH_INTERVAL, true).into(),
            )))),
        }],
        nullable: None,
        subqueries: Vec::new(),
    };
    // The ICU name and the trim modifier travel in canonical form.
    let mut collated_columns = file_scan();
    collated_columns.scan.output = vec![
        column(3, "lcase", collated("utf8_lcase"), true),
        column(4, "icu", collated("UNICODE_CI_RTRIM"), false),
    ];
    // The INDETERMINATE collation of a mixed expression (`string collate null`).
    let mut indeterminate_columns = file_scan();
    indeterminate_columns.scan.output = vec![column(
        3,
        "mixed",
        DataType::collated_string(Collation::INDETERMINATE),
        true,
    )];
    let collated_nested = PhysNode::Project {
        input: boxed(scan()),
        layout: vec![AttrId(1), AttrId(2)],
        items: vec![ProjectItemPlan::Expr {
            name: "names".to_owned(),
            expr: lit(Literal::Null(Some(
                parse_data_type(
                    "struct<a: string collate UTF8_LCASE, b: map<string, string collate sr_CI>>",
                )
                .unwrap(),
            ))),
        }],
        nullable: None,
        subqueries: Vec::new(),
    };
    // A file read with a declared schema (a nested field too).
    let file_source_schema = {
        use krishiv_types::{ArrayType, StructField, StructType};
        let mut scan = file_scan();
        scan.scan.source = scan.scan.source.with_schema(StructType::new([
            StructField::new("a", DataType::Integer, false),
            StructField::new(
                "tags",
                DataType::Array(std::sync::Arc::new(ArrayType::new(DataType::String, true))),
                true,
            ),
        ]));
        PhysNode::Scan(scan)
    };
    // A scan of a local relation, named by hash (no data in the plan).
    let local_relation_source = {
        use arrow_schema::{Field, Schema};
        let mut scan = file_scan();
        scan.scan.source = ReadSource::Local(krishiv_plan::LocalRelation::from_decoded(
            std::sync::Arc::new(Schema::new(vec![
                Field::new("a", arrow_schema::DataType::Int32, false),
                Field::new("b", arrow_schema::DataType::Utf8, true),
            ])),
            [0x5a; 32],
            2,
            1_000,
            4_096,
        ));
        PhysNode::Scan(scan)
    };
    vec![
        ("local_relation_source", local_relation_source),
        ("file_source_schema", file_source_schema),
        ("interval_literals", interval_literals),
        ("options_map_literal", options_map),
        ("nested_literals", nested_literals),
        ("interval_scan", PhysNode::Scan(interval_columns)),
        ("interval_nested", nested_intervals),
        (
            "interval_array_aggregate",
            PhysNode::Aggregate {
                input: Box::new(PhysNode::Scan(file_scan())),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: vec![interval_percentiles()],
                    distinct: vec![false],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            // A calendar interval column on the struct carrier (ADR 0009
            // update 2026-11-06): the argument type of a count.
            "calendar_struct_aggregate",
            PhysNode::Aggregate {
                input: Box::new(PhysNode::Scan(file_scan())),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: vec![AggregateExpr {
                        function: AggregateFunction::Count,
                        args: vec![1],
                        input: AggInput::Raw,
                        arg_type: krishiv_types::arrow::calendar_struct(),
                        name: "cal".to_owned(),
                        mask: None,
                        element: None,
                    }],
                    distinct: vec![false],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        (
            // A vector column on the `FixedSizeList` carrier (design P3-T075): the argument type of a count.
            // Hand-built: the planner types an aggregate argument from its Spark type, so it only ever emits a
            // plain list. The case keeps the defensive feature (header, refusal, bytes) tested.
            "vector_carrier_aggregate",
            PhysNode::Aggregate {
                input: Box::new(PhysNode::Scan(file_scan())),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: vec![AggregateExpr {
                        function: AggregateFunction::Count,
                        args: vec![1],
                        input: AggInput::Raw,
                        arg_type: ArrowType::FixedSizeList(
                            std::sync::Arc::new(Field::new("item", ArrowType::Float32, true)),
                            768,
                        ),
                        name: "vec".to_owned(),
                        mask: None,
                        element: None,
                    }],
                    distinct: vec![false],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
        ("time_nested", nested_times),
        ("time_project", times),
        ("time_nanos", nanos_times),
        ("timestamp_nanos", nanos_timestamps),
        ("geo_scan", PhysNode::Scan(spatial)),
        ("geo_join_residual", residual_join),
        ("udt_scan", PhysNode::Scan(udts)),
        ("udt_collated_scan", PhysNode::Scan(udt_collated)),
        ("variant_scan", PhysNode::Scan(variants)),
        ("collated_scan", PhysNode::Scan(collated_columns)),
        ("collated_nested", collated_nested),
        (
            "collated_indeterminate_scan",
            PhysNode::Scan(indeterminate_columns),
        ),
        (
            "collated_min_max",
            PhysNode::Aggregate {
                input: Box::new(PhysNode::Scan(file_scan())),
                aggregate: AggregatePlan {
                    unsorted_map_keys_from: None,
                    group_by: vec![0],
                    aggregates: collated_min_max_exprs(),
                    distinct: vec![false; 2],
                    output: AggregateOutput::Final,
                    unique_keys: false,
                    sorted_key: None,
                },
            },
        ),
    ]
}

/// A percentile array over `interval hour`: the Arrow type holds no fields, so
/// the element field's metadata names them.
fn interval_percentiles() -> AggregateExpr {
    let element = Field::new("element", ArrowType::Duration(TimeUnit::Microsecond), false)
        .with_metadata(std::collections::HashMap::from([(
            "krishiv.spark_type".to_owned(),
            "interval hour".to_owned(),
        )]));
    AggregateExpr {
        function: AggregateFunction::Percentile {
            percentages: vec![0.5],
            array: true,
            reverse: false,
        },
        args: vec![0, 1],
        input: AggInput::Raw,
        arg_type: ArrowType::Duration(TimeUnit::Microsecond),
        name: "x".to_owned(),
        mask: None,
        element: Some(Arc::new(element)),
    }
}

/// `mode` of a struct made of a column, an empty array and a literal, and of
/// a literal. The types are nested, so the case uses `nested_types` too.
pub(crate) fn mode_built_exprs() -> Vec<AggregateExpr> {
    let item = Arc::new(Field::new("element", ArrowType::Int32, true));
    let array = ArrowType::List(item);
    let record = ArrowType::Struct(Fields::from(vec![
        Field::new("a", ArrowType::Int32, true),
        Field::new("b", array.clone(), true),
        Field::new("c", array.clone(), true),
    ]));
    let parts = vec![
        BuiltValue::Read,
        BuiltValue::Parts(Vec::new()),
        BuiltValue::Literal,
    ];
    let of = |value, arg_type| AggregateExpr {
        function: AggregateFunction::ModeBuilt { value },
        args: vec![0],
        input: AggInput::Raw,
        arg_type,
        name: "x".to_owned(),
        mask: None,
        element: None,
    };
    vec![
        of(BuiltValue::Parts(parts), record),
        of(BuiltValue::Literal, array),
    ]
}

/// The `listagg` aggregate of this change: it carries its delimiter and
/// ordering in the struct with its value, so the case uses
/// `nested_types` too.
pub(crate) fn listagg_aggregate_exprs() -> Vec<AggregateExpr> {
    vec![AggregateExpr {
        function: AggregateFunction::ListAgg {
            delimiter: b"|".to_vec(),
            orders: vec![(true, false)],
        },
        args: vec![0, 1],
        input: AggInput::Raw,
        arg_type: ArrowType::Struct(Fields::from(vec![
            Field::new("value", ArrowType::Utf8View, true),
            Field::new("key0", ArrowType::Int32, true),
        ])),
        name: "x".to_owned(),
        mask: None,
        element: None,
    }]
}
