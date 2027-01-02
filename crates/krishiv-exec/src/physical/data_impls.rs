// SPDX-License-Identifier: Apache-2.0
//! [`PlanData`](super::PlanData) for the types of [`super`]: one `plan_data!` per type, listing every field.

use super::data::plan_data;
use super::*;
use crate::operators::{
    ApproxOptions, BoundScanId, DecidedScan, RankOrder, VectorMetric, VectorTopK,
};

plan_data!(tuple ScanId(id));
plan_data!(tuple BoundScanId(id));
plan_data!(struct DecidedScan { id, pushed });
plan_data!(tuple SubqueryId(id));
plan_data!(tuple ExchangeId(id));
plan_data!(tuple SharedId(id));
plan_data!(struct SharedPlan { id, plan, explain, deterministic, ordered });
plan_data!(struct TransferStep { plan, filters, explain });
plan_data!(struct TransferFilter { id, column, options });
plan_data!(
    enum ValueId {
        Filter(id),
        Subquery(id),
        Broadcast(id),
        Marks(id),
    }
);
plan_data!(tuple MarksId(id));
plan_data!(struct UnmatchedBuildPlan { marks, join_type, exchange, probe_schema, build_schema });
plan_data!(struct Version { epoch });
plan_data!(
    enum HashScheme {
        Unpinned,
        KeyGroupV1,
        KeyGroupV2,
    }
);
plan_data!(enum Partitioning {
    Hash { keys, scheme },
    Single,
    Broadcast,
    RoundRobin,
    Range { keys },
});
plan_data!(struct ExchangePlan { id, input, partitioning, filters, schema });
plan_data!(struct StreamExchangePlan { edge, input, keys, schema });
plan_data!(struct ExchangeFilterPlan { id, column, key_type, options, null_safe });
plan_data!(
    enum JoinDistribution {
        Broadcast,
        Partitioned,
    }
);
plan_data!(struct ExprEnv {
    ansi,
    legacy_statistical_aggregate,
    zone,
    zone_name,
    query_start_micros,
    user,
    map_key_dedup_last_win,
    legacy_java_charsets,
    legacy_coding_error_action,
    legacy_time_parser,
    exception_time_parser,
    no_second_offsets,
    binary_output_style,
    spark_version
});
plan_data!(
    enum TableWriteRequest {
        Write(w),
        RowLevel(r),
    }
);
plan_data!(
    enum WriteMode {
        Append,
        Truncate,
        OverwriteByFilter(filter),
        OverwriteDynamic,
    }
);
plan_data!(
    enum TableVersion {
        Absent,
        Iceberg { table_uuid, ref_name, snapshot_id },
        Delta { version },
    }
);
plan_data!(
    enum Isolation {
        Serializable,
        Snapshot,
    }
);
plan_data!(struct TableBase { version, schema_id, spec_id, format_version, metadata_id, isolation });
plan_data!(
    enum ReadFiles {
        Exact(files),
        Unknown,
    }
);
plan_data!(struct ReadContext { filter, files });
plan_data!(struct WriteRequest { mode, table_name, input_schema, options, write_id, base, read });
plan_data!(
    enum RowLevelOperation {
        Delete,
        Update,
        Merge,
    }
);
plan_data!(
    struct RowLevelWrite {
        op, table_name, input_schema, touched, read_filter, options, write_id, base, read, conflict_filter,
        conflict_columns,
    }
);
plan_data!(enum PhysNode {
    Scan(scan),
    OneRow,
    Range(range),
    Filter { input, layout, predicate, subqueries },
    Project { input, layout, items, nullable, subqueries },
    Limit { input, offset, limit },
    Tail { input, limit },
    CollectMetrics { input, name, measure, instance, limit },
    ReplicateRows { input, layout, count, subqueries },
    Sample { input, lower, upper, seed },
    PythonEval { input, layout, calls },
    PythonMap { input, udf },
    PythonGroupMap { input, keys, udf },
    PythonCoGroupMap { input, keys, side, udf },
    PythonUdtf { input, udf, call },
    PythonAggregate { input, layout, keys, key_values, calls, window },
    Generate { input, layout, kind, outer, arg, subqueries },
    Expand { input, layout, projections, nullable, subqueries },
    Sort { input, keys },
    LateFetch { input, scan, file_col, row_col, output },
    TopN { input, keys, limit, bound },
    Window { input, window },
    WindowGroupLimit { input, limit },
    Aggregate { input, aggregate },
    HashJoin(join),
    SortMergeJoin(join),
    NestedLoopJoin(join),
    UnmatchedBuild(build),
    Union { inputs },
    WriteFiles { input, write },
    TableWrite { input, table, request },
    Exchange(exchange),
    ExchangeSource { id, partitioning, schema },
    StreamExchange(exchange),
    StreamDeltaScan(plan),
    StreamDeltaJoin(plan),
    StreamMatchJoin(plan),
    StreamSymmetricJoin(plan),
    StreamDedup(plan),
    StreamLimit(plan),
    StreamTopN(plan),
    StreamWindow(plan),
    StreamIncAggregate(plan),
    StreamDistinct(plan),
    StreamRecomputeGroups(plan),
    StreamLookupJoin(plan),
    StreamSource(plan),
    StreamWatermark(plan),
    StreamExchangeSource { edge, keys, schema },
    SharedRead { id, layout },
    UnionLoop { id, anchor, recursive, layout, nullable, limits },
    LoopRef { id, layout },
});
plan_data!(struct PythonCallPlan { call, output });
plan_data!(struct PythonRelationPlan { udf, sides, output });
plan_data!(struct PythonFrameSide { columns, names, types });
plan_data!(struct PythonOutputColumn { name, data_type, nullable });
plan_data!(struct PythonUdtfPlan { arg_names, table, carried, analyzed });
plan_data!(struct PythonUdtfTable { position, columns, names, partition_child_indexes });
plan_data!(struct LoopLimits { level, rows, pushed_limit });
plan_data!(struct WritePlan {
    format,
    options,
    store,
    dir,
    job_uuid,
    max_records_per_file,
    target_file_bytes,
    partition_by,
    column_types,
    bucket
});
plan_data!(struct BucketWrite { column, sort_by });
plan_data!(struct ScanNode { id, scan, projection, filter, runtime_filters, row_stage, row_id, decided, vector_top_k });
plan_data!(struct VectorTopK { column, query, metric, order, k, nulls_first, profile, approximate });
plan_data!(
    enum VectorMetric {
        L2,
        Cosine,
        InnerProduct,
    }
);
plan_data!(
    enum RankOrder {
        Smallest,
        Greatest,
    }
);
plan_data!(struct ApproxOptions { target_recall });
plan_data!(
    enum FetchSlot {
        Input(index),
        Fetched(index),
    }
);
plan_data!(struct RangeNode { start, end, step, num_slices, output });
plan_data!(struct ScanFilter { layout, predicate, exact });
plan_data!(struct ScanRuntimeFilter { id, column, key_type, spark_dpp });
plan_data!(struct JoinFilterPlan { id, key, options, column });
plan_data!(enum ProjectItemPlan { Column { index, name }, Expr { name, expr }, NullOf { index, name } });
plan_data!(
    enum SubqueryValueKind {
        Scalar,
        Exists,
    }
);
plan_data!(struct SubqueryPlan { id, kind, data_type, plan, site });
plan_data!(struct AggregatePlan {
    group_by, aggregates, distinct, output, unique_keys, unsorted_map_keys_from, sorted_key
});
plan_data!(struct Residual { layout, conjuncts });
plan_data!(struct HashJoinPlan {
    probe, build, join_type, probe_keys, build_keys, null_safe, residual, single_match,
    distinct_build, runtime_filters, distribution, select
});
plan_data!(struct ProbeSelect { filter, row_stage, columns });
plan_data!(struct ProbeFilter { layout, predicate });
plan_data!(struct ProbeColumn { index, name });
plan_data!(struct ProbeRowStage { scan, columns });
plan_data!(struct ProbeFilterColumn { id, column });
plan_data!(struct SortMergeJoinPlan {
    probe, build, join_type, probe_keys, build_keys, null_safe, residual, single_match, as_of
});
plan_data!(struct NestedLoopPlan {
    probe, build, join_type, residual, marks, probe_schema
});
plan_data!(struct PhysicalPlan { root, shared, schema, explain, warnings, env, guarded, transfers });
