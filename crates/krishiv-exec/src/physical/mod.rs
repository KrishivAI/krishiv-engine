// SPDX-License-Identifier: Apache-2.0
//! The physical plan as data, and its instantiation on a worker.
//!
//! # Two steps
//! 1. **Planning** ([`PhysicalPlanner`](crate::planner::PhysicalPlanner))
//!    turns an optimized logical plan into a [`PhysicalPlan`]: a tree of
//!    [`PhysNode`]s holding only values (resolved IR expressions with the
//!    attribute ids of their input columns, schemas, column indexes, ids,
//!    options). It reads table metadata (schemas, statistics, what a scan
//!    can filter) and builds no scan source, unless a scan factory cannot
//!    state its output schema without one
//!    ([`ScanPushdown::output_schema`](crate::ScanPushdown::output_schema)).
//! 2. **Instantiation** ([`instantiate`]) builds the executable graph of
//!    operators from a plan on the worker that runs it, with the
//!    resources of that worker ([`WorkerContext`]): table providers and
//!    their scan factories, the spill scope, the I/O context, formats and
//!    configuration a write builds its sink from. Expressions
//!    are compiled for the worker's kernels; runtime filters, subquery
//!    results and broadcast builds are published and read through the
//!    worker's [`ValueService`](crate::values::ValueService), one per
//!    instantiation, so a plan can be instantiated any number of times.
//!
//! A [`Scheduler`](crate::Scheduler) takes a [`PhysicalPlan`]; the
//! in-process [`QueryRunner`](crate::QueryRunner) instantiates it and runs
//! the graph.
//!
//! # Invariants
//! - Every type a plan holds implements the sealed [`PlanData`] marker: a
//!   node holding a service handle, a lock, an atomic or a cell does not
//!   compile.
//! - Ids are assigned by the planner and are plan data: [`ScanId`],
//!   [`FilterId`], [`SubqueryId`], [`ExchangeId`]; [`ValueId`] names the
//!   values among them. A runtime filter is described twice: the scan it
//!   filters lists it ([`ScanRuntimeFilter`]: column and key type), and
//!   the join that produces it lists it ([`JoinFilterPlan`]: key and
//!   options); instantiation connects the two through the value service.
//! - A subquery's value is read by the expressions of the node that lists
//!   it ([`SubqueryPlan`]) as the column of attribute [`SubqueryId::attr`].
//! - Data moves between partitions only at [`PhysNode::Exchange`] nodes,
//!   which the planner's property pass places where a node's required
//!   distribution is not met (ADR 0012). The plan holds no partition count:
//!   the count and the assignment of partitions to tasks belong to the task
//!   that runs a fragment (design P2-T171, I5). On one worker each exchange
//!   is lowered into the operators around it ([`instantiate`]).

mod children;
mod connector_splits;
pub(crate) mod data;
mod data_impls;
mod instantiate;
mod order;
pub mod splits;
mod stream;
mod task_secrets;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::ErrorSite;
use krishiv_common::secret::OptionValue;
use krishiv_io::{ColumnPath, FilterId, KeyFilterOptions};
use krishiv_kernels::hash::routing;
use krishiv_plan::{AttrId, Expr, Scan};
use krishiv_types::stream::EdgeId;

pub use data::{PlanData, assert_plan_data};
#[cfg(test)]
mod shared_tests;

mod plan_walks;
mod transfer;
mod union_columns;
use plan_walks::{check_shared_reads, next_exchange_id};
pub(crate) use transfer::TRANSFER_STEP;
pub use transfer::{TransferFilter, TransferStep};
pub(crate) use union_columns::{same_columns, union_mismatch};

pub use connector_splits::{
    ConnectorPartition, ConnectorSplits, OpaqueBytes, PlannedConnectorScan, PushdownDecision,
    assign_connector_splits, whole_connector_splits,
};
#[cfg(test)]
pub(crate) use instantiate::node_ids;
pub(crate) use instantiate::{
    Detached, LoopRun, Unbuilt, Values, aggregate_node, aggregate_spec, compile_all,
    distinct_phases, expand_op, filter_op, final_of, generate_op, group_limit_op, hash_join,
    merge_of, nested_loop_join, project_node_op, project_op, replicate_op, scan_filter,
    sort_merge_join, sort_op, top_n_op,
};
pub use instantiate::{
    ExchangeInput, PlanSchemas, SpillScopes, StreamJoinPredicates, StreamOperators, TaskSpec,
    WorkerContext, as_of_join_residual, change_operators_over, delta_join_residual,
    exchange_schemas, instantiate, instantiate_task, match_join_residual, plan_schemas,
    planned_exchange_schemas, stream_aggregate_rules, stream_join_predicates, stream_operators,
    stream_operators_over, union_relabel,
};
pub use krishiv_memory::{RelationLease, RelationRef, RelationStore};
pub use splits::{
    ScanDeal, ScanSplits, SplitFileRef, assign_batch_splits, assign_file_splits, deal_ranges,
    files_of, partitions_of, plan_file_partitions,
};
pub use stream::{
    DeltaJoinInput, LookupCachePlan, LookupJoinType, LookupOutputMode, OperatorId,
    StreamAggregatePlan, StreamAsOfJoinPlan, StreamDedupKey, StreamDedupKind, StreamDedupPlan,
    StreamDedupTime, StreamDeltaJoinPlan, StreamDeltaLoopPlan, StreamDeltaScanPlan,
    StreamDistinctPlan, StreamJoinBound, StreamJoinColumn, StreamJoinEnd, StreamJoinKey,
    StreamJoinRange, StreamJoinSide, StreamJoinTime, StreamJoinType, StreamLimitPlan,
    StreamLookupJoinPlan, StreamMatchJoinPlan, StreamSourcePlan, StreamSymmetricJoinPlan,
    StreamTopNOutput, StreamTopNPlan, StreamWatermarkPlan, StreamWindowOutput, StreamWindowPlan,
};
pub use task_secrets::TaskSecrets;

use crate::aggregate::{AggregateExpr, AggregateOutput};
use crate::error::Result;
use crate::join::JoinType;
use crate::operators::{FetchSlot, RowStageSettings, SortKey};
use crate::planner::{
    ExplainNode, Isolation, ReadContext, ReadFiles, RowLevelOperation, RowLevelWrite, TableBase,
    TableVersion, WriteMode, WriteRequest,
};
use crate::window::{GroupLimitPlan, WindowPlan};

/// A scan of a plan, numbered by the planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScanId(pub u64);

/// An uncorrelated subquery of a plan. Its value is read as the column of
/// attribute [`Self::attr`]: the planner numbers subqueries in a range
/// above every attribute id it assigns, so no input column has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubqueryId(pub u64);

impl SubqueryId {
    /// The attribute expressions read the value as.
    #[must_use]
    pub fn attr(self) -> AttrId {
        AttrId(self.0)
    }
}

/// An exchange of a plan, numbered by the planner. Shuffle output is keyed
/// by it (with the stage, map partition and attempt; ADR 0013, I10).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExchangeId(pub u64);

/// A shared plan of a plan, numbered by the planner. A separate space from
/// [`ExchangeId`]: on one worker a shared plan is not an exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SharedId(pub u64);

/// The build-match bitmap of a split nested-loop join (design P2-T052b,
/// 2026-11-06), numbered by the fragmenter: each task of the join's local
/// stage publishes one, and the stage emitting the build rows reads their
/// OR.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MarksId(pub u64);

/// A subplan run once per query instantiation and read in full by each
/// [`PhysNode::SharedRead`]: a CTE body several references would otherwise
/// compute separately.
#[derive(Debug, Clone, PartialEq)]
pub struct SharedPlan {
    /// Its number, unique in the plan.
    pub id: SharedId,
    /// The subplan.
    pub plan: PhysNode,
    /// Its printable tree.
    pub explain: ExplainNode,
    /// Whether it computes the same rows when run again: a lost output of
    /// one that does not forces its readers to run again too.
    pub deterministic: bool,
    /// Whether readers must see its rows in the order it produces them.
    pub ordered: bool,
}

/// A value computed while a plan runs and read by other operators of the
/// plan: a runtime filter, a subquery's result or a broadcast exchange's
/// build (design P2-T171, I3). Its producers publish partials of it, one
/// per producer partition, and its consumers read it once every producer
/// partition published ([`crate::values`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueId {
    /// The runtime filter a join's build publishes.
    Filter(FilterId),
    /// A subquery's result.
    Subquery(SubqueryId),
    /// The rows of a broadcast exchange.
    Broadcast(ExchangeId),
    /// The build rows a split nested-loop join matched.
    Marks(MarksId),
}

impl fmt::Display for ValueId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Filter(id) => write!(f, "runtime filter {id}"),
            Self::Subquery(id) => write!(f, "subquery #{}", id.0),
            Self::Broadcast(id) => write!(f, "broadcast exchange #{}", id.0),
            Self::Marks(id) => write!(f, "nested-loop marks #{}", id.0),
        }
    }
}

/// The version of a value: the epoch its producers computed it at. A
/// batch query has one, [`Version::BATCH`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// The epoch.
    pub epoch: u64,
}

impl Version {
    /// The only version of a batch query's values (epoch 0).
    pub const BATCH: Self = Self { epoch: 0 };
}

/// How an [`PhysNode::Exchange`] places its input's rows into partitions.
/// Columns are indices into the exchange's input (and output: an exchange
/// keeps its input's columns).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Partitioning {
    /// By the routing hash `h` of the key columns: a row goes to the
    /// partition that owns its key group (design P2-T171 §5.1 and §7.2,
    /// T157 Appendix C). `h` is seedless, so equal keys meet in one
    /// partition in every process; a partition owns a contiguous range of
    /// key groups, so for `2^k` partitions it is the top `k` bits of `h`,
    /// and a radix partition of a breaker is a union of partitions.
    Hash {
        /// The key columns, in hash order.
        keys: Vec<usize>,
        /// The routing function.
        scheme: HashScheme,
    },
    /// Every row in one partition (a gather). Partitions are read in
    /// partition order, so a range-partitioned sorted input stays sorted.
    Single,
    /// Every partition receives every row.
    Broadcast,
    /// Rows dealt to partitions in turn. Each producer starts at an offset
    /// derived from its partition index, never from its attempt, and deals
    /// its rows in input order (I10: a retried task writes the same rows to
    /// the same partitions).
    RoundRobin,
    /// By ranges of the sort keys, partition `i` before partition `i + 1`
    /// in key order. Bounds are sampled when the exchange runs.
    Range {
        /// The sort keys.
        keys: Vec<SortKey>,
    },
}

/// The function a [`Partitioning::Hash`] exchange routes rows by. It is
/// part of the plan, so every worker that runs a fragment of a query routes
/// a key to the same partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HashScheme {
    /// No function named: a plan written before the routing hash was
    /// fixed. Its exchanges are only ever lowered on one worker, where no
    /// row is routed; such a plan cannot be split across workers.
    Unpinned,
    /// Key-group ranges of the routing hash `H_kg` version 1
    /// (`krishiv_kernels::hash::routing`): XXH64, seed 0, of the normalized
    /// key bytes, folded over several key columns. Every exchange on keys
    /// that version 1 covers uses it.
    KeyGroupV1,
    /// Key-group ranges of `H_kg` version 2: version 1, bit for bit, on the
    /// keys version 1 covers, and also `time` and nested keys (array, map,
    /// struct). Only an exchange with such a key uses it, so the plans of
    /// other queries are what an older worker reads.
    KeyGroupV2,
}

impl HashScheme {
    /// The scheme of an exchange on key columns of `types`: the lowest
    /// version of `H_kg` that covers them
    /// ([`key_group_version`](routing::key_group_version)). A key no version
    /// covers gets version 1: the plan runs on one worker, where no row is
    /// routed, and splitting it across workers is refused
    /// ([`routes`](Self::routes)).
    #[must_use]
    pub fn of_keys<'t>(types: impl IntoIterator<Item = &'t DataType>) -> Self {
        match routing::key_group_version(types) {
            Some(2..) => Self::KeyGroupV2,
            _ => Self::KeyGroupV1,
        }
    }

    /// Whether the scheme covers a key column of type `t`: `false` for
    /// [`Unpinned`](Self::Unpinned), for [`KeyGroupV1`](Self::KeyGroupV1)
    /// the types that need version 2, and for both versions the types `H_kg`
    /// refuses ([`routable`](routing::routable)).
    #[must_use]
    pub fn routes(self, t: &DataType) -> bool {
        match self {
            Self::Unpinned => false,
            Self::KeyGroupV1 => routing::key_group_version([t]) == Some(1),
            Self::KeyGroupV2 => routing::routable(t),
        }
    }

    /// The partition of `n` that each row of `keys` (the key columns, in
    /// hash order) goes to, written to `out` (cleared first).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for [`Unpinned`](Self::Unpinned), which names no
    /// function to route by; `KRISHIV_UNSUPPORTED_FEATURE` for a key type
    /// the routing hash does not cover.
    pub fn partitions(self, keys: &[&dyn Array], n: u32, out: &mut Vec<u32>) -> Result<()> {
        match self {
            Self::Unpinned => Err(crate::error::internal(
                "an exchange without a routing function cannot route rows".to_owned(),
            )),
            // One function computes both versions: they differ in the keys
            // they cover, never in a key's hash.
            Self::KeyGroupV1 | Self::KeyGroupV2 => {
                let mut h = Vec::new();
                routing::hash_columns(keys, &mut h)?;
                out.clear();
                out.extend(h.iter().map(|&h| routing::partition_of(h, n)));
                Ok(())
            }
        }
    }
}

/// An exchange: `input`'s rows placed into partitions by `partitioning`.
#[derive(Debug, Clone, PartialEq)]
pub struct ExchangePlan {
    /// Its number in the plan.
    pub id: ExchangeId,
    /// The input.
    pub input: Box<PhysNode>,
    /// Where each row goes.
    pub partitioning: Partitioning,
    /// The runtime filters collected from the rows it writes, for scans of
    /// other stages (design P2-T177, cross-stage filters): set only by the
    /// fragmenter on the exchange that feeds a join's build, empty on one
    /// worker.
    pub filters: Vec<ExchangeFilterPlan>,
    /// The columns of its input, as the planner typed them: what a
    /// fragmenter gives the [`PhysNode::ExchangeSource`] in its place,
    /// without instantiating the plan (T176 unit 1 review m4). `None` in a
    /// plan written without it; the fragmenter's caller then instantiates
    /// the plan to learn them ([`exchange_schemas`]).
    pub schema: Option<SchemaRef>,
}

/// A stream exchange (0.4 S0 §1.3, S1): `input`'s rows sent, as they
/// come, to the tasks of the next stream stage over a
/// [`StreamChannel`](crate::exchange::stream::StreamChannel) edge, with the
/// epoch's barriers and watermarks to every task. Rows go to the task that
/// owns their key group ([`scheme`](Self::scheme) over `keys`), so one
/// key group has one writer; with no keys every row goes to the owner of
/// the empty key's group ([`route`](crate::exchange::stream::route)).
///
/// Only a stream plan holds one: batch instantiation refuses it with an
/// internal error (S0 §1.4, "one physical plan type").
#[derive(Debug, Clone, PartialEq)]
pub struct StreamExchangePlan {
    /// The edge of the stream job graph this exchange writes.
    pub edge: EdgeId,
    /// The input.
    pub input: Box<PhysNode>,
    /// The key columns of `input`, in hash order; empty for a global
    /// aggregate's input.
    pub keys: Vec<usize>,
    /// The columns of its input, as the planner typed them: what a
    /// fragmenter gives the [`PhysNode::StreamExchangeSource`] in its place.
    pub schema: SchemaRef,
}

impl StreamExchangePlan {
    /// The function its rows are routed by: the lowest version of `H_kg`
    /// that covers the key columns.
    #[must_use]
    pub fn scheme(&self) -> HashScheme {
        let fields = self.schema.fields();
        HashScheme::of_keys(
            self.keys
                .iter()
                .filter_map(|&k| fields.get(k))
                .map(|f| f.data_type()),
        )
    }
}

/// A runtime filter an exchange collects from the rows it writes, in place
/// of the join whose build those rows feed (see [`ExchangePlan::filters`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ExchangeFilterPlan {
    /// The filter.
    pub id: FilterId,
    /// The column of the exchange's rows it is collected from (the join's
    /// build key).
    pub column: usize,
    /// The type the filter compares in (the scans' key type).
    pub key_type: DataType,
    /// What to collect: the join's options.
    pub options: KeyFilterOptions,
    /// The join compares the key null-safely (`<=>`): a NULL key is a
    /// value. Otherwise rows with a NULL key are left out, as the join's
    /// build leaves them out.
    pub null_safe: bool,
}

/// How a hash join gets matching rows of its two inputs into one task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinDistribution {
    /// The build input is broadcast to every task of the probe input,
    /// which stays where it is.
    Broadcast,
    /// Both inputs are hash-partitioned on their keys, the same way: each
    /// task builds and probes one partition.
    Partitioned,
}

/// What every expression of a plan is evaluated with, fixed at planning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExprEnv {
    /// `spark.sql.ansi.enabled`.
    pub ansi: bool,
    /// `spark.sql.legacy.statisticalAggregate`: the sample moment aggregates
    /// give NaN instead of NULL where Spark divides by zero.
    pub legacy_statistical_aggregate: bool,
    /// The session time zone as a fixed offset in seconds, when it is one.
    pub zone: Option<i32>,
    /// `spark.sql.session.timeZone` as configured, when it differs from what
    /// `zone` renders (`UTC`, `+05:30`). A plan that sets it needs the
    /// `session_zone_name` codec feature.
    pub zone_name: Option<Arc<str>>,
    /// The query's clock (microseconds since the epoch, UTC), read once at
    /// planning: every instantiation sees the same `current_date()`.
    pub query_start_micros: i64,
    /// The session user (`current_user()`).
    pub user: Arc<str>,
    /// `spark.sql.mapKeyDedupPolicy = LAST_WIN`: duplicate map keys keep
    /// the value inserted last. A plan that sets it needs the
    /// `map_key_dedup_policy` codec feature.
    pub map_key_dedup_last_win: bool,
    /// `spark.sql.legacy.javaCharsets`: `encode` and `decode` take Java's
    /// names. A plan that sets it needs the `legacy_charset_switches` codec
    /// feature.
    pub legacy_java_charsets: bool,
    /// `spark.sql.legacy.codingErrorAction`: `encode` and `decode` replace
    /// what they cannot map instead of raising. A plan that sets it needs
    /// the `legacy_charset_switches` codec feature.
    pub legacy_coding_error_action: bool,
    /// `spark.sql.legacy.timeParserPolicy = LEGACY`: the datetime pattern
    /// functions use the `SimpleDateFormat` parser. A plan that sets it
    /// needs the `legacy_time_parser` codec feature.
    pub legacy_time_parser: bool,
    /// `spark.sql.legacy.timeParserPolicy = EXCEPTION`: `from_json`, `from_csv` and `from_xml`
    /// fail on a datetime text only the legacy parser reads (codec feature `exception_time_parser`).
    pub exception_time_parser: bool,
    /// `spark.sql.files.supportSecondOffsetFormat = false` (`krishiv.io.text.secondOffsets`, off
    /// under the 3.5 profile): the default `timestampFormat` of `to_json`, `to_csv` and `to_xml`
    /// drops the seconds of a zone offset. A plan that leaves it off and calls one of them needs
    /// the `second_offsets` codec feature (a reader without it drops the seconds).
    pub no_second_offsets: bool,
    /// `spark.sql.binaryOutputStyle` when it is not `HEX_DISCRETE` (what an unset config
    /// prints): `to_csv` and `to_xml` print binary fields in that style. A plan that sets it
    /// needs the `binary_output_style` codec feature.
    pub binary_output_style: Option<Arc<str>>,
    /// The Spark release line (`"4.3"`) whose behaviour the kernels and function bindings
    /// reproduce. `None` is Spark 4.2: what every plan written before the field existed ran,
    /// so such a plan keeps its meaning. A plan that sets it needs the `spark_version` codec
    /// feature.
    pub spark_version: Option<Arc<str>>,
}

impl ExprEnv {
    /// Whether the zone name, if any, names the zone's offset (a region or
    /// malformed name has none). A plan that does not hold this would print
    /// one zone and compute with another.
    #[must_use]
    pub fn zone_name_matches_zone(&self) -> bool {
        self.zone_name.as_deref().is_none_or(|name| {
            krishiv_kernels::cast::FixedOffset::parse(name).map(|o| o.0) == self.zone
        })
    }

    /// The rules of the session's zone: its fixed offset, else the region `zone_name` names.
    ///
    /// # Errors
    /// `INVALID_TIMEZONE` when the name is no zone id.
    pub fn zone_rules(&self) -> crate::error::Result<krishiv_kernels::datetime::ZoneRef> {
        zone_rules(self.zone, self.zone_name.as_deref())
    }
}

/// The rules of the fixed offset `zone`, else of the region `name`; UTC without either.
pub(crate) fn zone_rules(
    zone: Option<i32>,
    name: Option<&str>,
) -> crate::error::Result<krishiv_kernels::datetime::ZoneRef> {
    use krishiv_kernels::cast::FixedOffset;
    use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
    match (zone, name) {
        (Some(offset), _) => Ok(ZoneRef::Fixed(FixedOffset(offset))),
        (None, Some(name)) => Ok(resolve_zone(name)?),
        (None, None) => Ok(ZoneRef::Fixed(FixedOffset(0))),
    }
}

/// A node of a physical plan. Children come first in each variant;
/// expressions are resolved IR over the attribute ids `layout` lists for
/// the input's columns.
#[derive(Debug, Clone, PartialEq)]
pub enum PhysNode {
    /// A table scan.
    Scan(ScanNode),
    /// One row without columns (`SELECT` without `FROM`).
    OneRow,
    /// A range of `id BIGINT NOT NULL` values.
    Range(RangeNode),
    /// The rows of `input` for which `predicate` is true.
    Filter {
        /// The input.
        input: Box<PhysNode>,
        /// The attribute of each input column.
        layout: Vec<AttrId>,
        /// A boolean expression.
        predicate: Arc<Expr>,
        /// The subqueries `predicate` reads.
        subqueries: Vec<SubqueryPlan>,
    },
    /// Columns of `input` and computed columns.
    Project {
        /// The input.
        input: Box<PhysNode>,
        /// The attribute of each input column.
        layout: Vec<AttrId>,
        /// The output columns.
        items: Vec<ProjectItemPlan>,
        /// Output nullability overriding the items' own (the branches of a
        /// `UNION ALL`, nullable where any branch is).
        nullable: Option<Vec<bool>>,
        /// The subqueries the items read.
        subqueries: Vec<SubqueryPlan>,
    },
    /// `limit` rows of `input` after skipping the first `offset`.
    Limit {
        /// The input.
        input: Box<PhysNode>,
        /// The number of leading rows to skip.
        offset: u64,
        /// The row count.
        limit: u64,
    },
    /// The last `limit` rows of `input` in its row order (Spark's
    /// `Dataset.tail`, `CollectTailExec`); the input is read by one driver.
    Tail {
        /// The input.
        input: Box<PhysNode>,
        /// The number of trailing rows to keep.
        limit: u64,
    },
    /// The rows of `input`, then one column per Python UDF call evaluated
    /// over **every** row (design P2-T059 §2.2, Spark's `ExtractPythonUDFs`):
    /// the nodes above read each call's column by its attribute. Calls of
    /// one eval type share a node; a call over another call's result sits
    /// in a node above it.
    PythonEval {
        /// The input.
        input: Box<PhysNode>,
        /// The attribute of each input column.
        layout: Vec<AttrId>,
        /// The calls, in output column order.
        calls: Vec<PythonCallPlan>,
    },
    /// `mapInPandas` / `mapInArrow` (design P3-T085 §3.1): each partition
    /// of `input` sent to a Python UDF task; the rows are what it yields.
    PythonMap {
        /// The input.
        input: Box<PhysNode>,
        /// The UDF and its declared result.
        udf: PythonRelationPlan,
    },
    /// `applyInPandas` / `applyInArrow` over groups: `input` is clustered by
    /// the key columns and sorted by them (one partition without keys), so
    /// a driver sees a key's rows together.
    PythonGroupMap {
        /// The input.
        input: Box<PhysNode>,
        /// The key columns of `input`.
        keys: Vec<usize>,
        /// The UDF and its declared result.
        udf: PythonRelationPlan,
    },
    /// A cogrouped `applyInPandas` / `applyInArrow`: `input` is both
    /// relations in one stream (each row's columns of the other relation
    /// null), clustered by the key columns and sorted by them then `side`.
    PythonCoGroupMap {
        /// The input.
        input: Box<PhysNode>,
        /// The key columns of `input`.
        keys: Vec<usize>,
        /// The column (`INT`, 0 left, 1 right) naming each row's relation.
        side: usize,
        /// The UDF and its declared result; two frame sides.
        udf: PythonRelationPlan,
    },
    /// A Python table function (UDTF, eval types 300-302; Spark's
    /// `BatchEvalPythonUDTFExec` / `ArrowEvalPythonUDTFExec`): each
    /// partition of `input` sent to one UDTF task, `eval` per row (per batch
    /// for 302) and `terminate` at the end and at each `PARTITION BY`
    /// boundary. The planner puts a `TABLE` argument's partitioning and
    /// ordering below it.
    PythonUdtf {
        /// The input.
        input: Box<PhysNode>,
        /// The UDTF, its scalar argument columns (one side) and its result:
        /// the carried input columns, then the UDTF's own columns.
        udf: PythonRelationPlan,
        /// The call's arguments, `TABLE` argument and carried columns.
        call: PythonUdtfPlan,
    },
    /// An aggregate whose calls are all grouped-aggregate Python UDFs, over
    /// `input` clustered by the key columns and sorted by them: per group,
    /// the values of `key_values` in its first row, then one value per call.
    ///
    /// With `window`, a window aggregate of Python UDFs (Spark's
    /// `ArrowWindowPythonExec`): `keys` are the window's partitioning, the
    /// input is sorted by them then the window's ordering, `key_values` is
    /// empty, and the output is every input column, then one value per row
    /// per call.
    PythonAggregate {
        /// The input.
        input: Box<PhysNode>,
        /// The attribute of each input column.
        layout: Vec<AttrId>,
        /// The columns of `input` groups are compared by: the keys, or a
        /// collated key's comparison key.
        keys: Vec<usize>,
        /// The key columns of `input` the output shows, as many as `keys`.
        key_values: Vec<usize>,
        /// The calls, in output column order after the keys.
        calls: Vec<PythonCallPlan>,
        /// `Some` for a window aggregate: per call, whether its frame is
        /// bounded (not the whole partition), so its first two arguments
        /// are each row's frame start and end (`INT` row indexes within the
        /// partition, the end exclusive), as Spark's
        /// `wrap_bounded_window_agg_pandas_udf` takes them.
        window: Option<Vec<bool>>,
    },
    /// `TABLESAMPLE`: each row of `input` kept when its draw of input
    /// partition `i`'s `XORShiftRandom(seed + i)` is in `[lower, upper)`
    /// (Spark's `SampleExec` without replacement). An unseeded sample's seed
    /// is drawn when the node is planned.
    Sample {
        /// The input.
        input: Box<PhysNode>,
        /// Inclusive lower bound of the kept draws.
        lower: f64,
        /// Exclusive upper bound of the kept draws.
        upper: f64,
        /// The seed of partition 0.
        seed: i64,
    },
    /// `Dataset.observe`: the rows of `input` pass through unchanged while
    /// each partition folds them into the metrics' aggregate states, which
    /// the query's result reports under `name`. `measure` is plain data,
    /// not a child: `Project(Aggregate(Project(OneRow)))` with `OneRow`
    /// standing for the input's rows, as the planner lowers the metrics
    /// as a global aggregate (the first projection computes the aggregates'
    /// arguments, the aggregate is the partial phase's plan, the last
    /// projection computes the metrics from its results).
    CollectMetrics {
        /// The input.
        input: Box<PhysNode>,
        /// The observation's name.
        name: String,
        /// The metrics' computation over the input's columns.
        measure: Box<PhysNode>,
        /// The planner's rank of this node among the plan's observing
        /// nodes, in plan order (Spark's `CollectMetricsExec.collect` lets
        /// the last of a name win). Plan data, so every worker numbers the
        /// instances alike.
        instance: u32,
        /// At most this many rows are folded: a `LIMIT` above (through
        /// row-for-row operators only) takes no more, and Spark counts the
        /// rows its consumer pulled.
        limit: Option<u64>,
    },
    /// Each row of `input` `count` times (`INTERSECT ALL`, `EXCEPT ALL`).
    ReplicateRows {
        /// The input.
        input: Box<PhysNode>,
        /// The attribute of each input column.
        layout: Vec<AttrId>,
        /// The replication count.
        count: Arc<Expr>,
        /// The subqueries `count` reads.
        subqueries: Vec<SubqueryPlan>,
    },
    /// Each row of `input` once per element of `arg` (`explode`,
    /// `posexplode`, `inline`): the input's columns, then the generated ones.
    Generate {
        /// The input.
        input: Box<PhysNode>,
        /// The attribute of each input column.
        layout: Vec<AttrId>,
        /// What is generated.
        kind: krishiv_plan::GeneratorKind,
        /// Keep a row whose argument has no element, with NULL columns.
        outer: bool,
        /// The array or map column expression.
        arg: Arc<Expr>,
        /// The subqueries `arg` reads.
        subqueries: Vec<SubqueryPlan>,
    },
    /// Each row of `input` once per projection (`ROLLUP`, `CUBE`,
    /// `GROUPING SETS`).
    Expand {
        /// The input.
        input: Box<PhysNode>,
        /// The attribute of each input column.
        layout: Vec<AttrId>,
        /// The projections: the same output columns, each computed one way.
        projections: Vec<Vec<ProjectItemPlan>>,
        /// Whether each output column is nullable.
        nullable: Vec<bool>,
        /// The subqueries the projections read.
        subqueries: Vec<SubqueryPlan>,
    },
    /// `input` sorted by `keys` (columns of `input`).
    Sort {
        /// The input.
        input: Box<PhysNode>,
        /// The sort keys.
        keys: Vec<SortKey>,
    },
    /// The rows of `input`, in order, with columns read from their files by
    /// the row id `input` carries (design P2-T063). `scan` isn't a child: it
    /// says how to read, and the row id says which file.
    LateFetch {
        /// The rows.
        input: Box<PhysNode>,
        /// The table and the columns to read, as its `output` and `projection`.
        scan: ScanNode,
        /// The column of `input` with each row's encoded file.
        file_col: usize,
        /// The column of `input` with each row's position in its file.
        row_col: usize,
        /// The output's columns.
        output: Vec<FetchSlot>,
    },
    /// The first `limit` rows of `input` in the order of `keys`.
    TopN {
        /// The input.
        input: Box<PhysNode>,
        /// The sort keys.
        keys: Vec<SortKey>,
        /// The row count.
        limit: u64,
        /// The runtime filter it offers its bound on the first key through,
        /// to a scan below (design P2-T063).
        bound: Option<FilterId>,
    },
    /// Window functions over `input`, which is sorted by the plan's
    /// partitioning, then its ordering: the input's columns, then one per
    /// function. Its state is one partition at a time: it requires
    /// [`WindowPlan::required_distribution`] of its input.
    Window {
        /// The sorted input.
        input: Box<PhysNode>,
        /// Partitioning, ordering and functions.
        window: WindowPlan,
    },
    /// The rows of each partition of `input` ranked within a limit by a
    /// rank-like function (Spark's `WindowGroupLimit`), below the window
    /// whose filter keeps only those: `input` is sorted as the window's is,
    /// and a sort directly below also drops rows past the limit within
    /// each of its sorted batches.
    WindowGroupLimit {
        /// The sorted input.
        input: Box<PhysNode>,
        /// Partitioning, ordering, function and limit.
        limit: GroupLimitPlan,
    },
    /// A hash aggregate.
    Aggregate {
        /// The input.
        input: Box<PhysNode>,
        /// Keys and aggregates.
        aggregate: AggregatePlan,
    },
    /// A hash join building its right input.
    HashJoin(HashJoinPlan),
    /// A sort-merge join (P2-T056); its two sorts are its own.
    SortMergeJoin(SortMergeJoinPlan),
    /// A nested-loop join building its right input.
    NestedLoopJoin(NestedLoopPlan),
    /// `UNION ALL` of inputs of one schema.
    Union {
        /// The inputs.
        inputs: Vec<PhysNode>,
    },
    /// Writes `input`'s rows as files described by `write`; one row per
    /// file written (`path`, `size`, `rows`). Instantiation builds the
    /// file sink from `(write, task partition, task attempt)` with the
    /// worker's own I/O context, so the same plan bytes run on every
    /// worker. The task number in file names is the partition index.
    /// `None` is a plan written before the `write_plan` feature: it
    /// encodes exactly as before (no `write` field) and lists no feature,
    /// and instantiation refuses it.
    WriteFiles {
        /// The rows to write.
        input: Box<PhysNode>,
        /// What to write: format, options (secret references only),
        /// store, directory, job id and file limits. Plain data; absent
        /// in plans that predate the `write_plan` feature.
        write: Option<WritePlan>,
    },
    /// The rows of `input` written into a table provider's sink (design
    /// `P3-PR-DML-row-level.md` §7): `table` names the provider as a scan
    /// does, and is resolved when the plan is instantiated, through the
    /// worker's [`TableProviderResolver`](crate::planner::TableProviderResolver),
    /// into [`TableProvider::writer`](crate::planner::TableProvider::writer)
    /// or the [`rewriter`](crate::planner::RowLevelTable::rewriter) of its
    /// row-level table. The sink commits when it finalizes; the node
    /// returns no rows.
    TableWrite {
        /// The rows to write.
        input: Box<PhysNode>,
        /// The table, as the provider resolver names it.
        table: Scan,
        /// What the write asks of the table.
        request: TableWriteRequest,
    },
    /// Moves rows between partitions.
    Exchange(ExchangePlan),
    /// The build rows of a split nested-loop join ([`UnmatchedBuildPlan`]).
    UnmatchedBuild(UnmatchedBuildPlan),
    /// The rows a task reads from the exchange `id`, written by the tasks
    /// of another stage: a leaf of a plan fragment, where the fragmenter
    /// cut the plan (design P2-T176 §2.1). Which reduce partitions a task
    /// reads, and from how many map tasks, is task data
    /// ([`TaskSpec::exchanges`](crate::physical::TaskSpec::exchanges)).
    ExchangeSource {
        /// The exchange read.
        id: ExchangeId,
        /// How the exchange placed its rows: the reader keeps what the
        /// operators above an exchange rely on (hash buckets of a sort,
        /// a broadcast build).
        partitioning: Partitioning,
        /// The exchange's columns.
        schema: SchemaRef,
    },
    /// Moves a stream's rows between tasks (see [`StreamExchangePlan`]).
    StreamExchange(StreamExchangePlan),
    /// The rows a stream task receives on `edge` from every task of the
    /// stage before it: a leaf of a stream plan fragment, where the
    /// fragmenter cut the plan at a [`PhysNode::StreamExchange`]. Which
    /// senders a task reads is task data, as for
    /// [`PhysNode::ExchangeSource`].
    StreamExchangeSource {
        /// The edge read.
        edge: EdgeId,
        /// The key columns the rows were routed by (their key groups are
        /// this task's), as the exchange's `keys`.
        keys: Vec<usize>,
        /// The exchange's columns.
        schema: SchemaRef,
    },
    /// The rows of a shared plan, under the reader's attribute ids.
    SharedRead {
        /// The plan read.
        id: SharedId,
        /// The attribute id of each of its output columns here.
        layout: Vec<AttrId>,
    },
    /// A recursive common table expression: `anchor` runs once, then
    /// `recursive` runs round after round, reading in its
    /// [`PhysNode::LoopRef`] (the same `id`) the rows the previous round
    /// produced, until a round is empty or a limit is reached. The node's
    /// rows are the anchor's and then every round's, in order.
    UnionLoop {
        /// Ties the node to its [`PhysNode::LoopRef`]s.
        id: u32,
        /// The non-recursive term.
        anchor: Box<PhysNode>,
        /// The recursive term.
        recursive: Box<PhysNode>,
        /// The attribute of each output column.
        layout: Vec<AttrId>,
        /// Whether each output column may be null (the anchor's or the
        /// recursive term's may be).
        nullable: Vec<bool>,
        /// The bounds on the loop.
        limits: LoopLimits,
    },
    /// The previous round of the enclosing [`PhysNode::UnionLoop`] with the
    /// same `id`, under the reader's attribute ids.
    LoopRef {
        /// The loop read.
        id: u32,
        /// The attribute id of each of its output columns here.
        layout: Vec<AttrId>,
    },
    /// A source's change feed between two versions (`ivm_v1`).
    StreamDeltaScan(Box<StreamDeltaScanPlan>),
    /// The n-way delta join on one key tuple (`ivm_v1`).
    StreamDeltaJoin(StreamDeltaJoinPlan),
    /// An outer, semi, anti or existence join of two change streams (`ivm_match_join_v1`).
    StreamMatchJoin(StreamMatchJoinPlan),
    /// The as-of join of two change streams (`ivm_asof_join_v1`).
    StreamAsOfJoin(StreamAsOfJoinPlan),
    /// A recursive common table expression over change streams (`ivm_loop_v1`).
    StreamDeltaLoop(StreamDeltaLoopPlan),
    /// An incremental aggregate of invertible accumulators: of an incremental view (`ivm_v1`), or
    /// of a streaming query, whose plan is never encoded.
    StreamIncAggregate(StreamAggregatePlan),
    /// Weight counts per distinct row (`ivm_v1`).
    StreamDistinct(StreamDistinctPlan),
    /// An aggregate recomputed per touched group from its stored input (`ivm_v1`).
    StreamRecomputeGroups(StreamAggregatePlan),
    /// A streaming query's source (`stream_source`).
    StreamSource(StreamSourcePlan),
    /// The event time and watermark of a stream (`stream_watermark_v1`).
    StreamWatermark(StreamWatermarkPlan),
    /// The join of two append-only streams (`stream_join_v1`).
    StreamSymmetricJoin(Box<StreamSymmetricJoinPlan>),
    /// The first row of each key of an append-only stream (`stream_dedup_v1`).
    StreamDedup(StreamDedupPlan),
    /// The first rows of an append-only stream over the query's life (`stream_limit_v1`).
    StreamLimit(StreamLimitPlan),
    /// The top rows of each partition of a stream (`stream_topn_v1`).
    StreamTopN(StreamTopNPlan),
    /// A processing-time join with a lookup source (`lookup_join_v1`, see [`StreamLookupJoinPlan`]).
    StreamLookupJoin(Box<StreamLookupJoinPlan>),
    /// Window functions over the partitions of a stream (`stream_window_v1`).
    StreamWindow(StreamWindowPlan),
}

/// The bounds on a [`PhysNode::UnionLoop`], decided at planning from the
/// configuration, `MAX RECURSION LEVEL` and a pushed `LIMIT`: the operator
/// never reads session state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopLimits {
    /// The most rounds after the anchor (`spark.sql.cteRecursionLevelLimit`
    /// or `MAX RECURSION LEVEL`).
    pub level: u32,
    /// The most rows the loop may produce
    /// (`spark.sql.cteRecursionRowLimit`).
    pub rows: u64,
    /// A `LIMIT` above the loop: the loop stops once it has produced this
    /// many rows, and neither bound above applies to the rows past it.
    pub pushed_limit: Option<u64>,
}

/// A table scan.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanNode {
    /// The scan's number in its plan.
    pub id: ScanId,
    /// The resolved scan: source, output attributes, pinned version.
    pub scan: Scan,
    /// The table columns read, in output order.
    pub projection: Vec<ColumnPath>,
    /// A filter pushed into the scan.
    pub filter: Option<ScanFilter>,
    /// The runtime filters joins above publish to this scan.
    pub runtime_filters: Vec<ScanRuntimeFilter>,
    /// The runtime filters' row-stage settings.
    pub row_stage: RowStageSettings,
    /// Whether the output ends in the row id (file, then position) that a
    /// [`PhysNode::LateFetch`] above reads.
    pub row_id: bool,
    /// The scan's decision, when it decides once (a Python data source, a table its catalog plans): the plan holds the id of the
    /// bound scan in the query's resolver, never the scan.
    pub decided: Option<Box<crate::operators::DecidedScan>>,
}

/// A range source: `range(start, end, step, numSlices)` (Spark's `Range`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeNode {
    /// First value (inclusive).
    pub start: i64,
    /// End (exclusive).
    pub end: i64,
    /// Step (never zero).
    pub step: i64,
    /// The partition count, when `numSlices` was written. `None` means the
    /// task's default parallelism decides at execution; the fragment never
    /// stores a count it did not get from `numSlices`.
    pub num_slices: Option<u32>,
    /// The output attribute.
    pub output: AttrId,
}

/// A filter pushed into a scan, over the table schema.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanFilter {
    /// The attribute of each table column.
    pub layout: Vec<AttrId>,
    /// The predicate.
    pub predicate: Arc<Expr>,
    /// The scan applies it exactly, so the plan has no `Filter` above the
    /// scan. Instantiation checks the scan still does.
    pub exact: bool,
}

/// A runtime filter as the scan it filters sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanRuntimeFilter {
    /// The filter.
    pub id: FilterId,
    /// The table column it filters.
    pub column: ColumnPath,
    /// The type of the join key it is collected from.
    pub key_type: DataType,
    /// Whether it is Spark's dynamic partition pruning filter (VS-1 note
    /// §4 item 2): under a raising read prefix the scan prunes partitions
    /// by it only when set (`RuntimeFilters::mark_spark_dpp`). Codec
    /// feature `spark_dpp_filter`.
    pub spark_dpp: bool,
}

/// A runtime filter as the join that collects it sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinFilterPlan {
    /// The filter.
    pub id: FilterId,
    /// The join key it is collected from (an index into the keys).
    pub key: usize,
    /// What the build collects.
    pub options: KeyFilterOptions,
    /// A build column (an index into the build input) the filter is
    /// collected from instead of a key: a bound from a comparison conjunct
    /// of the residual (`probe_col < build_col`, design P3-0.3.1 D2), whose
    /// [`KeyFilterOptions::side`] keeps one end. `key` is then unused (0).
    /// Codec feature `join_filter_bound`.
    pub column: Option<usize>,
}

/// One output column of a [`PhysNode::Project`].
#[derive(Debug, Clone, PartialEq)]
pub enum ProjectItemPlan {
    /// An input column, optionally renamed.
    Column {
        /// Its index in the input.
        index: usize,
        /// The output name; the input's by default.
        name: Option<String>,
    },
    /// A computed column.
    Expr {
        /// The output name.
        name: String,
        /// The value.
        expr: Arc<Expr>,
    },
    /// A column of nulls in the Arrow type of an input column (the cell an
    /// expansion nulls).
    NullOf {
        /// The input column whose type it takes.
        index: usize,
        /// The output name.
        name: String,
    },
}

/// Scalar or `EXISTS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryValueKind {
    /// The first column of at most one row; NULL without a row.
    Scalar,
    /// Whether the subquery returns a row.
    Exists,
}

/// An uncorrelated subquery, run before the node that reads its value.
#[derive(Debug, Clone, PartialEq)]
pub struct SubqueryPlan {
    /// Its id; expressions read the value as [`SubqueryId::attr`].
    pub id: SubqueryId,
    /// Scalar or `EXISTS`.
    pub kind: SubqueryValueKind,
    /// The value's type.
    pub data_type: DataType,
    /// The subquery (one column for a scalar subquery).
    pub plan: PhysNode,
    /// The span of SQL text the subquery was written at: a second row of a scalar subquery
    /// raises its error there (Spark's `ScalarSubquery` query context).
    pub site: Option<ErrorSite>,
}

/// The keys and aggregates of a [`PhysNode::Aggregate`] (the
/// [`AggregateSpec`](crate::aggregate::AggregateSpec) without its
/// worker resources).
#[derive(Debug, Clone, PartialEq)]
pub struct AggregatePlan {
    /// Grouping key columns of the input.
    pub group_by: Vec<usize>,
    /// The aggregates.
    pub aggregates: Vec<AggregateExpr>,
    /// Which aggregates are `DISTINCT`, one flag per aggregate.
    pub distinct: Vec<bool>,
    /// Final results or partial states.
    pub output: AggregateOutput,
    /// [`AggregateSpec::unsorted_map_keys_from`](crate::aggregate::AggregateSpec):
    /// set on the phases of a `DISTINCT` aggregate whose arguments hold a map
    /// and are grouped by; `None` sorts every key's maps.
    pub unsorted_map_keys_from: Option<usize>,
    /// One output row per key over the whole input (a merged partial
    /// aggregate, design F-C2b): set by the planner on the plan that emits
    /// the merged rows. Only a [`HashAggregate`](crate::aggregate::HashAggregate)
    /// breaker keeps the promise (its finalize merges the drivers' tables and
    /// its disk phase the spilled runs by key); instantiation refuses any
    /// other lowering of such a plan, a flushing or bypassing
    /// [`PartialAggregate`](crate::aggregate::PartialAggregate) included.
    pub unique_keys: bool,
    /// The grouping key column (always `group_by[0]`, the only key) whose
    /// equal values may arrive in runs: the planner marks a sorted-runs
    /// candidate (design `P3-sortagg-morsel-runs.md` §1) and the scan below
    /// proves the runs at run time. A hint: ignoring it gives the same
    /// rows.
    pub sorted_key: Option<usize>,
}

/// The conjuncts of a join's residual filter, over probe then build
/// columns.
#[derive(Debug, Clone, PartialEq)]
pub struct Residual {
    /// The attribute of each probe column, then of each build column.
    pub layout: Vec<AttrId>,
    /// The conjuncts.
    pub conjuncts: Vec<Arc<Expr>>,
}

/// A hash join: `build` (the right input) builds the table `probe`
/// probes.
#[derive(Debug, Clone, PartialEq)]
pub struct HashJoinPlan {
    /// The probe input.
    pub probe: Box<PhysNode>,
    /// The build input.
    pub build: Box<PhysNode>,
    /// The join type.
    pub join_type: JoinType,
    /// Key columns of the probe input.
    pub probe_keys: Vec<usize>,
    /// Key columns of the build input.
    pub build_keys: Vec<usize>,
    /// Per key, whether NULLs match (`<=>`).
    pub null_safe: Vec<bool>,
    /// The non-equality conditions.
    pub residual: Option<Residual>,
    /// A left outer join that fails when a probe row matches more than
    /// once (a correlated scalar subquery without an aggregate). Only
    /// `LeftOuter` joins set it.
    pub single_match: bool,
    /// The build's rows are never output and the join reads nothing of
    /// them but their keys (a left semi, left anti or existence join
    /// without a residual condition), so the build may keep each key once
    /// (design P2-T166 §3.2). An executor that ignores it stores every row
    /// and returns the same result; this one does so for now.
    pub distinct_build: bool,
    /// The runtime filters the build publishes.
    pub runtime_filters: Vec<JoinFilterPlan>,
    /// Broadcast or partitioned.
    pub distribution: JoinDistribution,
    /// The rows of each probe batch the probe joins: a filter and a scan's
    /// runtime-filter row stage fused into it (design P2-E3 U2). `None`:
    /// every row.
    pub select: Option<ProbeSelect>,
}

/// What a hash probe keeps of each input batch before it joins it (design
/// P2-E3 U2): the predicate of a `Filter` that sat below it (with the
/// column-only projections between them) and the row stage of a
/// runtime-filtered scan below it, in the same pipeline through
/// column-only projections. The probe evaluates both over every input
/// batch and joins the selected rows by id, without a filtered copy. The
/// planner fuses only a predicate that cannot raise on a row, beside keys
/// and a residual that cannot either (ADR 0008 §6).
#[derive(Debug, Clone, PartialEq)]
pub struct ProbeSelect {
    /// The fused filter.
    pub filter: Option<ProbeFilter>,
    /// The scan whose row stage the probe runs.
    pub row_stage: Option<ProbeRowStage>,
    /// The column-only projection between the fused filter and the probe,
    /// fused too: the probe's input columns, as columns of the batches it
    /// receives (`None`: those batches as they are). The filter and the row
    /// stage see the batches received.
    pub columns: Option<Vec<ProbeColumn>>,
}

/// A probe input column read out of the batches the probe receives
/// ([`ProbeSelect::columns`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ProbeColumn {
    /// Its column in the batches received.
    pub index: usize,
    /// Its name in the probe input.
    pub name: String,
}

/// A filter fused into a hash probe ([`ProbeSelect::filter`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ProbeFilter {
    /// The attribute of each column of the batches the probe receives.
    pub layout: Vec<AttrId>,
    /// A boolean expression; NULL does not select a row.
    pub predicate: Arc<Expr>,
}

/// A scan's runtime-filter row stage run by a hash probe above it
/// ([`ProbeSelect::row_stage`]): the scan drops no row itself, and the
/// probe evaluates the stage the scan's driver built (same filters,
/// counters and switch-off).
#[derive(Debug, Clone, PartialEq)]
pub struct ProbeRowStage {
    /// The scan.
    pub scan: ScanId,
    /// Each runtime filter of the scan with its column in the probe input.
    pub columns: Vec<ProbeFilterColumn>,
}

/// A runtime filter's column in a hash probe's input.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ProbeFilterColumn {
    /// The filter.
    pub id: FilterId,
    /// Its column in the probe input.
    pub column: usize,
}

impl HashJoinPlan {
    /// Whether [`distinct_build`](Self::distinct_build) may be set: the
    /// join outputs no build rows and reads no build column but the keys
    /// (a left semi, left anti or existence join without a residual).
    #[must_use]
    pub fn distinct_build_allowed(&self) -> bool {
        self.residual.is_none()
            && matches!(
                self.join_type,
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::Existence
            )
    }
}

/// A sort-merge join: each input is sorted on its keys in hash buckets of
/// them, and the same bucket of the two is merged. Output is ordered within
/// a bucket only. Inputs arrive co-partitioned on the keys.
#[derive(Debug, Clone, PartialEq)]
pub struct SortMergeJoinPlan {
    /// The streamed (left) input.
    pub probe: Box<PhysNode>,
    /// The buffered (right) input.
    pub build: Box<PhysNode>,
    /// The join type; never `NullAwareAnti`.
    pub join_type: JoinType,
    /// Key columns of the streamed input.
    pub probe_keys: Vec<usize>,
    /// Key columns of the buffered input.
    pub build_keys: Vec<usize>,
    /// Per key, whether NULLs match (`<=>`).
    pub null_safe: Vec<bool>,
    /// The non-equality conditions.
    pub residual: Option<Residual>,
    /// A left outer join that fails when a left row matches more than once.
    pub single_match: bool,
    /// An as-of join (Spark 4.3): each left row with the nearest right row of its keys by
    /// these columns (codec feature `as_of_join`).
    pub as_of: Option<crate::join::AsOfMergeSpec>,
}

/// A nested-loop join over every pair of rows.
#[derive(Debug, Clone, PartialEq)]
pub struct NestedLoopPlan {
    /// The probe input.
    pub probe: Box<PhysNode>,
    /// The build input.
    pub build: Box<PhysNode>,
    /// The join type.
    pub join_type: JoinType,
    /// The join condition.
    pub residual: Option<Residual>,
    /// The local half of a split join (design P2-T052b, 2026-11-06): the
    /// build rows are not emitted here; once every probe row met them, the
    /// task publishes which ones matched as this value, and a
    /// [`PhysNode::UnmatchedBuild`] in a later stage emits them. `None`
    /// emits them here (one task, or one worker). Set only by the
    /// fragmenter, on a join that returns build rows over a broadcast.
    pub marks: Option<MarksId>,
    /// The probe input's columns, as the planner typed them, of a join that
    /// returns build rows: what a split of the join pads its build rows
    /// with ([`PlanSchemas::nested_loop_probes`]). `None` for other joins
    /// and in plans written without it.
    pub probe_schema: Option<SchemaRef>,
}

/// The second half of a split nested-loop join (design P2-T052b,
/// 2026-11-06): the build rows the join returns, read again from its
/// broadcast exchange in exchange order and chosen by the OR of the
/// bitmaps every task of the join's local stage published (task data,
/// [`TaskSpec::marks`](crate::physical::TaskSpec::marks)). Never matched
/// for right outer, full outer and right anti, matched for right semi;
/// padded with NULL probe columns for the outer joins. A leaf: the
/// exchange is cut once, for the join.
#[derive(Debug, Clone, PartialEq)]
pub struct UnmatchedBuildPlan {
    /// The bitmap.
    pub marks: MarksId,
    /// The join's type: right outer, full outer, right semi or right anti.
    pub join_type: JoinType,
    /// The join's broadcast build exchange.
    pub exchange: ExchangeId,
    /// The join's probe columns (the NULL padding of the outer joins).
    pub probe_schema: SchemaRef,
    /// The exchange's columns.
    pub build_schema: SchemaRef,
}

impl UnmatchedBuildPlan {
    /// Its output columns: the join's.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a join type that returns no build rows.
    pub fn schema(&self) -> crate::error::Result<SchemaRef> {
        if !self.join_type.builds_preserved() {
            return Err(crate::error::internal(format!(
                "the build rows of a nested-loop {:?} join, which returns none",
                self.join_type
            )));
        }
        crate::join::NestedLoopJoin::try_new(crate::join::NestedLoopSpec {
            join_type: self.join_type,
            probe_schema: Arc::clone(&self.probe_schema),
            build_schema: Arc::clone(&self.build_schema),
            filter: None,
            spill: None,
            publish: None,
        })
        .map(|j| j.schema())
    }
}

/// What a [`PhysNode::WriteFiles`] writes: the file format and its options
/// (secret references only, never inline secrets or URLs with
/// credentials), the store and directory, the job UUID naming its files,
/// and the file limits. Plain data: the same bytes on every worker, and
/// the sink is built at instantiation from `(self, task partition, task
/// attempt)`.
#[derive(Debug, Clone, PartialEq)]
pub struct WritePlan {
    /// The format name (for example `parquet`).
    pub format: String,
    /// The format options, as given (references only on the wire).
    pub options: BTreeMap<String, OptionValue>,
    /// The store id, as text.
    pub store: String,
    /// The target directory, as text.
    pub dir: String,
    /// The job UUID naming the write's files.
    pub job_uuid: String,
    /// `maxRecordsPerFile`; 0 means unlimited.
    pub max_records_per_file: u64,
    /// Roll over to a new file once this many bytes were produced; 0 means
    /// never.
    pub target_file_bytes: u64,
    /// Partition column indices into the writer's input, in `partitionBy`
    /// order (Spark's directory layout); empty for unpartitioned output.
    /// A partitioned write sorts its input by these columns directly
    /// below the writer.
    pub partition_by: Vec<usize>,
    /// The input columns whose Spark type their Arrow type doesn't say (an
    /// interval's fields), for the writer's footers and text forms.
    pub column_types: BTreeMap<usize, krishiv_types::DataType>,
    /// Bucketed output (Spark's `bucketBy`), or `None`.
    pub bucket: Option<BucketWrite>,
}

/// The bucketing of a write: Spark's `BucketSpec` after the planner computed each row's bucket id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketWrite {
    /// The input column (an `Int32`) holding each row's bucket id, `pmod(hash(bucket columns), n)`. It is not written
    /// to the files; a file holds one bucket and its name carries the id.
    pub column: usize,
    /// The input columns each bucket's rows are sorted by (`sortBy`), ascending.
    pub sort_by: Vec<usize>,
}

impl WritePlan {
    /// The schema of a write's result rows (`path`, `size`, `rows`): the
    /// commit message. It matches the file sink's result schema exactly.
    #[must_use]
    pub fn result_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("path", krishiv_types::DataType::String.to_arrow(), false),
            Field::new("size", DataType::Int64, false),
            Field::new("rows", DataType::Int64, false),
        ]))
    }

    /// The `EXPLAIN` detail (`<format> to <store>/<dir>`).
    #[must_use]
    pub fn describe(&self) -> String {
        format!("{} to {}/{}", self.format, self.store, self.dir)
    }
}

/// What a [`PhysNode::TableWrite`] asks of its table.
#[derive(Debug, Clone, PartialEq)]
pub enum TableWriteRequest {
    /// A write: [`TableProvider::writer`](crate::planner::TableProvider::writer).
    Write(WriteRequest),
    /// A copy-on-write rewrite: the [`rewriter`](crate::planner::RowLevelTable::rewriter)
    /// of the table's row-level table for the statement.
    RowLevel(RowLevelWrite),
}

impl TableWriteRequest {
    /// The schema of the rows the sink receives.
    #[must_use]
    pub fn input_schema(&self) -> &SchemaRef {
        match self {
            Self::Write(w) => &w.input_schema,
            Self::RowLevel(r) => &r.input_schema,
        }
    }

    /// The target as Spark's errors print it.
    #[must_use]
    pub fn table_name(&self) -> &str {
        match self {
            Self::Write(w) => &w.table_name,
            Self::RowLevel(r) => &r.table_name,
        }
    }

    /// The table as the planner pinned it.
    #[must_use]
    pub fn base(&self) -> &TableBase {
        match self {
            Self::Write(w) => &w.base,
            Self::RowLevel(r) => &r.base,
        }
    }

    /// What the statement read from its own target.
    #[must_use]
    pub fn read(&self) -> Option<&ReadContext> {
        match self {
            Self::Write(w) => w.read.as_ref(),
            Self::RowLevel(r) => r.read.as_ref(),
        }
    }
}

/// One call of a [`PhysNode::PythonEval`]: the resolved Python UDF call
/// (a `FunctionId::PythonUdf` function over expressions of the input) and
/// the attribute of the column it produces.
#[derive(Debug, Clone, PartialEq)]
pub struct PythonCallPlan {
    /// The call.
    pub call: Arc<Expr>,
    /// The attribute of its output column.
    pub output: AttrId,
}

/// The Python UDF of a relation node (design P3-T085 §3.1): a reference by
/// name and version (never the callable), the columns of its frames and its
/// declared result.
#[derive(Debug, Clone, PartialEq)]
pub struct PythonRelationPlan {
    /// The UDF.
    pub udf: krishiv_plan::PythonUdfRef,
    /// The frame columns of each side: one, two for a cogroup.
    pub sides: Vec<PythonFrameSide>,
    /// The declared result columns.
    pub output: Vec<PythonOutputColumn>,
}

/// The columns of one side's frames: a grouped kind's key columns first
/// (computed keys included, as many as the node has keys), then the side's
/// data columns, as Spark lays them out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonFrameSide {
    /// The input columns, in frame order.
    pub columns: Vec<usize>,
    /// Their names, as the UDF sees them.
    pub names: Vec<String>,
    /// Their Spark types.
    pub types: Vec<krishiv_types::DataType>,
}

/// The call of a [`PhysNode::PythonUdtf`]: Spark's `ArgumentMetadata`
/// (`EvalPythonUDTFExec`) plus the `TABLE` argument and the columns a
/// `LATERAL` call carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonUdtfPlan {
    /// Each argument's name, in call order (`None` for a positional one),
    /// the `TABLE` argument included: the scalar ones read the frame side's
    /// columns in order.
    pub arg_names: Vec<Option<String>>,
    /// The `TABLE` argument, if any.
    pub table: Option<PythonUdtfTable>,
    /// The input columns each result row leads with (a `LATERAL` call's
    /// left side), as the declared result's first columns.
    pub carried: Vec<usize>,
    /// `analyze`'s pickled `AnalyzeResult`.
    pub analyzed: Option<Vec<u8>>,
}

/// The `TABLE` argument of a [`PythonUdtfPlan`]: one struct column per row
/// (Spark's `CreateStruct(subquery.output)`), whose fields are input
/// columns: the table's (or `analyze`'s `select`), then the projected
/// `PARTITION BY` values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonUdtfTable {
    /// Its position among the arguments.
    pub position: usize,
    /// The struct's fields, as input columns.
    pub columns: Vec<usize>,
    /// The fields' names.
    pub names: Vec<String>,
    /// The fields that are `PARTITION BY` values (Spark's
    /// `partitionChildIndexes`).
    pub partition_child_indexes: Vec<usize>,
}

/// One declared result column of a Python relation node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonOutputColumn {
    /// The name.
    pub name: String,
    /// The Spark type.
    pub data_type: krishiv_types::DataType,
    /// Whether it may hold nulls.
    pub nullable: bool,
}

/// An executable plan as data: the root node, the schema of its result
/// batches, the printable tree and the expression environment. Hand it to
/// a [`Scheduler`](crate::Scheduler); [`instantiate`] builds the operators.
#[derive(Clone, PartialEq)]
pub struct PhysicalPlan {
    root: Arc<PhysNode>,
    shared: Vec<SharedPlan>,
    schema: SchemaRef,
    explain: ExplainNode,
    warnings: Vec<String>,
    env: ExprEnv,
    /// The scans planned under a security barrier, sorted (design `P3-E14-security-barrier.md`
    /// §6): coordinator-side, never in the plan codec, so a decoded plan has none.
    guarded: Vec<ScanId>,
    /// Predicate transfer's steps (F-39): this process only, never in the plan codec.
    transfers: Vec<TransferStep>,
}

/// The decisions of a plan's SDK connector scans, by scan.
pub type ConnectorDecisions =
    std::collections::BTreeMap<ScanId, Box<crate::operators::DecidedScan>>;

fn is_connector(s: &ScanNode) -> bool {
    matches!(s.scan.source, krishiv_plan::ReadSource::Connector { .. })
}

impl PhysicalPlan {
    /// A plan of `root`, whose result batches have `schema`, printed as
    /// `explain`, evaluating its expressions with `env`.
    pub fn new(root: PhysNode, schema: SchemaRef, explain: ExplainNode, env: ExprEnv) -> Self {
        Self {
            root: Arc::new(root),
            shared: Vec::new(),
            schema,
            explain,
            warnings: Vec::new(),
            env,
            guarded: Vec::new(),
            transfers: Vec::new(),
        }
    }

    /// The scans planned under a security barrier, sorted: the profile leaves their entries out,
    /// and instantiation withholds their errors. The plan codec does not carry them, so whoever
    /// runs a decoded plan restores them with [`PhysicalPlan::with_guarded_of`].
    pub fn guarded(&self) -> &[ScanId] {
        &self.guarded
    }

    /// The same plan with `guarded` as its guarded scans: the planner is the only writer.
    pub(crate) fn with_guarded(mut self, mut guarded: Vec<ScanId>) -> Self {
        guarded.sort_unstable();
        guarded.dedup();
        self.guarded = guarded;
        self
    }

    /// The same plan with the guarded scans of `planned`, the plan it was decoded from.
    #[must_use]
    pub fn with_guarded_of(mut self, planned: &Self) -> Self {
        self.guarded.clone_from(&planned.guarded);
        self
    }

    /// The same plan with no guarded scans: what a codec round trip gives, for comparing a
    /// decoded plan with the planned one.
    #[must_use]
    pub fn without_guarded(mut self) -> Self {
        self.guarded = Vec::new();
        self
    }

    /// The root node.
    pub fn root(&self) -> &PhysNode {
        &self.root
    }

    /// Whether a scan in any tree of the plan other than an SDK connector's decided once (a Python
    /// data source, a table its catalog plans): such a plan holds a bound scan of its query's resolver
    /// and cannot leave the process. A connector's decision goes to the tasks with its splits
    /// ([`PlannedConnectorScan`]), so its scan may.
    pub fn has_decided_scan(&self) -> bool {
        fn any(n: &PhysNode) -> bool {
            matches!(n, PhysNode::Scan(s) if s.decided.is_some() && !is_connector(s))
                || n.children().into_iter().any(any)
        }
        self.roots().any(any)
    }

    /// Takes the decisions of the plan's SDK connector scans out of it, by scan: what is left is the
    /// plan a worker decodes. [`Self::put_connector_decisions`] puts them back.
    pub fn take_connector_decisions(&mut self) -> ConnectorDecisions {
        let mut taken = ConnectorDecisions::new();
        self.for_each_connector_scan(&mut |s| {
            if let Some(decided) = s.decided.take() {
                taken.insert(s.id, decided);
            }
        });
        taken
    }

    /// Gives the plan's SDK connector scans the decisions of
    /// [`Self::take_connector_decisions`], for a plan that runs in the process that made them.
    pub fn put_connector_decisions(&mut self, decisions: &ConnectorDecisions) {
        self.for_each_connector_scan(&mut |s| s.decided = decisions.get(&s.id).cloned());
    }

    fn for_each_connector_scan<F: FnMut(&mut ScanNode)>(&mut self, f: &mut F) {
        fn walk<F: FnMut(&mut ScanNode)>(n: &mut PhysNode, f: &mut F) {
            if let PhysNode::Scan(s) = n
                && is_connector(s)
            {
                f(s);
            }
            for child in n.children_mut() {
                walk(child, f);
            }
        }
        for shared in &mut self.shared {
            walk(&mut shared.plan, f);
        }
        walk(Arc::make_mut(&mut self.root), f);
    }

    /// The plans [`PhysNode::SharedRead`]s read, inner first.
    pub fn shared(&self) -> &[SharedPlan] {
        &self.shared
    }

    /// Every tree of the plan: the shared plans in order, then the root. A
    /// walk over the plan's nodes starts here.
    pub fn roots(&self) -> impl Iterator<Item = &PhysNode> {
        self.shared
            .iter()
            .map(|s| &s.plan)
            .chain(std::iter::once(&*self.root))
    }

    /// The same plan reading `shared`, listed inner first.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if two shared plans have one id, or a node reads a
    /// shared plan that is not listed before it.
    pub fn with_shared(mut self, shared: Vec<SharedPlan>) -> Result<Self> {
        let mut known = std::collections::HashSet::with_capacity(shared.len());
        for s in &shared {
            check_shared_reads(&s.plan, &known)?;
            if !known.insert(s.id) {
                return Err(crate::error::internal(format!(
                    "two shared plans numbered {}",
                    s.id.0
                )));
            }
        }
        check_shared_reads(&self.root, &known)?;
        self.shared = shared;
        Ok(self)
    }

    /// The schema of the result batches: the logical plan's output names.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The printable tree of the root.
    pub fn explain(&self) -> &ExplainNode {
        &self.explain
    }

    /// The printable tree of the whole plan: as [`Self::explain`], with the
    /// shared plans printed first when there are any.
    #[must_use]
    pub fn explain_all(&self) -> ExplainNode {
        if self.shared.is_empty() && self.transfers.is_empty() {
            return self.explain.clone();
        }
        let mut children: Vec<ExplainNode> = self
            .shared
            .iter()
            .map(|s| shared_explain(s.id, s.explain.clone()))
            .collect();
        children.push(self.explain.clone());
        children.extend(self.transfers.iter().map(TransferStep::printed));
        ExplainNode::new(WITH_SHARED, "", children)
    }

    /// The expression environment.
    pub fn env(&self) -> &ExprEnv {
        &self.env
    }

    /// Warnings planning produced (an ignored hint, as Spark logs it).
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// The plan with its rows gathered into one partition (`Exchange(Single)`): a write
    /// over it runs its writer in one task with one driver, so it writes one file (Spark's
    /// `coalesce(1)`). On one worker the exchange itself moves no rows.
    #[must_use]
    pub fn gathered(self) -> Self {
        let root = Arc::unwrap_or_clone(self.root);
        let id = next_exchange_id(&root, &self.shared);
        Self {
            root: Arc::new(PhysNode::Exchange(ExchangePlan {
                id,
                input: Box::new(root),
                partitioning: Partitioning::Single,
                filters: Vec::new(),
                schema: Some(Arc::clone(&self.schema)),
            })),
            explain: ExplainNode::new("Exchange", "SinglePartition".to_owned(), vec![self.explain]),
            ..self
        }
    }

    /// The plan writing this plan's rows as the files `write` describes
    /// (`df.write`): its result is one row per file written (`path`,
    /// `size`, `rows`), the commit message. The worker it runs on builds
    /// the file sink at instantiation from `(write, task partition, task
    /// attempt)` with its own I/O context. The caller starts the write
    /// before (`DirectoryWrite::begin`) and commits it from the plan's
    /// result rows once the plan has run.
    ///
    /// A partitioned write (`write.partition_by`) sorts the rows by the
    /// partition columns directly below the writer (Spark's required
    /// ordering, in the existing spillable local sort), so each task keeps
    /// exactly one open file however many partitions it sees.
    ///
    /// The plan's root is a gather (`Exchange(Single)`) of the writer's
    /// rows: cut into stages, the writer runs in every task of its stage,
    /// each task writing the files its partition names.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if a partition column is out of range.
    pub fn into_write(self, write: WritePlan) -> Result<Self> {
        let fields = self.schema.fields();
        let mut names = Vec::with_capacity(write.partition_by.len());
        for &c in &write.partition_by {
            let Some(field) = fields.get(c) else {
                return Err(crate::error::internal(format!(
                    "partition column {c} is out of range"
                )));
            };
            names.push(field.name().as_str());
        }
        if let Some(b) = &write.bucket {
            for c in std::iter::once(&b.column).chain(&b.sort_by) {
                if *c >= fields.len() {
                    return Err(crate::error::internal(format!(
                        "bucket column {c} is out of range"
                    )));
                }
            }
        }
        let (root, explain) = if names.is_empty() && write.bucket.is_none() {
            (
                Arc::unwrap_or_clone(self.root),
                ExplainNode::new("WriteFiles", write.describe(), vec![self.explain]),
            )
        } else {
            // Spark's required ordering: the partition columns, then the bucket id, then the `sortBy` columns.
            let bucket_cols: Vec<usize> = write
                .bucket
                .iter()
                .flat_map(|b| std::iter::once(b.column).chain(b.sort_by.iter().copied()))
                .collect();
            let keys: Vec<SortKey> = write
                .partition_by
                .iter()
                .copied()
                .chain(bucket_cols.iter().copied())
                .map(SortKey::asc)
                .collect();
            let detail = format!(
                "[{}]",
                write
                    .partition_by
                    .iter()
                    .chain(&bucket_cols)
                    .filter_map(|&c| fields.get(c))
                    .map(|f| format!("{} ASC NULLS FIRST", f.name()))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            let sort = ExplainNode::new("Sort", detail, vec![self.explain]);
            let explain = ExplainNode::new(
                "WriteFiles",
                format!(
                    "{} partitioned by [{}]{}",
                    write.describe(),
                    names.join(", "),
                    write.bucket.as_ref().map_or_else(String::new, |b| format!(
                        " bucketed by column {}",
                        fields.get(b.column).map_or("?", |f| f.name().as_str())
                    ))
                ),
                vec![sort],
            );
            (
                PhysNode::Sort {
                    input: Box::new(Arc::unwrap_or_clone(self.root)),
                    keys,
                },
                explain,
            )
        };
        // The commit messages (one row per file) flow through a final
        // gather to whoever commits (design P2-T178 §2.5): on several
        // workers each task writes its own files; on one worker the gather
        // lowers into nothing.
        let next = next_exchange_id(&root, &self.shared);
        Ok(Self {
            schema: WritePlan::result_schema(),
            root: Arc::new(PhysNode::Exchange(ExchangePlan {
                id: next,
                input: Box::new(PhysNode::WriteFiles {
                    input: Box::new(root),
                    write: Some(write),
                }),
                partitioning: Partitioning::Single,
                filters: Vec::new(),
                schema: Some(WritePlan::result_schema()),
            })),
            shared: self.shared,
            explain,
            warnings: self.warnings,
            env: self.env,
            guarded: self.guarded,
            transfers: self.transfers,
        })
    }

    /// The plan writing this plan's rows into the table `table` names, as `request` asks
    /// ([`PhysNode::TableWrite`]): its result has no rows and no columns. The rows are gathered
    /// into one task first, so the table's sink commits once; on one worker the gather lowers
    /// into nothing. One task therefore writes every row: a table whose writes should spread
    /// over tasks (each writing files, one commit after) needs a commit step of its own.
    #[must_use]
    pub fn into_table_write(self, table: Scan, request: TableWriteRequest) -> Self {
        let root = Arc::unwrap_or_clone(self.root);
        let next = next_exchange_id(&root, &self.shared);
        let explain = ExplainNode::new(
            "TableWrite",
            format!(
                "{} ({})",
                request.table_name(),
                match &request {
                    TableWriteRequest::Write(w) => w.mode.operation().to_owned(),
                    TableWriteRequest::RowLevel(r) => r.op.name().to_owned(),
                }
            ),
            vec![self.explain],
        );
        let input_schema = Arc::clone(&self.schema);
        Self {
            schema: Arc::new(Schema::empty()),
            root: Arc::new(PhysNode::TableWrite {
                input: Box::new(PhysNode::Exchange(ExchangePlan {
                    id: next,
                    input: Box::new(root),
                    partitioning: Partitioning::Single,
                    filters: Vec::new(),
                    schema: Some(input_schema),
                })),
                table,
                request,
            }),
            shared: self.shared,
            explain,
            warnings: self.warnings,
            env: self.env,
            guarded: self.guarded,
            transfers: self.transfers,
        }
    }

    /// The same plan with `warnings` added.
    #[must_use]
    pub fn with_warnings(mut self, warnings: Vec<String>) -> Self {
        self.warnings.extend(warnings);
        self
    }
}

impl fmt::Debug for PhysicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PhysicalPlan")
            .field("schema", &self.schema)
            .field("explain", &self.explain.to_string())
            .field("warnings", &self.warnings)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for PhysicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.explain_all().fmt(f)
    }
}

/// The node [`PhysicalPlan::explain_all`] prints above a plan with shared
/// plans.
pub(crate) const WITH_SHARED: &str = "WithShared";
/// The node printed above a shared plan.
pub(crate) const SHARED_PLAN: &str = "SharedPlan";

fn shared_explain(id: SharedId, body: ExplainNode) -> ExplainNode {
    ExplainNode::new(SHARED_PLAN, format!("#{}", id.0), vec![body])
}
