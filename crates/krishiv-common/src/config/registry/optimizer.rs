// SPDX-License-Identifier: Apache-2.0
//! The config entries of the subquery shared-scan rules (P3 W1), the group-key code (P2b D2) and the
//! payload joins (P2b S5, A5).

use std::borrow::Cow;
use std::time::Duration;

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &SUBQUERY_AS_WINDOW,
    &SEMI_ANTI_JOIN_ORDER,
    &SEMI_JOIN_THROUGH_JOIN,
    &PRESERVED_SIDE_SEMI_JOIN,
    &JOIN_PRUNE_FIRST,
    &SHARE_REPEATED_SUBTREES,
    &SHARE_FILTERED_SCANS,
    &ROLLUP_FROM_PARENT,
    &ROLLUP_FINALIZE_PER_SET,
    &SHARE_LITERAL_INSTANCES,
    &DERIVED_KEYS_ABOVE,
    &TOPN_BELOW_PROJECT,
    &LATE_PAYLOAD_JOIN,
    &PAYLOAD_ABOVE_AGGREGATE,
    &METADATA_ANSWERS,
    &DISCOVER_KEYS,
    &DISCOVER_KEYS_TIMEOUT,
    &GROUP_KEY_CODE,
    &GROUP_KEY_CODE_MULTI_DIMENSION,
    &EXPERIMENTAL_GROUP_KEY_CODE_FORCE,
    &WINDOW_GROUP_LIMIT_THRESHOLD,
    &NDV_SAMPLING_ENABLED,
    &NDV_SAMPLING_ROWS,
    &NDV_SAMPLING_TIMEOUT,
    &PRE_AGGREGATE_EXPAND,
    &EAGER_AGGREGATION,
    &JOIN_ENUMERATOR,
    &JOIN_DP_LIMIT,
    &SHARE_CTE_INSTANCES,
];

/// Whether a correlated aggregate subquery over the outer block's own join runs as a window.
pub static SUBQUERY_AS_WINDOW: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.subqueryAsWindow",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Compute a correlated scalar aggregate subquery over the same relations and filters as \
          the outer block (TPC-H q17, q02) as a window over the outer join's rows, so the big \
          table is read once. Only `min`, `max` and exact decimal `avg` of non-floating, \
          non-collated keys qualify, and only when statistics say the rewrite pays. Results are \
          the same either way; `false` turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Whether a stack of semi/anti joins over one input runs its most selective join first.
pub static SEMI_ANTI_JOIN_ORDER: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.semiAntiJoinOrder",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Run the `LEFT SEMI` and `LEFT ANTI` joins stacked over one input (`EXISTS` and \
          `NOT EXISTS` subqueries of one block, TPC-H q21) in the order of their estimated \
          survivors, fewest first, instead of the order of the text, when their conditions \
          cannot raise, and only when every input is estimated from statistics. Results are the \
          same either way; `false` turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Whether a semi or anti join moves through inner joins to the input it reads.
pub static SEMI_JOIN_THROUGH_JOIN: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.semiJoinThroughJoin",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Move a `LEFT SEMI` or `LEFT ANTI` join (an `IN`, `NOT IN`, `EXISTS` or `NOT EXISTS` \
          subquery) whose condition reads one input of the inner joins below it to that input \
          (TPC-DS q70: `s_state IN (...)` runs on `store` instead of on the joined sales rows), \
          as Spark places it, but only when statistics say that input holds at most half the \
          rows the join reads where it is written. Results are the same either way; `false` \
          turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Whether the preserved side of an outer join is semi-joined to a filtered input an inner join
/// above joins it to.
pub static PRESERVED_SIDE_SEMI_JOIN: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.preservedSideSemiJoin",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Reduce the preserved side of a `LEFT` or `RIGHT OUTER JOIN` by a key-only semi join \
          with a filtered input that an inner join above joins to that side only (TPC-DS q40, \
          q80: sales joined to a filtered item or date range above `sales LEFT JOIN returns`), \
          so the hash join can build the reduced side instead of the whole outer side. Only \
          when statistics say the semi join keeps at most a quarter of the side. Results are \
          the same either way, except that an ANSI error Spark raises on a row the join above \
          drops (in the outer join's condition or a projection above it) is not raised; \
          `false` turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Whether the join orderer plans the block across a clustered composite-key edge before the
/// largest input, when that costs at most a few times the cheapest order.
pub static JOIN_PRUNE_FIRST: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.joinPruneFirst",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "In an inner-join tree whose largest input joins another input on two or more columns, \
          one of them clustered in the largest input's files (each row group spans at most a \
          sixteenth of the column's range), plan the inputs on the other side of that join \
          first and join the largest input to their result last, when the estimated cost is \
          at most 4 times the cheapest order's (TPC-DS q17, q25, q29). A composite-key \
          estimate cannot tell a foreign key from a many-to-many match, and the runtime filter \
          from the planned side then skips most of the largest input's row groups. Results \
          are the same either way; `false` turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Whether a subtree the main block and a subquery both read is computed once.
pub static SHARE_REPEATED_SUBTREES: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.shareRepeatedSubtrees",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Compute an uncorrelated subtree once when the main block reads it directly and a \
          subquery reads it again (TPC-H q11), and let both read the stored result. Needs \
          `krishiv.sql.optimizer.shareCteInstances`. Results are the same either way; `false` turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// A table scan read only by filters, two or more, is read once under the
/// disjunction of their predicates (`krishiv.optimizer.shareFilteredScans`).
pub static SHARE_FILTERED_SCANS: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.shareFilteredScans",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Read a table once when two or more filters are its only readers (TPC-DS q28): the rows \
          any of the filters keeps are stored, and each filter reads them. Only when statistics \
          say the filters keep at most a quarter of the table, and no predicate can raise. The stored \
          rows are charged to the query's memory and spill to disk under pressure. Needs \
          `krishiv.sql.optimizer.shareCteInstances`. Results are the same either way; `false` turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};

/// The grouping sets of a pre-aggregated expansion are each computed from
/// a computed parent set (`krishiv.optimizer.rollupFromParent`,
/// perf lever F-C2).
pub static ROLLUP_FROM_PARENT: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.rollupFromParent",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Compute each grouping set of a `ROLLUP`, `CUBE` or `GROUPING SETS` aggregate from the \
          already aggregated states of a finer set, instead of from every input row \
          (TPC-DS q67), when statistics say the finest set barely reduces its input. The sets read \
          by more than one coarser set are stored, charged to the query's memory and spilled to \
          disk under pressure. Needs `krishiv.sql.optimizer.shareCteInstances`. Results are the \
          same either way; `false` turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Each grouping set computed from its parent set is finalised on its own
/// rows, with no aggregate above the union of the sets
/// (`krishiv.optimizer.rollupFinalizePerSet`, perf lever F-C2b).
pub static ROLLUP_FINALIZE_PER_SET: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.rollupFinalizePerSet",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "When `krishiv.optimizer.rollupFromParent` computes the grouping sets from their parent \
          sets, aggregate each set to one row per group and compute the results row by row, \
          instead of merging the union of all sets again by every grouping key (TPC-DS q67). \
          Results are the same either way; `false` turns it off. The plan it builds needs workers \
          of 0.3.1 or later: set it to false while workers older than 0.3.1 are live.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Instances of one CTE that differ only in a group key compared with a
/// literal share one computation over all the literals
/// (`krishiv.optimizer.shareLiteralInstances`, perf-1 lever A).
pub static SHARE_LITERAL_INSTANCES: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.shareLiteralInstances",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal. Compute a CTE read several times with a different literal on one of its group \
          keys (TPC-DS q31's `d_qoy = 1`, `2`, `3`) once for all the literals (`d_qoy IN (1, 2, 3)`), \
          each reader keeping the groups of its own literal. Needs \
          `krishiv.sql.optimizer.shareCteInstances`. Results are the same either way; `false` turns it off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// A group key computed from other group keys moves above the aggregate
/// (`krishiv.optimizer.derivedKeysAbove`, P3-A part 2c).
pub static DERIVED_KEYS_ABOVE: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.derivedKeysAbove",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal. Let an aggregate that groups by a column and by expressions of it only \
          (ClickBench q36's `ClientIP, ClientIP - 1, ClientIP - 2`) group by the column alone and \
          compute the expressions from it above the aggregate, so the hash table holds one narrow \
          key instead of several. Applies only to deterministic built-in expressions that cannot \
          raise (or whose range statistics prove no overflow) over keys whose equality is identity. \
          Results are the same either way. On since its timed A/B (ClickBench q36: 0.82x).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: None,
};

/// A small top-N runs below the projection that computes its columns
/// (`krishiv.optimizer.topNBelowProject`).
pub static TOPN_BELOW_PROJECT: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.topNBelowProject",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal. Let `ORDER BY .. LIMIT n` over computed columns (a view that decodes a file's \
          raw timestamps) sort by the raw columns and compute the others for the `n` rows kept, so \
          the scan can skip data by the top-N's bound and fetch its other columns late. Applies \
          only to deterministic expressions that cannot raise, over a scan, for `n` up to \
          `krishiv.exec.lateFetch.maxRows`. Results are the same either way.",
    scope: Scope::Session,
    group: ConfigGroup::General,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// A dimension's payload joins above the semi and anti joins that never read it
/// (`krishiv.optimizer.latePayloadJoin`).
pub static LATE_PAYLOAD_JOIN: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.latePayloadJoin",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Join a dimension's payload columns (such as a name read only by the aggregate on top) \
          after the semi, anti and outer joins that never read them, and leave a semi join on the \
          dimension's keys where the join was, so those joins build and probe narrower rows. Applies \
          when statistics show the payload is wide and the dimension is the smaller side. Results \
          are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Whether a dimension's payload columns join above the aggregate that groups by them (P2b A5,
/// `krishiv.optimizer.payloadAboveAggregate`).
pub static PAYLOAD_ABOVE_AGGREGATE: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.payloadAboveAggregate",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal. Let an aggregate that groups by a dimension's key and its other columns \
          (TPC-H q10's customer and nation columns) group by the joining key of the other side \
          instead, and join the dimension above the aggregate, so the aggregate and the joins \
          below it hold narrow rows. Applies only where the dimension's key is proven unique \
          (the plan groups it, the table's statistics declare it, or a key count proved it: \
          `krishiv.optimizer.discoverKeys`), no aggregate argument can \
          raise or overflow, and statistics say the join keeps most rows. Results are the same \
          either way. On by default (TPC-H q10: 0.75x at SF100, 0.59x at SF1000).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: None,
};

/// Whether `count`, `min` and `max` over a whole table are answered from its metadata
/// (`krishiv.optimizer.metadataAnswers`, design 0.4 F5-MD).
pub static METADATA_ANSWERS: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.metadataAnswers",
    value_type: ValueType::Enum(&["off", "spark", "all"]),
    default: Some(ConfigValue::String(Cow::Borrowed("spark"))),
    doc: "Whether a query such as `SELECT count(*) FROM t`, without GROUP BY, is answered from the \
          table's metadata instead of a scan. `off`: always scan. `spark`: answer what Spark \
          with the same table format answers too. `all`: also other shapes the metadata can \
          answer, so a missing or damaged data file that Spark would report may go unnoticed. \
          The rows are the same for every value. It covers Parquet, Delta and Iceberg tables; \
          the queries answered per format and value are in the guide \
          (docs/guides/metadata-answers.md).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Whether the session counts a table's key columns to prove them unique (P2b A5 unit 2,
/// `krishiv.optimizer.discoverKeys`).
pub static DISCOVER_KEYS: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.discoverKeys",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal. Let the session prove a file table's key columns unique by reading them once \
          before the query runs, when `krishiv.optimizer.payloadAboveAggregate` needs that fact \
          for a join over plain files (TPC-H q10's `customer`). The answer is cached per file \
          version: a later query over the same files reads nothing. A count that runs out of \
          time or memory, or fails, proves nothing and the plan stays as it was. Results are the \
          same either way. On by default; set false to never read data before planning.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: None,
};

/// Time one query's key counts may take (`krishiv.optimizer.discoverKeys.timeout`).
pub static DISCOVER_KEYS_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.discoverKeys.timeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(std::time::Duration::from_secs(60))),
    doc: "The time one query's key counts (`krishiv.optimizer.discoverKeys`) may take together: \
          its tables are counted in turn, each with what the ones before it left. A count that \
          runs out of time proves nothing; it is tried again only by a query given more time.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: None,
};

/// Whether an aggregate's group keys from one dimension travel as one integer code (P2b D2).
pub static GROUP_KEY_CODE: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.groupKeyCode",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Internal. Let an aggregate whose group keys include several columns of one dimension \
          table (TPC-H q16's `p_brand, p_type, p_size`) group by one integer code made on the \
          dimension's side, and read the columns back from the dimension's distinct values above \
          the aggregate, so the joins below it carry the code instead of the columns. Applies only \
          when statistics say it pays. Results are the same either way. Off by default (one \
          coded dimension can cost more than it saves); \
          `krishiv.optimizer.groupKeyCodeMultiDimension` codes only aggregates with keys of two \
          or more dimensions.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: None,
};

/// Whether, with `krishiv.optimizer.groupKeyCode` off, the group-key code applies to an aggregate whose
/// keys come from two or more dimensions that qualify (P2b D2 §8).
pub static GROUP_KEY_CODE_MULTI_DIMENSION: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.groupKeyCodeMultiDimension",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Internal. With `krishiv.optimizer.groupKeyCode` off, still code the group keys of an \
          aggregate whose keys come from two or more dimension tables that each qualify (TPC-DS \
          q47's `item` and `store`), all of them in one pass; an aggregate with keys of one \
          dimension is left as it is, and so are dimensions with more than 100,000 groups or \
          inputs too small to pay. Has no effect when `krishiv.optimizer.groupKeyCode` is on. \
          Results are the same either way. Off until its default is decided (TPC-DS q47, q57 \
          about 0.8x wall; q24, q72 about 1.05x).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Experimental: the group-key code applies wherever the plan's shape qualifies, without the statistics test
/// (a measurement switch for P2b D2's timed A/B).
pub static EXPERIMENTAL_GROUP_KEY_CODE_FORCE: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.groupKeyCodeForce",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: apply `krishiv.optimizer.groupKeyCode` wherever an aggregate's shape qualifies, \
          also when a key's distinct count is a guess or the estimated ratios say it does not pay. \
          For measuring the rewrite; results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: None,
};

/// `spark.sql.optimizer.windowGroupLimitThreshold`.
pub static WINDOW_GROUP_LIMIT_THRESHOLD: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.optimizer.windowGroupLimitThreshold",
    value_type: ValueType::Int32 { min: -1 },
    default: Some(ConfigValue::Int(1000)),
    doc: "Highest rank a filter on row_number, rank or dense_rank may keep for the rows past it \
          in each window partition to be dropped before the window is evaluated (Spark's window \
          group limit); -1 turns it off. Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.optimizer.windowGroupLimitThreshold"),
};

/// Plan-time distinct-value samples (`krishiv.optimizer.ndvSampling.enabled`, P2-T164 U6).
pub static NDV_SAMPLING_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.ndvSampling.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Before a query is optimized, count the distinct values of the file columns an equality or IN \
          compares with values, when the files store no distinct count, from the first rows of the \
          table's files. The count steers join ordering and build-side choice; results are the same \
          either way. Samples are kept per file version.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Rows a distinct-value sample reads (`krishiv.optimizer.ndvSampling.rows`).
pub static NDV_SAMPLING_ROWS: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.ndvSampling.rows",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(131_072)),
    doc: "The most rows a distinct-value sample of a table reads, from its first files in order. A table \
          no larger than this is counted exactly.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Time a query's distinct-value samples may take (`krishiv.optimizer.ndvSampling.timeout`).
pub static NDV_SAMPLING_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.ndvSampling.timeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(5))),
    doc: "The time one query's distinct-value samples may take together: its tables are sampled \
          in turn, each with what the ones before it left. A table that runs out of time, or \
          gets none, keeps its default estimates; EXPLAIN COST and EXPLAIN VERBOSE say which \
          (\"Distinct-Value Samples\"). The row limit is what bounds a sample; this only guards \
          against slow storage, so that how fast the machine is does not decide the plan.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Grouping sets aggregate their input before the expansion
/// (`krishiv.optimizer.preAggregateExpand`).
pub static PRE_AGGREGATE_EXPAND: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.preAggregateExpand",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Where an aggregate reads an expansion (GROUP BY ROLLUP, CUBE and GROUPING SETS, and the \
          rewrite of several DISTINCT calls), aggregate the input rows into their finest groups before \
          each row is repeated once per projection, and merge those groups' states per projection. \
          Only calls whose result cannot depend on row order are moved; it runs with \
          krishiv.optimizer.eagerAggregation. Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Eager aggregation below joins (`krishiv.optimizer.eagerAggregation`).
pub static EAGER_AGGREGATION: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.eagerAggregation",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Run an aggregate's calls below a join and merge their states above it, when statistics \
          show the join keeps most rows and the join keys group them well. Only calls whose \
          result cannot depend on row order or raise on a row the join would drop are moved. \
          Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Join enumerator (`krishiv.optimizer.joinEnumerator`).
pub static JOIN_ENUMERATOR: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.joinEnumerator",
    value_type: ValueType::Enum(&["dpsub", "greedy"]),
    default: Some(ConfigValue::String(Cow::Borrowed("dpsub"))),
    doc: "How the join optimizer orders each tree of inner joins. `dpsub`: dynamic programming \
          over every split of every subset of the inputs, for trees of at most \
          `krishiv.optimizer.joinDpLimit` inputs, greedy above. `greedy`: always join the connected \
          pair with the fewest result rows. Results are the same either way; for comparing plans \
          and planning time.",
    scope: Scope::Session,
    version_added: "0.1.0",
    spark_alias: None,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
};

/// `krishiv.optimizer.joinDpLimit`.
pub static JOIN_DP_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.joinDpLimit",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(10)),
    doc: "Most inputs of an inner-join tree the `dpsub` join enumerator plans exactly; larger \
          trees are planned greedily. Values above 14 count as 14: the work grows as 3 to the \
          power of the inputs. Results are the same either way.",
    scope: Scope::Session,
    version_added: "0.1.0",
    spark_alias: None,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
};

/// `krishiv.sql.optimizer.shareCteInstances`.
pub static SHARE_CTE_INSTANCES: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.optimizer.shareCteInstances",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Compute a deterministic CTE body once per query when two or more references to it are \
          identical after optimization and the body holds a pipeline breaker (an aggregate, join, \
          window, sort, distinct or set operation); every reference reads the one result. A group \
          is kept as separate copies when a runtime filter reaches one of its members. Results \
          are the same either way. Nondeterministic CTE bodies referenced twice or more are \
          always computed once, as Spark does: this switch does not affect them.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};
