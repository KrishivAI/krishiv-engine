// SPDX-License-Identifier: Apache-2.0
// Row types of the engine console API (`/api/internal/*`). Step 3 of the shared-UI note replaces them with types
// generated from `krishiv.admin.v1`.

export interface Query {
  query_id: string;
  /** The session the query ran in; only the lists carry it, and a row stored before a restart has none. */
  session_id?: string | null;
  state: string;
  principal?: string;
  /** What the client of the query's session said it is; a server console only. */
  client_type?: string | null;
  /** The session's tags and the request's (a request tag has an empty value). */
  tags?: Record<string, string> | null;
  statement_class?: string | null;
  query_text?: string | null;
  query_text_truncated?: boolean;
  submitted_at?: number;
  ended_at?: number | null;
  wall_ns?: number | null;
  cpu_ns?: number | null;
  peak_memory_bytes?: number | null;
  rows_produced?: number | null;
  bytes_read?: number | null;
  bytes_written?: number | null;
  spill_bytes?: number | null;
  error_class?: string | null;
  cancel_reason?: string | null;
  rows_read?: number | null;
  workers?: number | null;
  hints?: AdvisorHint[] | null;
}

/** One advisor hint (the same code, node, operator and message as EXPLAIN ANALYZE and system.queries). */
export interface AdvisorHint {
  code: string;
  node_id: number | null;
  operator_id: number | null;
  message: string;
}

export interface Operator {
  operator_id: number;
  /** The plan node the operator runs (`plan[].id`); several operators can share one. */
  node_id?: number | null;
  name: string;
  role?: string;
  drivers?: number;
  rows_in?: number;
  rows_out?: number;
  compute_ns?: number;
  blocked_io_ns?: number;
  blocked_memory_ns?: number;
  blocked_sink_ns?: number;
  peak_reserved_bytes?: number;
  spilled_bytes?: number;
}

/**
 * One node of a stored plan (the profile's `plan`); `children` index the array. A heading has no id. The
 * server sends no other member: a node's detail text can hold the statement's literals.
 */
export interface PlanNode {
  id: number | null;
  name: string;
  children: number[];
}

export interface QueryDetail {
  query: Query;
  operators: Operator[];
  hot_operator: { operator_id: number; operator: string; compute_ns: number } | null;
  /** The plan tree, when the source keeps one for the query. */
  plan?: PlanNode[] | null;
  /** The query has ended and its plan is not stored yet but can still arrive: ask again. */
  plan_pending?: boolean;
  /** Another session ran a query under this id; operator rows name no session, so none are given. */
  operators_withheld?: boolean;
}

export interface CacheRow {
  worker_id?: string;
  cache: string;
  entries: number;
  bytes: number;
  capacity_bytes?: number | null;
  hits: number;
  misses: number;
  hit_rate: number | null;
}

export interface Health {
  version: string;
  /** Which console this is; absent from a server older than the modes. */
  mode?: "server" | "embedded" | "profiles";
  /** The one session an `embedded` console shows. */
  session_id?: string | null;
  /** The caller's role (`viewer`, `operator`, `admin`); absent or null when the server does not say. */
  role?: string | null;
  uptime_seconds: number;
  workers: number;
  running_queries: number;
  queued_queries: number;
  memory: { reserved_bytes: number; peak_bytes: number; limit_bytes: number | null } | null;
  spill_bytes_total: number;
  caches: CacheRow[];
}

/** One row of `system.sessions`; times are microseconds since the epoch. */
export interface Session {
  session_id: string;
  principal: string;
  client_user_id?: string | null;
  client_type?: string | null;
  transport: string;
  /** `active`, or how it ended: `closed`, `expired`, `killed`. */
  state: string;
  created_at: number;
  last_active_at: number;
  closed_at?: number | null;
  close_reason?: string | null;
  idle_timeout_ms?: number | null;
  current_catalog: string;
  current_namespace: string;
  tags?: Record<string, string> | null;
  queries_running: number;
  queries_started: number;
  delegated_by?: string | null;
  /** `false` on the session the console's editor runs in, which the console cannot end. */
  endable?: boolean | null;
}

/** One row of `system.streams`; times are microseconds since the epoch, a metric not measured yet is absent or null. */
export interface Stream {
  stream_id: string;
  name?: string | null;
  /** The owner; absent in an embedded view, whose link does not name it. */
  principal?: string | null;
  /** `starting`, `running`, `stopped` or `failed`. */
  state: string;
  started_at: number;
  last_progress_at?: number | null;
  /** `at_least_once` or `exactly_once`. */
  delivery_guarantee: string;
  source_lag?: number | null;
  watermark_lag_ms?: number | null;
  input_rows_per_sec?: number | null;
  epoch_latency_ms?: number | null;
  last_checkpoint_at?: number | null;
  checkpoint_duration_ms?: number | null;
  checkpoint_size_bytes?: number | null;
  checkpoint_alignment_ms?: number | null;
  /** The share of time the slowest operator was blocked on its output, 0 to 1. */
  backpressure_ratio?: number | null;
  state_size_bytes?: number | null;
  late_rows_dropped: number;
  error?: string | null;
  /** The class of `error`; an embedded view gets it without the text. */
  error_class?: string | null;
  /** How far the newest committed output is behind now, in milliseconds. */
  freshness_ms?: number | null;
  /** The share of the backfill that is done, 0 to 1; absent for a stream that is not backfilling. */
  backfill_ratio?: number | null;
  /** The state advisor's suggestion, when it has one. */
  state_hint?: string | null;
  /** The pipeline the stream was started from; null when none (the page then shows no pipeline link). */
  pipeline?: string | null;
}

/** One row of `system.resource_groups`; a group's counters include its subgroups'. */
export interface ResourceGroup {
  group_id: string;
  parent_id?: string | null;
  /** `active`, or `removed` while a group taken out of the configuration still holds queries. */
  state: string;
  scheduling_policy: string;
  scheduling_weight: number;
  priority: number;
  workload_class: string;
  hard_concurrency_limit: number;
  max_queued: number;
  soft_memory_limit_bytes?: number | null;
  per_query_memory_limit_bytes?: number | null;
  scan_quota_bytes?: number | null;
  scan_quota_period_s?: number | null;
  running: number;
  queued: number;
  memory_reserved_bytes: number;
  scan_bytes_in_window?: number | null;
  scan_window_resets_at?: number | null;
}

/** One partition-column suggestion for a table (`system.partition_advice`). */
export interface AdvisedColumn {
  /** 1 is the table's best suggestion. */
  rank: number;
  column_name: string;
  /** How many of the table's queries filtered on the column by equality. */
  column_queries: number;
  /** The column's distinct values: the partitions the table would have. */
  partitions: number;
  /** The share of the bytes the table's queries read that partitioning by the column is expected to skip. */
  pruned_fraction: number;
}

/** A table the query history has partition advice for; `columns` by rank. */
export interface TableAdvice {
  table_name: string;
  /** The finished queries in the history that read the table. */
  table_queries: number;
  columns: AdvisedColumn[];
}

export interface MemoryRow {
  worker_id?: string;
  path: string;
  parent: string | null;
  kind: string;
  query_id?: string | null;
  reserved_bytes: number;
  peak_bytes: number;
  limit_bytes: number | null;
  spillable: boolean;
}

/** The Python UDF workers of one principal and session. */
export interface UdfWorkerOwner {
  principal: string;
  session_id: string;
  tenant: string | null;
  /** Live workers: idle, running a call or starting. */
  live: number;
  /** Those of them that run a call or are starting. */
  busy: number;
}

/** A server's Python UDF worker pool (`/api/internal/udf-workers`); the owners with the most workers first. */
export interface UdfPool {
  live: number;
  busy: number;
  max_total: number;
  max_per_session: number;
  max_per_tenant: number;
  owners: UdfWorkerOwner[];
  truncated: boolean;
}

export interface Compare {
  a: Query;
  b: Query;
  delta: Record<string, number>;
}

export interface CatalogItem {
  name: string;
  data_type?: string;
  comment?: string;
  is_temporary?: boolean;
}

export interface Setting {
  key: string;
  value: string;
  redacted: boolean;
  /** The Spark name the setting also answers to, when it has one. */
  spark_key?: string | null;
}

export interface Environment {
  version: string;
  settings: Setting[];
}

export interface SqlRun {
  state: "running" | "finished" | "failed" | "cancelled";
  columns?: string[];
  rows?: unknown[][];
  truncated?: boolean;
  error?: string;
  error_class?: string;
  query_id?: string;
  session_id?: string;
}

/**
 * One row of `system.materialized_views` (T051b, design/0.4-console-streams-mvs.md §5); times are microseconds since
 * the epoch. The `*_reason_text` fields hold the server's wording (the same as EXPLAIN INCREMENTAL); the console never
 * maps a reason id to text.
 */
export interface MaterializedView {
  /** The three-part name. */
  name: string;
  pipeline?: string | null;
  /** `fresh`, `stale`, `refreshing` or `failed`. */
  state: string;
  /** How the next refresh is planned: `incremental` or `full`. */
  refresh_mode: string;
  last_refresh_at?: number | null;
  /** `incremental` or `full`. */
  last_refresh_kind?: string | null;
  /** A stable id. */
  last_refresh_reason?: string | null;
  last_refresh_reason_text?: string | null;
  freshness_lag_ms?: number | null;
  /** The three-part names of the tables and MVs it reads. */
  sources: string[];
  row_count?: number | null;
  size_bytes?: number | null;
  /** The class of a failed last refresh. */
  error_class?: string | null;
  error?: string | null;
}

/** One MV with the MVs that read it (`GET /api/internal/mvs/{name}`). */
export interface MaterializedViewDetail extends MaterializedView {
  /** The three-part names of the MVs whose `sources` contain this one. */
  downstream: string[];
}

/** One row of `system.mv_refreshes`, newest first. */
export interface MvRefresh {
  mv_name: string;
  refresh_id: string;
  started_at: number;
  finished_at?: number | null;
  /** `incremental` or `full`. */
  kind: string;
  /** A stable id. */
  reason: string;
  reason_text?: string | null;
  rows_inserted?: number | null;
  rows_deleted?: number | null;
  duration_ms?: number | null;
  /** The class of a failed refresh. */
  error_class?: string | null;
  error?: string | null;
}

/**
 * One pipeline with its members (`GET /api/internal/pipelines/{name}`): the row of `system.pipelines`. Neither it
 * nor a run holds a stored source or an option value.
 */
export interface PipelineDetail {
  pipeline_id: string;
  name: string;
  /** What identifies it besides its id: its storage location, or its name. */
  key?: string | null;
  owner: string;
  /** `active`, `paused` or `stopped`. */
  state: string;
  deployment_version?: number | null;
  graph_fingerprint?: string | null;
  member_count: number;
  /** Members whose last refresh is more than 100 deployment versions old. */
  stale_members?: number | null;
  last_run_id?: string | null;
  /** A run's status, see [`PipelineRun`]. */
  last_run_status?: string | null;
  last_run_ended_at?: number | null;
  last_epoch?: number | null;
  created_at?: number | null;
  updated_at?: number | null;
  /** After an owner transfer: the new owner, who alone may resume the pipeline. */
  awaiting_owner?: string | null;
  members: PipelineMember[];
}

/** One member of a pipeline: a materialized view, a streaming table or a stream. */
export interface PipelineMember {
  /** The three-part name, or the stream's name (its id when it has none). */
  name: string;
  /** `mv`, `streaming_table` or `stream`. */
  kind: string;
  /** The state of the MV or the stream; null when it has none yet. */
  state?: string | null;
}

/** One row of `system.pipeline_runs`, newest first. */
export interface PipelineRun {
  run_id: string;
  deployment_version?: number | null;
  /** `manual`, `schedule`, `sdp` or `admin`. */
  trigger: string;
  triggered_by?: string | null;
  run_as?: string | null;
  started_at?: number | null;
  finished_at?: number | null;
  /** `queued`, `running`, `succeeded`, `failed` or `cancelled`. */
  status: string;
  error_class?: string | null;
  sqlstate?: string | null;
  epoch?: number | null;
  members: PipelineRunMember[];
}

/** What a run did to one member. */
export interface PipelineRunMember {
  name: string;
  outcome: string;
  /** The member's refresh record (`MvRefresh.refresh_id`). */
  refresh_id?: string | null;
}
