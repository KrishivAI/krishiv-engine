// SPDX-License-Identifier: Apache-2.0
import type { Backend, PipelineBackend } from "./backend.js";
import { KrishivError } from "./errors.js";

/** Which pipeline a call is about: exactly one of its storage location, its name and its id. */
export type PipelineKey = { storage: string } | { name: string } | { id: string };

/** A pipeline whose members are given as SQL text instead of files. */
export interface PipelineDefinition {
  /** The storage location, which identifies the pipeline: the same location is the same pipeline. */
  storage: string;
  /** `CREATE MATERIALIZED VIEW`, `CREATE STREAMING TABLE`, `CREATE TEMPORARY VIEW` and `CREATE FLOW` statements. */
  sql: string;
  /** The display name; the storage location by default. */
  name?: string;
  /** The catalog of unqualified dataset names; the session's by default. */
  catalog?: string;
  /** The database of unqualified dataset names; the session's by default. */
  database?: string;
  /** SQL configuration of every member. */
  configuration?: Record<string, string>;
}

/** Which datasets a run refreshes. Without any of these, a run refreshes every dataset. */
export interface PipelineSelection {
  /** Datasets to refresh. The datasets that read them are refreshed too. */
  refresh?: string[];
  /** Datasets to recompute from their sources, and the datasets that read them to refresh. */
  fullRefresh?: string[];
  /** Recompute every dataset from its sources. */
  fullRefreshAll?: boolean;
  /** Accept a change that loses the state or data of a dataset. */
  force?: boolean;
  /** Cancels the run. */
  signal?: AbortSignal;
}

export interface PipelineRunOptions extends PipelineSelection {
  /** Called with each event of the run, in order, before `run` resolves. A throw cancels the run and rejects it. */
  onEvent?: (event: PipelineEvent) => void;
}

/** Something that happened to a dataset during a run. */
export interface PipelineEvent {
  /** The dataset, or `null` for an event of the whole pipeline. */
  member: string | null;
  message: string;
}

/** The AUTO CDC flow that writes a dataset. */
export interface AutoCdcPlan {
  /** 1 keeps the newest state of each key, 2 its history. */
  scdType: number;
  /** The second table the flow makes and writes, beside the dataset. */
  helperTable: string;
  keys: string[];
  /** The SQL text that orders the changes of a key, `null` when it was not given as text. */
  sequenceBy: string | null;
}

/** What a run does, or would do, to one dataset. */
export interface MemberPlan {
  name: string;
  /** How the dataset differs from the deployed version. */
  change: string;
  /** What happens to the state of a changed dataset, `null` for an unchanged one. */
  decision: string | null;
  /** The effect on the next refresh. */
  effect: string;
  /** Why the next refresh is expected to recompute the dataset, if it is. */
  refreshReasons: string[];
  lints: string[];
  /** The schema as Spark's schema JSON, `null` for a removed dataset. */
  schema: unknown;
  /** Whether it is refreshed only because it reads a selected dataset. */
  downstream: boolean;
  /** Whether it runs a function or a data source a user wrote, directly or in a view it reads. */
  userCode: boolean;
  /** Whether an AUTO CDC flow writes it. */
  autoCdc: boolean;
  /** That flow, `null` without one or when nothing is known of the dataset. */
  autoCdcFlow: AutoCdcPlan | null;
  /** The actions of the checks its table properties declare. The checks are not evaluated yet. */
  checkActions: string[];
  /** What it uses outside the catalog: formats read by path, the format of a sink, scopes of secrets. */
  connections: string[];
}

export interface PipelinePlan {
  /** `null` for a dry run of a pipeline that does not exist yet. */
  pipelineId: string | null;
  /** The deployed version, `null` when nothing is deployed. */
  version: number | null;
  members: MemberPlan[];
}

export interface PipelineRunResult {
  runId: string;
  status: string;
  plan: PipelinePlan;
}

/** What a run did to one dataset. */
export interface MemberRun {
  member: string;
  status: string;
  refreshId: string | null;
  /** What the refresh was: `initial`, `incremental` or `full`; `null` when the record does not say. */
  refreshKind: string | null;
  /** Why, when it was not the first or an ordinary refresh, such as `full_refresh_requested`. */
  refreshReasons: string[];
  errorClass: string | null;
  downstream: boolean;
}

/** One run of a pipeline. */
export interface PipelineRun {
  runId: string;
  pipelineId: string;
  version: number;
  trigger: string;
  triggeredBy: string;
  runAs: string;
  startedAt: Date;
  /** `null` while the run is queued or running. */
  endedAt: Date | null;
  status: string;
  errorClass: string | null;
  sqlState: string | null;
  /** The epoch the run published; only a run whose datasets all succeeded has one. */
  epoch: number | null;
  members: MemberRun[];
}

export interface PipelineStatus {
  pipelineId: string;
  name: string;
  storage: string | null;
  owner: string;
  state: string;
  awaitingOwner: boolean;
  version: number;
  graphFingerprint: string;
  /** How many datasets the deployed version has. */
  members: number;
  /** When that version was deployed. */
  updatedAt: Date;
  lastRun: PipelineRun | null;
  lastEpoch: number | null;
  staleMembers: string[];
}

/* The engine's JSON (`crates/krishiv-session/src/pipelines/json.rs`). */
interface AutoCdcPlanJson { scd_type: number; helper_table: string; keys: string[]; sequence_by: string | null }
interface MemberPlanJson {
  name: string; change: string; decision: string | null; effect: string; refresh_reasons: string[];
  lints: string[]; schema: unknown; downstream: boolean; user_code: boolean; auto_cdc: boolean;
  auto_cdc_flow: AutoCdcPlanJson | null; check_actions: string[]; connections: string[];
}
interface PlanJson { pipeline_id: string | null; version: number | null; members: MemberPlanJson[] }
interface MemberRunJson {
  member: string; status: string; refresh_id: string | null; refresh_kind: string | null; refresh_reasons: string[];
  error_class: string | null; downstream: boolean;
}
interface RunJson {
  run_id: string; pipeline_id: string; version: number; trigger: string; triggered_by: string; run_as: string;
  started_at: number; ended_at: number | null; status: string; error_class: string | null; sqlstate: string | null;
  epoch: number | null; members: MemberRunJson[];
}
interface StatusJson {
  pipeline_id: string; name: string; storage: string | null; owner: string; state: string; awaiting_owner: boolean;
  version: number; graph_fingerprint: string; members: number; updated_at: number; last_run: RunJson | null;
  last_epoch: number | null; stale_members: string[];
}
interface ResultJson { plan: PlanJson; run: { run_id: string; status: string } | null }

function planOf(j: PlanJson): PipelinePlan {
  return {
    pipelineId: j.pipeline_id,
    version: j.version,
    members: j.members.map((m) => ({
      name: m.name,
      change: m.change,
      decision: m.decision,
      effect: m.effect,
      refreshReasons: m.refresh_reasons,
      lints: m.lints,
      schema: m.schema,
      downstream: m.downstream,
      userCode: m.user_code,
      autoCdc: m.auto_cdc,
      autoCdcFlow: m.auto_cdc_flow && {
        scdType: m.auto_cdc_flow.scd_type,
        helperTable: m.auto_cdc_flow.helper_table,
        keys: m.auto_cdc_flow.keys,
        sequenceBy: m.auto_cdc_flow.sequence_by,
      },
      checkActions: m.check_actions,
      connections: m.connections,
    })),
  };
}

function runOf(j: RunJson): PipelineRun {
  return {
    runId: j.run_id,
    pipelineId: j.pipeline_id,
    version: j.version,
    trigger: j.trigger,
    triggeredBy: j.triggered_by,
    runAs: j.run_as,
    // Milliseconds; a status's `updated_at` is in microseconds.
    startedAt: new Date(j.started_at),
    endedAt: j.ended_at === null ? null : new Date(j.ended_at),
    status: j.status,
    errorClass: j.error_class,
    sqlState: j.sqlstate,
    epoch: j.epoch,
    members: j.members.map((m) => ({
      member: m.member,
      status: m.status,
      refreshId: m.refresh_id,
      refreshKind: m.refresh_kind,
      refreshReasons: m.refresh_reasons,
      errorClass: m.error_class,
      downstream: m.downstream,
    })),
  };
}

function statusOf(j: StatusJson): PipelineStatus {
  return {
    pipelineId: j.pipeline_id,
    name: j.name,
    storage: j.storage,
    owner: j.owner,
    state: j.state,
    awaitingOwner: j.awaiting_owner,
    version: j.version,
    graphFingerprint: j.graph_fingerprint,
    members: j.members,
    updatedAt: new Date(Math.floor(j.updated_at / 1000)),
    lastRun: j.last_run === null ? null : runOf(j.last_run),
    lastEpoch: j.last_epoch,
    staleMembers: j.stale_members,
  };
}

function engineOf(backend: Backend): PipelineBackend {
  if (backend.pipelines === undefined) {
    throw new KrishivError(
      "Pipelines are not available in a remote session yet. Use an embedded session (without remote()), or run the " +
        "pipeline over Spark Connect with PySpark or the spark-pipelines command.",
      { errorClass: "KRISHIV_UNSUPPORTED_FEATURE", sqlState: "0A000" },
    );
  }
  return backend.pipelines;
}

function keyOf(key: PipelineKey): [by: "storage" | "name" | "id", value: string] {
  const given = (["storage", "name", "id"] as const).filter((k) => (key as Record<string, unknown>)[k] !== undefined);
  const by = given[0];
  if (by === undefined || given.length > 1) throw new KrishivError("name a pipeline by one of storage, name and id");
  return [by, (key as Record<string, string>)[by]!];
}

/** The part of a request that says where the pipeline is defined. */
type PipelineSource = { path: string } | PipelineDefinition;

/** A pipeline to run: a specification file with its SQL files, or a definition in code. */
export class Pipeline {
  /** @internal use `session.pipelines.load` or `session.pipelines.define` */
  constructor(
    private readonly backend: Backend,
    private readonly source: PipelineSource,
    readonly name: string,
    readonly storage: string,
  ) {}

  /** What `run` with the same options would do. Nothing is written. */
  async dryRun(options: PipelineSelection = {}): Promise<PipelinePlan> {
    return planOf((await this.start(options, true)).plan);
  }

  /**
   * Deploys the definition and refreshes its datasets, resolving when the run has ended. A run that failed
   * resolves too: its `status` says so, and `status()` and `runs()` hold its error class. The files of a loaded
   * pipeline are read again by every run.
   */
  async run(options: PipelineRunOptions = {}): Promise<PipelineRunResult> {
    const { plan, run } = await this.start(options, false, options.onEvent);
    if (run === null) throw new KrishivError("the engine ended the run without a result");
    return { runId: run.run_id, status: run.status, plan: planOf(plan) };
  }

  private async start(
    options: PipelineSelection,
    dryRun: boolean,
    onEvent?: (event: PipelineEvent) => void,
  ): Promise<ResultJson> {
    const { refresh, fullRefresh, fullRefreshAll, force, signal } = options;
    const request = { ...this.source, refresh, fullRefresh, fullRefreshAll, force, dryRun };
    const messages = engineOf(this.backend).start(JSON.stringify(request), signal);
    let result: ResultJson | undefined;
    // Leaving the loop by a throw of `onEvent` ends the iteration, which cancels the run.
    for await (const text of messages) {
      const message = JSON.parse(text) as { event: PipelineEvent } | ResultJson;
      if ("event" in message) onEvent?.(message.event);
      else result = message;
    }
    if (result === undefined) throw new KrishivError("the engine ended the run without a result");
    return result;
  }
}

/** Declarative pipelines, as `session.pipelines`. Embedded sessions only for now. */
export class Pipelines {
  /** @internal */
  constructor(private readonly backend: Backend) {}

  /** The pipeline of a specification file, or of the folder that holds `spark-pipeline.yml`. Its members are SQL files. */
  load(path: string): Promise<Pipeline> { return this.open({ path }); }

  /** A pipeline whose members are given as SQL text. */
  define(definition: PipelineDefinition): Promise<Pipeline> { return this.open({ ...definition }); }

  private async open(source: PipelineSource): Promise<Pipeline> {
    const spec = JSON.parse(await engineOf(this.backend).spec(JSON.stringify(source))) as { name: string; storage: string };
    return new Pipeline(this.backend, source, spec.name, spec.storage);
  }

  /** The pipelines the session's user may see. */
  async list(): Promise<PipelineStatus[]> {
    const text = await engineOf(this.backend).call("list", "name", "", 0);
    return (JSON.parse(text) as StatusJson[]).map(statusOf);
  }

  /** The newest runs of a pipeline, the newest first. */
  async runs(key: PipelineKey, options: { limit?: number } = {}): Promise<PipelineRun[]> {
    const limit = options.limit ?? 20;
    if (!Number.isInteger(limit) || limit < 0 || limit > 0xffff_ffff) {
      throw new KrishivError(`limit must be a whole number from 0 to ${0xffff_ffff}, not ${limit}`);
    }
    const text = await engineOf(this.backend).call("runs", ...keyOf(key), limit);
    return (JSON.parse(text) as RunJson[]).map(runOf);
  }

  /** Where a pipeline stands. */
  status(key: PipelineKey): Promise<PipelineStatus> { return this.change("status", key); }
  /** Cancels the running run and refuses new ones until `resume`. */
  stop(key: PipelineKey): Promise<PipelineStatus> { return this.change("stop", key); }
  /** Lets the running run end and refuses new ones until `resume`. */
  pause(key: PipelineKey): Promise<PipelineStatus> { return this.change("pause", key); }
  /** Allows runs again after `stop` or `pause`. */
  resume(key: PipelineKey): Promise<PipelineStatus> { return this.change("resume", key); }

  private async change(verb: "status" | "stop" | "pause" | "resume", key: PipelineKey): Promise<PipelineStatus> {
    return statusOf(JSON.parse(await engineOf(this.backend).call(verb, ...keyOf(key), 0)) as StatusJson);
  }
}
