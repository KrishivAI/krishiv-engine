// SPDX-License-Identifier: Apache-2.0
import { cp, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { describe, expect, it } from "vitest";
import { EmbeddedBackend, NATIVE_ENGINE_ENV, type NativeSession } from "../src/embedded.js";
import { KrishivError, Session, type Backend, type PipelineEvent } from "../src/index.js";

const nativeError = (errorClass: string, sqlState: string, message: string) =>
  new Error(JSON.stringify({ errorClass, sqlState, messageParameters: {}, message }));

const RUN = {
  run_id: "r1", pipeline_id: "p1", version: 3, trigger: "manual", triggered_by: "me", run_as: "me",
  started_at: 1_700_000_000_000, ended_at: null, status: "RUNNING", error_class: null, sqlstate: null, epoch: null,
  members: [{
    member: "a.b.c", status: "COMPLETED", refresh_id: "f1", refresh_kind: "full",
    refresh_reasons: ["full_refresh_requested"], error_class: null, downstream: true,
  }],
};
const STATUS = {
  pipeline_id: "p1", name: "shop", storage: "file:///s", owner: "me", state: "ACTIVE", awaiting_owner: false,
  version: 3, graph_fingerprint: "ab", members: 1, updated_at: 1_700_000_000_123_456, last_run: RUN, last_epoch: null,
  stale_members: ["a.b.c"],
};
const PLAN = {
  pipeline_id: "p1", version: 3,
  members: [{
    name: "a.b.c", change: "added", decision: null, effect: "full", refresh_reasons: ["new"], lints: [],
    schema: { type: "struct", fields: [] }, downstream: false, user_code: true, auto_cdc: true,
    auto_cdc_flow: { scd_type: 1, helper_table: "a.b.h", keys: ["id"], sequence_by: "seq" },
    check_actions: ["warn"], connections: ["parquet"],
  }],
};

/** A session over a fake addon whose runs answer `messages`, then wait for a cancel when `hang` is set. */
function fake(opts: { messages?: object[]; hang?: boolean; fail?: Error } = {}) {
  const log = { requests: [] as unknown[], calls: [] as unknown[][], cancels: 0 };
  const session: NativeSession = {
    execute: () => { throw new Error("not used"); },
    setConf: () => {},
    getConf: () => null,
    close: () => {},
    memoryUsage: () => ({ reservedBytes: 0, peakReservedBytes: 0 }),
    async pipelineSpec(request) {
      if (opts.fail) throw opts.fail;
      log.requests.push(JSON.parse(request));
      return JSON.stringify({ name: "shop", storage: "file:///s" });
    },
    pipelineStart(request) {
      log.requests.push(JSON.parse(request));
      const left = [...(opts.messages ?? [])];
      let cancel = () => {};
      const cancelled = new Promise<void>((resolve) => { cancel = resolve; });
      return {
        async next() {
          const m = left.shift();
          if (m !== undefined) return JSON.stringify(m);
          if (!opts.hang) return null;
          await cancelled;
          throw nativeError("OPERATION_CANCELED", "HY008", "The operation has been cancelled.");
        },
        cancel() {
          log.cancels++;
          cancel();
        },
      };
    },
    async pipelineCall(...args) {
      if (opts.fail) throw opts.fail;
      log.calls.push(args);
      if (args[0] === "list") return JSON.stringify([STATUS]);
      return JSON.stringify(args[0] === "runs" ? [RUN] : STATUS);
    },
  };
  return { pipelines: new Session(new EmbeddedBackend(session)).pipelines, log };
}

const failure = async (p: Promise<unknown>): Promise<KrishivError> => {
  const e: unknown = await p.then(() => undefined, (e: unknown) => e);
  expect(e).toBeInstanceOf(KrishivError);
  return e as KrishivError;
};

describe("pipelines", () => {
  it("runs with its selection and reports events in order, then the result", async () => {
    const { pipelines, log } = fake({
      messages: [
        { event: { member: "a.b.c", message: "one" } },
        { event: { member: null, message: "two" } },
        { plan: PLAN, run: { run_id: "r1", status: "COMPLETED" } },
      ],
    });
    const p = await pipelines.load("shop/");
    expect([p.name, p.storage]).toEqual(["shop", "file:///s"]);
    const events: PipelineEvent[] = [];
    const got = await p.run({ refresh: ["c"], force: true, onEvent: (e) => events.push(e) });
    expect(events).toEqual([{ member: "a.b.c", message: "one" }, { member: null, message: "two" }]);
    expect(got).toMatchObject({ runId: "r1", status: "COMPLETED", plan: { pipelineId: "p1", version: 3 } });
    expect(got.plan.members[0]).toMatchObject({ name: "a.b.c", refreshReasons: ["new"], downstream: false });
    expect(got.plan.members[0]).toMatchObject({
      userCode: true, autoCdc: true,
      autoCdcFlow: { scdType: 1, helperTable: "a.b.h", keys: ["id"], sequenceBy: "seq" }, checkActions: ["warn"], connections: ["parquet"],
    });
    expect(log.requests).toEqual([{ path: "shop/" }, { path: "shop/", refresh: ["c"], force: true, dryRun: false }]);
    expect(log.cancels).toBe(0);
  });

  it("a dry run answers the plan alone", async () => {
    const { pipelines, log } = fake({ messages: [{ plan: { ...PLAN, pipeline_id: null, version: null }, run: null }] });
    const p = await pipelines.define({ storage: "file:///s", sql: "CREATE MATERIALIZED VIEW v AS SELECT 1 AS a" });
    expect(await p.dryRun({ fullRefreshAll: true })).toMatchObject({ pipelineId: null, version: null });
    expect(log.requests[1]).toEqual({
      storage: "file:///s", sql: "CREATE MATERIALIZED VIEW v AS SELECT 1 AS a", fullRefreshAll: true, dryRun: true,
    });
  });

  it("an abort cancels the run and rejects with its reason", async () => {
    const { pipelines, log } = fake({ messages: [{ event: { member: null, message: "one" } }], hang: true });
    const stop = new AbortController();
    const p = await pipelines.load("shop");
    const e = await failure(p.run({ signal: stop.signal, onEvent: () => stop.abort("enough") }));
    expect([e.errorClass, e.cause, log.cancels]).toEqual(["OPERATION_CANCELED", "enough", 1]);
    // A signal that is already aborted starts nothing.
    const started = log.requests.length;
    await failure(p.run({ signal: stop.signal }));
    expect(log.requests.length).toBe(started);
  });

  it("a throwing onEvent cancels the run and rejects with that error", async () => {
    const { pipelines, log } = fake({ messages: [{ event: { member: null, message: "one" } }], hang: true });
    const p = await pipelines.load("shop");
    await expect(p.run({ onEvent: () => { throw new Error("mine"); } })).rejects.toThrow("mine");
    expect(log.cancels).toBe(1);
  });

  it("status, runs, list and the lifecycle calls name the pipeline and convert the answer", async () => {
    const { pipelines, log } = fake();
    const status = await pipelines.status({ name: "shop" });
    expect(status).toMatchObject({ pipelineId: "p1", awaitingOwner: false, graphFingerprint: "ab", staleMembers: ["a.b.c"] });
    // Microseconds for a version, milliseconds for a run.
    expect(status.updatedAt.getTime()).toBe(1_700_000_000_123);
    expect(status.lastRun).toMatchObject({ startedAt: new Date(1_700_000_000_000), endedAt: null, triggeredBy: "me" });
    expect((await pipelines.runs({ storage: "file:///s" }))[0]!.members[0]).toEqual({
      member: "a.b.c", status: "COMPLETED", refreshId: "f1", refreshKind: "full",
      refreshReasons: ["full_refresh_requested"], errorClass: null, downstream: true,
    });
    await pipelines.runs({ id: "p1" }, { limit: 5 });
    expect((await pipelines.list()).map((s) => s.name)).toEqual(["shop"]);
    await pipelines.stop({ id: "p1" });
    await pipelines.pause({ id: "p1" });
    await pipelines.resume({ id: "p1" });
    expect(log.calls).toEqual([
      ["status", "name", "shop", 0], ["runs", "storage", "file:///s", 20], ["runs", "id", "p1", 5],
      ["list", "name", "", 0], ["stop", "id", "p1", 0], ["pause", "id", "p1", 0], ["resume", "id", "p1", 0],
    ]);
  });

  it("refuses a key that is not exactly one, and a bad limit", async () => {
    const { pipelines, log } = fake();
    await failure(pipelines.status({} as never));
    await failure(pipelines.status({ name: "a", id: "b" }));
    await failure(pipelines.runs({ id: "b" }, { limit: -1 }));
    expect(log.calls).toEqual([]);
  });

  it("an engine error keeps its class", async () => {
    const { pipelines } = fake({ fail: nativeError("KRISHIV_PIPELINE_NOT_FOUND", "42704", "no pipeline") });
    expect((await failure(pipelines.status({ name: "x" }))).sqlState).toBe("42704");
    expect((await failure(pipelines.load("x"))).errorClass).toBe("KRISHIV_PIPELINE_NOT_FOUND");
  });

  it("a remote session refuses pipelines", async () => {
    const none: Backend = {
      execute: () => Promise.reject(new Error("not used")),
      setConf: async () => {},
      getConf: async () => undefined,
      close: async () => {},
    };
    const { pipelines } = new Session(none);
    expect((await failure(pipelines.list())).errorClass).toBe("KRISHIV_UNSUPPORTED_FEATURE");
    expect((await failure(pipelines.load("x"))).message).toContain("remote session");
  });
});

// The real addon, as in `embedded.test.ts`.
const real = process.env[NATIVE_ENGINE_ENV];
describe.skipIf(real === undefined || real === "")("pipelines (real addon)", () => {
  const shared = fileURLToPath(new URL("../../tests/fixtures/pipelines/shared", import.meta.url));

  /** Runs `body` with a session over a warehouse of its own and a folder that is removed afterwards. */
  async function withSession(body: (s: Session, dir: string) => Promise<void>): Promise<void> {
    const dir = await mkdtemp(join(tmpdir(), "krishiv-js-pipelines-"));
    try {
      const s = await Session.builder().config("spark.sql.warehouse.dir", join(dir, "warehouse")).getOrCreate();
      try {
        await body(s, dir);
      } finally {
        await s.close();
      }
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  }

  const lastPart = (name: string) => name.split(".").at(-1);

  it("loads the shared pipeline and answers its dry run, which deploys nothing", () =>
    withSession(async (s, dir) => {
      await s.sql("CREATE TABLE shared_src (k INT, v STRING) USING parquet").toArrow();
      const folder = join(dir, "project");
      await cp(shared, folder, { recursive: true });
      const spec = join(folder, "spark-pipeline.yml");
      const storage = pathToFileURL(join(dir, "storage")).href;
      await writeFile(spec, (await readFile(spec, "utf8")).replace("file:///replaced/by/the/test", storage));

      const p = await s.pipelines.load(folder);
      expect([p.name, p.storage]).toEqual(["shared", storage]);
      const plan = await p.dryRun({ refresh: ["shared_counts"] });
      expect([plan.pipelineId, plan.version]).toEqual([null, null]);
      // The temporary view `shared_keyed` holds no data, so nothing is refreshed for it, and
      // `shared_events` is upstream of the selection, so the run would leave it as it is.
      expect(plan.members.map((m) => [lastPart(m.name), m.change, m.effect]).sort()).toEqual([
        ["shared_counts", "added", "initial"], ["shared_events", "added", "none"],
        ["shared_keyed", "added", "none"], ["shared_total", "added", "initial"],
      ]);
      // Only what the selection added is downstream.
      expect(plan.members.filter((m) => m.downstream).map((m) => lastPart(m.name))).toEqual(["shared_total"]);
      const total = plan.members.find((m) => lastPart(m.name) === "shared_total");
      expect(total?.schema).toMatchObject({ type: "struct", fields: [{ name: "total", type: "long" }] });

      expect(await s.pipelines.list()).toEqual([]);
      expect((await failure(s.pipelines.status({ name: "shared" }))).errorClass).toBe("KRISHIV_PIPELINE_NOT_FOUND");
    }));

  it("status answers the deployed version and its last run", () =>
    withSession(async (s, dir) => {
      const before = Date.now();
      const p = await s.pipelines.define({
        name: "ones",
        storage: pathToFileURL(join(dir, "storage")).href,
        sql: "CREATE MATERIALIZED VIEW ones AS SELECT 1 AS one",
      });
      // The run deploys, then fails at its first dataset, which is not an Iceberg table of a declared
      // catalog. A failed run resolves with its status, and its record holds the error class.
      expect((await p.run()).status).toBe("failed");
      const status = await s.pipelines.status({ name: "ones" });
      expect(status).toMatchObject({ name: "ones", storage: p.storage, version: 1, members: 1, awaitingOwner: false });
      expect(status.lastRun).toMatchObject({
        pipelineId: status.pipelineId, version: 1, status: "failed", errorClass: "KRISHIV_UNSUPPORTED_FEATURE",
      });
      // Real times, so a wrong unit (seconds, microseconds) is far outside this range.
      for (const at of [status.updatedAt, status.lastRun!.startedAt]) {
        expect(at.getTime()).toBeGreaterThanOrEqual(before - 1000);
        expect(at.getTime()).toBeLessThanOrEqual(Date.now() + 1000);
      }
      expect((await s.pipelines.status({ id: status.pipelineId })).graphFingerprint).toBe(status.graphFingerprint);
    }));
});
