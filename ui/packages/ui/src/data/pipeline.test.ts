// SPDX-License-Identifier: Apache-2.0
import { describe, expect, it } from "vitest";
import { kindWords, memberHref, memberStateVariant, pipelineHref, pipelineStateVariant, runError, runMillis, runStatusVariant } from "./pipeline";
import type { PipelineRun } from "./types";

const run = (r: Partial<PipelineRun>): PipelineRun => ({ run_id: "r", trigger: "manual", status: "failed", members: [], ...r });

describe("addresses", () => {
  it("encodes a name once", () => expect(pipelineHref("a/b c")).toBe("#/pipelines/a%2Fb%20c"));
  it("links a member to the page of its kind", () => {
    expect(memberHref({ name: "c.s.a", kind: "mv" })).toBe("#/mvs/c.s.a");
    expect(memberHref({ name: "or/ders", kind: "stream" })).toBe("#/streams/or%2Fders");
  });
  it("does not link a kind without a page", () => {
    expect(memberHref({ name: "c.s.t", kind: "streaming_table" })).toBeNull();
    expect(memberHref({ name: "x", kind: "later" })).toBeNull();
  });
});

describe("words", () => {
  it("names the kinds", () => {
    expect(kindWords("mv")).toBe("materialized view");
    expect(kindWords("streaming_table")).toBe("streaming table");
    expect(kindWords("later")).toBe("later");
  });
  it("gives a run's error class and SQLSTATE", () => {
    expect(runError(run({ error_class: "DIVIDE_BY_ZERO", sqlstate: "22012" }))).toBe("DIVIDE_BY_ZERO (22012)");
    expect(runError(run({ error_class: "DIVIDE_BY_ZERO" }))).toBe("DIVIDE_BY_ZERO");
    expect(runError(run({ sqlstate: "22012" }))).toBe("SQLSTATE 22012");
    expect(runError(run({}))).toBeNull();
  });
});

describe("badges", () => {
  it("maps the pipeline states", () => {
    expect(["active", "paused", "stopped", "later"].map(pipelineStateVariant)).toEqual(["info", "warning", "default", "default"]);
  });
  it("maps the run statuses", () => {
    expect(["queued", "running", "succeeded", "failed", "cancelled"].map(runStatusVariant)).toEqual(["queued", "queued", "info", "error", "default"]);
  });
  it("maps a member's state by its kind", () => {
    expect(memberStateVariant({ name: "s", kind: "stream", state: "running" })).toBe("info");
    expect(memberStateVariant({ name: "s", kind: "stream", state: "failed" })).toBe("error");
    expect(memberStateVariant({ name: "m", kind: "mv", state: "stale" })).toBe("warning");
    expect(memberStateVariant({ name: "m", kind: "mv" })).toBe("default");
  });
});

describe("runMillis", () => {
  it("is the time between start and end, and null until the end", () => {
    expect(runMillis(run({ started_at: 1_000_000, finished_at: 3_500_000 }))).toBe(2_500);
    expect(runMillis(run({ started_at: 1_000_000 }))).toBeNull();
    expect(runMillis(run({ finished_at: 1_000_000 }))).toBeNull();
    expect(runMillis(run({ started_at: 2_000_000, finished_at: 1_000_000 }))).toBe(0);
  });
});
