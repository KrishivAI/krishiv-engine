// SPDX-License-Identifier: Apache-2.0
import { describe, expect, it } from "vitest";
import { mvGraph, mvHref, mvStateVariant, reasonWords } from "./mv";

describe("mvHref", () => {
  it("encodes the three-part name once", () => {
    expect(mvHref("spark_catalog.sales.daily")).toBe("#/mvs/spark_catalog.sales.daily");
    expect(mvHref("c.s.a/b c")).toBe("#/mvs/c.s.a%2Fb%20c");
  });
});

describe("reasonWords", () => {
  it("shows the server's text", () => {
    expect(reasonWords("non_incremental_operator", "A window function needs a full refresh.")).toBe(
      "A window function needs a full refresh.",
    );
  });
  it("shows the id when there is no text", () => {
    expect(reasonWords("new_reason", null)).toBe("new_reason");
    expect(reasonWords("new_reason", "  ")).toBe("new_reason");
    expect(reasonWords(undefined, undefined)).toBe("–");
  });
});

describe("mvStateVariant", () => {
  it("maps each state", () => {
    expect(mvStateVariant("fresh")).toBe("info");
    expect(mvStateVariant("stale")).toBe("warning");
    expect(mvStateVariant("refreshing")).toBe("queued");
    expect(mvStateVariant("failed")).toBe("error");
    expect(mvStateVariant("other")).toBe("default");
  });
});

describe("mvGraph", () => {
  it("links MV sources and downstream MVs, not tables", () => {
    const g = mvGraph("c.s.mid", ["c.s.orders", "c.s.base", "c.s.orders"], ["c.s.top"], new Set(["c.s.base"]));
    expect(g.sources).toEqual([
      { name: "c.s.base", href: "#/mvs/c.s.base" },
      { name: "c.s.orders", href: null },
    ]);
    expect(g.self).toEqual({ name: "c.s.mid", href: null });
    expect(g.downstream).toEqual([{ name: "c.s.top", href: "#/mvs/c.s.top" }]);
  });
  it("has empty sides when there is nothing either way", () => {
    const g = mvGraph("c.s.x", [], [], new Set());
    expect(g.sources).toEqual([]);
    expect(g.downstream).toEqual([]);
  });
});
