// SPDX-License-Identifier: Apache-2.0
// The rendered SQL of the hand-written methods, run on the embedded engine: values and column names.
// Needs the addon built from crates/krishiv-node in KRISHIV_NATIVE_ENGINE (CI's npm job sets it).
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Session, Window, col, lit, sum, when, type DataFrame } from "../src/index.js";

describe.skipIf(!process.env["KRISHIV_NATIVE_ENGINE"])("DataFrame methods on the engine", () => {
  let s: Session;
  beforeAll(async () => {
    s = await Session.builder().getOrCreate();
  });
  afterAll(() => s.close());

  const t = () => s.sql("SELECT * FROM VALUES ('a', 1), ('a', 3), ('b', CAST(NULL AS INT)) AS t(k, v)");
  const rows = (df: DataFrame) => df.collect({ bigint: "number" });

  it("evaluates the column methods", async () => {
    const df = t().filter(col("k").eq("a")).select(
      col("v").between(2, 4),
      col("v").isin().alias("none"),
      col("v").isin([1, 2]).alias("some"),
      col("v").cast("string").alias("s"),
      col("k").startsWith("a").alias("starts"),
      when(col("v").gt(1), "big").otherwise("small").alias("size"),
    ).orderBy("s");
    expect(await df.columns()).toEqual(["((v >= 2) AND (v <= 4))", "none", "some", "s", "starts", "size"]);
    expect((await rows(df)).map((r) => Object.values(r))).toEqual([
      [false, false, true, "1", true, "small"],
      [true, false, false, "3", true, "big"],
    ]);
    expect(await rows(s.sql("SELECT CAST(NULL AS INT) AS v").select(col("v").isin().alias("n")))).toEqual([{ n: false }]);
  });

  it("writes and reads files with options, and writes tables", async () => {
    const dir = mkdtempSync(join(tmpdir(), "krishiv-js-io-"));
    try {
      await s.sql("SELECT * FROM VALUES ('a;b', 1) AS t(k, v)").write.mode("overwrite").options({ header: true, sep: ";" }).csv(dir);
      const csv = () => s.read.option("header", true).option("sep", ";").csv(dir);
      expect(await rows(csv().join(csv(), ["k"]).select(col("k")))).toEqual([{ k: "a;b" }]);
      await t().write.format("parquet").saveAsTable("js_io");
      await s.read.table("js_io").write.insertInto("js_io");
      await s.read.table("js_io").writeTo("js_io").append();
      expect(await s.read.table("js_io").count()).toBe(12);
    } finally {
      await s.sql("DROP TABLE IF EXISTS js_io").collect();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("evaluates grouping, windows and set operations", async () => {
    const g = t().groupBy("k").sum("v").orderBy("k");
    expect(await g.columns()).toEqual(["k", "sum(v)"]);
    expect(await rows(g)).toEqual([{ k: "a", "sum(v)": 4 }, { k: "b", "sum(v)": null }]);
    expect(await rows(t().rollup("k").count())).toHaveLength(3);
    const w = Window.partitionBy("k").orderBy("v").rowsBetween(Window.unboundedPreceding, Window.currentRow);
    const running = t().filter(col("k").eq("a")).select(col("v"), sum("v").over(w).alias("r")).orderBy("v");
    expect(await rows(running)).toEqual([{ v: 1, r: 1 }, { v: 3, r: 4 }]);
    expect(await rows(t().union(t()))).toHaveLength(6);
    expect(await rows(t().intersect(t()))).toHaveLength(3);
    expect(await rows(t().exceptAll(t()))).toHaveLength(0);
  });

  it("adds columns, without replacing one of the same name", async () => {
    expect(await t().withColumns({ x: lit(1) }).columns()).toEqual(["k", "v", "x"]);
    expect(await t().withColumn("v", lit(1)).columns()).toEqual(["k", "v", "v"]);
  });

  it("creates a view and reads it back", async () => {
    await t().createOrReplaceTempView("`js.methods`");
    expect(await s.read.table("`js.methods`").count()).toBe(3);
  });
});
