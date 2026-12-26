// SPDX-License-Identifier: Apache-2.0
// The SQL text each hand-written method renders (design/0.4-IE-0-builders.md D1a: the SQL text is the transport).
import { describe, expect, it } from "vitest";
import { tableFromArrays } from "apache-arrow";
import type { Backend, ResultStream } from "../src/backend.js";
import { Column, DataFrame, Reader, Window, col, lit, max, sum, when } from "../src/index.js";

function recorder(rows: number[] = [1, 2, 3, 4]) {
  const sql: string[] = [];
  const backend: Backend = {
    async execute(text): Promise<ResultStream> {
      sql.push(text);
      const t = tableFromArrays({ a: rows });
      return { schema: t.schema, async *batches() { yield* t.batches; } };
    },
    async setConf() {},
    async getConf() { return undefined; },
    async close() {},
  };
  return { sql, df: new DataFrame(backend, "SELECT 1"), backend };
}
const c = (name: string): Column => col(name);

describe("Column", () => {
  it.each<[string, Column, string]>([
    ["ascNullsFirst", c("a").ascNullsFirst(), "`a` ASC NULLS FIRST"],
    ["ascNullsLast", c("a").ascNullsLast(), "`a` ASC NULLS LAST"],
    ["descNullsFirst", c("a").descNullsFirst(), "`a` DESC NULLS FIRST"],
    ["descNullsLast", c("a").descNullsLast(), "`a` DESC NULLS LAST"],
    ["name", c("a").name("b"), "`a` AS `b`"],
    ["cast", c("a").cast("decimal(10,2)"), "CAST(`a` AS decimal(10,2))"],
    ["astype", c("a").astype("int"), "CAST(`a` AS int)"],
    ["tryCast", c("a").tryCast("int"), "TRY_CAST(`a` AS int)"],
    ["between", c("a").between(1, 5), "((`a` >= 1) AND (`a` <= 5))"],
    ["eqNullSafe", c("a").eqNullSafe(null), "(`a` <=> NULL)"],
    ["isNaN", c("a").isNaN(), "isnan(`a`)"],
    ["isin", c("a").isin(1, 2, 3), "(`a` IN (1, 2, 3))"],
    ["isin array", c("a").isin(["x", "it's"]), "(`a` IN ('x', CAST(X'69742773' AS STRING)))"],
    ["isin none", c("a").isin(), "FALSE"],
    ["like", c("a").like("x%"), "(`a` LIKE 'x%')"],
    ["ilike", c("a").ilike("x%"), "(`a` ILIKE 'x%')"],
    ["rlike", c("a").rlike("^\\d+$"), "(`a` RLIKE CAST(X'5E5C642B24' AS STRING))"],
    ["contains", c("a").contains("x"), "contains(`a`, 'x')"],
    ["startsWith", c("a").startsWith("x"), "startswith(`a`, 'x')"],
    ["endsWith", c("a").endsWith(c("b")), "endswith(`a`, `b`)"],
    ["substr", c("a").substr(2, 3), "substr(`a`, 2, 3)"],
    ["bitwiseAND", c("a").bitwiseAND(6), "(`a` & 6)"],
    ["bitwiseOR", c("a").bitwiseOR(6), "(`a` | 6)"],
    ["bitwiseXOR", c("a").bitwiseXOR(6), "(`a` ^ 6)"],
    ["getItem", c("a").getItem(0), "`a`[0]"],
    ["getItem key", c("a").getItem("k"), "`a`['k']"],
    ["getField", c("a").getField("f"), "`a`.`f`"],
  ])("%s", (_name, column, text) => expect(column.sql).toBe(text));

  it("chains when and otherwise", () => {
    expect(when(c("a").gt(1), "big").when(c("a").gt(0), "small").otherwise("none").sql).toBe(
      "CASE WHEN (`a` > 1) THEN 'big' WHEN (`a` > 0) THEN 'small' ELSE 'none' END",
    );
    expect(when(c("a").isNull(), 0).sql).toBe("CASE WHEN (`a` IS NULL) THEN 0 END");
  });

  it("refuses when and otherwise on a column that is no chain", () => {
    expect(() => c("a").when(c("b"), 1)).toThrow(RangeError);
    expect(() => c("a").otherwise(1)).toThrow(RangeError);
    const chain = when(c("b"), 1);
    expect(() => chain.otherwise(2).when(c("b"), 3)).toThrow(RangeError);
    expect(() => chain.alias("x").when(c("b"), 3)).toThrow(RangeError);
    expect(() => chain.cast("string").when(c("b"), 3)).toThrow(RangeError);
  });

  it("renders a window", () => {
    const w = Window.partitionBy("k", c("j")).orderBy(c("a").desc()).rowsBetween(Window.unboundedPreceding, Window.currentRow);
    expect(sum("a").over(w).sql).toBe(
      "SUM(`a`) OVER (PARTITION BY `k`, `j` ORDER BY `a` DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
    );
    expect(max("a").over(Window.orderBy("a").rangeBetween(-2, 3)).sql).toBe(
      "MAX(`a`) OVER (ORDER BY `a` RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING)",
    );
    expect(c("a").over(Window.partitionBy("k").rowsBetween(0, Window.unboundedFollowing)).sql).toBe(
      "`a` OVER (PARTITION BY `k` ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
    );
    expect(c("a").over(Window.orderBy("a")).sql).toBe("`a` OVER (ORDER BY `a`)");
    expect(() => Window.rowsBetween(1.5, 2)).toThrow(RangeError);
  });
});

describe("DataFrame", () => {
  const norm = (s: string) => s.replace(/_[tlr]\d+/g, "_x");
  it.each<[string, (df: DataFrame, other: DataFrame) => DataFrame, string]>([
    ["sort", (d) => d.sort("a", c("b").desc()), "SELECT * FROM (SELECT 1) AS _x ORDER BY `a`, `b` DESC"],
    ["offset", (d) => d.orderBy("a").offset(5), "SELECT * FROM (SELECT * FROM (SELECT 1) AS _x ORDER BY `a`) AS _x OFFSET 5"],
    ["selectExpr", (d) => d.selectExpr("a + 1 AS b", "c"), "SELECT a + 1 AS b, c FROM (SELECT 1) AS _x"],
    ["withColumns", (d) => d.withColumns({ x: lit(1), y: c("a") }), "SELECT *, 1 AS `x`, `a` AS `y` FROM (SELECT 1) AS _x"],
    ["transform", (d) => d.transform((x) => x.limit(2)), "SELECT * FROM (SELECT 1) AS _x LIMIT 2"],
    ["union", (d, o) => d.union(o), "SELECT * FROM (SELECT 1) AS _x UNION ALL SELECT * FROM (SELECT 2) AS _x"],
    ["unionAll", (d, o) => d.unionAll(o), "SELECT * FROM (SELECT 1) AS _x UNION ALL SELECT * FROM (SELECT 2) AS _x"],
    ["intersect", (d, o) => d.intersect(o), "SELECT * FROM (SELECT 1) AS _x INTERSECT DISTINCT SELECT * FROM (SELECT 2) AS _x"],
    ["intersectAll", (d, o) => d.intersectAll(o), "SELECT * FROM (SELECT 1) AS _x INTERSECT ALL SELECT * FROM (SELECT 2) AS _x"],
    ["subtract", (d, o) => d.subtract(o), "SELECT * FROM (SELECT 1) AS _x EXCEPT DISTINCT SELECT * FROM (SELECT 2) AS _x"],
    ["exceptAll", (d, o) => d.exceptAll(o), "SELECT * FROM (SELECT 1) AS _x EXCEPT ALL SELECT * FROM (SELECT 2) AS _x"],
    ["crossJoin", (d, o) => d.crossJoin(o), "SELECT * FROM (SELECT 1) AS _x CROSS JOIN (SELECT 2) AS _x"],
    ["agg", (d) => d.agg(sum("a").alias("s")), "SELECT SUM(`a`) AS `s` FROM (SELECT 1) AS _x"],
    ["rollup", (d) => d.rollup("a", "b").count(), "SELECT `a`, `b`, COUNT(*) AS `count` FROM (SELECT 1) AS _x GROUP BY ROLLUP (`a`, `b`)"],
    ["cube", (d) => d.cube("a").agg(sum("b")), "SELECT `a`, SUM(`b`) FROM (SELECT 1) AS _x GROUP BY CUBE (`a`)"],
    ["sum", (d) => d.groupBy("k").sum("a", "b"), "SELECT `k`, SUM(`a`) AS `sum(a)`, SUM(`b`) AS `sum(b)` FROM (SELECT 1) AS _x GROUP BY `k`"],
    ["avg", (d) => d.groupBy("k").avg("a"), "SELECT `k`, AVG(`a`) AS `avg(a)` FROM (SELECT 1) AS _x GROUP BY `k`"],
    ["mean", (d) => d.groupBy("k").mean("a"), "SELECT `k`, AVG(`a`) AS `avg(a)` FROM (SELECT 1) AS _x GROUP BY `k`"],
    ["min", (d) => d.groupBy("k").min("a"), "SELECT `k`, MIN(`a`) AS `min(a)` FROM (SELECT 1) AS _x GROUP BY `k`"],
    ["max", (d) => d.groupBy("k").max("a"), "SELECT `k`, MAX(`a`) AS `max(a)` FROM (SELECT 1) AS _x GROUP BY `k`"],
  ])("%s", (_name, f, text) => {
    const { df, backend } = recorder();
    expect(norm(f(df, new DataFrame(backend, "SELECT 2")).toSQL())).toBe(text);
  });

  it("refuses a grouped sum with no column, and a negative offset", () => {
    const { df } = recorder();
    expect(() => df.groupBy("k").sum()).toThrow(RangeError);
    expect(() => df.offset(-1)).toThrow(RangeError);
  });

  it("creates views", async () => {
    const { df, sql } = recorder();
    await df.createTempView("v");
    await df.createOrReplaceTempView("v");
    await df.createGlobalTempView("g");
    await df.createOrReplaceGlobalTempView("g");
    expect(sql).toEqual([
      "CREATE TEMPORARY VIEW `v` AS SELECT 1",
      "CREATE OR REPLACE TEMPORARY VIEW `v` AS SELECT 1",
      "CREATE GLOBAL TEMPORARY VIEW `g` AS SELECT 1",
      "CREATE OR REPLACE GLOBAL TEMPORARY VIEW `g` AS SELECT 1",
    ]);
  });

  it("reads rows", async () => {
    const { df, sql } = recorder();
    expect(await df.columns()).toEqual(["a"]);
    expect(await df.isEmpty()).toBe(false);
    expect(await df.head()).toEqual({ a: 1 });
    await df.head(2);
    expect(await df.first()).toEqual({ a: 1 });
    // The fake answers every row whatever it is asked, so the statements show the limits.
    expect(sql.map(norm)).toEqual([
      "SELECT * FROM (SELECT 1) AS _x LIMIT 0",
      "SELECT * FROM (SELECT 1) AS _x LIMIT 1",
      "SELECT * FROM (SELECT 1) AS _x LIMIT 1",
      "SELECT * FROM (SELECT 1) AS _x LIMIT 2",
      "SELECT * FROM (SELECT 1) AS _x LIMIT 1",
    ]);
    expect(await df.tail(2)).toEqual([{ a: 3 }, { a: 4 }]);
    expect(await df.tail(0)).toEqual([]);
    const seen: unknown[] = [];
    for await (const r of df.toLocalIterator()) seen.push(r);
    expect(seen).toHaveLength(4);
    expect(df.isStreaming).toBe(false);
  });

  it("reads no row from an empty result", async () => {
    const { df } = recorder([]);
    expect(await df.isEmpty()).toBe(true);
    expect(await df.head()).toBeUndefined();
    expect(await df.first()).toBeUndefined();
    expect(await df.tail(2)).toEqual([]);
  });
});

describe("Reader", () => {
  it.each<[string, (r: Reader) => DataFrame, string]>([
    ["orc", (r) => r.orc("/d/x.orc"), "SELECT * FROM orc.`/d/x.orc`"],
    ["text", (r) => r.text("/d/x`y.txt"), "SELECT * FROM text.`/d/x``y.txt`"],
    ["table", (r) => r.table("t"), "SELECT * FROM `t`"],
    ["table, qualified", (r) => r.table("db.t"), "SELECT * FROM `db`.`t`"],
    ["table, quoted part with a dot", (r) => r.table("db.`sales.2024`"), "SELECT * FROM `db`.`sales.2024`"],
    ["table, quoted part with a backtick", (r) => r.table("`a``b`.t"), "SELECT * FROM `a``b`.`t`"],
  ])("%s renders its SQL", async (_n, make, sql) => {
    const { sql: seen, backend } = recorder();
    await make(new Reader(backend)).collect();
    expect(seen).toEqual([sql]);
  });
});

describe("refusals", () => {
  it.each(["int) AS x, (1", "int, 2", "string -- x", "${t}", "array<int", "`", "struct<`x>", ""])("cast refuses %j", (type) => {
    expect(() => c("a").cast(type)).toThrow(TypeError);
    expect(() => c("a").tryCast(type)).toThrow(TypeError);
  });

  it("cast takes nested type names", () => {
    expect(c("a").cast("struct<`x y`: array<decimal(10,2)>, z: int>").sql).toBe(
      "CAST(`a` AS struct<`x y`: array<decimal(10,2)>, z: int>)",
    );
  });

  it("refuses a variable in a table or path, and an unpaired backtick", () => {
    const r = new Reader(recorder().backend);
    expect(() => r.table("${t}")).toThrow(TypeError);
    expect(() => r.text("/d/${x}")).toThrow(TypeError);
    expect(() => r.table("a`b")).toThrow(/INVALID_ATTRIBUTE_NAME_SYNTAX/);
  });

  it("keeps a backquoted view name whole", async () => {
    const { df, sql } = recorder();
    await df.createTempView("`a.b`");
    expect(sql).toEqual(["CREATE TEMPORARY VIEW `a.b` AS SELECT 1"]);
  });

  it("refuses a row offset outside INT, but not an unbounded end", () => {
    expect(() => Window.rowsBetween(0, 3_000_000_000)).toThrow(RangeError);
    expect(() => Window.rowsBetween(-3_000_000_000n, 0)).toThrow(RangeError);
    expect(() => Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)).not.toThrow();
    expect(() => Window.rangeBetween(0, 3_000_000_000)).not.toThrow();
  });

  it("names a grouped aggregate after the last part of the column", () => {
    const { df } = recorder();
    expect(df.groupBy("k").sum("s.x", "`a.b`").toSQL()).toMatch(/AS `sum\(x\)`, SUM\(`a\.b`\) AS `sum\(a\.b\)`/);
  });
});

describe("Reader options", () => {
  const read = () => new Reader(recorder().backend);
  it.each<[string, () => DataFrame, string]>([
    ["one option", () => read().format("csv").option("header", true).load("/a.csv"), "SELECT * FROM csv.`/a.csv` WITH ('header'='true')"],
    ["short form", () => read().options({ header: "true", sep: ";" }).csv("/a.csv"), "SELECT * FROM csv.`/a.csv` WITH ('header'='true', 'sep'=';')"],
    ["last key wins", () => read().option("Sep", ",").option("sep", "|").csv("/a"), "SELECT * FROM csv.`/a` WITH ('sep'='|')"],
    ["backslash", () => read().option("escape", "\\").csv("/a"), "SELECT * FROM csv.`/a` WITH ('escape'=r'\\')"],
    ["quote", () => read().option("quote", "'").csv("/a"), "SELECT * FROM csv.`/a` WITH ('quote'=r\"'\")"],
    ["path quoting", () => read().format("json").load("/a`b"), "SELECT * FROM json.`/a``b`"],
  ])("%s", (_, df, text) => expect(df().toSQL()).toBe(text));

  it("refuses what one statement cannot say", () => {
    for (const bad of [
      () => read().load("/a"),
      () => read().format("csv").load(),
      () => read().format("csv").load(["/a", "/b"]),
      () => read().schema("a INT"),
      () => read().option("x", `'"`).csv("/a"),
    ]) {
      expect(bad).toThrow(/KRISHIV_UNSUPPORTED_FEATURE/);
    }
    expect(() => read().option("x", "${y}").csv("/a")).toThrow(TypeError);
  });
});

describe("writers", () => {
  it.each<[string, (df: DataFrame) => Promise<void>, string]>([
    ["save", (d) => d.write.mode("overwrite").option("header", true).csv("/o"), "INSERT OVERWRITE DIRECTORY '/o' USING csv OPTIONS ('header'='true') SELECT 1"],
    ["save default source", (d) => d.write.mode("overwrite").save("/o's"), "INSERT OVERWRITE DIRECTORY r\"/o's\" USING parquet  SELECT 1"],
    ["saveAsTable", (d) => d.write.format("json").partitionBy("a").saveAsTable("s.t"), "CREATE TABLE `s`.`t` USING json PARTITIONED BY (`a`) AS SELECT 1"],
    ["saveAsTable ignore", (d) => d.write.mode("ignore").bucketBy(4, "a").sortBy("b").saveAsTable("t"), "CREATE TABLE IF NOT EXISTS `t` CLUSTERED BY (`a`) SORTED BY (`b`) INTO 4 BUCKETS AS SELECT 1"],
    ["insertInto", (d) => d.write.insertInto("t"), "INSERT INTO `t` SELECT 1"],
    ["insertInto overwrite", (d) => d.write.mode("overwrite").insertInto("t"), "INSERT OVERWRITE `t` SELECT 1"],
    ["create", (d) => d.writeTo("t").using("parquet").tableProperty("k", "v").partitionedBy("a").create(), "CREATE TABLE `t` USING parquet PARTITIONED BY (`a`) TBLPROPERTIES ('k'='v') AS SELECT 1"],
    ["replace", (d) => d.writeTo("t").replace(), "REPLACE TABLE `t` AS SELECT 1"],
    ["createOrReplace", (d) => d.writeTo("t").clusterBy("a").createOrReplace(), "CREATE OR REPLACE TABLE `t` CLUSTER BY (`a`) AS SELECT 1"],
    ["append", (d) => d.writeTo("t").append(), "INSERT INTO `t` BY NAME SELECT 1"],
  ])("%s", async (_, write, text) => {
    const { df, sql } = recorder();
    await write(df);
    expect(sql).toEqual([text]);
  });

  it.each<[string, (df: DataFrame) => Promise<void>]>([
    ["save without a mode", (d) => d.write.parquet("/o")],
    ["save append", (d) => d.write.mode("append").save("/o")],
    ["save partitioned", (d) => d.write.mode("overwrite").partitionBy("a").save("/o")],
    ["saveAsTable overwrite", (d) => d.write.mode("overwrite").saveAsTable("t")],
    ["saveAsTable append", (d) => d.write.mode("append").saveAsTable("t")],
    ["insertInto with options", (d) => d.write.option("a", 1).insertInto("t")],
    ["append with options", (d) => d.writeTo("t").option("a", 1).append()],
  ])("%s runs nothing", async (_, write) => {
    const { df, sql } = recorder();
    await expect(write(df)).rejects.toThrow(/KRISHIV_UNSUPPORTED_FEATURE/);
    expect(sql).toEqual([]);
  });
});
