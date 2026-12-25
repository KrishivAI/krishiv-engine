// SPDX-License-Identifier: Apache-2.0
import { describe, expect, it } from "vitest";
import { Schema } from "apache-arrow";
import type { Backend } from "../src/backend.js";
import { KrishivError, Session, col, lit } from "../src/index.js";

/** A session whose statements are only logged. */
function logged(fail?: Error) {
  const sql: string[] = [];
  let drained = 0;
  const backend: Backend = {
    async execute(text) {
      sql.push(text);
      return {
        schema: new Schema([]),
        async *batches() {
          if (fail) throw fail;
          drained++;
        },
      };
    },
    async setConf() {},
    async getConf() { return undefined; },
    async close() {},
  };
  return { session: new Session(backend), sql, drained: () => drained };
}

describe("udf.register with a function", () => {
  it("sends the source text and returns a caller", async () => {
    const { session, sql, drained } = logged();
    const slug = await session.udf.register("slug", (s: string) => s.trim(), { args: ["STRING"], returns: "STRING" });
    expect(sql).toEqual([
      "CREATE OR REPLACE TEMPORARY FUNCTION `slug`(`p0` STRING) RETURNS STRING LANGUAGE JAVASCRIPT AS " +
        "$$return ((s) => s.trim())(p0);\n$$",
    ]);
    expect(drained()).toBe(1);
    expect(slug("title").sql).toBe("`slug`(`title`)");
    expect(slug(lit("a b")).sql).toBe("`slug`('a b')");
    expect(slug(col("a").plus(1)).sql).toMatch(/^`slug`\(/);
  });

  it("takes every form of function expression", async () => {
    const { session, sql } = logged();
    const forms = ["x => x + 1", "$y => $y", "(a, b) => a", "function (x) { return x; }", "function named(x) { return x; }", "() => 1"];
    for (const source of forms) {
      const fn = new Function(`return (${source});`)() as (...a: unknown[]) => unknown;
      await session.udf.register("f", fn, { args: ["INT", "INT"], returns: "INT" });
      expect(sql.at(-1)).toContain(`return (${source})(p0, p1);`);
    }
  });

  it("says when a function is not deterministic", async () => {
    const { session, sql } = logged();
    await session.udf.register("r", () => Math.random(), { args: [], returns: "DOUBLE", deterministic: false });
    expect(sql[0]).toContain("`r`() RETURNS DOUBLE LANGUAGE JAVASCRIPT NOT DETERMINISTIC AS $$");
  });

  it("refuses what has no usable source", async () => {
    const { session, sql } = logged();
    const types = { args: ["INT"], returns: "INT" };
    class Point {}
    class Point3 extends Point {}
    const holder = { method(x: number) { return x; } };
    const refused: [unknown, RegExp][] = [
      [Math.abs, /built-in or bound/],
      [((x: number) => x).bind(null), /built-in or bound/],
      [async (x: number) => x, /async function/],
      [function* (x: number) { yield x; }, /async function, a generator/],
      [Point, /not a class or a method/],
      [Point3, /derived class/],
      [holder.method, /not a class or a method/],
      [(_a: number, _b: number) => 1, /2 parameters but args has 1/],
      [1, /expected a function or its source text, got number/],
    ];
    for (const [fn, message] of refused) {
      await expect(session.udf.register("f", fn as never, types)).rejects.toThrow(message);
    }
    expect(sql).toEqual([]);
  });
});

describe("udf.register with source text", () => {
  it("names the arguments and the language", async () => {
    const { session, sql } = logged();
    const add = await session.udf.register("add", "return a + (b as number);", {
      args: { a: "INT", b: "ARRAY<STRUCT<x: INT>>" },
      returns: "DECIMAL(10, 2)",
      language: "typescript",
    });
    expect(sql[0]).toBe(
      "CREATE OR REPLACE TEMPORARY FUNCTION `add`(`a` INT, `b` ARRAY<STRUCT<x: INT>>) RETURNS DECIMAL(10, 2) " +
        "LANGUAGE TYPESCRIPT AS $$return a + (b as number);\n$$",
    );
    expect(add("x", "y").sql).toBe("`add`(`x`, `y`)");
  });

  it("picks a dollar tag that the source does not hold", async () => {
    const { session, sql } = logged();
    const types = { args: {}, returns: "STRING" };
    await session.udf.register("f", "return '$$' + '$js$'; // $", types);
    expect(sql[0]).toMatch(/ AS \$jsx\$return '\$\$' \+ '\$js\$'; \/\/ \$\n\$jsx\$$/);
    await session.udf.register("f", "return `${1}`;", types);
    expect(sql[1]).toMatch(/ AS \$\$return `\$\{1\}`;\n\$\$$/);
  });

  it("refuses wrong options and names before a statement runs", async () => {
    const { session, sql } = logged();
    const ok = { args: { a: "INT" }, returns: "INT" };
    await expect(session.udf.register("a.b", "return 1;", ok)).rejects.toThrow(/one part/);
    await expect(session.udf.register("f", "return 1;", { ...ok, returns: "INT) x (" })).rejects.toThrow(/not a type name/);
    await expect(session.udf.register("f", "return 1;", { ...ok, language: "python" as never })).rejects.toThrow(/unknown language: python/);
    await expect(session.udf.register("f", "return 1;", { args: ["INT"], returns: "INT" } as never)).rejects.toThrow(/named arguments/);
    await expect(session.udf.register("f", ((a: number) => a) as never, ok as never)).rejects.toThrow(/argument types in order/);
    expect(sql).toEqual([]);
  });

  it("passes the engine's error on", async () => {
    const { session } = logged(new KrishivError("bad", { errorClass: "FAILED_EXECUTE_UDF" }));
    await expect(session.udf.register("f", "return (", { args: {}, returns: "INT" })).rejects.toMatchObject({ errorClass: "FAILED_EXECUTE_UDF" });
  });
});
