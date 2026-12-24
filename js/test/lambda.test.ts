// SPDX-License-Identifier: Apache-2.0
// The hand-written builders of `src/functions/lambda.ts`: higher-order functions, `stack`, `log`,
// `unixTimestamp` (IE-1 slice 2b). The SQL text covers remote mode; with the real addon each runs on the engine.
import { describe, expect, it } from "vitest";
import { NATIVE_ENGINE_ENV } from "../src/embedded.js";
import { Session, col, lit, type Column } from "../src/index.js";
import * as f from "../src/functions/lambda.js";

/** The SQL with the per-process token and counter of the lambda variables replaced by `L<n>`. */
function norm(c: Column): string {
  const ids = new Map<string, string>();
  return c.sql.replace(/__krishiv_lambda_[0-9a-f]+_(\d+)_([xyz])/g, (_, id: string, base: string) => {
    if (!ids.has(id)) ids.set(id, `L${ids.size}`);
    return `${ids.get(id)}${base}`;
  });
}

describe("higher-order builders render SQL lambdas", () => {
  it.each([
    ["transform", () => f.transform("a", (x) => x.plus(1)), "transform(`a`, L0x -> (L0x + 1))"],
    ["transform with index", () => f.transform("a", (x, i) => x.plus(i)), "transform(`a`, (L0x, L0y) -> (L0x + L0y))"],
    ["filter", () => f.filter(col("a"), (x) => x.gt(0)), "filter(`a`, L0x -> (L0x > 0))"],
    ["exists", () => f.exists("a", (x) => x.isNull()), "exists(`a`, L0x -> (L0x IS NULL))"],
    ["forall", () => f.forall("a", (x) => x.isNotNull()), "forall(`a`, L0x -> (L0x IS NOT NULL))"],
    ["aggregate", () => f.aggregate("a", "z", (acc, x) => acc.plus(x)), "aggregate(`a`, `z`, (L0x, L0y) -> (L0x + L0y))"],
    [
      "aggregate with finish",
      () => f.aggregate("a", "z", (acc, x) => acc.plus(x), (acc) => acc.times(2)),
      "aggregate(`a`, `z`, (L0x, L0y) -> (L0x + L0y), L1x -> (L1x * 2))",
    ],
    ["reduce", () => f.reduce("a", "z", (acc, x) => acc.plus(x)), "aggregate(`a`, `z`, (L0x, L0y) -> (L0x + L0y))"],
    ["zipWith", () => f.zipWith("a", "b", (l, r) => l.plus(r)), "zip_with(`a`, `b`, (L0x, L0y) -> (L0x + L0y))"],
    ["mapFilter", () => f.mapFilter("m", (k, v) => v.gt(k)), "map_filter(`m`, (L0x, L0y) -> (L0y > L0x))"],
    [
      "mapZipWith",
      () => f.mapZipWith("m", "n", (k, a, b) => a.plus(b)),
      "map_zip_with(`m`, `n`, (L0x, L0y, L0z) -> (L0y + L0z))",
    ],
    ["transformKeys", () => f.transformKeys("m", (k, v) => k), "transform_keys(`m`, (L0x, L0y) -> L0x)"],
    ["transformValues", () => f.transformValues("m", (k, v) => v), "transform_values(`m`, (L0x, L0y) -> L0y)"],
    ["arraySort", () => f.arraySort("a"), "array_sort(`a`)"],
    ["arraySort with comparator", () => f.arraySort("a", (l, r) => l.minus(r)), "array_sort(`a`, (L0x, L0y) -> (L0x - L0y))"],
  ])("%s", (_, build, sql) => {
    expect(norm(build())).toBe(sql);
  });

  it("gives a lambda inside a lambda its own variables", () => {
    const sql = norm(f.transform("a", (x) => f.exists("b", (y) => y.eq(x))));
    expect(sql).toBe("transform(`a`, L0x -> exists(`b`, L1x -> (L1x = L0x)))");
  });

  it("reads a user column called x_0 as the column", () => {
    expect(norm(f.transform("a", (x) => x.plus(col("x_0"))))).toBe("transform(`a`, L0x -> (L0x + `x_0`))");
  });

  it("refuses a function of no or four parameters, a non-function and a non-Column body", () => {
    expect(() => f.transform("a", (() => lit(1)) as never)).toThrow(/WRONG_NUM_ARGS_FOR_HIGHER_ORDER_FUNCTION/);
    expect(() => f.transform("a", ((a: Column, b: Column, c: Column, d: Column) => a) as never)).toThrow(
      /WRONG_NUM_ARGS_FOR_HIGHER_ORDER_FUNCTION/,
    );
    expect(() => f.transform("a", 1 as never)).toThrow(TypeError);
    expect(() => f.transform("a", ((x: Column) => 1) as never)).toThrow(/HIGHER_ORDER_FUNCTION_SHOULD_RETURN_COLUMN/);
  });
});

describe("arity errors", () => {
  it("name the counts the function accepts", () => {
    const three = ((x: unknown, i: unknown, more: unknown) => x) as never;
    expect(() => f.transform("a", three)).toThrow(/between 1 and 2 arguments, but takes 3/);
    expect(() => f.filter("a", three)).toThrow(/between 1 and 2 arguments, but takes 3/);
    expect(() => f.exists("a", ((x: Column, y: Column) => x) as never)).toThrow(/take 1 argument, but takes 2/);
  });
});

describe("stack, log and unixTimestamp", () => {
  it("stack takes the row count as a number", () => {
    expect(f.stack(2, "a", "b", "c", "d").sql).toBe("stack(2, `a`, `b`, `c`, `d`)");
  });
  it("a callback that ignores trailing arguments still gets the arity Spark requires", () => {
    expect(norm(f.transformKeys("m", (k) => k))).toBe("transform_keys(`m`, (L0x, L0y) -> L0x)");
    expect(norm(f.mapZipWith("a", "b", (k) => k))).toBe("map_zip_with(`a`, `b`, (L0x, L0y, L0z) -> L0x)");
    expect(norm(f.aggregate("a", "z", (acc) => acc))).toBe("aggregate(`a`, `z`, (L0x, L0y) -> L0x)");
  });

  it("a callback that wants more arguments than the function passes is refused", () => {
    expect(() => f.exists("a", ((x: Column, y: Column) => x) as never)).toThrow(/WRONG_NUM_ARGS/);
  });

  it("indexed picks the one- or two-parameter form when f.length cannot say", () => {
    expect(norm(f.transform("a", (x, i = lit(0)) => x.plus(i), true))).toBe("transform(`a`, (L0x, L0y) -> (L0x + L0y))");
    expect(norm(f.filter("a", (x) => x.gt(1), false))).toBe("filter(`a`, L0x -> (L0x > 1))");
  });

  it("log of a number is ln of a DOUBLE literal", () => {
    expect(f.log(10).sql).toBe("ln(10.0D)");
  });

  it("log is ln of one column and log(base, column) of two", () => {
    expect(f.log("a").sql).toBe("ln(`a`)");
    expect(f.log(2, "a").sql).toBe("log(2.0D, `a`)");
    expect(f.log("b", "a").sql).toBe("log(`b`, `a`)");
  });
  it("unixTimestamp with no timestamp has no arguments", () => {
    expect(f.unixTimestamp().sql).toBe("unix_timestamp()");
    expect(f.unixTimestamp("t").sql).toBe("unix_timestamp(`t`, 'yyyy-MM-dd HH:mm:ss')");
    expect(f.unixTimestamp("t", "yyyy").sql).toBe("unix_timestamp(`t`, 'yyyy')");
  });
});

const real = process.env[NATIVE_ENGINE_ENV];
describe.skipIf(!real)("on the engine (real addon)", () => {
  it("runs the higher-order builders", async () => {
    const s = await Session.builder().getOrCreate();
    try {
      const one = async (c: Column) => (await s.sql(`SELECT ${c.sql} AS v FROM (SELECT array(1, 2, 3) AS a) t`).toArrow()).getChildAt(0)!.get(0);
      expect(String(await one(f.aggregate("a", lit(0), (acc, x) => acc.plus(x))))).toBe("6");
      expect(await one(f.exists("a", (x) => x.gt(2)))).toBe(true);
      expect(await one(f.forall("a", (x) => x.gt(2)))).toBe(false);
      expect(Array.from((await one(f.filter("a", (x) => x.gt(1)))) as Iterable<number>)).toEqual([2, 3]);
      // One run of each other builder: what matters here is that the engine parses and binds its text.
      const a = "array(1, 2, 3)";
      const m = "map('k', 1)";
      const rows = async (c: Column) =>
        (await s.sql(`SELECT ${c.sql} FROM (SELECT ${a} AS a, ${m} AS m) t`).toArrow()).numRows;
      for (const c of [
        f.transform("a", (x, i) => x.plus(i)),
        f.transform("a", (x) => f.exists("a", (y) => y.eq(x))),
        f.reduce("a", lit(0), (acc, x) => acc.plus(x), (acc) => acc.times(2)),
        f.zipWith("a", "a", (l, r) => l.plus(r)),
        f.mapFilter("m", (k, v) => v.gt(0)),
        f.mapZipWith("m", "m", (k, x, y) => x.plus(y)),
        f.transformKeys("m", (k) => k),
        f.transformValues("m", (k, v) => v),
        f.arraySort("a"),
        f.arraySort("a", (l, r) => l.minus(r)),
        f.log(10),
        f.log(2, lit(8)),
        f.unixTimestamp(),
        f.unixTimestamp(lit("2026-01-01 00:00:00")),
      ]) {
        expect(await rows(c), c.sql).toBe(1);
      }
      expect((await s.sql(`SELECT ${f.stack(2, lit(1), lit(2)).sql}`).toArrow()).numRows).toBe(2);
    } finally {
      await s.close();
    }
  });
});
