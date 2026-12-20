// SPDX-License-Identifier: Apache-2.0
// What the generated builders (`generated.ts`) render their arguments with. A number renders from the
// parameter's declared kind, never from the value (ADR 0063).
import { Column, col, lit, type Operand } from "../dataframe.js";

/** A column, or a string naming one. */
export type ColumnOrName = Column | string;

export { lit };

export function column(c: Column): Column {
  if (!(c instanceof Column)) throw new TypeError(`expected a Column, got ${typeof c}`);
  return c;
}

export function name(c: ColumnOrName): Column {
  return typeof c === "string" ? col(c) : column(c);
}

const INT_MIN = -(2n ** 31n), INT_MAX = 2n ** 31n - 1n;

/** An integer parameter: INT when it fits, else BIGINT. */
export function int(v: Column | number | bigint): Column {
  if (v instanceof Column) return v;
  if (typeof v === "number" && !Number.isSafeInteger(v)) {
    throw new TypeError(`expected an integer (a bigint above Number.MAX_SAFE_INTEGER), got ${v}`);
  }
  const n = BigInt(v);
  return n >= INT_MIN && n <= INT_MAX ? new Column(String(n)) : lit(n);
}

/** A floating-point parameter: a DOUBLE literal, also for a whole number. */
export function double(v: Column | number): Column {
  if (v instanceof Column) return v;
  if (typeof v !== "number") throw new TypeError(`expected a number, got ${typeof v}`);
  if (!Number.isFinite(v)) return new Column(`CAST('${v}' AS DOUBLE)`);
  if (Object.is(v, -0)) return new Column("-0.0D");
  const text = String(v);
  return new Column(/[.e]/.test(text) ? `${text}D` : `${text}.0D`);
}

export function nameOrInt(v: ColumnOrName | number | bigint): Column {
  return typeof v === "string" ? col(v) : int(v);
}

export function nameOrDouble(v: ColumnOrName | number): Column {
  return typeof v === "string" ? col(v) : double(v);
}

export function options(o: Record<string, string>): Column {
  if (o instanceof Column) throw new TypeError("expected an object of option names to values, got a Column");
  if (typeof o !== "object" || o === null || Array.isArray(o)) {
    throw new TypeError(`expected an object of option names to values, got ${o === null ? "null" : Array.isArray(o) ? "an array" : typeof o}`);
  }
  const entries = Object.entries(o);
  for (const [k, v] of entries) {
    if (typeof v !== "string") throw new TypeError(`option ${k} must be a string, got ${typeof v}`);
  }
  return call("map", entries.flatMap(([k, v]) => [lit(k), lit(v)]));
}

/** A random INT seed, as PySpark draws one for `count_min_sketch` when none is given. */
export function randomSeed(): Column {
  return new Column(String((Math.random() * 2 ** 32) | 0));
}

export function call(fn: string, args: Column[]): Column {
  return new Column(`${fn}(${args.map((a) => a.sql).join(", ")})`);
}

export type { Operand };
