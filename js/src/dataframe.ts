// SPDX-License-Identifier: Apache-2.0
import type { Table, Schema, RecordBatch } from "apache-arrow";
import type { Backend, ResultStream } from "./backend.js";
import { KrishivError } from "./errors.js";
import { collectTable, toObjects, type ObjectOptions, type Row } from "./result.js";

// Always backtick-quoted, so reserved words (`select`, `order`) work as column names.
// The engine rewrites `${...}` in the SQL text, identifiers included (`spark.sql.variable.substitute`),
// and an identifier has no escaped form that avoids it, so every identifier refuses it here.
const q = (name: string): string => {
  if (name.includes("${")) {
    throw new TypeError(`a column name cannot hold "\${": the engine would substitute a variable there (got ${name})`);
  }
  return "`" + name.replaceAll("`", "``") + "`";
};

/** The parts of a column name, split as Spark's `UnresolvedAttribute.parseAttributeName` splits it. */
function nameParts(name: string): string[] {
  const bad = () =>
    new KrishivError(
      `[INVALID_ATTRIBUTE_NAME_SYNTAX] Syntax error in the attribute name: ${name}. Check that backticks appear in pairs, a quoted string is a complete name part and use a backtick only inside quoted name parts. SQLSTATE: 42601`,
      { errorClass: "INVALID_ATTRIBUTE_NAME_SYNTAX", sqlState: "42601", messageParameters: { name } },
    );
  const parts: string[] = [];
  let part = "", quoted = false;
  for (let i = 0; i < name.length; i++) {
    const c = name[i];
    if (quoted) {
      if (c !== "`") part += c;
      else if (name[i + 1] === "`") { part += "`"; i++; }
      else {
        quoted = false;
        if (i + 1 < name.length && name[i + 1] !== ".") throw bad();
      }
    } else if (c === "`") {
      if (part !== "") throw bad();
      quoted = true;
    } else if (c === ".") {
      if (name[i - 1] === "." || i === 0 || i === name.length - 1) throw bad();
      parts.push(part);
      part = "";
    } else part += c;
  }
  if (quoted) throw bad();
  parts.push(part);
  return parts;
}

/** What a comparison or arithmetic method takes: a column, or a value used as a literal. */
export type Operand = Column | string | number | boolean | bigint | null;

/** A SQL expression. Built with `col`, `lit` and the functions; combine with the methods. */
export class Column {
  constructor(readonly sql: string) {}
  private bin(op: string, other: Operand): Column {
    return new Column(`(${this.sql} ${op} ${lit(other).sql})`);
  }
  eq(o: Operand) { return this.bin("=", o); }
  ne(o: Operand) { return this.bin("<>", o); }
  gt(o: Operand) { return this.bin(">", o); }
  ge(o: Operand) { return this.bin(">=", o); }
  lt(o: Operand) { return this.bin("<", o); }
  le(o: Operand) { return this.bin("<=", o); }
  plus(o: Operand) { return this.bin("+", o); }
  minus(o: Operand) { return this.bin("-", o); }
  times(o: Operand) { return this.bin("*", o); }
  divide(o: Operand) { return this.bin("/", o); }
  and(o: Column) { return this.bin("AND", o); }
  or(o: Column) { return this.bin("OR", o); }
  not() { return new Column(`(NOT ${this.sql})`); }
  isNull() { return new Column(`(${this.sql} IS NULL)`); }
  isNotNull() { return new Column(`(${this.sql} IS NOT NULL)`); }
  alias(name: string) { return new Column(`${this.sql} AS ${q(name)}`); }
  asc() { return new Column(`${this.sql} ASC`); }
  desc() { return new Column(`${this.sql} DESC`); }
}

/** A column by name: `a.b` is a nested name, a part in backticks is taken as written, `*` and `t.*` are stars. */
export function col(name: string): Column {
  const parts = nameParts(name);
  // A last part written as a bare `*` is a star; in backticks it is a column called `*`.
  const star = name === "*" || name.endsWith(".*");
  return new Column(parts.map((p, i) => (star && i === parts.length - 1 ? "*" : q(p))).join("."));
}

const BIGINT_MIN = -(2n ** 63n), BIGINT_MAX = 2n ** 63n - 1n;

/**
 * A literal. A safe integer (at most 2^53 - 1 in magnitude) is INT when it fits and BIGINT otherwise; any other
 * number, `-0` and an integer beyond that range included, is DOUBLE, so pass a `bigint` for a larger BIGINT. A `Date` is a
 * TIMESTAMP at that instant, bytes are BINARY and `null` is NULL. A string with a quote, a backslash or a
 * control character, or a `${`, is sent as the cast of its UTF-8 bytes, which reads the same with
 * `spark.sql.parser.escapedStringLiterals` on and off and is not rewritten by variable substitution. A lone
 * surrogate is sent as U+FFFD. A value of any other type throws a `TypeError`; a `Date` outside the years 0001 to
 * 9999 throws a `RangeError`.
 */
export function lit(v: Operand | Date | Uint8Array): Column {
  if (v instanceof Column) return v;
  if (v === null) return new Column("NULL");
  if (typeof v === "string") {
    if (!/['\\\p{Cc}\p{Cs}]|\$\{/u.test(v)) return new Column(`'${v}'`);
    return new Column(`CAST(X'${hex(new TextEncoder().encode(v))}' AS STRING)`);
  }
  if (typeof v === "boolean") return new Column(String(v));
  if (v instanceof Uint8Array) return new Column(`X'${hex(v)}'`);
  if (v instanceof Date) {
    const year = v.getUTCFullYear();
    if (!(year >= 1 && year <= 9999)) throw new RangeError(`${v.toISOString()} is outside the years 0001 to 9999`);
    const iso = v.toISOString();
    return new Column(`TIMESTAMP '${iso.slice(0, 10)} ${iso.slice(11, 23)}000+00:00'`);
  }
  if (typeof v === "bigint") {
    if (v < BIGINT_MIN || v > BIGINT_MAX) throw new RangeError(`${v} does not fit a BIGINT`);
    return new Column(`${v}L`);
  }
  if (typeof v !== "number") throw new TypeError(`cannot make a literal of a ${typeof v}`);
  if (Number.isSafeInteger(v) && !Object.is(v, -0)) {
    return new Column(v >= -2147483648 && v <= 2147483647 ? String(v) : `${v}L`);
  }
  if (!Number.isFinite(v)) return new Column(`CAST('${v}' AS DOUBLE)`);
  if (Object.is(v, -0)) return new Column("-0.0D");
  const text = String(v);
  return new Column(/[.e]/.test(text) ? `${text}D` : `${text}.0D`);
}

const hex = (bytes: Uint8Array): string =>
  Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("").toUpperCase();

const fn = (name: string) => (c: Column | string) => new Column(`${name}(${typeof c === "string" ? col(c).sql : c.sql})`);
export const sum = fn("SUM"), avg = fn("AVG"), min = fn("MIN"), max = fn("MAX");
export const count = (c: Column | string = "*") => new Column(`COUNT(${typeof c === "string" ? col(c).sql : c.sql})`);

export type Cols = (Column | string)[];
const sql = (c: Column | string): string => (typeof c === "string" ? col(c).sql : c.sql);

let aliasSeq = 0;

/** A lazy query. Builds SQL text, so it runs on every backend; nothing runs until an action. */
export class DataFrame {
  /** @internal use `Session.sql` or `Session.read` */
  constructor(private readonly backend: Backend, private readonly text: string) {}

  /** The SQL this DataFrame stands for. */
  toSQL(): string { return this.text; }

  private wrap(select: string, tail = ""): DataFrame {
    return new DataFrame(this.backend, `SELECT ${select} FROM (${this.text}) AS _t${++aliasSeq}${tail}`);
  }

  select(...cols: Cols): DataFrame { return this.wrap(cols.length ? cols.map(sql).join(", ") : "*"); }
  filter(cond: Column | string): DataFrame { return this.wrap("*", ` WHERE ${typeof cond === "string" ? cond : cond.sql}`); }
  where(cond: Column | string): DataFrame { return this.filter(cond); }
  orderBy(...cols: Cols): DataFrame { return this.wrap("*", ` ORDER BY ${cols.map(sql).join(", ")}`); }
  limit(n: number): DataFrame {
    if (!Number.isInteger(n) || n < 0) throw new RangeError("limit takes a non-negative integer");
    return this.wrap("*", ` LIMIT ${n}`);
  }
  distinct(): DataFrame { return this.wrap("DISTINCT *"); }
  withColumn(name: string, c: Column): DataFrame { return this.wrap(`*, ${c.sql} AS ${q(name)}`); }
  groupBy(...cols: Cols): GroupedData { return new GroupedData(this, cols.map(sql)); }

  /** Join on a condition, or on shared column names (USING). */
  join(other: DataFrame, on: Column | string[], how: "inner" | "left" | "right" | "full" | "cross" = "inner"): DataFrame {
    const kind = how === "full" ? "FULL OUTER" : how.toUpperCase();
    const a = `_l${++aliasSeq}`, b = `_r${aliasSeq}`;
    const cond = how === "cross" ? "" : Array.isArray(on) ? ` USING (${on.map(q).join(", ")})` : ` ON ${on.sql}`;
    return new DataFrame(this.backend, `SELECT * FROM (${this.text}) AS ${a} ${kind} JOIN (${other.text}) AS ${b}${cond}`);
  }

  /** @internal */ grouped(keys: string[], aggs: Column[]): DataFrame {
    const list = [...keys, ...aggs.map((a) => a.sql)].join(", ");
    return this.wrap(list, keys.length ? ` GROUP BY ${keys.join(", ")}` : "");
  }

  // actions
  private run(): Promise<ResultStream> { return this.backend.execute(this.text); }
  async toArrow(): Promise<Table> { return collectTable(await this.run()); }
  async collect(options?: ObjectOptions): Promise<Row[]> { return toObjects(await this.toArrow(), options); }
  async schema(): Promise<Schema> { return (await this.limit(0).run()).schema; }
  async *stream(): AsyncIterable<RecordBatch> { yield* (await this.run()).batches(); }
  async count(): Promise<number> {
    const [r] = await this.wrap("COUNT(*) AS n").collect({ bigint: "number" });
    return Number(r?.["n"] ?? 0);
  }
  async explain(): Promise<string> {
    const rows = await new DataFrame(this.backend, `EXPLAIN ${this.text}`).collect();
    return rows.map((r) => Object.values(r).join(" ")).join("\n");
  }
  async show(n = 20): Promise<string> {
    const rows = await this.limit(n).collect({ bigint: "string" });
    const names = rows[0] ? Object.keys(rows[0]) : (await this.schema()).fields.map((f) => f.name);
    const cells = rows.map((r) => names.map((k) => String(r[k] ?? "NULL")));
    const w = names.map((h, i) => Math.max(h.length, ...cells.map((c) => c[i]!.length)));
    const line = "+" + w.map((x) => "-".repeat(x + 2)).join("+") + "+";
    const fmt = (c: string[]) => "| " + c.map((x, i) => x.padEnd(w[i]!)).join(" | ") + " |";
    return [line, fmt(names), line, ...cells.map(fmt), line].join("\n");
  }
}

export class GroupedData {
  /** @internal use `DataFrame.groupBy` */
  constructor(private readonly df: DataFrame, private readonly keys: string[]) {}
  agg(...aggs: Column[]): DataFrame { return this.df.grouped(this.keys, aggs); }
  count(): DataFrame { return this.agg(count().alias("count")); }
}
