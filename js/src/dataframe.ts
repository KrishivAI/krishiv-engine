// SPDX-License-Identifier: Apache-2.0
import { Table, type Schema, type RecordBatch } from "apache-arrow";
import type { Backend, ResultStream } from "./backend.js";
import { KrishivError } from "./errors.js";
import { collectTable, toObjects, type ObjectOptions, type Row } from "./result.js";
import { DataFrameWriter, DataFrameWriterV2 } from "./writer.js";

// Always backtick-quoted, so reserved words (`select`, `order`) work as column names.
// The engine rewrites `${...}` in the SQL text, identifiers included (`spark.sql.variable.substitute`),
// and an identifier has no escaped form that avoids it, so every identifier refuses it here.
/** @internal */
export const q = (name: string): string => {
  if (name.includes("${")) {
    throw new TypeError(`a name or path cannot hold "\${": the engine would substitute a variable there (got ${name})`);
  }
  return "`" + name.replaceAll("`", "``") + "`";
};

/** @internal The parts of a dotted name, split as Spark's `UnresolvedAttribute.parseAttributeName` splits it. */
export function nameParts(name: string): string[] {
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

/** A type name (`decimal(10,2)`, `struct<a: int>`): the text goes into the SQL, so nothing may close the cast. */
/** @internal */
export function typeName(type: string): string {
  let depth = 0;
  let quoted = false;
  for (const c of type) {
    if (c === "`") quoted = !quoted;
    else if (quoted) continue;
    else if (c === "(" || c === "<") depth++;
    else if (c === ")" || c === ">") depth--;
    if (depth < 0 || (c === "," && depth === 0)) {
      depth = -1;
      break;
    }
  }
  if (quoted || depth !== 0 || !/^[A-Za-z0-9_ (),<>:`]+$/.test(type)) throw new TypeError(`not a type name: ${type}`);
  return type;
}

/** What a comparison or arithmetic method takes: a column, or a value used as a literal. */
export type Operand = Column | string | number | boolean | bigint | null;

/** A SQL expression. Built with `col`, `lit` and the functions; combine with the methods. */
export class Column {
  /** @internal `caseBody` is the text of an open CASE (before its END), so `when` and `otherwise` can extend it. */
  constructor(readonly sql: string, readonly caseBody?: string) {}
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
  ascNullsFirst() { return new Column(`${this.sql} ASC NULLS FIRST`); }
  ascNullsLast() { return new Column(`${this.sql} ASC NULLS LAST`); }
  descNullsFirst() { return new Column(`${this.sql} DESC NULLS FIRST`); }
  descNullsLast() { return new Column(`${this.sql} DESC NULLS LAST`); }
  /** Same as `alias`. */
  name(name: string) { return this.alias(name); }

  /** This value as `type`, a Spark SQL type name. */
  cast(type: string) { return new Column(`CAST(${this.sql} AS ${typeName(type)})`); }
  astype(type: string) { return this.cast(type); }
  tryCast(type: string) { return new Column(`TRY_CAST(${this.sql} AS ${typeName(type)})`); }

  /** `>= lower` and `<= upper`, as PySpark builds it. */
  between(lower: Operand, upper: Operand) { return this.ge(lower).and(this.le(upper)); }
  /** `<=>`: equal, and two NULLs are equal. */
  eqNullSafe(o: Operand) { return this.bin("<=>", o); }
  isNaN() { return new Column(`isnan(${this.sql})`); }
  /**
   * True when the value is one of `values` (or of the one array passed). An empty list is false, for NULL too, as
   * Spark 4 answers it; Spark 3.5 and `spark.sql.legacy.nullInEmptyListBehavior` answer NULL there, this does not.
   */
  isin(...values: (Operand | Operand[])[]) {
    const list = (values.length === 1 && Array.isArray(values[0]) ? values[0] : values.flat()).map((v) => lit(v).sql);
    // `IN ()` is a syntax error.
    if (list.length === 0) return new Column("FALSE");
    return new Column(`(${this.sql} IN (${list.join(", ")}))`);
  }

  like(pattern: string) { return this.bin("LIKE", pattern); }
  ilike(pattern: string) { return this.bin("ILIKE", pattern); }
  rlike(pattern: string) { return this.bin("RLIKE", pattern); }
  contains(o: Operand) { return new Column(`contains(${this.sql}, ${lit(o).sql})`); }
  startsWith(o: Operand) { return new Column(`startswith(${this.sql}, ${lit(o).sql})`); }
  endsWith(o: Operand) { return new Column(`endswith(${this.sql}, ${lit(o).sql})`); }
  /** `length` characters from the 1-based `start`. */
  substr(start: number | Column, length: number | Column) { return new Column(`substr(${this.sql}, ${lit(start).sql}, ${lit(length).sql})`); }

  bitwiseAND(o: Operand) { return this.bin("&", o); }
  bitwiseOR(o: Operand) { return this.bin("|", o); }
  bitwiseXOR(o: Operand) { return this.bin("^", o); }

  /** The element at a 0-based index of an array, or the value at a key of a map. */
  getItem(key: Operand) { return new Column(`${this.sql}[${lit(key).sql}]`); }
  /** The field of a struct. */
  getField(name: string) { return new Column(`${this.sql}.${q(name)}`); }

  /** Adds a branch to a `when(...)` chain. */
  when(cond: Column, value: Operand): Column {
    if (this.caseBody === undefined) throw new RangeError("when() continues a when(...) chain; start one with when(cond, value)");
    const body = `${this.caseBody} WHEN ${cond.sql} THEN ${lit(value).sql}`;
    return new Column(`${body} END`, body);
  }
  /** Closes a `when(...)` chain with the value for every other row. */
  otherwise(value: Operand): Column {
    if (this.caseBody === undefined) throw new RangeError("otherwise() closes a when(...) chain; start one with when(cond, value)");
    return new Column(`${this.caseBody} ELSE ${lit(value).sql} END`);
  }

  /** This window function over `spec`. */
  over(spec: WindowSpec): Column { return new Column(`${this.sql} OVER (${spec.render()})`); }
}

/** `CASE WHEN cond THEN value ...`; continue with `.when(...)` and close with `.otherwise(...)`. */
export function when(cond: Column, value: Operand): Column {
  const body = `CASE WHEN ${cond.sql} THEN ${lit(value).sql}`;
  return new Column(`${body} END`, body);
}

const MAX_BOUND = 2n ** 63n - 1n;

/** One end of a frame: `Window.unboundedPreceding`, `Window.currentRow`, `Window.unboundedFollowing`, or an offset. */
function frameBound(n: number | bigint): string {
  if (typeof n === "number" && !Number.isSafeInteger(n)) throw new RangeError("a frame bound is an integer");
  const v = BigInt(n);
  if (v <= -MAX_BOUND) return "UNBOUNDED PRECEDING";
  if (v >= MAX_BOUND) return "UNBOUNDED FOLLOWING";
  return v === 0n ? "CURRENT ROW" : v < 0n ? `${-v} PRECEDING` : `${v} FOLLOWING`;
}

/** The partitioning, ordering and frame of a window function; start from `Window`. */
export class WindowSpec {
  /** @internal use `Window` */
  constructor(private readonly by: string[] = [], private readonly order: string[] = [], private readonly frame = "") {}
  partitionBy(...cols: Cols): WindowSpec { return new WindowSpec(cols.map(sql), this.order, this.frame); }
  orderBy(...cols: Cols): WindowSpec { return new WindowSpec(this.by, cols.map(sql), this.frame); }
  rowsBetween(start: number | bigint, end: number | bigint): WindowSpec {
    for (const n of [start, end]) {
      // Spark's row offsets are INT; only the unbounded ends are larger.
      if (n > -MAX_BOUND && n < MAX_BOUND && (n < -2147483648 || n > 2147483647)) {
        throw new RangeError(`a row offset must fit an INT (got ${n})`);
      }
    }
    return new WindowSpec(this.by, this.order, `ROWS BETWEEN ${frameBound(start)} AND ${frameBound(end)}`);
  }
  rangeBetween(start: number | bigint, end: number | bigint): WindowSpec {
    return new WindowSpec(this.by, this.order, `RANGE BETWEEN ${frameBound(start)} AND ${frameBound(end)}`);
  }
  /** @internal */ render(): string {
    return [this.by.length ? `PARTITION BY ${this.by.join(", ")}` : "", this.order.length ? `ORDER BY ${this.order.join(", ")}` : "", this.frame]
      .filter(Boolean)
      .join(" ");
  }
}

export class Window {
  static readonly unboundedPreceding: bigint = -(2n ** 63n);
  static readonly unboundedFollowing: bigint = 2n ** 63n - 1n;
  static readonly currentRow: bigint = 0n;
  static partitionBy(...cols: Cols): WindowSpec { return new WindowSpec().partitionBy(...cols); }
  static orderBy(...cols: Cols): WindowSpec { return new WindowSpec().orderBy(...cols); }
  static rowsBetween(start: number | bigint, end: number | bigint): WindowSpec { return new WindowSpec().rowsBetween(start, end); }
  static rangeBetween(start: number | bigint, end: number | bigint): WindowSpec { return new WindowSpec().rangeBetween(start, end); }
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
  /** Same as `orderBy`. */
  sort(...cols: Cols): DataFrame { return this.orderBy(...cols); }
  /** Skips the first `n` rows; Spark reads it after the ordering, so use it after `orderBy`. */
  offset(n: number): DataFrame {
    if (!Number.isInteger(n) || n < 0) throw new RangeError("offset takes a non-negative integer");
    return this.wrap("*", ` OFFSET ${n}`);
  }
  distinct(): DataFrame { return this.wrap("DISTINCT *"); }
  selectExpr(...exprs: string[]): DataFrame { return this.wrap(exprs.length ? exprs.join(", ") : "*"); }
  /**
   * Adds the columns. Unlike PySpark, a name the query already has is not replaced: the result has both, and a later
   * reference to that name is ambiguous.
   */
  withColumns(cols: Record<string, Column>): DataFrame {
    const items = Object.entries(cols).map(([n, c]) => `${c.sql} AS ${q(n)}`);
    return this.wrap(["*", ...items].join(", "));
  }
  /** Applies `f` to this DataFrame; for chaining your own steps. */
  transform(f: (df: DataFrame) => DataFrame): DataFrame { return f(this); }
  /** A DataFrame built here is never a stream. */
  get isStreaming(): boolean { return false; }

  private setOp(op: string, other: DataFrame): DataFrame {
    const a = `_l${++aliasSeq}`, b = `_r${aliasSeq}`;
    return new DataFrame(this.backend, `SELECT * FROM (${this.text}) AS ${a} ${op} SELECT * FROM (${other.text}) AS ${b}`);
  }
  /** Rows of both, duplicates kept; columns match by position. */
  union(other: DataFrame): DataFrame { return this.setOp("UNION ALL", other); }
  unionAll(other: DataFrame): DataFrame { return this.union(other); }
  intersect(other: DataFrame): DataFrame { return this.setOp("INTERSECT DISTINCT", other); }
  intersectAll(other: DataFrame): DataFrame { return this.setOp("INTERSECT ALL", other); }
  /** Rows of this one that are not in `other`, duplicates removed. */
  subtract(other: DataFrame): DataFrame { return this.setOp("EXCEPT DISTINCT", other); }
  exceptAll(other: DataFrame): DataFrame { return this.setOp("EXCEPT ALL", other); }
  crossJoin(other: DataFrame): DataFrame { return this.join(other, [], "cross"); }
  /** Adds one column; like `withColumns`, it does not replace a column of the same name. */
  withColumn(name: string, c: Column): DataFrame { return this.wrap(`*, ${c.sql} AS ${q(name)}`); }
  groupBy(...cols: Cols): GroupedData { return new GroupedData(this, cols.map(sql)); }
  rollup(...cols: Cols): GroupedData { return new GroupedData(this, cols.map(sql), "ROLLUP"); }
  cube(...cols: Cols): GroupedData { return new GroupedData(this, cols.map(sql), "CUBE"); }
  /** Aggregates the whole DataFrame into one row. */
  agg(...aggs: Column[]): DataFrame { return this.grouped([], aggs); }

  /** Join on a condition, or on shared column names (USING). */
  join(other: DataFrame, on: Column | string[], how: "inner" | "left" | "right" | "full" | "cross" = "inner"): DataFrame {
    const kind = how === "full" ? "FULL OUTER" : how.toUpperCase();
    const a = `_l${++aliasSeq}`, b = `_r${aliasSeq}`;
    const cond = how === "cross" ? "" : Array.isArray(on) ? ` USING (${on.map(q).join(", ")})` : ` ON ${on.sql}`;
    return new DataFrame(this.backend, `SELECT * FROM (${this.text}) AS ${a} ${kind} JOIN (${other.text}) AS ${b}${cond}`);
  }

  /** @internal */ grouped(keys: string[], aggs: Column[], mode?: "ROLLUP" | "CUBE"): DataFrame {
    const list = [...keys, ...aggs.map((a) => a.sql)].join(", ");
    const by = mode ? `${mode} (${keys.join(", ")})` : keys.join(", ");
    return this.wrap(list, keys.length ? ` GROUP BY ${by}` : "");
  }

  private async view(kind: string, name: string): Promise<void> {
    const r = await this.backend.execute(`CREATE ${kind} VIEW ${nameParts(name).map(q).join(".")} AS ${this.text}`);
    for await (const _ of r.batches()) { /* a statement answers no rows; drain it */ }
  }
  /** A temporary view of this query; fails when the name is taken. */
  createTempView(name: string): Promise<void> { return this.view("TEMPORARY", name); }
  createOrReplaceTempView(name: string): Promise<void> { return this.view("OR REPLACE TEMPORARY", name); }
  createGlobalTempView(name: string): Promise<void> { return this.view("GLOBAL TEMPORARY", name); }
  createOrReplaceGlobalTempView(name: string): Promise<void> { return this.view("OR REPLACE GLOBAL TEMPORARY", name); }

  /** Writes the result to files or a table. */
  get write(): DataFrameWriter { return new DataFrameWriter(this.backend, this.text); }
  /** Creates, replaces or appends to the table `table` from this query. */
  writeTo(table: string): DataFrameWriterV2 { return new DataFrameWriterV2(this.backend, this.text, table); }

  // actions
  private run(): Promise<ResultStream> { return this.backend.execute(this.text); }
  async toArrow(): Promise<Table> { return collectTable(await this.run()); }
  async collect(options?: ObjectOptions): Promise<Row[]> { return toObjects(await this.toArrow(), options); }
  async schema(): Promise<Schema> { return (await this.limit(0).run()).schema; }
  async *stream(): AsyncIterable<RecordBatch> { yield* (await this.run()).batches(); }
  /** The column names. */
  async columns(): Promise<string[]> { return (await this.schema()).fields.map((f) => f.name); }
  async isEmpty(): Promise<boolean> { return (await this.limit(1).toArrow()).numRows === 0; }
  /** The first `n` rows. */
  take(n: number, options?: ObjectOptions): Promise<Row[]> { return this.limit(n).collect(options); }
  /** The first row (`undefined` when there is none), or with `n` the first `n` rows. */
  head(): Promise<Row | undefined>;
  head(n: number, options?: ObjectOptions): Promise<Row[]>;
  async head(n?: number, options?: ObjectOptions): Promise<Row | Row[] | undefined> {
    return n === undefined ? (await this.take(1))[0] : this.take(n, options);
  }
  async first(options?: ObjectOptions): Promise<Row | undefined> { return (await this.take(1, options))[0]; }
  /** The last `n` rows. Reads every row, as Spark does, and holds `n` of them and one batch at a time. */
  async tail(n: number, options?: ObjectOptions): Promise<Row[]> {
    if (!Number.isInteger(n) || n < 0) throw new RangeError("tail takes a non-negative integer");
    let last: Row[] = [];
    for await (const b of this.stream()) {
      if (n > 0) last = last.concat(toObjects(new Table(b), options).slice(-n)).slice(-n);
    }
    return last;
  }
  /** The rows one at a time, a batch in memory at once. */
  async *toLocalIterator(options?: ObjectOptions): AsyncIterable<Row> {
    for await (const b of this.stream()) yield* toObjects(new Table(b), options);
  }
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
  constructor(private readonly df: DataFrame, private readonly keys: string[], private readonly mode?: "ROLLUP" | "CUBE") {}
  agg(...aggs: Column[]): DataFrame { return this.df.grouped(this.keys, aggs, this.mode); }
  count(): DataFrame { return this.agg(count().alias("count")); }
  // The SQL text does not know the columns, so these need them named (Spark's no-argument form takes every numeric one).
  private each(f: (c: Column | string) => Column, name: string, cols: string[]): DataFrame {
    if (cols.length === 0) throw new RangeError(`${name}() needs the column names: the columns of a query are not known before it runs`);
    return this.agg(...cols.map((c) => f(c).alias(`${name}(${nameParts(c).at(-1)})`)));
  }
  // PySpark refuses a non-numeric column in these (NOT_NUMERIC_COLUMNS). The SQL text has no schema to check, so
  // they answer as the SQL aggregate of the same name does.
  /** The sum of each named column. Unlike PySpark, a non-numeric column is not refused: the SQL function decides. */
  sum(...cols: string[]): DataFrame { return this.each(sum, "sum", cols); }
  /** The average of each named column; see `sum` about non-numeric columns. */
  avg(...cols: string[]): DataFrame { return this.each(avg, "avg", cols); }
  mean(...cols: string[]): DataFrame { return this.each(avg, "avg", cols); }
  /** The smallest value of each named column, of any orderable type (PySpark takes numeric columns only). */
  min(...cols: string[]): DataFrame { return this.each(min, "min", cols); }
  /** The largest value of each named column, of any orderable type (PySpark takes numeric columns only). */
  max(...cols: string[]): DataFrame { return this.each(max, "max", cols); }
}
