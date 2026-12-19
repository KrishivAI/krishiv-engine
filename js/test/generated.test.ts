// SPDX-License-Identifier: Apache-2.0
// One test per generated builder (ADR 0063, design D6). The SQL text of every builder is pinned in
// `__snapshots__/`, which covers remote mode without a server. With the real addon, every builder that has a
// Spark example of its arity (tests/fixtures/spark-4.2.0/function-matrix) is called with that example's
// arguments and must give the example's column name, type and values, or Spark's error class.
import { readFileSync, readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { NATIVE_ENGINE_ENV } from "../src/embedded.js";
import { KrishivError, Session, col, lit, type Column } from "../src/index.js";
import { Column as SqlColumn } from "../src/dataframe.js";
import * as generated from "../src/functions/generated.js";

type Builder = (...args: unknown[]) => Column;
const builders = Object.entries(generated as unknown as Record<string, Builder>).sort(([a], [b]) => (a < b ? -1 : 1));

/** Placeholder arguments `c0, c1, ...`: one per declared parameter and one more for a rest parameter. */
function probe(f: Builder): unknown[] {
  const source = f.toString();
  const rest = /^function\s+\w+\([^)]*\.\.\./.test(source) ? 1 : 0;
  const params = /^function\s+\w+\(([^)]*)\)/.exec(source)![1]!.split(",");
  return Array.from({ length: f.length + rest }, (_, i) => {
    const name = params[i]!.trim();
    return source.includes(`options(${name})`) ? { k: "v" } : col(`c${i}`);
  });
}

it("every builder renders its pinned SQL text", () => {
  expect(builders.length).toBeGreaterThan(400);
  expect(builders.map(([name, f]) => `${name}: ${f(...probe(f)).sql}`).join("\n")).toMatchSnapshot();
});

/** The arguments of `text`, which must be exactly one call `fn(...)`, split at top-level commas. */
function callArgs(text: string): { fn: string; args: string[] } | null {
  const head = /^SELECT\s+(\w+)\s*\(/i.exec(text);
  if (!head) return null;
  const args: string[] = [];
  let depth = 0;
  let quote = "";
  let start = head[0].length;
  for (let i = start; i < text.length; i++) {
    const ch = text[i]!;
    if (quote) {
      if (ch === "\\") i++;
      else if (ch === quote) quote = "";
    } else if (ch === "'" || ch === '"' || ch === "`") quote = ch;
    else if (ch === "(" || ch === "[") depth++;
    else if ((ch === ")" || ch === "]") && depth > 0) depth--;
    else if (ch === "," && depth === 0) {
      args.push(text.slice(start, i).trim());
      start = i + 1;
    } else if (ch === ")") {
      const last = text.slice(start, i).trim();
      if (last || args.length) args.push(last);
      return text.slice(i + 1).trim() ? null : { fn: head[1]!.toLowerCase(), args };
    }
  }
  return null;
}

/**
 * An INT, DOUBLE, boolean or plain string literal as the JS value a user would pass, so the typed path
 * (`lit`, `int`, `double`) renders it. The caller keeps the value only when the builder renders the example's text.
 */
function argument(sql: string): unknown {
  if (/^-?(0|[1-9]\d{0,8})$/.test(sql)) return Number(sql);
  if (/^-?(0|[1-9]\d*)\.\d+D$/.test(sql)) return Number(sql.slice(0, -1));
  const quoted = /^'([^'\\$]*)'$/.exec(sql);
  if (quoted) return quoted[1];
  if (/^(true|false)$/i.test(sql)) return sql.toLowerCase() === "true";
  return new SqlColumn(sql);
}

interface Mode {
  same_as?: string;
  error?: { error_class: string };
  nondeterministic?: boolean;
}
interface Case {
  kind: string;
  sql: string;
  conf: Record<string, string>;
  ansi_on: Mode;
}

const fixtures = fileURLToPath(new URL("../../tests/fixtures/spark-4.2.0/function-matrix", import.meta.url));

function examples(): { fn: string; args: string[]; sql: string; spark: Mode }[] {
  const out = [];
  for (const file of readdirSync(`${fixtures}/cases`).sort()) {
    for (const line of readFileSync(`${fixtures}/cases/${file}`, "utf8").split("\n")) {
      if (!line) continue;
      const c = JSON.parse(line) as Case;
      if (!/^(example\d+|seed\d+)$/.test(c.kind) || Object.keys(c.conf).length) continue;
      const call = callArgs(c.sql);
      if (call) out.push({ ...call, sql: c.sql, spark: c.ansi_on });
    }
  }
  return out;
}

type Outcome = { table: string } | { error: string };

async function run(s: Session, sql: string, valuesToo: boolean): Promise<Outcome> {
  try {
    const t = await s.sql(sql).toArrow();
    const schema = t.schema.fields.map((f) => `${f.name}: ${String(f.type)}`);
    const rows = valuesToo ? t.toArray().map((r) => String(r)) : [];
    return { table: JSON.stringify({ schema, rows }) };
  } catch (e) {
    if (e instanceof KrishivError) return { error: e.errorClass ?? e.message };
    throw e;
  }
}

const real = process.env[NATIVE_ENGINE_ENV];
describe.skipIf(!real)("generated builders against Spark's examples (real addon)", () => {
  it("a builder call answers as the example's SQL", async () => {
    const byFunction = new Map<string, [string, Builder][]>();
    for (const [name, f] of builders) {
      // `~` is Spark's one function here whose name is an operator: it has no example of the call form.
      const fn = /^(\w+|~)\(/.exec(f(...probe(f)).sql)![1]!;
      byFunction.set(fn, [...(byFunction.get(fn) ?? []), [name, f]]);
    }
    const s = await Session.builder()
      .config("spark.sql.ansi.enabled", "true")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate();
    const covered = new Set<string>();
    const wrong: string[] = [];
    try {
      for (const e of examples()) {
        for (const [name, f] of byFunction.get(e.fn) ?? []) {
          // INT, DOUBLE, boolean and string literals go in as JS values where that renders the example's own
          // text; a parameter of another kind (a name) takes every argument as a Column.
          const written = `${e.fn}(${e.args.join(", ")})`;
          let call: Column | undefined;
          for (const args of [e.args.map(argument), e.args.map((a) => new SqlColumn(a))]) {
            try {
              call = f(...args);
            } catch {
              continue;
            }
            if (call.sql === written) break;
          }
          if (!call) continue; // an options map, which takes an object
          const given = callArgs(`SELECT ${call.sql}`);
          if (given?.args.length !== e.args.length) continue; // another arity, or a filled default
          const values = !e.spark.nondeterministic;
          const want = await run(s, e.sql, values);
          // An example the engine does not answer is the function's own gap, unless Spark raises the same class.
          if ("error" in want && want.error !== e.spark.error?.error_class) continue;
          const got = await run(s, `SELECT ${call.sql}`, values);
          if (JSON.stringify(got) === JSON.stringify(want)) covered.add(name);
          else wrong.push(`${name}: ${e.sql}\n  sql     ${JSON.stringify(want)}\n  builder ${JSON.stringify(got)}`);
        }
      }
    } finally {
      await s.close();
    }
    expect(wrong).toEqual([]);
    // Every builder with no usable example is listed; a builder that loses its coverage changes the snapshot.
    expect(builders.map(([name]) => name).filter((n) => !covered.has(n)).join("\n")).toMatchSnapshot();
    expect(covered.size / builders.length).toBeGreaterThan(0.6);
  }, 600_000);
});

describe.skipIf(!real)("string literals on the engine", () => {
  it.each(["false", "true"])("read back with escapedStringLiterals %s", async (escaped) => {
    const s = await Session.builder().config("spark.sql.parser.escapedStringLiterals", escaped).getOrCreate();
    try {
      // `${...}` is rewritten by the engine's variable substitution unless `lit` sends it as bytes.
      const values = ["plain", "", "grüße", "a'b", "a\\b", "a\\nb", "a\nb", "${spark.sql.ansi.enabled}", "${env:HOME}", "$5"];
      for (const value of values) {
        const t = await s.sql(`SELECT ${lit(value).sql} AS v`).toArrow();
        expect(t.getChildAt(0)!.get(0)).toBe(value);
      }
    } finally {
      await s.close();
    }
  });
});

describe("JS limitation: a string that needs escaping", () => {
  // tests/parity/differences.json `js.string-literal-column-name`.
  it("is sent as a cast, which names the output column", () => {
    expect(generated.upper(lit("a'b")).sql).toBe("upper(CAST(X'612762' AS STRING))");
  });

  it.skipIf(!real)("names the column after the cast", async () => {
    const s = await Session.builder().getOrCreate();
    try {
      const t = await s.sql(`SELECT ${generated.upper(lit("a'b")).sql}`).toArrow();
      expect(t.schema.fields.map((f) => f.name)).toEqual(["upper(CAST(X'612762' AS STRING))"]);
    } finally {
      await s.close();
    }
  });
});
