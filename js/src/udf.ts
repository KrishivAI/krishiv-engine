// SPDX-License-Identifier: Apache-2.0
import type { Backend } from "./backend.js";
import { nameParts, q, typeName, type Column } from "./dataframe.js";
import { call, name as columnOf, type ColumnOrName } from "./functions/support.js";

/** The types of a function registered from a JavaScript function. Types are SQL type names, such as `"ARRAY<INT>"`. */
export interface UdfOptions {
  /** The SQL type of each argument, in order. */
  args: readonly string[];
  /** The SQL type of the result. */
  returns: string;
  /** False when equal arguments can give different results, for example with `Math.random()`. Default: true. */
  deterministic?: boolean;
}

/** The types of a function registered from source text. */
export interface UdfSourceOptions {
  /** The name and SQL type of each argument, in order. The body reads an argument by its name. */
  args: Readonly<Record<string, string>>;
  /** The SQL type of the result. */
  returns: string;
  /** The language of the source. TypeScript types are removed, not checked. Default: `"javascript"`. */
  language?: "javascript" | "typescript";
  /** False when equal arguments can give different results, for example with `Math.random()`. Default: true. */
  deterministic?: boolean;
}

/** Calls a registered function: a string argument is a column name, as in the built-in functions. */
export type RegisteredUdf = (...args: ColumnOrName[]) => Column;

const IDENT_ARROW = /^[\p{ID_Start}$_][\p{ID_Continue}$\u200c\u200d]*\s*=>/u;

/** The source text of `fn`, when that text is an expression that means the same function on its own. */
function sourceOf(fn: (...args: never[]) => unknown): string {
  if (Object.getPrototypeOf(fn) !== Function.prototype) {
    throw new TypeError("a UDF cannot be an async function, a generator or a derived class: it answers one value for each row");
  }
  const source = Function.prototype.toString.call(fn);
  if (/\{\s*\[native code\]\s*\}$/.test(source)) {
    throw new TypeError("a UDF cannot be a built-in or bound function: its source is not available. Write (x) => f(x) instead");
  }
  if (!/^function\b/.test(source) && !source.startsWith("(") && !IDENT_ARROW.test(source)) {
    throw new TypeError("a UDF must be an arrow function or a `function`, not a class or a method");
  }
  return source;
}

/** `body` between dollar quotes whose tag it does not hold. */
function dollarQuoted(body: string): string {
  let tag = "$$";
  for (let i = 0; body.includes(tag); i++) tag = `$js${"x".repeat(i)}$`;
  // The line break keeps a `$` at the end of the body apart from the closing tag.
  return `${tag}${body}\n${tag}`;
}

/** JavaScript and TypeScript functions for SQL and DataFrames: `session.udf`. */
export class UdfRegistration {
  /** @internal */
  constructor(private readonly backend: Backend) {}

  /**
   * Registers a function for this session under `name`, replacing one of that name, and returns a caller for DataFrames.
   * The engine gets the source text of the function and runs it in its own sandbox: the function sees its
   * arguments and the JavaScript language, but no variable around it, no import and no Node API.
   */
  register(name: string, fn: (...args: any[]) => unknown, options: UdfOptions): Promise<RegisteredUdf>;
  /** Registers a function body given as source text, as `CREATE FUNCTION ... AS $$ ... $$` does. */
  register(name: string, body: string, options: UdfSourceOptions): Promise<RegisteredUdf>;
  async register(
    name: string,
    fn: string | ((...args: any[]) => unknown),
    options: UdfOptions | UdfSourceOptions,
  ): Promise<RegisteredUdf> {
    const parts = nameParts(name);
    if (parts.length !== 1) throw new TypeError(`a session function has a name of one part, got ${name}`);
    const quoted = q(parts[0]!);
    let params: [string, string][];
    let body: string;
    let language = "JAVASCRIPT";
    if (typeof fn === "string") {
      if (Array.isArray(options.args)) throw new TypeError("source text needs named arguments: { args: { s: \"STRING\" } }");
      const asked = (options as UdfSourceOptions).language ?? "javascript";
      if (asked !== "javascript" && asked !== "typescript") throw new TypeError(`unknown language: ${String(asked)}`);
      language = asked.toUpperCase();
      params = Object.entries(options.args as Record<string, string>);
      body = fn;
    } else if (typeof fn === "function") {
      if (!Array.isArray(options.args)) throw new TypeError("a function needs its argument types in order: { args: [\"STRING\"] }");
      const types = options.args as readonly string[];
      if (fn.length > types.length) {
        throw new TypeError(`the function has ${fn.length} parameters but args has ${types.length} types`);
      }
      params = types.map((type, i) => [`p${i}`, type]);
      body = `return (${sourceOf(fn)})(${params.map(([p]) => p).join(", ")});`;
    } else {
      throw new TypeError(`expected a function or its source text, got ${typeof fn}`);
    }
    const list = params.map(([p, type]) => `${q(p)} ${typeName(type)}`).join(", ");
    const volatile = options.deterministic === false ? " NOT DETERMINISTIC" : "";
    const statement =
      `CREATE OR REPLACE TEMPORARY FUNCTION ${quoted}(${list}) RETURNS ${typeName(options.returns)} ` +
      `LANGUAGE ${language}${volatile} AS ${dollarQuoted(body)}`;
    const r = await this.backend.execute(statement);
    for await (const _ of r.batches()) { /* a statement answers no rows; drain it */ }
    return (...args) => call(quoted, args.map(columnOf));
  }
}
