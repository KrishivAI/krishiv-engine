// SPDX-License-Identifier: Apache-2.0
// Option lists for the reader and the writers.
import { KrishivError } from "./errors.js";

export type OptionValue = string | number | boolean;

/** @internal */
export const notSupported = (feature: string): KrishivError =>
  new KrishivError(`[KRISHIV_UNSUPPORTED_FEATURE] The feature ${feature} is not supported by Krishiv yet. SQLSTATE: 0A000`, {
    errorClass: "KRISHIV_UNSUPPORTED_FEATURE",
    sqlState: "0A000",
    messageParameters: { feature },
  });

/**
 * @internal A string literal for a path or an option. A `WITH (...)` value must be one literal token, so `lit`'s
 * `CAST(X'..')` form cannot be used; a raw string reads the same with and without `escapedStringLiterals`.
 */
export function str(value: string): string {
  if (value.includes("${")) {
    throw new TypeError(`an option or path cannot hold "\${": the engine would substitute a variable there (got ${value})`);
  }
  if (!/['\\\p{Cc}\p{Cs}]/u.test(value)) return `'${value}'`;
  if (!value.includes("'")) return `r'${value}'`;
  if (!value.includes('"')) return `r"${value}"`;
  throw notSupported("an option or path holding both quote characters");
}

/** @internal Option keys are case-insensitive, and the last spelling of a key wins, as in Spark. */
export class Options {
  private readonly map = new Map<string, [string, string]>();
  set(key: string, value: OptionValue): void { this.map.set(key.toLowerCase(), [key, String(value)]); }
  setAll(options: Record<string, OptionValue>): void {
    for (const [k, v] of Object.entries(options)) this.set(k, v);
  }
  get empty(): boolean { return this.map.size === 0; }
  /** `KEYWORD ('k'='v', ...)`, or nothing when there are no options. */
  clause(keyword: string): string {
    if (this.empty) return "";
    return `${keyword} (${[...this.map.values()].map(([k, v]) => `${str(k)}=${str(v)}`).join(", ")})`;
  }
}
