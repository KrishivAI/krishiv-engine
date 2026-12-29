<!-- SPDX-License-Identifier: Apache-2.0 -->
# JavaScript and TypeScript UDFs

A scalar function can be written in JavaScript or TypeScript, in SQL or from the
[JavaScript package](../get-started/javascript.md). It gets the arguments of one row and returns one value. The
function runs in a sandbox inside the engine: no Node, no browser and no separate process is needed.

The engine must be built with the Cargo feature `extensions-js`; the published packages do not include it.

## Create a function in SQL

The body goes between dollar quotes. It is the inside of a function: it reads the arguments by their names and answers
with `return`.

<!-- no-run: needs an engine built with extensions-js -->
```sql
CREATE TEMPORARY FUNCTION slug(s STRING) RETURNS STRING
LANGUAGE JAVASCRIPT
AS $$
  if (s === null) return null;
  return s.trim().toLowerCase().replace(/[^a-z0-9]+/g, "-");
$$;

SELECT slug('Hello, World');  -- hello-world
```

`LANGUAGE TYPESCRIPT` takes the same body with types. The types are removed when the function is created; they are
**not checked**.

- A function that can give different results for equal arguments (`Math.random()`, `Date.now()`) must say
  `NOT DETERMINISTIC` before `AS`. Without it the clock stands still at 0 and `Math.random()` gives the same sequence in
  each instance.
- Arguments need names that JavaScript accepts: no spaces, and no reserved word such as `class` or `new`.
- `${name}` in a dollar-quoted body is a JavaScript template, and the engine leaves it alone. In a body written as an
  ordinary string (`AS '...'`), and in a statement passed as a string to `EXECUTE IMMEDIATE`, it is a
  [variable of the session](../reference/config/index.md) as in any other SQL text, and is replaced.
- Aggregate and table functions are not supported.

## Register a function from JavaScript

`session.udf.register` sends the source text of a function to the engine, embedded or remote:

```ts
import { Session, col } from "@krishivai/krishiv";

const session = await Session.builder().getOrCreate();
const slug = await session.udf.register(
  "slug",
  (s: string | null) => s === null ? null : s.trim().toLowerCase().replace(/[^a-z0-9]+/g, "-"),
  { args: ["STRING"], returns: "STRING" },
);

await session.table("posts").select(slug("title").alias("slug")).collect();
await session.sql("SELECT slug('Hello, World')").collect();
```

It replaces a function of the same name in the session. Add `deterministic: false` for one that uses the clock or
random numbers.

Only the text of the function is sent, so the function **cannot use anything around it**: no variable of your program, no
import, no `process`. Such a function fails on its first row with a `ReferenceError`. Put helpers inside the function.
Some build tools add calls to helpers of their own (esbuild's `keepNames` adds `__name`), which fail the same way; pass the
source as text then:

```ts
await session.udf.register("add", "return a + b;", {
  args: { a: "INT", b: "INT" },
  returns: "BIGINT",
  language: "typescript",
});
```

Async functions, generators, classes, methods and built-in functions such as `Math.abs` are refused; wrap the last one,
`(x) => Math.abs(x)`.

## Types

A SQL `NULL` is `null` in both directions, and returning `undefined` gives `NULL`. The function is called for rows with
`NULL` arguments too.

| SQL type | The function gets | It may return |
|---|---|---|
| `BOOLEAN` | boolean | boolean |
| `TINYINT`, `SMALLINT`, `INT` | number | a whole number in range |
| `BIGINT` | bigint | bigint, or a whole number up to 2^53 - 1 |
| `FLOAT`, `DOUBLE` | number | number |
| `DECIMAL` | string, `"12.50"` | string or bigint; extra digits are rounded half up |
| `STRING` | string | string |
| `BINARY` | `Uint8Array` | `Uint8Array` |
| `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ` | number, the milliseconds since 1970-01-01 UTC | number or `Date` |
| `ARRAY` | array | array |
| `STRUCT` | object | object; a missing field is `NULL` |
| `MAP` | `Map` | `Map` or object |

A timestamp is a number of milliseconds, so past the year 2200 it can be off by a microsecond or more. It keeps its microseconds as the fraction of the number: `new Date(ts)` cuts them off, so return the number
itself where they matter.

Values are never converted silently. A string returned for an `INT`, a number for a `DECIMAL`, `1.5` for a `BIGINT` or a
value out of range is an error. Other types (intervals, `VARIANT`, `TIME`, geometry) are refused when the function is
created.

## Errors

A syntax error is reported when the function is created. An exception fails the query with `FAILED_EXECUTE_UDF`, and the
message names the line of the body: `TypeError: cannot read property 'x' of null (line 3, column 5)`. TypeScript functions
give the line of the TypeScript source, without a column.

## The sandbox

The function runs in QuickJS compiled to WebAssembly. It sees its arguments and the JavaScript standard library. There is
no file, network, environment or timer access, no `fetch`, no `require` and no `import`.

- One instance has 128 MiB of memory (`krishiv.udf.javascript.memoryLimit`), of which JavaScript gets at most 80 MiB,
  and a stack of 256 KiB. A higher setting does not raise the 80 MiB.
- One batch of rows may run for 30 seconds (`krishiv.udf.wasm.batchTimeout`). Cancelling the query stops a function that does not return.
- A function that hits a limit fails the query; the session and other queries go on.

Global variables live as long as the instance, which is one task of one query. Do not count rows with them: how rows are
divided over tasks and batches is not fixed.
