# @krishivai/krishiv

Krishiv for JavaScript and TypeScript: SQL and DataFrames over Apache Arrow, against a Krishiv server or embedded in Node.

```ts
import { Session, col, count } from "@krishivai/krishiv";

const spark = await Session.builder()
  .remote("krishiv://localhost:15002") // krishivs:// for TLS
  .token(process.env.KRISHIV_SERVER_TOKEN!)
  .getOrCreate();

const rows = await spark
  .sql("SELECT id, id % 3 AS bucket FROM range(100)")
  .filter(col("id").gt(10))
  .groupBy("bucket")
  .agg(count().alias("n"))
  .collect();
```

## Remote mode

`Session.builder().remote("krishiv://host:port")` talks Arrow Flight SQL to `krishiv server` (the Spark Connect port,
`krishiv.connect.port`, default 15002). The token is sent as a bearer token. Where the token is renewed in a file (a sandbox's identity file), name it with
`.tokenFile(path)` or `KRISHIV_TOKEN_FILE` (to a loopback address, or over `krishivs://`) instead of `.token()`: the file is read on every call, so the session
continues across renewals. `.header("traceparent", value)` puts the queries of a session under your trace. A session keeps its settings and temporary
views between calls (the server's session cookie). Remote mode needs no native binary.

## Functions

Spark's functions are exported under the camelCase of their PySpark names (`date_add` is `dateAdd`). A string argument
is a column name where PySpark takes a column or a name; use `lit("...")` for a string value.

```ts
import { col, concatWs, upper } from "@krishivai/krishiv";

const label = concatWs("-", upper("city"), col("zip")).alias("label");
```

The higher-order functions take an arrow function of one to three parameters, as PySpark's lambdas do
(`transform`, `filter`, `exists`, `forall`, `aggregate`, `reduce`, `zipWith`, `mapFilter`, `mapZipWith`,
`transformKeys`, `transformValues`, `arraySort`). Each parameter is a `Column`; the function returns one:

```ts
import { exists, transform } from "@krishivai/krishiv";

transform("prices", (p) => p.times(2)); // transform(prices, x -> x * 2)
exists("tags", (t) => t.eq("sale"));
```

## User-defined functions

`session.udf.register` sends the source text of a function to the engine, which runs it in a sandbox. The engine must be
built with the Cargo feature `extensions-js`; the published engine packages do not include it.

```ts
const slug = await spark.udf.register("slug", (s: string) => s.trim().toLowerCase(), {
  args: ["STRING"],
  returns: "STRING",
});
const slugs = spark.table("posts").select(slug("title"));
```

The function cannot use variables or imports around it. Types, limits and errors:
[`docs/guides/javascript-udfs.md`](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/javascript-udfs.md).

## Results

- `df.toArrow()` an Apache Arrow `Table`; `df.stream()` the record batches as they arrive.
- `df.collect()` plain objects. 64-bit integers are `bigint`; pass `{ bigint: "number" | "string" }` to change that, and
  `{ decimal: "number" }` for decimals (strings by default, so nothing is rounded).
  Dates are `YYYY-MM-DD` strings and timestamps `YYYY-MM-DDTHH:MM:SS.ffffffZ` strings (microsecond-exact; a timestamp
  without a zone is read as UTC). Lists and structs become arrays and objects, recursively.
- `toRows`, `toColumns`, `toJSON` (bigint-safe), `schemaToDDL` work on any Arrow table.

## Errors

Every failure is a `KrishivError` with `errorClass` and `sqlState` (the Spark error class, for example
`DIVIDE_BY_ZERO` and `22012`).

## Embedded engine

`Session.builder().getOrCreate()` runs the engine in your process. npm installs the engine binary for your machine as
one optional package, at the same version as `@krishivai/krishiv`:

| Platform | Package |
|---|---|
| Linux x64, glibc 2.28+ | `@krishivai/engine-linux-x64-gnu` |
| Linux arm64, glibc 2.28+ | `@krishivai/engine-linux-arm64-gnu` |
| Linux x64, musl (Alpine) | `@krishivai/engine-linux-x64-musl` |
| macOS arm64, 11.0+ | `@krishivai/engine-darwin-arm64` |

The engine loads only when a session uses embedded mode, never at import. Without a binary for your platform (or
with `--omit=optional`), `getOrCreate()` throws a `KrishivError` with class `KRISHIV_NATIVE_ENGINE_UNAVAILABLE`; use
remote mode instead. Remote mode needs `@grpc/grpc-js` and `protobufjs`, which are optional dependencies too: after
`--omit=optional`, install them explicitly (`npm install @grpc/grpc-js protobufjs`). Embedded mode runs on Node 22 and 24, Bun and Deno (`deno run --allow-all`, with the packages
installed in `node_modules`). To load a local build instead of the package, set `KRISHIV_NATIVE_ENGINE` to the path of
the `.node` file (`cargo build -p krishiv-node`, then copy `libkrishiv_node.so` on Linux, or
`libkrishiv_node.dylib` on macOS, to `krishiv.node`).

## Pipelines

`session.pipelines` runs declarative pipelines in an embedded session. A pipeline is a `spark-pipeline.yml` with SQL
files, or SQL text in code; its datasets are streaming tables, materialized views and temporary views.

```ts
const shop = await session.pipelines.load("pipelines/shop"); // the folder or its spark-pipeline.yml
const plan = await shop.dryRun(); // what a run would do; writes nothing
const { runId } = await shop.run({ refresh: ["daily_sales"], onEvent: (e) => console.log(e.member, e.message) });

const views = await session.pipelines.define({
  storage: "file:///data/pipelines/views",
  sql: "CREATE MATERIALIZED VIEW totals AS SELECT k, count(*) AS n FROM events GROUP BY k",
});

await session.pipelines.status({ name: "shop" }); // or { storage } or { id }
await session.pipelines.runs({ name: "shop" }, { limit: 5 });
await session.pipelines.stop({ name: "shop" }); // no runs until resume
```

- `run` resolves when the run has ended, also when it failed: check `status`. An aborted `signal`, or an `onEvent` that throws, cancels it.
- `refresh` and `fullRefresh` also refresh the datasets that read the ones you name.
- A loaded pipeline reads its files again at every run. Python members are not supported; use the Python package.
- A run that has to refresh a dataset still fails with `KRISHIV_UNSUPPORTED_FEATURE`: the engine's refresh step is not
  connected yet. `dryRun` works.
- A remote session refuses every call here with `KRISHIV_UNSUPPORTED_FEATURE`.

Guide: [`docs/get-started/javascript.md`](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/get-started/javascript.md);
API reference: [`docs/reference/javascript`](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/reference/javascript/index.md).

Node 22 or newer. Apache-2.0.
