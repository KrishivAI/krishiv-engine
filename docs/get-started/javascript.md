---
description: "Install the @krishivai/krishiv npm package and run SQL from JavaScript or TypeScript, embedded in Node or against a server."
---

# JavaScript and TypeScript

The `@krishivai/krishiv` npm package runs SQL and DataFrames and returns Apache Arrow data. It works in two modes with the same
API: **embedded**, where the engine runs inside your process, and **remote**, where it talks to `krishiv server`.

In 0.3 the JavaScript package is SQL first: its DataFrame methods build SQL text and cover a small part of the
DataFrame API that the [Python package](../reference/python/index.md) offers. Anything Krishiv's SQL supports is
available through `spark.sql`.

## Install

```bash
npm install @krishivai/krishiv apache-arrow
```

The package needs Node 22 or newer. `apache-arrow` (version 15 to 21) is a peer dependency: `toArrow()` returns its
tables.

## A first query, embedded

Save this as `first.mjs` and run `node first.mjs`:

```js
import { Session, col, count } from "@krishivai/krishiv";

const spark = await Session.builder().getOrCreate();

console.log(await spark.sql("SELECT 1 AS answer").show());

const rows = await spark
  .sql("SELECT id, id % 3 AS bucket FROM range(100)")
  .filter(col("id").gt(10))
  .groupBy("bucket")
  .agg(count().alias("n"))
  .orderBy("bucket")
  .collect();
console.log(rows);

await spark.close();
```

A query runs only when you call an action: `collect`, `toArrow`, `stream`, `count`, `show` or `explain`. A statement
such as `CREATE VIEW` also runs only then, so write `await spark.sql("CREATE TEMP VIEW ...").collect()`.

### Platforms for embedded mode

npm installs the engine binary for your machine as one optional package, at the same version as `@krishivai/krishiv`:

| Platform | Package |
|---|---|
| Linux x64, glibc 2.28 or newer | `@krishivai/engine-linux-x64-gnu` |
| Linux arm64, glibc 2.28 or newer | `@krishivai/engine-linux-arm64-gnu` |
| Linux x64, musl (Alpine) | `@krishivai/engine-linux-x64-musl` |
| macOS arm64, 11.0 or newer | `@krishivai/engine-darwin-arm64` |

On any other platform, or after an install with `--omit=optional`, `getOrCreate()` fails with a `KrishivError` of class
`KRISHIV_NATIVE_ENGINE_UNAVAILABLE`. Use remote mode there. Embedded mode runs on Node 22 and 24, Bun and Deno
(`deno run --allow-all`, with the packages installed in `node_modules`).

## Remote mode

Remote mode talks [Arrow Flight SQL](../guides/flight-sql.md) to a Krishiv server and needs no engine binary. The
[Docker image](../deploy/run-krishiv-in-docker.md) starts a server with token authentication:

```bash
export KRISHIV_SERVER_TOKEN="$(openssl rand -hex 24)"
docker run -d --name krishiv -p 127.0.0.1:15002:15002 -e KRISHIV_AUTH_TOKEN="$KRISHIV_SERVER_TOKEN" \
  ghcr.io/krishivai/krishiv:0.3.2
```

Only the connection differs from the embedded example:

```js
const spark = await Session.builder()
  .remote("krishiv://localhost:15002") // krishivs:// for TLS
  .token(process.env.KRISHIV_SERVER_TOKEN)
  .getOrCreate();
```

The server on `localhost` above speaks plaintext. Over a network, turn TLS on and use `krishivs://`, or the token
travels unencrypted: see [Securing a single-node server](../deploy/single-node-server-security.md). A session keeps its
settings and temporary views between calls. File paths are read by the server, not by your program.

## Results and types

- `df.toArrow()` returns an Arrow `Table`; `df.stream()` yields record batches as they arrive.
- `df.collect()` returns plain objects. 64-bit integers are `bigint`; pass `{ bigint: "number" }` or
  `{ bigint: "string" }` to change that. Decimals are strings, so nothing is rounded; `{ decimal: "number" }` makes
  them numbers.
- Dates are `YYYY-MM-DD` strings. Timestamps are `YYYY-MM-DDTHH:MM:SS.ffffffZ` strings with microseconds; a timestamp
  without a time zone is read as UTC.
- Arrays and structs become JavaScript arrays and objects.

The limit covers the memory the engine accounts for in its pool, not the whole process: resident memory also holds
Node, V8 and the engine's own code and buffers, so it can be well above the limit. Leave room for that when sizing a
container. One run of a grouping query over `range(n)` with `n` groups, read with `df.stream()`, measured with
`js/scripts/memory-rss.mjs` on a loaded 24-core, 60 GB Linux machine (memory in MiB; `unset` is the default limit):

| Groups | Limit | Seconds | Peak V8 heap | Peak pool | Peak resident |
| --- | --- | --- | --- | --- | --- |
| 1 million | unset | 0.8 | 12 | 95 | 268 |
| 1 million | `2g` | 0.5 | 12 | 95 | 333 |
| 1 million | `1g` | 0.4 | 12 | 95 | 331 |
| 10 million | unset | 2.3 | 26 | 843 | 1062 |
| 10 million | `2g` | 2.3 | 26 | 843 | 1137 |
| 10 million | `1g` | 2.5 | 26 | 691 | 1134 |
| 50 million | unset | 8.5 | 30 | 4385 | 3603 |
| 50 million | `2g` | 17.9 | 31 | 2047 | 2369 |
| 50 million | `1g` | 29.4 | 15 | 1024 | 1662 |

The pool can report more than the resident memory, as in the 50 million row with no limit set.

### Sizing a function

The same query was also run in containers with a hard memory cap and swap off (`docker run --memory`), so a run that
needs more than the cap is killed (memory in MiB):

| Container cap | Groups | Limit | Result | Peak resident |
| --- | --- | --- | --- | --- |
| 1 GB | 10 million | `256m` | finished | 954 |
| 1 GB | 50 million | `256m` | finished once in 167 s, killed once | 1000 |
| 1 GB | 50 million | `512m` | killed | |
| 2 GB | 50 million | `512m` | finished, 4 runs of 4 | 1619 to 1730 |
| 2 GB | 50 million | `1g` | finished, 1 run | 1917 |

For a 2 GB function, set the limit to `512m`. For a 1 GB function, no limit we tried holds the 50 million group query:
use 2 GB for work of that size. These runs saw 24 cores; measure your own queries with your function's CPU setting.

## Errors and settings

Engine failures are `KrishivError` values with `errorClass` and `sqlState`, the same
[error classes](../reference/errors/index.md) as Apache Spark:

```js
import { KrishivError } from "@krishivai/krishiv";

await spark.conf.set("spark.sql.ansi.enabled", true);
try {
  await spark.sql("SELECT 1 / 0").collect();
} catch (error) {
  if (!(error instanceof KrishivError)) throw error;
  console.log(error.errorClass, error.sqlState); // DIVIDE_BY_ZERO 22012
}
```

## Memory

The embedded engine runs inside the Node.js process and allocates outside the V8 heap, so
`process.memoryUsage().heapUsed` does not include it and Node's `--max-old-space-size` does not limit it. The engine's
pool is limited by [`krishiv.memory.limit`](../guides/deploy.md#the-memory-limit-in-a-container), set when the session
is built:

```js
const spark = await Session.builder().config("krishiv.memory.limit", "2g").getOrCreate();
console.log(await spark.memoryUsage()); // { reservedBytes, peakReservedBytes }
```

`memoryUsage()` returns what the pool holds now and the most it has held since the session opened. It returns
`undefined` in a remote session.

## Examples

Three complete programs are in the repository under
[`js/examples`](https://github.com/KrishivAI/krishiv-engine/tree/main/js/examples). CI runs them against the embedded
engine.

| Example | Shows |
|---|---|
| [`quickstart.mjs`](https://github.com/KrishivAI/krishiv-engine/blob/main/js/examples/quickstart.mjs) | SQL, a DataFrame and an Arrow result |
| [`files.mjs`](https://github.com/KrishivAI/krishiv-engine/blob/main/js/examples/files.mjs) | Reading a JSON file, a join and a temporary view |
| [`errors.mjs`](https://github.com/KrishivAI/krishiv-engine/blob/main/js/examples/errors.mjs) | Error classes, settings and exact numeric types |

To run them from a clone, build the package and the engine binary, then point the package at the binary (on macOS the
file is `libkrishiv_node.dylib`):

```bash
cargo build -p krishiv-node
cp target/debug/libkrishiv_node.so /tmp/krishiv.node
cd js
npm ci
KRISHIV_NATIVE_ENGINE=/tmp/krishiv.node npm run examples
```

## Next

- The [JavaScript and TypeScript API reference](../reference/javascript/index.md).
- [User-defined functions in JavaScript and TypeScript](../guides/javascript-udfs.md).
- The [SQL reference](../reference/sql/index.md).
