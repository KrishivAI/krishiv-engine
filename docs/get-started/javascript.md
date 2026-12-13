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
[Docker image](../guides/run-krishiv-in-docker.md) starts a server with token authentication:

```bash
export KRISHIV_TOKEN="$(openssl rand -hex 24)"
docker run -d --name krishiv -p 127.0.0.1:15002:15002 -e KRISHIV_AUTH_TOKEN="$KRISHIV_TOKEN" \
  ghcr.io/krishivai/krishiv:0.3.2
docker cp krishiv:/var/lib/krishiv/tls/cert.pem .   # the self-signed certificate it generated on first start
export GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$PWD/cert.pem"   # read when the client loads: set it before starting Node
```

The image always serves TLS. Without your own certificate it generates a self-signed one for `localhost`, so the client
must trust that file, as above. Only the connection differs from the embedded example:

```js
const spark = await Session.builder()
  .remote("krishivs://localhost:15002") // TLS; krishiv:// is plaintext
  .token(process.env.KRISHIV_TOKEN)
  .getOrCreate();
```

A server you start yourself without TLS speaks plaintext and takes `krishiv://`; anywhere but `localhost` that sends
the token unencrypted, so turn TLS on: see [Securing a single-node server](../guides/single-node-server-security.md).
The [Docker guide](../guides/run-krishiv-in-docker.md) shows how to supply your own certificate. A session keeps its
settings and temporary views between calls. File paths are read by the server, not by your program.

## Results and types

- `df.toArrow()` returns an Arrow `Table`; `df.stream()` yields record batches as they arrive.
- `df.collect()` returns plain objects. 64-bit integers are `bigint`; pass `{ bigint: "number" }` or
  `{ bigint: "string" }` to change that. Decimals are strings, so nothing is rounded; `{ decimal: "number" }` makes
  them numbers.
- Dates are `YYYY-MM-DD` strings. Timestamps are `YYYY-MM-DDTHH:MM:SS.ffffffZ` strings with microseconds; a timestamp
  without a time zone is read as UTC.
- Arrays and structs become JavaScript arrays and objects.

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
- The [SQL reference](../reference/sql/index.md).
