---
description: "Register a function compiled to WebAssembly from SQL, and what its sandbox allows."
---

<!-- SPDX-License-Identifier: Apache-2.0 -->
# Functions in WebAssembly

A scalar function can be compiled to a WebAssembly module and registered from SQL. The module runs inside the engine's
process, in a sandbox: it reads its arguments, returns its result, and reaches nothing else. The guide writes one in
Rust. A Rust application that embeds Krishiv can also register a [native Rust UDF](../reference/rust-udfs.md), which is
faster and has no sandbox.

To write the function in JavaScript or TypeScript instead, see [JavaScript functions](javascript-udfs.md).

The engine must be built with the Cargo feature `extensions-wasm`, which is not part of `full`; the published
packages do not include it, so the default wheel has no WebAssembly functions. A Rust application gets it by enabling that feature of the `krishiv` crate. Without it
`CREATE FUNCTION` fails and names the feature.

## Write the function

`krishiv-ext-guest` holds the guest side. It is in the Krishiv repository and not on crates.io, so depend on it by path
or by git. Set `crate-type = ["cdylib"]` in your crate, then:

```rust,ignore
use std::sync::Arc;

use krishiv_ext_guest::arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray};

fn is_blank(args: &RecordBatch) -> Result<ArrayRef, String> {
    let s = args.column(0).as_any().downcast_ref::<StringArray>();
    let s = s.ok_or("is_blank takes a STRING")?;
    let blank: BooleanArray = s.iter().map(|s| s.map(|s| s.trim().is_empty())).collect();
    Ok(Arc::new(blank))
}

krishiv_ext_guest::export!(is_blank);
```

The function gets a batch of rows, one column per parameter, and returns one column with as many rows. NULLs arrive as
NULLs. An `Err` fails the query with its text.

## Build and register it

```sh
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
base64 -w0 target/wasm32-unknown-unknown/release/is_blank.wasm
```

<!-- no-run: needs an engine built with extensions-wasm -->
```sql
CREATE TEMPORARY FUNCTION is_blank(s STRING) RETURNS BOOLEAN
LANGUAGE WASM
AS $$<the base64 text>$$;

SELECT is_blank(name) FROM people;
```

The module is compiled and started once by `CREATE FUNCTION`, so a broken module is refused there. Write
`NOT DETERMINISTIC` before `AS` when equal arguments can give different results. `CREATE OR REPLACE` replaces the
function; a query that is already running keeps the version it started with. A SQL function cannot replace a WASM
function, as in Spark: drop it first. A built-in function of the same name wins.

## Limits and settings

| Setting | Default | Meaning |
|---|---|---|
| `krishiv.udf.wasm.enabled` | allowed, except for a tenant of a multi-tenant server | Whether functions may be created |
| `krishiv.udf.wasm.memoryLimit` | 64 MiB | Memory of one running instance, counted against the query's memory |
| `krishiv.udf.wasm.batchTimeout` | 30 s | Time for one batch of rows |

They are set when the server or the application starts. A module can be at most 16 MiB. On a server with access control
the user needs the `USAGE` privilege on `SYSTEM udf`, as for a Python UDF, and a read-only session cannot create one.

The sandbox has no files, network, environment, clock or random numbers. A module that asks for any of them is refused
by `CREATE FUNCTION`. A function that runs out of memory or time, or crashes, fails its query with
`FAILED_EXECUTE_UDF`; other queries go on.

## Cost

Every batch is copied into the module and its result out again. In our prototype measurements a string function took
about 2.2 times as long as the same Rust code compiled into the engine, and `x + 1` about 6 times. The more work the
function does per row, the smaller the difference.

## Not supported

- Aggregate and table functions, parameter defaults, and functions without `TEMPORARY`.
- Workers on other machines: such a query fails while it is planned and names the function.
- A frozen guest interface: it can change in any release, so rebuild the module when you upgrade.
