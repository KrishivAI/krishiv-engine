# krishiv-sql-wasm

**Layer:** L4 (may depend only on crates in L4 or lower; `cargo xtask layering`).
**FFI crate** (ADR 0029 update 2026-12-13), `publish = false`.

## Purpose
The SQL parser as a WebAssembly module: a page checks SQL for one Spark release without a server and gets each
statement's error class, message and place. It parses; it does not analyse or run anything. The checking itself is
`krishiv_sql::check_text`; this crate adds JSON and a C ABI.

## Key files
Paths are relative to this crate.
- `src/lib.rs` `answer(sql, conf, release)`: the whole module as a safe function, and the JSON's description
- `src/exports.rs` the C ABI and the crate's only `unsafe`: `alloc`, `free`, `parse`
- `build.rs` the module's stack size, which must fit `MAX_NESTING` levels
- `examples/answers.rs` prints the native answers over the golden SQL files and made-up edge cases
- `tests/module.mjs` runs the same texts through the module in Node and compares; also no imports, and the size budget
- `tests/exports.rs` the C ABI natively and under Miri; `tests/answer.rs` the JSON

## Invariants
- `unsafe` only in `src/exports.rs`, each block with `// SAFETY:`; runs under Miri in CI (`miri-bridges`). The
  `unsafe_sites` budget counts it.
- The three names are exported only in WebAssembly: a native symbol named `free` would replace the C library's.
  WASI and Emscripten link a C library too, so a `compile_error!` refuses every WebAssembly target but
  `wasm32-unknown-unknown`.
- `krishiv-sql` without its `lower` feature, and `serde_json`, are the only dependencies. The module imports nothing.
- The JSON is read by pages built against an older module or a newer one: add fields, do not rename or remove them.
- A statement deeper than `MAX_NESTING` is refused before it is parsed, natively too: past the JavaScript engine's call
  stack the module traps. Raise it only with a measurement in the browsers the page supports.
- A panic traps, and the instance must not be used again: a page makes a new one.

## ADRs (in `../krishiv-internal/adr/`)
0029 (update 2026-12-13), 0010

## Test
`cargo nextest run -p krishiv-sql-wasm` · `cargo +nightly-2026-08-12 miri test -p krishiv-sql-wasm --test exports` ·
the three commands at the top of `tests/module.mjs`
