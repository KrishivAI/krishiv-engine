# krishiv-ext-wasm

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
The sandboxed WebAssembly host for user-defined functions (wasmtime), behind the executor's `UdfRuntime`. Design:
`design/0.4-udf-wasm-host-and-language-seam.md` in krishiv-internal; the guest interface is in the docs of `src/lib.rs`.

## Key files
- `src/lib.rs` the guest interface, public surface
- `src/host.rs` `WasmHost`: engine, `Limits`, host threads, epoch ticker, compiled-module cache; shared by sessions
- `src/udfs.rs` `WasmHost::load` (`Registration` to a checked `WasmFunction`) and `call_once` outside a query; `WasmUdfs`: a
  session's functions, and the serial queue of one call site
- `src/guest.rs` one instance: import/export check, memory limit and charge, deadline, cancel, copies in and out
- `src/data.rs` Arrow IPC in and out, string views as plain strings

## Invariants
- `#![forbid(unsafe_code)]`; nothing a guest returns is trusted (bounds-checked, copied, then `krishiv_exec::result_ipc`).
- A guest is stopped only at epoch ticks (10 ms), so a job never runs without the ticker (`WasmHost::submit`).
- The cap is on guests that run, not on prepared ones: two UDF nodes of one query must not wait for each other.
- After any error the instance is thrown away. Its memory is charged to the query until it is dropped; compiled code is not.
- A plan names a function by digest; a call whose registration has another digest is refused.

## ADRs (in `../krishiv-internal/adr/`)
0022, 0023, 0066

## Tests
`cargo nextest run -p krishiv-ext-wasm` · `cargo clippy -p krishiv-ext-wasm --all-targets -- -D warnings`
