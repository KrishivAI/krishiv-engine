# krishiv-ext-js

**Layer:** L5 (`cargo xtask layering`).

## Purpose
`LANGUAGE JAVASCRIPT` and `LANGUAGE TYPESCRIPT` scalar functions: source wrapping, type checks, setup payload, and the
two WebAssembly guest modules. The host that runs them is `krishiv-ext-wasm`.

## Layout
- `src/source.rs` languages, parameter names, `wrap`; `src/types.rs` supported types and their Arrow carriers;
  `src/payload.rs` the setup payload.
- `guest/` a workspace of its own (excluded from the root one, own `Cargo.lock`): `abi` (exports and IPC), `javascript`
  (QuickJS), `typescript` (oxc). `modules/` the built modules and `BUILD` (compilers, hashes).

## Rules
- No JavaScript engine and no oxc in this crate's dependencies: untrusted source is parsed only inside the sandbox.
- After any change in `guest/`: run `guest/build.sh` and commit `modules/`. `tests/modules.rs` compares the source hash in
  `modules/BUILD`; the nightly job `js-udf-guests` lints and tests the guests and builds the modules again, byte for byte.
- `src/payload.rs` and `guest/javascript/src/lib.rs` hold the same metadata keys; the wrapper's first and last lines
  (`source.rs`) are what both guests count on for error lines.
- `unsafe` only in the guests: the exports in `abi`, and one block in `javascript/src/from_js.rs`.

## Test
`cargo nextest run -p krishiv-ext-js` and `(cd crates/krishiv-ext-js/guest && cargo test)`
