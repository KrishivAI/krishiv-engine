# krishiv-ext-guest

**Layer:** L1 (Arrow only; no other Krishiv crate, so that a module stays small).

## Purpose
What a user's Rust crate links to become a WebAssembly UDF: `export!` and the Arrow IPC in and out. The host is
`krishiv-ext-wasm`, whose `src/lib.rs` documents the interface; change the two together.

## Key files
- `src/lib.rs` `Guest` (input, call, error) and `export!`
- `examples/slug.rs` the guest of `krishiv-ext-wasm/tests/rust_guest.rs`; the module is not committed:
  `tests/scripts/build-rust-guest.sh` builds it (ci.yml `test-shard` runs those ignored tests)

## Invariants
- `#![forbid(unsafe_code)]`; the only `unsafe` is `#[unsafe(no_mangle)]` on the exports, expanded in the user's crate.
- The exports exist only for `wasm32`: a native `error` symbol would hide the C library's.
- Decoding trusts the host, never the other way round.

## Tests
`cargo nextest run -p krishiv-ext-guest` ·
`KRISHIV_RUST_GUEST_WASM=$(tests/scripts/build-rust-guest.sh) cargo nextest run -p krishiv-ext-wasm --test rust_guest --run-ignored only`
