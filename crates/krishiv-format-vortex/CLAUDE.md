# krishiv-format-vortex

**Layer:** L2 (beside `krishiv-io`; may depend only on crates in L2 or lower; `cargo xtask layering`).
**Real code since:** bundle V1 (0.4), `read_metadata` only.

## Purpose
The Vortex file format. V1 reads a file's footer through `krishiv_io::IoContext`: its schema as Arrow and its row count.
The reader (V2), the writer (V5) and the registration as `format("vortex")` come later. Decisions: the V1 design note
`design/0.4-vortex-V1.md` and the ADR draft `adr/drafts/0000-vortex-format-dependency.md` in krishiv-internal.

## Layout
`lib.rs` module doc, re-exports · `session.rs` the shared read session (layouts, the encodings of a Vortex file, temporal
types; no runtime handle) · `metadata.rs` `read_metadata`, `VortexMetadata`, `contain` (a Vortex panic on corrupt bytes
becomes `FormatError::CorruptFooter`) · `tests.rs` files written by Vortex at the pin, read through a real `IoContext`.

## Rules
- **Everything is behind the crate's `vortex` feature, off by default** (owner 2026-12-17, option B): on Linux,
  `vortex-io` builds `custom-labels` (C++17 compiler + libclang), so default workspace builds, hooks and default CI jobs
  leave Vortex out. New modules carry `#[cfg(feature = "vortex")]`; a new Vortex dependency is optional and listed in
  the feature. CI's `vortex` job (ci.yml) builds, tests and documents the crate with it; nightly `--all-features` too.
- Vortex crates at one exact pin (`=0.97.0`), all the same version, `default-features = false`, from
  `[workspace.dependencies]`. Never the `vortex` facade or `vortex-datafusion`. A pin move is its own PR (note §2).
- No `vortex_*` type in a public signature (D13): Vortex breaks its API at nearly every release. Checked: `public-api.txt` is the snapshot, and the nightly `public-api` job fails on a diff or on any `vortex_` item in it; update the snapshot with `cargo +nightly-2026-08-12 public-api -ss -p krishiv-format-vortex --features vortex`.
- Every call into Vortex over a file's bytes runs inside `contain`, and the interrupted state is dropped (note §7).
- Vortex never gets a runtime of its own: never `with_tokio()`, and `vortex-io`'s `tokio` feature stays off (D5).
- Every byte goes through `IoContext` (D6); no `object_store` feature of any Vortex crate.
- `#![forbid(unsafe_code)]`.

## Testing
`cargo nextest run -p krishiv-format-vortex --features vortex` (needs g++ and libclang, `cargo xtask doctor`). Tests write their files with Vortex itself at the pinned edition
(`core2026.08.3`) on Vortex's `CurrentThreadRuntime`.
