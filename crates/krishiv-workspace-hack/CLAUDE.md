# krishiv-workspace-hack

**Layer:** none (`ignore` in `xtask/layers.toml`). A path-only dev-dependency of every member except `krishiv-python`
and `xtask`; `cargo xtask layering` checks that.

## Purpose
Without it `cargo nextest run -p A` and `-p B` pick different features for shared third-party packages, and Cargo
compiles those packages, and everything above them, once per feature set. This crate asks for the union.

## Rules
- After a dependency or feature change: `cargo hakari generate` (`cargo install cargo-hakari --locked`). CI runs
  `cargo hakari generate --diff` in the `layering` job. Never edit the generated section by hand.
- On a merge conflict in `Cargo.toml` here, take either side and generate again.
- Only ever a dev-dependency: as a normal one it would switch features on in the shipped CLI and wheel (for example
  tokio `test-util`, serde_json `float_roundtrip`).
- `.config/hakari.toml` holds the settings. pyo3 is left out, because it would link libpython into every test binary;
  `cargo hakari verify` reports that exclusion as an error, so CI does not run `verify`.

## Key files
- `Cargo.toml` the generated dependency lists
- `src/lib.rs`, `build.rs` empty
- `.ignore` hides the manifest from cargo-machete (nothing here is used in code), and so from `rg` too
