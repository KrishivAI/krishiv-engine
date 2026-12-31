# krishiv-workspace-hack

**Layer:** none (`ignore` in `xtask/layers.toml`). A path-only dev-dependency of every member except `krishiv-ext-guest`, `krishiv-python`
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

- **Test builds see more features than the shipped build.** The list is the union over default features, all features
  and dev-dependencies, so every `-p` test build also has, for example, tokio `test-util` and `tracing` (the latter only
  from the `tokio-console` feature) and serde_json `float_roundtrip`. A passing test does not prove that the shipped
  build has the feature it relies on. hakari can leave out a whole package, not one feature. When code relies on a
  third-party feature, name it in that crate's own `[dependencies]`, and check what ships with
  `cargo tree -e no-dev,features -p krishiv-cli`.
- **Renovate PRs:** Renovate cannot run `cargo hakari generate` (its hosted app runs no custom commands), so the
  `layering` job fails on a bump that changes this list. Whoever takes the PR runs it on the bot's branch and pushes the
  result. `renovate.json` ignores this crate, so Renovate opens no PR for the generated lines.

## Key files
- `Cargo.toml` the generated dependency lists
- `src/lib.rs`, `build.rs` empty
- `.ignore` hides the manifest from cargo-machete (nothing here is used in code), and so from `rg` too
