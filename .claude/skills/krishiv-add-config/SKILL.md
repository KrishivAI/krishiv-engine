---
name: krishiv-add-config
description: Use when adding or changing a krishiv.* or krishiv.experimental.* config key, or a Spark config alias. Covers the entry and its topic file's list, tests and regenerating the config reference.
---

# Add a config key

Keys are typed entries, one topic file per key family: `crates/krishiv-common/src/config/registry/<topic>.rs`.
`registry.rs` computes `REGISTRY` and the sorted `INDEX` from the files' lists at compile time. Behaviour flags are
runtime config, never Cargo features (ADR 0027). Model: the `krishiv.sql.optimizer.windowGroupLimitThreshold` entry
(`WINDOW_GROUP_LIMIT_THRESHOLD`) or the `krishiv.spill.*` entries.

## Checklist
1. **Entry.** A `pub static NAME: ConfigEntry` in the family's topic file with `key`, `value_type` (`ValueType`),
   `default`, `doc` (user-facing; it becomes the reference text), `scope` (`Scope::Session` if it can change at
   runtime, `Scope::Cluster` if fixed at startup), `settable_by` (`SettableBy::Startup` for cluster scope, else
   `Admin` or `User`), `version_added`, `spark_alias` (`Some("spark....")` only when Spark has the same setting with
   the same meaning). Experimental flags: key under `krishiv.experimental.`, `Bool`, default `false` (a test
   enforces it).
2. **List it once.** Add `&NAME` to the `ENTRIES` list at the top of the same file; the test
   `every_declared_entry_is_listed` names an entry that is missing. Do not edit `REGISTRY` or `INDEX`: the key and its
   alias get into both from the list. Only a new topic file touches `registry.rs`: its `mod`, its `pub use` and its
   `ENTRIES` in `TOPICS`, plus a line in `crates/krishiv-common/CLAUDE.md`.
3. **Tests.** `crates/krishiv-common/src/config/tests.rs`: default, parse of valid values, rejection of invalid
   ones (model: `spill_entries_parse_and_default`); an alias case in `spark_aliases_map_to_krishiv_keys` if you
   added one. `registry_is_well_formed` already checks prefixes, duplicates and that defaults round-trip.
4. **Use it.** Read it with `Config::get(&NAME)` where the value is needed (session values reach queries through
   `crates/krishiv-session/src/conf.rs`). For experimental flags use `krishiv_common::experimental::is_enabled`. No
   process-global state.
5. **Reference docs.** `cargo xtask docs-config docs/reference/config/index.md` rewrites the committed reference
   (without a path it prints to stdout). Read the row for the new key and commit the file.
6. **Behaviour changes** that Spark can observe also need goldens (skill `krishiv-spark-function`).

## Verify
`cargo nextest run -p krishiv-common --no-tests=pass`, `cargo xtask docs-config | grep krishiv.spill.dir` (substitute your key), clippy `-D warnings`.
