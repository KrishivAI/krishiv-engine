# PySpark Connect suite (P3-T030)

Runner: `tests/scripts/pyspark_suite/` (stdlib only). Design and the rationale for the draft exclusion manifest:
krishiv-internal `design/P3-pyspark-suite-runner.md`.

- `manifest.toml` — DRAFT exclusions (reason classes are an enum). The owner freezes it at the first run;
  `UNVERIFIED` entries are undecided candidates.
- `summary/<version>.json` — committed dashboard input (denominator parts, pass rate, pass-list ratchet ids).
- `DASHBOARD.md` — generated: `cd tests/scripts && PYTHONPATH=. python -m pyspark_suite report`.

Current summaries are `source: run` (2026-11-28, pandas<3 in the venvs: pandas 3 breaks `pyspark.pandas`); a new run replaces them via `run --out` and a commit of the summary.

Held out of the pass lists (since 2026-12-05): failures to fix that a run may pass by chance. `held.toml` lists them per
version; `run` never counts their pass, so a later committed summary cannot put them back and the ratchet never
requires them. Remove an id from `held.toml` with its fix:

- Row order across partitions is not kept, so these passed only by chance in the 11-28 run: `mapInPandas` /
  `mapInArrow` (`test_chain_map_partitions_in_pandas`, `test_large_variable_types`,
  `test_map_in_arrow_legacy_accept_any_iterable`) and `first`/`last` over a range (`test_first_last_ignorenulls`).
  Repeated runs of the `pandas/` and `arrow/` files found the same in `test_map_in_pandas` (4.3.0) and
  `test_with_local_data` (cogrouped map, 4.2.1 and 4.3.0).
- A PySpark 4.0 or 4.1 client gets that release's profile since #1084, and `COLLATE` is the 4.2 profile's alone
  (ADR 0043 Decision 9): `test_collation` and `test_collated_string` (4.0.5, 4.1.4).
The first CI-sandbox run (pytest `--collect-only`, then the oracle run for `ORACLE_ENV`) is written to the nightly artifact (`run --out`); the owner or lane commits that summary as `summary/<ver>.json`, and nothing replaces the static ones until then.
`run` needs `pytest-timeout` in the version venv and a `krishiv server` command; the nightly `pyspark-suite` job
(`.github/workflows/nightly.yml`) does both, writes to `--out` (never over the committed summary) and then runs
`ratchet`. `run` copies the tag's `sql/tests` and `testing` into the installed `pyspark`, so the wheel stays the
only `pyspark` on the path.

```text
cd tests/scripts
PYTHONPATH=. python -m pyspark_suite static --version 4.3.0 --checkout <sparse checkout of v4.3.0 python/pyspark/sql/tests>
```
