# Adapted PySpark 4.2.0 UDF tests (design P2-T059 section 6.1 and 6.2)

- `test_udf.py`, `test_pandas_udf_scalar.py`, `test_arrow_python_udf.py`: apache/spark tag `v4.2.0`,
  `python/pyspark/sql/tests/` (Apache-2.0, see the repository `NOTICE`), with the imports pointed at `krishiv`
  and `_support.py`. `adapt.py` regenerates them from a checkout of the tag (`ADAPTATIONS` lists every edit of a
  test body: the scalar-iterator variants are dropped from the loops that cover both kinds, `Row` imports, and
  nested-column `createDataFrame` goes through a pyarrow table).
- `manifest.toml`: every test method, `included` (must pass), `xfail` (must fail) or `excluded` (it crashes the
  process, so it does not run); the last two carry a category and a reason. `conftest.py` marks `xfail` tests as
  strict expected failures, so one that starts to pass fails the run until it is moved to `included`, and skips
  the `excluded` ones. `strict = false` is for a test that fails in only some of its subtests, which pytest cannot
  express as a strict failure. `test_manifest.py` checks the manifest is complete.
- `coercion/` and `test_coercion_goldens.py`: Spark's four coercion golden tables and their harnesses, compared
  cell for cell; `KNOWN_GAPS` lists the differing cells with a reason.
- `window_iter/` and `test_window_iter_goldens.py`: Krishiv-authored cases for window aggregates (eval types
  203, 253: seven window specs, bounded and unbounded frames, NULLs, empty frames) and scalar iterators (204, 251:
  re-batched output and the worker's row checks), built against `pyspark` or `krishiv` by `window_iter/cases.py`.
  `window_iter/goldens.json` holds PySpark 4.2.0's answers from a real local run (`window_iter/gen_goldens.py`,
  its docstring has the command); `KNOWN_GAPS` lists the cases the embedded facade does not match yet (all of
  them until PR-48); `crates/krishiv-udf-pool/tests/window_iter_goldens.rs` replays the same goldens on the worker pool.
- `udtf/` and `test_udtf_goldens.py`: PySpark 4.2.0 goldens for Python UDTFs (eval types 300, 301, 302; rows, `TABLE`
  arguments, `analyze`, mistyped results, the `UDTF_*` errors), the same layout as `window_iter/`; every case is in
  `KNOWN_GAPS` ("PR-26c-4: UDTF planning"). `udtf/README.md` lists what the run showed.
- Run: `cd python && uv run --group dev --extra pandas pytest tests/pyspark_udf`.

## Goldens owed

Spark-observable Python UDF behaviour the pool runs with no PySpark 4.2.0 golden yet (the spark-semantics flow
makes them; each lands with or before the change that makes it reachable from a query):

- Python UDTFs: the goldens are in `udtf/` (see above). Still owed: the replay on the worker pool, and the decision on
  each difference the cases pin (a 300 that converts a mistyped result to NULL, `docs/concepts/known-differences.md`
  "Python table functions"), each due with PR-26c-4.
- Grouped-aggregate Python UDFs (202, 252) in SQL `GROUP BY`
  (`crates/krishiv-udf-pool/tests/window_iter_goldens.rs` `grouped_aggregate_udfs_in_sql_group_by` checks the
  results and the classes from the Spark source): the same queries in a PySpark 4.2.0 run, including the
  `pythonudaf` name in `INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX`.
