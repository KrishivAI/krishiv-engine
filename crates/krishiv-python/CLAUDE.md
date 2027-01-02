# krishiv-python

**Layer:** L6 (may depend only on crates in L6 or lower; `cargo xtask layering`).  
**Real code arrives:** P0-T25 skeleton, P2.

## Purpose
Python bindings (PyO3) and the PyCapsule Arrow bridge; Python UDF runtime.

## Key files
Paths are relative to this crate.
- `src/lib.rs` module wiring of the extension module
- `src/session.rs` `Session` handle; `src/dataframe.rs` `DataFrame` and `GroupedData`; `src/column.rs` `Column`; `build_session` registers the Kafka source and sink (feature `kafka`, in the default set) on every session, the local Connect server's too
- `src/local.rs` `LocalConnectServer`, the handle behind `krishiv.start_local()` (`../../python/krishiv/_local.py`) over `krishiv_connect_server::LocalServer`
- `src/pipelines.rs` `PipelineGraph` (definitions, then `start`) and `PipelineStore` (status, runs, stop, pause, resume), the handles behind `krishiv.pipelines` and `spark.pipelines` (`../../python/krishiv/pipelines.py`) over `krishiv_session::{pipeline_graph, pipelines}`
- `src/console.rs` `Console`, the handle behind `krishiv.ui()` (`../../python/krishiv/_console.py`) over `krishiv_server::session_source::EmbeddedUi::for_session`; needs the `ui` feature (in every wheel; `__ui__` tells), and the class exists without it so the module surface is the same
- `src/errors.rs` `block_on` (GIL released) and the `KrishivError` to `krishiv.errors` mapping
- `src/streaming.rs` (feature `streaming`, in every wheel) the natives of `krishiv.sql.streaming`: the reader and writer entry points take one tuple of arguments per call (no builder handle), `StreamingQuery` / `StreamingQueryManager`, the progress tuple, and the foreach writer, whose Python object is made in `open` on the query's thread; every wait releases the GIL and polls for Ctrl-C (`errors.rs` `wait_on`)
- `src/stream.rs` PyCapsule Arrow bridge; `src/stream/ffi.rs` pyo3-free C-level bridge code
- `src/stream/tests.rs` bridge tests (the Miri target)
- `src/ml/` the ML data loader's handles (ADR 0081, `python/krishiv/ml`): `plan.rs` `MlLoaderPlan`, `loader.rs` `MlLoader` (one rank's batches), `relation.rs` the query of a plan file as a Spark Connect relation (an accept-list: anything else is refused, never dropped), `tensor.rs` a column as a DLPack capsule (`unsafe`; the tensor owns its copy and its memory reservation until the consumer frees it, on any thread), `tests.rs` compiles `relation` and `tensor` without pyo3
- `src/udf.rs` the UDF pool's process state, the exit hook and `AnonymousPythonUdf` (an unregistered DataFrame-side `udf(...)`, its wrapper in a process-wide table under a top-bit version); `src/udf/pool.rs` pinned pool threads (each takes the `threading.settrace`/`setprofile` hooks set before the pool started, as a `threading.Thread` does: coverage and debuggers see UDF code); `src/udf/interrupt.rs` the cancel interrupt (CPython 3.11 rules: never `SetAsyncExc(id, NULL)`, never inside importlib); `src/udf/relation.rs` the relation kinds' in-process runtime (map, grouped/cogrouped map, grouped aggregate, also over a window as 203/253 through the runner's `window`: one pool thread per task, frames in and result batches out over bounded channels, the vendored `_udf/relations.py` runner as the wrapper; table functions are PR-48b); `src/udf/runtime.rs` the `UdfRuntime` (registered and process-wide wrappers, per-query runner conf read through `_native._udf_runner_conf()`)
- Python side (`python/krishiv`): `_udf/worker.py` the eval-type wrappers (`wrapper(*pa.Array) -> pa.Array`), `_udf/{conversion,pandas_types,pandas_utils,typehints,loose_version}.py` PySpark 4.2.0 vendored unchanged but for imports (NOTICE; ruff format/lint and ty skip them), `_udf/_host.py` where those imports resolve (the `krishiv` facade here, `pyspark` in a server pool worker; every `krishiv.*` import of `_udf` goes through it), `_udf/pool_worker.py` the server pool's worker program (`krishiv-udf-pool` embeds `_udf/`; never imported in-process), `sql/udf.py` `UserDefinedFunction`/`UDFRegistration`, `sql/pandas/functions.py` `pandas_udf`/`arrow_udf`, `sql/plot/` `DataFrame.plot` ported from PySpark 4.2.1 (NOTICE; `compute_hist` and `compute_box` changed where Spark calls internal functions; needs the `plotly` extra)

## Extension points
- New DataFrame or Column method: a pyo3 handle method delegating to `krishiv-session`; the PySpark-shaped surface is in `python/krishiv/sql`.
- New error mapping: `src/errors.rs`.

## Invariants
- Own PyCapsule bridge via `arrow::ffi`; no `pyo3-arrow`/`arrow-pyarrow`.
- abi3-py311 + free-threaded wheels.
- `unsafe` allowed; every block has a `// SAFETY:` comment; runs under Miri in CI and nightly ASan/TSan (ADR 0029).
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.
- Arrow PyCapsule bridge (`src/stream.rs`): the C-level code is in `src/stream/ffi.rs`, which must stay free of pyo3 so
  `src/stream/tests.rs` can compile it alone (Miri per PR, ASan nightly). Imports are untrusted: callbacks are checked
  before use, every batch is `validate_full`-ed before it is assembled, arrow-rs panics become errors. Exports never
  unwind into a C callback. A consumer's `requested_schema` capsule is only read, never moved out or released. No
  writable memoryviews over Rust buffers.

- Facade (`src/{session,dataframe,column,errors}.rs`): frozen pyo3 handles on `krishiv-session` (`Session`, `DataFrame`,
  `GroupedData`, `Column`); no builder logic here, no new `unsafe`. Engine futures run via `errors::block_on` with the
  GIL released; every `KrishivError` becomes a `krishiv.errors` exception through `krishiv.errors._from_native`.
  The PySpark-shaped Python layer is `python/krishiv/sql`.

## ADRs (in `../krishiv-internal/adr/`)
0005, 0022, 0028

## Tests
`krishiv-python` sets `test = false` for its lib (the extension module cannot link a test binary); Python tests are under
`python/` (`maturin develop` then `pytest`). `cargo nextest run -p krishiv-python` runs `src/stream/tests.rs` ·
`cargo +nightly-2026-08-12 miri test -p krishiv-python --test stream_ffi` · `cargo clippy -p krishiv-python --all-targets -- -D warnings`

## Fuzzing
`fuzz/fuzz_targets/capsule_import.rs` (nightly and weekly `fuzz.yml`) includes `src/stream/ffi.rs` by path, exports valid Arrow C schema and array trees and corrupts the header fields a consumer can check (negative or shrinking lengths, offsets and counts, null buffer or dictionary pointers, narrower formats); a larger length, offset or type is not generated because the C data interface carries no buffer sizes, so no consumer can detect it. Run: `cd fuzz && cargo +nightly-2026-08-12 fuzz run --target x86_64-unknown-linux-gnu capsule_import`.
