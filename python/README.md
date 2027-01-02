# krishiv (Python)

Python bindings for Krishiv Data Engine. The native module is `krishiv._native`, built by
the `krishiv-python` crate (PyO3 0.30) with maturin.

## Supported Python

CPython 3.11 and newer. The default wheel is one `abi3` wheel (crate feature `abi3-py311`) covering 3.11+; the
free-threaded `cp314t` wheel is built separately. CI builds both and imports them (`wheels` job).

## Use

```python
import krishiv
from krishiv.sql import functions as F

spark = krishiv.session()  # SparkSession.builder.getOrCreate()
df = spark.sql("SELECT 1 AS a")
df = df.withColumn("b", F.col("a") + 1)
print(df.columns, df.schema)  # analysis only, nothing runs
print(df.collect())  # runs the query in-process: [Row(a=1, b=2)]
df.show()
table = df.toArrow()  # a pyarrow.Table
```

Actions (`collect`, `show`, `toArrow`, `toPandas`, `count`) run the query in-process with the GIL released. A
DataFrame also implements the Arrow PyCapsule interface (`__arrow_c_stream__`), so `pa.table(df)`,
`polars.DataFrame(df)` and `duckdb.from_arrow(df)` read the result without copying; each read runs the query again,
and releasing the stream cancels it.

`krishiv.sql` mirrors `pyspark.sql` (signatures and import paths); errors are in `krishiv.errors`, shaped like
`pyspark.errors`. pyarrow is a required dependency since 0.2.1 (`krishiv[pyarrow]` still works as an alias); `toArrow`, `collect`, `show` and `toPandas` use it. `toPandas` also needs pandas (`pip install krishiv[pandas]`). SQL expression strings
are supported (`F.expr`, `selectExpr`, `filter`/`where` with a string).

## Run your PySpark tests locally

Tests that build a `SparkSession` can run on Krishiv in-process, without a JVM. `krishiv.testing` has
`assertDataFrameEqual` and `assertSchemaEqual` (behaviour of `pyspark.testing`: row-order flag, float tolerance `rtol` and `atol`,
nullability check, a readable diff of the rows that differ) and a pytest fixture:

```python
# conftest.py
pytest_plugins = ["krishiv.testing.pytest_plugin"]
```

```python
# test_orders.py
from krishiv.sql import Row
from krishiv.testing import assertDataFrameEqual


def test_totals(krishiv_session):
    df = krishiv_session.sql("SELECT * FROM VALUES (1, 2), (1, 3) AS t(k, v)")
    assertDataFrameEqual(df.groupBy("k").sum("v"), [Row(k=1, **{"sum(v)": 5})])
```

`krishiv_session` is one session for the whole run; nothing registers the fixture unless you list the plugin.

## A token that changes during a PySpark Connect session

`krishiv.spark_connect.token_file_channel_builder` gives PySpark's Connect client a channel builder that sends the token
in a file on every call, so a replaced token is used by the next call. Nothing is resent. The file is the argument or
`KRISHIV_TOKEN_FILE`, and a host other than loopback needs `use_ssl=true`. It needs `pyspark-client`.

```python
from krishiv.spark_connect import token_file_channel_builder
from pyspark.sql import SparkSession

builder = token_file_channel_builder("sc://localhost:15002", "/run/krishiv/token")
spark = SparkSession.builder.channelBuilder(builder).create()
```

## Develop

```sh
cd python
uv venv && uv pip install maturin pytest
. .venv/bin/activate
maturin develop            # default abi3-py311 build
python -c "import krishiv; print(krishiv.__version__)"
pytest
```

Code quality (ruff lint and format, ty; versions pinned in `uv.lock`):

```sh
cd python
uv run ruff check && uv run ruff format --check && uv run ty check
```

Type stubs (`krishiv/py.typed`, `krishiv/_native.pyi`) ship in the wheel. After
`maturin develop`, check them with mypy (pinned version via `uvx`):

```sh
cd python
uvx mypy@2.4.0 --strict examples/basic.py examples/dataframe_ops.py
uv pip install "mypy==2.4.0"  # once, for the stubtest below
python -m mypy.stubtest krishiv._native --concise --ignore-disjoint-bases
```

The same two checks run as `tests/test_stubs.py` (skipped when mypy is not
installed); `tests/test_repr.py` covers the notebook rendering.

## Profile viewer (Krishiv extension)

`df.profile()` (or `krishiv.ui(df)`) runs the query as `EXPLAIN ANALYZE` and returns a viewer of its
`krishiv.query-profile` document: the plan as a tree, each node with its operators' time, rows, blocking
and spills as bars, and the pipelines on a timeline. In a notebook it renders itself (`_repr_html_`);
`view.save("profile.html")` writes one self-contained page (no script, no network request).
`krishiv.ui(profile_json_or_dict)` views a document saved earlier. `df.explain(analyze=True)` prints the
text form; the viewer reads the JSON of `df.explainString(analyze=True, json=True)`.

`tests/notebooks/profile_view.ipynb` shows both in a notebook, and `tests/test_notebooks.py` runs it with nbval
(`uv pip install "nbval==0.11.0" "ipykernel==7.4.0"`; skipped when either is not installed): each cell's output
must equal the one stored in the notebook, so after a change to the viewer run the notebook again and save it.

## Free-threaded build (cp314t)

abi3 does not support free-threaded CPython, so that wheel is a separate,
non-abi3 build (disable the default `abi3-py311` crate feature but keep `mimalloc`):

```sh
cd python
uv venv --python 3.14t .venv-314t && uv pip install --python .venv-314t/bin/python maturin pytest
. .venv-314t/bin/activate
maturin develop --no-default-features --features mimalloc,cloud,ui,delta,catalog-iceberg-rest,catalog-unity,catalog-hive,catalog-glue   # or: maturin build ...
# (mimalloc is a default feature; keep it when turning the defaults off)
```

Verified on CPython 3.14.8t: imports and runs with the GIL disabled.

Publishing wheels (`maturin publish`, `uv publish`) is a hard stop; see
`/RELEASING.md`.
