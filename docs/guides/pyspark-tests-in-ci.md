---
description: "Run your PySpark tests in CI without a JVM: a pytest fixture with krishiv.session(), temp views and a GitHub Actions workflow."
---

<!-- SPDX-License-Identifier: Apache-2.0 -->
# Run your PySpark tests in CI without a JVM

A PySpark test suite usually pays for a JVM on every run: install Java, start a `SparkSession`, wait several seconds,
then run each test. Krishiv keeps the PySpark API and runs in the Python process, so the same tests need only
`pip install`. On the small test data below, `pytest` finishes in about one second on a laptop, session start included (measured with `time pytest -q` on the files below; your suite's time depends on its data).

This page tests a function that takes a Spark session. Every code block on it was run against the
0.3.0 wheel on Python 3.12.

## Install

```bash
pip install "krishiv[pyarrow]" pytest
```

`collect()` returns a list of `Row` objects; `toArrow()` returns Arrow data and needs `pyarrow`. Krishiv needs Python 3.11 or newer.

## The session fixture

One session for the whole run, in `conftest.py`:

<!-- no-run: a conftest.py file: needs pytest -->
```python
import pytest
import krishiv


@pytest.fixture(scope="session")
def spark():
    session = krishiv.session()
    yield session
    session.stop()
```

`krishiv.session()` replaces `SparkSession.builder.getOrCreate()`. There is no master URL, no `spark.jars` and no JVM
option to set.

## Code under test

Pass the session in, so a test can hand it any data (`pipeline.py`):

```python
from krishiv.sql import functions as F


def revenue_by_region(spark, view="orders"):
    return (
        spark.table(view)
        .groupBy("region")
        .agg(F.sum("amount").alias("revenue"))
        .orderBy("region")
    )
```

## Tests with temporary views

A temporary view is the test's input table. The fixture creates it and drops it again, so tests do not see each
other's data (`test_pipeline.py`):

<!-- no-run: imports the reader's own pipeline module -->
```python
import pytest

from pipeline import revenue_by_region


@pytest.fixture
def orders(spark):
    df = spark.createDataFrame(
        [("east", 10.0), ("west", 20.0), ("east", 5.5)], ["region", "amount"]
    )
    df.createOrReplaceTempView("orders")
    yield
    spark.catalog.dropTempView("orders")


def test_revenue_by_region(spark, orders):
    rows = [tuple(r) for r in revenue_by_region(spark).collect()]
    assert rows == [("east", 15.5), ("west", 20.0)]


def test_sql_over_the_same_view(spark, orders):
    n = spark.sql("SELECT count(*) AS n FROM orders WHERE amount > 6").collect()[0]["n"]
    assert n == 2
```

Run `pytest`. To read a fixture file instead of building rows, use `spark.read.parquet("tests/data/orders.parquet")`
and register the result as a view the same way.

## GitHub Actions

```yaml
name: tests
on: [push, pull_request]

jobs:
  pytest:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
      - run: pip install "krishiv[pyarrow]" pytest
      - run: pytest
```

There is no `setup-java` step and no Spark download.

## What to check before you switch

- The tests exercise Krishiv's behaviour, which matches Spark's for the supported features. A function Krishiv does not run
  yet fails with an error naming it; see [Migrate a PySpark job](pyspark-migration.md) for the list and the
  [compatibility page](../concepts/compatibility.md) for what is covered.
- Keep one run against real Spark (a nightly job, for example) if you ship to a Spark cluster, so a difference shows up
  before production does.
- Python UDFs run in Python workers; see the [UDF guides](python-udf-sandbox.md) for the limits.
