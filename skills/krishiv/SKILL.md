---
name: krishiv
description: Write or fix PySpark code, Spark SQL, Python UDFs and PySpark tests that run on Krishiv, an engine compatible with Apache Spark that has no JVM. Use when a project imports krishiv, calls krishiv.session(), or moves a PySpark job to Krishiv.
---

<!-- SPDX-License-Identifier: Apache-2.0 -->

# Krishiv Data Engine for coding agents

Krishiv Data Engine keeps the PySpark API and the Apache Spark SQL dialect and runs in the Python process, with no JVM.
Every snippet below was run against the `krishiv==0.3.2` wheel. The full list of differences is in
`docs/concepts/known-differences.md`; check it before you claim that Krishiv matches Spark on a point.
The `docs/` paths in this file are in the krishiv-engine repository, [github.com/KrishivAI/krishiv-engine](https://github.com/KrishivAI/krishiv-engine);
read them there when the project does not contain them.

## Install

```bash
pip install krishiv                       # pyarrow is a base dependency: collect() and toArrow() work
pip install "krishiv[pandas]" "pandas<3"  # pandas UDFs and toPandas() need pandas >= 2.2; pandas 3 is not yet tested
```

Python 3.11 or newer.

## Start a session

Replace `SparkSession.builder.getOrCreate()` with:

```python
import krishiv

spark = krishiv.session()
```

There is no master URL, no `spark.jars` and no JVM option. Stop it with `spark.stop()`.

## DataFrames

```python
from krishiv.sql import functions as F

spark = krishiv.session()
df = spark.createDataFrame([("east", 10.0), ("west", 20.0), ("east", 5.5)], ["region", "amount"])
out = df.groupBy("region").agg(F.sum("amount").alias("revenue")).orderBy("region")
assert [tuple(r) for r in out.collect()] == [("east", 15.5), ("west", 20.0)]
```

`collect()` returns `Row` objects. `toArrow()` returns a `pyarrow.Table`.

## Spark SQL

```python
df.createOrReplaceTempView("orders")
rows = spark.sql("SELECT region, count(*) AS n FROM orders GROUP BY region ORDER BY region").collect()
assert [tuple(r) for r in rows] == [("east", 2), ("west", 1)]
assert spark.table("orders").count() == 3
```

The SQL is Spark SQL as in Spark 4.3, the default profile in Krishiv 0.3 (0.2 used Spark 4.2). Use Spark's function names and argument order.

## Python UDFs

A UDF with the `@F.udf` decorator:

```python
from krishiv.sql import functions as F
from krishiv.sql.types import StringType

@F.udf(returnType=StringType())
def shout(s):
    return s.upper()

assert [tuple(r) for r in df.select(shout("region").alias("r")).collect()][:2] == [("EAST",), ("WEST",)]
```

A SQL UDF registered with `spark.udf.register`:

```python
from krishiv.sql.types import IntegerType

spark.udf.register("plus_one", lambda x: x + 1, IntegerType())
assert [tuple(r) for r in spark.sql("SELECT plus_one(1)").collect()] == [(2,)]
```

Without the `pandas` extra, a UDF runs on the Arrow path and Krishiv prints a warning. Its result coercion can
differ from Spark's pickled path in some cases. Install `"krishiv[pandas]" "pandas<3"` to remove the warning; the result of the example above does not change.

## Functions that are not there

An unknown name fails the way it does in Spark. A misspelt or invented function raises `UNRESOLVED_ROUTINE`
(SQLSTATE `42883`). A Spark function that Krishiv does not run yet is refused with `KRISHIV_UNSUPPORTED_FEATURE`
and SQLSTATE `0A000`:

```text
[KRISHIV_UNSUPPORTED_FEATURE] The feature function sentences is not supported by Krishiv yet. SQLSTATE: 0A000
```

The first means the name is wrong. The second means the function exists in Spark and needs a workaround.
Do not invent a Spark function that Krishiv lacks. The list of functions not yet run, with workarounds, is in
`docs/guides/pyspark-migration.md`. Look up any other function on its page under `docs/reference/sql/functions/`.

## Not available

RDDs, `SparkContext`, `SparkConf`, `pyspark.pandas`, `pyspark.ml`, `spark-submit`, Structured Streaming in Python
and Hive support are not part of the Python API. Replace them with a DataFrame or SQL call, or say that the job
needs a change first.

## Tests in CI without a JVM

```python
# conftest.py
import pytest
import krishiv


@pytest.fixture(scope="session")
def spark():
    session = krishiv.session()
    yield session
    session.stop()
```

Pass the session into the code under test so each test can use its own temp views. The full guide is
`docs/guides/pyspark-tests-in-ci.md`.

## Checklist before you finish

1. Every name you use exists in `docs/reference/python/` or `docs/reference/sql/`. If it does not, say so.
2. Run the code on the installed wheel, not from memory of Spark. If you cannot run it, say that.
3. If the job depends on a difference listed in `docs/concepts/known-differences.md`, name it in the reply.
