---
description: "Read and write your own formats from Python with the Python Data Source API: register a DataSource, read it with spark.read.format, and what the batch API does not cover yet."
---

# Python data sources

The Python Data Source API lets you read from, and write to, a system Krishiv has no connector for, in plain Python.
It has the shape of `pyspark.sql.datasource` in Spark 4.3. In 0.3 the batch API is available; streaming sources and
sinks are not.

## Write a source

Subclass `DataSource` and give it a schema and a reader. A reader splits the work into partitions and reads each one:

```python
from krishiv.sql import SparkSession
from krishiv.sql.datasource import DataSource, DataSourceReader, InputPartition


class Fixed(DataSource):
    """Three partitions of two rows each: (partition, i)."""

    @classmethod
    def name(cls):
        return "fixed"

    def schema(self):
        return "p INT, i INT"

    def reader(self, schema):
        class R(DataSourceReader):
            def partitions(self):
                return [InputPartition(k) for k in range(3)]

            def read(self, partition):
                for i in range(2):
                    yield (partition.value, i)

        return R()
```

## Register and read it

```python
spark = SparkSession.builder.create()
spark.dataSource.register(Fixed)

df = spark.read.format("fixed").load()
df.filter("i = 1").count()          # 3
df.createOrReplaceTempView("v")
spark.sql("SELECT sum(i) FROM v").collect()[0][0]   # 3
```

The source's name is case-insensitive (`format("FIXED")` works). Without a `name()` method the class name is the name.
Options set with `.option(k, v)` and the path given to `load` reach `self.options`, a dictionary whose keys are
case-insensitive (`options["path"]` and `options["Path"]` are the same key). A schema given with `.schema(...)` wins
over the source's.

`read` may yield tuples, `Row` objects, lists or `pyarrow.RecordBatch` objects. Tuples, `Row` objects and lists are
converted to the declared types. A `RecordBatch` is not cast: its Arrow schema must match the declared one exactly, or the
read fails with `DATA_SOURCE_RETURN_SCHEMA_MISMATCH`.

## Write

Give the source a `writer(schema, overwrite)` method that returns a `DataSourceWriter` (or `DataSourceArrowWriter`):

```python
from krishiv.sql.datasource import DataSourceWriter, WriterCommitMessage


class Sink(DataSource):
    def schema(self):
        return "a INT"

    def writer(self, schema, overwrite):
        class W(DataSourceWriter):
            def write(self, iterator):
                rows = [tuple(r) for r in iterator]
                return WriterCommitMessage()

            def commit(self, messages):
                pass

            def abort(self, messages):
                pass

        return W()


spark.dataSource.register(Sink)
df.write.format("sink").mode("append").save()
```

The write runs as one task over every row of the DataFrame and then calls `commit`; if the task fails it calls `abort`
instead, with `None` for the failed task's message. If `commit` raises, `abort` runs with the messages `commit` was
given. `write` must return a `WriterCommitMessage` (or a subclass); anything else fails the task. `mode("overwrite")` passes `overwrite=True` to `writer`.

## Limits

- A Spark Connect client can register a source and read from it with `spark.read.format(...)`. Its class runs on the
  server's Python UDF workers, so the server needs them and the user needs the privilege to run Python UDFs. Writing
  through a source works in embedded sessions only.
  A checkpoint made with `eager=False` that is never read keeps its source object until the session closes.
- SQL cannot name a Python source: `CREATE TABLE ... USING` with its name raises `DATA_SOURCE_NOT_FOUND`.
- Batch only. `streamReader` and `streamWriter` raise `NOT_IMPLEMENTED`; the streaming classes arrive after 0.3.
- Partitions are read in parallel on threads of the calling process, so a `read` in pure Python shares the interpreter
  lock; one that waits on I/O or runs native code gains the most. Rows come in partition order.
- Batches are handed over one at a time, so a source may be larger than memory. A `read` that yields one very large
  `pyarrow.RecordBatch` still holds that batch.
  Expect about one batch in memory for each partition being read, plus what the operators above the read hold.
- A `LIMIT` stops the readers early, but a reader may produce more rows than the limit asks for. A
  `LIMIT` of at most 10,000 rows (with its `OFFSET`) directly over the source, with no filter, reads the partitions one
  after another and never opens the ones it does not need. Any other `LIMIT` (a larger one, or one over a filter, sort,
  join or aggregate) opens several partitions at once, where Spark starts with one.
- The reader and its partitions must pickle with the standard `pickle` module.
  Functions, classes and modules are kept by reference, so partitions share class attributes and closures; in Spark
  every partition is read in a worker process. Do not use them to pass state between partitions.
  A partition that cannot be pickled is a `PYTHON_DATA_SOURCE_ERROR` here; Spark raises a `NegativeArraySizeException`.
- Filter pushdown is off by default, as in Spark 4.3 (`spark.sql.python.filterPushdown.enabled`). A reader that
  overrides `pushFilters` then fails with `DATA_SOURCE_PUSHDOWN_DISABLED`. With the key on, `pushFilters` gets the
  filters and Krishiv applies the ones it hands back.
- `partitions()` runs once per `load`, at the first action, as in Spark. Later actions read the same list, so a source
  that lists files sees new ones after a new `load`. An action with pushed filters calls `partitions()` again; Spark
  does too, except when `collect()` is repeated on the same DataFrame.
  Over Spark Connect the server keeps the five sources that a session used last between actions; an action on an
  older DataFrame calls `partitions()` again.
- Unused columns are not pruned: `read` gives every column of the schema, as in Spark.
- One `DataSource` object is created per `load` and reused by every action on that DataFrame.
  - In Spark, the object is pickled once `load` has its schema and that copy is unpickled for every planning, so state
    that `reader()` sets on it does not reach the next action. In Krishiv it does.
  - The reader is pickled before `partitions()` and every partition is read by its own copy, in Spark and in Krishiv.
    State set in the reader's constructor reaches `read()`; state set in `partitions()` does not.
  - Pass state from `partitions()` in the partition value, and do not carry state from one action to the next.

The full API is in the [Python reference](../reference/python/krishiv.sql.datasource.md).
