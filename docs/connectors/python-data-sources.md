---
description: "Read and write any system from Python with the Python Data Source API: what it covers and its limits."
---

# Python data sources

**Source: yes. Sink: yes.** Batch only (`streamReader` and `streamWriter` raise `NOT_IMPLEMENTED`). **Artifacts:** the Python wheel. This is the way to reach a system Krishiv has no connector for, such as a database or a message queue.

```python
from krishiv.sql import SparkSession
from krishiv.sql.datasource import DataSource, DataSourceReader, InputPartition


class Fixed(DataSource):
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


spark = SparkSession.builder.create()
spark.dataSource.register(Fixed)
spark.read.format("fixed").load().count()  # 6
```

Options passed with `.option(k, v)` and the path given to `load` reach the source as a case-insensitive dictionary; a schema given with `.schema(...)` wins.
A write gives the source `writer(schema, overwrite)` and runs as one task, then `commit` (or `abort`).
**Limits:** partitions are read in parallel on threads of the calling process, batch by batch, so a source may be
larger than memory; filter pushdown is off by default, as in Spark 4.3. The full guide, with the write example and the
object-lifetime rules, is [Python data sources](../guides/python-data-sources.md).
