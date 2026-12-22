---
description: "Moved: file formats are in Reading and writing files, object stores and other systems in Connectors."
---

# Data sources (moved)

This guide is now two sections:

- [Reading and writing files](../io/index.md): Parquet, CSV, JSON, Avro and text, every option, save modes, partitioned writes and compression.
- [Connectors](../connectors/index.md): [object stores (S3, GCS, Azure, Hugging Face, HTTP)](../connectors/object-stores.md), Delta, Iceberg, catalogs and Python data sources.

A local CSV read, summed and written as Parquet:

<!-- no-run: needs the reader's own trips.csv -->
```python
import krishiv

spark = krishiv.session()
df = spark.read.csv("trips.csv", header=True, inferSchema=True)
df.groupBy("region").sum("amount").write.mode("overwrite").parquet("summary/")
```
