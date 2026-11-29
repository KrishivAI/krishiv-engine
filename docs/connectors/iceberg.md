---
description: "Read Apache Iceberg tables through a declared REST catalog: what is supported, limits and which artifact has it."
---

# Apache Iceberg tables

**Source: yes. Sink: no.** Batch only. **Artifacts:** the Docker image, and the Python wheel from 0.3.1 (the 0.3.0 wheel and the `krishiv`
release binary do not have it).

An Iceberg table is read through a [declared REST catalog](iceberg-rest-catalog.md): there is no `read.format("iceberg").load(path)` on a
metadata file. Point a declared catalog at an Iceberg REST catalog you run, then:

```python
spark.sql("SELECT region, sum(amount) FROM lake.sales.orders GROUP BY region").show()
```

| Feature | Support |
|---|---|
| Read, including partitioned tables | yes |
| Position deletes, deletion vectors, equality deletes | read |
| Schema evolution by field id, name mapping for files without ids | yes |
| `INSERT`, `CREATE TABLE ... USING iceberg`, `DELETE`, `UPDATE`, `MERGE` | no: every table is read-only (`INSERT INTO lake.ns.t` is refused with `REQUIRES_SINGLE_PART_NAMESPACE`) |
| Time travel (a read option that chooses a snapshot) | refused with `UNSUPPORTED_FEATURE.TIME_TRAVEL`, never ignored |
| Streaming | no |

**Auth and options.** All of it is on the catalog declaration: see [Iceberg REST catalog](iceberg-rest-catalog.md). Storage credentials
come from the [object store](object-stores.md) settings (`storage = allowed-prefixes`).

**Limits.** To write an Iceberg table use Spark, or write Delta or Parquet from Krishiv.
