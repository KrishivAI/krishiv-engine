---
description: "Write one streaming query into many Iceberg tables: a column of each row names its table, tables are created and widened as needed, and every row is in its table once."
---

# Stream into many Iceberg tables

One query can write many tables of a declared Iceberg REST catalog. A column of each row names the table. Each row is
in its table once, also after a crash and a restart from the same checkpoint. This is a preview: options may change.

The catalog must be declared with `option.write = true`.

<!-- no-run: needs an Iceberg REST catalog -->
```python
(
    events.selectExpr("concat('events_', kind) AS target", "id", "ts", "body")
    .writeStream.format("iceberg")
    .outputMode("append")
    .option("dynamicTableColumn", "target")
    .option("dynamicNamespace", "lake.events")
    .option("checkpointLocation", "/data/checkpoints/events")
    .start()
)
```

Every column except `target` is written. A name such as `web.clicks` is the table `clicks` in the namespace `web` below
`dynamicNamespace`. No row can reach a table outside `dynamicNamespace`.

The table names come from your data: whoever writes the source can write every table in that namespace. Use a namespace
that only this query writes, or mark the tables and set `dynamicRequireTableProperty`.

## Options

| Option | Default | Meaning |
|---|---|---|
| `dynamicTableColumn` | required | the column with the table's name |
| `dynamicNamespace` | required | the catalog and the namespace of the tables |
| `dynamicPayloadColumn`, `dynamicSchemaColumn` | unset | the row as a JSON string or VARIANT, and its schema as a DDL string; only the payload's columns are written |
| `dynamicCreateTables` | `true` | `false`: a row for a missing table is a conflict |
| `dynamicPartitionBy` | unset | the partitioning of new tables, for example `days(ts), bucket(16, id)` |
| `dynamicTableProperty.<key>` | unset | a property of new tables |
| `dynamicRequireTableProperty` | unset | `key=value`; an existing table without it is not written |
| `dynamicEvolve` | `add-widen` | `none`: table schemas are never changed |
| `dynamicDeadLetterTable` | unset | `catalog.namespace.table` for rows that conflict, with the reason |
| `onTableError` | `defer` | a table that cannot be committed is tried again later; `fail` ends the query |
| `dynamicMaxDeferAge` | `1h` | how long one table may stay behind before the query fails |

## When a row does not fit

New columns are added to the end of the table as optional columns, and `int`, `float` and decimal columns are widened.
Columns are never dropped or renamed. Any other difference is a conflict. Without `dynamicDeadLetterTable` a conflict
ends the query. No row is dropped without notice.

## Stopping, and removing the sink

Rows of a deferred table wait in the checkpoint folder. Start the query again with the same checkpoint to write them. A
start from that checkpoint with another sink is refused while rows wait (`KRISHIV_STREAM_SINK_ROWS_DEFERRED`).

## Limits

- The output mode is `append`, and a checkpoint location is required.
- The query's user needs `MODIFY` on the namespace and on each table, and `CREATE` on the namespace when
  `dynamicCreateTables` is `true`.
- Rows are not grouped by table before the write. With many tasks and many tables, each epoch can write many small files.
- `toTable` does not read these options.
